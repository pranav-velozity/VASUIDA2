/* ── Pinpoint bookings: the documents clock ──
   Every document a shipment needs has an OWNER (the supplier at a pickup, or the partner) and a DUE
   anchored to a stage of the movement: goods ready, departure, arrival. Two dates per document — the
   one we TELL the owner (pulled forward by the buffer, since most arrive late) and the one we really
   NEED it by. The clock walks confirmed bookings and sends each owner the right mail at the right
   time, once per step: the ask when the window opens → a reminder two days before the told date →
   overdue the day after (Pulse writes it, firm) → a second overdue three days later (Pulse, escalated,
   VelOzity copied) → at the real deadline the booking is flagged at risk to VelOzity and the owner
   is left to a person. Anchors follow the dated plan until Transit Movements has an actual date.

   Timing is a table per client (Finance → Clients → Documents): owner, anchor, told and real offsets,
   on/off — seeded from DEFAULTS, overridable per document.

   Tables: booking_document gains owner / due_told / due_real / the step timestamps; client_doc_rule.
   Routes (mounted by booking_documents.js): GET/PUT /bookings/doc-rules, POST /bookings/documents/clock/run,
   GET/POST /bookings/partner-docs (the partner's link page). */
'use strict';

module.exports = function ({ db, log, mail, mailCfg, makeToken, apiBase, appBase, esc, event, load, datedPlan, getAnthropic, rows, DOCS, RULE, LEGACY_TOKEN_PURPOSE }) {
  const L = log || console; const warn = (m) => L.warn && L.warn('[doc-clock] ' + m);
  const str = (v) => (v === null || v === undefined) ? '' : String(v).trim();
  const now = () => new Date().toISOString(); const today = () => now().slice(0, 10);
  const addDays = (ymd, n) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
  const dayDiff = (a, b) => Math.round((new Date(b + 'T00:00:00Z') - new Date(a + 'T00:00:00Z')) / 86400000);
  const dmy = (s) => { if (!s) return '—'; const d = new Date(String(s).slice(0, 10) + 'T00:00:00Z'); return isNaN(d) ? String(s) : d.toLocaleDateString('en-AU', { weekday: 'short', day: 'numeric', month: 'short', timeZone: 'UTC' }); };

  for (const c of ['owner TEXT', 'anchor_told TEXT', 'told_days INTEGER', 'anchor_real TEXT', 'real_days INTEGER', 'due_told TEXT', 'due_real TEXT', 'ask_sent_at TEXT', 'remind_sent_at TEXT', 'overdue1_sent_at TEXT', 'overdue2_sent_at TEXT', 'at_risk_at TEXT', 'last_sent_at TEXT']) { try { db.exec(`ALTER TABLE booking_document ADD COLUMN ${c}`); } catch (_) {} }
  db.exec(`CREATE TABLE IF NOT EXISTS client_doc_rule (client_id TEXT NOT NULL, doc_key TEXT NOT NULL, owner TEXT NOT NULL, anchor_told TEXT NOT NULL, told_days INTEGER NOT NULL, anchor_real TEXT NOT NULL, real_days INTEGER NOT NULL, enabled INTEGER NOT NULL DEFAULT 1, updated_at TEXT, PRIMARY KEY (client_id, doc_key));
    CREATE TABLE IF NOT EXISTS doc_clock_run (day TEXT PRIMARY KEY, at TEXT NOT NULL, sent INTEGER NOT NULL DEFAULT 0, flagged INTEGER NOT NULL DEFAULT 0)`);

  // ── the timing table: told dates carry the 50% buffer ──
  // [owner, anchor_told, told_days, anchor_real, real_days]; days are relative to the anchor (negative = before)
  const ANCHORS = { ready: 'goods ready', depart: 'departure', arrive: 'arrival' };
  const DEFAULTS = {
    commercial_invoice:    ['supplier', 'ready', -3, 'ready', -2],
    packing_list:          ['supplier', 'ready', -3, 'ready', -2],
    packing_declaration:   ['supplier', 'depart', -5, 'depart', -3],
    fumigation_certificate: ['supplier', 'depart', -5, 'depart', -3],
    certificate_of_origin: ['supplier', 'depart', 0, 'arrive', -5],
    msds:                  ['supplier', 'arrive', -8, 'arrive', -5],
    import_permit:         ['supplier', 'arrive', -8, 'arrive', -5],
    conformity:            ['supplier', 'arrive', -8, 'arrive', -5],
    test_report:           ['supplier', 'arrive', -8, 'arrive', -5],
    bill_of_lading:        ['partner', 'depart', 1, 'depart', 2],
    arrival_notice:        ['partner', 'arrive', -5, 'arrive', -3],
    // clearance evidence: on by default only for door-to-door priced clients (Finance → Clients → Rules), or per client under document rules
    import_declaration:    ['partner', 'arrive', 1, 'arrive', 3, 'd2d'],
    abf_receipt:           ['partner', 'arrive', 1, 'arrive', 3, 'd2d'],
  };
  const PARTNER_DOCS = ['bill_of_lading', 'arrival_notice', 'import_declaration', 'abf_receipt'];
  const defaultOn = (client, d) => d[5] === 'd2d' ? (() => { try { return Number((RULE ? RULE(client) : {}).d2d_pricing) === 1; } catch (_) { return false; } })() : true;
  function rulesFor(client) {
    const set = {}; try { for (const r of db.prepare('SELECT * FROM client_doc_rule WHERE client_id = ?').all(client)) set[r.doc_key] = r; } catch (_) {}
    return Object.entries(DOCS).map(([key, [label, hint]]) => { const d = DEFAULTS[key] || ['supplier', 'depart', -5, 'depart', -3]; const o = set[key];
      return { doc_key: key, label, hint, owner: o ? o.owner : d[0], anchor_told: o ? o.anchor_told : d[1], told_days: o ? o.told_days : d[2], anchor_real: o ? o.anchor_real : d[3], real_days: o ? o.real_days : d[4], enabled: o ? !!o.enabled : defaultOn(client, d), source: o ? 'client' : 'default' }; });
  }
  function setRules(client, list) {
    const up = db.prepare(`INSERT INTO client_doc_rule (client_id, doc_key, owner, anchor_told, told_days, anchor_real, real_days, enabled, updated_at) VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT(client_id, doc_key) DO UPDATE SET owner=excluded.owner, anchor_told=excluded.anchor_told, told_days=excluded.told_days, anchor_real=excluded.anchor_real, real_days=excluded.real_days, enabled=excluded.enabled, updated_at=excluded.updated_at`);
    const errs = [];
    for (const r of list || []) { const k = str(r.doc_key); if (!DOCS[k]) { errs.push(`unknown document ${k}`); continue; } const owner = r.owner === 'partner' ? 'partner' : 'supplier'; const at = ANCHORS[r.anchor_told] ? r.anchor_told : 'depart', ar = ANCHORS[r.anchor_real] ? r.anchor_real : at; const td = Math.max(-60, Math.min(60, Math.round(Number(r.told_days) || 0))), rd = Math.max(-60, Math.min(60, Math.round(Number(r.real_days) || 0)));
      up.run(client, k, owner, at, td, ar, rd, r.enabled === false || r.enabled === 0 ? 0 : 1, now()); }
    return { errs, rules: rulesFor(client) };
  }

  // ── where the movement stands: actual dates first, the plan's estimate otherwise ──
  function anchors(client, b) {
    const out = { ready: b.goods_ready_date || null, depart: null, arrive: null, source: { depart: 'plan', arrive: 'plan' } };
    try { const p = datedPlan(b); for (const s of (p.stages || [])) { if (s.key === 'depart' && s.date) out.depart = s.date; if (s.key === 'arrive' && s.date) out.arrive = s.date; } } catch (_) {}
    try {
      const ms = db.prepare(`SELECT cm.stage, cm.actual_at, cm.planned_at FROM consignment c JOIN consignment_milestone cm ON cm.consignment_uid = c.consignment_uid WHERE c.booking_id = ? AND cm.stage IN ('departed','arrived')`).all(b.id);
      for (const m of ms) { const k = m.stage === 'departed' ? 'depart' : 'arrive'; const v = (m.actual_at || m.planned_at || '').slice(0, 10); if (v) { out[k] = v; out.source[k] = m.actual_at ? 'actual' : 'carrier'; } }
    } catch (_) {}
    return out;
  }
  // every document on the booking gets owner + due dates from the client's table; partner documents are created here
  function plan(client, b) {
    const R = Object.fromEntries(rulesFor(client).map(r => [r.doc_key, r])); const A = anchors(client, b);
    const dueOf = (anchor, days) => { const base = A[anchor] || (anchor === 'ready' ? A.ready : null); return base ? addDays(base, days) : null; };
    // partner-owned documents live on the booking, not a pickup
    for (const k of PARTNER_DOCS) { const r = R[k]; if (!r || !r.enabled || r.owner !== 'partner') continue; const have = db.prepare('SELECT 1 x FROM booking_document WHERE booking_id = ? AND doc_key = ? AND pickup_id IS NULL').get(b.id, k); if (!have) db.prepare(`INSERT INTO booking_document (id, booking_id, client_id, pickup_id, supplier_name, doc_key, label, hint, required, owner) VALUES (?,?,?,?,?,?,?,?,1,'partner')`).run('doc_' + require('crypto').randomBytes(8).toString('hex'), b.id, client, null, null, k, DOCS[k][0], DOCS[k][1]); }
    const list = rows(client, b.id); const upd = db.prepare('UPDATE booking_document SET owner = ?, anchor_told = ?, told_days = ?, anchor_real = ?, real_days = ?, due_told = ?, due_real = ?, updated_at = ? WHERE id = ?');
    for (const d of list) { const r = R[d.doc_key]; const owner = d.pickup_id ? 'supplier' : 'partner'; const at = r ? r.anchor_told : 'depart', td = r ? r.told_days : -5, ar = r ? r.anchor_real : 'depart', rd = r ? r.real_days : -3;
      upd.run(owner, at, td, ar, rd, dueOf(at, td), dueOf(ar, rd), now(), d.id); }
    return { anchors: A, documents: rows(client, b.id) };
  }

  // ── the owners' links ──
  function tokenFor(client, b, purpose) { const live = db.prepare('SELECT token FROM booking_token WHERE booking_id = ? AND purpose = ? AND used_at IS NULL AND expires_at > ? ORDER BY created_at DESC LIMIT 1').get(b.id, purpose, now()); return live ? live.token : makeToken(client, b.id, purpose, 45); }
  const supplierUrl = (client, b, pid) => apiBase() + '/bookings/supplier?token=' + tokenFor(client, b, 'supplier_docs:' + pid);
  const partnerUrl = (client, b) => apiBase() + '/bookings/partner-docs?token=' + tokenFor(client, b, 'partner_docs');

  // ── Pulse for the overdue chases; templates for the rest ──
  async function ask(prompt, max) {
    if (String(process.env.PULSE_DISABLED || '') === '1' || !process.env.ANTHROPIC_API_KEY || typeof getAnthropic !== 'function') return null;
    try { const ctl = new AbortController(); const to = setTimeout(() => ctl.abort(), 15000); const r = await getAnthropic().messages.create({ model: 'claude-sonnet-4-6', max_tokens: max || 220, messages: [{ role: 'user', content: prompt }] }, { signal: ctl.signal }); clearTimeout(to); const t = String((r && r.content && r.content[0] && r.content[0].text) || '').trim().replace(/^["\s]+|["\s]+$/g, ''); return t.length >= 40 && !/^NO_TOOL|^\{|You are Pulse|tools=/.test(t) ? t : null; } catch (e) { warn('pulse: ' + e.message); return null; }
  }
  const STEP = { ask: 'ask', remind: 'reminder', overdue1: 'overdue', overdue2: 'overdue — escalated' };
  function shell(title, body) { return `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#1C1C1E;max-width:640px;"><div style="font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:#990033;font-weight:700;">VelOzity Pinpoint · Documents</div><h2 style="margin:6px 0 12px;font-size:18px;">${esc(title)}</h2>${body}<p style="font-size:11px;color:#8E8E93;margin-top:18px;">Sent by Pinpoint for VelOzity. Reply to your VelOzity contact with any question.</p></div>`; }
  function docTable(docs) { return `<table style="border-collapse:collapse;font-size:13px;margin:8px 0 12px;">${docs.map(d => `<tr><td style="padding:4px 14px 4px 0;"><b>${esc(d.label)}</b>${d.supplier_name ? ` <span style="color:#6E6E73;">· ${esc(d.supplier_name)}</span>` : ''}</td><td style="padding:4px 0;white-space:nowrap;color:${d.late ? '#B3261E' : '#1C1C1E'};font-weight:600;">${d.due_told ? (d.late ? 'was due ' : 'by ') + esc(dmy(d.due_told)) : '<span style="color:#6E6E73;font-weight:500;">date to follow</span>'}</td></tr>`).join('')}</table>`; }
  function facts(b, A) { return `<p style="font-size:12px;color:#6E6E73;margin:0 0 8px;">${esc(b.ref)} · ${esc(b.mode)}${b.load_type ? ' ' + esc(b.load_type) : ''}${A.depart ? ` · ${b.mode === 'Air' ? 'flies' : 'sails'} ${esc(dmy(A.depart))}` : ''}${A.arrive ? ` · arrives ${esc(dmy(A.arrive))}` : ''}</p>`; }
  async function compose(step, b, A, owner, who, docs, t) {
    t = t || today(); const lateDocs = docs.map(d => ({ ...d, late: d.due_told && d.due_told < t }));
    const link = owner === 'partner' ? partnerUrl(b.client_id, b) : supplierUrl(b.client_id, b, docs[0].pickup_id);
    const btn = `<p><a href="${esc(link)}" style="display:inline-block;background:#990033;color:#fff;text-decoration:none;padding:10px 16px;border-radius:9px;font-weight:600;font-size:13px;">Upload documents</a></p><p style="font-size:11.5px;color:#6E6E73;">PDF or photos, up to 15 MB each. No login needed.</p>`;
    const plainDocs = docs.map(d => `${d.label} by ${dmy(d.due_told)}`).join('; ');
    let intro;
    if (step === 'ask') intro = `<p style="font-size:13px;">${esc(who)}, VelOzity needs the following for booking <b>${esc(b.ref)}</b>. Each one shows the date it is needed by; upload them as they are ready — the link stays open, and Pinpoint will remind you before each date.</p>`;
    else if (step === 'remind') intro = `<p style="font-size:13px;">${esc(who)}, a reminder: these documents for <b>${esc(b.ref)}</b> are due in two days. The link below still works.</p>`;
    else {
      const anc = docs.map(d => d.anchor_real); const stake = anc.includes('ready') && A.ready ? `collection of the goods on ${dmy(A.ready)}` : anc.includes('depart') && A.depart ? `the ${b.mode === 'Air' ? 'flight' : 'sailing'} on ${dmy(A.depart)}` : A.arrive ? `customs clearance on arrival ${dmy(A.arrive)}` : 'the shipment';
      const txt = await ask(`You are Pulse, VelOzity's operations AI, writing to ${owner === 'partner' ? 'VelOzity\'s freight partner' : 'a supplier'} (${who}) who has not sent documents that are now ${step === 'overdue2' ? 'three days overdue after a first chase' : 'overdue'}. Write the body of a short e-mail: two or three sentences, firm and courteous, no greeting line, no sign-off, no hedging. Say which documents are overdue and since when, what they now put at risk (${stake}), and ask for them ${step === 'overdue2' ? 'today, with a reply by close of business saying when they will be sent' : 'within 24 hours'}. Never mention prices, costs or other companies.\n\nBooking ${b.ref}. Overdue: ${lateDocs.filter(d => d.late).map(d => `${d.label} (was due ${d.due_told})`).join('; ')}. Today ${t}.`, 260);
      intro = `<p style="font-size:12.5px;margin:0 0 8px;color:#B3261E;font-weight:600;">At stake: ${esc(stake)}.</p><p style="font-size:13px;line-height:1.5;">${esc(txt || (step === 'overdue2' ? `${who}, the documents below for ${b.ref} are now well overdue and ${stake} is at risk. Please send them today and reply by close of business with a time if any cannot be sent.` : `${who}, the documents below for ${b.ref} were due and have not arrived; ${stake} depends on them. Please upload them within 24 hours.`))}</p>`;
    }
    const subject = step === 'ask' ? `Documents needed for ${b.ref}` : step === 'remind' ? `Reminder: documents for ${b.ref} due ${dmy(docs[0].due_told)}` : step === 'overdue1' ? `Overdue: documents for ${b.ref}` : `Action needed today: documents for ${b.ref}`;
    return { subject, html: shell(`${b.ref} — ${STEP[step]}`, facts(b, A) + intro + docTable(lateDocs) + btn), text: `${subject}. ${plainDocs}. Upload: ${link}`, link };
  }

  // ── the tick ──
  const DAY_STEP = { ask: 'ask_sent_at', remind: 'remind_sent_at', overdue1: 'overdue1_sent_at', overdue2: 'overdue2_sent_at' };
  function stepDue(d, t, askAll) {
    const w = Number(process.env.DOCS_ASK_WINDOW_DAYS) > 0 ? Number(process.env.DOCS_ASK_WINDOW_DAYS) : 10;
    // a document that only exists after an event (the entry after arrival) is asked for when the event has happened, not at confirmation
    const after = d.anchor_told === 'arrive' && Number(d.told_days) > 0;
    if (after) { if (!d.due_told) return null; if (!d.ask_sent_at) return t >= addDays(d.due_told, -Number(d.told_days)) ? 'ask' : null; }
    if (!d.ask_sent_at) return askAll || (d.due_told && t >= addDays(d.due_told, -w)) ? 'ask' : null;
    if (!d.due_told) return null;
    if (!d.remind_sent_at) return t >= addDays(d.due_told, -2) ? 'remind' : null;
    if (!d.overdue1_sent_at) return t > d.due_told ? 'overdue1' : null;
    if (!d.overdue2_sent_at) return t >= addDays(d.due_told, 3) ? 'overdue2' : null;
    return null;
  }
  const digestMode = (client) => { try { return Number((RULE ? RULE(client) : {}).docs_mail_mode) === 1; } catch (_) { return false; } };
  async function runBooking(client, b, opts) {
    const t = (opts && opts.today) || today(); const P = plan(client, b); const A = P.anchors; const cfg = mailCfg(client); const out = { sent: [], flagged: [], pending: [] };
    const open = P.documents.filter(d => d.required && d.status === 'missing');
    // group what is due today by owner and step: one mail per group
    const groups = {};
    for (const d of open) { if (d.at_risk_at) continue; const s = stepDue(d, t, opts && opts.askAll); if (!s) continue; const key = (d.owner || 'supplier') + ':' + (d.pickup_id || '-') + ':' + s; (groups[key] = groups[key] || { owner: d.owner || 'supplier', pickup_id: d.pickup_id, step: s, docs: [] }).docs.push(d); }
    // digest clients: the ask at confirmation (askAll) still goes per booking; everything after waits for the day's digest
    const collect = (opts && opts.collect) || (digestMode(client) && !(opts && opts.askAll));
    for (const g of Object.values(groups)) {
      const p = g.pickup_id ? (b.pickups || []).find(x => x.id === g.pickup_id) : null;
      const who = g.owner === 'partner' ? (cfg.partner_name || 'Partner team') : ((p && p.address && (p.address.name || p.address.company)) || g.docs[0].supplier_name || 'Supplier');
      const to = g.owner === 'partner' ? cfg.partner_to : (p && p.address && p.address.contact_email) || null;
      if (collect) { out.pending.push({ client, booking: b, A, owner: g.owner, pickup_id: g.pickup_id, who, to, step: g.step, docs: g.docs, link: g.owner === 'partner' ? partnerUrl(client, b) : supplierUrl(client, b, g.pickup_id) }); continue; }
      const m = await compose(g.step, b, A, g.owner, who, g.docs, t);
      const cc = ['overdue1', 'overdue2'].includes(g.step) && cfg.internal_to ? cfg.internal_to : null;
      let r; if (to) { r = await mail(to, m.subject, m.html, m.text, client, g.owner === 'partner' ? 'partner_to' : null); if (cc) await mail(cc, `[copy] ${m.subject}`, m.html, m.text, client); }
      else { r = { skipped: true, reason: g.owner === 'partner' ? 'no partner recipients for this client' : 'no supplier e-mail on the pickup address' }; if (cfg.internal_to) await mail(cfg.internal_to, `Cannot ${g.step === 'ask' ? 'ask for' : 'chase'} documents on ${b.ref} — ${r.reason}`, shell(`${b.ref} — ${who}: no address to send to`, facts(b, A) + `<p style="font-size:13px;">${esc(r.reason)}. Forward this link yourself:</p><p style="font-size:12px;word-break:break-all;"><a href="${esc(m.link)}">${esc(m.link)}</a></p>` + docTable(g.docs)), `${b.ref}: ${r.reason}. Link: ${m.link}`, client); }
      const ts = now(); for (const d of g.docs) db.prepare(`UPDATE booking_document SET ${DAY_STEP[g.step]} = ?, last_sent_at = ?, updated_at = ? WHERE id = ?`).run(ts, ts, ts, d.id);
      const how = r.id ? 'sent' : r.skipped ? 'skipped: ' + r.reason : 'failed';
      event(client, b.id, { user: null, role: 'system' }, b.status, b.status, g.step === 'ask' ? `document links sent: ${who} ${how} (${g.docs.map(d => d.label).join(', ')})` : `documents ${STEP[g.step]} — ${who}: ${g.docs.map(d => d.label).join(', ')} (${how})`);
      out.sent.push({ ref: b.ref, owner: g.owner, who, step: g.step, docs: g.docs.map(d => d.label), mail: how, url: m.link });
    }
    // at the real deadline: flag to VelOzity once, then a person takes it — no more mail to the owner
    const risk = open.filter(d => d.due_real && t >= d.due_real && !d.at_risk_at);
    if (risk.length) { for (const d of risk) db.prepare('UPDATE booking_document SET at_risk_at = ?, updated_at = ? WHERE id = ?').run(now(), now(), d.id);
      const r = await mail(cfg.internal_to, `At risk: ${b.ref} — ${risk.map(d => d.label).join(', ')} not in`, shell(`${b.ref} — documents past the real deadline`, facts(b, A) + `<p style="font-size:13px;">These have been asked for, reminded and chased twice. They are now past the date the shipment needs them — a person should call.</p>` + docTable(risk.map(d => ({ ...d, late: true, due_told: d.due_real })) ) + `<p><a href="${esc(appBase() + '/#bookings/' + b.id)}" style="color:#990033;font-weight:600;">Open the booking</a></p>`), `At risk ${b.ref}: ${risk.map(d => d.label).join(', ')}`, client);
      event(client, b.id, { user: null, role: 'system' }, b.status, b.status, `documents at risk: ${risk.map(d => d.label).join(', ')} past the real deadline`); out.flagged.push(...risk.map(d => d.label)); }
    return out;
  }
  // ── the daily digest: one mail per recipient across every booking of a digest client ──
  db.exec(`CREATE TABLE IF NOT EXISTS doc_digest_run (client_id TEXT NOT NULL, day TEXT NOT NULL, at TEXT NOT NULL, mails INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (client_id, day))`);
  const STEP_BADGE = { ask: ['New', '#1C1C1E', '#F2F2F7'], remind: ['Due in 2 days', '#8A6D00', '#FFF8E6'], overdue1: ['Overdue', '#fff', '#B3261E'], overdue2: ['Overdue · second notice', '#fff', '#7A1216'] };
  function digestLocalDay(client) { const r = RULE ? RULE(client) : {}; const off = Number.isFinite(Number(r.docs_digest_utc_offset)) ? Number(r.docs_digest_utc_offset) : 8; const hour = Number.isFinite(Number(r.docs_digest_hour)) ? Number(r.docs_digest_hour) : 9; const local = new Date(Date.now() + off * 3600000); return { day: local.toISOString().slice(0, 10), hour: local.getUTCHours(), due_hour: hour }; }
  function digestMail(items, client, t) {
    const cfg = mailCfg(client); const who = items[0].who; const byBooking = {}; for (const it of items) (byBooking[it.booking.id] = byBooking[it.booking.id] || { b: it.booking, A: it.A, link: it.link, rows: [] }).rows.push(it);
    const overdue = items.filter(i => /^overdue/.test(i.step)).reduce((a, i) => a + i.docs.length, 0); const total = items.reduce((a, i) => a + i.docs.length, 0); const nb = Object.keys(byBooking).length;
    const rows = Object.values(byBooking).map(g => { const b = g.b; const lane = `${b.origin_port || ''}${b.origin_port && b.dest_port ? ' → ' : ''}${b.dest_port || ''}`;
      const docs = g.rows.flatMap(r => r.docs.map(d => ({ d, r }))).sort((x, y) => String(x.d.due_told || '').localeCompare(String(y.d.due_told || ''))).map(({ d, r }) => { const [lab, fg, bg] = STEP_BADGE[r.step]; return `<tr><td style="padding:5px 12px 5px 0;white-space:nowrap;vertical-align:top;"><b>${esc(d.label)}</b>${d.supplier_name && r.owner !== 'partner' ? '' : d.supplier_name ? ` <span style="color:#6E6E73;">· ${esc(d.supplier_name)}</span>` : ''}</td><td style="padding:5px 12px 5px 0;white-space:nowrap;color:${d.due_told && d.due_told < t ? '#B3261E' : '#1C1C1E'};">${d.due_told ? 'by ' + esc(dmy(d.due_told)) : ''}</td><td style="padding:5px 0;"><span style="font-size:10.5px;font-weight:700;padding:2px 8px;border-radius:999px;color:${fg};background:${bg};white-space:nowrap;">${lab}</span></td></tr>`; }).join('');
      return `<div style="border:1px solid #E5E5EA;border-radius:12px;padding:12px 14px;margin:0 0 10px;"><div style="display:flex;justify-content:space-between;font-size:13px;"><span><b>${esc(b.ref)}</b> <span style="color:#6E6E73;">· ${esc(b.mode)}${b.load_type ? ' ' + esc(b.load_type) : ''}${lane ? ' · ' + esc(lane) : ''}${g.A && g.A.arrive ? ' · arrives ' + esc(dmy(g.A.arrive)) : g.A && g.A.depart ? ' · departs ' + esc(dmy(g.A.depart)) : ''}</span></span></div><table style="border-collapse:collapse;font-size:12.5px;margin:6px 0 8px;">${docs}</table><a href="${esc(g.link)}" style="font-size:12.5px;color:#990033;font-weight:600;text-decoration:none;">Upload for ${esc(b.ref)} →</a></div>`; }).join('');
    const subject = `Documents for VelOzity — ${nb} booking${nb === 1 ? '' : 's'}, ${total} document${total === 1 ? '' : 's'}${overdue ? `, ${overdue} overdue` : ''}`;
    const html = shell(`Documents · ${esc(dmy(t))}`, `<p style="font-size:13px;margin:0 0 10px;">${esc(who)}, here is everything VelOzity is waiting on from you today, in one place. Each booking has its own upload link; the links stay open.${overdue ? ` <b style="color:#B3261E;">${overdue} ${overdue === 1 ? 'is' : 'are'} overdue.</b>` : ''}</p>` + rows + `<p style="font-size:11.5px;color:#6E6E73;">One mail a day, only when something is new or overdue. PDF, JPG or PNG; several files per document are fine.</p>`);
    const text = `${subject}. ` + Object.values(byBooking).map(g => `${g.b.ref}: ${g.rows.flatMap(r => r.docs.map(d => `${d.label}${d.due_told ? ' by ' + dmy(d.due_told) : ''} (${STEP[r.step]})`)).join('; ')} — ${g.link}`).join(' | ');
    return { subject, html, text, overdue, total, bookings: nb, cc: overdue && cfg.internal_to ? cfg.internal_to : null };
  }
  async function sendDigests(client, pending, t) {
    const out = []; if (!pending.length) return out; const cfg = mailCfg(client);
    const byTo = {}; for (const it of pending) { const key = (it.to || '') + '|' + it.owner + '|' + (it.owner === 'partner' ? '-' : it.who); (byTo[key] = byTo[key] || []).push(it); }
    for (const items of Object.values(byTo)) {
      const to = items[0].to; const m = digestMail(items, client, t); let r;
      if (to) { r = await mail(to, m.subject, m.html, m.text, client, items[0].owner === 'partner' ? 'partner_to' : null); if (m.cc) await mail(m.cc, `[copy] ${m.subject} — ${items[0].who}`, m.html, m.text, client); }
      else { r = { skipped: true, reason: items[0].owner === 'partner' ? 'no partner recipients for this client' : 'no supplier e-mail on the pickup address' }; if (cfg.internal_to) await mail(cfg.internal_to, `Cannot send the document digest to ${items[0].who} — ${r.reason}`, m.html, m.text, client); }
      const how = r.id ? 'sent' : r.skipped ? 'skipped: ' + r.reason : 'failed'; const ts = now();
      for (const it of items) { for (const d of it.docs) db.prepare(`UPDATE booking_document SET ${DAY_STEP[it.step]} = ?, last_sent_at = ?, updated_at = ? WHERE id = ?`).run(ts, ts, ts, d.id);
        event(client, it.booking.id, { user: null, role: 'system' }, it.booking.status, it.booking.status, `documents digest — ${it.who}: ${it.docs.map(d => d.label + ' (' + STEP[it.step] + ')').join(', ')} (${how})`); }
      out.push({ client, who: items[0].who, to, owner: items[0].owner, bookings: m.bookings, documents: m.total, overdue: m.overdue, mail: how, subject: m.subject });
    }
    return out;
  }
  async function tick(opts) {
    const t = (opts && opts.today) || today(); const res = { day: t, sent: [], flagged: [], digests: [] };
    let list; try { list = db.prepare(`SELECT id, client_id FROM booking WHERE status = 'confirmed' AND (confirmed_at IS NULL OR confirmed_at > ?)`).all(new Date(Date.now() - 120 * 86400000).toISOString()); } catch (e) { warn(e.message); return res; }
    const pendingByClient = {}; const digestDay = {};   // digest clients: collect through the day, send once at the digest hour
    for (const row of list) { try {
      if (digestMode(row.client_id)) { if (!(row.client_id in digestDay)) { const L0 = digestLocalDay(row.client_id); const done = db.prepare('SELECT 1 x FROM doc_digest_run WHERE client_id = ? AND day = ?').get(row.client_id, L0.day); digestDay[row.client_id] = (opts && opts.force) || (!done && L0.hour >= L0.due_hour) ? L0.day : null; } if (!digestDay[row.client_id]) continue; }
      const b = load(row.client_id, row.id); if (!b) continue; const dl = db.prepare(`SELECT 1 x FROM consignment c JOIN consignment_milestone m ON m.consignment_uid = c.consignment_uid AND m.stage = 'fc_receipt' AND m.actual_at IS NOT NULL WHERE c.booking_id = ?`).get(b.id); if (dl) continue; const r = await runBooking(row.client_id, b, { today: t }); res.sent.push(...r.sent); res.flagged.push(...r.flagged); if (r.pending.length) (pendingByClient[row.client_id] = pendingByClient[row.client_id] || []).push(...r.pending); } catch (e) { warn(`${row.id}: ${e.message}`); } }
    for (const [client, day] of Object.entries(digestDay)) { if (!day) continue; try { const sent = await sendDigests(client, pendingByClient[client] || [], t); res.digests.push(...sent);
      db.prepare('INSERT INTO doc_digest_run (client_id, day, at, mails) VALUES (?,?,?,?) ON CONFLICT(client_id, day) DO UPDATE SET at = excluded.at, mails = doc_digest_run.mails + excluded.mails').run(client, day, now(), sent.length); } catch (e) { warn(`digest ${client}: ${e.message}`); } }
    try { db.prepare('INSERT INTO doc_clock_run (day, at, sent, flagged) VALUES (?,?,?,?) ON CONFLICT(day) DO UPDATE SET at = excluded.at, sent = doc_clock_run.sent + excluded.sent, flagged = doc_clock_run.flagged + excluded.flagged').run(t, now(), res.sent.length, res.flagged.length); } catch (_) {}
    if (res.sent.length || res.flagged.length || res.digests.length) L.log(`[doc-clock] ${t}: ${res.sent.length} mail(s), ${res.digests.length} digest(s), ${res.flagged.length} at risk`);
    return res;
  }
  if (process.env.DOCS_CLOCK !== 'off') { const ms = Number(process.env.DOCS_TICK_MS) > 0 ? Number(process.env.DOCS_TICK_MS) : 60 * 60 * 1000; setTimeout(() => tick().catch(e => warn(e.message)), 20000); setInterval(() => tick().catch(e => warn(e.message)), ms).unref(); }

  return { rulesFor, setRules, plan, anchors, tick, runBooking, sendDigests, digestMail, digestMode, DEFAULTS, ANCHORS, PARTNER_DOCS, partnerUrl, supplierUrl, tokenFor };
};
