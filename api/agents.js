'use strict';
// agents.js — the first agents. An agent is a schedule over open clocks that acts through capabilities Pinpoint already
// has, at the autonomy level the registry gives its decision category for the client:
//   propose → a receipt with the exact action, held for a person (Commitments page, Go); approving executes it
//   tell    → executed, receipt written, VelOzity told
//   decide  → executed, receipt written
// Agents never change a KPI result; they only emit events, send what the ladders say, and leave receipts.
//   Plan    — W−1 Tue reminder, Thu 10:00 warning, Thu 12:00 lock stamp + surge check (plan.remind · plan.lock)
//   Vendor  — readiness links after the plan upload, two chases, then the client is told (vendor.chase · vendor.escalate)
//   Transit — critical-exception rules → exception case (the ladder sends the ≤ 1 h alert); human-milestone nudge (transit.milestone_nudge)
//   Triage  — an unmatched mail from a known person → support case, P1 if it reads urgent (triage.case)
module.exports = function agents(deps) {
  const { db, spine, CAL, agency, cases, escalation, readiness, commitments, BI, RULE, pulseFrom, recordOutbound, sendViaResend, parseEmailList, log } = deps;
  // How a movement is named to people: its container / MBL / AWB and its week — never the uid
  const nameOf = (c) => `${c.reference || c.mbl || c.awb || (c.mode === 'Air' ? 'air movement' : 'container') + ' ' + String(c.consignment_uid || '').slice(0, 8)}${c.week_start ? ' · ' + (typeof isoWeek === 'function' ? isoWeek(c.week_start) : '') : ''}`;
  const STAGE_WORDS = { packing_list_ready: 'packing list ready', origin_cleared: 'origin customs cleared', departed: 'departed', arrived: 'arrived', dest_cleared: 'destination cleared', fc_receipt: 'received at the FC' };
  const dayWord = (ymd) => { try { const d = new Date(ymd + 'T00:00:00Z'); return d.toLocaleDateString('en-AU', { weekday: 'short', day: 'numeric', month: 'short', timeZone: 'UTC' }).replace(',', ''); } catch (_) { return ymd; } }; const goPushOf = () => (deps.goPushRef && deps.goPushRef.current) || deps.goPush || null; const L = log || console;
  const str = (v) => String(v == null ? '' : v).trim(); const now = () => new Date().toISOString();
  const rule = (client, k, dflt) => { try { const v = RULE(client)[k]; return v == null ? dflt : Number(v); } catch (_) { return dflt; } };
  db.exec(`CREATE TABLE IF NOT EXISTS agent_run (client_id TEXT NOT NULL, agent TEXT NOT NULL, key TEXT NOT NULL, at TEXT NOT NULL, receipt_id INTEGER, PRIMARY KEY (client_id, agent, key));`);
  const did = (client, agent, key) => !!db.prepare('SELECT 1 FROM agent_run WHERE client_id = ? AND agent = ? AND key = ?').get(client, agent, key);
  const mark = (client, agent, key, rid) => db.prepare('INSERT OR IGNORE INTO agent_run (client_id, agent, key, at, receipt_id) VALUES (?,?,?,?,?)').run(client, agent, key, now(), rid || null);
  const mailCfg = (client) => { try { return BI.mailCfg(client) || {}; } catch (_) { return {}; } };
  const FROM = () => (typeof pulseFrom === 'function' ? pulseFrom() : null) || process.env.PULSE_EMAIL_FROM || 'pulseAI@velozity.au';
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const isoWeek = (ws) => { const d = new Date(ws + 'T00:00:00Z'); const t = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate())); const dn = t.getUTCDay() || 7; t.setUTCDate(t.getUTCDate() + 4 - dn); const y0 = new Date(Date.UTC(t.getUTCFullYear(), 0, 1)); return 'W' + String(Math.ceil(((t - y0) / 86400000 + 1) / 7)).padStart(2, '0'); };
  const mondayOf = (ymd) => { const d = new Date(String(ymd).slice(0, 10) + 'T00:00:00Z'); const dow = d.getUTCDay() || 7; d.setUTCDate(d.getUTCDate() - (dow - 1)); return d.toISOString().slice(0, 10); };
  const clients = () => db.prepare('SELECT DISTINCT client_id FROM commitment_version').all().map(r => r.client_id);

  // ── the act: one place where the level is read, the receipt written, the thing done or held ──
  // exec: { kind, ...args } — replayed by execute() when a proposal is approved. Returns { level, receipt, done }.
  async function act(client, o) {
    const level = agency.levelOf(client, o.category); const base = { category: o.category, agent: o.agent, subject_type: o.subject_type, subject_id: o.subject_id, action: o.action, reasoning: o.reasoning, used: { ...(o.used || {}), lessons: (agency.lessonsFor(client, o.category, o.key) || []).slice(0, 3).map(l => l.text), exec: o.exec } };
    if (level === 'propose') {
      // One open proposal per subject: a tick that finds the same thing still undone must not raise it again
      // while the first ask is waiting on a person (Dec 2026: the Customs agent filled Go with the same four asks every 10 minutes).
      const open = o.subject_id ? db.prepare(`SELECT id FROM pulse_receipt WHERE client_id = ? AND category = ? AND subject_type IS ? AND subject_id = ? AND status = 'proposed' ORDER BY id LIMIT 1`).get(client, o.category, o.subject_type || null, String(o.subject_id)) : null;
      if (open && o.supersede) db.prepare(`UPDATE pulse_receipt SET status = 'expired', note = ? WHERE id = ?`).run(typeof o.supersede === 'string' ? o.supersede : 'superseded by a newer proposal', open.id);   // the caller knows the earlier ask is moot
      else if (open) return { level, receipt: open.id, done: false, duplicate: true };
      const r = agency.receipt(client, base); return { level, receipt: r.id, done: false };
    }
    const r = agency.receipt(client, base); let done = false; try { await (o.run ? o.run() : execute(client, o.exec || {}, r)); done = true; } /* a caller may give the exec alone: at decide it runs through the same executor as an approved proposal */ catch (e) { db.prepare(`UPDATE pulse_receipt SET status = 'expired', note = ? WHERE id = ?`).run('failed: ' + e.message, r.id); throw e; }
    if (level === 'tell') { try { const to = parseEmailList(mailCfg(client).internal_to || ''); if (to.length) await sendViaResend({ from: FROM(), to, subject: `Pulse did: ${o.action.slice(0, 90)}`, html: `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;font-size:14px;color:#1C1C1E"><p><b>${esc(o.action)}</b></p><p>${esc(o.reasoning || '')}</p><p style="font-size:12px;color:#6E6E73">Decide &amp; tell · ${esc(o.category)} · undo from Pinpoint within the window · receipt #${r.id}</p></div>`, text: o.action }); } catch (_) {} if (goPushOf() && goPushOf().notifyAdmins) { try { await goPushOf().notifyAdmins(client, { title: 'Pulse did', body: o.action.slice(0, 120) }); } catch (_) {} } }
    return { level, receipt: r.id, done };
  }
  // execute an approved proposal (called by agency when a receipt is accepted)
  async function execute(client, ex, receipt) {
    if (!ex || !ex.kind) return { error: 'no_exec' };
    switch (ex.kind) {
      case 'mail': { const to = parseEmailList((ex.to || []).join(',')); if (!to.length) return { error: 'no_recipients' }; await sendViaResend({ from: FROM(), to, cc: parseEmailList((ex.cc || []).join(',')), subject: ex.subject, html: ex.html, text: ex.text || ex.subject }); try { if (recordOutbound) recordOutbound({ client, to, subject: ex.subject, kind: ex.tag || 'agent' }); } catch (_) {} return { ok: true, to: to.length }; }
      case 'readiness_send': return await readiness.mailLink(client, ex.week, ex.supplier, ex.email, ex.chase ? 'chase' : 'ask', null);
      case 'readiness_escalate': return await readiness.escalate(client, ex.week, ex.supplier, null);
      case 'escalate': return await escalation.execute(client, ex);
      case 'event': { spine.emit(ex.event, { type: ex.subject_type, id: ex.subject_id, week: ex.week || null }, { client, source: 'pulse', actor: 'pinpoint', payload: ex.payload || null }); return { ok: true }; }
      case 'case': { return cases.open(client, ex.body, { user: 'pulse', org: 'internal', source: 'pulse' }); }
      case 'settle_charges': case 'scorecard_issue': case 'credit_note': return _settle ? await _settle.execute(client, ex) : { error: 'no_settlement' };
      case 'dock_request': case 'dock_confirm_request': case 'dock_chase': case 'pod_chase': return _dock ? await _dock.execute(client, ex, receipt) : { error: 'no_dock' };
      case 'customs_ask': case 'customs_report': return _customs ? await _customs.execute(client, ex) : { error: 'no_customs' };
      default: return { error: 'unknown_exec' };
    }
  }

  // ═══ Plan agent ═══
  async function planAgent(client, t) {
    const out = []; const L_ = CAL.local(t.toISOString(), 'sz'); const nextWeek = CAL.addDays(mondayOf(L_.day), 7);   // the plan due this Thursday is next week's
    const uploaded = spine.first(client, 'plan.uploaded', 'week', nextWeek); const cfg = mailCfg(client); const to = parseEmailList(cfg.client_to || ''); const wk = isoWeek(nextWeek);
    const dl = CAL.instant(CAL.addDays(nextWeek, -4), '12:00', 'sz');   // Thu 12:00 SZ of this week
    // Tue 09:00: reminder · Thu 10:00: warning — only while nothing is uploaded
    for (const [key, dow, hour, what] of [['remind', 2, 9, 'reminder'], ['warn', 4, 10, 'warning']]) {
      if (uploaded || L_.dow !== dow || L_.hour < hour || did(client, 'plan', `${key}:${nextWeek}`)) continue;
      const subject = what === 'reminder' ? `Final Plan for ${wk} is due Thursday 12:00 Shenzhen` : `Final Plan for ${wk}: two hours to the lock`;
      const html = `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;font-size:14px;color:#1C1C1E"><p>${what === 'reminder' ? `A reminder that the Final Plan for plan week <b>${wk}</b> (starting ${nextWeek}) is due on Pinpoint by <b>Thursday 12:00 Shenzhen</b>.` : `The Final Plan for <b>${wk}</b> has not been uploaded. The lock is at <b>12:00 Shenzhen today</b>; after that the week's VAS and handover service levels lapse and re-rostering applies if it is more than a business day late.`}</p><p style="font-size:12px;color:#6E6E73">Pulse · VelOzity Pinpoint</p></div>`;
      const r = await act(client, { category: 'plan.remind', agent: 'Plan', subject_type: 'week', subject_id: nextWeek, key: null, action: `${what === 'reminder' ? 'Remind' : 'Warn'} ${client} the Final Plan for ${wk} is due Thu 12:00 SZ`, reasoning: `No plan uploaded for ${wk} as of ${what === 'reminder' ? 'Tuesday' : 'Thursday 10:00'}; locks Thursday 12:00 SZ`, exec: { kind: 'mail', to, cc: parseEmailList(cfg.internal_to || ''), subject, html, tag: 'plan_' + key }, run: async () => { if (!to.length) throw new Error('no client recipients'); await sendViaResend({ from: FROM(), to, cc: parseEmailList(cfg.internal_to || ''), subject, html, text: subject }); try { if (recordOutbound) recordOutbound({ client, to, subject, kind: 'plan_' + key }); } catch (_) {} } });
      mark(client, 'plan', `${key}:${nextWeek}`, r.receipt); out.push({ key, week: nextWeek, ...r });
    }
    // Thu 12:00: the lock stamp + surge check — recorded as an event whatever was uploaded (the evaluator uses it as evidence)
    if (t >= new Date(dl) && !did(client, 'plan', `lock:${nextWeek}`)) {
      const ups = spine.list(client, { kind: 'plan.uploaded', subject_type: 'week', subject_id: nextWeek }); const locked = ups.filter(u => u.event_at <= dl); const last = locked[locked.length - 1] || null;
      const prev = spine.list(client, { kind: 'plan.uploaded', subject_type: 'week', subject_id: CAL.addDays(nextWeek, -7) }); const prevUnits = prev.length ? (prev[prev.length - 1].payload || {}).units : null;
      const units = last ? (last.payload || {}).units : null; const surge = units != null && prevUnits ? Math.round((units - prevUnits) / prevUnits * 100) : null;
      const payload = { locked_upload: last ? last.id : null, pos: last ? (last.payload || {}).pos : 0, units, prev_units: prevUnits, surge_pct: surge, late: !last };
      const r = await act(client, { category: 'plan.lock', agent: 'Plan', subject_type: 'week', subject_id: nextWeek, action: `Stamp the Final Plan lock for ${wk}${last ? ` (${payload.pos} POs · ${units} units${surge != null ? ` · ${surge > 0 ? '+' : ''}${surge}% vs last week` : ''})` : ' — nothing uploaded by the deadline'}`, reasoning: `Thursday 12:00 Shenzhen for plan week ${nextWeek}`, exec: { kind: 'event', event: 'plan.locked', subject_type: 'week', subject_id: nextWeek, week: nextWeek, payload }, run: async () => { spine.emit('plan.locked', { type: 'week', id: nextWeek, week: nextWeek }, { client, event_at: dl, source: 'pulse', actor: 'pinpoint', payload }); if (surge != null && surge > 25) spine.emit('plan.surge', { type: 'week', id: nextWeek, week: nextWeek }, { client, event_at: dl, source: 'pulse', actor: 'pinpoint', payload: { surge_pct: surge, units, prev_units: prevUnits } }); } });
      mark(client, 'plan', `lock:${nextWeek}`, r.receipt); out.push({ key: 'lock', week: nextWeek, surge, ...r });
    }
    return out;
  }

  // ═══ Vendor agent (readiness level 2) ═══
  async function vendorAgent(client, t) {
    const out = []; if (readiness.level(client) < 2) return out; const L_ = CAL.local(t.toISOString(), 'sz');
    for (const nextWeek of [mondayOf(L_.day), CAL.addDays(mondayOf(L_.day), 7)]) {
      const up = spine.first(client, 'plan.uploaded', 'week', nextWeek); if (!up) continue; const S = readiness.sync(client, nextWeek); const sum = readiness.summary(client, nextWeek); const wk = isoWeek(nextWeek);
      for (const sp of sum.suppliers) {
        if (sp.confirmed >= sp.pos) continue; const email = sp.email || (S.emails || {})[sp.supplier]; if (!email) continue;
        // ask: right after the upload · chase 1: Sat 09:00 SZ before the week · chase 2: Mon 09:00 SZ · escalate: Mon 14:00 SZ
        const steps = [['ask', null, !sp.sent_at], ['chase1', CAL.instant(CAL.addDays(nextWeek, -2), '09:00', 'sz'), sp.sent_at && sp.chases < 1], ['chase2', CAL.instant(nextWeek, '09:00', 'sz'), sp.chases === 1], ['escalate', CAL.instant(nextWeek, '14:00', 'sz'), sp.chases >= 2 && !sp.escalated]];
        for (const [key, at, cond] of steps) {
          if (!cond || (at && t < new Date(at)) || did(client, 'vendor', `${key}:${nextWeek}:${sp.supplier}`)) continue;
          const chase = key.startsWith('chase'); const escal = key === 'escalate';
          const r = await act(client, { category: escal ? 'vendor.escalate' : 'vendor.chase', agent: 'Vendor', subject_type: 'week', subject_id: nextWeek, key: sp.supplier, action: escal ? `Tell ${client} that ${sp.supplier} has not confirmed handover for ${wk} after two chases` : `${chase ? 'Chase' : 'Ask'} ${sp.supplier} for handover dates for ${wk} (${sp.pos - sp.confirmed} PO${sp.pos - sp.confirmed === 1 ? '' : 's'} open)`, reasoning: escal ? `Two chases sent, ${sp.pos - sp.confirmed} PO(s) still unconfirmed on Monday 14:00 SZ` : `${sp.confirmed} of ${sp.pos} POs confirmed; ${key === 'ask' ? 'plan uploaded, link not yet sent' : key === 'chase1' ? 'Saturday before the plan week' : 'Monday of the plan week'}`, exec: escal ? { kind: 'readiness_escalate', week: nextWeek, supplier: sp.supplier } : { kind: 'readiness_send', week: nextWeek, supplier: sp.supplier, email, chase }, run: async () => { if (escal) await readiness.escalate(client, nextWeek, sp.supplier, null); else await readiness.mailLink(client, nextWeek, sp.supplier, email, chase ? 'chase' : 'ask', null); } });
          mark(client, 'vendor', `${key}:${nextWeek}:${sp.supplier}`, r.receipt); out.push({ key, week: nextWeek, supplier: sp.supplier, ...r }); break;
        }
      }
    }
    return out;
  }

  // ═══ Transit agent ═══
  // critical-exception rules over the spine: each opens one exception case (dedupe per movement + rule); the ladder sends the alert
  const RULES = [
    { id: 'delay2', test: (c, ev) => ev.kind === 'delay.registered' && Number(ev.payload && ev.payload.late_days) >= 2, title: (c, ev) => `${nameOf(c)} is ${ev.payload.late_days} days late to the FC`, impact: (c) => c.units ? `${c.units} units · ${c.pos} POs` : null, cause: (c, ev) => ev.payload.reason || ev.payload.short || null, next: () => 'Confirm the new ETA with the carrier; re-plan the delivery slot after clearance' },
    { id: 'hold', test: (c, ev) => /consignment\.(hold|terminal_hold)/.test(ev.kind) || (ev.payload && /hold/i.test(String(ev.payload.event || ''))), title: (c) => `${c.consignment_uid} is on hold at the terminal`, impact: (c) => c.units ? `${c.units} units · ${c.pos} POs` : null, cause: (c, ev) => ev.payload && ev.payload.event || null, next: () => 'Broker to clear the hold; last free day watched' },
    { id: 'slip7', test: (c, ev) => ev.kind === 'consignment.departed' && c.departure_planned && CAL.calendarDays(String(c.departure_planned).slice(0, 10), ev.event_at.slice(0, 10)) >= 7, title: (c, ev) => `${nameOf(c)} sailed ${CAL.calendarDays(String(c.departure_planned).slice(0, 10), ev.event_at.slice(0, 10))} days after plan`, impact: (c) => c.units ? `${c.units} units · ${c.pos} POs` : null, cause: () => 'carrier rollover or late cut-off', next: () => 'Re-plan arrival; tell the FC' },
  ];
  async function transitAgent(client, t) {
    const out = []; const since = new Date(t.getTime() - 3 * 86400000).toISOString();
    const evs = spine.list(client, { from: since }).filter(e => e.subject_type === 'consignment' && /^(delay\.|consignment\.)/.test(e.kind));
    for (const ev of evs) {
      const c = db.prepare('SELECT * FROM consignment WHERE consignment_uid = ?').get(ev.subject_id); if (!c) continue;
      try { const cs = db.prepare(`SELECT COUNT(DISTINCT lane_key) pos FROM consignment_lane WHERE consignment_uid = ?`).get(c.consignment_uid); c.pos = cs ? cs.pos : 0; } catch (_) { c.pos = 0; }
      for (const R of RULES) {
        let hit = false; try { hit = R.test(c, ev); } catch (_) {} if (!hit) continue; const key = `exc:${R.id}:${c.consignment_uid}:${ev.event_at.slice(0, 10)}`; if (did(client, 'transit', key)) continue;
        const body = { kind: 'exception', priority: 'P1', title: R.title(c, ev), body: null, subject_type: 'consignment', subject_id: c.consignment_uid, week_start: c.week_start, opened_at: ev.logged_at || now(), channel: 'pulse', dedupe: `${R.id}:${c.consignment_uid}`, meta: { rule: R.id, event_id: ev.id, event_at: ev.event_at, impact: R.impact(c, ev), cause: R.cause(c, ev), next_action: R.next(c, ev) } };
        const r = cases.open(client, body, { user: 'pulse', org: 'internal', source: 'pulse' }); mark(client, 'transit', key, null); out.push({ rule: R.id, consignment: c.consignment_uid, case: r.case && r.case.ref, duplicate: !!r.duplicate });
      }
    }
    // human milestones: planned date passed by more than 90 minutes with nothing recorded → one nudge per stage
    // only movements still in play: a planned date inside the last 14 days — history is the Commitments page's business, not a nudge
    const stale = db.prepare(`SELECT m.consignment_uid uid, m.stage, m.planned_at, c.* FROM consignment_milestone m JOIN consignment c ON c.consignment_uid = m.consignment_uid WHERE c.client_id = ? AND c.status != 'closed' AND m.state = 'assumed' AND m.planned_at IS NOT NULL AND m.planned_at <= ? AND m.planned_at >= ? AND m.stage IN ('packing_list_ready','origin_cleared','dest_cleared','fc_receipt')`).all(client, CAL.ymd(new Date(t.getTime() - 90 * 60000)), CAL.ymd(new Date(t.getTime() - 14 * 86400000)));
    const ORDER = ['packing_list_ready', 'origin_cleared', 'departed', 'arrived', 'dest_cleared', 'fc_receipt'];
    for (const s of stale) {
      // a stage the movement has already passed (a later one confirmed or tracked) is not worth a nudge — the record is behind, not the box
      const later = db.prepare(`SELECT 1 FROM consignment_milestone WHERE consignment_uid = ? AND state != 'assumed' AND stage IN (${ORDER.slice(ORDER.indexOf(s.stage) + 1).map(() => '?').join(',') || "''"})`).get(s.uid, ...ORDER.slice(ORDER.indexOf(s.stage) + 1)); if (later) continue;
      const key = `nudge:${s.uid}:${s.stage}`; if (did(client, 'transit', key)) continue; const cfg = mailCfg(client); const ours = ['dest_cleared', 'fc_receipt'].includes(s.stage); const to = parseEmailList((ours ? cfg.internal_to : (cfg.partner_to || cfg.internal_to)) || '');
      const who = nameOf(s), what = STAGE_WORDS[s.stage] || s.stage.replace(/_/g, ' ');
      const subject = `${who}: ${what} was planned for ${dayWord(s.planned_at)} — please confirm or amend`;
      const r = await act(client, { category: 'transit.milestone_nudge', agent: 'Transit', subject_type: 'consignment', subject_id: s.uid, action: `Ask ${ours ? 'the team' : 'the partner'} to confirm "${what}" on ${who}`, reasoning: `Planned ${dayWord(s.planned_at)}; nothing recorded 90 min after. Milestones must be logged within 2 h (A13).`, exec: { kind: 'mail', to, subject, html: `<p style="font-family:sans-serif;font-size:14px">${esc(subject)}.<br><span style="color:#6E6E73;font-size:12px">Transit Movements → ${esc(s.reference || who)} → Confirm or Amend a date.</span></p>`, tag: 'milestone_nudge' }, run: async () => { if (!to.length) throw new Error('no recipients'); await sendViaResend({ from: FROM(), to, subject, html: `<p style="font-family:sans-serif;font-size:14px">${esc(subject)}.</p>`, text: subject }); } });
      mark(client, 'transit', key, r.receipt); out.push({ nudge: s.uid, stage: s.stage, ...r });
    }
    return out;
  }

  // ═══ Triage agent: inbound mail from a known person → a case ═══
  async function triageInbound(m) {
    const client = m.client; if (!client) return null; const urgent = /urgent|asap|critical|immediately|today/i.test(m.subject + ' ' + String(m.text || '').slice(0, 300));
    const body = { kind: 'support', priority: urgent ? 'P1' : 'P3', title: str(m.subject).slice(0, 180) || 'Email from ' + m.from, body: str(m.text).slice(0, 4000), requester_email: m.from, requester_org: m.persona === 'partner' ? 'partner' : 'client', channel: 'mail', meta: { resend_id: m.resend_id } };
    const r = await act(client, { category: 'triage.case', agent: 'Triage', subject_type: 'mail', subject_id: m.resend_id, action: `Open a ${body.priority} support case from ${m.from}: ${body.title}`, reasoning: urgent ? 'Reads urgent' : 'Unmatched mail from a known person', exec: { kind: 'case', body }, run: async () => { cases.open(client, body, { user: 'pulse', org: 'internal', source: 'pulse' }); } });
    return r;
  }

  // ═══ the scheduler ═══
  let _settle = null; const setSettle = (s) => { _settle = s; };
  let _dock = null; const setDock = (d) => { _dock = d; };
  let _customs = null; const setCustoms = (c) => { _customs = c; };
  const customsAgent = async (client, t) => _customs ? _customs.tick(client, t.toISOString()) : { skipped: 'no_customs' };
  const deliveryAgent = async (client, t) => _dock ? _dock.tick(client, t.toISOString()) : { skipped: 'no_dock' };
  const scorecardAgent = async (client, t) => _settle ? _settle.tick(client, t.toISOString()) : { skipped: 'no_settlement' };
  async function run(opts) {
    const t = opts && opts.as_of ? new Date(opts.as_of) : new Date(); const only = opts && opts.client ? [String(opts.client).toUpperCase()] : clients(); const out = {};
    for (const client of only) {
      out[client] = {};
      for (const [name, fn] of [['plan', planAgent], ['vendor', vendorAgent], ['transit', transitAgent], ['scorecard', scorecardAgent], ['delivery', deliveryAgent], ['customs', customsAgent]]) { if (opts && opts.agent && opts.agent !== name) continue; try { out[client][name] = await fn(client, t); } catch (e) { out[client][name] = { error: e.message }; L.warn(`[agents] ${name} ${client}: ${e.message}`); } }
    }
    try { out.escalation = await escalation.tick(opts && opts.as_of); } catch (e) { out.escalation = { error: e.message }; }
    return out;
  }
  // once, after this deploy: the nudges already queued carry uids and reach back months — retire them; the next tick re-raises the live ones in words
  try { if (!db.prepare(`SELECT 1 FROM agent_run WHERE key = 'migrate:nudge_wording_v2'`).get()) {
    db.prepare(`UPDATE pulse_receipt SET status = 'expired', note = 'retired: rewritten with the movement name; re-raised if still in play' WHERE category = 'transit.milestone_nudge' AND status = 'proposed'`).run();
    db.prepare(`DELETE FROM agent_run WHERE agent = 'transit' AND key LIKE 'nudge:%'`).run();
    db.prepare(`INSERT OR IGNORE INTO agent_run (client_id, agent, key, at) VALUES ('*', 'transit', 'migrate:nudge_wording_v2', ?)`).run(now()); } } catch (e) { L.warn('[agents] nudge migration ' + e.message); }
  // Dec 2026: proposals raised again every tick for the same subject — keep the earliest open one per subject, retire the rest
  try { if (!db.prepare(`SELECT 1 FROM agent_run WHERE client_id = '__meta' AND agent = 'migrate' AND key = 'dedupe_open_proposals_v1'`).get()) {
    const n = db.prepare(`UPDATE pulse_receipt SET status = 'expired', note = 'retired: duplicate of an earlier open proposal for the same subject' WHERE status = 'proposed' AND subject_id IS NOT NULL AND id NOT IN (SELECT MIN(id) FROM pulse_receipt WHERE status = 'proposed' AND subject_id IS NOT NULL GROUP BY client_id, category, subject_type, subject_id)`).run().changes;
    db.prepare(`INSERT OR IGNORE INTO agent_run (client_id, agent, key, at) VALUES ('__meta','migrate','dedupe_open_proposals_v1',?)`).run(now());
    if (n) L.log('[agents] retired ' + n + ' duplicate open proposal(s)'); } } catch (e) { L.warn('[agents] proposal dedupe ' + e.message); }
  let timer = null; function start() { if (process.env.AGENTS_TIMER === 'off') return; timer = setInterval(() => run().catch(() => {}), 10 * 60 * 1000); timer.unref(); }
  return { run, start, act, execute, triageInbound, RULES, planAgent, vendorAgent, transitAgent, setSettle, setDock, setCustoms };
};
