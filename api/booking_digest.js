/* ── Pinpoint: the daily digest, per client ──
   One mail a morning, built from the same data as the Dashboard: a short Pulse note on top, then
   the exceptions (your decision / documents / pickup / container / hold / late) each with who
   moves it, then what is moving. Pickup wording; no partner names, no cost, no margin — it is the
   client's view (forClient) all the way down.

   Cadence (per client, Finance → Clients → Rules): digest on/off and the hour, Sydney time.
   Sent on a weekday morning when something needs attention; every Monday regardless, so a quiet
   week still says "everything on plan". VelOzity's inbox for the client is copied.

   Routes
     POST /bookings/digest/run[?client=X][&force=1][&dryRun=1]   cron (x-lane-cron-secret) or VelOzity staff.
          No client: every client with the digest on whose hour it is (force ignores the hour and the
          "something to say" test). dryRun builds and logs, sends nothing.
     GET  /bookings/digest/preview?client=X                       the HTML, VelOzity staff.
   Scheduler: in-process, every 10 minutes, unless DIGEST_SCHEDULE=off (tests). One send per client
   per Sydney day (digest_run table), so a restart never doubles a morning. */
'use strict';

module.exports = function ({ express, db, authenticateRequest, requireInternalOrg, auditLog, writeOpLimiter, log, mail, mailCfg, rules, dashboardData, appBase, esc, getAnthropic, clients }) {
  db.exec(`CREATE TABLE IF NOT EXISTS digest_run (client_id TEXT NOT NULL, day TEXT NOT NULL, sent_at TEXT NOT NULL, to_list TEXT, subject TEXT, items INTEGER, exceptions INTEGER, narrative_source TEXT, status TEXT, PRIMARY KEY (client_id, day))`);
  const warn = (m) => (log || console).warn('[digest] ' + m);
  const SYD = 'Australia/Sydney';
  const sydDay = (d) => new Intl.DateTimeFormat('en-CA', { timeZone: SYD, year: 'numeric', month: '2-digit', day: '2-digit' }).format(d || new Date());
  const sydHour = (d) => Number(new Intl.DateTimeFormat('en-AU', { timeZone: SYD, hour: 'numeric', hour12: false }).format(d || new Date())) % 24;
  const sydDow = (d) => new Intl.DateTimeFormat('en-US', { timeZone: SYD, weekday: 'short' }).format(d || new Date());
  const dmy = (iso) => { if (!iso) return '—'; const d = new Date(String(iso).slice(0, 10) + 'T00:00:00Z'); return isNaN(d) ? String(iso).slice(0, 10) : d.toLocaleDateString('en-AU', { day: 'numeric', month: 'short', timeZone: 'UTC' }); };
  const nf = (n) => Number(n || 0).toLocaleString('en-AU');

  // ── the facts ──
  async function build(client) {
    const d = await dashboardData(client, false);
    const ex = d.exceptions || []; const items = d.items || [];
    const OWNER = { client: 'you', velozity: 'VelOzity', partner: 'VelOzity' };   // the partner is never named to the client
    const KIND = { decision: 'Your decision', pricing: 'Pricing', needby: 'Need-by', pickup: 'Pickup', documents: 'Documents', container: 'Container', hold: 'Hold', late: 'Late' };
    const moving = items.filter(i => i.track && !i.track.stages[5].actual).map(i => { const s = i.track.stages; const cur = i.track.current; const at = cur >= s.length ? s[s.length - 1] : s[cur]; return { ref: i.ref, id: i.id, from: (i.pickups || []).map(p => p.name).filter(Boolean).join(', '), to: i.delivery && i.delivery.name, mode: i.mode, stage: cur === 0 ? 'to pick up' : s[cur - 1].label.toLowerCase(), next: at ? `${at.label.toLowerCase()} ${dmy(at.planned)}` : '', eta: i.track.expected_delivery, outlook: i.track.outlook, docs: i.documents }; });
    const waiting = items.filter(i => !i.track).map(i => ({ ref: i.ref, id: i.id, status: i.status, from: (i.pickups || []).map(p => p.name).filter(Boolean).join(', '), ready: i.goods_ready_date, need_by: i.need_by_date, price: i.price_amount }));
    const delivered = items.filter(i => i.track && i.track.stages[5].actual && d.today && (new Date(d.today) - new Date(i.track.stages[5].actual)) / 864e5 <= 7).map(i => ({ ref: i.ref, on: i.track.stages[5].actual, outlook: i.track.outlook }));
    const P = d.products || {}; const landing = (P.landing || []).slice(0, 6); const late = (P.late || []).slice(0, 5);
    return { client, today: d.today, tiles: d.tiles || {}, exceptions: ex.map(x => ({ ...x, kind_label: KIND[x.kind] || x.kind, owner_label: OWNER[x.owner] || x.owner })), moving, waiting, delivered, landing, late, reasons: P.reasons || [], has_news: ex.length > 0 };
  }

  // ── the note on top: Pulse if it can, a template if not ──
  function templateNote(f) {
    const b = [];
    if (!f.exceptions.length) b.push(`Everything is on plan: ${f.moving.length} booking${f.moving.length === 1 ? '' : 's'} moving, nothing waiting on anyone.`);
    const yours = f.exceptions.filter(x => x.owner === 'client'); if (yours.length) b.push(`${yours.length} thing${yours.length === 1 ? '' : 's'} need${yours.length === 1 ? 's' : ''} you: ${[...new Set(yours.map(x => x.kind_label.toLowerCase()))].join(', ')}.`);
    const ours = f.exceptions.filter(x => x.owner !== 'client'); if (ours.length) b.push(`VelOzity is working ${ours.length} item${ours.length === 1 ? '' : 's'}: ${[...new Set(ours.map(x => x.kind_label.toLowerCase()))].join(', ')}.`);
    if (f.tiles.behind) b.push(`${f.tiles.behind} booking${f.tiles.behind === 1 ? ' is' : 's are'} behind the need-by date, the worst by ${f.tiles.worst_days} day${f.tiles.worst_days === 1 ? '' : 's'}.`);
    return b.slice(0, 4);
  }
  async function note(f) {
    const fallback = templateNote(f);
    if (String(process.env.PULSE_DISABLED || '') === '1' || !process.env.ANTHROPIC_API_KEY || typeof getAnthropic !== 'function') return { bullets: fallback, source: 'template' };
    const facts = { today: f.today, tiles: f.tiles, exceptions: f.exceptions.map(x => ({ kind: x.kind_label, title: x.title, detail: x.detail, next: x.next, owner: x.owner_label, booking: x.ref })), moving: f.moving.map(m => ({ booking: m.ref, from: m.from, mode: m.mode, stage: m.stage, next: m.next, outlook: m.outlook, documents: m.docs ? `${m.docs.done} of ${m.docs.required}` : null })), waiting: f.waiting, landing_products: f.landing, late_products: f.late, late_reasons: f.reasons };
    const prompt = `You are VelOzity's operations lead writing the morning note to a client's supply chain team about their door-to-door inbound freight (bookings VelOzity picks up from the client's suppliers and delivers to the client's DC in Australia). Write 2-4 bullet points, each "- " on its own line, one or two sentences each.
Say what needs the reader's decision first, then what VelOzity is handling, then anything landing soon. Use only the facts below. Never name a carrier, forwarder or partner — VelOzity does the work. Never mention cost, margin or price other than that a price is ready to accept. No hedging (might, possibly, may, perhaps). No greeting, no sign-off, no headers. If everything is on plan, one bullet saying so and one on what lands next.
Facts (JSON):
${JSON.stringify(facts).slice(0, 12000)}
Write only the bullets.`;
    try {
      const ctl = new AbortController(); const to = setTimeout(() => ctl.abort(), 20000);
      const resp = await getAnthropic().messages.create({ model: 'claude-sonnet-4-6', max_tokens: 400, messages: [{ role: 'user', content: prompt }] }, { signal: ctl.signal }); clearTimeout(to);
      const text = String((resp && resp.content && resp.content[0] && resp.content[0].text) || '').trim();
      const bullets = text.split('\n').map(l => l.replace(/^\s*[-•]\s*/, '').trim()).filter(Boolean).slice(0, 4);
      if (!bullets.length || /\b(might|possibly|perhaps|maybe)\b/i.test(text) || /\b(kerry|forwarder|partner|margin|cost)\b/i.test(text) || text.length > 1100) return { bullets: fallback, source: 'template_after_pulse' };
      return { bullets, source: 'pulse' };
    } catch (e) { warn('pulse note failed: ' + e.message); return { bullets: fallback, source: 'template_after_pulse' }; }
  }

  // ── the mail ──
  const ACC = { decision: '#990033', pricing: '#2F6FED', needby: '#F5BD25', pickup: '#F5BD25', documents: '#F5BD25', container: '#F5BD25', hold: '#E24B4A', late: '#E24B4A' };
  function html(f, n) {
    const app = appBase(); const link = (id) => app ? `${app}/#bookings/${encodeURIComponent(id)}` : null;
    const refA = (ref, id) => link(id) ? `<a href="${esc(link(id))}" style="color:#990033;text-decoration:none;font-weight:600;">${esc(ref)}</a>` : `<b>${esc(ref)}</b>`;
    const sec = (t, body) => `<div style="margin-top:20px;"><div style="font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:#6E6E73;font-weight:700;margin-bottom:8px;">${esc(t)}</div>${body}</div>`;
    const tiles = [['Awaiting price', f.tiles.awaiting_price], ['To accept', f.tiles.to_accept], ['In transit', f.tiles.in_transit], ['Behind', f.tiles.behind]].map(([k, v]) => `<td style="padding:10px 12px;border:.5px solid rgba(0,0,0,.08);border-radius:10px;background:#FAFAF8;"><div style="font-size:10px;color:#6E6E73;text-transform:uppercase;letter-spacing:.06em;">${k}</div><div style="font-size:20px;font-weight:700;color:${k === 'Behind' && v ? '#990033' : '#1C1C1E'};">${nf(v)}</div></td>`).join('<td style="width:8px;"></td>');
    const exc = f.exceptions.length ? f.exceptions.map(x => `<div style="border-left:3px solid ${ACC[x.kind] || '#990033'};padding:8px 12px;margin-bottom:8px;background:#fff;border-radius:0 8px 8px 0;border-top:.5px solid rgba(0,0,0,.06);border-right:.5px solid rgba(0,0,0,.06);border-bottom:.5px solid rgba(0,0,0,.06);"><div style="font-size:10px;color:#6E6E73;text-transform:uppercase;letter-spacing:.06em;">${esc(x.kind_label)} · ${refA(x.ref, x.booking_id)}</div><div style="font-size:13px;font-weight:600;color:#1C1C1E;margin-top:2px;">${esc(x.title)}</div><div style="font-size:12px;color:#6E6E73;">${esc(x.detail || '')}</div><div style="font-size:12px;color:#1C1C1E;margin-top:4px;">${esc(x.next || '')} <span style="color:#990033;font-weight:600;">— ${esc(x.owner_label)}</span></div></div>`).join('')
      : `<div style="font-size:13px;color:#3E6B12;background:rgba(200,249,2,.18);border-radius:8px;padding:10px 12px;">Everything on plan — nothing waiting on anyone.</div>`;
    const mov = f.moving.length ? `<table style="width:100%;border-collapse:collapse;font-size:12.5px;">${f.moving.map(m => `<tr><td style="padding:6px 0;border-bottom:.5px solid rgba(0,0,0,.06);white-space:nowrap;">${refA(m.ref, m.id)}</td><td style="padding:6px 8px;border-bottom:.5px solid rgba(0,0,0,.06);color:#6E6E73;">${esc(m.from)} → ${esc(m.to || '')}</td><td style="padding:6px 8px;border-bottom:.5px solid rgba(0,0,0,.06);">${esc(m.stage)}${m.docs && m.docs.required && !m.docs.complete ? ` <span style="color:#B08400;">· docs ${m.docs.done}/${m.docs.required}</span>` : ''}</td><td style="padding:6px 8px;border-bottom:.5px solid rgba(0,0,0,.06);color:#6E6E73;white-space:nowrap;">next ${esc(m.next)}</td><td style="padding:6px 0;border-bottom:.5px solid rgba(0,0,0,.06);text-align:right;white-space:nowrap;color:${/behind|late/.test(m.outlook) ? '#990033' : '#1C1C1E'};">${m.eta ? dmy(m.eta) : ''} <span style="font-size:11px;color:#6E6E73;">${esc(m.outlook)}</span></td></tr>`).join('')}</table>` : `<div style="font-size:12.5px;color:#8E8E93;">Nothing on the way.</div>`;
    const wait = f.waiting.length ? `<table style="width:100%;border-collapse:collapse;font-size:12.5px;">${f.waiting.map(w => `<tr><td style="padding:6px 0;border-bottom:.5px solid rgba(0,0,0,.06);white-space:nowrap;">${refA(w.ref, w.id)}</td><td style="padding:6px 8px;border-bottom:.5px solid rgba(0,0,0,.06);color:#6E6E73;">${esc(w.from)}</td><td style="padding:6px 8px;border-bottom:.5px solid rgba(0,0,0,.06);">${w.status === 'released' ? 'price ready — accept to go ahead' : 'pricing in progress'}</td><td style="padding:6px 0;border-bottom:.5px solid rgba(0,0,0,.06);text-align:right;color:#6E6E73;white-space:nowrap;">ready ${dmy(w.ready)}${w.need_by ? ' · needed ' + dmy(w.need_by) : ''}</td></tr>`).join('')}</table>` : '';
    const land = f.landing.length ? `<table style="width:100%;border-collapse:collapse;font-size:12.5px;">${f.landing.map(p => `<tr><td style="padding:5px 0;border-bottom:.5px solid rgba(0,0,0,.06);">${esc(p.description || p.sku_code || p.key || '')}</td><td style="padding:5px 8px;border-bottom:.5px solid rgba(0,0,0,.06);color:#6E6E73;text-align:right;white-space:nowrap;">${nf(p.by_stage && p.by_stage.landing || p.units)} units</td><td style="padding:5px 0;border-bottom:.5px solid rgba(0,0,0,.06);text-align:right;white-space:nowrap;">${dmy(p.landing_date)}</td></tr>`).join('')}</table>` : '';
    const dlv = f.delivered.length ? `<div style="font-size:12.5px;color:#6E6E73;">${f.delivered.map(x => `${esc(x.ref)} ${dmy(x.on)}${/late/.test(x.outlook) ? ` <span style="color:#990033;">(${esc(x.outlook)})</span>` : ''}`).join(' · ')}</div>` : '';
    return `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;background:#F5F5F7;padding:24px;"><div style="max-width:640px;margin:0 auto;background:#fff;border-radius:14px;padding:22px 24px;border:.5px solid rgba(0,0,0,.08);">
      <div style="font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:#990033;font-weight:700;">VelOzity Pinpoint · Daily</div>
      <h2 style="margin:6px 0 4px;font-size:18px;color:#1C1C1E;">Your inbound freight — ${esc(dmy(f.today))}</h2>
      <div style="font-size:11px;color:#8E8E93;">${esc(f.client)} · ${f.moving.length} moving · ${f.waiting.length} being priced or to accept</div>
      <ul style="margin:14px 0 0;padding-left:18px;font-size:13.5px;line-height:1.5;color:#1C1C1E;">${n.bullets.map(b => `<li style="margin-bottom:4px;">${esc(b)}</li>`).join('')}</ul>
      <table style="width:100%;border-collapse:separate;margin-top:16px;"><tr>${tiles}</tr></table>
      ${sec('Needs attention', exc)}
      ${sec('On the way', mov)}
      ${wait ? sec('Before it moves', wait) : ''}
      ${land ? sec('Landing next', land) : ''}
      ${dlv ? sec('Delivered this week', dlv) : ''}
      ${app ? `<div style="margin-top:18px;font-size:12.5px;"><a href="${esc(app)}/#home" style="color:#990033;font-weight:600;text-decoration:none;">Open the dashboard →</a></div>` : ''}
      <div style="margin-top:18px;font-size:11px;color:#AEAEB2;">Sent by Pinpoint each morning when something needs attention, and on Mondays. Reply to your VelOzity contact, not to this address.</div></div></div>`;
  }
  function text(f, n) { return [`Your inbound freight — ${dmy(f.today)}`, '', ...n.bullets.map(b => '- ' + b), '', 'Needs attention:', ...(f.exceptions.length ? f.exceptions.map(x => `${x.kind_label} · ${x.ref}: ${x.title} — ${x.next} (${x.owner_label})`) : ['everything on plan']), '', 'On the way:', ...f.moving.map(m => `${m.ref} ${m.from} → ${m.to || ''}: ${m.stage}, next ${m.next}, ${m.outlook}`)].join('\n'); }
  function subject(f) { const y = f.exceptions.filter(x => x.owner === 'client').length; return `Your inbound freight — ${dmy(f.today)}${y ? ` · ${y} need${y === 1 ? 's' : ''} your decision` : f.exceptions.length ? ` · ${f.exceptions.length} being worked` : ' · on plan'}`; }

  // ── sending ──
  async function sendFor(client, opts) {
    const o = opts || {}; const R = rules(client); const day = sydDay();
    if (!o.force && !R.digest) return { client, skipped: 'digest off' };
    if (!o.force && db.prepare('SELECT 1 x FROM digest_run WHERE client_id = ? AND day = ? AND status = ?').get(client, day, 'sent')) return { client, skipped: 'already sent today' };
    const f = await build(client);
    const monday = sydDow() === 'Mon';
    if (!o.force && !f.has_news && !monday) return { client, skipped: 'nothing to say (not Monday)' };
    if (!f.moving.length && !f.waiting.length && !f.exceptions.length && !o.force) return { client, skipped: 'no live bookings' };
    const n = await note(f); const cfg = mailCfg(client); const to = [cfg.client_to, cfg.internal_to].filter(Boolean).join(',');
    const subj = subject(f); const h = html(f, n);
    if (o.dryRun) return { client, dry_run: true, to, subject: subj, items: f.moving.length + f.waiting.length, exceptions: f.exceptions.length, narrative_source: n.source, html: o.withHtml ? h : undefined };
    const r = await mail(to, subj, h, text(f, n), client);
    const status = r.id ? 'sent' : r.skipped ? 'skipped: ' + r.reason : 'failed';
    db.prepare('INSERT INTO digest_run (client_id, day, sent_at, to_list, subject, items, exceptions, narrative_source, status) VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT(client_id, day) DO UPDATE SET sent_at=excluded.sent_at, to_list=excluded.to_list, subject=excluded.subject, items=excluded.items, exceptions=excluded.exceptions, narrative_source=excluded.narrative_source, status=excluded.status').run(client, day, new Date().toISOString(), to, subj, f.moving.length + f.waiting.length, f.exceptions.length, n.source, status);
    return { client, to, subject: subj, status, items: f.moving.length + f.waiting.length, exceptions: f.exceptions.length, narrative_source: n.source, id: r.id || null };
  }
  async function runDue(opts) {
    const o = opts || {}; const out = []; const hr = sydHour();
    for (const c of clients()) { const R = rules(c); if (!R.digest) continue; if (!o.force && Number(R.digest_hour) !== hr) { out.push({ client: c, skipped: `not its hour (${R.digest_hour}:00 Sydney)` }); continue; } try { out.push(await sendFor(c, o)); } catch (e) { warn(c + ': ' + e.message); out.push({ client: c, error: e.message }); } }
    return out;
  }

  // ── routes ──
  const router = express.Router();
  const cronOrStaff = (req, res, next) => { const s = process.env.LANE_CRON_SECRET; if (s && req.headers['x-lane-cron-secret'] === s) { req.digestCron = true; return next(); } return authenticateRequest(req, res, (e) => e ? next(e) : requireInternalOrg(req, res, next)); };
  router.post('/run', cronOrStaff, writeOpLimiter, auditLog('booking_digest_run'), async (req, res) => {
    try { const force = String(req.query.force || '') === '1', dryRun = String(req.query.dryRun || '') === '1'; const client = String(req.query.client || '').trim().toUpperCase();
      const r = client ? [await sendFor(client, { force, dryRun })] : await runDue({ force, dryRun }); res.json({ ok: true, sydney_hour: sydHour(), results: r }); }
    catch (e) { (log || console).error('[digest] run', e); res.status(500).json({ error: String(e.message || e) }); }
  });
  router.get('/preview', authenticateRequest, requireInternalOrg, auditLog('booking_digest_preview'), async (req, res) => {
    try { const client = String(req.query.client || '').trim().toUpperCase(); if (!client) return res.status(400).json({ error: 'client' }); const f = await build(client); const n = await note(f); res.setHeader('Content-Type', 'text/html; charset=utf-8'); res.send(`<!doctype html><title>Digest · ${esc(client)}</title>` + html(f, n)); }
    catch (e) { res.status(500).json({ error: String(e.message || e) }); }
  });
  router.get('/status', authenticateRequest, requireInternalOrg, (req, res) => { res.json({ sydney_hour: sydHour(), sydney_day: sydDay(), runs: db.prepare('SELECT * FROM digest_run ORDER BY sent_at DESC LIMIT 30').all() }); });

  // ── the scheduler ──
  if (process.env.DIGEST_SCHEDULE !== 'off') { setInterval(() => { runDue().then(r => { const sent = r.filter(x => x.status === 'sent'); if (sent.length) (log || console).log('[digest] sent: ' + sent.map(x => x.client).join(', ')); }).catch(e => warn('tick ' + e.message)); }, 10 * 60 * 1000).unref(); }

  router._internals = { build, note, html, subject, sendFor, runDue, templateNote };
  return router;
};
