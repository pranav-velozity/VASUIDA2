/* ── VelOzity Pinpoint — the client is told the moment a delay is registered ──
   The daily tracker summarises; this is the record. When the carrier trail moves a movement's
   FC date later than the date first promised — or later again, once it is already late — one
   mail goes to the client's list, from the Pulse address, with the reason the trail gives.
   Every mail is logged against the consignment (consignment_notification, as the manual
   "Send notification" is), so the timeline and the daily tracker can both say "told 14 Dec".

   What does and does not mail, stated plainly:
     · later than first promised, or later than the date the client was last told   → mails
     · earlier, or a wobble that stays inside the promised date                      → no mail
       (the daily tracker still reports it as a change)
     · delivered movements, and movements with no first promise on record            → no mail
     · a movement already late when the alerts are switched on                       → recorded
       as the baseline, not mailed; only a further slip mails

   Events within a window (DELAY_ALERT_WINDOW_MIN, default 15) fold into one mail: a
   transshipment event and the revised arrival usually land seconds apart.

   Environment:
     DELAY_ALERTS=true              switch on; off, everything is recorded and nothing is sent
     DELAY_ALERT_FROM               pulseAI@velozity.au once verified; falls back to the tracker's from
     DELAY_ALERT_TO / _CC           the client list; fall back to ELEVATE_TO / ELEVATE_CC
     DELAY_ALERT_REPLY_TO           where a reply lands (operations@); falls back to the from
     DELAY_ALERT_WINDOW_MIN         the folding window, minutes

   Nothing here names the tracking provider: the client reads "the carrier". */
'use strict';

module.exports = function delayAlerts(deps) {
  const { db, sendViaResend, reasons, logger } = deps;
  const SPINE = deps.spine || null;
  const log = logger || console;
  const DAY = 86400000;
  const ymd = (v) => { const s = v == null ? '' : String(v); return /^\d{4}-\d{2}-\d{2}/.test(s) ? s.slice(0, 10) : null; };
  const dayDiff = (a, b) => { a = ymd(a); b = ymd(b); if (!a || !b) return null; return Math.round((Date.parse(b + 'T00:00:00Z') - Date.parse(a + 'T00:00:00Z')) / DAY); };
  const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  const fmtDay = (v) => { const s = ymd(v); if (!s) return '—'; return `${Number(s.slice(8, 10))} ${MONTHS[Number(s.slice(5, 7)) - 1]}`; };
  const fmtLong = (v) => { const s = ymd(v); if (!s) return '—'; const d = new Date(s + 'T00:00:00Z'); return `${['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'][d.getUTCDay()]} ${Number(s.slice(8, 10))} ${MONTHS[d.getUTCMonth()]} ${d.getUTCFullYear()}`; };
  const esc = (s) => String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;');
  const plural = (n, w) => `${n} ${w}${Math.abs(n) === 1 ? '' : 's'}`;
  const APP_URL = String(process.env.ELEVATE_APP_URL || 'https://pinpoint.velozity.com.au').replace(/\/+$/, '');
  const movementUrl = (uid) => `${APP_URL}/?mv=${encodeURIComponent(uid)}#map`;
  const enabled = () => /^(1|true|yes|on)$/i.test(String(process.env.DELAY_ALERTS || ''));
  const windowMs = () => { const v = process.env.DELAY_ALERT_WINDOW_MIN; const n = v === '' || v == null ? 15 : Number(v); return Math.max(0, Number.isFinite(n) ? n : 15) * 60000; };

  db.exec(`
    CREATE TABLE IF NOT EXISTS delay_alert (
      id              INTEGER PRIMARY KEY AUTOINCREMENT,
      client_id       TEXT NOT NULL,
      consignment_uid TEXT NOT NULL,
      registered_at   TEXT NOT NULL,
      trigger         TEXT,               -- the carrier event, 'baseline', 'manual'
      promised        TEXT,               -- the FC date first promised
      expected_before TEXT,               -- the FC date the client was last told (or the first promise)
      expected        TEXT NOT NULL,      -- the FC date now
      late_days       INTEGER NOT NULL,
      reason          TEXT,               -- the headline the trail gave
      short           TEXT,
      state           TEXT NOT NULL,      -- baseline | pending | sent | failed | skipped
      due_at          TEXT,
      sent_at         TEXT,
      to_json         TEXT,
      subject         TEXT,
      body            TEXT,
      resend_id       TEXT,
      error           TEXT
    );
    CREATE INDEX IF NOT EXISTS idx_delay_alert_uid ON delay_alert(consignment_uid, id);
    CREATE INDEX IF NOT EXISTS idx_delay_alert_state ON delay_alert(state, due_at);
  `);

  // Last mile (dock booking, delivery) lives in the week blob; the tracker module reads it.
  // Bound late because the tracker is mounted after this module.
  let _lastMile = () => ({});
  function setLastMile(fn) { if (typeof fn === 'function') _lastMile = fn; }

  // Drop A4 (Dec 2026): recipients come from the client's own mail set-up (Finance → Clients → Mail); the
  // environment lists only ever stand in for the one client they were set up for (ELEVATE_CLIENT, ICONIC),
  // so another client's delay can never go to that list. The mail goes from Pulse's mailbox with a Pulse
  // thread behind it, so "why is this late?" in reply lands with Pulse and is answered.
  const envClient = () => String(process.env.ELEVATE_CLIENT || 'ICONIC').toUpperCase();
  function recipients(client) {
    const split = (v) => String(v || '').split(/[\s,;]+/).map(x => x.trim()).filter(Boolean);
    let to = [], cc = [];
    try { const cm = db.prepare('SELECT client_to, internal_to FROM client_mail WHERE client_id = ?').get(client); if (cm) { to = split(cm.client_to); cc = split(cm.internal_to); } } catch (_) {}
    if (!to.length && String(client || '').toUpperCase() === envClient()) { to = split(process.env.DELAY_ALERT_TO || process.env.ELEVATE_TO); cc = split(process.env.DELAY_ALERT_CC || process.env.ELEVATE_CC); }
    const pulseFrom = (_pulse && _pulse.FROM && _pulse.FROM()) || null;
    const from = process.env.DELAY_ALERT_FROM || pulseFrom || process.env.ELEVATE_FROM || process.env.WEEKLY_REPORT_FROM || process.env.EXCEPTION_EMAIL_FROM || null;
    const replyTo = process.env.DELAY_ALERT_REPLY_TO || (pulseFrom ? pulseFrom.replace(/^.*<([^>]+)>.*$/, '$1') : from);
    return { to, cc, from, replyTo };
  }
  let _pulse = null; function setPulse(p) { _pulse = p || null; }

  function clientName(id) {
    try { const r = db.prepare('SELECT name FROM client WHERE id = ?').get(id); return (r && r.name) || id; } catch (_) { return id; }
  }

  // What the movement looks like now: the FC date the plan forecasts, firmer statements first.
  function position(c) {
    const ms = {};
    for (const r of db.prepare('SELECT * FROM consignment_milestone WHERE consignment_uid = ?').all(c.consignment_uid)) ms[r.stage] = r;
    const lm = _lastMile(c.facility, c.week_start, c.reference) || {};
    const delivered = ymd(lm.delivery_local || lm.delivered_at || lm.delivered_local) || ymd(ms.fc_receipt && ms.fc_receipt.actual_at) || null;
    const booked = ymd(lm.scheduled_for) || null;
    const forecast = ymd(ms.fc_receipt && ms.fc_receipt.planned_at) || null;
    const arrived = ymd(ms.arrived && ms.arrived.actual_at) || null;
    const departed = ymd(ms.departed && ms.departed.actual_at) || null;
    return { delivered, booked, forecast, expected: delivered || booked || forecast, arrived, departed,
             stage: delivered ? 'Delivered' : booked ? 'Dock booked' : arrived ? 'Landed' : departed ? 'Shipped' : 'Not yet departed' };
  }

  function lanes(uid) {
    try {
      return db.prepare('SELECT lane_key FROM consignment_lane WHERE consignment_uid = ?').all(uid).map(r => {
        const [supplier, zendesk] = String(r.lane_key).split('||'); return { supplier: (supplier || '').trim(), zendesk: (zendesk || '').trim() };
      });
    } catch (_) { return []; }
  }

  const lastRow = (uid) => db.prepare(`SELECT * FROM delay_alert WHERE consignment_uid = ? AND state IN ('baseline','pending','sent') ORDER BY id DESC LIMIT 1`).get(uid);

  /* register(uid, trigger, opts) — called whenever the carrier trail or the plan moved a
     movement. Decides whether this is a delay the client has not been told about, and queues
     it. opts.baseline = true records without mailing (go-live, or alerts switched off). */
  function register(uid, trigger, opts) {
    opts = opts || {};
    const c = db.prepare('SELECT * FROM consignment WHERE consignment_uid = ?').get(uid);
    if (!c) return { registered: false, why: 'no_consignment' };
    const promised = ymd(c.baseline_fc_at);
    if (!promised) return { registered: false, why: 'no_first_promise' };
    if (c.status === 'closed') return { registered: false, why: 'closed' };
    const pos = position(c);
    if (pos.delivered) return { registered: false, why: 'delivered' };
    if (!pos.expected) return { registered: false, why: 'no_forecast' };
    const late = dayDiff(promised, pos.expected);
    if (late == null || late <= 0) return { registered: false, why: 'not_late', late };
    const last = lastRow(uid);
    const before = last ? ymd(last.expected) : promised;
    // a pending mail for this movement absorbs anything up to and including its own date; a told date is the line otherwise
    if (last && pos.expected < ymd(last.expected)) return { registered: false, why: 'not_later_than_told', late, told: last.expected };
    if (last && pos.expected === ymd(last.expected) && last.state !== 'pending') return { registered: false, why: 'not_later_than_told', late, told: last.expected };

    let reason = null;
    try { reason = reasons ? reasons.explain(c, { expected: pos.expected, lastMile: { booked: pos.booked, delivered: pos.delivered } }) : null; } catch (e) { reason = null; }
    const now = new Date();
    const silent = !!opts.baseline || !enabled();
    const rec = { client: c.client_id, uid, at: now.toISOString(), trigger: trigger || null, promised, before, expected: pos.expected, late,
                  reason: reason && reason.headline || null, short: reason && reason.short || null,
                  state: silent ? 'baseline' : 'pending', due: silent ? null : new Date(now.getTime() + windowMs()).toISOString() };
    // Fold into a pending mail for the same movement rather than queueing a second one.
    if (last && last.state === 'pending') {
      db.prepare(`UPDATE delay_alert SET trigger = ?, expected = ?, late_days = ?, reason = ?, short = ?, registered_at = ? WHERE id = ?`)
        .run(rec.trigger, rec.expected, rec.late, rec.reason, rec.short, rec.at, last.id);
      return { registered: true, folded: true, id: last.id, late, expected: pos.expected };
    }
    const info = db.prepare(`INSERT INTO delay_alert (client_id, consignment_uid, registered_at, trigger, promised, expected_before, expected, late_days, reason, short, state, due_at)
                             VALUES (@client, @uid, @at, @trigger, @promised, @before, @expected, @late, @reason, @short, @state, @due)`).run(rec);
    try { if (SPINE) SPINE.emit('delay.registered', { type: 'consignment', id: uid, week: c.week_start || null }, { client: rec.client, source: 'system', actor: 'pinpoint', payload: { trigger, promised, expected: pos.expected, late_days: late, reason: rec.reason || null, short: rec.short || null } }); } catch (_) {}
    return { registered: true, id: info.lastInsertRowid, state: rec.state, late, expected: pos.expected, reason: rec.reason };
  }

  // Go-live: whatever is late today is the baseline. Only a further slip mails.
  function baselineAll() {
    let n = 0;
    try {
      for (const r of db.prepare(`SELECT consignment_uid FROM consignment WHERE baseline_fc_at IS NOT NULL AND status != 'closed'`).all()) {
        if (lastRow(r.consignment_uid)) continue;
        const out = register(r.consignment_uid, 'baseline', { baseline: true }); if (out.registered) n++;
      }
    } catch (e) { log.warn('[delay-alerts] baseline:', e.message); }
    return n;
  }

  function compose(row, c) {
    const client = clientName(c.client_id);
    const ls = lanes(c.consignment_uid);
    const zendesks = [...new Set(ls.map(l => l.zendesk).filter(Boolean))];
    const suppliers = [...new Set(ls.map(l => l.supplier).filter(Boolean))];
    const ref = c.reference || c.consignment_uid;
    const pos = position(c);
    const what = `${c.mode === 'Air' ? 'Air shipment' : 'Container'} ${ref}${c.vessel ? ` on ${c.vessel}` : ''}`;
    const subject = `${client} — ${ref} now expected at the FC ${fmtDay(row.expected)} (+${plural(row.late_days, 'day')} vs ${fmtDay(row.promised)})${row.short ? ` — ${row.short}` : ''}`;
    const reasonLine = row.reason || 'The carrier has revised the plan; the reason is being confirmed and will follow in the daily tracker.';
    const text = [
      `${client} — delay registered ${fmtLong(row.registered_at)}`, '',
      `${what}${zendesks.length ? ` · Zendesk ${zendesks.join(', ')}` : ''}${suppliers.length ? ` · ${suppliers.join(', ')}` : ''}`,
      `Ex-factory week ${ymd(c.week_start)} · now ${pos.stage.toLowerCase()}`, '',
      `Delivery to the FC: first promised ${fmtDay(row.promised)}${row.expected_before && row.expected_before !== row.promised ? `, last advised ${fmtDay(row.expected_before)}` : ''}, now expected ${fmtDay(row.expected)} — ${plural(row.late_days, 'day')} later than first promised.`, '',
      `Why: ${reasonLine}`, '',
      `Live position: ${movementUrl(c.consignment_uid)}`, '',
      `This note is sent the moment a delay is registered. The daily FF tracker carries every open delay with its reason.`,
    ].join('\n');
    const html = `
      <div style="font-family:-apple-system,Segoe UI,sans-serif;color:#1C1C1E;max-width:640px;">
        <div style="font-size:11px;font-weight:700;letter-spacing:.08em;text-transform:uppercase;color:#990033;">Delay registered · ${esc(fmtLong(row.registered_at))}</div>
        <div style="font-size:18px;font-weight:700;margin-top:4px;">${esc(ref)} now expected at the FC <span style="color:#990033;">${esc(fmtDay(row.expected))}</span></div>
        <div style="font-size:13px;color:#6E6E73;margin-top:2px;">${esc(what)}${zendesks.length ? ` · Zendesk ${esc(zendesks.join(', '))}` : ''}${suppliers.length ? ` · ${esc(suppliers.join(', '))}` : ''} · ex-factory week ${esc(ymd(c.week_start))} · now ${esc(pos.stage.toLowerCase())}</div>
        <table role="presentation" cellspacing="0" cellpadding="0" style="margin:16px 0;font-size:13px;border-collapse:collapse;">
          <tr><td style="padding:6px 14px 6px 0;color:#6E6E73;">First promised</td><td style="padding:6px 0;">${esc(fmtDay(row.promised))}</td></tr>
          ${row.expected_before && row.expected_before !== row.promised ? `<tr><td style="padding:6px 14px 6px 0;color:#6E6E73;">Last advised</td><td style="padding:6px 0;">${esc(fmtDay(row.expected_before))}</td></tr>` : ''}
          <tr><td style="padding:6px 14px 6px 0;color:#6E6E73;">Now expected</td><td style="padding:6px 0;font-weight:700;">${esc(fmtDay(row.expected))} <span style="color:#990033;">+${esc(plural(row.late_days, 'day'))}</span></td></tr>
        </table>
        <div style="font-size:14px;line-height:1.55;padding:12px 14px;background:#F7F7F5;border-radius:8px;"><b>Why.</b> ${esc(reasonLine)}</div>
        <table role="presentation" cellspacing="0" cellpadding="0" style="margin:16px 0 12px;"><tr>
          <td style="background:#1C1C1E;border-radius:8px;"><a href="${esc(movementUrl(c.consignment_uid))}" style="display:inline-block;padding:10px 16px;color:#fff;font-size:13px;font-weight:600;text-decoration:none;">Live position in Pinpoint &rarr;</a></td>
        </tr></table>
        <div style="font-size:11.5px;color:#6E6E73;">Sent the moment a delay is registered. The daily FF tracker carries every open delay with its reason.</div>
      </div>`;
    return { subject, text, html };
  }

  async function sendOne(row) {
    const c = db.prepare('SELECT * FROM consignment WHERE consignment_uid = ?').get(row.consignment_uid);
    if (!c) { db.prepare(`UPDATE delay_alert SET state = 'skipped', error = 'consignment gone' WHERE id = ?`).run(row.id); return; }
    // Re-check at send time: a recovery inside the window means nothing to tell.
    const pos = position(c);
    const late = dayDiff(ymd(c.baseline_fc_at), pos.expected);
    if (pos.delivered || !pos.expected || late == null || late <= 0) { db.prepare(`UPDATE delay_alert SET state = 'skipped', error = 'recovered before sending' WHERE id = ?`).run(row.id); return; }
    const prev = db.prepare(`SELECT expected FROM delay_alert WHERE consignment_uid = ? AND id < ? AND state IN ('baseline','sent') ORDER BY id DESC LIMIT 1`).get(row.consignment_uid, row.id);
    if (prev && pos.expected <= ymd(prev.expected)) { db.prepare(`UPDATE delay_alert SET state = 'skipped', error = 'no later than already told' WHERE id = ?`).run(row.id); return; }
    row.expected = pos.expected; row.late_days = late;
    const { to, cc, from, replyTo } = recipients(c.client_id);
    if (!to.length || !from || typeof sendViaResend !== 'function') {
      db.prepare(`UPDATE delay_alert SET state = 'failed', error = 'no recipients or sender configured' WHERE id = ?`).run(row.id); return;
    }
    const m = compose(row, c);
    if (/terminal\s?49|t49/i.test(m.subject + m.text + m.html)) { db.prepare(`UPDATE delay_alert SET state = 'failed', error = 'provider named in client mail' WHERE id = ?`).run(row.id); return; }
    const sentAt = new Date().toISOString();
    // a Pulse thread behind the mail: a reply from anyone on the list threads to it (the mailbox matches the
    // sender to the last mail Pulse sent them), so "why is this late?" is answered as the client, with the context
    let taskId = null; try { if (_pulse && _pulse.recordOutbound) taskId = _pulse.recordOutbound({ client: c.client_id, title: `Delay told: ${c.reference || c.consignment_uid} — ${m.subject}`.slice(0, 300), detail: m.text.slice(0, 3000), to, cc, subject: m.subject, body: m.text }); } catch (e) { log.warn('[delay-alerts] pulse thread:', e.message); }
    try {
      const r = await sendViaResend({ from, replyTo, to, cc, subject: m.subject, html: m.html, text: m.text });
      db.prepare(`UPDATE delay_alert SET state = 'sent', sent_at = ?, to_json = ?, subject = ?, body = ?, resend_id = ?, expected = ?, late_days = ? WHERE id = ?`)
        .run(sentAt, JSON.stringify(to), m.subject, m.text, (r && r.id) || null, row.expected, row.late_days, row.id);
      try {
        db.prepare(`INSERT INTO consignment_notification (client_id, consignment_uid, sent_at, sent_by, to_json, subject, body, attached, resend_id, status)
                    VALUES (?,?,?,?,?,?,?,0,?,'sent')`).run(c.client_id, c.consignment_uid, sentAt, 'pulse-ai', JSON.stringify(to), m.subject, m.text, (r && r.id) || null);
      } catch (e) { log.warn('[delay-alerts] notification log:', e.message); }
      log.log(`[delay-alerts] ${c.reference || c.consignment_uid}: told ${to.length} — ${m.subject}`);
    } catch (e) {
      db.prepare(`UPDATE delay_alert SET state = 'failed', error = ?, subject = ?, body = ? WHERE id = ?`).run(String(e.message || e).slice(0, 500), m.subject, m.text, row.id);
      log.error('[delay-alerts] send failed:', e.message || e);
    }
  }

  let _busy = false;
  async function tick() {
    if (_busy || !enabled()) return 0;
    _busy = true; let n = 0;
    try {
      const due = db.prepare(`SELECT * FROM delay_alert WHERE state = 'pending' AND due_at <= ? ORDER BY id LIMIT 20`).all(new Date().toISOString());
      for (const row of due) { await sendOne(row); n++; }
    } catch (e) { log.error('[delay-alerts] tick:', e.message || e); }
    _busy = false;
    return n;
  }

  // When the client was last told about this movement by an immediate mail (the daily tracker cites it).
  function lastTold(client, uid) {
    const r = db.prepare(`SELECT sent_at FROM delay_alert WHERE client_id = ? AND consignment_uid = ? AND state = 'sent' ORDER BY id DESC LIMIT 1`).get(client, uid);
    return r ? ymd(r.sent_at) : null;
  }

  function history(uid) {
    return db.prepare(`SELECT id, registered_at, trigger, promised, expected_before, expected, late_days, reason, short, state, sent_at, to_json, subject, error FROM delay_alert WHERE consignment_uid = ? ORDER BY id`).all(uid);
  }

  function mount(app, authenticateRequest, requireRole, auditLog, curClient) {
    const admin = requireRole ? requireRole(['admin']) : (req, res, next) => next();
    app.get('/delay-alerts/status', authenticateRequest, admin, (req, res) => {
      const client = curClient();
      const counts = {}; for (const r of db.prepare('SELECT state, COUNT(*) n FROM delay_alert WHERE client_id = ? GROUP BY state').all(client)) counts[r.state] = r.n;
      const recent = db.prepare(`SELECT id, consignment_uid, registered_at, trigger, promised, expected_before, expected, late_days, short, reason, state, sent_at, error FROM delay_alert WHERE client_id = ? ORDER BY id DESC LIMIT 30`).all(client);
      const { to, cc, from, replyTo } = recipients(client);
      res.json({ ok: true, enabled: enabled(), from, reply_to: replyTo, to, cc, window_min: windowMs() / 60000, counts, recent });
    });
    app.get('/delay-alerts/:uid', authenticateRequest, admin, (req, res) => res.json({ ok: true, alerts: history(String(req.params.uid)) }));
    // Preview what the mail would say for a movement, without sending.
    app.get('/delay-alerts/:uid/preview', authenticateRequest, admin, (req, res) => {
      const c = db.prepare('SELECT * FROM consignment WHERE consignment_uid = ?').get(String(req.params.uid));
      if (!c) return res.status(404).json({ ok: false, error: 'No such consignment.' });
      const pos = position(c); const late = dayDiff(ymd(c.baseline_fc_at), pos.expected);
      let reason = null; try { reason = reasons ? reasons.explain(c, { expected: pos.expected, lastMile: { booked: pos.booked, delivered: pos.delivered } }) : null; } catch (_) {}
      const row = { registered_at: new Date().toISOString(), promised: ymd(c.baseline_fc_at), expected_before: (lastRow(c.consignment_uid) || {}).expected || ymd(c.baseline_fc_at), expected: pos.expected, late_days: late || 0, reason: reason && reason.headline, short: reason && reason.short };
      res.json({ ok: true, would_send: !!(late > 0 && !pos.delivered), position: pos, reason, mail: compose(row, c) });
    });
    app.post('/delay-alerts/tick', authenticateRequest, admin, async (req, res) => { res.json({ ok: true, sent: await tick() }); });
    app.post('/delay-alerts/:uid/register', authenticateRequest, admin, auditLog ? auditLog('delay_alert_register') : (req, res, next) => next(), (req, res) => {
      res.json({ ok: true, result: register(String(req.params.uid), 'manual') });
    });
    setInterval(() => { tick().catch(() => {}); }, 60000);
    setTimeout(() => { try { const n = baselineAll(); if (n) log.log(`[delay-alerts] baseline recorded for ${n} late movement(s)`); } catch (_) {} }, 5000);
    log.log(`[delay-alerts] mounted — ${enabled() ? 'ON' : 'off (DELAY_ALERTS=true to send)'}`);
  }

  return { register, tick, sendOne, baselineAll, lastTold, history, compose, position, setLastMile, mount, recipients, enabled , setPulse };
};
