'use strict';
// customs.js — Drop 6: the Customs agent.
//   Lodgement watch — a movement arriving soon with no "customs entry lodged" stamp: ask the partner at arrival −72 h (sea)
//     / −36 h (air), escalate at −50 h / −26 h (a document case for the team, push), so A8 (lodged ≥ 48 h / 24 h before
//     arrival) is never missed quietly. Arrival is the planned/tracked arrival date, taken as 08:00 Sydney.
//   Daily FTA report — every business day on which an entry was lodged, a report to the client by 17:30 Sydney: the day's
//     entries, FTA claimed, duty, origin (A11). The facts come from the lodgement stamp (entry number, FTA, duty, origin).
//   Both run through the autonomy switch (customs.lodgement_watch, customs.fta_report).
module.exports = function customs(deps) {
  const { db, spine, CAL, cases, BI, sendViaResend, parseEmailList, pulseFrom, authenticateRequest, requireRole, requireInternalOrg, curClient, goPushRef, agentsRef, log } = deps;
  const L = log || console; const now = () => new Date().toISOString(); const str = (v) => String(v == null ? '' : v).trim();
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const FROM = () => (typeof pulseFrom === 'function' ? pulseFrom() : null) || process.env.PULSE_EMAIL_FROM || 'pulseAI@velozity.au';
  const mailCfg = (client) => { try { return BI.mailCfg(client) || {}; } catch (_) { return {}; } };
  const push = (client, p) => { try { const g = goPushRef && goPushRef.current; return g ? g.notifyAdmins(client, p) : null; } catch (_) { return null; } };
  const actOf = () => (agentsRef && agentsRef.current && agentsRef.current.act) || null;
  const ZONE = 'syd'; const ARRIVAL_HOUR = '08:00';
  const isoWeek = (ws) => { if (!ws) return ''; const d = new Date(ws + 'T00:00:00Z'); const dn = d.getUTCDay() || 7; d.setUTCDate(d.getUTCDate() + 4 - dn); const y0 = new Date(Date.UTC(d.getUTCFullYear(), 0, 1)); return 'W' + String(Math.ceil((((d - y0) / 86400000) + 1) / 7)).padStart(2, '0'); };
  const nameOf = (c) => `${c.reference || (c.mode === 'Air' ? 'air movement' : 'container') + ' ' + String(c.consignment_uid || '').slice(0, 8)}${c.week_start ? ' · ' + isoWeek(c.week_start) : ''}`;
  const fmtSyd = (iso) => { if (!iso) return ''; const l = CAL.local(iso, ZONE); return `${l.day.slice(8)}/${l.day.slice(5, 7)} ${String(l.hour).padStart(2, '0')}:${String(l.minute).padStart(2, '0')}`; };
  const dayWord = (ymd) => { try { return new Date(ymd + 'T00:00:00Z').toLocaleDateString('en-AU', { weekday: 'short', day: 'numeric', month: 'short', timeZone: 'UTC' }).replace(',', ''); } catch (_) { return ymd; } };
  const money = (v) => 'USD ' + Number(v || 0).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  db.exec(`CREATE TABLE IF NOT EXISTS customs_watch (client_id TEXT NOT NULL, consignment_uid TEXT NOT NULL, asked_at TEXT, escalated_at TEXT, case_id TEXT, PRIMARY KEY (client_id, consignment_uid));`);
  // arrival as the movement knows it: the arrived milestone (actual or planned), else the carrier's ETA — a day, taken at 08:00 Sydney
  function arrivalOf(c) {
    const m = db.prepare(`SELECT actual_at, planned_at FROM consignment_milestone WHERE consignment_uid = ? AND stage = 'arrived'`).get(c.consignment_uid);
    const day = (m && (m.actual_at || m.planned_at)) || c.carrier_eta || null; if (!day) return null; return CAL.instant(String(day).slice(0, 10), ARRIVAL_HOUR, ZONE);
  }
  const lodged = (uid) => db.prepare(`SELECT * FROM consignment_stamp WHERE consignment_uid = ? AND kind = 'customs_lodged' AND cleared_at IS NULL ORDER BY id DESC LIMIT 1`).get(uid);
  const delivered = (client, uid) => !!db.prepare(`SELECT 1 FROM event WHERE client_id = ? AND kind = 'consignment.fc_receipt' AND subject_id = ?`).get(client, uid);
  const hoursTo = (iso, asOf) => (new Date(iso) - new Date(asOf)) / 3600000;
  // ── lodgement watch ──
  function watchList(client, asOf) {
    const out = [];
    for (const c of db.prepare(`SELECT * FROM consignment WHERE client_id = ? AND status != 'closed'`).all(client)) {
      if (lodged(c.consignment_uid) || delivered(client, c.consignment_uid)) continue; const arr = arrivalOf(c); if (!arr) continue; const h = hoursTo(arr, asOf);
      const air = c.mode === 'Air'; const ask = air ? 36 : 72, esc_ = air ? 26 : 50; if (h > ask || h < -72) continue;   // not yet in the window, or long past (history)
      const w = db.prepare('SELECT * FROM customs_watch WHERE client_id = ? AND consignment_uid = ?').get(client, c.consignment_uid) || {};
      out.push({ c, arrival: arr, hours: h, step: !w.asked_at ? 'ask' : (h <= esc_ && !w.escalated_at ? 'escalate' : null), window: { ask, escalate: esc_ } });
    }
    return out.filter(x => x.step);
  }
  async function ask(client, uid, asOf) {
    const c = db.prepare('SELECT * FROM consignment WHERE client_id = ? AND consignment_uid = ?').get(client, uid); if (!c) return { error: 'consignment' }; const arr = arrivalOf(c); const cfg = mailCfg(client); const t = asOf || now();
    const to = parseEmailList(cfg.partner_to || ''); const cc = parseEmailList(cfg.internal_to || ''); const need = c.mode === 'Air' ? 24 : 48;
    const html = `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,sans-serif;font-size:14px;color:#1d1d1f;max-width:620px"><p style="margin:0 0 10px">Hello, <b>${esc(nameOf(c))}</b> arrives ${esc(dayWord(CAL.local(arr, ZONE).day))} and no customs entry is recorded yet.</p>
      <p style="margin:0 0 10px">Please lodge the entry and record it in Pinpoint (Transit Movements → the movement → <i>Customs entry lodged</i>, with the entry number, whether FTA was claimed, and the duty) at least <b>${need} hours before arrival</b> — that is the commitment to the client.</p><p style="margin:12px 0 0;color:#6b6b70;font-size:12px">Pulse · VelOzity</p></div>`;
    if (to.length) await sendViaResend({ from: FROM(), to, cc, subject: `Customs entry to lodge — ${nameOf(c)} arrives ${dayWord(CAL.local(arr, ZONE).day)}`, html, text: `Customs entry to lodge for ${nameOf(c)}, arriving ${dayWord(CAL.local(arr, ZONE).day)}.` });
    db.prepare(`INSERT INTO customs_watch (client_id, consignment_uid, asked_at) VALUES (?,?,?) ON CONFLICT(client_id, consignment_uid) DO UPDATE SET asked_at = excluded.asked_at`).run(client, uid, t);
    spine.emit('customs.lodgement_asked', { type: 'consignment', id: uid, week: c.week_start }, { client, event_at: t, source: 'pulse', actor: 'pinpoint', payload: { to, arrival: arr }, dedupe: `customs.lodgement_asked:${uid}` });
    return { ok: true, to };
  }
  async function escalate(client, uid, asOf) {
    const c = db.prepare('SELECT * FROM consignment WHERE client_id = ? AND consignment_uid = ?').get(client, uid); if (!c) return { error: 'consignment' }; const arr = arrivalOf(c); const t = asOf || now(); const hrs = Math.round(hoursTo(arr, t));
    const r = cases.open(client, { kind: 'document', priority: 'P2', title: `Customs entry not lodged — ${nameOf(c)} arrives in ${hrs} h`, body: `No "customs entry lodged" stamp. The partner was asked ${fmtSyd((db.prepare('SELECT asked_at FROM customs_watch WHERE client_id = ? AND consignment_uid = ?').get(client, uid) || {}).asked_at)}. A8 needs the entry ${c.mode === 'Air' ? 24 : 48} h before arrival.`, subject_type: 'consignment', subject_id: uid, week_start: c.week_start, opened_at: t, channel: 'pulse', dedupe: `customs:${uid}`, meta: { rule: 'customs_lodgement', arrival: arr } }, { user: 'pulse', org: 'internal', source: 'pulse' });
    db.prepare(`INSERT INTO customs_watch (client_id, consignment_uid, escalated_at, case_id) VALUES (?,?,?,?) ON CONFLICT(client_id, consignment_uid) DO UPDATE SET escalated_at = excluded.escalated_at, case_id = COALESCE(excluded.case_id, case_id)`).run(client, uid, t, r && r.case ? r.case.id : null);
    push(client, { title: 'Customs entry not lodged', body: `${nameOf(c)} arrives in ${hrs} h — no entry recorded; the partner was asked`, url: `/#map?mv=${encodeURIComponent(uid)}` });
    spine.emit('customs.lodgement_escalated', { type: 'consignment', id: uid, week: c.week_start }, { client, event_at: t, source: 'pulse', actor: 'pinpoint', payload: { case: r && r.case && r.case.ref, hours: hrs }, dedupe: `customs.lodgement_escalated:${uid}` });
    return { ok: true, case: r && r.case && r.case.ref };
  }
  // ── the daily FTA report ──
  function entriesOn(client, day) {   // lodgement stamps recorded on a Sydney day (by the stamp's own "at")
    const from = CAL.instant(day, '00:00', ZONE), to = CAL.instant(CAL.addDays(day, 1), '00:00', ZONE);
    return db.prepare(`SELECT s.*, c.reference, c.mode, c.week_start, c.origin_port FROM consignment_stamp s JOIN consignment c ON c.consignment_uid = s.consignment_uid WHERE s.client_id = ? AND s.kind = 'customs_lodged' AND s.at >= ? AND s.at < ? ORDER BY s.at`).all(client, from, to)
      .map(r => { let m = {}; try { m = r.meta ? JSON.parse(r.meta) : {}; } catch (_) {} return { ...r, meta: m }; });
  }
  function reportHtml(client, day, rows) {
    const fta = rows.filter(r => r.meta.fta === 1).length; const duty = rows.reduce((a, r) => a + (Number(r.meta.duty_usd) || 0), 0); const known = rows.filter(r => r.meta.fta != null).length;
    return `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,sans-serif;font-size:14px;color:#1d1d1f;max-width:680px">
      <p style="margin:0 0 10px"><b>Customs entries — ${esc(dayWord(day))}</b></p>
      <p style="margin:0 0 12px">${rows.length} entr${rows.length === 1 ? 'y' : 'ies'} lodged · FTA claimed on ${fta} of ${known || rows.length}${known < rows.length ? ` (${rows.length - known} not stated)` : ''} · duty ${money(duty)}</p>
      <table style="border-collapse:collapse;font-size:13px;width:100%"><tr style="color:#6b6b70;text-align:left"><th style="padding:4px 8px 4px 0;font-weight:500">Movement</th><th style="padding:4px 8px;font-weight:500">Entry</th><th style="padding:4px 8px;font-weight:500">Lodged</th><th style="padding:4px 8px;font-weight:500">FTA</th><th style="padding:4px 8px;font-weight:500;text-align:right">Duty</th><th style="padding:4px 0 4px 8px;font-weight:500">Origin</th></tr>
      ${rows.map(r => `<tr style="border-top:1px solid #eee"><td style="padding:6px 8px 6px 0">${esc(nameOf(r))}${r.mode === 'Air' ? ' · air' : ''}</td><td style="padding:6px 8px">${esc(r.ref || '—')}</td><td style="padding:6px 8px">${esc(fmtSyd(r.at))}</td><td style="padding:6px 8px">${r.meta.fta === 1 ? 'Yes' : r.meta.fta === 0 ? 'No' : '—'}</td><td style="padding:6px 8px;text-align:right">${r.meta.duty_usd != null ? esc(money(r.meta.duty_usd)) : '—'}</td><td style="padding:6px 0 6px 8px">${esc(r.meta.origin || r.origin_port || '—')}</td></tr>`).join('')}</table>
      <p style="margin:14px 0 0;color:#6b6b70;font-size:12px">Entries as recorded in Pinpoint at the time of sending. Pulse · VelOzity</p></div>`;
  }
  async function sendReport(client, day, asOf) {
    const rows = entriesOn(client, day); const cfg = mailCfg(client); const to = parseEmailList(cfg.client_to || ''); const cc = parseEmailList(cfg.internal_to || ''); const t = asOf || now();
    if (to.length) await sendViaResend({ from: FROM(), to, cc, subject: `Customs entries and FTA — ${dayWord(day)} · ${rows.length} entr${rows.length === 1 ? 'y' : 'ies'}`, html: reportHtml(client, day, rows), text: `${rows.length} customs entries lodged on ${day}.` });
    spine.emit('customs.fta_report', { type: 'day', id: day, week: rows[0] && rows[0].week_start || null }, { client, event_at: t, source: 'pulse', actor: 'pinpoint', payload: { entries: rows.length, fta: rows.filter(r => r.meta.fta === 1).length, duty_usd: rows.reduce((a, r) => a + (Number(r.meta.duty_usd) || 0), 0), to }, dedupe: `customs.fta_report:${day}` });
    return { ok: true, entries: rows.length, to };
  }
  const reported = (client, day) => !!db.prepare(`SELECT 1 FROM event WHERE client_id = ? AND kind = 'customs.fta_report' AND subject_id = ?`).get(client, day);
  // ── the tick ──
  async function tick(client, asOf) {
    const t = asOf || now(); const act = actOf(); const out = { asked: [], escalated: [], reports: [] }; if (!act) return out;
    for (const w of watchList(client, t)) {
      if (w.step === 'ask') { const r = await act(client, { category: 'customs.lodgement_watch', agent: 'Customs', subject_type: 'consignment', subject_id: w.c.consignment_uid, action: `Ask the partner to lodge the customs entry for ${nameOf(w.c)} — arrives ${dayWord(CAL.local(w.arrival, ZONE).day)}`, reasoning: `No "customs entry lodged" stamp ${Math.round(w.hours)} h before arrival; the entry is due ${w.c.mode === 'Air' ? 24 : 48} h before (A8)`, exec: { kind: 'customs_ask', uid: w.c.consignment_uid, as_of: t } }); out.asked.push({ uid: w.c.consignment_uid, ...r }); }
      else if (w.step === 'escalate') { const r = await escalate(client, w.c.consignment_uid, t); out.escalated.push({ uid: w.c.consignment_uid, ...r }); }   // internal: a case and a push, no switch needed
    }
    // the report: on a business day after 17:30 Sydney (and until noon the next day, in case the tick was late), for any day with entries not yet reported
    const l = CAL.local(t, ZONE); const candidates = [];
    if (l.hour > 17 || (l.hour === 17 && l.minute >= 30)) candidates.push(l.day); if (l.hour < 12) candidates.push(CAL.addDays(l.day, -1));
    for (const day of candidates) { if (reported(client, day) || !entriesOn(client, day).length) continue;
      const r = await act(client, { category: 'customs.fta_report', agent: 'Customs', subject_type: 'day', subject_id: day, action: `Send the customs and FTA report for ${dayWord(day)} to ${client} — ${entriesOn(client, day).length} entr${entriesOn(client, day).length === 1 ? 'y' : 'ies'}`, reasoning: 'Daily FTA utilisation report (A11): every business day with a lodgement', exec: { kind: 'customs_report', day, as_of: t } }); out.reports.push({ day, ...r }); }
    return out;
  }
  async function execute(client, ex) { switch (ex.kind) { case 'customs_ask': return ask(client, ex.uid, ex.as_of); case 'customs_report': return sendReport(client, ex.day, ex.as_of); default: return { error: 'unknown_exec' }; } }
  function mount(app) {
    app.get('/customs/watch', authenticateRequest, requireRole(['admin']), requireInternalOrg, (req, res) => { const t = str(req.query.as_of) || now(); res.json({ as_of: t, watch: watchList(curClient(), t).map(w => ({ uid: w.c.consignment_uid, name: nameOf(w.c), arrival: w.arrival, hours: Math.round(w.hours), step: w.step })) }); });
    app.get('/customs/report', authenticateRequest, requireRole(['admin']), requireInternalOrg, (req, res) => { const day = str(req.query.day) || CAL.local(now(), ZONE).day; res.json({ day, entries: entriesOn(curClient(), day).map(r => ({ uid: r.consignment_uid, name: nameOf(r), ref: r.ref, at: r.at, ...r.meta })), reported: reported(curClient(), day) }); });
  }
  return { mount, tick, execute, watchList, ask, escalate, sendReport, entriesOn, arrivalOf };
};
