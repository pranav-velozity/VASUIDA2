'use strict';
// dock.js — Drop 5: the dock-booking spine (Mobiledock at THE ICONIC's Yennora dock; any client's slot-booked dock in principle)
//
//   The trigger is the HUMAN "destination cleared" stamp (partner or VelOzity) — tracking's clearance only earns a nudge.
//   cleared ──► requested (Pinpoint composes: dock, next dock day at the client's hour, the POs on the box) ──► submitted
//   (Mobiledock's "Booking Created") ──► approved ("Booking Approved": booked time, dock) ──► time changed / cancelled ──► delivered.
//   Every hop is an event on the spine with an owner, so each day between "cleared" and "on the dock" is attributed:
//     cleared→requested  ours        requested→approved  theirs (approval lag)
//     earliest dock day→booked slot  theirs (dock capacity, slip_days)      booked→delivered  ours
//   Mobiledock speaks to us two ways: its notification mails (forwarded to the Pulse mailbox — parsed here) and, once a
//   token exists, the API (createBooking out, webhook in). Both land on the same rows and dedupe on the booking ref.
module.exports = function dock(deps) {
  const { db, spine, CAL, cases, consignments, agency, BI, sendViaResend, parseEmailList, pulseFrom, authenticateRequest, requireRole, requireInternalOrg, tenancyResolve, curClient, writeOpLimiter, flowWeekGet, flowWeekUpsert, goPushRef, agentsRef, log } = deps;
  const L = log || console; const str = (v) => String(v == null ? '' : v).trim(); const now = () => new Date().toISOString(); const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n : null; };
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const FROM = () => (typeof pulseFrom === 'function' ? pulseFrom() : null) || process.env.PULSE_EMAIL_FROM || 'pulseAI@velozity.au';
  const mailCfg = (client) => { try { return BI.mailCfg(client) || {}; } catch (_) { return {}; } };
  const push = (client, p) => { try { const g = goPushRef && goPushRef.current; return g ? g.notifyAdmins(client, p) : null; } catch (_) { return null; } };
  const actOf = () => (agentsRef && agentsRef.current && agentsRef.current.act) || null;
  const api = require('./mobiledock_api')({ log: L });
  db.exec(`
    CREATE TABLE IF NOT EXISTS dock_setting (client_id TEXT PRIMARY KEY, location TEXT, contacts TEXT, hour INTEGER NOT NULL DEFAULT 10, lead_days INTEGER NOT NULL DEFAULT 1, chase_hours INTEGER NOT NULL DEFAULT 4, pod_hour INTEGER NOT NULL DEFAULT 15, updated_at TEXT);
    CREATE TABLE IF NOT EXISTS dock_booking (
      id INTEGER PRIMARY KEY AUTOINCREMENT, client_id TEXT NOT NULL, consignment_uid TEXT, booking_ref TEXT, pin TEXT, location TEXT, status TEXT NOT NULL,
      requested_for TEXT, booked_for TEXT, po_list TEXT, source TEXT, requested_at TEXT, submitted_at TEXT, approved_at TEXT, cancelled_at TEXT, delivered_at TEXT,
      slip_days INTEGER, approval_minutes INTEGER, changes INTEGER NOT NULL DEFAULT 0, change_log TEXT, pending_change_to TEXT, chases INTEGER NOT NULL DEFAULT 0, last_chase_at TEXT, pod_chased_at TEXT, pod_escalated_at TEXT,
      receipt_id INTEGER, note TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL);
    CREATE UNIQUE INDEX IF NOT EXISTS ux_dock_ref ON dock_booking (client_id, booking_ref) WHERE booking_ref IS NOT NULL;
    CREATE INDEX IF NOT EXISTS ix_dock_uid ON dock_booking (client_id, consignment_uid);
  `);
  const ZONE = 'syd';
  // ── settings ──
  function settings(client) { const r = db.prepare('SELECT * FROM dock_setting WHERE client_id = ?').get(client) || {}; return { client, location: r.location || '', contacts: r.contacts || '', hour: num(r.hour) ?? 10, lead_days: num(r.lead_days) ?? 1, chase_hours: num(r.chase_hours) ?? 4, pod_hour: num(r.pod_hour) ?? 15, api: api.configured() }; }
  function setSettings(client, b) {
    const cur = settings(client); const next = { location: b.location !== undefined ? str(b.location).slice(0, 120) : cur.location, contacts: b.contacts !== undefined ? parseEmailList(b.contacts).join(', ') : cur.contacts,
      hour: b.hour !== undefined ? Math.min(21, Math.max(6, num(b.hour) ?? 10)) : cur.hour, lead_days: b.lead_days !== undefined ? Math.min(5, Math.max(0, num(b.lead_days) ?? 1)) : cur.lead_days, chase_hours: b.chase_hours !== undefined ? Math.min(48, Math.max(1, num(b.chase_hours) ?? 4)) : cur.chase_hours, pod_hour: b.pod_hour !== undefined ? Math.min(18, Math.max(12, num(b.pod_hour) ?? 15)) : cur.pod_hour };
    db.prepare(`INSERT INTO dock_setting (client_id, location, contacts, hour, lead_days, chase_hours, pod_hour, updated_at) VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(client_id) DO UPDATE SET location = excluded.location, contacts = excluded.contacts, hour = excluded.hour, lead_days = excluded.lead_days, chase_hours = excluded.chase_hours, pod_hour = excluded.pod_hour, updated_at = excluded.updated_at`)
      .run(client, next.location, next.contacts, next.hour, next.lead_days, next.chase_hours, next.pod_hour, now());
    return settings(client);
  }
  // ── helpers ──
  const fmtSyd = (iso) => { if (!iso) return ''; const l = CAL.local(iso, ZONE); return `${l.day.slice(8)}/${l.day.slice(5, 7)}/${l.day.slice(0, 4)} ${String(l.hour).padStart(2, '0')}:${String(l.minute).padStart(2, '0')}`; };
  const localStamp = (iso) => { const l = CAL.local(iso, ZONE); return `${l.day} ${String(l.hour).padStart(2, '0')}:${String(l.minute).padStart(2, '0')}`; };   // the week blob's "YYYY-MM-DD HH:MM"
  const parseDdmm = (s) => { const m = String(s || '').match(/(\d{2})\/(\d{2})\/(\d{4})\s+(\d{2}):(\d{2})/); return m ? CAL.instant(`${m[3]}-${m[2]}-${m[1]}`, `${m[4]}:${m[5]}`, ZONE) : null; };
  const dockDaysBetween = (a, b) => { if (!a || !b) return null; const da = CAL.local(a, ZONE).day, dbb = CAL.local(b, ZONE).day; return dbb >= da ? CAL.workdaysBetween(da, dbb, ZONE) : -CAL.workdaysBetween(dbb, da, ZONE); };
  const consignmentOf = (client, uid) => db.prepare('SELECT * FROM consignment WHERE client_id = ? AND consignment_uid = ?').get(client, uid);
  function posOf(c) {
    try { const keys = db.prepare('SELECT lane_key FROM consignment_lane WHERE consignment_uid = ?').all(c.consignment_uid).map(r => r.lane_key); if (!keys.length) return []; const ct = consignments.contentsFor(c, keys); const out = new Set(); for (const l of ct.lanes || []) for (const p of l.pos || []) if (p.po) out.add(String(p.po)); return [...out]; } catch (e) { L.warn('[dock] pos ' + e.message); return []; }
  }
  const humanCleared = (client, uid) => db.prepare(`SELECT * FROM event WHERE client_id = ? AND kind = 'consignment.dest_cleared' AND subject_type = 'consignment' AND subject_id = ? AND source != 't49' ORDER BY event_at DESC LIMIT 1`).get(client, uid);
  const delivered = (client, uid) => !!db.prepare(`SELECT 1 FROM event WHERE client_id = ? AND kind = 'consignment.fc_receipt' AND subject_id = ?`).get(client, uid);
  const bookingOf = (client, uid) => db.prepare(`SELECT * FROM dock_booking WHERE client_id = ? AND consignment_uid = ? AND status NOT IN ('cancelled') ORDER BY id DESC LIMIT 1`).get(client, uid);
  // the slot Pinpoint asks for: the client's hour on the first dock day `lead_days` after the human clearance (never in the past)
  function slotFor(client, clearedIso, asOfIso) {
    const s = settings(client); let day = CAL.addWorkdays(CAL.local(clearedIso, ZONE).day, s.lead_days, ZONE); if (!CAL.isWorkday(day, ZONE)) day = CAL.addWorkdays(day, 1, ZONE);
    let at = CAL.instant(day, `${String(s.hour).padStart(2, '0')}:00`, ZONE); const floor = asOfIso || now();
    while (new Date(at) <= new Date(floor)) { day = CAL.addWorkdays(day, 1, ZONE); at = CAL.instant(day, `${String(s.hour).padStart(2, '0')}:00`, ZONE); }
    return at;
  }
  function compose(client, uid, asOf, clearedAt) {
    const c = consignmentOf(client, uid); if (!c) return null; const ev = clearedAt ? { event_at: clearedAt } : humanCleared(client, uid); if (!ev) return null; const s = settings(client);
    return { uid, c, cleared_at: ev.event_at, requested_for: slotFor(client, ev.event_at, asOf), pos: posOf(c), location: s.location, kind: c.mode === 'Air' ? 'LCL' : 'FCL', reference: c.reference || '' };
  }
  // ── the request ──
  async function request(client, uid, opts) {
    const asOf = opts && opts.as_of; const have = bookingOf(client, uid); if (have) return { ok: true, already: have.id };
    const k = compose(client, uid, asOf); if (!k) return { error: 'not_cleared' }; const t = asOf || now(); let ref = null, pin = null, source = 'portal', status = 'requested', err = null;
    if (api.configured()) { try { const r = await api.createBooking({ location: k.location, requestedTime: k.requested_for, documents: k.pos, reference: k.reference, kind: k.kind }); if (r && r.id) { ref = r.ref || r.id; pin = r.pin || null; source = 'api'; status = 'submitted'; } } catch (e) { err = e.message; L.warn('[dock] createBooking failed, falling back to the portal path: ' + e.message); } }
    const info = db.prepare(`INSERT INTO dock_booking (client_id, consignment_uid, booking_ref, pin, location, status, requested_for, po_list, source, requested_at, submitted_at, change_log, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
      .run(client, uid, ref, pin, k.location, status, k.requested_for, JSON.stringify(k.pos), source, t, status === 'submitted' ? t : null, '[]', t, t);
    spine.emit('dock.requested', { type: 'consignment', id: uid, week: k.c.week_start }, { client, event_at: t, source: 'pulse', actor: 'pinpoint', payload: { requested_for: k.requested_for, pos: k.pos.length, via: source, location: k.location, cleared_at: k.cleared_at }, dedupe: `dock.requested:${uid}:${info.lastInsertRowid}` });
    if (status === 'submitted') spine.emit('dock.submitted', { type: 'consignment', id: uid, week: k.c.week_start }, { client, event_at: t, source: 'system', actor: 'mobiledock', payload: { ref, via: 'api' } });
    if (source === 'portal') {   // no API yet: the booking is composed and handed to the team, ready to paste
      const cfg = mailCfg(client); const to = parseEmailList(cfg.internal_to || ''); const body = portalMail(client, k);
      if (to.length) { try { await sendViaResend({ from: FROM(), to, subject: `Dock booking to request — ${k.reference || uid} · ${fmtSyd(k.requested_for)}`, html: body.html, text: body.text }); } catch (e) { L.warn('[dock] portal mail ' + e.message); } }
      push(client, { title: 'Dock booking to request', body: `${k.reference || uid} · ${fmtSyd(k.requested_for)} · ${k.pos.length} POs — details are in your mail`, url: `/#map?mv=${encodeURIComponent(uid)}` });
    }
    return { ok: true, id: info.lastInsertRowid, status, ref, via: source, requested_for: k.requested_for, pos: k.pos.length, api_error: err };
  }
  function portalMail(client, k) {
    const text = `Request this in Mobiledock (my.mobiledock.com):\nLocation: ${k.location || 'the client dock'}\nCarrier: velOzity\nRequested time: ${fmtSyd(k.requested_for)} (Sydney)\nContainer / reference: ${k.reference || k.uid}\nDocuments (${k.pos.length} POs):\n${k.pos.join(', ')}\n\nPinpoint will pick up Mobiledock's Created / Approved mails when they are forwarded to the Pulse mailbox.`;
    const html = `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,sans-serif;font-size:14px;color:#1d1d1f;max-width:620px"><p style="margin:0 0 10px"><b>Dock booking to request</b> — cleared ${fmtSyd(k.cleared_at)}, Pinpoint suggests <b>${esc(fmtSyd(k.requested_for))}</b> Sydney.</p>
      <table style="border-collapse:collapse;font-size:13px">${[['Location', k.location || 'the client dock'], ['Carrier', 'velOzity'], ['Requested time', fmtSyd(k.requested_for)], ['Reference', k.reference || k.uid], ['Documents', `${k.pos.length} POs`]].map(([a, b]) => `<tr><td style="padding:3px 12px 3px 0;color:#6b6b70">${esc(a)}</td><td style="padding:3px 0">${esc(b)}</td></tr>`).join('')}</table>
      <p style="margin:10px 0 4px;color:#6b6b70">Paste into Documents:</p><p style="margin:0;font-family:ui-monospace,Menlo,monospace;font-size:12px;word-break:break-all">${esc(k.pos.join(', '))}</p>
      <p style="margin:12px 0 0;color:#6b6b70;font-size:12px">Forward Mobiledock's Created and Approved mails to the Pulse mailbox and Pinpoint records the rest. Pulse · VelOzity</p></div>`;
    return { text, html };
  }
  // ── Mobiledock's mails ──
  const KINDS = [[/booking created/i, 'created'], [/booking approved/i, 'approved'], [/time changed/i, 'time_changed'], [/cancel+ed|rejected|declined/i, 'cancelled'], [/booking (updated|modified|changed)/i, 'updated']];
  function parse(subject, text) {
    const sj = String(subject || ''); const kind = (KINDS.find(([re]) => re.test(sj)) || [])[1]; const body = String(text || '').replace(/\r/g, '').replace(/[ \t]+/g, ' ');
    const refM = body.match(/Booking ID\s*\n?\s*(MDB-[A-Z0-9-]+)/i) || sj.match(/\((MDB-[A-Z0-9-]+)\)/i); if (!refM) return null;
    const grab = (re) => { const m = body.match(re); return m ? m[1].trim() : null; };
    const docs = grab(/Documents\s*\n?\s*([A-Z0-9][A-Z0-9, ]*?)\s*\n?\s*Location\b/i); const pos = docs ? docs.split(/[,\s]+/).map(x => x.trim()).filter(Boolean) : [];
    const timeStr = grab(/(?:Requested Time|Booked Time|Time)\s*\n?\s*(\d{2}\/\d{2}\/\d{4} \d{2}:\d{2})/i);
    return { kind: kind || 'updated', ref: refM[1].toUpperCase(), pin: grab(/PIN\s*\n?\s*(\d{3,8})/i), location: grab(/Location\s*\n?\s*([^\n]+?)\s*\n?\s*Carrier\b/i), status: grab(/Status\s*\n?\s*([A-Za-z ]+?)\s*\n?\s*(?:Requested Time|Time|Area|Space|Inbound Dock)\b/i), time: timeStr ? parseDdmm(timeStr) : null, time_text: timeStr, area: grab(/Area\s*\n?\s*([^\n]+?)\s*\n?\s*Space\b/i), space: grab(/Space\s*\n?\s*([^\n]+?)\s*\n?\s*(?:Inbound Dock|Location Instructions|$)/i), pos };
  }
  const clientForLocation = (loc) => { const rows = db.prepare('SELECT client_id, location FROM dock_setting WHERE location IS NOT NULL AND location != ?').all(''); const l = str(loc).toLowerCase(); const hit = rows.find(r => l && (l === r.location.toLowerCase() || l.includes(r.location.toLowerCase()) || r.location.toLowerCase().includes(l))); return hit ? hit.client_id : null; };
  // the mail's PO list says which box it is: the open booking (no ref yet) or the cleared consignment with the most POs in common
  function matchByPos(client, pos) {
    const want = new Set(pos.map(String)); if (!want.size) return null; const score = (list) => { let n = 0; for (const p of list) if (want.has(String(p))) n++; return n; };
    let best = null;
    for (const b of db.prepare(`SELECT * FROM dock_booking WHERE client_id = ? AND booking_ref IS NULL AND status = 'requested'`).all(client)) { let list = []; try { list = JSON.parse(b.po_list || '[]'); } catch (_) {} const n = score(list); if (n && (!best || n > best.n)) best = { n, booking: b }; }
    if (best) return best;
    for (const c of db.prepare(`SELECT c.* FROM consignment c WHERE c.client_id = ? AND EXISTS (SELECT 1 FROM event e WHERE e.client_id = c.client_id AND e.kind = 'consignment.dest_cleared' AND e.subject_id = c.consignment_uid) AND NOT EXISTS (SELECT 1 FROM dock_booking d WHERE d.client_id = c.client_id AND d.consignment_uid = c.consignment_uid AND d.status != 'cancelled')`).all(client)) { const n = score(posOf(c)); if (n && (!best || n > best.n)) best = { n, consignment: c }; }
    return best;
  }
  async function ingest(client, p, meta) {
    const at = (meta && meta.at) || now(); const via = (meta && meta.source) || 'mail'; client = client || clientForLocation(p.location) || (db.prepare('SELECT client_id FROM dock_booking WHERE booking_ref = ?').get(p.ref) || {}).client_id; if (!client) return { error: 'no_client' };
    let b = db.prepare('SELECT * FROM dock_booking WHERE client_id = ? AND booking_ref = ?').get(client, p.ref);
    if (!b) { const m = matchByPos(client, p.pos); const t = now();
      if (m && m.booking) { db.prepare(`UPDATE dock_booking SET booking_ref = ?, pin = COALESCE(?, pin), location = COALESCE(?, location), updated_at = ? WHERE id = ?`).run(p.ref, p.pin, p.location, t, m.booking.id); b = db.prepare('SELECT * FROM dock_booking WHERE id = ?').get(m.booking.id); }
      else { const uid = m && m.consignment ? m.consignment.consignment_uid : null;   // booked outside Pinpoint (or before it): still recorded, attributed to the portal
        const info = db.prepare(`INSERT INTO dock_booking (client_id, consignment_uid, booking_ref, pin, location, status, requested_for, po_list, source, requested_at, change_log, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`).run(client, uid, p.ref, p.pin, p.location, 'requested', p.kind === 'created' ? p.time : null, JSON.stringify(p.pos), 'portal', at, '[]', t, t);
        b = db.prepare('SELECT * FROM dock_booking WHERE id = ?').get(info.lastInsertRowid);
        if (!uid) push(client, { title: 'Dock booking Pinpoint cannot place', body: `${p.ref} · ${p.pos.length} POs match no cleared movement — attach it from Transit Movements`, url: '/#map' }); } }
    const c = b.consignment_uid ? consignmentOf(client, b.consignment_uid) : null; const subj = { type: 'consignment', id: b.consignment_uid || b.booking_ref, week: c ? c.week_start : null }; const t = now(); let log = []; try { log = JSON.parse(b.change_log || '[]'); } catch (_) {}
    const upd = (sql, ...a) => db.prepare(`UPDATE dock_booking SET ${sql}, updated_at = ? WHERE id = ?`).run(...a, t, b.id);
    switch (p.kind) {
      case 'created': { if (b.status === 'requested' || !b.submitted_at) { upd('status = CASE WHEN status IN (\'approved\',\'delivered\') THEN status ELSE \'submitted\' END, submitted_at = COALESCE(submitted_at, ?), requested_for = COALESCE(requested_for, ?)', at, p.time);
        spine.emit('dock.submitted', subj, { client, event_at: at, source: 'mail', actor: 'mobiledock', payload: { ref: p.ref, requested_for: p.time, via }, dedupe: `dock.submitted:${p.ref}` }); } break; }
      case 'approved': { if (b.status !== 'approved' || b.booked_for !== p.time) { const slip = dockDaysBetween(b.requested_for || p.time, p.time); const mins = b.requested_at ? Math.round((new Date(at) - new Date(b.requested_at)) / 60000) : null;
        upd('status = \'approved\', booked_for = ?, approved_at = COALESCE(approved_at, ?), slip_days = ?, approval_minutes = COALESCE(approval_minutes, ?), submitted_at = COALESCE(submitted_at, ?), location = COALESCE(?, location)', p.time, at, slip, mins, at, p.location);
        spine.emit('dock.approved', subj, { client, event_at: at, source: 'mail', actor: 'mobiledock', payload: { ref: p.ref, booked_for: p.time, requested_for: b.requested_for, slip_days: slip, approval_minutes: mins, attributed: slip > 0 ? 'client' : null, space: p.space, via }, dedupe: `dock.approved:${p.ref}:${p.time}` });
        if (c) writeLastMile(client, c, p.time); } break; }
      case 'time_changed': { const prev = b.booked_for; if (prev !== p.time) { const by = b.pending_change_to && Math.abs(new Date(b.pending_change_to) - new Date(p.time)) < 60000 ? 'velozity' : 'client';
        log.push({ at, from: prev, to: p.time, by }); upd('booked_for = ?, changes = changes + 1, change_log = ?, pending_change_to = NULL, status = CASE WHEN status = \'delivered\' THEN status ELSE \'approved\' END, slip_days = ?', p.time, JSON.stringify(log), by === 'client' ? dockDaysBetween(b.requested_for || prev || p.time, p.time) : b.slip_days);   // only the dock's moves count as slip; ours keep what the dock gave
        spine.emit('dock.time_changed', subj, { client, event_at: at, source: 'mail', actor: 'mobiledock', payload: { ref: p.ref, from: prev, to: p.time, by, via }, dedupe: `dock.time_changed:${p.ref}:${p.time}` });
        if (c) writeLastMile(client, c, p.time); } break; }
      case 'cancelled': { upd('status = \'cancelled\', cancelled_at = ?', at); spine.emit('dock.cancelled', subj, { client, event_at: at, source: 'mail', actor: 'mobiledock', payload: { ref: p.ref, via }, dedupe: `dock.cancelled:${p.ref}` }); break; }
      default: { if (p.time && p.time !== b.booked_for && b.status === 'approved') return ingest(client, { ...p, kind: 'time_changed' }, meta); }
    }
    return { ok: true, id: b.id, kind: p.kind, client, consignment_uid: b.consignment_uid };
  }
  // the week blob's last-mile receipt carries the slot, so the Week Hub and Transit Movements say "Delivery scheduled"
  function writeLastMile(client, c, bookedIso) {
    try { const row = flowWeekGet.get(c.facility, c.week_start, client); const blob = row ? (JSON.parse(row.data) || {}) : {}; const rc = (blob.lastmile_receipts = blob.lastmile_receipts || {}); const prev = rc[c.consignment_uid] || {};
      rc[c.consignment_uid] = { ...prev, container_id: prev.container_id || c.reference || '', scheduled_for: localStamp(bookedIso), scheduled_local: localStamp(bookedIso), status: prev.delivery_local ? prev.status : 'Scheduled' };
      flowWeekUpsert.run(c.facility, c.week_start, JSON.stringify(blob), client); } catch (e) { L.warn('[dock] last mile ' + e.message); }
  }
  // the system-mail hook: runs on every inbound before Pulse treats it as conversation
  async function inboundHook(m) {
    const sj = String(m.subject || ''); if (!/mobiledock|booking (created|approved)|time changed for a booking/i.test(sj + ' ' + String(m.from || '')) && !/Booking ID\s*\n?\s*MDB-/i.test(String(m.text || ''))) return null;
    const p = parse(sj, m.text || ''); if (!p) return null; const r = await ingest(null, p, { source: 'mail', at: m.at || now() }); return { handled: true, kind: 'dock', ...r };
  }
  // ── chases and nudges (the Delivery agent's tick) ──
  function businessHoursSince(iso, asOf) { return CAL.businessHours(iso, asOf, ZONE, [7, 22]); }
  async function chase(client, id, asOf) {
    const b = db.prepare('SELECT * FROM dock_booking WHERE id = ? AND client_id = ?').get(id, client); if (!b || !['requested', 'submitted'].includes(b.status)) return { skipped: true }; const s = settings(client); const cfg = mailCfg(client); const t = asOf || now();
    const to = parseEmailList(s.contacts || ''); const cc = parseEmailList(cfg.internal_to || ''); const c = b.consignment_uid ? consignmentOf(client, b.consignment_uid) : null; const n = (b.chases || 0) + 1;
    const html = `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,sans-serif;font-size:14px;color:#1d1d1f;max-width:620px"><p style="margin:0 0 10px">Hello, a dock booking from velOzity is still awaiting approval${b.booking_ref ? ` — <b>${esc(b.booking_ref)}</b>` : ''}.</p>
      <table style="border-collapse:collapse;font-size:13px">${[['Requested time', fmtSyd(b.requested_for)], ['Reference', (c && c.reference) || b.consignment_uid || ''], ['Documents', `${(JSON.parse(b.po_list || '[]')).length} POs`], ['Requested', fmtSyd(b.requested_at)]].map(([a, v]) => `<tr><td style="padding:3px 12px 3px 0;color:#6b6b70">${esc(a)}</td><td style="padding:3px 0">${esc(v)}</td></tr>`).join('')}</table>
      <p style="margin:10px 0 0">The cargo is customs cleared and ready to deliver; a slot on the requested day keeps the receipt on plan. Thank you.</p><p style="margin:12px 0 0;color:#6b6b70;font-size:12px">Pulse · VelOzity</p></div>`;
    if (to.length) await sendViaResend({ from: FROM(), to, cc, subject: `${n > 1 ? 'Reminder: ' : ''}Dock booking awaiting approval — velOzity ${b.booking_ref ? b.booking_ref + ' ' : ''}for ${fmtSyd(b.requested_for)}`, html, text: `Dock booking ${b.booking_ref || ''} awaiting approval for ${fmtSyd(b.requested_for)}.` });
    db.prepare('UPDATE dock_booking SET chases = ?, last_chase_at = ?, updated_at = ? WHERE id = ?').run(n, t, now(), id);
    spine.emit('dock.chased', { type: 'consignment', id: b.consignment_uid || b.booking_ref, week: c ? c.week_start : null }, { client, event_at: t, source: 'pulse', actor: 'pinpoint', payload: { ref: b.booking_ref, n, to } });
    if (n >= 2) push(client, { title: 'Dock booking still unapproved', body: `${b.booking_ref || (c && c.reference) || ''} · requested ${fmtSyd(b.requested_for)} · chased ${n}×`, url: `/#map?mv=${encodeURIComponent(b.consignment_uid || '')}` });
    return { ok: true, n, to };
  }
  async function podChase(client, id, asOf, step) {
    const b = db.prepare('SELECT * FROM dock_booking WHERE id = ? AND client_id = ?').get(id, client); if (!b) return { skipped: true }; const c = consignmentOf(client, b.consignment_uid); const cfg = mailCfg(client); const t = asOf || now();
    if (step === 'escalate') { push(client, { title: 'POD still missing', body: `${(c && c.reference) || b.consignment_uid} delivered today — no POD stamp by 16:30 Sydney`, url: `/#map?mv=${encodeURIComponent(b.consignment_uid)}` }); db.prepare('UPDATE dock_booking SET pod_escalated_at = ?, updated_at = ? WHERE id = ?').run(t, now(), id); }
    else { const to = parseEmailList(cfg.partner_to || ''); if (to.length) await sendViaResend({ from: FROM(), to, cc: parseEmailList(cfg.internal_to || ''), subject: `POD needed today — ${(c && c.reference) || b.consignment_uid}`, html: `<p style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,sans-serif;font-size:14px">Hello, ${esc((c && c.reference) || b.consignment_uid)} was delivered to ${esc(b.location || 'the dock')} today (${esc(fmtSyd(b.booked_for))}). Please send the signed POD before 17:00 Sydney — it is a same-day commitment to the client. Reply to this mail with it attached, or record it in Pinpoint. Thank you.<br><br><span style="color:#6b6b70;font-size:12px">Pulse · VelOzity</span></p>`, text: `POD needed today for ${(c && c.reference) || b.consignment_uid}.` }); db.prepare('UPDATE dock_booking SET pod_chased_at = ?, updated_at = ? WHERE id = ?').run(t, now(), id); }
    spine.emit('dock.pod_chased', { type: 'consignment', id: b.consignment_uid, week: c ? c.week_start : null }, { client, event_at: t, source: 'pulse', actor: 'pinpoint', payload: { ref: b.booking_ref, step: step || 'chase' } });
    return { ok: true, step: step || 'chase' };
  }
  const hasStamp = (uid, kind) => !!db.prepare('SELECT 1 FROM consignment_stamp WHERE consignment_uid = ? AND kind = ?').get(uid, kind);
  async function tick(client, asOf) {
    const t = asOf || now(); const act = actOf(); const s = settings(client); const out = { requests: [], chases: [], nudges: [], pod: [] }; if (!act) return out;
    // 1. a human cleared it and nothing has been asked for the box → request (through the switch)
    for (const ev of db.prepare(`SELECT DISTINCT subject_id uid FROM event WHERE client_id = ? AND kind = 'consignment.dest_cleared' AND source != 't49' AND event_at <= ?`).all(client, t)) {
      if (bookingOf(client, ev.uid) || delivered(client, ev.uid)) continue; const k = compose(client, ev.uid, t); if (!k) continue; if (new Date(k.cleared_at) < new Date(Date.parse(t) - 30 * 86400000)) continue;   // nothing older than a month: pre-Drop-5 history
      const r = await act(client, { category: 'delivery.slot', agent: 'Delivery', subject_type: 'consignment', subject_id: ev.uid, action: `Request a dock slot at ${k.location || 'the client dock'} for ${k.reference || ev.uid} — ${fmtSyd(k.requested_for)} Sydney, ${k.pos.length} POs`, reasoning: `Destination cleared ${fmtSyd(k.cleared_at)} (human stamp); first dock day after clearance at ${String(s.hour).padStart(2, '0')}:00${api.configured() ? ' — sent through the Mobiledock API' : ' — handed to the team to place in Mobiledock'}`, exec: { kind: 'dock_request', uid: ev.uid, as_of: t }, supersede: 'superseded: the team stamped the clearance' });
      if (r && r.receipt) db.prepare(`UPDATE pulse_receipt SET status = 'expired', note = 'superseded: the team stamped the clearance' WHERE client_id = ? AND category = 'delivery.slot' AND subject_id = ? AND status = 'proposed' AND id != ?`).run(client, ev.uid, r.receipt);   // the tracking-only proposal, if any, is moot now
      out.requests.push({ uid: ev.uid, ...r });
    }
    // 2. tracking says cleared, nobody has stamped it: after 4 business hours, ONE proposal — always a proposal, whatever the
    //    switch says, because approving it is the human stamp itself (the approver becomes the person who cleared it), and the request follows
    for (const ev of db.prepare(`SELECT subject_id uid, event_at FROM event WHERE client_id = ? AND kind = 'consignment.dest_cleared' AND source = 't49' AND event_at <= ?`).all(client, t)) {
      if (humanCleared(client, ev.uid) || delivered(client, ev.uid) || bookingOf(client, ev.uid) || businessHoursSince(ev.event_at, t) < 4) continue; const c = consignmentOf(client, ev.uid); if (!c) continue;
      const r = spine.emit('dock.stamp_nudge', { type: 'consignment', id: ev.uid, week: c.week_start }, { client, event_at: t, source: 'pulse', actor: 'pinpoint', dedupe: `dock.stamp_nudge:${ev.uid}` }); if (!r) continue;   // null = already asked (dedupe)
      const k = { ...compose(client, ev.uid, t, ev.event_at) }; const rc = agency.receipt(client, { category: 'delivery.slot', agent: 'Delivery', subject_type: 'consignment', subject_id: ev.uid, action: `Tracking says ${c.reference || ev.uid} cleared customs ${fmtSyd(ev.event_at)} — confirm it and request the dock for ${fmtSyd(k.requested_for)}?`, reasoning: `No cleared stamp from the team or the partner after 4 business hours; approving records the clearance in your name and asks for the slot (${(k.pos || []).length} POs)`, used: { exec: { kind: 'dock_confirm_request', uid: ev.uid, cleared_at: ev.event_at, as_of: t } } }, 'propose');
      push(client, { title: 'Cleared by tracking — confirm and book?', body: `${c.reference || ev.uid}: customs clearance shows on tracking; approve on Go to stamp it and request the dock`, url: '/go/' }); out.nudges.push({ uid: ev.uid, receipt: rc && rc.id });
    }
    // 3. awaiting approval past the chase window → chase (through the switch), again after another window
    for (const b of db.prepare(`SELECT * FROM dock_booking WHERE client_id = ? AND status IN ('requested','submitted')`).all(client)) {
      const since = b.last_chase_at || b.submitted_at || b.requested_at; if (!since || businessHoursSince(since, t) < s.chase_hours || (b.chases || 0) >= 3) continue;
      const r = await act(client, { category: 'delivery.chase', agent: 'Delivery', subject_type: 'consignment', subject_id: b.consignment_uid || b.booking_ref, action: `Chase ${b.booking_ref || 'the dock booking'} for ${fmtSyd(b.requested_for)} — awaiting approval ${Math.round(businessHoursSince(b.requested_at, t))} business hours`, reasoning: `Requested ${fmtSyd(b.requested_at)}; no approval mail; chase window ${s.chase_hours} h`, exec: { kind: 'dock_chase', id: b.id, as_of: t } });
      out.chases.push({ id: b.id, ...r });
    }
    // 4. delivered today with no POD: the partner at the client's hour, the team at 16:30
    const today = CAL.local(t, ZONE); for (const b of db.prepare(`SELECT * FROM dock_booking WHERE client_id = ? AND status IN ('approved','delivered') AND booked_for IS NOT NULL`).all(client)) {
      if (!b.consignment_uid || CAL.local(b.booked_for, ZONE).day !== today.day || hasStamp(b.consignment_uid, 'pod_sent')) continue;
      if (!b.pod_chased_at && today.hour >= s.pod_hour) { const r = await act(client, { category: 'delivery.pod_chase', agent: 'Delivery', subject_type: 'consignment', subject_id: b.consignment_uid, action: `Ask the partner for today's POD — ${b.booking_ref || b.consignment_uid}`, reasoning: `Delivered ${fmtSyd(b.booked_for)}; no POD stamp by ${s.pod_hour}:00 Sydney; A17 is same-day`, exec: { kind: 'pod_chase', id: b.id, as_of: t } }); out.pod.push({ id: b.id, ...r }); }
      else if (b.pod_chased_at && !b.pod_escalated_at && (today.hour > 16 || (today.hour === 16 && today.minute >= 30))) { await podChase(client, b.id, t, 'escalate'); out.pod.push({ id: b.id, escalated: true }); }
    }
    return out;
  }
  // the approver's clearance stamp: the milestone becomes a person's confirmation (tracking never overrules it) and a human event joins the spine
  function confirmCleared(client, uid, clearedAt, by) {
    const c = consignmentOf(client, uid); if (!c) return null; const day = CAL.local(clearedAt || now(), ZONE).day; const ms = consignments.milestonesFor(uid); const cur = ms.dest_cleared || {};
    consignments.upsertMilestone.run({ uid, stage: 'dest_cleared', planned: cur.planned_at || day, actual: day, state: cur.planned_at && cur.planned_at !== day ? 'amended' : 'confirmed', user: by || 'pulse', detail: 'confirmed from tracking on Pulse\'s proposal', at: now() });
    return spine.emit('consignment.dest_cleared', { type: 'consignment', id: uid, week: c.week_start }, { client, event_at: day, source: 'person', actor: by || 'pulse', dedupe: `consignment.dest_cleared:${uid}:${day}:person`, payload: { mode: c.mode, confirmed_from: 'tracking' } });
  }
  async function execute(client, ex, receipt) {
    switch (ex.kind) { case 'dock_request': return request(client, ex.uid, { as_of: ex.as_of });
      case 'dock_confirm_request': { confirmCleared(client, ex.uid, ex.cleared_at, receipt && receipt.decided_by); return request(client, ex.uid, { as_of: ex.as_of }); } case 'dock_chase': return chase(client, ex.id, ex.as_of); case 'pod_chase': return podChase(client, ex.id, ex.as_of); default: return { error: 'unknown_exec' }; }
  }
  // ── what the screens read ──
  function forConsignment(client, uid) { const b = bookingOf(client, uid); if (!b) return null; let log = []; try { log = JSON.parse(b.change_log || '[]'); } catch (_) {} return { id: b.id, ref: b.booking_ref, pin: b.pin, status: b.status, location: b.location, requested_for: b.requested_for, booked_for: b.booked_for, requested_at: b.requested_at, approved_at: b.approved_at, slip_days: b.slip_days, approval_minutes: b.approval_minutes, changes: b.changes, change_log: log, chases: b.chases, source: b.source, pos: (() => { try { return JSON.parse(b.po_list || '[]').length; } catch (_) { return 0; } })() }; }
  function list(client, q) { const rows = db.prepare(`SELECT d.*, c.reference, c.week_start, c.mode FROM dock_booking d LEFT JOIN consignment c ON c.consignment_uid = d.consignment_uid AND c.client_id = d.client_id WHERE d.client_id = ? ${q && q.week ? 'AND c.week_start = ?' : ''} ORDER BY d.id DESC LIMIT 200`).all(...(q && q.week ? [client, q.week] : [client])); return rows.map(r => ({ ...r, po_list: undefined, pos: (() => { try { return JSON.parse(r.po_list || '[]').length; } catch (_) { return 0; } })(), change_log: (() => { try { return JSON.parse(r.change_log || '[]'); } catch (_) { return []; } })() })); }
  function mount(app) {
    const who = (req) => { try { const t = (req.auth && req.auth.orgId && typeof tenancyResolve === 'function') ? tenancyResolve(req.auth.orgId, req.auth.orgRole) : null; return { internal: !t || t.org_type === 'internal', client: !!(t && t.org_type === 'client'), partner: !!(t && t.org_type === 'partner') }; } catch (_) { return { internal: true }; } };
    app.get('/dock/settings', authenticateRequest, requireRole(['admin']), requireInternalOrg, (req, res) => res.json(settings(curClient())));
    app.put('/dock/settings', authenticateRequest, requireRole(['admin']), requireInternalOrg, writeOpLimiter, (req, res) => res.json(setSettings(curClient(), req.body || {})));
    app.get('/dock/bookings', authenticateRequest, (req, res) => { const w = who(req); const rows = list(curClient(), req.query || {}); res.json({ bookings: w.internal ? rows : rows.map(r => ({ ...r, pin: undefined, chases: undefined, receipt_id: undefined })) }); });
    // a booking made in the portal before Pinpoint knew the box: attach the ref by hand
    app.post('/dock/bookings/:id/attach', authenticateRequest, requireRole(['admin', 'supplier']), writeOpLimiter, (req, res) => { const w = who(req); if (w.client) return res.status(403).json({ error: 'not_available_to_client' }); const uid = str(req.body && req.body.consignment_uid); const c = consignmentOf(curClient(), uid); if (!c) return res.status(400).json({ error: 'consignment' }); db.prepare('UPDATE dock_booking SET consignment_uid = ?, updated_at = ? WHERE id = ? AND client_id = ?').run(uid, now(), req.params.id, curClient()); const b = db.prepare('SELECT * FROM dock_booking WHERE id = ?').get(req.params.id); if (b && b.booked_for) writeLastMile(curClient(), c, b.booked_for); res.json({ ok: true, dock: forConsignment(curClient(), uid) }); });
    // VelOzity moves the slot (in the portal, or through the API later): the intent is recorded so the next "time changed" mail is ours, not the client's
    app.post('/dock/bookings/:id/time', authenticateRequest, requireRole(['admin', 'supplier']), writeOpLimiter, (req, res) => { const w = who(req); if (w.client) return res.status(403).json({ error: 'not_available_to_client' }); const to = str(req.body && req.body.to); if (!/^\d{4}-\d{2}-\d{2}T/.test(to)) return res.status(400).json({ error: 'to' }); db.prepare('UPDATE dock_booking SET pending_change_to = ?, updated_at = ? WHERE id = ? AND client_id = ?').run(new Date(to).toISOString(), now(), req.params.id, curClient()); res.json({ ok: true }); });
    app.post('/dock/bookings/:id/delivered', authenticateRequest, requireRole(['admin', 'supplier']), writeOpLimiter, (req, res) => { const w = who(req); if (w.client) return res.status(403).json({ error: 'not_available_to_client' }); const t = now(); db.prepare(`UPDATE dock_booking SET status = 'delivered', delivered_at = ?, updated_at = ? WHERE id = ? AND client_id = ?`).run(t, t, req.params.id, curClient()); res.json({ ok: true }); });
    // Mobiledock → Pinpoint: the webhook (shape is Mobiledock's; the essentials are read defensively), keyed by a shared secret
    app.post('/mobiledock/webhook', async (req, res) => { const secret = process.env.MOBILEDOCK_WEBHOOK_SECRET || ''; if (!secret || str(req.query.key || req.headers['x-webhook-key']) !== secret) return res.status(401).json({ error: 'key' });
      try { const p = api.fromWebhook(req.body || {}); if (!p) return res.json({ ok: true, ignored: true }); const r = await ingest(null, p, { source: 'webhook', at: now() }); res.json(r); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
    // the parser, callable for a pasted mail (and for tests): same path as the mailbox
    app.post('/dock/ingest', authenticateRequest, requireRole(['admin']), requireInternalOrg, writeOpLimiter, async (req, res) => { const p = parse(str(req.body && req.body.subject), String(req.body && req.body.text || '')); if (!p) return res.status(400).json({ error: 'not_a_mobiledock_mail' }); res.json(await ingest(curClient(), p, { source: 'mail', at: str(req.body && req.body.at) || now() })); });
  }
  return { mount, settings, setSettings, compose, request, parse, ingest, inboundHook, tick, execute, forConsignment, list, chase, podChase, slotFor, confirmCleared };
};
