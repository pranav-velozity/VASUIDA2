/* ── VelOzity Pinpoint — Overages drop 2: returns (RTV) ──
   The rejected lines of a week become return batches, one per supplier per week, and the batch is
   the warehouse's pick list. Stages, each with a date and who:
     rejected → picked (units confirmed, hold cards on) → packed (cartons, labels)
              → told (return note mailed to the supplier contact from the plan)
              → collected (by the supplier, or shipped by us with a courier reference)
   Storage counts from the Saturday of the handover week to collection (the charge is drop 3; the
   days are recorded here). PDFs: hold card per line, the pick list, the return note.
   Go: a card per batch for VelOzity admins and ops — ✓ moves it one stage. The client sees the
   return state on its rejected lines, nothing more. Behind the same `overages` rule. */
'use strict';

module.exports = function rtv(deps) {
  const SPINE = deps.spine || null;
  const { db, OVG, BI, onStockChange, pulseFrom, recordOutbound, sendViaResend, parseEmailList, authenticateRequest, requireRole, requireInternalOrg, tenancyResolve, writeOpLimiter, log } = deps; const L = log || console;
  const crypto = require('crypto'); const PDFDocument = require('pdfkit'); const WD = require('./workdays');
  const str = (v) => String(v == null ? '' : v).trim(); const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n : null; };
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const now = () => new Date().toISOString(); const id = (p) => p + '_' + crypto.randomBytes(8).toString('hex');
  const sydDay = (t) => new Intl.DateTimeFormat('en-CA', { timeZone: 'Australia/Sydney', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date(t == null ? Date.now() : t));
  const addDays = (ymd, n) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
  const dayDiff = (a, b) => Math.round((new Date(b + 'T00:00:00Z') - new Date(a + 'T00:00:00Z')) / 86400000);
  const mondayOf = (ymd) => { const d = new Date(ymd + 'T00:00:00Z'); const wd = (d.getUTCDay() + 6) % 7; d.setUTCDate(d.getUTCDate() - wd); return d.toISOString().slice(0, 10); };
  const isoWeek = (ymd) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + 4 - ((d.getUTCDay() + 6) % 7 + 1)); const y = new Date(Date.UTC(d.getUTCFullYear(), 0, 1)); return 'W' + String(Math.ceil(((d - y) / 86400000 + 1) / 7)).padStart(2, '0'); };
  const fmtD = (s) => { if (!/^\d{4}-\d{2}-\d{2}/.test(String(s || ''))) return '—'; const d = new Date(String(s).slice(0, 10) + 'T00:00:00Z'); return d.toLocaleDateString('en-AU', { weekday: 'short', day: 'numeric', month: 'short', timeZone: 'UTC' }).replace(',', ''); };
  const money = (v) => 'USD ' + Number(v || 0).toLocaleString('en-US', { maximumFractionDigits: 0 });
  const J = (s, f) => { try { const v = JSON.parse(s); return v == null ? f : v; } catch (_) { return f; } };

  db.exec(`
    CREATE TABLE IF NOT EXISTS rtv_batch (
      id TEXT PRIMARY KEY, client_id TEXT NOT NULL, week_start TEXT NOT NULL, supplier TEXT NOT NULL, supplier_email TEXT,
      ref TEXT NOT NULL, seq INTEGER NOT NULL,
      state TEXT NOT NULL DEFAULT 'rejected',    -- rejected | picked | packed | told | collected
      rejected_at TEXT, picked_at TEXT, picked_by TEXT, packed_at TEXT, packed_by TEXT, cartons INTEGER, labels INTEGER,
      told_at TEXT, told_to TEXT, told_by TEXT, collected_at TEXT, collected_by TEXT, collect_mode TEXT, courier_ref TEXT, courier_cost REAL,
      storage_from TEXT NOT NULL, note TEXT, created_at TEXT NOT NULL, updated_at TEXT,
      UNIQUE (client_id, ref)
    );
    CREATE INDEX IF NOT EXISTS idx_rtv_batch ON rtv_batch(client_id, week_start, state);
  `);
  for (const col of ['batch_id TEXT', 'picked_units INTEGER']) { try { db.exec(`ALTER TABLE overage ADD COLUMN ${col}`); } catch (_) {} }
  const STAGES = ['rejected', 'picked', 'packed', 'told', 'collected'];
  const next = (s) => STAGES[Math.min(STAGES.length - 1, STAGES.indexOf(s) + 1)];
  const batch = (bid) => db.prepare('SELECT * FROM rtv_batch WHERE id = ?').get(bid);
  const linesOf = (bid) => db.prepare('SELECT * FROM overage WHERE batch_id = ? ORDER BY po, sku').all(bid);

  // ── batches from the rejects: one open batch per client × week × supplier; a reject after the
  //    batch has been picked starts a new one ──
  function sync(client) {
    const t = now(); const rows = db.prepare(`SELECT * FROM overage WHERE client_id = ? AND state = 'rejected' AND batch_id IS NULL ORDER BY week_start, supplier`).all(client);
    for (const r of rows) {
      let b = db.prepare(`SELECT * FROM rtv_batch WHERE client_id = ? AND week_start = ? AND supplier = ? AND state = 'rejected' ORDER BY seq DESC LIMIT 1`).get(client, r.week_start, r.supplier);
      if (!b) { const seq = (db.prepare(`SELECT COALESCE(MAX(seq), 0) s FROM rtv_batch WHERE client_id = ? AND week_start = ?`).get(client, r.week_start).s || 0) + 1;
        const ref = `RTV-${r.week_start.slice(2, 4)}${isoWeek(r.week_start).slice(1)}-${String(seq).padStart(3, '0')}`; const bid = id('rtv');
        db.prepare(`INSERT INTO rtv_batch (id, client_id, week_start, supplier, supplier_email, ref, seq, state, rejected_at, storage_from, created_at, updated_at) VALUES (?,?,?,?,?,?,?,'rejected',?,?,?,?)`).run(bid, client, r.week_start, r.supplier, r.supplier_email || null, ref, seq, r.decided_at || t, addDays(r.week_start, 5), t, t); b = batch(bid); }
      db.prepare('UPDATE overage SET batch_id = ?, updated_at = ? WHERE id = ?').run(b.id, t, r.id);
      if (!b.supplier_email && r.supplier_email) db.prepare('UPDATE rtv_batch SET supplier_email = ? WHERE id = ?').run(r.supplier_email, b.id);
    }
    // a line undone or re-accepted leaves its batch; an emptied batch that nobody has touched goes
    for (const r of db.prepare(`SELECT id, batch_id FROM overage WHERE client_id = ? AND batch_id IS NOT NULL AND state <> 'rejected'`).all(client)) db.prepare('UPDATE overage SET batch_id = NULL, picked_units = NULL WHERE id = ?').run(r.id);
    db.prepare(`DELETE FROM rtv_batch WHERE client_id = ? AND state = 'rejected' AND NOT EXISTS (SELECT 1 FROM overage o WHERE o.batch_id = rtv_batch.id)`).run(client);
  }
  // may this line still be undone? only while its batch has not been picked
  function lineLocked(row) { if (!row || !row.batch_id) return false; const b = batch(row.batch_id); return !!(b && b.state !== 'rejected'); }

  // ── shape ──
  function storageDays(b) { const to = b.collected_at ? sydDay(new Date(b.collected_at)) : sydDay(); return Math.max(0, dayDiff(b.storage_from, to)); }
  function shape(b, internal) {
    const lines = linesOf(b.id); const units = lines.reduce((a, l) => a + (l.picked_units == null ? l.over : l.picked_units), 0), value = lines.reduce((a, l) => a + (Number(l.value) || 0), 0);
    const out = { id: b.id, ref: b.ref, client: b.client_id, week_start: b.week_start, label: isoWeek(b.week_start), supplier: b.supplier, state: b.state, next: b.state === 'collected' ? null : next(b.state),
      units, value: Math.round(value * 100) / 100, lines: lines.length, cartons: b.cartons, labels: b.labels,
      stages: { rejected: { at: b.rejected_at }, picked: { at: b.picked_at, by: b.picked_by }, packed: { at: b.packed_at, by: b.packed_by, cartons: b.cartons, labels: b.labels }, told: { at: b.told_at, to: b.told_to ? J(b.told_to, []) : [], by: b.told_by }, collected: { at: b.collected_at, by: b.collected_by, mode: b.collect_mode, courier_ref: b.courier_ref } },
      storage: { from: b.storage_from, days: b.state === 'collected' || sydDay() >= b.storage_from ? storageDays(b) : 0, running: b.state !== 'collected' && sydDay() >= b.storage_from }, note: b.note,
      items: lines.map(l => { const u = uidsOf(l.id); return { id: l.id, po: l.po, sku: l.sku, product: l.product, brand: l.brand, dept_code: l.dept_code, planned: l.planned, applied: l.applied, over: l.over, value: l.value, picked_units: l.picked_units, uids: u.map(x => x.uid), uids_held: u.filter(x => !x.returned_at).length, uids_returned: u.filter(x => x.returned_at).length, proposed: b.state === 'rejected' ? proposeUids(b.client_id, l).map(x => x.uid) : undefined }; }) };
    if (internal) { out.supplier_email = b.supplier_email; out.courier_cost = b.courier_cost; }
    return out;
  }
  function list(client, ws, internal) {
    sync(client); ws = ws ? mondayOf(ws) : null;
    const rows = db.prepare(`SELECT * FROM rtv_batch WHERE client_id = ? AND state <> 'collected' ORDER BY week_start DESC, seq`).all(client);
    const hist = db.prepare(`SELECT * FROM rtv_batch WHERE client_id = ? AND week_start >= ? ORDER BY week_start DESC, seq`).all(client, addDays(mondayOf(sydDay()), -35));
    return { client, week_start: ws, batches: rows.map(b => shape(b, internal)), history: hist.map(b => { const s = shape(b, internal); return { id: s.id, ref: s.ref, label: s.label, week_start: s.week_start, supplier: s.supplier, state: s.state, units: s.units, value: s.value, cartons: s.cartons, rejected_at: b.rejected_at, collected_at: b.collected_at, storage_days: s.storage.days }; }) };
  }
  // for the client's line chips: batch state by line
  function stateByLine(client, ws) { const o = {}; for (const r of db.prepare(`SELECT o.id, b.state, b.ref FROM overage o JOIN rtv_batch b ON b.id = o.batch_id WHERE o.client_id = ? AND o.week_start = ?`).all(client, ws)) o[r.id] = { state: r.state, ref: r.ref }; return o; }

  // ── the UIDs: proposed (the last N applied for the PO × SKU), confirmed at Picked, moved out of
  //    records into records_rtv so every client count drops them; returned_at set at Collected ──
  const uidsOf = (overageId) => db.prepare(`SELECT uid, held_at, returned_at FROM records_rtv WHERE overage_id = ? ORDER BY completed_at DESC, uid`).all(overageId);
  function proposeUids(client, line) {
    const n = line.picked_units == null ? line.over : line.picked_units; if (!(n > 0)) return [];
    return db.prepare(`SELECT id, uid FROM records WHERE client_id = ? AND po_number = ? AND sku_code = ? AND status = 'complete' ORDER BY completed_at DESC, rowid DESC LIMIT ?`).all(client, line.po, line.sku, n);
  }
  // moves the confirmed UIDs of one line; refuses anything that is not that PO × SKU's applied stock
  function holdUids(b, line, uids, who) {
    const want = [...new Set((uids || []).map(u => str(u)).filter(Boolean))]; const n = line.picked_units == null ? line.over : line.picked_units;
    if (want.length !== n) return { error: 'count', message: `${line.sku}: ${want.length} UID${want.length === 1 ? '' : 's'} given, ${n} picked` };
    const rows = [], bad = [];
    for (const u of want) { const r = db.prepare(`SELECT * FROM records WHERE client_id = ? AND po_number = ? AND sku_code = ? AND uid = ? AND status = 'complete'`).get(b.client_id, line.po, line.sku, u); if (r) rows.push(r); else bad.push(u); }
    if (bad.length) return { error: 'uids', message: `${line.sku}: not in this PO × SKU's applied stock: ${bad.slice(0, 5).join(', ')}${bad.length > 5 ? ' +' + (bad.length - 5) : ''}`, bad };
    const t = now(); const ins = db.prepare(`INSERT INTO records_rtv (id, date_local, mobile_bin, sscc_label, po_number, sku_code, uid, status, completed_at, sync_state, client_id, rtv_batch_id, overage_id, held_at, held_by) VALUES (@id,@date_local,@mobile_bin,@sscc_label,@po_number,@sku_code,@uid,@status,@completed_at,@sync_state,@client_id,@rtv_batch_id,@overage_id,@held_at,@held_by)`);
    const del = db.prepare('DELETE FROM records WHERE id = ?');
    for (const r of rows) { ins.run({ id: r.id, date_local: r.date_local, mobile_bin: r.mobile_bin, sscc_label: r.sscc_label, po_number: r.po_number, sku_code: r.sku_code, uid: r.uid, status: r.status, completed_at: r.completed_at, sync_state: r.sync_state, client_id: r.client_id, rtv_batch_id: b.id, overage_id: line.id, held_at: t, held_by: who || null }); del.run(r.id); }
    return { ok: true, held: rows.length };
  }
  // back into stock — an admin's undo of a pick (wrong cartons, the client changed its mind before collection)
  function releaseBatch(b, who) {
    const rows = db.prepare('SELECT * FROM records_rtv WHERE rtv_batch_id = ?').all(b.id); const t = now();
    const ins = db.prepare(`INSERT OR IGNORE INTO records (id, date_local, mobile_bin, sscc_label, po_number, sku_code, uid, status, completed_at, sync_state, client_id) VALUES (@id,@date_local,@mobile_bin,@sscc_label,@po_number,@sku_code,@uid,@status,@completed_at,@sync_state,@client_id)`);
    const tx = db.transaction(() => { for (const r of rows) { ins.run(r); db.prepare('DELETE FROM records_rtv WHERE id = ?').run(r.id); }
      db.prepare(`UPDATE rtv_batch SET state = 'rejected', picked_at = NULL, picked_by = NULL, packed_at = NULL, packed_by = NULL, cartons = NULL, labels = NULL, note = COALESCE(note || ' · ', '') || ?, updated_at = ? WHERE id = ?`).run(`released to stock by ${who || 'admin'} ${t.slice(0, 16)}`, t, b.id);
      db.prepare('UPDATE overage SET picked_units = NULL WHERE batch_id = ?').run(b.id); });
    tx(); try { if (onStockChange) onStockChange(); } catch (_) {} return { ok: true, released: rows.length };
  }
  // stock on hold at VelOzity as of a date: pulled on or before it, not collected by it
  function holdStock(client, asOf) {
    const day = /^\d{4}-\d{2}-\d{2}$/.test(str(asOf)) ? str(asOf) : sydDay(); const cut = day + 'T23:59:59.999Z';
    const rows = db.prepare(`SELECT r.rtv_batch_id, r.po_number, r.sku_code, COUNT(*) units, MIN(r.held_at) held_from FROM records_rtv r WHERE r.client_id = ? AND r.held_at <= ? AND (r.returned_at IS NULL OR r.returned_at > ?) GROUP BY r.rtv_batch_id, r.po_number, r.sku_code ORDER BY r.rtv_batch_id, r.po_number, r.sku_code`).all(client, cut, cut);
    const out = []; const byB = {};
    for (const r of rows) { const b = batch(r.rtv_batch_id); if (!b) continue; const o = byB[b.id] || (byB[b.id] = { ref: b.ref, supplier: b.supplier, week: isoWeek(b.week_start), week_start: b.week_start, cartons: b.cartons, state: b.state, storage_from: b.storage_from, units: 0, lines: [] }); o.units += r.units; o.lines.push({ po: r.po_number, sku: r.sku_code, units: r.units, held_from: r.held_from }); }
    for (const o of Object.values(byB)) { out.push({ ...o, days_held: Math.max(0, dayDiff(o.storage_from, day)) }); }
    return { client, as_of: day, units: out.reduce((a, o) => a + o.units, 0), batches: out };
  }

  // ── stages ──
  function stage(b, body, who) {
    const t = now(); const s = str(body.stage); if (!STAGES.includes(s) || s === 'rejected') return { error: 'stage' };
    const want = STAGES.indexOf(s), have = STAGES.indexOf(b.state); if (want !== have + 1 && !(want <= have && body.redo)) return { error: 'order', message: `${b.ref} is ${b.state}; next is ${next(b.state)}` };
    if (s === 'picked') { const picked = body.picked && typeof body.picked === 'object' ? body.picked : {}; const uids = body.uids && typeof body.uids === 'object' ? body.uids : {};
      // the UIDs leave the client's stock here, and only here: what the warehouse confirms, else the last N applied
      const plan = []; for (const l of linesOf(b.id)) { const n = num(picked[l.id]); const units = n == null ? l.over : Math.max(0, Math.min(l.over, Math.round(n))); const line = { ...l, picked_units: units }; const list = Array.isArray(uids[l.id]) ? uids[l.id] : proposeUids(b.client_id, line).map(x => x.uid); plan.push({ line, units, list }); }
      let result = null; const tx = db.transaction(() => { for (const p of plan) { db.prepare('UPDATE overage SET picked_units = ? WHERE id = ?').run(p.units, p.line.id); if (p.units > 0) { const r = holdUids(b, p.line, p.list, who); if (r.error) throw Object.assign(new Error(r.message), { code: r.error, bad: r.bad }); } } db.prepare(`UPDATE rtv_batch SET state = 'picked', picked_at = ?, picked_by = ?, updated_at = ? WHERE id = ?`).run(t, who, t, b.id); });
      try { tx(); } catch (e) { return { error: e.code || 'uids', message: e.message, bad: e.bad }; } try { if (onStockChange) onStockChange(); } catch (_) {} }
    else if (s === 'packed') { const c = Math.max(1, Math.round(num(body.cartons) || 1)); const lab = Math.max(0, Math.round(num(body.labels) == null ? c * 2 : num(body.labels))); db.prepare(`UPDATE rtv_batch SET state = 'packed', packed_at = ?, packed_by = ?, cartons = ?, labels = ?, note = COALESCE(?, note), updated_at = ? WHERE id = ?`).run(t, who, c, lab, str(body.note) || null, t, b.id); }
    else if (s === 'told') { db.prepare(`UPDATE rtv_batch SET state = 'told', told_at = ?, told_to = ?, told_by = ?, updated_at = ? WHERE id = ?`).run(t, JSON.stringify(parseEmailList(str(body.to))), who, t, b.id); }
    else if (s === 'collected') { const mode = str(body.mode) === 'courier' ? 'courier' : 'supplier'; const day = /^\d{4}-\d{2}-\d{2}$/.test(str(body.date)) ? str(body.date) : sydDay();
      db.prepare(`UPDATE rtv_batch SET state = 'collected', collected_at = ?, collected_by = ?, collect_mode = ?, courier_ref = ?, courier_cost = ?, updated_at = ? WHERE id = ?`).run(day + 'T12:00:00.000Z', str(body.by) || who, mode, str(body.courier_ref) || null, num(body.courier_cost), t, b.id);
      db.prepare(`UPDATE records_rtv SET returned_at = ? WHERE rtv_batch_id = ? AND returned_at IS NULL`).run(day + 'T12:00:00.000Z', b.id); }
    if ('supplier_email' in body) db.prepare('UPDATE rtv_batch SET supplier_email = ? WHERE id = ?').run(str(body.supplier_email) || null, b.id);
    try { if (SPINE) { const nb = batch(b.id); SPINE.emit(`rtv.${s}`, { type: 'batch', id: b.id, week: b.week_start || null }, { client: b.client_id, source: 'person', actor: who || null, event_at: s === 'collected' && nb && nb.collected_at ? nb.collected_at : undefined, payload: { ref: b.ref, supplier: b.supplier || null, units: nb && nb.units, cartons: nb && nb.cartons, labels: nb && nb.labels } }); } } catch (_) {}
    return { ok: true, batch: shape(batch(b.id), true) };
  }

  // ── the return note to the supplier ──
  const mailCfgOf = (client) => { let c = {}; try { c = BI.mailCfg(client) || {}; } catch (_) {} return { cc: parseEmailList(c.overages_cc || c.internal_to || ''), internal: parseEmailList(c.internal_to || '') }; };
  const appBase = () => { try { return BI.appBase(); } catch (_) { return ''; } };
  function noteText(b) {
    const s = shape(b, true); const collectBy = WD.addWorkdays(sydDay(), 5);
    const lines = s.items.map(l => `  PO ${l.po} · ${l.sku} · ${l.product} · ${l.picked_units == null ? l.over : l.picked_units} units`).join('\n');
    return { subject: `${s.ref} · return to ${s.supplier} · ${s.units} units · ${s.label}`, collectBy,
      text: `${b.client_id} has rejected ${s.units} units delivered above the purchase order${s.items.length > 1 ? 's' : ''} below. They are packed in ${s.cartons || 1} carton${(s.cartons || 1) === 1 ? '' : 's'} at VelOzity, reference ${s.ref}, and ready for collection.\n\n${lines}\n\nPlease collect by ${fmtD(collectBy)} and reply with a collection time. Storage applies from ${fmtD(s.storage.from)}. Quote ${s.ref} on the pickup.` };
  }
  async function tell(b, body, who) {
    const from = pulseFrom(); if (!from) return { error: 'no_sender', message: 'Pulse has no sender address (PULSE_EMAIL_FROM)' };
    if ('supplier_email' in (body || {})) { db.prepare('UPDATE rtv_batch SET supplier_email = ? WHERE id = ?').run(str(body.supplier_email) || null, b.id); b = batch(b.id); }
    const to = [...new Set([...parseEmailList(b.supplier_email || ''), ...parseEmailList(str(body && body.to))])]; if (!to.length) return { error: 'no_supplier_email', message: 'No supplier address — type one (the plan upload can carry supplier_contact_email)' };
    const m = mailCfgOf(b.client_id); const n = noteText(b); const s = shape(b, true);
    const rows = s.items.map(l => `<tr><td style="padding:6px 8px 6px 0;font-size:12.5px;border-top:1px solid #F0F0F2;"><b>${esc(l.product)}</b><br><span style="color:#6E6E73;">PO ${esc(l.po)} · ${esc(l.sku)}</span></td><td style="padding:6px 0 6px 8px;font-size:12.5px;text-align:right;border-top:1px solid #F0F0F2;font-weight:700;">${l.picked_units == null ? l.over : l.picked_units} units</td></tr>`).join('');
    const html = `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Inter,sans-serif;background:#F5F5F7;padding:24px;"><div style="max-width:620px;margin:0 auto;background:#fff;border-radius:14px;padding:22px 24px;border:.5px solid rgba(0,0,0,.08);">
      <div style="font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:#6E6E73;font-weight:600;">VelOzity · return to supplier</div><h2 style="margin:6px 0 12px;font-size:18px;color:#1C1C1E;">${esc(s.ref)} · ${esc(s.units)} units for collection</h2>
      <p style="font-size:13px;">${esc(b.client_id)} has rejected ${s.units} units delivered above the purchase order${s.items.length > 1 ? 's' : ''} below. They are packed in <b>${s.cartons || 1} carton${(s.cartons || 1) === 1 ? '' : 's'}</b> at VelOzity, reference <b>${esc(s.ref)}</b>, and ready for collection.</p>
      <table style="width:100%;border-collapse:collapse;margin:8px 0;">${rows}</table>
      <p style="font-size:13px;">Please collect by <b>${esc(fmtD(n.collectBy))}</b> and reply to this mail with a collection time. Storage applies from ${esc(fmtD(s.storage.from))}. Quote ${esc(s.ref)} on the pickup.</p>
      <div style="margin-top:18px;font-size:11px;color:#AEAEB2;">Sent by Pulse for VelOzity. Replies reach the VelOzity team.</div></div></div>`;
    const r = await sendViaResend({ from, to, cc: m.cc.length ? m.cc : undefined, subject: n.subject, html, text: n.text });
    const t = now(); db.prepare(`UPDATE rtv_batch SET state = CASE WHEN state IN ('rejected','picked','packed') THEN 'told' ELSE state END, told_at = ?, told_to = ?, told_by = ?, updated_at = ? WHERE id = ?`).run(t, JSON.stringify(to), who || 'pulse', t, b.id);
    try { if (recordOutbound) recordOutbound({ client: b.client_id, title: n.subject, detail: n.text, to, cc: m.cc, subject: n.subject, body: n.text, source: 'rtv' }); } catch (e) { L.warn('[rtv] pulse thread ' + e.message); }
    return { ok: true, id: r && r.id, to, cc: m.cc, batch: shape(batch(b.id), true) };
  }

  // ── PDFs ──
  function pdf(kind, b) {
    const s = shape(b, true);
    return new Promise((resolve, reject) => {
      const hold = kind === 'hold'; const doc = new PDFDocument({ size: hold ? 'A6' : 'A4', margin: hold ? 18 : 48, autoFirstPage: false, compress: true, info: { Title: `${s.ref} ${kind}`, Author: 'VelOzity Pinpoint' } });
      const chunks = []; doc.on('data', c => chunks.push(c)); doc.on('end', () => resolve(Buffer.concat(chunks))); doc.on('error', reject);
      const head = (title, sub) => { doc.font('Helvetica-Bold').fontSize(hold ? 16 : 20).fillColor('#1C1C1E').text(title); doc.font('Helvetica').fontSize(hold ? 9 : 10.5).fillColor('#6E6E73').text(sub); doc.moveDown(0.6); };
      if (hold) { for (const l of s.items) { doc.addPage(); doc.font('Helvetica-Bold').fontSize(22).fillColor('#990033').text('HOLD · DO NOT SHIP'); doc.moveDown(0.3);
          doc.font('Helvetica-Bold').fontSize(14).fillColor('#1C1C1E').text(s.ref); doc.font('Helvetica').fontSize(10).fillColor('#6E6E73').text(`${s.supplier} · ${s.label} · return to supplier`); doc.moveDown(0.8);
          doc.font('Helvetica-Bold').fontSize(12).fillColor('#1C1C1E').text(l.product); doc.font('Helvetica').fontSize(11).text(`PO ${l.po}`); doc.text(`SKU ${l.sku}`); doc.moveDown(0.5);
          doc.font('Helvetica-Bold').fontSize(30).text(`${l.picked_units == null ? l.over : l.picked_units} units`); doc.font('Helvetica').fontSize(9).fillColor('#6E6E73').text(`received ${l.applied} · planned ${l.planned} · rejected by ${b.client_id}`); } }
      else if (kind === 'pick') { doc.addPage(); head(`Pick list · ${s.ref}`, `${s.supplier} · ${s.label} · ${s.units} units in ${s.items.length} line${s.items.length === 1 ? '' : 's'} · pull the last-applied units first · one hold card per line`);
        const y0 = doc.y; const cols = [48, 300, 380, 440, 500]; doc.font('Helvetica-Bold').fontSize(9).fillColor('#6E6E73'); ['Line', 'PO · SKU', 'Pull', 'Picked', 'Carton'].forEach((h, i) => doc.text(h, cols[i], y0, { width: i === 0 ? 240 : 70 })); doc.moveDown(0.8);
        for (const l of s.items) { const y = doc.y; doc.font('Helvetica-Bold').fontSize(10.5).fillColor('#1C1C1E').text(l.product, cols[0], y, { width: 240 }); doc.font('Helvetica').fontSize(9).fillColor('#6E6E73').text(`${l.brand || ''}${l.brand ? ' · ' : ''}${l.dept_code} · received ${l.applied}, planned ${l.planned}`, cols[0], doc.y, { width: 240 });
          doc.font('Helvetica').fontSize(10).fillColor('#1C1C1E').text(`${l.po}\n${l.sku}`, cols[1], y, { width: 76 }); doc.font('Helvetica-Bold').fontSize(14).text(String(l.picked_units == null ? l.over : l.picked_units), cols[2], y, { width: 50 }); doc.font('Helvetica').fontSize(10).text('______', cols[3], y + 2); doc.text('______', cols[4], y + 2); doc.moveDown(1.2); }
        doc.moveDown(1); doc.font('Helvetica').fontSize(9).fillColor('#6E6E73').text(`Picked by ____________________   date __________   cartons ______   labels printed ______`); }
      else { doc.addPage(); const n = noteText(b); head(`Return note · ${s.ref}`, `To ${s.supplier} · from VelOzity on behalf of ${b.client_id} · ${fmtD(sydDay())}`);
        doc.font('Helvetica').fontSize(11).fillColor('#1C1C1E').text(n.text.split('\n\n')[0]); doc.moveDown(0.6);
        for (const l of s.items) { doc.font('Helvetica-Bold').fontSize(11).text(`${l.picked_units == null ? l.over : l.picked_units} units`, { continued: true }).font('Helvetica').text(`  ${l.product} · PO ${l.po} · ${l.sku}`); }
        doc.moveDown(0.8); doc.font('Helvetica').fontSize(11).text(`Please collect by ${fmtD(n.collectBy)}. Storage applies from ${fmtD(s.storage.from)}. Quote ${s.ref} on the pickup.`); doc.moveDown(1.2);
        doc.font('Helvetica').fontSize(9).fillColor('#6E6E73').text(`Cartons ${s.cartons || '—'} · labels ${s.labels || '—'} · packed ${s.stages.packed.at ? fmtD(s.stages.packed.at) : '—'}${s.stages.packed.by ? ' by ' + s.stages.packed.by : ''}`); doc.text(`Collected ____________________   by ____________________   date __________`); }
      doc.end();
    });
  }

  // ── Go cards: VelOzity admins and ops, one per batch not yet collected ──
  function cards(client, role) {
    const out = []; if (OVG.level(client) < 1 || role === 'client') return out; sync(client);
    for (const b of db.prepare(`SELECT * FROM rtv_batch WHERE client_id = ? AND state <> 'collected' ORDER BY week_start, seq`).all(client)) {
      const s = shape(b, true); const nx = s.next; const base = { client, booking_id: null, ref: s.ref, mode: 'Return', id: 'rtv:' + b.id, kind: 'rtv', amount: s.value || null,
        title: `${s.ref} · ${s.supplier} · ${s.units} units`, sub: `${s.label} · ${s.items.length} line${s.items.length === 1 ? '' : 's'} · ${b.state === 'rejected' ? 'to pick' : b.state}${b.state === 'packed' ? ' · ' + (b.cartons || 1) + ' carton' + ((b.cartons || 1) === 1 ? '' : 's') : ''}${s.storage.running ? ' · storage day ' + s.storage.days : ''}`,
        chips: [...s.items.slice(0, 3).map(l => ({ text: `${l.product.slice(0, 36)} · ${l.picked_units == null ? l.over : l.picked_units}`, tone: 'grey' })), ...(s.items.length > 3 ? [{ text: '+' + (s.items.length - 3) + ' more', tone: 'grey' }] : [])] };
      let yes = null, blocked = null;
      if (nx === 'picked') yes = { label: 'Picked', say: `${s.ref}: all ${s.units} units pulled into hold cartons`, method: 'POST', path: `/overages/returns/${b.id}/stage`, body: { stage: 'picked' } };
      else if (nx === 'packed') yes = { label: 'Packed', say: `${s.ref} packed — how many cartons, how many labels?`, method: 'POST', path: `/overages/returns/${b.id}/stage`, body: { stage: 'packed' }, needs: 'cartons' };
      else if (nx === 'told') { if (!b.supplier_email) blocked = 'no supplier address — add it on Pinpoint → Overages → Returns'; yes = { label: 'Tell supplier', say: `Mail the return note for ${s.ref} to ${b.supplier_email || 'the supplier'}`, method: 'POST', path: `/overages/returns/${b.id}/tell`, body: {} }; }
      else if (nx === 'collected') yes = { label: 'Collected', say: `${s.ref} collected — who took it (or the courier reference)?`, method: 'POST', path: `/overages/returns/${b.id}/stage`, body: { stage: 'collected' }, needs: 'collected' };
      out.push({ ...base, blocked, yes, no: { label: 'Later', say: `Leave ${s.ref} for now`, local: true } });
    }
    return out;
  }

  // ── drop 3: the week's invoice lines (Finance → Invoices → RTV), from the rate card ──
  // One block per collected batch of the week: handling per rejected unit, the per-supplier minimum as a
  // top-up line when it is more, hold storage per carton per day (Saturday of the handover week → collection),
  // carton labels, and courier at cost as paid on behalf. A rate at 0 leaves its line off.
  function invoiceLines(client, ws, rateOf) {
    ws = mondayOf(ws); sync(client);
    const R = { unit: Number(rateOf('rtv_handling_unit')) || 0, min: Number(rateOf('rtv_min_supplier')) || 0, storage: Number(rateOf('rtv_storage_carton_day')) || 0, label: Number(rateOf('rtv_carton_label')) || 0 };
    const r2 = (v) => Math.round(Number(v || 0) * 100) / 100; const lines = []; const blocks = []; const pending = [];
    for (const b of db.prepare(`SELECT * FROM rtv_batch WHERE client_id = ? AND week_start = ? ORDER BY seq`).all(client, ws)) {
      const s = shape(b, true); if (b.state !== 'collected') { pending.push({ ref: s.ref, supplier: s.supplier, state: b.state, units: s.units, storage_days: s.storage.days }); continue; }
      const tag = `${s.ref} · ${s.supplier}`; const skus = s.items.map(i => `${i.sku} ×${i.picked_units == null ? i.over : i.picked_units}`).join(', ');
      const handling = r2(s.units * R.unit); const topUp = R.min > handling ? r2(R.min - handling) : 0; const cartons = b.cartons || 1; const days = s.storage.days;
      if (R.unit > 0 || R.min > 0) lines.push({ description: `Return-to-supplier handling — pick, pack, supplier notice · ${tag} · ${skus}`, unit_label: 'rejected unit', rate: R.unit, quantity: s.units, total: handling, gst_free: 0, is_misc: 0, pass_through: 0, batch: s.ref });
      if (topUp > 0) lines.push({ description: `Return-to-supplier handling — minimum per supplier return · ${tag}`, unit_label: 'return', rate: topUp, quantity: 1, total: topUp, gst_free: 0, is_misc: 0, pass_through: 0, batch: s.ref });
      if (R.storage > 0 && days > 0) lines.push({ description: `Hold storage — ${cartons} carton${cartons === 1 ? '' : 's'} × ${days} day${days === 1 ? '' : 's'} · ${fmtD(b.storage_from)} to ${fmtD(b.collected_at)} · ${tag}`, unit_label: 'carton-day', rate: R.storage, quantity: cartons * days, total: r2(cartons * days * R.storage), gst_free: 0, is_misc: 0, pass_through: 0, batch: s.ref });
      if (R.label > 0 && b.labels > 0) lines.push({ description: `Return carton labels · ${tag}`, unit_label: 'label', rate: R.label, quantity: b.labels, total: r2(b.labels * R.label), gst_free: 0, is_misc: 0, pass_through: 0, batch: s.ref });
      if (b.collect_mode === 'courier' && Number(b.courier_cost) > 0) lines.push({ description: `Courier to supplier${b.courier_ref ? ' · ' + b.courier_ref : ''} · ${tag}`, unit_label: 'shipment', rate: r2(b.courier_cost), quantity: 1, total: r2(b.courier_cost), gst_free: 1, is_misc: 0, pass_through: 1, batch: s.ref });
      blocks.push({ ref: s.ref, supplier: s.supplier, units: s.units, cartons, labels: b.labels || 0, storage_days: days, collected_at: b.collected_at, collect_mode: b.collect_mode, courier_cost: b.courier_cost, total: r2(lines.filter(l => l.batch === s.ref).reduce((a, l) => a + l.total, 0)) });
    }
    lines.forEach((l, i) => { l.sort_order = i; });
    const notes = [blocks.length ? `${blocks.length} return${blocks.length === 1 ? '' : 's'} collected in ${isoWeek(ws)}: ${blocks.map(b => b.ref + ' (' + b.supplier + ', ' + b.units + ' units)').join('; ')}.` : `No return collected in ${isoWeek(ws)} yet.`, pending.length ? `Not yet collected, not on this invoice: ${pending.map(p => p.ref + ' (' + p.state + (p.storage_days ? ', storage day ' + p.storage_days : '') + ')').join('; ')}.` : '', Object.values(R).every(v => !v) ? 'All four RTV rates are 0 on the rate card — set them under Finance → Rates for the lines to appear.' : ''].filter(Boolean).join(' ');
    return { lines, batches: blocks, pending, rates: R, notes };
  }

  // ── auth + routes ──
  function who(req) {
    let t = null; try { t = tenancyResolve(req.auth && req.auth.orgId, req.auth && req.auth.orgRole); } catch (_) {}
    if (!t || t.denied_reason) return { role: null };
    if (t.org_type === 'internal') { const h = str(req.get && req.get('x-pinpoint-client') || req.query.client).toUpperCase(); return { role: String(req.auth && req.auth.orgRole || '') === 'org:admin_auth' ? 'admin' : 'ops', client: h || null, internal: true }; }
    if (t.org_type === 'client') return { role: 'client', client: t.client_ids[0] || null, internal: false };
    return { role: null };
  }
  const signer = (req) => { const u = req.user || {}; const nm = [u.firstName, u.lastName].filter(Boolean).join(' ').trim(); const em = (u.primaryEmailAddress && u.primaryEmailAddress.emailAddress) || (u.emailAddresses && u.emailAddresses[0] && u.emailAddresses[0].emailAddress) || null;
    return nm || em || (req.auth && (req.auth.userName || req.auth.email || req.auth.userId)) || 'user'; };
  function mount(app) {
    const internal = [authenticateRequest, requireInternalOrg];
    const get = (req, res) => { const w = who(req); if (!w.role || !w.client) { res.status(w.role ? 400 : 403).json({ error: w.role ? 'client' : 'forbidden' }); return null; } if (OVG.level(w.client) < 1) { res.status(404).json({ error: 'off' }); return null; } return w; };
    const load = (req, res, w) => { const b = batch(req.params.id); if (!b || b.client_id !== w.client) { res.status(404).json({ error: 'not_found' }); return null; } return b; };
    app.get('/overages/returns', ...internal, (req, res) => { const w = get(req, res); if (!w) return; try { res.json(list(w.client, str(req.query.week) || null, true)); } catch (e) { L.error('[rtv] list', e); res.status(500).json({ error: String(e.message || e) }); } });
    app.get('/overages/returns/:id', ...internal, (req, res) => { const w = get(req, res); if (!w) return; const b = load(req, res, w); if (!b) return; res.json(shape(b, true)); });
    app.post('/overages/returns/:id/stage', ...internal, writeOpLimiter, (req, res) => { const w = get(req, res); if (!w) return; const b = load(req, res, w); if (!b) return; const r = stage(b, req.body || {}, signer(req)); if (r.error) return res.status(r.error === 'order' ? 409 : r.error === 'count' || r.error === 'uids' ? 422 : 400).json(r); res.json({ ...r, receipt: `${b.ref} ${r.batch.state}` }); });
    app.post('/overages/returns/:id/tell', ...internal, writeOpLimiter, async (req, res) => { const w = get(req, res); if (!w) return; const b = load(req, res, w); if (!b) return; try { const r = await tell(b, req.body || {}, signer(req)); if (r.error) return res.status(r.error === 'no_supplier_email' ? 400 : 503).json(r); res.json({ ...r, receipt: `${b.ref}: return note sent to ${r.to.join(', ')}` }); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
    app.get('/overages/returns/:id/uids', ...internal, (req, res) => { const w = get(req, res); if (!w) return; const b = load(req, res, w); if (!b) return; res.json({ ref: b.ref, state: b.state, lines: linesOf(b.id).map(l => ({ id: l.id, po: l.po, sku: l.sku, product: l.product, units: l.picked_units == null ? l.over : l.picked_units, proposed: b.state === 'rejected' ? proposeUids(b.client_id, l).map(x => x.uid) : [], held: uidsOf(l.id) })) }); });
    app.post('/overages/returns/:id/release', authenticateRequest, requireRole(['admin']), requireInternalOrg, writeOpLimiter, (req, res) => { const w = get(req, res); if (!w) return; const b = load(req, res, w); if (!b) return; if (b.state === 'collected') return res.status(409).json({ error: 'collected', message: `${b.ref} has been collected — nothing to release` }); if (b.state === 'rejected') return res.status(409).json({ error: 'not_picked', message: `${b.ref} has not been picked; its UIDs are still in stock` }); const r = releaseBatch(b, signer(req)); res.json({ ...r, receipt: `${b.ref}: ${r.released} UID${r.released === 1 ? '' : 's'} back in stock, batch back to rejected` }); });
    app.get('/overages/hold-stock', ...internal, (req, res) => { const w = get(req, res); if (!w) return; res.json(holdStock(w.client, str(req.query.as_of))); });
    app.get('/overages/returns/:id/pdf/:kind', ...internal, async (req, res) => { const w = get(req, res); if (!w) return; const b = load(req, res, w); if (!b) return; const kind = ['hold', 'pick', 'note'].includes(req.params.kind) ? req.params.kind : 'pick';
      try { const buf = await pdf(kind, b); res.setHeader('content-type', 'application/pdf'); res.setHeader('content-disposition', `inline; filename="${b.ref}_${kind === 'hold' ? 'hold_cards' : kind === 'pick' ? 'pick_list' : 'return_note'}.pdf"`); res.end(buf); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
  }

  return { mount, sync, list, stateByLine, lineLocked, cards, shape, batch, invoiceLines, holdStock, _internals: { stage, noteText, STAGES } };
};
