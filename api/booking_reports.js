/* ── VelOzity Pinpoint — downloadable reports for bookings clients ──
   Two workbooks a door-to-door client's ops and finance teams ask for, built from the same data the
   pages show (nothing in them a client does not see on screen — no partner, cost or margin):
     · Bookings & transit  — one row per booking: the six stages planned vs actual, need-by verdict,
                             units/cartons/cbm, containers, the three price lines, documents; a Lines
                             sheet by PO/SKU; a Summary sheet.
     · Supplier punctuality — per supplier: pickups planned/collected, on the day, late, average and
                             worst slip, documents in on time; a Pickups sheet with every collection.
   GET /bookings/reports/bookings.xlsx?from=YYYY-MM-DD&to=YYYY-MM-DD   (default: last 90 days + what is live)
   GET /bookings/reports/suppliers.xlsx?from=&to=
   &format=json returns the rows instead (the UI preview and the tests). */
'use strict';
module.exports = function ({ db, load, datedPlan, linkedConsignments, track, pickedUp, pickupRows, dutyEstimate, dayDiff, today, TYPE_LABEL, log }) {
  const ExcelJS = require('exceljs');
  const str = (v) => (v == null ? '' : String(v)).trim();
  const ymd = (v) => (v && /^\d{4}-\d{2}-\d{2}/.test(String(v))) ? String(v).slice(0, 10) : null;
  const addDays = (d, n) => { const x = new Date(d + 'T00:00:00Z'); x.setUTCDate(x.getUTCDate() + n); return x.toISOString().slice(0, 10); };
  const STATE = { not_accepted: 'Not accepted', booked: 'Booked', on_time: 'On time', at_risk: 'At risk', late: 'Late', delivered: 'Delivered' };
  const STATUS = { draft: 'Draft', requested: 'Requested', quoted: 'Being priced', released: 'Price ready', confirmed: 'Confirmed', cancelled: 'Cancelled' };

  function window_(q) { const t = today(); const to = ymd(q.to) || t; const from = ymd(q.from) || addDays(to, -90); return { from, to, t }; }

  // ── Bookings & transit ──
  function bookingsRows(client, q) {
    const { from, to, t } = window_(q);
    const ids = db.prepare(`SELECT id FROM booking WHERE client_id = ? AND status <> 'draft' ORDER BY COALESCE(goods_ready_date, created_at)`).all(client).map(r => r.id);
    const rows = [], lines = [];
    for (const bid of ids) {
      const b = load(client, bid); const plan = datedPlan(b); const cons = b.status === 'confirmed' ? linkedConsignments(client, b) : []; b._picked = b.status === 'confirmed' ? pickedUp(client, b) : null;
      const tr = b.status === 'confirmed' ? track(b, plan, cons) : null; const P = Object.fromEntries((plan.stages || []).map(s => [s.key, s.date]));
      const delivered = tr && tr.stages[5].actual; const anchor = delivered || b.goods_ready_date || ymd(b.created_at);
      const live = ['requested', 'quoted', 'released', 'confirmed'].includes(b.status) && !delivered;
      if (!live && !(anchor && anchor >= from && anchor <= to)) continue;   // live bookings always; finished ones inside the window
      const state = b.status === 'cancelled' ? 'Cancelled' : !tr ? 'Not accepted' : delivered ? (tr.days_vs_need_by != null && tr.days_vs_need_by > 0 ? `Delivered ${tr.days_vs_need_by} d late` : 'Delivered') : tr.days_vs_need_by != null && tr.days_vs_need_by > 0 ? `Late · ${tr.days_vs_need_by} d` : tr.stages.some(s => s.overdue) ? 'At risk' : tr.current > 0 ? 'On time' : 'Booked';
      const PL = b.price_lines_list || []; const pl = (k) => (PL.find(x => x.key === k) || {}).amount ?? null; let duty = null; try { duty = dutyEstimate(client, b); } catch (_) {}
      const sup = (b.pickups || []).map(p => p.address && p.address.name).filter(Boolean);
      const st = (k) => tr ? tr.stages.find(s => s.key === k) : null;
      rows.push({ ref: b.ref, status: STATUS[b.status] || b.status, state, mode: b.mode, load_type: b.load_type || '', equipment: (b.equipment || []).map(e => e.qty + '×' + e.size_ft).join(', '), suppliers: sup.join(' · '), origin_port: b.origin_port || plan.origin && plan.origin.code || '', dest_port: b.dest_port || plan.dest && plan.dest.code || '',
        goods_ready: b.goods_ready_date, need_by: b.need_by_date, pickup_planned: P.pickup || null, pickup_actual: st('pickup') && st('pickup').actual || null, gate_planned: P.gate || null, gate_actual: st('gate') && st('gate').actual || null, depart_planned: P.depart || null, depart_actual: st('depart') && st('depart').actual || null, arrive_planned: P.arrive || null, arrive_actual: st('arrive') && st('arrive').actual || null, cleared_planned: P.cleared || null, cleared_actual: st('cleared') && st('cleared').actual || null, delivered_planned: P.delivered || null, delivered_actual: delivered || null, expected_delivery: tr ? tr.expected_delivery : (P.delivered || null), days_vs_need_by: tr ? tr.days_vs_need_by : (plan.late && P.delivered && b.need_by_date ? dayDiff(b.need_by_date, P.delivered) : null),
        door_to_door_days: delivered && st('pickup') && st('pickup').actual ? dayDiff(st('pickup').actual, delivered) : null, transit_source: plan.transit_source || '', units: b.units || 0, cartons: b.cartons || 0, cbm: b.cbm || null, weight_kg: b.weight_kg || null, containers: cons.map(c => c.reference).filter(Boolean).join(', '), lines_n: (b.lines || []).length,
        price_usd: b.status === 'released' || b.status === 'confirmed' ? b.price_amount : null, freight_usd: b.status === 'released' || b.status === 'confirmed' ? pl('freight') : null, duty_usd: b.status === 'released' || b.status === 'confirmed' ? pl('duty') : null, other_usd: b.status === 'released' || b.status === 'confirmed' ? pl('other') : null, duty_estimate_usd: duty ? duty.totals.total : null,
        documents: b.documents && b.documents.required ? `${b.documents.done || 0} of ${b.documents.required}` : '', documents_complete: b.documents && b.documents.required ? (b.documents.complete ? 'yes' : 'no') : '', accepted_at: ymd(b.accepted_at), requested_at: ymd(b.requested_at || b.created_at) });
      for (const l of b.lines || []) { const pk = (b.pickups || []).find(p => p.id === l.pickup_id) || (b.pickups || [])[0]; lines.push({ ref: b.ref, status: STATUS[b.status] || b.status, state, po_number: l.po_number || '', sku_code: l.sku_code || '', description: l.description || '', category: TYPE_LABEL[l.product_type] || l.product_type || '', units: l.units || 0, cartons: l.cartons || null, cbm: l.cbm || null, supplier: pk && pk.address && pk.address.name || '', goods_ready: pk && pk.ready_date || null, collected: pk && pk.picked_up_at ? ymd(pk.picked_up_at) : (b.pickups && b.pickups.length === 1 && st('pickup') && st('pickup').actual) || null, expected_delivery: tr ? tr.expected_delivery : (P.delivered || null), need_by: b.need_by_date }); }
    }
    const done = rows.filter(r => r.delivered_actual); const onTime = done.filter(r => r.days_vs_need_by == null || r.days_vs_need_by <= 0);
    const summary = { window_from: from, window_to: to, generated: t, bookings: rows.length, live: rows.filter(r => !r.delivered_actual && r.status !== 'Cancelled').length, delivered: done.length, on_time_in_full_pct: done.length ? Math.round(onTime.length / done.length * 100) : null, late_now: rows.filter(r => /^Late/.test(r.state)).length, units: rows.reduce((a, r) => a + r.units, 0), containers: rows.reduce((a, r) => a + (r.containers ? r.containers.split(', ').length : 0), 0), median_door_to_door_days: med(done.map(r => r.door_to_door_days).filter(x => x != null)), price_usd: rows.reduce((a, r) => a + (r.price_usd || 0), 0) };
    return { summary, rows, lines };
  }
  const med = (xs) => { if (!xs.length) return null; const s = xs.slice().sort((a, b) => a - b); const m = Math.floor(s.length / 2); return s.length % 2 ? s[m] : Math.round((s[m - 1] + s[m]) / 2 * 10) / 10; };

  // ── Supplier punctuality ──
  function supplierRows(client, q) {
    const { from, to, t } = window_(q);
    const all = pickupRows(client).filter(p => p.booking_status === 'confirmed' && p.ready_date && ((p.collected_at && p.collected_at >= from && p.collected_at <= to) || (!p.collected_at && p.ready_date <= to)));
    let docs = {}; try { docs = Object.fromEntries(db.prepare(`SELECT pickup_id, SUM(required) required, SUM(CASE WHEN required = 1 AND status <> 'missing' THEN 1 ELSE 0 END) done, MIN(CASE WHEN required = 1 AND status <> 'missing' THEN uploaded_at END) first_up, MAX(CASE WHEN required = 1 AND status <> 'missing' THEN uploaded_at END) last_up FROM booking_document WHERE client_id = ? GROUP BY pickup_id`).all(client).map(x => [x.pickup_id, x])); } catch (_) {}
    const by = {};
    for (const p of all) { const s = by[p.supplier] || (by[p.supplier] = { supplier: p.supplier, city: p.city || '', country: p.country || '', pickups: 0, collected: 0, on_the_day: 0, late: 0, overdue: 0, slips: [], units: 0, cartons: 0, docs_required: 0, docs_done: 0, docs_complete: 0, docs_sets: 0, last_pickup: null, bookings: new Set() });
      s.pickups++; s.units += p.units || 0; s.cartons += p.cartons || 0; s.bookings.add(p.ref);
      if (p.collected_at) { s.collected++; const d = p.days_vs_ready == null ? 0 : p.days_vs_ready; if (d <= 0) s.on_the_day++; else { s.late++; s.slips.push(d); } if (!s.last_pickup || p.collected_at > s.last_pickup) s.last_pickup = p.collected_at; } else if (p.ready_date < t) s.overdue++;
      const dd = docs[p.id]; if (dd && dd.required) { s.docs_sets++; s.docs_required += dd.required; s.docs_done += dd.done; if (dd.done >= dd.required) s.docs_complete++; } }
    const rows = Object.values(by).map(s => ({ supplier: s.supplier, city: s.city, country: s.country, bookings: s.bookings.size, pickups: s.pickups, collected: s.collected, on_the_day: s.on_the_day, late: s.late, overdue_now: s.overdue, on_the_day_pct: s.collected ? Math.round(s.on_the_day / s.collected * 100) : null, avg_slip_days: s.late ? Math.round(s.slips.reduce((a, x) => a + x, 0) / s.late * 10) / 10 : 0, worst_slip_days: s.slips.length ? Math.max(...s.slips) : 0, units: s.units, cartons: s.cartons, documents: s.docs_required ? `${s.docs_done} of ${s.docs_required}` : '', documents_complete_pct: s.docs_sets ? Math.round(s.docs_complete / s.docs_sets * 100) : null, last_pickup: s.last_pickup, grade: !s.collected ? '' : s.on_the_day / s.collected >= .9 ? 'A' : s.on_the_day / s.collected >= .7 ? 'B' : s.on_the_day / s.collected >= .5 ? 'C' : 'D' }))
      .sort((a, b) => (a.on_the_day_pct ?? 101) - (b.on_the_day_pct ?? 101) || b.pickups - a.pickups);
    const pickups = all.map(p => ({ supplier: p.supplier, ref: p.ref, goods_ready: p.ready_date, collected: p.collected_at, days_vs_ready: p.days_vs_ready, state: STATE[p.state] || p.state, source: p.collected_source === 'marked' ? 'marked by VelOzity' : p.collected_source === 'receiving' ? 'receiving scan' : '', note: p.collected_note || '', units: p.units, cartons: p.cartons, lines: p.lines.map(l => (l.po_number ? l.po_number + ' ' : '') + (l.description || l.sku_code || '')).join(' · '), documents: p.documents && p.documents.required ? `${p.documents.done} of ${p.documents.required}` : '', need_by: p.need_by_date }));
    const coll = all.filter(p => p.collected_at);
    const summary = { window_from: from, window_to: to, generated: t, suppliers: rows.length, pickups: all.length, collected: coll.length, on_the_day_pct: coll.length ? Math.round(coll.filter(p => (p.days_vs_ready || 0) <= 0).length / coll.length * 100) : null, avg_slip_days: coll.length ? Math.round(coll.reduce((a, p) => a + Math.max(0, p.days_vs_ready || 0), 0) / coll.length * 10) / 10 : null, overdue_now: all.filter(p => !p.collected_at && p.ready_date < t).length };
    return { summary, rows, pickups };
  }

  // ── workbook ──
  const INK = 'FF1C1C1E', WINE = 'FF990033', LINE = 'FFE5E5EA', SOFT = 'FFF5F5F7';
  function sheet(wb, name, cols, rows, opts) {
    if (opts && opts.partner) cols = cols.filter(c => !/_usd$|price|cost|margin/.test(c.k));   // the partner's copy carries no money column
    const ws = wb.addWorksheet(name, { views: [{ state: 'frozen', ySplit: 1 }] });
    ws.columns = cols.map(c => ({ header: c.h, key: c.k, width: c.w || 14, style: c.fmt ? { numFmt: c.fmt } : undefined }));
    ws.getRow(1).font = { bold: true, color: { argb: 'FFFFFFFF' }, size: 10 }; ws.getRow(1).fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: INK } }; ws.getRow(1).height = 20; ws.getRow(1).alignment = { vertical: 'middle' };
    for (const r of rows) { const row = ws.addRow(cols.map(c => { const v = r[c.k]; return v === undefined ? null : v; })); row.font = { size: 10 }; if (opts && opts.tint) { const t = opts.tint(r); if (t) row.fill = { type: 'pattern', pattern: 'solid', fgColor: { argb: t } }; } }
    ws.autoFilter = { from: { row: 1, column: 1 }, to: { row: 1, column: cols.length } };
    ws.eachRow(row => row.eachCell(cell => { cell.border = { bottom: { style: 'thin', color: { argb: LINE } } }; }));
    return ws;
  }
  function cover(wb, title, client, summary, pairs) {
    const ws = wb.addWorksheet('Summary'); ws.columns = [{ width: 34 }, { width: 22 }];
    ws.addRow([title]).font = { bold: true, size: 16, color: { argb: INK } }; ws.addRow([`${client} · ${summary.window_from} to ${summary.window_to} · generated ${summary.generated}`]).font = { size: 10, color: { argb: 'FF6E6E73' } }; ws.addRow([]);
    for (const [k, v] of pairs) { const r = ws.addRow([k, v == null ? '—' : v]); r.getCell(1).font = { size: 10, color: { argb: 'FF6E6E73' } }; r.getCell(2).font = { size: 11, bold: true, color: { argb: INK } }; r.getCell(2).alignment = { horizontal: 'left' }; }
    ws.addRow([]); ws.addRow(['Pinpoint by VelOzity — figures as shown on the Dashboard, Pickups and Bookings pages at the time of generation.']).font = { size: 9, italic: true, color: { argb: WINE } };
  }
  const TINT = { late: 'FFFBE1E0', risk: 'FFFFF3CF', ok: 'FFF3FFC2' };
  async function bookingsWorkbook(client, q) {
    const d = bookingsRows(client, q); const wb = new ExcelJS.Workbook(); wb.creator = 'Pinpoint by VelOzity';
    const partner = !!(q && q.partner); if (partner) delete d.summary.price_usd;
    cover(wb, 'Bookings & transit', client, d.summary, [['Bookings in the window', d.summary.bookings], ['Live now', d.summary.live], ['Delivered', d.summary.delivered], ['On time, in full', d.summary.on_time_in_full_pct == null ? null : d.summary.on_time_in_full_pct + '%'], ['Running late now', d.summary.late_now], ['Units', d.summary.units], ['Containers', d.summary.containers], ['Median door to door (days)', d.summary.median_door_to_door_days], ...(partner ? [] : [['Price, USD (released + confirmed)', d.summary.price_usd]])]);
    const D = (k, h, w) => ({ k, h, w: w || 11 });
    sheet(wb, 'Bookings', [D('ref', 'Booking', 13), D('status', 'Status', 12), D('state', 'Where it stands', 16), D('mode', 'Mode', 7), D('load_type', 'Load', 6), D('equipment', 'Equipment', 11), D('suppliers', 'Suppliers', 28), D('origin_port', 'From', 8), D('dest_port', 'To', 8), D('goods_ready', 'Goods ready'), D('need_by', 'Need by'), D('pickup_planned', 'Pickup plan'), D('pickup_actual', 'Picked up'), D('gate_planned', 'At port plan'), D('gate_actual', 'At port'), D('depart_planned', 'Depart plan'), D('depart_actual', 'Departed'), D('arrive_planned', 'Arrive plan'), D('arrive_actual', 'Arrived'), D('cleared_planned', 'Cleared plan'), D('cleared_actual', 'Cleared'), D('delivered_planned', 'Deliver plan'), D('delivered_actual', 'Delivered'), D('expected_delivery', 'Expected'), D('days_vs_need_by', 'Days vs need-by', 10), D('door_to_door_days', 'Door to door d', 10), D('transit_source', 'Transit basis', 10), D('units', 'Units', 8), D('cartons', 'Cartons', 8), D('cbm', 'CBM', 7), D('weight_kg', 'Kg', 8), D('containers', 'Containers', 22), D('lines_n', 'Lines', 6), D('price_usd', 'Price USD', 10), D('freight_usd', 'Freight USD', 10), D('duty_usd', 'Duty & taxes USD', 12), D('other_usd', 'Pickup, clearance & delivery USD', 14), D('duty_estimate_usd', 'Duty estimate USD', 12), D('documents', 'Documents', 10), D('documents_complete', 'Docs complete', 9), D('requested_at', 'Requested'), D('accepted_at', 'Accepted')], d.rows, { partner, tint: (r) => /^Late|late$/.test(r.state) ? TINT.late : r.state === 'At risk' ? TINT.risk : null });
    sheet(wb, 'Lines', [D('ref', 'Booking', 13), D('status', 'Status', 12), D('state', 'Where it stands', 16), D('po_number', 'PO', 12), D('sku_code', 'SKU', 12), D('description', 'Description', 30), D('category', 'Category', 12), D('units', 'Units', 8), D('cartons', 'Cartons', 8), D('cbm', 'CBM', 7), D('supplier', 'Supplier', 26), D('goods_ready', 'Goods ready'), D('collected', 'Collected'), D('expected_delivery', 'Expected'), D('need_by', 'Need by')], d.lines, { partner });
    return { wb, data: d };
  }
  async function suppliersWorkbook(client, q) {
    const d = supplierRows(client, q); const wb = new ExcelJS.Workbook(); wb.creator = 'Pinpoint by VelOzity';
    cover(wb, 'Supplier punctuality', client, d.summary, [['Suppliers', d.summary.suppliers], ['Pickups in the window', d.summary.pickups], ['Collected', d.summary.collected], ['Collected on the goods-ready day', d.summary.on_the_day_pct == null ? null : d.summary.on_the_day_pct + '%'], ['Average slip (days)', d.summary.avg_slip_days], ['Overdue now', d.summary.overdue_now]]);
    const D = (k, h, w) => ({ k, h, w: w || 11 });
    sheet(wb, 'Suppliers', [D('supplier', 'Supplier', 28), D('city', 'City', 14), D('country', 'Country', 12), D('grade', 'Grade', 7), D('bookings', 'Bookings', 9), D('pickups', 'Pickups', 8), D('collected', 'Collected', 9), D('on_the_day', 'On the day', 10), D('late', 'Late', 7), D('overdue_now', 'Overdue now', 10), D('on_the_day_pct', 'On the day %', 11), D('avg_slip_days', 'Avg slip d', 9), D('worst_slip_days', 'Worst slip d', 10), D('units', 'Units', 9), D('cartons', 'Cartons', 9), D('documents', 'Documents', 11), D('documents_complete_pct', 'Docs complete %', 12), D('last_pickup', 'Last pickup', 12)], d.rows, { tint: (r) => r.grade === 'D' ? TINT.late : r.grade === 'C' ? TINT.risk : r.grade === 'A' ? TINT.ok : null });
    sheet(wb, 'Pickups', [D('supplier', 'Supplier', 28), D('ref', 'Booking', 13), D('goods_ready', 'Goods ready'), D('collected', 'Collected'), D('days_vs_ready', 'Days vs ready', 10), D('state', 'State', 12), D('source', 'Recorded by', 16), D('note', 'Note', 28), D('units', 'Units', 8), D('cartons', 'Cartons', 8), D('lines', 'Lines', 40), D('documents', 'Documents', 10), D('need_by', 'Need by')], d.pickups, { tint: (r) => r.state === 'Late' ? TINT.late : r.state === 'At risk' ? TINT.risk : r.state === 'On time' ? TINT.ok : null });
    return { wb, data: d };
  }

  function mount(router, authenticateRequest, requireBookings, auditLog, curClient) {
    const send = async (req, res, name, build) => {
      try { const client = curClient(); const { wb, data } = await build(client, req.query || {});
        if (String(req.query.format || '') === 'json') return res.json(data);
        const buf = await wb.xlsx.writeBuffer(); res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'); res.setHeader('Content-Disposition', `attachment; filename="${client}-${name}-${data.summary.window_to}.xlsx"`); res.send(Buffer.from(buf)); }
      catch (e) { (log || console).error('[bookings] report ' + name, e); res.status(500).json({ error: String(e.message || e) }); }
    };
    router.get('/reports', authenticateRequest, requireBookings, (req, res) => res.json({ reports: [{ key: 'bookings', name: 'Bookings & transit', path: '/bookings/reports/bookings.xlsx', desc: 'Every booking with the six stages planned vs actual, need-by verdict, units, containers, price lines and documents; a Lines sheet by PO and SKU.', sheets: ['Summary', 'Bookings', 'Lines'] }, { key: 'suppliers', name: 'Supplier punctuality', path: '/bookings/reports/suppliers.xlsx', desc: 'Per supplier: pickups collected on the goods-ready day, late, average and worst slip, documents in; every collection on a Pickups sheet.', sheets: ['Summary', 'Suppliers', 'Pickups'] }] }));
    router.get('/reports/bookings.xlsx', authenticateRequest, requireBookings, auditLog('report_bookings'), (req, res) => send(req, res, 'bookings-transit', bookingsWorkbook));
    router.get('/reports/suppliers.xlsx', authenticateRequest, requireBookings, auditLog('report_suppliers'), (req, res) => send(req, res, 'supplier-punctuality', suppliersWorkbook));
  }
  return { mount, bookingsRows, supplierRows, bookingsWorkbook, suppliersWorkbook };
};
