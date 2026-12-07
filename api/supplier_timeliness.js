/* ── VelOzity Pinpoint — supplier receiving timeliness workbook v1 ──
   Which suppliers deliver to the origin facility on time, by how much they miss, and what that
   does to the units — over a range of plan weeks, for planning the next season.

   Definitions (agreed Dec 2026)
     · cut-off: Monday 12:00 Shenzhen time (Asia/Shanghai, UTC+8 → 04:00Z) of the PO's plan week
     · received: the facility's receiving entry for the PO in that week (UTC stamp; the Shenzhen
       wall-clock string when the stamp is missing); failing that, the PO's first applied unit in
       the week — the By PO sheet names the source
     · buckets: on time (by the cut-off) · late ≤ 24 h · late 24–48 h · late > 48 h ·
       not received (no entry and nothing applied in the week)
     · units: the PO's planned units fall into its bucket, so "% units on time" is
       units of on-time POs ÷ units planned; fill rate is applied ÷ planned
     · a PO is one row per plan week it appears in (POs repeat and move across weeks)

   Mount: const timeliness = require('./supplier_timeliness')({ db, ExcelJS, toleranceFor });
          timeliness.collect(client, { from, to, supplier }) → data; timeliness.workbook(data) → Buffer */
'use strict';

module.exports = function ({ db, ExcelJS, toleranceFor }) {
  const str = (v) => (v === null || v === undefined) ? '' : String(v);
  const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n : 0; };
  const r1 = (v) => Math.round(num(v) * 10) / 10;
  const pct = (a, b) => b ? Math.round(a / b * 1000) / 10 : null;
  const addDays = (ymd, n) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
  const mondayOf = (ymd) => { const d = new Date(String(ymd) + 'T00:00:00Z'); if (isNaN(d.getTime())) return null; d.setUTCDate(d.getUTCDate() - ((d.getUTCDay() + 6) % 7)); return d.toISOString().slice(0, 10); };
  const J = (s, f) => { try { const v = JSON.parse(s); return v == null ? f : v; } catch (_) { return f; } };
  const hasCol = (t, c) => { try { return db.prepare(`PRAGMA table_info(${t})`).all().some(x => x.name === c); } catch (_) { return false; } };
  const SHENZHEN_OFFSET_MS = 8 * 3600 * 1000;
  const cutoffFor = (ws) => new Date(ws + 'T04:00:00Z');                        // Monday 12:00 Asia/Shanghai
  const fmtSz = (d) => d ? new Date(d.getTime() + SHENZHEN_OFFSET_MS).toISOString().slice(0, 16).replace('T', ' ') : '';   // Shenzhen wall clock
  const BUCKETS = ['on_time', 'late_24', 'late_48', 'late_more', 'not_received'];
  const BUCKET_LABEL = { on_time: 'On time', late_24: 'Late ≤ 24 h', late_48: 'Late 24–48 h', late_more: 'Late > 48 h', not_received: 'Not received' };
  const bucketOf = (hoursLate) => hoursLate == null ? 'not_received' : hoursLate <= 0 ? 'on_time' : hoursLate <= 24 ? 'late_24' : hoursLate <= 48 ? 'late_48' : 'late_more';

  function weeksBetween(from, to) { const out = []; let w = mondayOf(from); const end = mondayOf(to); if (!w || !end) return out; while (w <= end && out.length < 60) { out.push(w); w = addDays(w, 7); } return out; }

  function receivedAt(row) {
    if (!row) return null;
    if (row.received_at_utc) { const d = new Date(row.received_at_utc); if (!isNaN(d.getTime())) return d; }
    if (row.received_at_local) { const d = new Date(String(row.received_at_local).trim().replace(' ', 'T') + ':00+08:00'); if (!isNaN(d.getTime())) return d; }
    return null;
  }

  function collect(client, opts) {
    const from = mondayOf(opts && opts.from) || null, to = mondayOf(opts && opts.to) || from;
    const weeks = from ? weeksBetween(from, to) : [];
    const supplierFilter = str(opts && opts.supplier).trim();
    const tolerance = typeof toleranceFor === 'function' ? toleranceFor(client) : 5;
    const plClient = hasCol('plans', 'client_id'), rcClient = hasCol('receiving', 'client_id'), recClient = hasCol('records', 'client_id'), ncClient = hasCol('nc_incident', 'client_id');
    const pos = []; const weeksNoPlan = [];

    for (const ws of weeks) {
      const planRows = db.prepare(`SELECT data FROM plans WHERE week_start = ? ${plClient ? 'AND (client_id = ? OR client_id IS NULL)' : ''}`).all(...(plClient ? [ws, client] : [ws])).flatMap(r => J(r.data, []));
      if (!planRows.length) { weeksNoPlan.push(ws); continue; }
      // plan → one entry per PO (units across its SKU lines), plus per PO x SKU planned for the over-tolerance figure
      const byPo = new Map();
      for (const p of planRows) { const po = str(p.po_number).trim(), sku = str(p.sku_code).trim(); if (!po || !sku) continue;
        if (!byPo.has(po)) byPo.set(po, { po, supplier: str(p.supplier_name).trim() || '(not stated)', freight: /^air/i.test(str(p.freight_type)) ? 'AIR' : 'SEA', ticket: str(p.zendesk_ticket).trim(), planned: 0, skus: new Map() });
        const e = byPo.get(po); const k = sku; if (!e.skus.has(k)) { e.skus.set(k, num(p.target_qty)); e.planned += num(p.target_qty); } }
      const we = addDays(ws, 6);
      const rcv = new Map(); for (const r of db.prepare(`SELECT po_number, received_at_utc, received_at_local, cartons_received, cartons_damaged, cartons_noncompliant FROM receiving WHERE week_start = ? ${rcClient ? 'AND client_id = ?' : ''}`).all(...(rcClient ? [ws, client] : [ws]))) rcv.set(str(r.po_number).trim().toUpperCase(), r);
      const firstApplied = new Map(), appliedPo = new Map(), appliedPs = new Map();
      for (const r of db.prepare(`SELECT po_number, sku_code, COUNT(*) n, MIN(completed_at) first_at FROM records WHERE ${recClient ? 'client_id = ? AND ' : ''}status = 'complete' AND date_local >= ? AND date_local <= ? GROUP BY po_number, sku_code`).all(...(recClient ? [client] : []), ws, we)) {
        const po = str(r.po_number).trim().toUpperCase(); appliedPo.set(po, (appliedPo.get(po) || 0) + r.n); appliedPs.set(po + '|||' + str(r.sku_code).trim(), r.n);
        const d = r.first_at ? new Date(r.first_at) : null; if (d && !isNaN(d.getTime()) && (!firstApplied.has(po) || d < firstApplied.get(po))) firstApplied.set(po, d); }
      for (const e of byPo.values()) {
        if (supplierFilter && e.supplier !== supplierFilter) continue;
        const key = e.po.toUpperCase(); const rc = rcv.get(key); let at = receivedAt(rc), source = at ? 'receiving entry' : '';
        if (!at && firstApplied.has(key)) { at = firstApplied.get(key); source = 'first applied unit'; }
        const cutoff = cutoffFor(ws); const hoursLate = at ? Math.round((at - cutoff) / 36e5 * 10) / 10 : null;
        const applied = appliedPo.get(key) || 0; let over = 0; for (const [sku, planned] of e.skus) over += Math.max(0, (appliedPs.get(key + '|||' + sku) || 0) - planned - tolerance);
        pos.push({ week_start: ws, supplier: e.supplier, po: e.po, freight: e.freight, ticket: e.ticket, skus: e.skus.size, planned: e.planned, applied, fill_pct: pct(applied, e.planned),
          cutoff, received_at: at, source, hours_late: hoursLate, bucket: bucketOf(hoursLate), over_tolerance: over,
          cartons_received: rc ? num(rc.cartons_received) : null, cartons_damaged: rc ? num(rc.cartons_damaged) : null, cartons_noncompliant: rc ? num(rc.cartons_noncompliant) : null });
      }
    }
    // exceptions logged per supplier in the range
    const nc = new Map();
    if (weeks.length) try { for (const r of db.prepare(`SELECT supplier, COUNT(*) n FROM nc_incident WHERE week_start >= ? AND week_start <= ? ${ncClient ? 'AND client_id = ?' : ''} GROUP BY supplier`).all(...(ncClient ? [weeks[0], weeks[weeks.length - 1], client] : [weeks[0], weeks[weeks.length - 1]]))) nc.set(str(r.supplier).trim(), r.n); } catch (_) {}

    // roll-ups
    const blank = (supplier, week) => { const o = { supplier, week_start: week || null, weeks: new Set(), pos: 0, planned: 0, applied: 0, over_tolerance: 0, late_hours: [] }; for (const b of BUCKETS) { o[b + '_pos'] = 0; o[b + '_units'] = 0; } return o; };
    const add = (o, p) => { o.weeks.add(p.week_start); o.pos++; o.planned += p.planned; o.applied += p.applied; o.over_tolerance += p.over_tolerance; o[p.bucket + '_pos']++; o[p.bucket + '_units'] += p.planned; if (p.hours_late != null && p.hours_late > 0) o.late_hours.push(p.hours_late); };
    const finish = (o) => { const late = o.late_hours.slice().sort((a, b) => a - b); const received = o.pos - o.not_received_pos;
      return { ...o, weeks: o.weeks.size, received_pos: received, on_time_pos_pct: pct(o.on_time_pos, o.pos), on_time_units_pct: pct(o.on_time_units, o.planned), late_units_pct: pct(o.late_24_units + o.late_48_units + o.late_more_units, o.planned), not_received_units_pct: pct(o.not_received_units, o.planned),
        fill_pct: pct(o.applied, o.planned), late_median_h: late.length ? r1(late.length % 2 ? late[(late.length - 1) / 2] : (late[late.length / 2 - 1] + late[late.length / 2]) / 2) : null, late_worst_h: late.length ? r1(late[late.length - 1]) : null, exceptions: nc.get(o.supplier) || 0, late_hours: undefined }; };
    const bySup = new Map(), bySupWeek = new Map();
    for (const p of pos) { if (!bySup.has(p.supplier)) bySup.set(p.supplier, blank(p.supplier)); add(bySup.get(p.supplier), p);
      const k = p.supplier + '|' + p.week_start; if (!bySupWeek.has(k)) bySupWeek.set(k, blank(p.supplier, p.week_start)); add(bySupWeek.get(k), p); }
    const suppliers = [...bySup.values()].map(finish).sort((a, b) => (a.on_time_units_pct ?? 101) - (b.on_time_units_pct ?? 101) || b.planned - a.planned);
    const supplierWeeks = [...bySupWeek.values()].map(finish).sort((a, b) => a.supplier.localeCompare(b.supplier) || a.week_start.localeCompare(b.week_start));
    const total = finish(pos.reduce((o, p) => (add(o, p), o), blank('ALL')));
    return { client, from, to, weeks, weeks_no_plan: weeksNoPlan, supplier: supplierFilter || null, tolerance, pos, suppliers, supplier_weeks: supplierWeeks, total };
  }

  async function workbook(d) {
    const wb = new ExcelJS.Workbook(); wb.creator = 'VelOzity Pinpoint'; wb.created = new Date();
    const pctFmt = '0.0', hFmt = '0.0';
    const supCols = [
      { header: 'Supplier', key: 'supplier', width: 34 }, { header: 'Weeks', key: 'weeks', width: 8 }, { header: 'POs planned', key: 'pos', width: 12 }, { header: 'POs received', key: 'received_pos', width: 13 },
      { header: 'POs on time', key: 'on_time_pos', width: 12 }, { header: 'POs late ≤ 24 h', key: 'late_24_pos', width: 15 }, { header: 'POs late 24–48 h', key: 'late_48_pos', width: 17 }, { header: 'POs late > 48 h', key: 'late_more_pos', width: 15 }, { header: 'POs not received', key: 'not_received_pos', width: 16 },
      { header: '% POs on time', key: 'on_time_pos_pct', width: 14 },
      { header: 'Units planned', key: 'planned', width: 14 }, { header: 'Units on time', key: 'on_time_units', width: 14 }, { header: '% units on time', key: 'on_time_units_pct', width: 15 },
      { header: 'Units late ≤ 24 h', key: 'late_24_units', width: 16 }, { header: 'Units late 24–48 h', key: 'late_48_units', width: 18 }, { header: 'Units late > 48 h', key: 'late_more_units', width: 16 }, { header: '% units late', key: 'late_units_pct', width: 12 },
      { header: 'Units not received', key: 'not_received_units', width: 18 }, { header: '% units not received', key: 'not_received_units_pct', width: 19 },
      { header: 'Units applied', key: 'applied', width: 13 }, { header: 'Fill rate %', key: 'fill_pct', width: 11 }, { header: 'Units over tolerance', key: 'over_tolerance', width: 19 },
      { header: 'Median hours late', key: 'late_median_h', width: 17 }, { header: 'Worst hours late', key: 'late_worst_h', width: 16 }, { header: 'Exceptions logged', key: 'exceptions', width: 17 }];
    const s1 = wb.addWorksheet('By supplier'); s1.columns = supCols; s1.getRow(1).font = { bold: true }; s1.views = [{ state: 'frozen', xSplit: 1, ySplit: 1 }];
    for (const r of d.suppliers) s1.addRow(r); if (d.suppliers.length) s1.addRow({ ...d.total, supplier: 'ALL SUPPLIERS' }).font = { bold: true }; else s1.addRow({ supplier: 'No plan weeks with POs in this range.' });
    for (const k of ['on_time_pos_pct', 'on_time_units_pct', 'late_units_pct', 'not_received_units_pct', 'fill_pct']) s1.getColumn(k).numFmt = pctFmt; for (const k of ['late_median_h', 'late_worst_h']) s1.getColumn(k).numFmt = hFmt;

    const s2 = wb.addWorksheet('By supplier x week'); s2.columns = [{ header: 'Supplier', key: 'supplier', width: 34 }, { header: 'Week', key: 'week_start', width: 12 }].concat(supCols.slice(2).filter(c => c.key !== 'exceptions')); s2.getRow(1).font = { bold: true }; s2.views = [{ state: 'frozen', xSplit: 2, ySplit: 1 }];
    for (const r of d.supplier_weeks) s2.addRow(r); for (const k of ['on_time_pos_pct', 'on_time_units_pct', 'late_units_pct', 'not_received_units_pct', 'fill_pct']) s2.getColumn(k).numFmt = pctFmt; for (const k of ['late_median_h', 'late_worst_h']) s2.getColumn(k).numFmt = hFmt;

    const s3 = wb.addWorksheet('By PO'); s3.columns = [
      { header: 'Week', key: 'week_start', width: 12 }, { header: 'Supplier', key: 'supplier', width: 34 }, { header: 'PO', key: 'po', width: 15 }, { header: 'Freight', key: 'freight', width: 9 }, { header: 'Zendesk', key: 'ticket', width: 10 }, { header: 'SKUs', key: 'skus', width: 7 },
      { header: 'Cut-off (Shenzhen)', key: 'cutoff_sz', width: 18 }, { header: 'Received (Shenzhen)', key: 'received_sz', width: 19 }, { header: 'Hours late', key: 'hours_late', width: 11 }, { header: 'Status', key: 'status', width: 15 }, { header: 'Time source', key: 'source', width: 18 },
      { header: 'Units planned', key: 'planned', width: 14 }, { header: 'Units applied', key: 'applied', width: 13 }, { header: 'Fill rate %', key: 'fill_pct', width: 11 }, { header: 'Units over tolerance', key: 'over_tolerance', width: 19 },
      { header: 'Cartons received', key: 'cartons_received', width: 16 }, { header: 'Cartons damaged', key: 'cartons_damaged', width: 16 }, { header: 'Cartons non-compliant', key: 'cartons_noncompliant', width: 20 }];
    s3.getRow(1).font = { bold: true }; s3.views = [{ state: 'frozen', ySplit: 1 }];
    for (const p of d.pos) s3.addRow({ ...p, cutoff_sz: fmtSz(p.cutoff), received_sz: fmtSz(p.received_at), hours_late: p.hours_late == null ? '' : p.hours_late, status: BUCKET_LABEL[p.bucket], fill_pct: p.fill_pct == null ? '' : p.fill_pct, cartons_received: p.cartons_received == null ? '' : p.cartons_received, cartons_damaged: p.cartons_damaged == null ? '' : p.cartons_damaged, cartons_noncompliant: p.cartons_noncompliant == null ? '' : p.cartons_noncompliant });
    s3.getColumn('hours_late').numFmt = hFmt; s3.getColumn('fill_pct').numFmt = pctFmt;

    const s4 = wb.addWorksheet('Basis'); s4.columns = [{ header: 'Supplier receiving timeliness — basis', key: 'a', width: 120 }];
    [`Period: plan weeks ${d.from} to ${d.to} (${d.weeks.length} week(s))${d.supplier ? ` · supplier ${d.supplier}` : ''} · client ${d.client}`,
     'Cut-off: Monday 12:00 Shenzhen time (Asia/Shanghai) of the PO\'s plan week.',
     'Received: the facility\'s receiving entry for the PO in that week; where there is none, the PO\'s first applied unit in the week (the By PO sheet names the source). No entry and nothing applied = not received.',
     'Buckets: on time (by the cut-off) · late ≤ 24 h · late 24–48 h · late > 48 h · not received. A PO\'s planned units fall into its bucket, so "% units on time" = units of on-time POs ÷ units planned.',
     `Fill rate = units applied ÷ units planned. Units over tolerance = units above planned + ${d.tolerance} on a PO × SKU line (client term).`,
     'A PO is one row per plan week it appears in; POs that repeat or move across weeks are counted in each.',
     d.weeks_no_plan.length ? `Weeks in the range with no plan loaded (excluded): ${d.weeks_no_plan.join(', ')}` : 'Every week in the range had a plan.',
     `Generated ${new Date().toISOString().slice(0, 16).replace('T', ' ')} UTC by VelOzity Pinpoint.`].forEach(a => s4.addRow({ a }));
    return Buffer.from(await wb.xlsx.writeBuffer());
  }

  return { collect, workbook, _internal: { bucketOf, receivedAt, cutoffFor, weeksBetween } };
};
