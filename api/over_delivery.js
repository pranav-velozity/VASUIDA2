/* ── VelOzity Pinpoint — over-delivery recovery (shared) v1 ──
   Units a supplier delivered above the plan plus the client's tolerance, priced at what the
   client paid to get them here: the plan's unit cost, VAS, freight by mode, customs, duty and
   GST. One computation, three outputs — the Supplier Discrepancy workbook (both builders) and
   the printed report — so the three cannot disagree.

   Rules
     · grain is the PO x SKU line of the week's plan; over = max(0, applied - planned - tolerance)
     · tolerance is the client term on the rate card (over_delivery_tolerance, default 5)
     · per-unit service costs are period averages from the client's invoices, weighted by units:
         VAS      = VAS invoice taxable lines (+ the air labels line)  ÷ units processed
         Freight  = sea "Container" lines ÷ sea units;  air per-kg lane lines ÷ air units
         Customs  = "Customs Clearance" / "Customs Processing" lines (GST-free) ÷ units by mode
         GST      = 10% of VAS + freight (customs is GST-free, as the invoices treat it)
         Duty     = import_duty_pct (client term, default 0) × unit cost
       A mode with no invoice in the period falls back to the 13 weeks before it and says so.
       A mode with no invoice at all leaves that element blank: a line is "unpriced" rather than
       silently cheaper.
     · everything is USD; an invoice in another currency is excluded and reported
     · the goods value needs the plan's cost; a line without one carries the service costs only
       and is flagged unpriced

   Period: 'week' = the selected week; 'month' = every plan week whose Monday falls in the
   selected week's calendar month. */
'use strict';

module.exports = function ({ db, rateFor, toleranceFor }) {
  const str = (v) => (v === null || v === undefined) ? '' : String(v);
  const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n : 0; };
  const r2 = (v) => Math.round(num(v) * 100) / 100;
  const r4 = (v) => Math.round(num(v) * 10000) / 10000;
  const addDays = (ymd, n) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
  const mondayOf = (ymd) => { const d = new Date(String(ymd) + 'T00:00:00Z'); if (isNaN(d.getTime())) return null; d.setUTCDate(d.getUTCDate() - ((d.getUTCDay() + 6) % 7)); return d.toISOString().slice(0, 10); };
  const J = (s, f) => { try { const v = JSON.parse(s); return v == null ? f : v; } catch (_) { return f; } };
  const hasCol = (t, c) => { try { return db.prepare(`PRAGMA table_info(${t})`).all().some(x => x.name === c); } catch (_) { return false; } };
  const isAir = (p) => /^air/i.test(str(p.freight_type || p.freight || '').trim());

  // ── period ──
  function weeksFor(client, week, period) {
    const ws = mondayOf(week); if (!ws) return [];
    if (period !== 'month') return [ws];
    const ym = ws.slice(0, 7);
    const plClient = hasCol('plans', 'client_id');
    const rows = db.prepare(`SELECT week_start FROM plans WHERE substr(week_start,1,7) = ? ${plClient ? 'AND (client_id = ? OR client_id IS NULL)' : ''} ORDER BY week_start`)
      .all(...(plClient ? [ym, client] : [ym]));
    const set = new Set(rows.map(r => r.week_start)); set.add(ws);
    return [...set].sort();
  }
  const periodLabel = (weeks, period) => {
    if (!weeks.length) return '';
    const f = (d) => new Date(d + 'T00:00:00Z').toLocaleDateString('en-AU', { day: 'numeric', month: 'short', year: 'numeric', timeZone: 'UTC' });
    if (period === 'month') { const d = new Date(weeks[0] + 'T00:00:00Z'); return d.toLocaleDateString('en-AU', { month: 'long', year: 'numeric', timeZone: 'UTC' }) + ` (weeks of ${f(weeks[0])} – ${f(weeks[weeks.length - 1])})`; }
    return 'Week of ' + f(weeks[0]);
  };

  // ── the week's lines: plan rows against applied units, the report builder's rule ──
  function planFor(client, ws) {
    const plClient = hasCol('plans', 'client_id');
    const rows = db.prepare(`SELECT data FROM plans WHERE week_start = ? ${plClient ? 'AND (client_id = ? OR client_id IS NULL)' : ''}`).all(...(plClient ? [ws, client] : [ws]));
    const out = []; for (const r of rows) for (const x of J(r.data, [])) out.push(x);
    return out;
  }
  function appliedFor(client, ws) {
    const recClient = hasCol('records', 'client_id');
    const m = new Map();
    // applied = the client's stock plus what was pulled for return (records_applied): the supplier delivered it all
    for (const r of db.prepare(`SELECT po_number, sku_code, COUNT(*) n FROM records_applied WHERE ${recClient ? 'client_id = ? AND ' : ''}status = 'complete' AND date_local >= ? AND date_local <= ? GROUP BY po_number, sku_code`)
      .all(...(recClient ? [client] : []), ws, addDays(ws, 6))) m.set(str(r.po_number).trim() + '|||' + str(r.sku_code).trim(), r.n);
    return m;
  }
  // units pulled for return, by PO × SKU: on hold at VelOzity (not yet collected) and returned to the supplier
  function rtvFor(client, ws) {
    const m = new Map();
    try { for (const r of db.prepare(`SELECT po_number, sku_code, SUM(CASE WHEN returned_at IS NULL THEN 1 ELSE 0 END) held, SUM(CASE WHEN returned_at IS NOT NULL THEN 1 ELSE 0 END) returned FROM records_rtv WHERE client_id = ? AND date_local >= ? AND date_local <= ? GROUP BY po_number, sku_code`).all(client, ws, addDays(ws, 6))) m.set(str(r.po_number).trim() + '|||' + str(r.sku_code).trim(), { held: r.held, returned: r.returned }); } catch (_) {}
    return m;
  }
  function linesFor(client, ws, tolerance) {
    const plan = planFor(client, ws), applied = appliedFor(client, ws), rtv = rtvFor(client, ws);
    const seen = new Set(), lines = []; let units = { all: 0, sea: 0, air: 0 };
    for (const p of plan) {
      const po = str(p.po_number).trim(), sku = str(p.sku_code).trim(); if (!po || !sku) continue;
      const k = po + '|||' + sku; if (seen.has(k)) continue; seen.add(k);
      const planned = num(p.target_qty), app = applied.get(k) || 0, mode = isAir(p) ? 'air' : 'sea';
      units.all += app; units[mode] += app;
      const over = Math.max(0, app - planned - tolerance);
      const cost = (p.cost === null || p.cost === undefined || p.cost === '') ? null : (Number.isFinite(Number(p.cost)) ? Number(p.cost) : null);
      const rv = rtv.get(k) || { held: 0, returned: 0 };
      if (over > 0) lines.push({ week_start: ws, supplier: str(p.supplier_name).trim() || '(not stated)', po, sku, mode, planned, applied: app, over, held: rv.held, returned: rv.returned, unit_cost: cost });
    }
    return { lines, units };
  }

  // ── invoice elements for one week, by mode ──
  function invoiceElementsFor(client, ws) {
    const invClient = hasCol('fin_invoices', 'client_id');
    const invs = db.prepare(`SELECT * FROM fin_invoices WHERE week_start = ? AND UPPER(type) IN ('VAS','SEA','AIR') ${invClient ? 'AND client_id = ?' : ''}`).all(...(invClient ? [ws, client] : [ws]));
    const el = { vas: 0, vas_n: 0, sea_freight: 0, sea_customs: 0, sea_n: 0, air_freight: 0, air_customs: 0, air_labels: 0, air_n: 0, non_usd: [] };
    for (const inv of invs) {
      if (str(inv.currency || 'USD').toUpperCase() !== 'USD') { el.non_usd.push({ type: inv.type, ref: inv.ref_number, currency: inv.currency }); continue; }
      const lines = db.prepare('SELECT description, unit_label, total, gst_free, is_misc FROM fin_invoice_lines WHERE invoice_id = ?').all(inv.id);
      const t = str(inv.type).toUpperCase();
      if (t === 'VAS') { el.vas_n++; for (const l of lines) if (!l.is_misc && !l.gst_free) el.vas += num(l.total); }
      else if (t === 'SEA') { el.sea_n++; let cust = 0;
        for (const l of lines) { const d = str(l.description); if (/^container\b/i.test(d)) el.sea_freight += num(l.total); else if (/^customs/i.test(d)) cust += num(l.total); else if (!l.is_misc && !l.gst_free) el.sea_freight += num(l.total); }
        el.sea_customs += cust || num(inv.customs); }
      else if (t === 'AIR') { el.air_n++; let cust = 0;
        for (const l of lines) { const d = str(l.description); if (/additional po labels/i.test(d)) el.air_labels += num(l.total); else if (/^customs/i.test(d)) cust += num(l.total); else if (!l.is_misc && !l.gst_free) el.air_freight += num(l.total); }
        el.air_customs += cust || num(inv.customs); }
    }
    return el;
  }

  // Weighted per-unit averages over a set of weeks; only weeks that carry the relevant invoice count.
  function averages(client, weeks, unitsByWeek) {
    const acc = { vas: { amt: 0, units: 0, weeks: [] }, sea: { freight: 0, customs: 0, units: 0, weeks: [] }, air: { freight: 0, customs: 0, labels: 0, units: 0, weeks: [] }, non_usd: [] };
    for (const w of weeks) {
      const u = unitsByWeek.get(w) || { all: 0, sea: 0, air: 0 }; const el = invoiceElementsFor(client, w); acc.non_usd.push(...el.non_usd.map(x => ({ ...x, week_start: w })));
      if (el.vas_n && u.all) { acc.vas.amt += el.vas; acc.vas.units += u.all; acc.vas.weeks.push(w); }
      if (el.sea_n && u.sea) { acc.sea.freight += el.sea_freight; acc.sea.customs += el.sea_customs; acc.sea.units += u.sea; acc.sea.weeks.push(w); }
      if (el.air_n && u.air) { acc.air.freight += el.air_freight; acc.air.customs += el.air_customs; acc.air.labels += el.air_labels; acc.air.units += u.air; acc.air.weeks.push(w); }
    }
    return acc;
  }

  function collect(client, opts) {
    const period = opts && opts.period === 'month' ? 'month' : 'week';
    const weeks = weeksFor(client, opts && opts.week, period);
    const tolerance = toleranceFor(client);
    const dutyPct = Math.max(0, num(rateFor(client, 'import_duty_pct', 0)));
    const supplierFilter = str(opts && opts.supplier).trim();

    // lines and unit denominators per week
    const unitsByWeek = new Map(); let lines = [];
    for (const w of weeks) { const r = linesFor(client, w, tolerance); unitsByWeek.set(w, r.units); lines.push(...r.lines); }
    if (supplierFilter) lines = lines.filter(l => l.supplier === supplierFilter);

    // per-unit averages: the period first, the 13 weeks before it where a mode has no invoice
    const acc = averages(client, weeks, unitsByWeek);
    const rates = { vas: null, sea: null, air: null, gst_pct: 10, duty_pct: dutyPct, tolerance, non_usd: acc.non_usd, fallback: [] };
    const fallbackWeeks = weeks.length ? Array.from({ length: 13 }, (_, i) => addDays(weeks[0], -7 * (i + 1))).reverse() : [];
    let fb = null;
    const need = (k) => { if (!fb) { const ub = new Map(); for (const w of fallbackWeeks) ub.set(w, linesFor(client, w, tolerance).units); fb = averages(client, fallbackWeeks, ub); } return fb[k]; };
    if (acc.vas.units) rates.vas = { per_unit: r4(acc.vas.amt / acc.vas.units), weeks: acc.vas.weeks, fallback: false };
    else { const f = need('vas'); if (f.units) { rates.vas = { per_unit: r4(f.amt / f.units), weeks: f.weeks, fallback: true }; rates.fallback.push('VAS'); } }
    for (const m of ['sea', 'air']) {
      const a = acc[m].units ? acc[m] : need(m); const isFb = !acc[m].units;
      if (a.units) { rates[m] = { freight: r4((a.freight + (m === 'air' ? 0 : 0)) / a.units), customs: r4(a.customs / a.units), labels: m === 'air' ? r4(a.labels / a.units) : 0, weeks: a.weeks, fallback: isFb }; if (isFb) rates.fallback.push(m === 'sea' ? 'sea freight' : 'air freight'); }
    }

    // price each line
    const priced = lines.map(l => {
      const m = rates[l.mode]; const vasPer = rates.vas ? rates.vas.per_unit + (l.mode === 'air' && m ? m.labels : 0) : null;
      const frPer = m ? m.freight : null, cuPer = m ? m.customs : null;
      const dutyPer = l.unit_cost != null ? r4(l.unit_cost * dutyPct / 100) : null;
      const gstPer = (vasPer != null || frPer != null) ? r4(((vasPer || 0) + (frPer || 0)) * 0.10) : null;
      const missing = []; if (l.unit_cost == null) missing.push('unit cost'); if (vasPer == null) missing.push('VAS'); if (frPer == null) missing.push(l.mode + ' freight');
      const per = { unit_cost: l.unit_cost, vas: vasPer, freight: frPer, customs: cuPer, duty: dutyPer, gst: gstPer };
      const tot = {}; for (const k of Object.keys(per)) tot[k] = per[k] == null ? null : r2(per[k] * l.over);
      const recoverable = r2(Object.values(tot).reduce((a, v) => a + (v || 0), 0));
      return { ...l, per, tot, recoverable, unpriced: missing.length ? missing : null, basis: m && m.fallback ? 'service costs from the 13 weeks before the period' : null };
    });

    // by supplier
    const bySup = new Map();
    for (const l of priced) { if (!bySup.has(l.supplier)) bySup.set(l.supplier, { supplier: l.supplier, lines: [], totals: blank() }); const g = bySup.get(l.supplier); g.lines.push(l); addTo(g.totals, l); }
    const suppliers = [...bySup.values()].sort((a, b) => b.totals.recoverable - a.totals.recoverable || a.supplier.localeCompare(b.supplier));
    const totals = blank(); for (const l of priced) addTo(totals, l);
    return { period, weeks, period_label: periodLabel(weeks, period), tolerance, rates, suppliers, lines: priced, totals, units: Object.fromEntries(unitsByWeek) };
  }
  function blank() { return { lines: 0, units_over: 0, unit_cost: 0, vas: 0, freight: 0, customs: 0, duty: 0, gst: 0, recoverable: 0, unpriced: 0, pos: new Set() }; }
  function addTo(t, l) { t.lines++; t.units_over += l.over; for (const k of ['unit_cost', 'vas', 'freight', 'customs', 'duty', 'gst']) t[k] = r2(t[k] + (l.tot[k] || 0)); t.recoverable = r2(t.recoverable + l.recoverable); if (l.unpriced) t.unpriced++; t.pos.add(l.po); }

  // ── workbook sheets (ExcelJS) ──
  function addSheets(wb, data) {
    const money = '#,##0.00';
    const s1 = wb.addWorksheet('Over-delivery by supplier');
    s1.columns = [
      { header: 'Supplier', key: 'sup', width: 34 }, { header: 'Lines over', key: 'n', width: 11 }, { header: 'POs', key: 'pos', width: 8 }, { header: 'Units over tolerance', key: 'u', width: 20 },
      { header: 'Goods value (USD)', key: 'g', width: 18 }, { header: 'VAS (USD)', key: 'v', width: 12 }, { header: 'Freight (USD)', key: 'f', width: 14 }, { header: 'Customs (USD)', key: 'c', width: 14 },
      { header: 'Duty (USD)', key: 'd', width: 12 }, { header: 'GST (USD)', key: 'gs', width: 12 }, { header: 'Total recoverable (USD)', key: 'r', width: 22 }, { header: 'Unpriced lines', key: 'up', width: 14 }];
    s1.getRow(1).font = { bold: true }; s1.views = [{ state: 'frozen', ySplit: 1 }];
    for (const g of data.suppliers) s1.addRow({ sup: g.supplier, n: g.totals.lines, pos: g.totals.pos.size, u: g.totals.units_over, g: g.totals.unit_cost, v: g.totals.vas, f: g.totals.freight, c: g.totals.customs, d: g.totals.duty, gs: g.totals.gst, r: g.totals.recoverable, up: g.totals.unpriced });
    if (data.suppliers.length) { const t = data.totals; s1.addRow({ sup: 'TOTAL', n: t.lines, pos: t.pos.size, u: t.units_over, g: t.unit_cost, v: t.vas, f: t.freight, c: t.customs, d: t.duty, gs: t.gst, r: t.recoverable, up: t.unpriced }).font = { bold: true }; }
    else s1.addRow({ sup: `No PO x SKU line over the tolerance of ${data.tolerance} units — ${data.period_label}.` });
    for (const k of ['g', 'v', 'f', 'c', 'd', 'gs', 'r']) s1.getColumn(k).numFmt = money;
    s1.addRow({}); basisRows(data).forEach(r => s1.addRow({ sup: r }));

    const s2 = wb.addWorksheet('Over-delivery lines');
    s2.columns = [
      { header: 'Week', key: 'wk', width: 12 }, { header: 'Supplier', key: 'sup', width: 34 }, { header: 'PO', key: 'po', width: 15 }, { header: 'SKU', key: 'sku', width: 18 }, { header: 'Freight', key: 'm', width: 9 },
      { header: 'Planned', key: 'pl', width: 10 }, { header: 'Applied', key: 'ap', width: 10 }, { header: 'Over tolerance (units)', key: 'ov', width: 20 }, { header: 'On hold for return', key: 'hd', width: 16 }, { header: 'Returned to supplier', key: 'rt', width: 18 },
      { header: 'Unit cost (USD)', key: 'uc', width: 15 }, { header: 'VAS / unit', key: 'vp', width: 11 }, { header: 'Freight / unit', key: 'fp', width: 13 }, { header: 'Customs / unit', key: 'cp', width: 14 }, { header: 'Duty / unit', key: 'dp', width: 11 }, { header: 'GST / unit', key: 'gp', width: 11 },
      { header: 'Goods value (USD)', key: 'g', width: 18 }, { header: 'VAS (USD)', key: 'v', width: 12 }, { header: 'Freight (USD)', key: 'f', width: 14 }, { header: 'Customs (USD)', key: 'c', width: 14 }, { header: 'Duty (USD)', key: 'd', width: 12 }, { header: 'GST (USD)', key: 'gs', width: 12 },
      { header: 'Total recoverable (USD)', key: 'r', width: 22 }, { header: 'Note', key: 'note', width: 44 }];
    s2.getRow(1).font = { bold: true }; s2.views = [{ state: 'frozen', ySplit: 1 }];
    const b = (v) => v == null ? '' : v;
    for (const l of data.lines) s2.addRow({ wk: l.week_start, sup: l.supplier, po: l.po, sku: l.sku, m: l.mode.toUpperCase(), pl: l.planned, ap: l.applied, ov: l.over, hd: l.held || 0, rt: l.returned || 0,
      uc: b(l.per.unit_cost), vp: b(l.per.vas), fp: b(l.per.freight), cp: b(l.per.customs), dp: b(l.per.duty), gp: b(l.per.gst),
      g: b(l.tot.unit_cost), v: b(l.tot.vas), f: b(l.tot.freight), c: b(l.tot.customs), d: b(l.tot.duty), gs: b(l.tot.gst), r: l.recoverable,
      note: [l.unpriced ? 'unpriced: no ' + l.unpriced.join(', ') : '', l.basis || ''].filter(Boolean).join(' · ') });
    if (!data.lines.length) s2.addRow({ sup: 'No lines over tolerance.' });
    for (const k of ['uc', 'vp', 'fp', 'cp', 'dp', 'gp', 'g', 'v', 'f', 'c', 'd', 'gs', 'r']) s2.getColumn(k).numFmt = money;
    return { 'Over-delivery by supplier': data.suppliers.length, 'Over-delivery lines': data.lines.length };
  }
  function basisRows(d) {
    const r = d.rates, wk = (a) => a && a.weeks.length ? `${a.weeks.length} invoiced week(s)${a.fallback ? ', from the 13 weeks before the period' : ''}` : 'no invoice found';
    const out = [`Basis — ${d.period_label}. Tolerance ${d.tolerance} units per PO x SKU line; over = applied − planned − tolerance. All figures USD ex GST unless stated.`,
      `VAS per unit ${r.vas ? r.vas.per_unit.toFixed(4) : '—'} (${wk(r.vas)}) · Sea freight per unit ${r.sea ? r.sea.freight.toFixed(4) : '—'}, customs ${r.sea ? r.sea.customs.toFixed(4) : '—'} (${wk(r.sea)}) · Air freight per unit ${r.air ? r.air.freight.toFixed(4) : '—'}, customs ${r.air ? r.air.customs.toFixed(4) : '—'}${r.air && r.air.labels ? `, PO labels ${r.air.labels.toFixed(4)}` : ''} (${wk(r.air)})`,
      `GST ${r.gst_pct}% on VAS and freight (customs is GST-free) · Import duty ${r.duty_pct}% of unit cost${r.duty_pct ? '' : ' (not set — add "Import duty %" under Client terms to include it)'}`];
    if (r.non_usd.length) out.push(`Excluded ${r.non_usd.length} invoice(s) not in USD: ${r.non_usd.map(x => `${x.type} ${x.ref || ''} (${x.currency})`).join(', ')}`);
    return out;
  }

  // ── printed report section (HTML) ──
  function html(data, esc, money) {
    const m = (v) => v == null ? '<span class="muted">—</span>' : money(v);
    const t = data.totals; const r = data.rates;
    const kpis = `<div class="kpis supk">
      <div class="kpi"><div class="kl">Units over tolerance</div><div class="kv">${t.units_over.toLocaleString()}</div><div class="ks">${t.lines} PO × SKU line(s) · tolerance ${data.tolerance}</div></div>
      <div class="kpi"><div class="kl">Goods value</div><div class="kv">${money(t.unit_cost)}</div><div class="ks">at the plan's unit cost</div></div>
      <div class="kpi"><div class="kl">Services</div><div class="kv">${money(t.vas + t.freight + t.customs + t.duty + t.gst)}</div><div class="ks">VAS, freight, customs, duty, GST</div></div>
      <div class="kpi"><div class="kl">Total recoverable</div><div class="kv">${money(t.recoverable)}</div><div class="ks">${t.unpriced ? `${t.unpriced} line(s) partly unpriced` : 'all lines priced'}</div></div></div>`;
    const sup = data.suppliers.length ? `<table><thead><tr><th>Supplier</th><th class="num">Lines</th><th class="num">Units over</th><th class="num">Goods value</th><th class="num">VAS</th><th class="num">Freight</th><th class="num">Customs</th><th class="num">Duty</th><th class="num">GST</th><th class="num">Recoverable</th></tr></thead><tbody>
      ${data.suppliers.map(g => `<tr><td>${esc(g.supplier)}</td><td class="num">${g.totals.lines}</td><td class="num">${g.totals.units_over.toLocaleString()}</td><td class="num">${money(g.totals.unit_cost)}</td><td class="num">${money(g.totals.vas)}</td><td class="num">${money(g.totals.freight)}</td><td class="num">${money(g.totals.customs)}</td><td class="num">${money(g.totals.duty)}</td><td class="num">${money(g.totals.gst)}</td><td class="num"><b>${money(g.totals.recoverable)}</b></td></tr>`).join('')}</tbody>
      <tfoot><tr><td><b>Total</b></td><td class="num"><b>${t.lines}</b></td><td class="num"><b>${t.units_over.toLocaleString()}</b></td><td class="num"><b>${money(t.unit_cost)}</b></td><td class="num"><b>${money(t.vas)}</b></td><td class="num"><b>${money(t.freight)}</b></td><td class="num"><b>${money(t.customs)}</b></td><td class="num"><b>${money(t.duty)}</b></td><td class="num"><b>${money(t.gst)}</b></td><td class="num"><b>${money(t.recoverable)}</b></td></tr></tfoot></table>`
      : `<p class="empty">No PO × SKU line over the tolerance of ${data.tolerance} units — ${esc(data.period_label)}.</p>`;
    const detail = data.suppliers.map(g => `<div class="sup"><div class="sup-h">${esc(g.supplier)} <span class="sup-n">${g.totals.units_over.toLocaleString()} units over on ${g.totals.lines} line(s) · recoverable ${money(g.totals.recoverable)}</span></div>
      <table><thead><tr><th>Week</th><th>PO</th><th>SKU</th><th>Freight</th><th class="num">Planned</th><th class="num">Applied</th><th class="num">Over</th><th class="num">Unit cost</th><th class="num">Goods</th><th class="num">VAS</th><th class="num">Freight</th><th class="num">Customs</th><th class="num">Duty</th><th class="num">GST</th><th class="num">Recoverable</th></tr></thead><tbody>
      ${g.lines.map(l => `<tr><td>${esc(l.week_start)}</td><td>${esc(l.po)}</td><td>${esc(l.sku)}</td><td>${l.mode.toUpperCase()}</td><td class="num">${l.planned.toLocaleString()}</td><td class="num">${l.applied.toLocaleString()}</td><td class="num"><b>${l.over.toLocaleString()}</b>${l.held ? `<div style="font-size:10px;color:#6E6E73;font-weight:400">on hold ${l.held.toLocaleString()}</div>` : ``}${l.returned ? `<div style="font-size:10px;color:#6E6E73;font-weight:400">returned ${l.returned.toLocaleString()}</div>` : ``}</td><td class="num">${m(l.per.unit_cost)}</td><td class="num">${m(l.tot.unit_cost)}</td><td class="num">${m(l.tot.vas)}</td><td class="num">${m(l.tot.freight)}</td><td class="num">${m(l.tot.customs)}</td><td class="num">${m(l.tot.duty)}</td><td class="num">${m(l.tot.gst)}</td><td class="num"><b>${money(l.recoverable)}</b>${l.unpriced ? ` <span class="rev" title="${esc('no ' + l.unpriced.join(', '))}">⚑</span>` : ''}</td></tr>`).join('')}</tbody></table></div>`).join('');
    const basis = `<div class="note">${basisRows(data).map(esc).join('<br>')}</div>`;
    // Per-supplier pieces for the report's By Supplier pages: a tile for the supplier's KPI strip and the lines table.
    const bySupplier = {};
    for (const g of data.suppliers) bySupplier[g.supplier] = {
      kpi: `<div class="kpi"><div class="kl">Over-delivery</div><div class="kv">${money(g.totals.recoverable)}</div><div class="ks">${g.totals.units_over.toLocaleString()} units over on ${g.totals.lines} line(s)${g.totals.unpriced ? ' · ' + g.totals.unpriced + ' partly unpriced' : ''}</div></div>`,
      table: `<div class="od-sub">Over-delivery above tolerance (${data.tolerance} units per PO × SKU) — ${esc(data.period_label)}</div>
      <table><thead><tr><th>Week</th><th>PO</th><th>SKU</th><th>Freight</th><th class="num">Planned</th><th class="num">Applied</th><th class="num">Over</th><th class="num">Unit cost</th><th class="num">Goods</th><th class="num">VAS</th><th class="num">Freight</th><th class="num">Customs</th><th class="num">Duty</th><th class="num">GST</th><th class="num">Recoverable</th></tr></thead><tbody>
      ${g.lines.map(l => `<tr><td>${esc(l.week_start)}</td><td>${esc(l.po)}</td><td>${esc(l.sku)}</td><td>${l.mode.toUpperCase()}</td><td class="num">${l.planned.toLocaleString()}</td><td class="num">${l.applied.toLocaleString()}</td><td class="num"><b>${l.over.toLocaleString()}</b>${l.held ? `<div style="font-size:10px;color:#6E6E73;font-weight:400">on hold ${l.held.toLocaleString()}</div>` : ``}${l.returned ? `<div style="font-size:10px;color:#6E6E73;font-weight:400">returned ${l.returned.toLocaleString()}</div>` : ``}</td><td class="num">${m(l.per.unit_cost)}</td><td class="num">${m(l.tot.unit_cost)}</td><td class="num">${m(l.tot.vas)}</td><td class="num">${m(l.tot.freight)}</td><td class="num">${m(l.tot.customs)}</td><td class="num">${m(l.tot.duty)}</td><td class="num">${m(l.tot.gst)}</td><td class="num"><b>${money(l.recoverable)}</b>${l.unpriced ? ` <span class="rev" title="${esc('no ' + l.unpriced.join(', '))}">⚑</span>` : ''}</td></tr>`).join('')}</tbody>
      <tfoot><tr><td colspan="6"><b>Total</b></td><td class="num"><b>${g.totals.units_over.toLocaleString()}</b></td><td></td><td class="num"><b>${money(g.totals.unit_cost)}</b></td><td class="num"><b>${money(g.totals.vas)}</b></td><td class="num"><b>${money(g.totals.freight)}</b></td><td class="num"><b>${money(g.totals.customs)}</b></td><td class="num"><b>${money(g.totals.duty)}</b></td><td class="num"><b>${money(g.totals.gst)}</b></td><td class="num"><b>${money(g.totals.recoverable)}</b></td></tr></tfoot></table>` };
    const execTile = `<div class="kpi"><div class="kl">Over-delivery</div><div class="kv">${money(t.recoverable)}</div><div class="ks">${t.units_over.toLocaleString()} units over tolerance · ${t.lines} line(s) · ${data.suppliers.length} supplier(s)</div></div>`;
    const categoryRow = data.lines.length ? { label: 'Over-delivery above tolerance', grain: 'unit', count: t.lines, qty: t.units_over, cost: t.recoverable } : null;
    return { kpis, summary: sup, detail, basis, bySupplier, execTile, categoryRow, html: kpis + basis + sup + detail };
  }

  return { collect, weeksFor, addSheets, html, basisRows, _internal: { linesFor, invoiceElementsFor, averages } };
};
