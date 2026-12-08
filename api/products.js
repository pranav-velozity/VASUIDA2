/* ── VelOzity Pinpoint — products: what is delayed and what is on time, at SKU grain ──
   The plan says what is coming (PO x SKU, with the product attributes the client uploads:
   description, department, brand, colour, size, style); the consignment carrying that PO's lane
   says when it lands. This joins the two and judges every line against the planned FC receipt
   date — the date first promised for the movement (its baseline), or the rule-planned date
   until a carrier transit is confirmed.

   Status per line
     delivered        FC receipt confirmed — on time or late against the planned date
     delayed          current FC date later than the planned FC date
     on_time          movement booked, current FC date on or before the planned date
     not_booked       the lane has no consignment yet (nothing to judge)
     untracked        week before the consignment cut-over (no movement model to read)

   Category: a product type read off the department and description with plain keyword rules
   (dress, top, knit, outerwear, bottoms, shoes, bag, accessory, swim, active, other) — no lookup,
   no model, so any client's plan gets the same icons. Product: the style code the client uploads
   (ICONIC's config SKU) or, failing that, description + colour — the grain a buyer thinks in,
   with sizes beneath it.

   Client-agnostic by construction: any client with plan rows and consignments gets the same
   page. A client whose "plan" is a booking (door-to-door, no VAS) feeds the same shape once
   bookings carry lines. Read-only; nothing here writes. */
'use strict';

module.exports = function ({ db, consignments }) {
  const { shape, CUTOVER_WEEK, baselinePlan, terminalFor } = consignments;   // consignment_routes._internals

  // ── why a movement is late: read off the legs, never guessed ──
  // The first promise is a dated plan leg by leg (baselinePlan). Each leg's slip is the
  // difference between what the leg now takes (actual where recorded, else the current
  // estimate) and what it was promised to take. The reason is the leg that slipped most;
  // a terminal hold reported by the carrier feed wins over the clearance leg, because
  // that is what it is. No leg to compare → the honest fallback is "transit unconfirmed"
  // (rule default, never quoted) or "carrier revised the arrival" (quoted, then moved).
  const REASONS = {
    origin:      { label: 'Late leaving origin',          why: 'packing list or origin clearance came after the plan' },
    departure:   { label: 'Vessel departed late',         why: 'the carrier moved the sailing after the promise was made' },
    transit:     { label: 'Longer on the water',          why: 'transit ran past the days the carrier quoted' },
    hold:        { label: 'Held at the terminal',         why: 'a customs or terminal hold at destination' },
    clearance:   { label: 'Slow clearance at destination', why: 'clearance took longer than the plan allows' },
    lastmile:    { label: 'Delivery to the FC behind plan', why: 'available at the port, not yet at the FC on time' },
    unconfirmed: { label: 'Transit never confirmed',      why: 'the plan rests on the rule default, not a carrier quote' },
    eta_revised: { label: 'Carrier revised the arrival',  why: 'the arrival estimate moved without a leg to pin it on' },
  };
  function reasonOf(c, sh) {
    try {
      const base = typeof baselinePlan === 'function' ? baselinePlan(c) : null;
      const term = typeof terminalFor === 'function' ? terminalFor(c.consignment_uid) : null;
      const held = !!(term && term.holds && term.holds.length && !term.available_at);
      const cur = {}; for (const m of sh.milestones || []) cur[m.stage] = (m.actual_at && m.state !== 'assumed') ? m.actual_at : (m.planned_at || null);
      if (!cur.fc_receipt && sh.eta_fc) cur.fc_receipt = sh.eta_fc;
      if (!base) return held ? 'hold' : (!c.transit_confirmed ? 'unconfirmed' : 'eta_revised');
      const leg = (from, to) => (cur[from] && cur[to] && base[from] && base[to]) ? dayDiff(cur[from], cur[to]) - dayDiff(base[from], base[to]) : null;
      const upstream = [
        ['origin', (cur.origin_cleared && base.origin_cleared) ? dayDiff(base.origin_cleared, cur.origin_cleared) : null],
        ['departure', leg('origin_cleared', 'departed')],
        ['transit', leg('departed', 'arrived')],
      ].filter(x => x[1] != null && x[1] > 0);
      const atDest = [['clearance', leg('arrived', 'dest_cleared')], ['lastmile', leg('dest_cleared', 'fc_receipt')]].filter(x => x[1] != null && x[1] > 0);
      // A hold the carrier feed reports is the fact behind everything after arrival, so it
      // stands in for the destination legs; upstream legs happened before it and still compete.
      const slips = held ? [...upstream, ['hold', Math.max(1, atDest.reduce((a, x) => a + x[1], 0))]] : [...upstream, ...atDest];
      if (!slips.length) return !c.transit_confirmed ? 'unconfirmed' : 'eta_revised';
      slips.sort((a, b) => b[1] - a[1]); return slips[0][0];
    } catch (_) { return 'eta_revised'; }
  }
  const str = (v) => (v === null || v === undefined) ? '' : String(v);
  const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n : 0; };
  const addDays = (ymd, n) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
  const mondayOf = (ymd) => { const d = new Date(String(ymd) + 'T00:00:00Z'); if (isNaN(d.getTime())) return null; d.setUTCDate(d.getUTCDate() - ((d.getUTCDay() + 6) % 7)); return d.toISOString().slice(0, 10); };
  const dayDiff = (a, b) => Math.round((new Date(b + 'T00:00:00Z') - new Date(a + 'T00:00:00Z')) / 86400000);
  const J = (s, f) => { try { const v = JSON.parse(s); return v == null ? f : v; } catch (_) { return f; } };
  const hasCol = (t, c) => { try { return db.prepare(`PRAGMA table_info(${t})`).all().some(x => x.name === c); } catch (_) { return false; } };
  // The Week Hub's lane key, exactly as consignment_routes builds it from a plan row.
  const modeOf = (v) => { const s = str(v).trim(); if (!s) return 'Sea'; const l = s.toLowerCase(); if (l.includes('sea') || l.includes('ocean')) return 'Sea'; if (l.includes('air')) return 'Air'; return s.charAt(0).toUpperCase() + s.slice(1); };
  const CATEGORY_RULES = [
    ['dress', /\bdress(es)?\b|\bgown\b|\bmaxi\b|\bmidi\b|\bmini dr/i], ['swim', /\bswim|bikini|\bone[- ]?piece\b|boardshort|rashie/i],
    ['active', /\bactive|legging|\bsports? bra\b|\bgym\b|\btight(s)?\b/i], ['shoes', /\bshoe|sneaker|\bboot|sandal|\bheel|loafer|slide(s)?\b|thong(s)?\b|footwear|\bflat(s)?\b/i],
    ['bag', /\bbag\b|tote|backpack|clutch|crossbody|wallet|purse/i], ['accessory', /\bhat\b|\bcap\b|belt|scarf|sunglass|jewel|earring|necklace|ring\b|watch|sock|beanie|headband|accessor/i],
    ['outerwear', /jacket|coat|blazer|parka|puffer|trench|vest\b|gilet|hoodie|sweatshirt/i], ['knit', /\bknit|jumper|sweater|cardigan|pullover/i],
    ['bottoms', /\bpant|trouser|jean|short(s)?\b|skirt|chino|jogger|culotte/i], ['top', /\btop\b|\btee\b|t-shirt|tshirt|shirt|blouse|bodysuit|\bcami|tank|polo|crop/i],
  ];
  const categoryOf = (p) => { const text = [p.department_code, p.item_description, p.product_type, p.category].map(str).join(' '); for (const [c, re] of CATEGORY_RULES) if (re.test(text)) return c; return 'other'; };
  const productKey = (p) => { const st = str(p.style).trim(); if (st) return st; return (str(p.item_description).trim() + '|' + str(p.item_color).trim()).toLowerCase(); };
  const laneKey = (r) => `${str(r.supplier_name ?? r.supplier ?? r.vendor).trim() || 'Unknown'}||${str(r.zendesk_ticket ?? r.zendesk ?? r.ticket).trim() || 'NO_TICKET'}||${modeOf(r.freight_type ?? r.freight ?? r.mode)}`;

  function weeksBetween(from, to) { const out = []; let w = mondayOf(from); const end = mondayOf(to) || w; if (!w) return out; while (w <= end && out.length < 27) { out.push(w); w = addDays(w, 7); } return out; }

  function planFor(client, ws) {
    const plClient = hasCol('plans', 'client_id');
    return db.prepare(`SELECT data FROM plans WHERE week_start = ? ${plClient ? 'AND client_id = ?' : ''}`).all(...(plClient ? [ws, client] : [ws])).flatMap(r => J(r.data, []));
  }
  function appliedFor(client, ws) {
    const recClient = hasCol('records', 'client_id'); const m = new Map();
    for (const r of db.prepare(`SELECT po_number, sku_code, COUNT(*) n FROM records WHERE ${recClient ? 'client_id = ? AND ' : ''}status = 'complete' AND date_local >= ? AND date_local <= ? GROUP BY po_number, sku_code`).all(...(recClient ? [client] : []), ws, addDays(ws, 6)))
      m.set(str(r.po_number).trim() + '|||' + str(r.sku_code).trim(), r.n);
    return m;
  }
  // lane key → the movement judged for it (one lane may sit on more than one box; the latest FC wins, as the week tile does)
  function movementsFor(client, ws) {
    const byLane = new Map();
    for (const c of db.prepare('SELECT * FROM consignment WHERE client_id = ? AND week_start = ?').all(client, ws)) {
      const sh = shape(c);
      const fc = (sh.milestones || []).find(m => m.stage === 'fc_receipt') || {};
      const planned = c.baseline_fc_at || fc.planned_at || null;
      const actual = fc.state && fc.state !== 'assumed' && fc.actual_at ? fc.actual_at : null;
      const ms = (sh.milestones || []).map(m => ({ stage: m.stage, planned_at: m.planned_at || null, actual_at: m.actual_at || null, state: m.state || 'assumed' }));
      const done = ms.filter(m => m.actual_at && m.state !== 'assumed'); const stage = done.length ? done[done.length - 1].stage : 'planned';
      const mv = { consignment_uid: c.consignment_uid, reference: c.reference || null, mode: c.mode, carrier: c.carrier || null, vessel: c.vessel || null, size_ft: c.size_ft || null,
        planned_fc: planned, planned_basis: c.baseline_fc_at ? 'baseline' : 'rule', current_fc: actual || sh.eta_fc || null, actual_fc: actual, confidence: sh.confidence ? sh.confidence.level : null, status: c.status,
        stage, milestones: ms, transit_confirmed: !!c.transit_confirmed };
      mv.reason = (planned && (actual || sh.eta_fc) && dayDiff(planned, actual || sh.eta_fc) > 0) ? reasonOf(c, sh) : null;
      for (const k of sh.lanes || []) { const prev = byLane.get(k); if (!prev || (mv.current_fc || '') > (prev.current_fc || '')) byLane.set(k, mv); }
    }
    return byLane;
  }

  function judge(mv, today) {
    if (!mv) return { status: 'not_booked', days_late: null };
    if (mv.actual_fc) { const d = mv.planned_fc ? dayDiff(mv.planned_fc, mv.actual_fc) : 0; return { status: 'delivered', days_late: Math.max(0, d), late: d > 0 }; }
    if (mv.planned_fc && mv.current_fc) { const d = dayDiff(mv.planned_fc, mv.current_fc); return d > 0 ? { status: 'delayed', days_late: d } : { status: 'on_time', days_late: 0 }; }
    return { status: 'on_time', days_late: null };
  }

  function collect(client, opts) {
    const today = (opts && opts.today) || new Date().toISOString().slice(0, 10);
    const from = mondayOf(opts && opts.from) || mondayOf(addDays(today, -21)), to = mondayOf(opts && opts.to) || mondayOf(today);
    const weeks = weeksBetween(from, to);
    const items = []; const weeksNoPlan = [];
    for (const ws of weeks) {
      const plan = planFor(client, ws); if (!plan.length) { weeksNoPlan.push(ws); continue; }
      const tracked = ws >= CUTOVER_WEEK; const mvs = tracked ? movementsFor(client, ws) : new Map(); const applied = appliedFor(client, ws);
      const seen = new Set();
      for (const p of plan) {
        const po = str(p.po_number).trim(), sku = str(p.sku_code).trim(); if (!po || !sku) continue;
        const k = po + '|||' + sku; if (seen.has(k)) continue; seen.add(k);
        const lk = laneKey(p); const mv = tracked ? mvs.get(lk) || null : null;
        const j = tracked ? judge(mv, today) : { status: 'untracked', days_late: null };
        items.push({ week_start: ws, po, sku, description: str(p.item_description).trim(), brand: str(p.brand_name).trim() || '(no brand)', department: str(p.department_code).trim() || '(no department)',
          colour: str(p.item_color).trim(), size: str(p.item_size).trim(), style: str(p.style).trim(), season: str(p.season).trim(), ean: str(p.ean).trim(),
          category: categoryOf(p), product_key: productKey(p), image_url: str(p.image_url).trim() || null, booking_ref: str(p.booking_ref).trim() || null, pickup_ready: str(p.pickup_ready).slice(0, 10) || null,
          supplier: str(p.supplier_name).trim() || '(not stated)', ticket: str(p.zendesk_ticket).trim(), freight: modeOf(p.freight_type ?? p.freight), lane_key: lk,
          planned_units: num(p.target_qty), applied_units: applied.get(k) || 0, due_date: str(p.due_date).slice(0, 10) || null,
          planned_fc: mv ? mv.planned_fc : null, planned_basis: mv ? mv.planned_basis : null, current_fc: mv ? mv.current_fc : null, actual_fc: mv ? mv.actual_fc : null,
          days_late: j.days_late, status: j.status, delivered_late: j.status === 'delivered' ? !!j.late : null,
          movement: mv ? { consignment_uid: mv.consignment_uid, reference: mv.reference, mode: mv.mode, carrier: mv.carrier, vessel: mv.vessel, size_ft: mv.size_ft, confidence: mv.confidence, stage: mv.stage, transit_confirmed: mv.transit_confirmed } : null,
          reason: (j.days_late > 0 && mv && mv.reason) ? mv.reason : null });
      }
    }
    // filters
    const q = str(opts && opts.q).trim().toLowerCase(), st = str(opts && opts.status).trim();
    let out = items;
    if (st) out = out.filter(i => st === 'delayed' ? (i.status === 'delayed' || (i.status === 'delivered' && i.delivered_late)) : i.status === st);
    if (opts && opts.supplier) out = out.filter(i => i.supplier === opts.supplier);
    if (opts && opts.brand) out = out.filter(i => i.brand === opts.brand);
    if (opts && opts.department) out = out.filter(i => i.department === opts.department);
    if (opts && opts.category) out = out.filter(i => i.category === opts.category);
    if (opts && opts.reason) out = out.filter(i => i.reason === opts.reason);
    if (q) out = out.filter(i => [i.sku, i.po, i.description, i.brand, i.department, i.colour, i.size, i.style, i.supplier, i.ticket, i.movement && i.movement.reference].some(v => str(v).toLowerCase().includes(q)));
    // roll-ups (over the unfiltered items of the range, so the tiles describe the period, not the filter)
    const sum = (arr, f) => arr.reduce((a, i) => a + f(i), 0);
    const bucket = (arr) => { const b = {}; for (const s of ['delivered', 'delayed', 'on_time', 'not_booked', 'untracked']) { const rows = arr.filter(i => i.status === s); b[s] = { lines: rows.length, units: sum(rows, i => i.planned_units) }; }
      const lateDel = arr.filter(i => i.status === 'delivered' && i.delivered_late); b.delivered_late = { lines: lateDel.length, units: sum(lateDel, i => i.planned_units) };
      const judged = arr.filter(i => ['delivered', 'delayed', 'on_time'].includes(i.status)); const onTime = judged.filter(i => i.status === 'on_time' || (i.status === 'delivered' && !i.delivered_late));
      b.on_time_units_pct = judged.length ? Math.round(sum(onTime, i => i.planned_units) / Math.max(1, sum(judged, i => i.planned_units)) * 1000) / 10 : null;
      const late = arr.filter(i => i.days_late > 0).map(i => i.days_late).sort((x, y) => x - y); b.days_late_median = late.length ? late[Math.floor(late.length / 2)] : null; b.days_late_max = late.length ? late[late.length - 1] : null;
      return b; };
    const groupBy = (arr, f) => { const m = new Map(); for (const i of arr) { const k = f(i); if (!m.has(k)) m.set(k, []); m.get(k).push(i); } return m; };
    const groups = [...groupBy(out, i => i.brand)].map(([brand, rows]) => ({ brand, ...bucket(rows), lines: rows.length, units: sum(rows, i => i.planned_units),
      departments: [...groupBy(rows, i => i.department)].map(([department, drows]) => ({ department, ...bucket(drows), lines: drows.length, units: sum(drows, i => i.planned_units) })).sort((a, b) => (b.delayed.units + b.delivered_late.units) - (a.delayed.units + a.delivered_late.units)) }))
      .sort((a, b) => (b.delayed.units + b.delivered_late.units) - (a.delayed.units + a.delivered_late.units));
    // why it is late — top reasons by units, each with the product types on it (over the filtered view, so the tile answers the question being asked)
    const lateRows = out.filter(i => i.days_late > 0);
    const reasons = [...groupBy(lateRows, i => i.reason || 'eta_revised')].map(([key, rows]) => { const days = rows.map(i => i.days_late).sort((x, y) => x - y);
      return { key, label: (REASONS[key] || REASONS.eta_revised).label, why: (REASONS[key] || REASONS.eta_revised).why, units: sum(rows, i => i.planned_units), lines: rows.length, products: new Set(rows.map(i => i.product_key)).size,
        movements: [...new Set(rows.map(i => i.movement && i.movement.reference).filter(Boolean))], days_median: days[Math.floor(days.length / 2)],
        categories: [...groupBy(rows, i => i.category)].map(([category, r]) => ({ category, units: sum(r, i => i.planned_units), lines: r.length })).sort((a, b) => b.units - a.units) }; })
      .sort((a, b) => b.units - a.units).slice(0, 5);
    const movements = {}; for (const ws of weeks) if (ws >= CUTOVER_WEEK) for (const mv of new Set(movementsFor(client, ws).values())) movements[mv.consignment_uid] = mv;
    const byCategory = [...groupBy(items, i => i.category)].map(([category, rows]) => ({ category, ...bucket(rows), lines: rows.length, units: sum(rows, i => i.planned_units), products: new Set(rows.map(i => i.product_key)).size })).sort((a, b) => b.units - a.units);
    const options = { suppliers: [...new Set(items.map(i => i.supplier))].sort(), brands: [...new Set(items.map(i => i.brand))].sort(), departments: [...new Set(items.map(i => i.department))].sort() };
    return { client, from, to, weeks, weeks_no_plan: weeksNoPlan, cutover_week: CUTOVER_WEEK, today, summary: bucket(items), total_lines: items.length, total_units: sum(items, i => i.planned_units), items: out, groups, by_category: byCategory, reasons, movements: Object.values(movements), options };
  }

  // ── workbook: the same figures as the page, for whoever needs to sort and total them ──
  const STATUS_LABEL = { delivered: 'Delivered', delayed: 'Delayed', on_time: 'On time', not_booked: 'Not booked', untracked: 'Untracked' };
  const CAT_LABEL = { dress: 'Dresses', top: 'Tops', knit: 'Knitwear', outerwear: 'Outerwear', bottoms: 'Bottoms', shoes: 'Shoes', bag: 'Bags', accessory: 'Accessories', swim: 'Swim', active: 'Active', other: 'Other' };
  async function workbook(data, ExcelJS) {
    const wb = new ExcelJS.Workbook(); wb.creator = 'VelOzity Pinpoint'; wb.created = new Date();
    const sheet = (name, rows, widths) => { const ws = wb.addWorksheet(name); if (!rows.length) { ws.addRow(['Nothing in this range.']); return ws; } const keys = Object.keys(rows[0]); ws.columns = keys.map(k => ({ header: k, key: k, width: (widths && widths[k]) || Math.min(40, Math.max(10, k.length + 4)) })); ws.getRow(1).font = { bold: true }; ws.views = [{ state: 'frozen', ySplit: 1 }]; ws.autoFilter = { from: { row: 1, column: 1 }, to: { row: 1, column: keys.length } }; for (const r of rows) ws.addRow(r); return ws; };
    const statusOf = (i) => i.status === 'delivered' ? (i.delivered_late ? 'Delivered late' : 'Delivered on time') : STATUS_LABEL[i.status];
    const lines = data.items.map(i => ({ 'Week': i.week_start, 'Brand': i.brand, 'Category': CAT_LABEL[i.category] || i.category, 'Product': i.description, 'Style': i.style, 'Colour': i.colour, 'Size': i.size, 'SKU': i.sku, 'PO': i.po, 'Supplier': i.supplier, 'Ticket': i.ticket, 'Booking': i.booking_ref || '', 'Mode': i.freight,
      'Planned Units': i.planned_units, 'Applied Units': i.applied_units, 'Planned FC': i.planned_fc || '', 'Planned Basis': i.planned_basis || '', 'Current FC': i.current_fc || '', 'Actual FC': i.actual_fc || '', 'Status': statusOf(i), 'Days Late': i.days_late == null ? '' : i.days_late,
      'Movement': i.movement ? (i.movement.reference || '') : '', 'Why Late': i.reason ? REASONS[i.reason].label : '', 'Movement Stage': i.movement ? i.movement.stage : '', 'Confidence': i.movement ? (i.movement.confidence || '') : '' }));
    sheet('Lines', lines, { Product: 34, Supplier: 30, Style: 16 });
    const groupBy = (arr, f) => { const m = new Map(); for (const i of arr) { const k = f(i); if (!m.has(k)) m.set(k, []); m.get(k).push(i); } return [...m]; };
    const sum = (arr, f) => arr.reduce((a, i) => a + (f(i) || 0), 0);
    const roll = (rows) => { const u = (f) => sum(rows.filter(f), i => i.planned_units); const delayed = u(i => i.status === 'delayed') + u(i => i.status === 'delivered' && i.delivered_late), onTime = u(i => i.status === 'on_time') + u(i => i.status === 'delivered' && !i.delivered_late); const judged = delayed + onTime;
      const late = rows.filter(i => i.days_late > 0).map(i => i.days_late); return { 'Lines': rows.length, 'Planned Units': sum(rows, i => i.planned_units), 'Applied Units': sum(rows, i => i.applied_units), 'On Time Units': onTime, 'Delayed Units': delayed, 'Delivered Units': u(i => i.status === 'delivered'), 'Not Booked Units': u(i => i.status === 'not_booked'), 'Untracked Units': u(i => i.status === 'untracked'), 'On Time %': judged ? Math.round(onTime / judged * 1000) / 10 : '', 'Worst Days Late': late.length ? Math.max(...late) : '' }; };
    sheet('By product', groupBy(data.items, i => i.brand + '|' + i.product_key).map(([, rows]) => ({ 'Brand': rows[0].brand, 'Category': CAT_LABEL[rows[0].category] || rows[0].category, 'Product': rows[0].description, 'Style': rows[0].style, 'Colour': rows[0].colour, 'Supplier': rows[0].supplier, 'Sizes': rows.length, ...roll(rows), 'Planned FC': rows[0].planned_fc || '', 'Current FC': rows[0].current_fc || '', 'Movement': rows[0].movement ? (rows[0].movement.reference || '') : '' })).sort((a, b) => b['Delayed Units'] - a['Delayed Units'] || b['Planned Units'] - a['Planned Units']), { Product: 34, Supplier: 30 });
    sheet('By brand', groupBy(data.items, i => i.brand).map(([brand, rows]) => ({ 'Brand': brand, 'Products': new Set(rows.map(i => i.product_key)).size, ...roll(rows) })).sort((a, b) => b['Delayed Units'] - a['Delayed Units']));
    sheet('By category', groupBy(data.items, i => i.category).map(([c, rows]) => ({ 'Category': CAT_LABEL[c] || c, 'Products': new Set(rows.map(i => i.product_key)).size, ...roll(rows) })).sort((a, b) => b['Planned Units'] - a['Planned Units']));
    sheet('Movements', (data.movements || []).map(m => { const on = data.items.filter(i => i.movement && i.movement.consignment_uid === m.consignment_uid); const ms = Object.fromEntries((m.milestones || []).map(x => [x.stage, x])); const col = (st, f) => ms[st] ? (ms[st][f] || '') : '';
      return { 'Reference': m.reference || '', 'Mode': m.mode, 'Size': m.size_ft || '', 'Carrier': m.carrier || '', 'Vessel / Flight': m.vessel || '', 'Stage': m.stage, 'Confidence': m.confidence || '', 'Planned FC': m.planned_fc || '', 'Planned Basis': m.planned_basis, 'Current FC': m.current_fc || '', 'Actual FC': m.actual_fc || '', 'Lines On It': on.length, 'Units On It': sum(on, i => i.planned_units),
        'Packing List Planned': col('packing_list_ready', 'planned_at'), 'Packing List Actual': col('packing_list_ready', 'actual_at'), 'Origin Cleared Planned': col('origin_cleared', 'planned_at'), 'Origin Cleared Actual': col('origin_cleared', 'actual_at'), 'Departed Planned': col('departed', 'planned_at'), 'Departed Actual': col('departed', 'actual_at'), 'Arrived Planned': col('arrived', 'planned_at'), 'Arrived Actual': col('arrived', 'actual_at'), 'Dest Cleared Planned': col('dest_cleared', 'planned_at'), 'Dest Cleared Actual': col('dest_cleared', 'actual_at'), 'FC Receipt Planned': col('fc_receipt', 'planned_at'), 'FC Receipt Actual': col('fc_receipt', 'actual_at') }; }).sort((a, b) => b['Units On It'] - a['Units On It']));
    const basis = wb.addWorksheet('Basis'); basis.columns = [{ width: 110 }];
    [`Products — ${data.client} — plan weeks ${data.from} to ${data.to} (${data.weeks.length} week${data.weeks.length === 1 ? '' : 's'}), generated ${new Date().toISOString().slice(0, 16).replace('T', ' ')} UTC`, '',
      'Each line is one PO x SKU of the weekly plan, judged against the planned FC receipt date of the consignment carrying its lane (supplier / ticket / mode).',
      'Planned FC = the FC date first promised once the carrier transit was confirmed (basis "baseline"); before that, the rule-planned date (basis "rule").',
      'Current FC = what the movement now expects; Actual FC = the confirmed FC receipt. Delayed = current after planned; Delivered late = actual after planned.',
      'Not booked = no consignment on the lane yet. Untracked = plan week before the consignment cut-over (' + data.cutover_week + '); no movement model to read.',
      'Category is read off the department and description with keyword rules; Product is the style code uploaded with the plan, else description + colour.',
      data.weeks_no_plan.length ? 'Weeks with no plan uploaded (excluded): ' + data.weeks_no_plan.join(', ') : 'Every week in the range has a plan.'].forEach(t => basis.addRow([t]));
    return Buffer.from(await wb.xlsx.writeBuffer());
  }

  // ── the e-mail summary: the same view, in a mail a buyer can read on a phone, workbook attached ──
  function emailHtml(data, opts, esc) {
    const o = opts || {}; const s = data.summary; const money = (n) => Number(n || 0).toLocaleString();
    const late = data.items.filter(i => i.days_late > 0).sort((a, b) => (b.days_late || 0) - (a.days_late || 0) || b.planned_units - a.planned_units);
    const byProd = new Map(); for (const i of late) { const k = i.brand + '|' + i.product_key; if (!byProd.has(k)) byProd.set(k, { p: i, units: 0, days: 0 }); const g = byProd.get(k); g.units += i.planned_units; g.days = Math.max(g.days, i.days_late || 0); }
    const prods = [...byProd.values()].slice(0, 25);
    const soon = data.items.filter(i => !i.actual_fc && i.current_fc && i.current_fc >= data.today && (new Date(i.current_fc + 'T00:00:00Z') - new Date(data.today + 'T00:00:00Z')) / 86400000 <= 7);
    const dl = s.delayed.units + s.delivered_late.units;
    const tile = (k, v, sub, c) => `<td style="padding:0 6px 10px 0;width:33%"><div style="background:#F5F5F7;border-left:3px solid ${c};border-radius:8px;padding:10px 12px"><div style="font-size:10px;letter-spacing:.08em;text-transform:uppercase;color:#6E6E73;font-weight:600">${k}</div><div style="font-size:20px;font-weight:700;color:#1C1C1E">${v}</div><div style="font-size:11px;color:#8E8E93">${sub}</div></div></td>`;
    const filt = [o.category ? CAT_LABEL[o.category] || o.category : null, o.brand, o.supplier, o.status ? STATUS_LABEL[o.status] || o.status : null, o.q ? '"' + o.q + '"' : null].filter(Boolean);
    return `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;background:#F5F5F7;padding:24px"><div style="max-width:640px;margin:0 auto;background:#fff;border-radius:14px;padding:22px 24px;border:.5px solid rgba(0,0,0,.08)">
      <div style="font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:#6E6E73;font-weight:600">Pinpoint · Products</div>
      <h2 style="margin:6px 0 2px;font-size:19px;color:#1C1C1E">What is landing, and when</h2>
      <div style="font-size:12px;color:#6E6E73;margin-bottom:14px">Plan weeks ${esc(data.from)} to ${esc(data.to)}${filt.length ? ' · ' + esc(filt.join(' · ')) : ''} · judged against the FC date first promised for each movement</div>
      ${o.note ? `<div style="font-size:13px;color:#1C1C1E;background:#FFF8E6;border-radius:8px;padding:10px 12px;margin-bottom:14px;white-space:pre-wrap">${esc(o.note)}</div>` : ''}
      <table style="width:100%;border-collapse:collapse"><tr>${tile('Planned units', money(data.total_units), `${money(data.total_lines)} PO × SKU lines`, '#1C1C1E')}${tile('On time', s.on_time_units_pct == null ? '—' : s.on_time_units_pct + '%', 'of judged units', s.on_time_units_pct >= 90 ? '#C8F902' : s.on_time_units_pct >= 75 ? '#F5BD25' : '#E24B4A')}${tile('Delayed', money(dl), `${money(s.delivered_late.units)} already landed late`, '#E24B4A')}</tr>
      <tr>${tile('Days late', s.days_late_median == null ? '—' : s.days_late_median, `median · worst ${s.days_late_max == null ? '—' : s.days_late_max + ' days'}`, '#F5BD25')}${tile('Delivered', money(s.delivered.units), `${money(s.delivered.lines)} lines at the FC`, '#3A3A3C')}${tile('Not booked', money(s.not_booked.units), `${money(s.not_booked.lines)} lines, no movement yet`, '#D9D9D6')}</tr></table>
      <h3 style="font-size:13px;margin:10px 0 6px;color:#1C1C1E">Behind the promise${prods.length ? ` <span style="font-weight:400;color:#8E8E93">· worst first${byProd.size > prods.length ? `, ${prods.length} of ${byProd.size}` : ''}</span>` : ''}</h3>
      ${prods.length ? `<table style="width:100%;border-collapse:collapse;font-size:12px">${prods.map(g => `<tr><td style="padding:5px 0;border-bottom:.5px solid rgba(0,0,0,.06)"><b>${esc(g.p.description || g.p.product_key)}</b><div style="color:#6E6E73;font-size:11px">${esc([g.p.brand, CAT_LABEL[g.p.category] || g.p.category, g.p.supplier].filter(Boolean).join(' · '))}${g.p.movement && g.p.movement.reference ? ' · ' + esc(g.p.movement.reference) : ''}</div></td><td style="padding:5px 0;text-align:right;white-space:nowrap;border-bottom:.5px solid rgba(0,0,0,.06)">${money(g.units)} u<br><span style="color:#B3122F;font-weight:600">+${g.days}d</span> · ${g.p.actual_fc ? 'landed ' + esc(g.p.actual_fc) : 'now ' + esc(g.p.current_fc || '—')}</td></tr>`).join('')}</table>` : `<div style="font-size:12.5px;color:#4A6A00">Nothing is behind the promise in this view.</div>`}
      <h3 style="font-size:13px;margin:16px 0 6px;color:#1C1C1E">Next 7 days</h3><div style="font-size:12.5px;color:#1C1C1E">${money(soon.reduce((a, i) => a + i.planned_units, 0))} units land across ${new Set(soon.map(i => i.product_key)).size} products${soon.some(i => i.days_late > 0) ? `, <b style="color:#B3122F">${money(soon.filter(i => i.days_late > 0).reduce((a, i) => a + i.planned_units, 0))}</b> of them late` : ''}.</div>
      <div style="margin-top:18px;font-size:11px;color:#AEAEB2">The workbook attached carries every line, product, brand, category and movement behind these figures. Sent from Pinpoint by a signed-in user; reply to them, not to this address.</div></div></div>`;
  }

  return { collect, workbook, emailHtml, _internal: { judge, laneKey, modeOf, categoryOf, productKey } };
};
