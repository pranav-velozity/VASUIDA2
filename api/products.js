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

   Client-agnostic by construction: any client with plan rows and consignments gets the same
   page. A client whose "plan" is a booking (door-to-door, no VAS) feeds the same shape once
   bookings carry lines. Read-only; nothing here writes. */
'use strict';

module.exports = function ({ db, consignments }) {
  const { shape, CUTOVER_WEEK } = consignments;   // consignment_routes._internals
  const str = (v) => (v === null || v === undefined) ? '' : String(v);
  const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n : 0; };
  const addDays = (ymd, n) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
  const mondayOf = (ymd) => { const d = new Date(String(ymd) + 'T00:00:00Z'); if (isNaN(d.getTime())) return null; d.setUTCDate(d.getUTCDate() - ((d.getUTCDay() + 6) % 7)); return d.toISOString().slice(0, 10); };
  const dayDiff = (a, b) => Math.round((new Date(b + 'T00:00:00Z') - new Date(a + 'T00:00:00Z')) / 86400000);
  const J = (s, f) => { try { const v = JSON.parse(s); return v == null ? f : v; } catch (_) { return f; } };
  const hasCol = (t, c) => { try { return db.prepare(`PRAGMA table_info(${t})`).all().some(x => x.name === c); } catch (_) { return false; } };
  // The Week Hub's lane key, exactly as consignment_routes builds it from a plan row.
  const modeOf = (v) => { const s = str(v).trim(); if (!s) return 'Sea'; const l = s.toLowerCase(); if (l.includes('sea') || l.includes('ocean')) return 'Sea'; if (l.includes('air')) return 'Air'; return s.charAt(0).toUpperCase() + s.slice(1); };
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
      const mv = { consignment_uid: c.consignment_uid, reference: c.reference || null, mode: c.mode, carrier: c.carrier || null, vessel: c.vessel || null,
        planned_fc: planned, planned_basis: c.baseline_fc_at ? 'baseline' : 'rule', current_fc: actual || sh.eta_fc || null, actual_fc: actual, confidence: sh.confidence ? sh.confidence.level : null, status: c.status };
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
          supplier: str(p.supplier_name).trim() || '(not stated)', ticket: str(p.zendesk_ticket).trim(), freight: modeOf(p.freight_type ?? p.freight), lane_key: lk,
          planned_units: num(p.target_qty), applied_units: applied.get(k) || 0, due_date: str(p.due_date).slice(0, 10) || null,
          planned_fc: mv ? mv.planned_fc : null, planned_basis: mv ? mv.planned_basis : null, current_fc: mv ? mv.current_fc : null, actual_fc: mv ? mv.actual_fc : null,
          days_late: j.days_late, status: j.status, delivered_late: j.status === 'delivered' ? !!j.late : null,
          movement: mv ? { consignment_uid: mv.consignment_uid, reference: mv.reference, mode: mv.mode, carrier: mv.carrier, vessel: mv.vessel, confidence: mv.confidence } : null });
      }
    }
    // filters
    const q = str(opts && opts.q).trim().toLowerCase(), st = str(opts && opts.status).trim();
    let out = items;
    if (st) out = out.filter(i => st === 'delayed' ? (i.status === 'delayed' || (i.status === 'delivered' && i.delivered_late)) : i.status === st);
    if (opts && opts.supplier) out = out.filter(i => i.supplier === opts.supplier);
    if (opts && opts.brand) out = out.filter(i => i.brand === opts.brand);
    if (opts && opts.department) out = out.filter(i => i.department === opts.department);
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
    const options = { suppliers: [...new Set(items.map(i => i.supplier))].sort(), brands: [...new Set(items.map(i => i.brand))].sort(), departments: [...new Set(items.map(i => i.department))].sort() };
    return { client, from, to, weeks, weeks_no_plan: weeksNoPlan, cutover_week: CUTOVER_WEEK, today, summary: bucket(items), total_lines: items.length, total_units: sum(items, i => i.planned_units), items: out, groups, options };
  }

  return { collect, _internal: { judge, laneKey, modeOf } };
};
