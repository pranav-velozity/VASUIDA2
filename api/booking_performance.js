/* ── VelOzity Pinpoint — Performance for bookings clients (Reports & Insights → Performance) ──
   The twelve-month view the dashboard's four-week Trends cannot give: what was measured, month by
   month, from the bookings' own stages — nothing modelled.
     · delivered   — on time in full by month: delivered on or before the need-by date, units and
                     bookings; every miss listed with the reason read from its stages
     · suppliers   — the scorecard: pickups, on the goods-ready day, slip, documents, grade A–D and
                     the trend (last 3 months vs the 3 before)
     · lanes       — by origin → destination · mode: bookings, median door-to-door days against the
                     lane promise (transit + the dated plan's rhythm), on time %, container fill
     · months      — the series behind the charts: otif %, door-to-door median, fill %, pickup on
                     the day %, units delivered
   GET /bookings/performance?months=12  (&to=YYYY-MM-DD). Client-visible: no cost, margin, partner. */
'use strict';
module.exports = function ({ db, load, datedPlan, linkedConsignments, track, pickedUp, pickupRows, utilisation, dayDiff, today, TYPE_LABEL }) {
  const ym = (d) => d ? String(d).slice(0, 7) : null;
  const med = (xs) => { if (!xs.length) return null; const s = xs.slice().sort((a, b) => a - b); const m = Math.floor(s.length / 2); return s.length % 2 ? s[m] : Math.round((s[m - 1] + s[m]) / 2 * 10) / 10; };
  const avg = (xs) => xs.length ? Math.round(xs.reduce((a, x) => a + x, 0) / xs.length * 10) / 10 : null;
  const pct = (n, d) => d ? Math.round(n / d * 100) : null;
  const addMonths = (ymd, n) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCMonth(d.getUTCMonth() + n); return d.toISOString().slice(0, 10); };
  const MONTH = (m) => { const d = new Date(m + '-01T00:00:00Z'); return d.toLocaleDateString('en-AU', { month: 'short', year: '2-digit', timeZone: 'UTC' }); };

  // why a delivered booking missed: read from the stages, worst first
  function whyLate(stages, cons) {
    const S = Object.fromEntries(stages.map(s => [s.key, s])); const slip = (k) => S[k] && S[k].actual && S[k].planned ? dayDiff(S[k].planned, S[k].actual) : 0;
    const held = (cons || []).some(c => c.health && c.health.held) || (cons || []).some(c => (c.holds || []).length);
    const reasons = [];
    if (slip('pickup') > 1) reasons.push(['supplier', `collected ${slip('pickup')} d after goods-ready`, slip('pickup')]);
    if (slip('depart') - Math.max(0, slip('pickup')) > 1) reasons.push(['carrier', `sailed ${slip('depart')} d late`, slip('depart') - Math.max(0, slip('pickup'))]);
    if (slip('arrive') - Math.max(0, slip('depart')) > 1) reasons.push(['carrier', `arrived ${slip('arrive')} d behind the sailing`, slip('arrive') - Math.max(0, slip('depart'))]);
    if (held || slip('cleared') - Math.max(0, slip('arrive')) > 1) reasons.push(['clearance', held ? 'held at the terminal' : `cleared ${slip('cleared')} d late`, slip('cleared') - Math.max(0, slip('arrive'))]);
    if (slip('delivered') - Math.max(0, slip('cleared')) > 1) reasons.push(['delivery', `delivered ${slip('delivered')} d after clearance`, slip('delivered') - Math.max(0, slip('cleared'))]);
    reasons.sort((a, b) => b[2] - a[2]);
    return reasons.length ? { kind: reasons[0][0], text: reasons.map(r => r[1]).join(' · ') } : { kind: 'plan', text: 'the plan itself missed the need-by date' };
  }

  function build(client, q) {
    const t = today(); const to = /^\d{4}-\d{2}-\d{2}$/.test(String(q.to || '')) ? q.to : t; const n = Math.max(3, Math.min(24, Number(q.months) || 12)); const from = addMonths(to.slice(0, 7) + '-01', -(n - 1));
    const months = []; for (let i = 0; i < n; i++) months.push(addMonths(from, i).slice(0, 7));
    const ids = db.prepare(`SELECT id FROM booking WHERE client_id = ? AND status = 'confirmed'`).all(client).map(r => r.id);
    const delivered = [], misses = [], lanes = {}; const byMonth = Object.fromEntries(months.map(m => [m, { month: m, label: MONTH(m), delivered_bookings: 0, delivered_units: 0, on_time_bookings: 0, on_time_units: 0, d2d: [], fill: [], departed: 0 }]));
    for (const id of ids) {
      const b = load(client, id); const plan = datedPlan(b); const cons = linkedConsignments(client, b); b._picked = pickedUp(client, b); const tr = track(b, plan, cons);
      const dl = tr.stages[5].actual; const dep = tr.stages[2].actual; const laneKey = `${b.origin_port || (plan.origin && plan.origin.code) || '?'}>${b.dest_port || (plan.dest && plan.dest.code) || '?'}|${b.mode}`;
      const L = lanes[laneKey] || (lanes[laneKey] = { key: laneKey, origin: plan.origin && plan.origin.name || b.origin_port, origin_code: b.origin_port || (plan.origin && plan.origin.code), dest: plan.dest && plan.dest.name || b.dest_port, dest_code: b.dest_port || (plan.dest && plan.dest.code), mode: b.mode, promise_days: plan.transit_days != null && (plan.stages || []).length ? dayDiff((plan.stages || [])[0].date, (plan.stages || []).slice(-1)[0].date) : null, transit_days: plan.transit_days, bookings: 0, delivered: 0, on_time: 0, d2d: [], fill: [], units: 0, late_days: [] });
      L.bookings++; L.units += b.units || 0;
      let fill = null; if (b.mode === 'Sea' && b.load_type !== 'LCL') { try { const u = utilisation(b); if (u && u.fill_pct != null) fill = Math.min(100, u.fill_pct); } catch (_) {} }
      if (dep && ym(dep) in byMonth) { byMonth[ym(dep)].departed++; if (fill != null) byMonth[ym(dep)].fill.push(fill); }
      if (fill != null) L.fill.push(fill);
      if (!dl) continue; const m = ym(dl); const onTime = !b.need_by_date || dl <= b.need_by_date; let d2d = tr.stages[0].actual ? dayDiff(tr.stages[0].actual, dl) : null; if (d2d != null && d2d < 0) d2d = null; /* a pickup recorded after delivery is a data error, not a negative transit */ const late = b.need_by_date && dl > b.need_by_date ? dayDiff(b.need_by_date, dl) : 0;
      L.delivered++; if (onTime) L.on_time++; if (d2d != null) L.d2d.push(d2d); if (late) L.late_days.push(late);
      if (!(m in byMonth)) continue; const M = byMonth[m]; M.delivered_bookings++; M.delivered_units += b.units || 0; if (onTime) { M.on_time_bookings++; M.on_time_units += b.units || 0; } if (d2d != null) M.d2d.push(d2d);
      const row = { id: b.id, ref: b.ref, month: m, delivered: dl, need_by: b.need_by_date, late_days: late, units: b.units || 0, mode: b.mode, lane: laneKey, suppliers: (b.pickups || []).map(p => p.address && (p.address.name || p.address.company)).filter(Boolean), d2d, products: (b.lines || []).map(l => l.description || l.sku_code || l.po_number).filter(Boolean).slice(0, 3) };
      delivered.push(row); if (!onTime) misses.push({ ...row, why: whyLate(tr.stages, cons) });
    }
    // suppliers: from the pickups across the window, with a trend
    const pr = pickupRows(client).filter(p => p.booking_status === 'confirmed' && p.collected_at && p.collected_at >= from && p.collected_at <= to);
    const cut = addMonths(to.slice(0, 7) + '-01', -2); const sup = {};
    for (const p of pr) { const s = sup[p.supplier] || (sup[p.supplier] = { supplier: p.supplier, city: p.city, country: p.country, pickups: 0, on_the_day: 0, slips: [], units: 0, docs_sets: 0, docs_complete: 0, recent: { n: 0, on: 0 }, before: { n: 0, on: 0 }, bookings: new Set() });
      const on = (p.days_vs_ready || 0) <= 0; s.pickups++; if (on) s.on_the_day++; else s.slips.push(p.days_vs_ready); s.units += p.units || 0; s.bookings.add(p.ref); if (p.documents && p.documents.required) { s.docs_sets++; if (p.documents.complete) s.docs_complete++; }
      const bucket = p.collected_at >= cut ? s.recent : s.before; bucket.n++; if (on) bucket.on++; }
    const grade = (r) => r >= .9 ? 'A' : r >= .7 ? 'B' : r >= .5 ? 'C' : 'D';
    const suppliers = Object.values(sup).map(s => { const r = s.on_the_day / s.pickups; const rc = s.recent.n ? s.recent.on / s.recent.n : null, rb = s.before.n ? s.before.on / s.before.n : null;
      return { supplier: s.supplier, city: s.city, country: s.country, bookings: s.bookings.size, pickups: s.pickups, on_the_day: s.on_the_day, on_the_day_pct: Math.round(r * 100), avg_slip_days: avg(s.slips) || 0, worst_slip_days: s.slips.length ? Math.max(...s.slips) : 0, units: s.units, documents_complete_pct: s.docs_sets ? pct(s.docs_complete, s.docs_sets) : null, grade: grade(r), trend: rc != null && rb != null ? (rc - rb > .1 ? 'up' : rb - rc > .1 ? 'down' : 'flat') : null, recent_pct: rc == null ? null : Math.round(rc * 100), before_pct: rb == null ? null : Math.round(rb * 100) }; })
      .sort((a, b) => a.on_the_day_pct - b.on_the_day_pct || b.pickups - a.pickups);
    // pickups by month for the series
    const pkByMonth = {}; for (const p of pr) { const m = ym(p.collected_at); const x = pkByMonth[m] || (pkByMonth[m] = { n: 0, on: 0 }); x.n++; if ((p.days_vs_ready || 0) <= 0) x.on++; }
    const series = months.map(m => { const M = byMonth[m]; const pk = pkByMonth[m] || { n: 0, on: 0 }; return { month: m, label: M.label, otif_pct: pct(M.on_time_units, M.delivered_units), otif_bookings_pct: pct(M.on_time_bookings, M.delivered_bookings), delivered_bookings: M.delivered_bookings, delivered_units: M.delivered_units, d2d_median: med(M.d2d), fill_avg: avg(M.fill), departed: M.departed, pickups: pk.n, pickup_on_day_pct: pct(pk.on, pk.n) }; });
    const laneRows = Object.values(lanes).map(L => ({ key: L.key, origin: L.origin, origin_code: L.origin_code, dest: L.dest, dest_code: L.dest_code, mode: L.mode, bookings: L.bookings, delivered: L.delivered, on_time_pct: pct(L.on_time, L.delivered), d2d_median: med(L.d2d), promise_days: L.promise_days, transit_days: L.transit_days, vs_promise: med(L.d2d) != null && L.promise_days != null ? Math.round((med(L.d2d) - L.promise_days) * 10) / 10 : null, fill_avg: avg(L.fill), units: L.units, avg_late_days: avg(L.late_days) })).sort((a, b) => b.bookings - a.bookings);
    const dU = delivered.reduce((a, r) => a + r.units, 0), oU = delivered.filter(r => !r.late_days).reduce((a, r) => a + r.units, 0);
    const summary = { from, to, months: n, delivered_bookings: delivered.length, delivered_units: dU, otif_pct: pct(oU, dU), misses: misses.length, d2d_median: med(delivered.map(r => r.d2d).filter(x => x != null)), fill_avg: avg(laneRows.flatMap(l => l.fill_avg != null ? [l.fill_avg] : [])), pickups: pr.length, pickup_on_day_pct: pct(pr.filter(p => (p.days_vs_ready || 0) <= 0).length, pr.length), suppliers: suppliers.length, lanes: laneRows.length,
      miss_reasons: ['supplier', 'carrier', 'clearance', 'delivery', 'plan'].map(k => ({ kind: k, n: misses.filter(m => m.why.kind === k).length, units: misses.filter(m => m.why.kind === k).reduce((a, m) => a + m.units, 0) })).filter(x => x.n) };
    return { today: t, summary, series, misses: misses.sort((a, b) => b.delivered.localeCompare(a.delivered)), suppliers, lanes: laneRows };
  }
  function mount(router, authenticateRequest, requireBookings, auditLog, curClient, log) {
    router.get('/performance', authenticateRequest, requireBookings, auditLog('view_performance'), (req, res) => { try { res.json(build(curClient(), req.query || {})); } catch (e) { (log || console).error('[bookings] performance', e); res.status(500).json({ error: String(e.message || e) }); } });
  }
  return { build, mount };
};
