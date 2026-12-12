/* ── VelOzity Pinpoint — Simulator engine (multi-lot, real sailings) ──
   One simulation = one or more LOTS (a week of goods out of one origin port, or anything the person
   types: units, optionally CBM and kg, a window of earliest/latest arrival at the FC). The engine turns
   each lot into a dated plan on the published sailing schedule for the lane, and names the risks a
   planner would notice. Deterministic: same inputs, same plan.

   Per lot
     handover   = the week's Monday (ex-factory) + the handover rhythm (e.g. Wed 42% / Fri 58%, measured
                  per supplier when the signals layer has it) — "handover" means VAS is done and the
                  goods are ready to go into a container
     containers = the most of: units ÷ achieved fill (from Transit Movements), CBM ÷ usable CBM,
                  kg ÷ payload — the plan says which one bound
     sailing    = the first published sailing whose cut-off the handover makes (book), and the last one
                  that still lands by the latest date (backup). No schedule on the lane → the lane's
                  weekly rhythm from the rules, flagged.
     landing    = ETA + arrival→cleared + cleared→FC (lane rules) + measured slip; P50 and P90 carried
                  separately; the chance of making the latest date treats the FC day as normal.
     air        = three ways to use air, each priced from history when there is any: fly everything;
                  fill whole containers and fly the remainder; fly only the part that misses by sea.
   Risks: late, zero slack, concentration on a vessel, blank sailings in the window, no schedule
   coverage, stale schedule, and a slip test on the booked vessel.

   Cost and margin never enter here. Prices are indicative client prices from history, labelled so. */
'use strict';

const ymd = (d) => d.toISOString().slice(0, 10);
const addDays = (s, n) => { const d = new Date(String(s).slice(0, 10) + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + Math.round(n)); return ymd(d); };
const daysBetween = (a, b) => Math.round((new Date(String(b).slice(0, 10) + 'T00:00:00Z') - new Date(String(a).slice(0, 10) + 'T00:00:00Z')) / 86400000);
const mondayOf = (s) => { const d = new Date(String(s).slice(0, 10) + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() - ((d.getUTCDay() + 6) % 7)); return ymd(d); };
const isoWeek = (s) => { const d = new Date(String(s).slice(0, 10) + 'T00:00:00Z'); const x = new Date(d); x.setUTCDate(x.getUTCDate() - ((x.getUTCDay() + 6) % 7) + 3); const f = new Date(Date.UTC(x.getUTCFullYear(), 0, 4)); const w = 1 + Math.round(((x - f) / 86400000 - 3 + ((f.getUTCDay() + 6) % 7)) / 7); return { year: x.getUTCFullYear(), week: w, label: `WK${String(w).padStart(2, '0')}` }; };
const r1 = (n) => Math.round(Number(n) * 10) / 10, r2 = (n) => Math.round(Number(n) * 100) / 100;
const erf = (x) => { const t = 1 / (1 + 0.3275911 * Math.abs(x)); const y = 1 - (((((1.061405429 * t - 1.453152027) * t) + 1.421413741) * t - 0.284496736) * t + 0.254829592) * t * Math.exp(-x * x); return x >= 0 ? y : -y; };
const Phi = (z) => 0.5 * (1 + erf(z / Math.SQRT2));
const dmy = (s) => { if (!s) return '—'; const d = new Date(String(s).slice(0, 10) + 'T00:00:00Z'); return d.toLocaleDateString('en-AU', { day: 'numeric', month: 'short', timeZone: 'UTC' }); };
const DAY = ['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'];

// Default factors — every one of them is overridden by what Pinpoint knows about the client (routes fill them in)
// and by what the person types. Each carries a `source` so the screen can show assumed vs stated.
const DEFAULTS = {
  fill_units: 17500, cap_cbm: 68, payload_kg: 26000, cbm_per_unit: 0.0024, kg_per_unit: 0.26,
  handover: [{ day: 2, share: 42 }, { day: 4, share: 58 }],   // Wed / Fri, late suppliers skew to Friday
  cutoff_days: 3,          // a sailing is feasible when its ETD is at least this many days after handover (used when the sailing has no cut-off date)
  arr_to_cleared: 2, cleared_to_fc: 4, sea_transit: 20,
  air_ready_to_flight: 2, air_transit: 2, air_arr_to_fc: 2,
  mix_threshold: 0.5,      // a last container under this fill is worth flying instead
  stale_days: 14,
};

function synthSailings(from, to, rhythmDay, transit, cutoffDays) {
  // No schedule on the lane: one sailing a week on the lane's departure day, quoted transit. Flagged on every lot that uses them.
  const out = []; let d = addDays(mondayOf(from), rhythmDay); while (d < from) d = addDays(d, 7);
  for (let i = 0; i < 40 && d <= to; i++) { out.push({ id: 'rhythm:' + d, carrier: null, vessel: 'Weekly sailing', voyage: null, etd: d, eta: addDays(d, transit), cutoff: addDays(d, -cutoffDays), blank: 0, transit_days: transit, synthetic: true }); d = addDays(d, 7); }
  return out;
}

function simulate(input) {
  const { lots: lotsIn, factors: fIn, sailings: sailIn, signals, pricing, today, changes, schedule_as_of } = input;
  const F = Object.assign({}, DEFAULTS, fIn || {}); const now = today || ymd(new Date());
  const sig = signals || { suppliers: new Map(), lane: null, air_lane: null };
  const ch = changes || {}; const lotCh = ch.lots || {}; if (ch.factors) Object.assign(F, ch.factors);
  const assumptions = [];
  const sup = (name) => { if (!name || !sig.suppliers) return null; const k = String(name).trim().toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim(); return sig.suppliers.get ? sig.suppliers.get(k) || null : null; };
  const laneSlip = (stage, q) => { const l = sig.lane; const s = l && l.stage && l.stage[stage]; const v = s ? (q === 90 ? s.slip_p90 : s.slip_p50) : null; return v == null ? 0 : Math.max(0, Number(v)); };
  const transitExtra = (q) => { const l = sig.lane; if (!l || l.transit_p50 == null) return 0; return q === 90 && l.transit_p90 != null ? Math.max(0, Number(l.transit_p90) - Number(l.transit_p50)) : 0; };
  const landFromEta = (eta, q) => addDays(eta, F.arr_to_cleared + laneSlip('dest_cleared', q) + F.cleared_to_fc + laneSlip('fc_receipt', q) + transitExtra(q));
  const airLand = (ready, q) => { const l = sig.air_lane; const tr = l && l.transit_p50 != null ? (q === 90 && l.transit_p90 != null ? Number(l.transit_p90) : Number(l.transit_p50)) : F.air_transit; return { flight: addDays(ready, F.air_ready_to_flight), land: addDays(ready, F.air_ready_to_flight + tr + F.air_arr_to_fc + (q === 90 ? 1 : 0)) }; };
  const prob = (land50, land90, target) => { if (!target || !land50) return null; const mu = 0, sg = Math.max(0.75, (daysBetween(land50, land90 || land50)) / 1.2816); return Math.round(Phi((daysBetween(land50, target) - mu) / sg) * 100); };

  // Lots, normalised; a lot's own overrides (scenario changes) applied.
  const lots = (lotsIn || []).map((l, i) => {
    const c = lotCh[l.id] || {}; const ws = mondayOf(l.week_start || l.ex_factory || now); const wk = isoWeek(ws);
    const units = Math.max(0, Math.round(Number(c.units != null ? c.units : l.units) || 0));
    const cbm = c.cbm != null ? Number(c.cbm) : (l.cbm != null && l.cbm !== '' ? Number(l.cbm) : null), kg = c.kg != null ? Number(c.kg) : (l.kg != null && l.kg !== '' ? Number(l.kg) : null);
    const handover = Array.isArray(c.handover) && c.handover.length ? c.handover : (Array.isArray(l.handover) && l.handover.length ? l.handover : F.handover);
    return { id: l.id || ('lot' + (i + 1)), label: l.label || `${wk.label} ${wk.year}`, week_start: ws, wk, origin_port: l.origin_port || F.origin_port || null, units, cbm, kg,
      earliest: c.earliest || l.earliest || null, latest: c.latest || l.latest || null, supplier: l.supplier || null, pos: l.pos || null, handover, mode: c.mode || l.mode || 'sea', air_units: c.air_units != null ? Number(c.air_units) : (l.air_units != null ? Number(l.air_units) : null), force_sailing: c.sailing_id || null, changed: Object.keys(c).length > 0 };
  }).filter(l => l.units > 0).sort((a, b) => a.week_start < b.week_start ? -1 : a.week_start > b.week_start ? 1 : 0);
  if (!lots.length) return { lots: [], totals: { containers: 0 }, risks: [], suggestions: [], sailings_used: [], assumptions: ['No units to plan.'], computed_at: new Date().toISOString() };

  // Sailings for the lane; synthetic weekly ones when the schedule does not cover the span.
  const spanFrom = lots.map(l => l.week_start).sort()[0], spanTo = addDays(lots.map(l => l.latest || addDays(l.week_start, 60)).sort().slice(-1)[0], 21);
  let sailings = (sailIn || []).map(s => ({ ...s, blank: s.blank ? 1 : 0, cutoff: s.cutoff || null, transit_days: s.transit_days != null ? Number(s.transit_days) : (s.etd && s.eta ? daysBetween(s.etd, s.eta) : F.sea_transit) })).filter(s => s.etd && s.eta).sort((a, b) => a.etd < b.etd ? -1 : 1);
  const covered = sailings.length ? { from: sailings[0].etd, to: sailings[sailings.length - 1].etd } : null;
  const laneTransit = sig.lane && sig.lane.transit_p50 != null ? Number(sig.lane.transit_p50) : F.sea_transit;
  const synth = [];
  if (!sailings.length) { synth.push(...synthSailings(spanFrom, spanTo, F.rhythm_day != null ? F.rhythm_day : 4, laneTransit, F.cutoff_days)); assumptions.push(`No sailing schedule is published for this lane — the plan uses one sailing a week (${DAY[F.rhythm_day != null ? F.rhythm_day : 4]}) with ${laneTransit} days port to port${sig.lane ? ' from measured history' : ' from the lane rules'}.`); }
  else { if (covered.from > addDays(spanFrom, 7)) synth.push(...synthSailings(spanFrom, addDays(covered.from, -1), F.rhythm_day != null ? F.rhythm_day : 4, laneTransit, F.cutoff_days)); if (covered.to < addDays(spanTo, -14)) synth.push(...synthSailings(addDays(covered.to, 1), spanTo, F.rhythm_day != null ? F.rhythm_day : 4, laneTransit, F.cutoff_days)); if (synth.length) assumptions.push(`The schedule covers ${dmy(covered.from)} – ${dmy(covered.to)}; outside it the plan assumes one sailing a week at ${laneTransit} days.`); }
  sailings = sailings.concat(synth).sort((a, b) => a.etd < b.etd ? -1 : 1);
  const feasible = (s, handover) => !s.blank && s.etd >= now && (s.cutoff ? s.cutoff >= handover : daysBetween(handover, s.etd) >= F.cutoff_days);

  // Pricing, indicative: per 40' container and per chargeable kg, from the client's history (routes supply; null = unpriced)
  const P = pricing || {}; const priceSea = (n) => P.sea_per_container != null ? r2(n * P.sea_per_container) : null; const kgOf = (units, cbm) => Math.max(units * (cbm != null ? (cbm / Math.max(1, units)) * 166.67 : F.cbm_per_unit * 166.67), units * F.kg_per_unit);
  const priceAir = (units) => P.air_per_kg != null ? r2(kgOf(units) * P.air_per_kg) : null;
  const sum = (a, b) => (a == null || b == null ? null : r2(a + b));

  const used = new Map();   // sailing id → { sailing, containers, lots:[] }
  const book = (s, lot, n, units) => { if (!s) return; const e = used.get(s.id) || { sailing: s, containers: 0, units: 0, lots: [] }; e.containers += n; e.units += units; e.lots.push(lot.label + (n ? ` · ${n} ctr` : '')); used.set(s.id, e); };

  const outLots = lots.map(lot => {
    const cbm = lot.cbm != null ? lot.cbm : r1(lot.units * F.cbm_per_unit), kg = lot.kg != null ? lot.kg : Math.round(lot.units * F.kg_per_unit);
    const byUnits = Math.ceil(lot.units / F.fill_units), byCbm = Math.ceil(cbm / F.cap_cbm), byKg = Math.ceil(kg / F.payload_kg);
    const containers = Math.max(1, byUnits, byCbm, byKg); const bound = containers === byUnits ? 'units' : containers === byCbm ? 'volume' : 'weight';
    const perCtrUnits = bound === 'units' ? F.fill_units : bound === 'volume' ? Math.floor(F.cap_cbm / (cbm / lot.units)) : Math.floor(F.payload_kg / (kg / lot.units));
    const lastFill = Math.round((lot.units - (containers - 1) * perCtrUnits) / perCtrUnits * 100);
    // handover sub-lots: the week's rhythm, skewed by the supplier's measured lateness when there is one
    const s = sup(lot.supplier); const late50 = s && s.ready_late_p50 != null ? Math.max(0, Number(s.ready_late_p50)) : 0, late90 = s && s.ready_late_p90 != null ? Math.max(late50, Number(s.ready_late_p90)) : late50;
    const shares = lot.handover.map(h => ({ day: Number(h.day), share: Number(h.share) })).filter(h => h.share > 0); const tot = shares.reduce((a, h) => a + h.share, 0) || 1;
    let left = lot.units; const subs = shares.map((h, i) => { const u = i === shares.length - 1 ? left : Math.round(lot.units * h.share / tot); left -= u; return { day: h.day, label: DAY[h.day % 7], share: Math.round(h.share / tot * 100), units: u, handover: addDays(lot.week_start, h.day + late50), handover_p90: addDays(lot.week_start, h.day + late90) }; }).filter(x => x.units > 0);
    // What actually ships on each handover: only whole containers leave on the earlier handover; the part-container
    // waits for the next handover and sails with it, so the lot never uses more containers than ceil(units ÷ fill).
    let carry = 0; const ships = []; subs.forEach((sb, i) => { const avail = carry + sb.units; const last = i === subs.length - 1; const n = last ? Math.ceil(avail / perCtrUnits) : Math.floor(avail / perCtrUnits); const u = last ? avail : n * perCtrUnits; carry = avail - u; if (u > 0) ships.push({ ...sb, units: u, ready_units: sb.units, containers: Math.max(last ? 1 : 0, n) }); });
    // sea plan per shipping group
    const seaSub = ships.map(sb => {
      const n = sb.containers;
      const feas = sailings.filter(x => feasible(x, sb.handover)); const feas90 = sailings.filter(x => feasible(x, sb.handover_p90));
      const first = lot.force_sailing ? (sailings.find(x => x.id === lot.force_sailing && feasible(x, sb.handover)) || feas[0] || null) : (feas[0] || null);
      const land = first ? landFromEta(first.eta, 50) : null; const first90 = feas90[0] || null; const land90 = first90 ? landFromEta(first90.eta, 90) : null;
      const backups = feas.filter(x => x !== first && (!lot.latest || landFromEta(x.eta, 50) <= lot.latest)); const backup = backups.length ? backups[backups.length - 1] : null;
      const status = !first ? 'no_sailing' : lot.earliest && land <= lot.earliest ? 'by_earliest' : lot.latest && land <= lot.latest ? 'by_latest' : lot.latest ? 'miss' : 'planned';
      return { ...sb, containers: n, sailing: first, land, land_p90: land90, backup, backup_land: backup ? landFromEta(backup.eta, 50) : null, status, prob: prob(land, land90, lot.latest), synthetic: !!(first && first.synthetic) };
    });
    const landSea = seaSub.map(x => x.land).filter(Boolean).sort().slice(-1)[0] || null, landSea90 = seaSub.map(x => x.land_p90).filter(Boolean).sort().slice(-1)[0] || null;
    const seaCtr = seaSub.reduce((a, x) => a + x.containers, 0);
    const missUnits = seaSub.filter(x => x.status === 'miss' || x.status === 'no_sailing').reduce((a, x) => a + x.units, 0);
    const lotStatus = seaSub.some(x => x.status === 'no_sailing') ? 'no_sailing' : seaSub.some(x => x.status === 'miss') ? 'miss' : seaSub.some(x => x.status === 'by_latest') ? 'by_latest' : seaSub.every(x => x.status === 'by_earliest') ? 'by_earliest' : 'planned';
    const daysFrom = (d) => d ? daysBetween(lot.week_start, d) : null;
    // frontier points for the lot
    const points = [];
    points.push({ id: 'sea', label: `${seaCtr} × 40HQ by sea`, kind: 'sea', containers: seaCtr, air_units: 0, land: landSea, land_p90: landSea90, days: daysFrom(landSea), prob: prob(landSea, landSea90, lot.latest), status: lotStatus, price: priceSea(seaCtr), on_time_units: lot.units - missUnits });
    const bk = seaSub.map(x => x.backup).filter(Boolean); if (bk.length) { const bl = seaSub.map(x => x.backup_land || x.land).filter(Boolean).sort().slice(-1)[0]; points.push({ id: 'sea_backup', label: `${seaCtr} × 40HQ · backup sailing`, kind: 'sea_backup', containers: seaCtr, air_units: 0, land: bl, land_p90: bl ? addDays(bl, Math.max(0, daysBetween(landSea || bl, landSea90 || bl))) : null, days: daysFrom(bl), prob: prob(bl, bl, lot.latest), status: lot.latest && bl <= lot.latest ? (lot.earliest && bl <= lot.earliest ? 'by_earliest' : 'by_latest') : 'miss', price: priceSea(seaCtr), on_time_units: lot.units }); }
    const firstHand = subs[0] ? subs[0].handover : lot.week_start; const airAll = airLand(subs[subs.length - 1] ? subs[subs.length - 1].handover : firstHand, 50), airAll90 = airLand(subs[subs.length - 1] ? subs[subs.length - 1].handover_p90 : firstHand, 90);
    const airStatus = (land) => !lot.latest ? 'planned' : lot.earliest && land <= lot.earliest ? 'by_earliest' : land <= lot.latest ? 'by_latest' : 'miss';
    // fill rule: whole containers by sea, the remainder by air — only when the remainder is small
    const full = Math.floor(lot.units / perCtrUnits), rem = lot.units - full * perCtrUnits;
    if (full >= 1 && rem > 0 && rem / perCtrUnits < F.mix_threshold) { const land = seaSub[0] && seaSub[0].sailing ? landSea : null; const al = airLand(subs[subs.length - 1].handover, 50);
      const landMix = [land, al.land].filter(Boolean).sort().slice(-1)[0]; points.push({ id: 'fill_mix', label: `${full} × 40HQ full + ${rem.toLocaleString()} units by air`, kind: 'fill_mix', containers: full, air_units: rem, air_kg: Math.round(kgOf(rem)), land: landMix, land_p90: landSea90, days: daysFrom(landMix), prob: prob(landMix, landSea90, lot.latest), status: airStatus(landMix === al.land ? al.land : landMix) === 'miss' ? 'miss' : (lotStatus === 'miss' ? (full * perCtrUnits <= lot.units - missUnits ? 'by_latest' : 'miss') : lotStatus), price: sum(priceSea(full), priceAir(rem)), note: `last container would sail ${lastFill}% full` }); }
    // tail: whatever misses by sea flies
    if (missUnits > 0 && missUnits < lot.units) { const seaKeep = seaSub.filter(x => x.status !== 'miss' && x.status !== 'no_sailing'); const n = seaKeep.reduce((a, x) => a + x.containers, 0); const al = airLand(seaSub.filter(x => x.status === 'miss' || x.status === 'no_sailing').map(x => x.handover).sort().slice(-1)[0], 50);
      const landT = [seaKeep.map(x => x.land).sort().slice(-1)[0], al.land].filter(Boolean).sort().slice(-1)[0]; points.push({ id: 'tail_air', label: `${n} × 40HQ by sea + ${missUnits.toLocaleString()} units by air`, kind: 'tail_air', containers: n, air_units: missUnits, air_kg: Math.round(kgOf(missUnits)), land: landT, land_p90: landT, days: daysFrom(landT), prob: prob(landT, landT, lot.latest), status: airStatus(landT), price: sum(priceSea(n), priceAir(missUnits)) }); }
    points.push({ id: 'all_air', label: `${lot.units.toLocaleString()} units by air`, kind: 'all_air', containers: 0, air_units: lot.units, air_kg: Math.round(kgOf(lot.units)), land: airAll.land, land_p90: airAll90.land, days: daysFrom(airAll.land), prob: prob(airAll.land, airAll90.land, lot.latest), status: airStatus(airAll.land), price: priceAir(lot.units), flight: airAll.flight });
    if (lot.air_units != null && lot.air_units > 0 && lot.air_units < lot.units && !points.some(p => p.air_units === lot.air_units)) { const seaU = lot.units - lot.air_units; const n = Math.ceil(seaU / perCtrUnits); const al = airLand(subs[subs.length - 1].handover, 50); const landC = [landSea, al.land].filter(Boolean).sort().slice(-1)[0];
      points.push({ id: 'custom_mix', label: `${n} × 40HQ by sea + ${lot.air_units.toLocaleString()} units by air`, kind: 'custom_mix', containers: n, air_units: lot.air_units, air_kg: Math.round(kgOf(lot.air_units)), land: landC, land_p90: landSea90, days: daysFrom(landC), prob: prob(landC, landSea90, lot.latest), status: airStatus(landC), price: sum(priceSea(n), priceAir(lot.air_units)) }); }
    for (const p of points) p.frontier = !points.some(q => q !== p && (q.price == null ? false : (p.price == null ? false : q.price <= p.price)) && (q.days || 0) <= (p.days || 0) && (q.prob == null || p.prob == null || q.prob >= p.prob) && (q.price < p.price || q.days < p.days || (q.prob || 0) > (p.prob || 0)));
    // the chosen plan for the lot: the mode on the lot (baseline sea), or the custom air split
    const chosen = points.find(p => p.id === (lot.mode === 'sea' ? 'sea' : lot.mode)) || points.find(p => p.id === 'custom_mix') || points[0];
    // sailings used by the chosen plan
    if (chosen.kind === 'sea' || chosen.kind === 'sea_backup' || chosen.kind === 'fill_mix' || chosen.kind === 'tail_air' || chosen.kind === 'custom_mix') {
      const useBackup = chosen.kind === 'sea_backup'; let ctrLeft = chosen.containers;
      for (const sb of seaSub) { const sx = useBackup ? (sb.backup || sb.sailing) : sb.sailing; if (!sx || (chosen.kind === 'tail_air' && (sb.status === 'miss' || sb.status === 'no_sailing'))) continue; const n = Math.min(ctrLeft, sb.containers); ctrLeft -= n; if (n > 0) book(sx, lot, n, Math.min(sb.units, n * perCtrUnits)); }
    }
    const risks = [];
    if (lotStatus === 'miss' && chosen.status === 'miss') risks.push({ kind: 'late', lot: lot.label, units: missUnits, text: `${lot.label}: ${missUnits.toLocaleString()} units land after ${dmy(lot.latest)} by sea` });
    if (lotStatus === 'no_sailing') risks.push({ kind: 'no_sailing', lot: lot.label, text: `${lot.label}: no sailing after handover on the schedule` });
    if (lot.latest && chosen.land && chosen.status !== 'miss' && daysBetween(chosen.land, lot.latest) <= 1) risks.push({ kind: 'zero_slack', lot: lot.label, text: `${lot.label} lands ${dmy(chosen.land)} — ${daysBetween(chosen.land, lot.latest) === 0 ? 'its latest day' : 'one day before its latest'}` });
    if (seaSub.some(x => x.synthetic) && chosen.kind !== 'all_air') risks.push({ kind: 'no_schedule', lot: lot.label, text: `${lot.label} is planned on an assumed weekly sailing, not a published one` });
    const vessels = [...new Set(seaSub.map(x => x.sailing && x.sailing.id).filter(Boolean))];
    // slip test: the booked vessel 3 and 7 days late
    const slip = (d) => { const l = seaSub.map(x => x.sailing ? landFromEta(addDays(x.sailing.eta, d), 50) : null).filter(Boolean).sort().slice(-1)[0]; return l ? { days: d, land: l, status: !lot.latest ? 'planned' : lot.earliest && l <= lot.earliest ? 'by_earliest' : l <= lot.latest ? 'by_latest' : 'miss' } : null; };
    const slipTest = [slip(3), slip(7)].filter(Boolean);
    const explain = [];
    explain.push(`Ex-factory ${DAY[0]} ${dmy(lot.week_start)} · handover ${subs.map(x => `${x.label} ${dmy(x.handover)} (${x.units.toLocaleString()})`).join(' / ')}${late50 ? ` · ${lot.supplier} runs ${late50} d late on its history` : ''}.`);
    explain.push(`${containers} × 40HQ, ${bound}-bound at ${perCtrUnits.toLocaleString()} units a container; the last one ${lastFill}% full.`);
    for (const x of seaSub) explain.push(x.sailing ? `${x.label} lot: ${x.sailing.vessel || 'sailing'}${x.sailing.carrier ? ' (' + x.sailing.carrier + ')' : ''} ETD ${dmy(x.sailing.etd)} → ETA ${dmy(x.sailing.eta)} → in FC ${dmy(x.land)} (P50) – ${dmy(x.land_p90)} (P90)${x.backup ? ` · backup ${x.backup.vessel} ETD ${dmy(x.backup.etd)} → FC ${dmy(x.backup_land)}` : ' · no backup lands in the window'}.` : `${x.label} lot: no feasible sailing after ${dmy(x.handover)}.`);
    if (lot.latest) explain.push(`Window ${dmy(lot.earliest)} – ${dmy(lot.latest)}: ${chosen.status === 'by_earliest' ? 'by earliest' : chosen.status === 'by_latest' ? 'by latest only' : chosen.status === 'miss' ? 'misses' : 'planned'}${chosen.prob != null ? ` · ${chosen.prob}% chance of making ${dmy(lot.latest)}` : ''}.`);
    return { id: lot.id, label: lot.label, week: lot.wk, week_start: lot.week_start, origin_port: lot.origin_port, units: lot.units, cbm: r1(cbm), kg: Math.round(kg), cbm_given: lot.cbm != null, kg_given: lot.kg != null, earliest: lot.earliest, latest: lot.latest, supplier: lot.supplier, pos: lot.pos, changed: lot.changed,
      containers, bound, units_per_container: perCtrUnits, last_fill_pct: lastFill, handover: subs.map(x => ({ day: x.day, label: x.label, share: x.share, units: x.units, date: x.handover })), supplier_late_days: late50 || 0,
      sea: seaSub.map(x => ({ label: x.label, units: x.units, containers: x.containers, handover: x.handover, sailing: x.sailing ? pickSailing(x.sailing) : null, land: x.land, land_p90: x.land_p90, backup: x.backup ? pickSailing(x.backup) : null, backup_land: x.backup_land, status: x.status, prob: x.prob })),
      status: chosen.status, chosen: chosen.id, plan: chosen, points, risks, slip_test: slipTest, vessels: vessels.length, explain, miss_units: missUnits };
  });

  // cross-lot risks
  const risks = outLots.flatMap(l => l.risks);
  const totalCtr = outLots.reduce((a, l) => a + (l.plan.containers || 0), 0);
  for (const e of used.values()) if (e.containers >= Math.max(5, Math.ceil(totalCtr * 0.4)) && used.size > 1) risks.push({ kind: 'concentration', text: `${e.containers} of ${totalCtr} containers on ${e.sailing.vessel} (ETD ${dmy(e.sailing.etd)})` });
  const blanks = (sailIn || []).filter(s => s.blank && s.etd >= spanFrom && s.etd <= spanTo); if (blanks.length) risks.push({ kind: 'blank', text: `${blanks.length} blank sailing${blanks.length === 1 ? '' : 's'} in the window: ${blanks.map(b => dmy(b.etd)).join(', ')}` });
  if (schedule_as_of && daysBetween(schedule_as_of, now) > F.stale_days) risks.push({ kind: 'stale', text: `The sailing schedule is ${daysBetween(schedule_as_of, now)} days old — ask for an update before booking` });
  // suggestions: what Pulse or a person could try next, as scenario changes
  const suggestions = [];
  for (const l of outLots) {
    if (l.status === 'miss' || l.status === 'by_latest') { const first = l.handover[0]; if (l.handover.length > 1) suggestions.push({ kind: 'handover', lot_id: l.id, label: `${l.label}: one ${first.label} handover for all ${l.units.toLocaleString()} units`, changes: { lots: { [l.id]: { handover: [{ day: first.day, share: 100 }] } } } }); }
    const fm = l.points.find(p => p.kind === 'fill_mix'); if (fm && (l.status === 'miss' || l.last_fill_pct < 50)) suggestions.push({ kind: 'fill_mix', lot_id: l.id, label: `${l.label}: ${fm.label}`, changes: { lots: { [l.id]: { mode: 'fill_mix' } } } });
    const ta = l.points.find(p => p.kind === 'tail_air'); if (ta && l.status === 'miss') suggestions.push({ kind: 'tail_air', lot_id: l.id, label: `${l.label}: ${ta.label}`, changes: { lots: { [l.id]: { mode: 'tail_air' } } } });
    if (l.status === 'miss' && !ta) suggestions.push({ kind: 'all_air', lot_id: l.id, label: `${l.label}: everything by air`, changes: { lots: { [l.id]: { mode: 'all_air' } } } });
  }
  const byE = outLots.filter(l => l.status === 'by_earliest').length, byL = outLots.filter(l => ['by_earliest', 'by_latest'].includes(l.status)).length, miss = outLots.filter(l => ['miss', 'no_sailing'].includes(l.status)).length;
  const atRisk = outLots.reduce((a, l) => a + (['miss', 'no_sailing'].includes(l.status) ? (l.plan.kind === 'sea' ? l.miss_units : l.units - (l.plan.on_time_units || 0)) : 0), 0);
  const priced = outLots.every(l => l.plan.price != null);
  const totals = { lots: outLots.length, units: outLots.reduce((a, l) => a + l.units, 0), containers: totalCtr, air_units: outLots.reduce((a, l) => a + (l.plan.air_units || 0), 0), air_kg: outLots.reduce((a, l) => a + (l.plan.air_kg || 0), 0), by_earliest: byE, by_latest: byL, miss, at_risk_units: atRisk,
    price: priced ? r2(outLots.reduce((a, l) => a + l.plan.price, 0)) : null, price_basis: P.basis || null, currency: P.currency || 'USD', lands_first: outLots.map(l => l.plan.land).filter(Boolean).sort()[0] || null, lands_last: outLots.map(l => l.plan.land).filter(Boolean).sort().slice(-1)[0] || null };
  const axis = { from: spanFrom, to: outLots.map(l => [l.plan.land, l.latest, ...l.points.map(p => p.land)]).flat().filter(Boolean).sort().slice(-1)[0] || spanTo };
  return { lots: outLots, totals, risks, suggestions, sailings_used: [...used.values()].sort((a, b) => a.sailing.etd < b.sailing.etd ? -1 : 1).map(e => ({ ...pickSailing(e.sailing), containers: e.containers, units: e.units, lots: e.lots })), blanks: blanks.map(b => ({ etd: b.etd, vessel: b.vessel })), axis, factors: { fill_units: F.fill_units, cap_cbm: F.cap_cbm, payload_kg: F.payload_kg, cbm_per_unit: F.cbm_per_unit, kg_per_unit: F.kg_per_unit, handover: F.handover, cutoff_days: F.cutoff_days, arr_to_cleared: F.arr_to_cleared, cleared_to_fc: F.cleared_to_fc, air_transit: F.air_transit, sources: F.sources || {} }, schedule: { published: !!(sailIn && sailIn.length), n: (sailIn || []).length, covered, as_of: schedule_as_of || null, synthetic_used: outLots.some(l => l.sea.some(x => x.sailing && x.sailing.synthetic)) }, assumptions, computed_at: new Date().toISOString() };
}
function pickSailing(s) { return s ? { id: s.id, carrier: s.carrier || null, vessel: s.vessel || null, voyage: s.voyage || null, etd: s.etd, eta: s.eta, cutoff: s.cutoff || null, transit_days: s.transit_days, synthetic: !!s.synthetic } : null; }

module.exports = { simulate, DEFAULTS, helpers: { addDays, daysBetween, mondayOf, isoWeek, dmy, Phi } };
