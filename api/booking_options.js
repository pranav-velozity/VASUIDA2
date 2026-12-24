/* ── VelOzity Pinpoint — booking options ──
   A booking used to carry one partner cost and one price. Now the partner may offer several
   options (a direct sailing, one via Singapore, a priority service), VelOzity prices each one,
   Pulse recommends one with a reason the client can read, and the client picks one when they
   accept. Everything the client sees travels together: the options, the recommendation, and the
   basis of each price (what it covers, line by line, summing to the price).

   One path, not two: a booking with a single quote is a booking with one option. Bookings priced
   before this module existed get an option row synthesised from their columns at boot, so every
   screen and route reads options. The booking's own cost/price columns stay as a MIRROR of the
   primary option (accepted → recommended → first) for everything downstream that reads them
   (queues, digests, Pulse's queue tool, reports).

   What the client never receives: cost, legs, margin, the partner's name, the internal note,
   options on hold or not yet released. forClient() here is what strips them. */
module.exports = function ({ db, log, getAnthropic, RULE, now, id, num, str, J, datedPlan, dayDiff }) {
  const warn = (m) => (log || console).warn && (log || console).warn('[options] ' + m);

  db.exec(`
    CREATE TABLE IF NOT EXISTS booking_option (
      id TEXT PRIMARY KEY, booking_id TEXT NOT NULL, client_id TEXT NOT NULL, seq INTEGER NOT NULL DEFAULT 1,
      label TEXT, carrier TEXT,
      cost_amount REAL, cost_legs TEXT, transit_days INTEGER, etd TEXT, eta TEXT, cost_note TEXT, partner_name TEXT, costed_at TEXT,
      price_amount REAL, price_lines TEXT, exclusions TEXT, margin_pct REAL, priced_at TEXT, priced_by TEXT,
      hold INTEGER NOT NULL DEFAULT 0, recommended INTEGER NOT NULL DEFAULT 0, released_at TEXT, accepted INTEGER NOT NULL DEFAULT 0,
      created_at TEXT NOT NULL DEFAULT (datetime('now')), updated_at TEXT
    );
  `);
  for (const c of ['mode TEXT', 'tier TEXT', 'load_type TEXT']) { try { db.exec(`ALTER TABLE booking_option ADD COLUMN ${c}`); } catch (_) {} }   // tiers: air / sea_direct / sea_economy, each its own mode
  db.exec(`
    CREATE INDEX IF NOT EXISTS ix_booking_option ON booking_option(client_id, booking_id, seq);
  `);
  for (const c of ['pulse_note_internal TEXT', 'pulse_note_client TEXT', 'pulse_note_client_edited INTEGER', 'pulse_noted_at TEXT', 'pulse_option_id TEXT']) { try { db.exec(`ALTER TABLE booking ADD COLUMN ${c}`); } catch (_) {} }

  // ── the basis: what a door-to-door price covers, in the client's words ──
  // One template per mode. The partner's legs map onto it (one leg may split over two lines) and
  // the margin spreads across the lines in proportion, so every line is a real share of the price
  // and the lines sum to it. Duty & GST is not a line: it is an exclusion with an estimate, billed
  // at cost on clearance. The reviewer can retype any line; the sum must still equal the price.
  const BASIS = {
    Sea: [['pickup', 'Pickup from your supplier to the port (milk run)', 'pickup', 1], ['export_docs', 'Export customs and origin documents', 'origin', 0.4], ['origin_handling', 'Origin handling and container loading', 'origin', 0.6], ['carriage', 'Ocean freight, port to port', 'carriage', 1], ['dest_handling', 'Destination port charges and handling', 'destination', 0.6], ['clearance', 'Import customs clearance and filing', 'destination', 0.4], ['lastmile', 'Delivery to your warehouse (last mile)', 'lastmile', 1], ['handling', 'VelOzity handling, document collection and tracking', null, 0]],
    Air: [['pickup', 'Pickup from your supplier to the airport', 'pickup', 1], ['export_docs', 'Export customs and origin documents', 'origin', 0.4], ['origin_handling', 'Airport handling and build-up', 'origin', 0.6], ['carriage', 'Air freight, airport to airport', 'carriage', 1], ['dest_handling', 'Destination airport charges and handling', 'destination', 0.6], ['clearance', 'Import customs clearance and filing', 'destination', 0.4], ['lastmile', 'Delivery to your warehouse (last mile)', 'lastmile', 1], ['handling', 'VelOzity handling, document collection and tracking', null, 0]],
  };
  const basisTemplate = (mode) => (BASIS[mode === 'Air' ? 'Air' : 'Sea']).map(([key, label]) => ({ key, label }));
  const LEG_LABEL = { pickup: 'Pickup / milk run', origin: 'Origin port & handling', carriage: 'Main carriage', destination: 'Destination clearing & port', lastmile: 'Last mile' };
  const legLabel = (l) => str(l.label).slice(0, 80) || LEG_LABEL[str(l.key)] || 'Other';
  const r2 = (v) => Math.round(Number(v || 0) * 100) / 100;
  const r0 = (v) => Math.round(Number(v || 0));
  // lines from the legs at a margin: price = cost / (1 - m), handling = the rule's fee, the rest apportioned
  function basisFromLegs(mode, legs, marginPct, handlingFee) {
    const T = BASIS[mode === 'Air' ? 'Air' : 'Sea']; const cost = (legs || []).reduce((a, l) => a + (Number(l.amount) || 0), 0);
    const m = Math.min(95, Math.max(0, Number(marginPct) || 0)); const fee = Math.max(0, Number(handlingFee) || 0);
    const price = cost > 0 ? r0(cost / (1 - m / 100)) : 0;
    const byLeg = {}; for (const l of (legs || [])) { const k = ['pickup', 'origin', 'carriage', 'destination', 'lastmile'].includes(l.key) ? l.key : 'origin'; byLeg[k] = (byLeg[k] || 0) + (Number(l.amount) || 0); }
    const spread = Math.max(0, price - fee); const factor = cost > 0 ? spread / cost : 0;
    let lines = T.map(([key, label, leg, share]) => ({ key, label, amount: leg ? r0((byLeg[leg] || 0) * share * factor) : fee }));
    // rounding: make the lines sum to the price exactly, on the biggest line
    const sum = lines.reduce((a, l) => a + l.amount, 0); if (lines.length && sum !== price) { const big = lines.filter(l => l.key !== 'handling').sort((a, b) => b.amount - a.amount)[0] || lines[0]; big.amount += price - sum; }
    lines = lines.filter(l => l.amount > 0 || l.key !== 'handling');
    return { price, lines, margin_pct: m };
  }
  function checkLines(lines, price) {
    if (!Array.isArray(lines) || !lines.length) return { error: 'Each option needs its basis lines.' };
    const out = lines.map(l => ({ key: str(l.key) || 'line', label: str(l.label).slice(0, 120) || 'Line', amount: r2(num(l.amount) || 0), note: str(l.note).slice(0, 160) || null })).filter(l => l.label);
    const sum = r2(out.reduce((a, l) => a + l.amount, 0)); if (Math.abs(sum - price) > 0.5) return { error: `The lines add to ${sum.toLocaleString()}, the price is ${Number(price).toLocaleString()}.` };
    return { lines: out };
  }

  // ── rows ──
  const parse = (o) => o && ({ ...o, cost_legs_list: J(o.cost_legs, []), price_lines_list: J(o.price_lines, null), exclusions_list: J(o.exclusions, []), hold: !!o.hold, recommended: !!o.recommended, accepted: !!o.accepted });
  const list = (client, bid) => db.prepare('SELECT * FROM booking_option WHERE client_id = ? AND booking_id = ? ORDER BY seq').all(client, bid).map(parse);
  const get = (client, bid, oid) => parse(db.prepare('SELECT * FROM booking_option WHERE client_id = ? AND booking_id = ? AND id = ?').get(client, bid, oid));
  const primaryOf = (opts) => opts.find(o => o.accepted) || opts.find(o => o.recommended) || opts[0] || null;
  function mirror(client, bid) {
    const opts = list(client, bid); const p = primaryOf(opts); if (!p) return;
    db.prepare('UPDATE booking SET cost_amount = ?, cost_currency = ?, cost_legs = ?, partner_transit_days = ?, cost_note = COALESCE(?, cost_note), partner_name = COALESCE(?, partner_name), costed_at = COALESCE(?, costed_at), price_amount = ?, price_lines = ?, updated_at = ? WHERE id = ? AND client_id = ?')
      .run(p.cost_amount, p.cost_amount != null ? 'USD' : null, p.cost_legs, p.transit_days, p.cost_note, p.partner_name, p.costed_at, p.price_amount, p.price_lines, now(), bid, client);
  }
  // what the dates say for an option: the booking's plan run on the option's transit
  function planFor(b, o) { try { const p = datedPlan({ ...b, mode: o.mode || b.mode, load_type: o.mode === 'Air' ? null : (o.load_type || b.load_type), partner_transit_days: o.transit_days != null ? o.transit_days : b.partner_transit_days }); const st = p.stages || []; const last = st[st.length - 1]; const dep = st.find(s => s.key === 'depart'), arr = st.find(s => s.key === 'arrive'); return { lands: last ? last.date : null, etd: o.etd || (dep ? dep.date : null), eta: o.eta || (arr ? arr.date : null), late: !!p.late, need_by: p.need_by || null, days_before_need_by: p.need_by && last ? dayDiff(last.date, p.need_by) : null }; } catch (_) { return { lands: null, etd: o.etd || null, eta: o.eta || null, late: false, need_by: null, days_before_need_by: null }; } }

  // legacy: a booking priced before options existed → one option from its columns
  function migrateLegacy() {
    const rows = db.prepare(`SELECT b.* FROM booking b WHERE (b.cost_amount IS NOT NULL OR b.price_amount IS NOT NULL) AND NOT EXISTS (SELECT 1 FROM booking_option o WHERE o.booking_id = b.id)`).all();
    for (const b of rows) {
      db.prepare(`INSERT INTO booking_option (id, booking_id, client_id, seq, label, cost_amount, cost_legs, transit_days, cost_note, partner_name, costed_at, price_amount, price_lines, priced_at, priced_by, recommended, released_at, accepted, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
        .run(id('opt'), b.id, b.client_id, 1, 'Quoted service', b.cost_amount, b.cost_legs, b.partner_transit_days, b.cost_note, b.partner_name, b.costed_at, b.price_amount, b.price_lines, b.quoted_at, b.quoted_by, 1, b.released_at, b.status === 'confirmed' ? 1 : 0, b.created_at, now());
    }
    if (rows.length) (log || console).log(`[options] ${rows.length} booking(s) given an option row from their columns`);
  }
  migrateLegacy();

  // ── the partner's options (from the link page or the desk) ──
  // src: [{label, carrier, legs:[{key,label,amount,days,note}], transit_days, etd, eta, note}]. Replaces
  // every option not yet accepted (a re-quote is a new set); label defaults by seq.
  function replaceOptions(client, b, src, meta) {
    const keep = list(client, b.id).filter(o => o.accepted); db.prepare('DELETE FROM booking_option WHERE client_id = ? AND booking_id = ? AND accepted = 0').run(client, b.id);
    const ins = db.prepare(`INSERT INTO booking_option (id, booking_id, client_id, seq, label, carrier, cost_amount, cost_legs, transit_days, etd, eta, cost_note, partner_name, costed_at, created_at, updated_at, mode, tier, load_type) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`);
    const TIER_LABEL = { air: 'Air', sea_direct: 'Sea direct', sea_economy: 'Sea economy' };
    const made = []; let seq = keep.length;
    for (const s of src) {
      seq++; const legs = (s.legs || []).map(l => ({ key: str(l.key) || 'extra', label: legLabel(l), amount: num(l.amount) != null && num(l.amount) >= 0 ? r2(l.amount) : null, days: num(l.days), note: str(l.note).slice(0, 300) || null }));
      const any = legs.some(l => l.amount != null); const total = r2(legs.reduce((a, l) => a + (l.amount || 0), 0)); const cost = any ? total : num(s.cost_amount);
      if (cost == null || !(cost > 0)) continue;
      const car = legs.find(l => l.key === 'carriage'); const tdays = num(s.transit_days) != null ? Math.round(num(s.transit_days)) : (car && car.days != null ? Math.round(car.days) : null);
      const tier = ['air', 'sea_direct', 'sea_economy'].includes(str(s.tier)) ? str(s.tier) : null; const mode = tier === 'air' ? 'Air' : tier ? 'Sea' : (str(s.mode) === 'Air' ? 'Air' : str(s.mode) === 'Sea' ? 'Sea' : null); const lt = mode === 'Sea' ? (String(s.load_type || '').toUpperCase() === 'FCL' ? 'FCL' : 'LCL') : null;
      const oid = id('opt'); const label = str(s.label).slice(0, 80) || (tier ? TIER_LABEL[tier] : src.length > 1 ? `Option ${String.fromCharCode(64 + seq)}` : 'Quoted service');
      ins.run(oid, b.id, client, seq, label, str(s.carrier).slice(0, 80) || null, cost, any ? JSON.stringify(legs) : null, tdays, /^\d{4}-\d{2}-\d{2}$/.test(str(s.etd)) ? str(s.etd) : null, /^\d{4}-\d{2}-\d{2}$/.test(str(s.eta)) ? str(s.eta) : null, str(s.note).slice(0, 2000) || null, str(meta && meta.partner_name).slice(0, 120) || null, now(), now(), now(), mode, tier, lt);
      made.push(get(client, b.id, oid));
    }
    if (made.length) { pickRecommended(client, b, made); mirror(client, b.id); }
    return made;
  }
  // one more option alongside the ones already there (the desk adding what VelOzity sourced itself)
  function addOption(client, b, s, meta) {
    const opts = list(client, b.id); const seq = opts.reduce((a, o) => Math.max(a, o.seq), 0) + 1;
    const legs = (s.legs || []).map(l => ({ key: str(l.key) || 'extra', label: legLabel(l), amount: num(l.amount) != null && num(l.amount) >= 0 ? r2(l.amount) : null, days: num(l.days), note: str(l.note).slice(0, 300) || null }));
    const any = legs.some(l => l.amount != null); const cost = any ? r2(legs.reduce((a, l) => a + (l.amount || 0), 0)) : num(s.cost_amount); if (cost == null || !(cost > 0)) return null;
    const car = legs.find(l => l.key === 'carriage'); const tdays = num(s.transit_days) != null ? Math.round(num(s.transit_days)) : (car && car.days != null ? Math.round(car.days) : null);
    const oid = id('opt'); db.prepare(`INSERT INTO booking_option (id, booking_id, client_id, seq, label, carrier, cost_amount, cost_legs, transit_days, etd, eta, cost_note, partner_name, costed_at, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
      .run(oid, b.id, client, seq, str(s.label).slice(0, 80) || `Option ${String.fromCharCode(64 + seq)}`, str(s.carrier).slice(0, 80) || null, cost, any ? JSON.stringify(legs) : null, tdays, /^\d{4}-\d{2}-\d{2}$/.test(str(s.etd)) ? str(s.etd) : null, /^\d{4}-\d{2}-\d{2}$/.test(str(s.eta)) ? str(s.eta) : null, str(s.note).slice(0, 2000) || null, str(meta && meta.partner_name).slice(0, 120) || null, now(), now(), now());
    if (!opts.some(o => o.recommended)) pickRecommended(client, b); mirror(client, b.id); return get(client, b.id, oid);
  }
  // a price with no cost behind it (VelOzity pricing from its own numbers): a bare option to hang it on
  function ensurePrimary(client, b) { const opts = list(client, b.id); const p = primaryOf(opts); if (p) return p; const oid = id('opt'); db.prepare('INSERT INTO booking_option (id, booking_id, client_id, seq, label, cost_amount, cost_legs, transit_days, cost_note, partner_name, costed_at, recommended, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,1,?,?)').run(oid, b.id, client, 1, 'Quoted service', b.cost_amount, b.cost_legs || null, b.partner_transit_days, b.cost_note || null, b.partner_name || null, b.costed_at || null, now(), now()); return get(client, b.id, oid); }
  // one option's cost re-entered by the desk: the price on it survives (its margin is simply recomputed)
  function updateCost(client, b, oid, s, meta) {
    const o = get(client, b.id, oid); if (!o || o.accepted) return null;
    const legs = (s.legs || []).map(l => ({ key: str(l.key) || 'extra', label: legLabel(l), amount: num(l.amount) != null && num(l.amount) >= 0 ? r2(l.amount) : null, days: num(l.days), note: str(l.note).slice(0, 300) || null }));
    const any = legs.some(l => l.amount != null); const cost = any ? r2(legs.reduce((a, l) => a + (l.amount || 0), 0)) : num(s.cost_amount); if (cost == null || !(cost > 0)) return null;
    const car = legs.find(l => l.key === 'carriage'); const tdays = num(s.transit_days) != null ? Math.round(num(s.transit_days)) : (car && car.days != null ? Math.round(car.days) : o.transit_days);
    const m = o.price_amount != null && o.price_amount > 0 ? Math.round((o.price_amount - cost) / o.price_amount * 1000) / 10 : o.margin_pct;
    db.prepare('UPDATE booking_option SET label = COALESCE(?, label), carrier = COALESCE(?, carrier), cost_amount = ?, cost_legs = ?, transit_days = ?, cost_note = COALESCE(?, cost_note), partner_name = COALESCE(?, partner_name), costed_at = ?, margin_pct = ?, updated_at = ? WHERE id = ?')
      .run(str(s.label).slice(0, 80) || null, str(s.carrier).slice(0, 80) || null, cost, any ? JSON.stringify(legs) : null, tdays, str(s.note).slice(0, 2000) || null, str(meta && meta.partner_name).slice(0, 120) || null, now(), m, now(), o.id);
    mirror(client, b.id); return get(client, b.id, o.id);
  }
  // The pick is arithmetic, not prose: the cheapest option that lands by the need-by date, else the
  // one that lands first. Pulse writes WHY; it never moves the pick. (It is also what a reviewer
  // sees first — they can move it, and the client-facing note is regenerated for the new pick.)
  // tiers (air / sea direct / sea economy): sea direct unless the client said urgent (air), or there are weeks of slack and the goods are low value (economy)
  function pickTier(b, all) {
    const by = Object.fromEntries(all.filter(o => o.tier).map(o => [o.tier, o])); if (!Object.keys(by).length) return null;
    const urgent = /\b(urgent|asap|rush|expedite|as soon as)\b/i.test(String(b.notes || '') + ' ' + String(b.client_ref || ''));
    if (urgent && by.air) return by.air;
    if (by.sea_economy && b.need_by_date) { const p = planFor(b, by.sea_economy); const slack = p.days_before_need_by; const value = (b.lines || []).reduce((a, l) => a + (Number(l.unit_value) || 0) * (Number(l.units) || 0), 0); const perUnit = b.units ? value / b.units : 0; if (slack != null && slack >= 14 && value > 0 && perUnit < 50) return by.sea_economy; }
    return by.sea_direct || by.sea_economy || by.air;
  }
  function pickRecommended(client, b, opts) {
    const all = opts || list(client, b.id); if (!all.length) return null;
    const tiered = pickTier(b, all);
    if (tiered) { db.prepare('UPDATE booking_option SET recommended = CASE WHEN id = ? THEN 1 ELSE 0 END WHERE client_id = ? AND booking_id = ?').run(tiered.id, client, b.id); db.prepare('UPDATE booking SET pulse_option_id = ? WHERE id = ?').run(tiered.id, b.id); return tiered.id; }
    const scored = all.map(o => ({ o, p: planFor(b, o), v: o.price_amount != null ? o.price_amount : o.cost_amount }));
    const ok = scored.filter(x => !x.p.late); const pick = (ok.length ? ok.sort((a, c) => (a.v || 0) - (c.v || 0)) : scored.sort((a, c) => String(a.p.lands || '9') < String(c.p.lands || '9') ? -1 : 1))[0];
    db.prepare('UPDATE booking_option SET recommended = CASE WHEN id = ? THEN 1 ELSE 0 END WHERE client_id = ? AND booking_id = ?').run(pick.o.id, client, b.id);
    db.prepare('UPDATE booking SET pulse_option_id = ? WHERE id = ?').run(pick.o.id, b.id);
    return pick.o.id;
  }

  // ── pricing: per option, by margin or by lines ──
  // body.options: [{id, margin_pct?, price_amount?, lines?, hold?}], body.recommended_option_id?
  // ── Door-to-door pricing: three lines the client reads, computed from the rules, not typed ──
  // line 1  door to door, all inclusive  = the partner's cost × (1 + markup)
  // line 2  VelOzity service charge      = max(chargeable kg, units) × rate, within the floor and the cap
  // Import GST is not a price line — it is estimated at cost beside the price and invoiced separately.
  // chargeable weight: air pays the greater of actual and volumetric (1 cbm = 167 kg); sea is charged on what was booked
  const chargeableKg = (b, mode) => { const kg = Number(b.weight_kg) || 0; if ((mode || b.mode) !== 'Air') return kg; const vol = (Number(b.cbm) || 0) * 167; return Math.max(kg, Math.round(vol)); };
  function basisD2D(b, legs, rule, mode) {
    const cost = (legs || []).reduce((a, l) => a + (Number(l.amount) || 0), 0);
    const m0 = mode || b.mode; const markup = Math.max(0, Number(m0 === 'Air' ? rule.markup_air : rule.markup_sea) || 0);
    const kg = chargeableKg(b, m0), units = Number(b.units) || 0;
    const perKg = Number(rule.service_per_kg) || 0, perUnit = Number(rule.service_per_unit) || 0;
    const raw = Math.max(kg * perKg, units * perUnit);
    const service = r0(Math.min(Math.max(raw, Number(rule.service_min_usd) || 0), Number(rule.service_cap_usd) > 0 ? Number(rule.service_cap_usd) : Infinity));
    const d2d = r0(cost * (1 + markup / 100));
    // the two Australian import fees, at the client's card rate, passed through at cost (0 on the card = not quoted)
    const feeOf = (code) => { try { const r = db.prepare('SELECT rate FROM client_rate WHERE client_id = ? AND service_code = ?').get(b.client_id, code); return r && Number(r.rate) > 0 ? r0(Number(r.rate)) : 0; } catch (_) { return 0; } };
    const fees = [['quarantine_processing', 'Quarantine processing', feeOf('quarantine_processing')], ['declaration_processing', 'Declaration processing', feeOf('declaration_processing')]].filter(f => f[2] > 0).map(([key, label, amount]) => ({ key, label, amount, note: 'paid on your behalf, at cost', pass_through: true }));
    const feeTotal = fees.reduce((a, f) => a + f.amount, 0);
    const price = d2d + service + feeTotal;
    const basisNote = kg * perKg >= units * perUnit ? `${kg.toLocaleString()} ${m0 === 'Air' ? 'chargeable kg' : 'kg'} × ${perKg}` : `${units.toLocaleString()} units × ${perUnit}`;
    const lines = [
      { key: 'door_to_door', label: 'Door to door, all inclusive', amount: d2d, note: `pickup, export clearance, ${m0 === 'Air' ? 'airline' : 'carrier'} at published rate, import clearance, delivery` },
      { key: 'service', label: 'VelOzity service charge', amount: service, note: `${basisNote}${raw < (Number(rule.service_min_usd) || 0) ? ' (floor)' : ''}${Number(rule.service_cap_usd) > 0 && raw > Number(rule.service_cap_usd) ? ' (cap)' : ''}` },
      ...fees,
    ];
    const m = price > 0 ? Math.round((price - cost - feeTotal) / price * 1000) / 10 : 0;   // the fees are at cost: no margin in them
    return { price, lines, margin_pct: m };
  }
  function price(client, b, body, who) {
    const rule = RULE(client); const fee = Number(rule.handling_fee_usd) || 0; const dflt = Number(rule.margin_pct) > 0 ? Number(rule.margin_pct) : Math.max(rule.margin_floor_pct || 15, 25);
    const d2dModel = Number(rule.d2d_pricing) === 1;
    const opts = list(client, b.id); const errs = []; const results = [];
    for (const x of (body.options || [])) {
      const o = opts.find(k => k.id === str(x.id)); if (!o) { errs.push(`option ${x.id} not on this booking`); continue; } if (o.accepted) continue;
      let lines = null, amt = null, m = null;
      if (Array.isArray(x.lines) && x.lines.length) { amt = r2(num(x.price_amount) != null ? num(x.price_amount) : x.lines.reduce((a, l) => a + (num(l.amount) || 0), 0)); const ck = checkLines(x.lines, amt); if (ck.error) { errs.push(`${o.label}: ${ck.error}`); continue; } lines = ck.lines; m = o.cost_amount != null && amt > 0 ? Math.round((amt - o.cost_amount) / amt * 1000) / 10 : null; }
      else if (num(x.price_amount) != null) { amt = r2(num(x.price_amount)); if (!(amt > 0)) { errs.push(`${o.label}: price must be above zero`); continue; } m = o.cost_amount != null ? Math.round((amt - o.cost_amount) / amt * 1000) / 10 : null; const L = o.cost_legs_list.length ? o.cost_legs_list : [{ key: 'carriage', amount: o.cost_amount || amt }]; const bl = basisFromLegs(b.mode, L, m != null ? m : 0, fee); const scale = bl.price > 0 ? amt / bl.price : 1; lines = bl.lines.map(l => ({ ...l, amount: r0(l.amount * scale) })); const s = lines.reduce((a, l) => a + l.amount, 0); if (lines.length && s !== amt) lines.sort((a, c) => c.amount - a.amount)[0].amount += amt - s; }
      else if (d2dModel) { if (o.cost_amount == null) { errs.push(`${o.label}: no cost to price from`); continue; } const L = o.cost_legs_list.length ? o.cost_legs_list : [{ key: 'door_to_door', amount: o.cost_amount }]; const R = basisD2D(b, L, rule, o.mode || b.mode);
        // the override: both lines typed by VelOzity with a reason (a revision, a match, a concession) — the computed figures stay in the note so the change is readable later
        const ov = x.override && typeof x.override === 'object' ? x.override : null;
        if (ov) { const d = num(ov.door_to_door), sv = num(ov.service); if (d == null || d < 0 || sv == null || sv < 0) { errs.push(`${o.label}: the override needs a door-to-door amount and a service charge`); continue; } if (!str(ov.reason)) { errs.push(`${o.label}: an override needs a reason`); continue; }
          const cost = L.reduce((a, l) => a + (Number(l.amount) || 0), 0); const feeL = R.lines.slice(2); amt = r0(d) + r0(sv) + feeL.reduce((a, l) => a + (Number(l.amount) || 0), 0); lines = [{ ...R.lines[0], amount: r0(d), note: (R.lines[0].note || '') + (r0(d) !== R.lines[0].amount ? ` · set to ${r0(d)} (computed ${R.lines[0].amount})` : '') }, { ...R.lines[1], amount: r0(sv), note: (R.lines[1].note || '') + (r0(sv) !== R.lines[1].amount ? ` · set to ${r0(sv)} (computed ${R.lines[1].amount})` : '') }, ...feeL]; m = amt > 0 ? Math.round((amt - cost - feeL.reduce((a, l) => a + (Number(l.amount) || 0), 0)) / amt * 1000) / 10 : 0; o._override_reason = str(ov.reason).slice(0, 300); }
        else { amt = R.price; lines = R.lines; m = R.margin_pct; } }
      else { m = num(x.margin_pct) != null ? num(x.margin_pct) : (o.margin_pct != null ? o.margin_pct : dflt); if (o.cost_amount == null) { errs.push(`${o.label}: no cost to price from`); continue; } const L = o.cost_legs_list.length ? o.cost_legs_list : [{ key: 'carriage', amount: o.cost_amount }]; const bl = basisFromLegs(b.mode, L, m, fee); amt = bl.price; lines = bl.lines; }
      const hold = x.hold != null ? (x.hold ? 1 : 0) : (o.hold ? 1 : 0);
      db.prepare('UPDATE booking_option SET price_amount = ?, price_lines = ?, exclusions = ?, margin_pct = ?, priced_at = ?, priced_by = ?, hold = ?, released_at = NULL, updated_at = ? WHERE id = ?')
        .run(amt, JSON.stringify(lines), JSON.stringify(exclusionsFor(b)), m, now(), who && who.user || null, hold, now(), o.id);
      results.push({ id: o.id, label: o.label, price_amount: amt, margin_pct: m, hold: !!hold, lines, override_reason: o._override_reason || null });
    }
    if (body.recommended_option_id && opts.some(o => o.id === str(body.recommended_option_id))) db.prepare('UPDATE booking_option SET recommended = CASE WHEN id = ? THEN 1 ELSE 0 END WHERE client_id = ? AND booking_id = ?').run(str(body.recommended_option_id), client, b.id);
    else if (!opts.some(o => o.recommended)) pickRecommended(client, b);
    mirror(client, b.id);
    return { errs, results };
  }
  // a figure only when a customs value exists: GST on freight alone, with no line valued, is not an estimate anyone should read
  function exclusionsFor(b) { const out = []; const d = b.duty_estimate; const valued = d && d.totals && Number(d.totals.value) > 0;
    if (valued && d.totals.total > 0) out.push({ item: 'Duty and GST, charged on clearance at the actual amount', estimate: r0(d.totals.total), note: d.complete ? null : 'partial estimate' });
    else out.push({ item: 'Duty and GST, charged on clearance at the actual amount', estimate: null, note: d && !valued ? 'estimated once HS codes and unit values are on the lines' : null }); return out; }
  // customs details changed after pricing: the "not included" estimate on every unreleased priced option follows
  function refreshExclusions(client, b) { try { db.prepare('UPDATE booking_option SET exclusions = ?, updated_at = ? WHERE client_id = ? AND booking_id = ? AND price_amount IS NOT NULL AND released_at IS NULL').run(JSON.stringify(exclusionsFor(b)), now(), client, b.id); mirror(client, b.id); } catch (e) { (log || console).warn('[options] exclusions', e.message); } }
  const priced = (client, bid) => list(client, bid).filter(o => o.price_amount != null);
  const releasable = (client, bid) => priced(client, bid).filter(o => !o.hold);
  // reopen: the client's acceptance is voided; the price goes back to VelOzity to revise and release again
  function unaccept(client, bid) { db.prepare('UPDATE booking_option SET accepted = 0, updated_at = ? WHERE client_id = ? AND booking_id = ?').run(now(), client, bid); mirror(client, bid); }
  function release(client, bid, who) { const rel = releasable(client, bid); const t = now(); for (const o of rel) db.prepare('UPDATE booking_option SET released_at = ?, updated_at = ? WHERE id = ?').run(t, t, o.id); mirror(client, bid); return rel.map(o => ({ ...o, released_at: t })); }
  function accept(client, bid, optionId) {
    const opts = list(client, bid); const rel = opts.filter(o => o.released_at && !o.hold);
    let o = optionId ? rel.find(k => k.id === optionId) : null;
    if (!o && !optionId) o = rel.length === 1 ? rel[0] : null;   // several on offer: the client must say which
    if (!o) return { error: optionId ? 'That option is not on offer for this booking.' : 'Say which option to accept (option_id).' };
    db.prepare('UPDATE booking_option SET accepted = CASE WHEN id = ? THEN 1 ELSE 0 END, updated_at = ? WHERE client_id = ? AND booking_id = ?').run(o.id, now(), client, bid);
    if (o.mode) db.prepare('UPDATE booking SET mode = ?, load_type = ?, updated_at = ? WHERE id = ? AND client_id = ?').run(o.mode, o.mode === 'Air' ? null : (o.load_type || 'LCL'), now(), bid, client);   // the booking becomes what was chosen
    mirror(client, bid); return { option: get(client, bid, o.id) };
  }
  function setHold(client, bid, oid, hold) { db.prepare('UPDATE booking_option SET hold = ?, updated_at = ? WHERE client_id = ? AND booking_id = ? AND id = ?').run(hold ? 1 : 0, now(), client, bid, oid); mirror(client, bid); }

  // ── what the client sees ──
  function forClient(b, opts) {
    return (opts || []).filter(o => o.released_at && !o.hold && o.price_amount != null).map(o => { const p = planFor(b, o); return { id: o.id, label: o.label, carrier: o.carrier || null, mode: o.mode || b.mode, tier: o.tier || null, load_type: o.mode === 'Air' ? null : (o.load_type || b.load_type || null), price: o.price_amount, currency: 'USD', price_per_unit: b.units > 0 && o.price_amount != null ? Math.round(o.price_amount / b.units * 100) / 100 : null, transit_days: o.transit_days, etd: p.etd, eta: p.eta, lands: p.lands, days_before_need_by: p.days_before_need_by, recommended: o.recommended, accepted: o.accepted, basis: o.price_lines_list || [], excluded: o.exclusions_list || [], released_at: o.released_at }; });
  }
  function forInternal(b, opts) { return (opts || []).map(o => ({ ...o, plan: planFor(b, o), lane_delta_pct: null })); }
  function recommendationFor(b, opts) { const r = (opts || []).find(o => o.recommended); if (!r || !b.pulse_note_client) return null; return { option_id: r.id, headline: r.label, reason: b.pulse_note_client, author: b.pulse_note_client_edited ? 'velozity' : 'pulse', edited: !!b.pulse_note_client_edited }; }

  // ── insights for the pricing desk: the partner's costs on this lane, what the client pays, how transit ran ──
  function insights(client, b) {
    const opts = list(client, b.id); const lane = [b.mode, b.load_type || '', b.origin_port || '', b.dest_port || ''];
    const laneSql = `b.mode = ? AND COALESCE(b.load_type,'') = ? AND COALESCE(b.origin_port,'') = ? AND COALESCE(b.dest_port,'') = ?`;
    const unit = (x) => b.mode === 'Air' ? (Number(x.weight_kg) > 0 ? Number(x.weight_kg) : null) : b.load_type === 'LCL' ? (Number(x.cbm) > 0 ? Number(x.cbm) : null) : ((Array.isArray(x.equipment) ? x.equipment : (x.equipment ? J(x.equipment, []) : [])).reduce((a, e) => a + (Number(e.qty) || 1), 0) || null);
    const unitName = b.mode === 'Air' ? 'kg' : b.load_type === 'LCL' ? 'CBM' : 'container';
    const hist = db.prepare(`SELECT o.cost_amount, o.price_amount, o.transit_days, o.accepted, o.released_at, o.costed_at, b.id, b.client_id, b.cbm, b.weight_kg, b.equipment, b.status, b.requested_at, b.accepted_at FROM booking_option o JOIN booking b ON b.id = o.booking_id WHERE ${laneSql} AND b.id <> ? AND o.cost_amount IS NOT NULL ORDER BY o.costed_at DESC LIMIT 40`).all(...lane, b.id);
    const perUnit = (rows, f) => rows.map(x => { const u = unit(x); const v = f(x); return u && v != null ? v / u : null; }).filter(v => v != null);
    const avg = (a) => a.length ? Math.round(a.reduce((x, y) => x + y, 0) / a.length * 100) / 100 : null;
    const costPU = perUnit(hist.slice(0, 8), x => x.cost_amount); const laneCost = avg(costPU);
    const clientPaid = perUnit(hist.filter(x => x.client_id === client && x.accepted && x.price_amount != null), x => x.price_amount); const allPaid = perUnit(hist.filter(x => x.accepted && x.price_amount != null), x => x.price_amount);
    const thisUnit = unit(b);
    const options = opts.map(o => { const pu = thisUnit && o.cost_amount != null ? o.cost_amount / thisUnit : null; return { id: o.id, label: o.label, cost_per_unit: pu != null ? Math.round(pu) : null, vs_lane_pct: pu != null && laneCost ? Math.round((pu - laneCost) / laneCost * 100) : null }; });
    // transit: quoted vs achieved, from consignments linked to confirmed bookings on this lane
    let transit = { n: 0, avg_delta_days: null, within_3d_pct: null };
    try {
      const rows = db.prepare(`SELECT b.partner_transit_days q, d.actual_at dep, a.actual_at arr FROM consignment c JOIN booking b ON b.id = c.booking_id JOIN consignment_milestone d ON d.consignment_uid = c.consignment_uid AND d.stage = 'departed' AND d.actual_at IS NOT NULL JOIN consignment_milestone a ON a.consignment_uid = c.consignment_uid AND a.stage = 'arrived' AND a.actual_at IS NOT NULL WHERE ${laneSql} AND b.partner_transit_days IS NOT NULL`).all(...lane);
      const d = rows.map(r => dayDiff(String(r.dep).slice(0, 10), String(r.arr).slice(0, 10)) - r.q).filter(Number.isFinite);
      if (d.length) transit = { n: d.length, avg_delta_days: Math.round(d.reduce((x, y) => x + y, 0) / d.length * 10) / 10, within_3d_pct: Math.round(d.filter(x => Math.abs(x) <= 3).length / d.length * 100) };
    } catch (e) { warn('transit insight: ' + e.message); }
    // margin achieved (90 d, this client's confirmed bookings), release→accept rate, RFQ turnaround (all clients, this partner lane)
    const since = new Date(Date.now() - 90 * 86400000).toISOString();
    const mg = db.prepare(`SELECT cost_amount c, price_amount p FROM booking WHERE client_id = ? AND status = 'confirmed' AND accepted_at >= ? AND cost_amount IS NOT NULL AND price_amount > 0`).all(client, since);
    const marginAch = mg.length ? Math.round(mg.reduce((a, x) => a + (x.p - x.c) / x.p, 0) / mg.length * 1000) / 10 : null;
    const rel = db.prepare(`SELECT status FROM booking WHERE client_id = ? AND released_at IS NOT NULL AND released_at >= ?`).all(client, new Date(Date.now() - 180 * 86400000).toISOString());
    const acceptRate = rel.length ? Math.round(rel.filter(x => x.status === 'confirmed').length / rel.length * 100) : null;
    const turn = hist.map(x => x.requested_at && x.costed_at ? (new Date(x.costed_at) - new Date(x.requested_at)) / 3600000 : null).filter(v => v != null && v >= 0);
    const rule = RULE(client);
    return { unit: unitName, this_unit: thisUnit, lane: { n: Math.min(hist.length, 8), cost_per_unit: laneCost }, options, client_pays: { per_unit: avg(clientPaid), n: clientPaid.length, all_clients_per_unit: avg(allPaid), all_n: allPaid.length }, transit, margin: { achieved_90d_pct: marginAch, n: mg.length, floor_pct: rule.margin_floor_pct, rule_pct: Number(rule.margin_pct) > 0 ? Number(rule.margin_pct) : null }, accept: { rate_pct: acceptRate, n: rel.length }, rfq_turnaround_hours: avg(turn) != null ? Math.round(avg(turn)) : null };
  }

  // ── Pulse's two notes ──
  async function ask(prompt, max) {
    if (String(process.env.PULSE_DISABLED || '') === '1' || !process.env.ANTHROPIC_API_KEY || typeof getAnthropic !== 'function') return null;
    try { const ctl = new AbortController(); const to = setTimeout(() => ctl.abort(), 15000); const r = await getAnthropic().messages.create({ model: 'claude-sonnet-4-6', max_tokens: max || 220, messages: [{ role: 'user', content: prompt }] }, { signal: ctl.signal }); clearTimeout(to); return String((r && r.content && r.content[0] && r.content[0].text) || '').trim().replace(/^["\s]+|["\s]+$/g, '') || null; } catch (e) { warn('pulse: ' + e.message); return null; }
  }
  const fmtOpt = (o, p) => `${o.label}${o.tier ? ' [' + o.tier.replace('_', ' ') + (o.mode ? ', ' + o.mode + (o.load_type ? ' ' + o.load_type : '') : '') + ']' : ''}: ${o.price_amount != null ? 'price USD ' + o.price_amount : 'not priced'}, cost USD ${o.cost_amount}, transit ${o.transit_days != null ? o.transit_days + ' d' : 'n/a'}, lands ${p.lands || 'n/a'}${p.days_before_need_by != null ? ` (${p.days_before_need_by} d before need-by)` : ''}${o.margin_pct != null ? `, margin ${o.margin_pct}%` : ''}${o.recommended ? ' [recommended]' : ''}`;
  function fallbackClient(b, opts) { const r = opts.find(o => o.recommended) || opts[0]; if (!r) return null; const p = planFor(b, r); const cheaper = opts.filter(o => o.id !== r.id && o.price_amount != null && r.price_amount != null && o.price_amount > r.price_amount); const sav = cheaper.length ? Math.min(...cheaper.map(o => o.price_amount - r.price_amount)) : null; return `${r.label} lands ${p.lands || 'on the planned date'}${p.days_before_need_by != null ? `, ${p.days_before_need_by} days before you need the goods` : ''}${sav ? `, at USD ${Math.round(sav).toLocaleString()} less than the next option` : ''}.${opts.length > 1 ? ' The other options are listed below if the date or the price changes your view.' : ''}`; }
  function fallbackInternal(b, opts, ins) { const parts = (ins.options || []).filter(o => o.vs_lane_pct != null).map(o => `${o.label} ${o.vs_lane_pct > 0 ? '+' : ''}${o.vs_lane_pct}% vs the lane`); return `${opts.length} option${opts.length === 1 ? '' : 's'} in.${parts.length ? ' ' + parts.join(', ') + '.' : ''}${ins.client_pays && ins.client_pays.per_unit ? ` The client usually pays USD ${ins.client_pays.per_unit}/${ins.unit}.` : ''}${ins.margin && ins.margin.achieved_90d_pct != null ? ` Margin achieved last 90 d ${ins.margin.achieved_90d_pct}%.` : ''}`; }
  async function notes(client, b, which) {
    const opts = list(client, b.id); if (!opts.length) return;
    const ins = insights(client, b); const plans = Object.fromEntries(opts.map(o => [o.id, planFor(b, o)]));
    const facts = `Booking ${b.ref} for ${client}: ${b.mode}${b.load_type ? ' ' + b.load_type : ''}, ${b.origin_port_name || b.origin_port || 'origin'} → ${b.dest_port_name || b.dest_port || 'destination'}, ${b.units || '?'} units, ${b.cbm || '?'} CBM, needed by ${b.need_by_date || (b.options_wanted ? 'no deadline — the client asked for options' : 'no date given')}.\nOptions:\n${opts.map(o => '- ' + fmtOpt(o, plans[o.id])).join('\n')}\nLane: partner cost on this lane averages USD ${ins.lane.cost_per_unit != null ? ins.lane.cost_per_unit + '/' + ins.unit : 'unknown'} over ${ins.lane.n} quotes; transit achieved vs quoted ${ins.transit.n ? `${ins.transit.avg_delta_days >= 0 ? '+' : ''}${ins.transit.avg_delta_days} d on average, ${ins.transit.within_3d_pct}% within 3 days (${ins.transit.n} movements)` : 'no history yet'}; the client usually pays USD ${ins.client_pays.per_unit != null ? ins.client_pays.per_unit + '/' + ins.unit : 'unknown'}; margin achieved last 90 days ${ins.margin.achieved_90d_pct != null ? ins.margin.achieved_90d_pct + '%' : 'unknown'}, floor ${ins.margin.floor_pct}%.`;
    const t = now();
    if (which !== 'client') {
      let txt = await ask(`You are Pulse, VelOzity's operations AI, writing for VelOzity's pricing desk (admins only; the client never sees this). Three to five sentences, plain words, no greeting, no hedging. Say which option the client will most likely choose and why, how each cost compares with the lane, where there is room for more margin without hurting the client's result, and what to hold back if anything. Be biased toward VelOzity's profitability.\n\n${facts}`, 320);
      if (txt && (txt.length < 40 || /^NO_TOOL|^\{|You are Pulse|tools=/.test(txt))) txt = null;   // not prose: the fallback says what the numbers say
      db.prepare('UPDATE booking SET pulse_note_internal = ?, pulse_noted_at = ? WHERE id = ?').run(txt || fallbackInternal(b, opts, ins), t, b.id);
    }
    if (which !== 'internal' && !b.pulse_note_client_edited) {
      const rec = opts.find(o => o.recommended);
      const txt = rec && rec.price_amount != null ? await ask(`You are Pulse, VelOzity's operations AI, writing a short note to the client's supply-chain team that accompanies ${opts.length > 1 ? 'their options' : 'their price'}. Two or three sentences, plain words, no greeting, no hedging. Recommend "${rec.label}" and say why in THEIR terms: ${b.options_wanted ? 'they gave a goods-ready date and no deadline, so frame it as days versus dollars — what each option lands on and the price per unit — and ' : ''}when it lands against the date they need the goods, what it saves or costs against the other options, and what history on this lane says about reliability if there is any. Never mention cost, margin, a forwarder, a partner, or any company other than VelOzity. Say "price", never "sell" or "quote". If another option is the right call under a condition (the date moves, budget), say so in one clause.\n\n${facts}`, 220) : null;
      const out = txt && txt.length >= 40 && !/^NO_TOOL|^\{|You are Pulse|tools=/.test(txt) && !/\b(margin|cost|forwarder|partner|kerry|sell|quote)\b/i.test(txt) ? txt : fallbackClient(b, opts);
      db.prepare('UPDATE booking SET pulse_note_client = ?, pulse_noted_at = ? WHERE id = ?').run(out, t, b.id);
    }
  }
  function setClientNote(client, b, text) { const t = str(text).slice(0, 1200); db.prepare('UPDATE booking SET pulse_note_client = ?, pulse_note_client_edited = ?, pulse_noted_at = ? WHERE id = ? AND client_id = ?').run(t || null, t ? 1 : 0, now(), b.id, client); }

  return { list, get, primaryOf, ensurePrimary, addOption, mirror, replaceOptions, updateCost, pickRecommended, price, basisD2D, chargeableKg, refreshExclusions, release, unaccept, accept, setHold, releasable, priced, forClient, forInternal, recommendationFor, insights, notes, setClientNote, basisTemplate, basisFromLegs, planFor, BASIS };
};
