'use strict';
/* ── Pulse tools for the Simulator (multi-lot) ──
   Pulse edits the same simulation record the screen shows. Creating a simulation, changing its inputs
   and adding what-ifs run at once (auto tier) with a receipt — it is the person's own scratch plan, nothing
   leaves Pinpoint. Asking VelOzity (requests or bookings) and writing the client note wait for a yes.
   Everything a client's model sees comes from the client routes: no cost, no margin, no partner. */
module.exports = function makeSimTools({ callRoute, ymdOk, mondayOf, addDays, weekFromText, fmtShort, take }) {
  const str = (v) => (v == null ? '' : String(v)).trim();
  const num = (v) => (v === '' || v == null ? null : (Number.isFinite(Number(String(v).replace(/,/g, ''))) ? Number(String(v).replace(/,/g, '')) : null));
  const DAYS = { mon: 0, monday: 0, tue: 1, tuesday: 1, wed: 2, wednesday: 2, thu: 3, thursday: 3, fri: 4, friday: 4, sat: 5, saturday: 5, sun: 6, sunday: 6 };
  // "WK06 2027", "week 6 2027", "2027-02-08" → Monday
  function weekText(s, ctx) { const x = str(s); if (!x) return null; if (ymdOk(x)) return mondayOf(x); const m = x.match(/(?:w|wk|week)\s*(\d{1,2})\b.*?(\d{4})|(\d{4}).*?(?:w|wk|week)\s*(\d{1,2})\b/i); if (m) { const wk = Number(m[1] || m[4]), y = Number(m[2] || m[3]); const jan4 = new Date(Date.UTC(y, 0, 4)); const mon1 = new Date(jan4); mon1.setUTCDate(jan4.getUTCDate() - ((jan4.getUTCDay() + 6) % 7)); mon1.setUTCDate(mon1.getUTCDate() + (wk - 1) * 7); return mon1.toISOString().slice(0, 10); } return weekFromText(x, ctx.today); }
  const handoverIn = (h) => Array.isArray(h) ? h.map(x => ({ day: typeof x.day === 'number' ? x.day : DAYS[str(x.day).toLowerCase()], share: num(x.share) })).filter(x => x.day != null && x.share > 0) : undefined;
  const lotIn = (l, ctx) => { const ws = weekText(l.week || l.week_start || l.ex_factory, ctx); if (!ws || !(num(l.units) > 0)) return null; return { id: str(l.id) || undefined, label: str(l.label) || str(l.week) || undefined, week_start: ws, units: num(l.units), cbm: num(l.cbm), kg: num(l.kg), earliest: ymdOk(l.earliest) ? l.earliest : null, latest: ymdOk(l.latest) ? l.latest : (ymdOk(l.need_by) ? l.need_by : null), supplier: str(l.supplier) || null, origin_port: str(l.origin_port).toUpperCase() || undefined, handover: handoverIn(l.handover) }; };
  // The shape the model reads: short, dated, with the verdict per lot.
  const ST = { by_earliest: 'by earliest', by_latest: 'by latest only', miss: 'misses latest', no_sailing: 'no sailing', planned: 'planned' };
  function lotOut(l) { return { id: l.id, lot: l.label, ex_factory: l.week_start, units: l.units, containers: l.containers, bound_by: l.bound, last_container_fill_pct: l.last_fill_pct, handover: l.handover.map(h => `${h.label} ${fmtShort(h.date)} · ${h.units.toLocaleString()}`), supplier_late_days: l.supplier_late_days || undefined,
    sea: l.sea.map(x => ({ ships: `${x.label} · ${x.units.toLocaleString()} units · ${x.containers} ctr`, vessel: x.sailing ? `${x.sailing.vessel}${x.sailing.carrier ? ' (' + x.sailing.carrier + ')' : ''}` : null, etd: x.sailing ? x.sailing.etd : null, eta: x.sailing ? x.sailing.eta : null, in_fc: x.land, in_fc_p90: x.land_p90, backup: x.backup ? `${x.backup.vessel} ETD ${fmtShort(x.backup.etd)} → FC ${fmtShort(x.backup_land)}` : null, status: ST[x.status] || x.status, chance_pct: x.prob })),
    window: l.latest ? `${l.earliest || '…'} – ${l.latest}` : null, status: ST[l.status] || l.status, plan: { id: l.plan.id, label: l.plan.label, containers: l.plan.containers, air_units: l.plan.air_units, in_fc: l.plan.land, days_from_ex_factory: l.plan.days, chance_pct: l.plan.prob, price: l.plan.price },
    options: l.points.map(p => ({ id: p.id, label: p.label, containers: p.containers, air_units: p.air_units, in_fc: p.land, days: p.days, chance_pct: p.prob, status: ST[p.status] || p.status, price: p.price, frontier: p.frontier, note: p.note })), risks: l.risks.map(r => r.text), slip_test: (l.slip_test || []).map(s => `+${s.days} d → FC ${fmtShort(s.land)} (${ST[s.status] || s.status})`) }; }
  function resultOut(r, brief) { if (!r) return null; return { totals: r.totals, risks: r.risks.map(x => x.text), suggestions: r.suggestions.map(s => ({ label: s.label, changes: s.changes })), schedule: r.schedule.published ? `${r.schedule.n} published sailings${r.schedule.as_of ? ', as of ' + r.schedule.as_of : ''}${r.schedule.synthetic_used ? ' — part of the plan is on an assumed weekly sailing' : ''}` : 'no sailing schedule published for this lane — weekly rhythm assumed', sailings_used: r.sailings_used.map(s => `${s.vessel}${s.carrier ? ' (' + s.carrier + ')' : ''} ETD ${s.etd}: ${s.containers} ctr — ${s.lots.join(', ')}`), assumptions: r.assumptions, lots: brief ? r.lots.map(l => ({ lot: l.label, units: l.units, containers: l.plan.containers, air_units: l.plan.air_units, in_fc: l.plan.land, status: ST[l.status] || l.status })) : r.lots.map(lotOut) }; }
  function simOut(v, opts) { const o = opts || {}; const sc = v.scenarios.find(s => s.id === v.chosen_scenario_id) || v.scenarios[0]; const base = v.scenarios.find(s => s.baseline);
    const rd = v.readiness || null;
    return { ref: v.ref, id: v.id, name: v.name, lane: `${v.origin_port} → ${v.dest_port}`, state: v.state, screen: `#simulator/s/${v.id}`, readiness: rd ? { stage: rd.stage, score: rd.score, meaning: rd.meaning, next: rd.next ? rd.next.text : null, missing: rd.missing.map(m => m.text), can_ask_velozity: rd.can_ask } : undefined, chosen_scenario: sc ? sc.name : null, scenarios: v.scenarios.map(s => ({ id: s.id, name: s.name, baseline: s.baseline, chosen: s.chosen, summary: s.summary })), factors: { units_per_40hq: v.factors.fill_units, cbm_per_unit: v.factors.cbm_per_unit, kg_per_unit: v.factors.kg_per_unit, handover: v.factors.handover.map(h => `${['Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat', 'Sun'][h.day]} ${h.share}%`).join(' / '), sources: v.factors.sources },
      plan: resultOut(sc && sc.result, o.brief), baseline_summary: base && base.id !== (sc && sc.id) ? base.summary : undefined, requests: (v.requests || []).map(x => `${x.ref} · ${x.lot} ${x.mode}`), client_note: v.client_note || undefined, lot_ids: (v.lots || []).map(l => ({ id: l.id, label: l.label || l.week_start })) }; }
  async function load(ctx, key) { const r = await callRoute(ctx, 'GET', '/sim/simulations/' + encodeURIComponent(str(key))); return r; }
  async function latest(ctx) { const r = await callRoute(ctx, 'GET', '/sim/simulations'); if (!r.ok) return null; return (r.data.simulations || [])[0] || null; }
  // a lot key from the model may be an id or a label ("WK08 2027", "WK08")
  function lotId(v, key) { const k = str(key).toLowerCase(); const lots = v.lots || []; const hit = lots.find(l => l.id === key) || lots.find(l => str(l.label).toLowerCase() === k) || lots.find(l => str(l.label).toLowerCase().startsWith(k)) || lots.find(l => l.week_start === key); return hit ? hit.id : null; }
  function changesIn(v, ch) { const out = { lots: {} }; if (!ch || typeof ch !== 'object') return { out, missing: [] }; const missing = []; if (ch.factors && typeof ch.factors === 'object') out.factors = ch.factors;
    for (const [k, c] of Object.entries(ch.lots || {})) { const id = lotId(v, k); if (!id) { missing.push(k); continue; } const x = { ...c }; if (x.handover) x.handover = handoverIn(x.handover); if (x.need_by && !x.latest) { x.latest = x.need_by; delete x.need_by; } out.lots[id] = x; } return { out, missing }; }

  return [
    {
      name: 'run_simulation',
      description: 'Create or update a shipping simulation and run it: one or more lots (a week of goods out of an origin port — units; optionally CBM, kg, the earliest/latest date it must be in the FC, the supplier) planned on the published sailing schedule with the client\'s own container fill, handover rhythm and lane history. Returns, per lot: containers, handover dates, the sailing to book (vessel, ETD, ETA), the backup, when it lands in the FC, whether that is by the earliest / latest date, the chance of making it, the air options (everything by air; whole containers by sea and the remainder by air; only the late part by air) and the risks. Give `simulation` (its ref, e.g. SIM-2612-01, or name) to change an existing one — lots given replace its lots unless `add` is true. Missing factors are filled from the client\'s history and reported as assumptions. One week is fine; so is a whole season.',
      input_schema: { type: 'object', properties: { simulation: { type: 'string', description: 'ref or name of an existing simulation to update; omit to create one' }, name: { type: 'string' }, origin_port: { type: 'string', description: 'UN/LOCODE, e.g. CNSZX' }, dest_port: { type: 'string', description: 'e.g. AUSYD' },
        lots: { type: 'array', items: { type: 'object', properties: { week: { type: 'string', description: 'ex-factory week: a date (YYYY-MM-DD, any day) or "WK06 2027"' }, label: { type: 'string', description: 'what the person calls the lot, e.g. the delivery week' }, units: { type: 'number' }, cbm: { type: 'number' }, kg: { type: 'number' }, earliest: { type: 'string', description: 'YYYY-MM-DD earliest arrival at the FC' }, latest: { type: 'string', description: 'YYYY-MM-DD latest arrival at the FC (need-by)' }, supplier: { type: 'string' }, handover: { type: 'array', items: { type: 'object', properties: { day: { type: 'string', description: 'Mon…Sun' }, share: { type: 'number', description: 'percent of the lot' } } } } }, required: ['week', 'units'] } },
        add: { type: 'boolean', description: 'add these lots to the simulation instead of replacing' }, factors: { type: 'object', properties: { fill_units: { type: 'number', description: 'units per 40HQ' }, cbm_per_unit: { type: 'number' }, kg_per_unit: { type: 'number' }, cutoff_days: { type: 'number' }, handover: { type: 'array', items: { type: 'object', properties: { day: { type: 'string' }, share: { type: 'number' } } } } } }, reason: { type: 'string', description: 'one line on what the person asked for, kept in the simulation\'s history' } }, required: [] },
      tier: 'auto', roles: ['admin', 'ops', 'client'], write: true,
      async run(a, ctx) {
        const lots = (a.lots || []).map(l => lotIn(l, ctx)).filter(Boolean); const bad = (a.lots || []).length - lots.length;
        let existing = null; if (str(a.simulation)) { const r = await load(ctx, a.simulation); if (r.ok) existing = r.data; else if (!lots.length) return { error: `no simulation "${a.simulation}"` }; }
        if (!existing && !lots.length) return { error: 'give at least one lot: an ex-factory week and units (CBM, kg, earliest / latest FC dates and the supplier help)' };
        let r;
        if (existing) { const body = { reason: a.reason || 'Pulse' }; if (lots.length) body.lots = a.add ? (existing.lots || []).concat(lots.map(l => ({ ...l, id: undefined }))) : lots; if (a.factors) body.factors = a.factors; if (a.name) body.name = a.name; r = await callRoute(ctx, 'PUT', '/sim/simulations/' + existing.id, body); }
        else r = await callRoute(ctx, 'POST', '/sim/simulations', { name: a.name || undefined, origin_port: a.origin_port || undefined, dest_port: a.dest_port || undefined, lots, factors: a.factors || undefined, source_note: a.reason || 'Pulse' });
        if (!r.ok) return { error: r.error };
        const out = simOut(r.data); const tot = out.plan && out.plan.totals;
        return { ok: true, receipt: `${existing ? 'Updated' : 'Created'} ${out.ref} "${out.name}" — ${tot ? `${tot.lots} lot${tot.lots === 1 ? '' : 's'}, ${tot.units.toLocaleString()} units, ${tot.containers} × 40HQ${tot.air_units ? ` + ${tot.air_units.toLocaleString()} units by air` : ''}; by earliest ${tot.by_earliest} of ${tot.lots}, by latest ${tot.by_latest}${tot.at_risk_units ? `, ${tot.at_risk_units.toLocaleString()} units at risk` : ''}` : 'no plan'}${bad ? ` · ${bad} lot${bad === 1 ? '' : 's'} skipped (no week or units)` : ''}`, ...out, note: 'This is a simulation: nothing is booked until VelOzity confirms. Prices, where shown, are indicative from the client\'s history.' };
      },
    },
    {
      name: 'get_simulation',
      description: 'Read a simulation: its lots, the chosen scenario\'s plan (sailing per lot, landing dates against the window, containers, air units, risks, slip test), the other scenarios\' summaries, and what has been raised with VelOzity from it. With no `simulation`, the most recent one; with `list` true, the list of simulations.',
      input_schema: { type: 'object', properties: { simulation: { type: 'string', description: 'ref (SIM-…) or name' }, list: { type: 'boolean' }, lot: { type: 'string', description: 'one lot (label) to read in full' } } },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        if (a.list) { const r = await callRoute(ctx, 'GET', '/sim/simulations'); if (!r.ok) return { error: r.error }; return { count: (r.data.simulations || []).length, simulations: take(r.data.simulations || [], 20).map(s => ({ ref: s.ref, name: s.name, lane: `${s.origin_port} → ${s.dest_port}`, state: s.state, lots: s.lots, units: s.units, weeks: s.weeks, chosen: s.chosen, summary: s.summary, updated_at: s.updated_at })), lanes: r.data.lanes }; }
        let key = str(a.simulation); if (!key) { const l = await latest(ctx); if (!l) return { error: 'no simulations yet — run_simulation to start one' }; key = l.id; }
        const r = await load(ctx, key); if (!r.ok) return { error: r.error === 'not_found' ? `no simulation "${key}"` : r.error };
        const out = simOut(r.data, { brief: !!str(a.lot) }); if (str(a.lot)) { const sc = r.data.scenarios.find(s => s.id === r.data.chosen_scenario_id) || r.data.scenarios[0]; const id = lotId(r.data, a.lot); const l = sc && sc.result && sc.result.lots.find(x => x.id === id); out.lot = l ? lotOut(l) : { error: `no lot "${a.lot}"` }; }
        return out;
      },
    },
    {
      name: 'simulation_what_if',
      description: 'Add a what-if scenario to a simulation and run it — changes over the baseline for one or more lots: a different handover (e.g. all on Wednesday), units, the FC window, a named sailing, or the mode — "sea", "sea_backup", "fill_mix" (whole containers by sea, remainder by air), "tail_air" (only the part that misses by sea flies), "all_air", or air_units for an exact split. Lot keys are the lot labels from get_simulation (e.g. "WK08 2027"). Returns the scenario\'s plan beside the baseline summary. Set `choose` to make it the chosen plan.',
      input_schema: { type: 'object', properties: { simulation: { type: 'string' }, name: { type: 'string', description: 'short scenario name, e.g. "Wednesday handover · WK08"' }, changes: { type: 'object', properties: { lots: { type: 'object', description: 'lot label → { handover:[{day,share}], units, cbm, kg, earliest, latest, mode, air_units, sailing_id }' }, factors: { type: 'object' } } }, choose: { type: 'boolean' } }, required: ['changes'] },
      tier: 'auto', roles: ['admin', 'ops', 'client'], write: true,
      async run(a, ctx) {
        let key = str(a.simulation); if (!key) { const l = await latest(ctx); if (!l) return { error: 'no simulation yet — run_simulation first' }; key = l.id; }
        const v = await load(ctx, key); if (!v.ok) return { error: `no simulation "${key}"` };
        const { out: ch, missing } = changesIn(v.data, a.changes); if (missing.length) return { error: `no lot ${missing.map(m => '"' + m + '"').join(', ')} — lots: ${(v.data.lots || []).map(l => l.label || l.week_start).join(', ')}` };
        if (!Object.keys(ch.lots).length && !ch.factors) return { error: 'no changes given' };
        const r = await callRoute(ctx, 'POST', `/sim/simulations/${v.data.id}/scenarios`, { name: a.name || undefined, changes: ch, choose: !!a.choose }); if (!r.ok) return { error: r.error };
        const sc = r.data.scenarios.find(s => s.id === r.data.scenario_id); const base = r.data.scenarios.find(s => s.baseline); const s = sc.summary, b = base.summary;
        return { ok: true, receipt: `Scenario "${sc.name}" on ${r.data.ref}${a.choose ? ' (chosen)' : ''} — ${s.containers} × 40HQ${s.air_units ? ` + ${s.air_units.toLocaleString()} by air` : ''}, by earliest ${s.by_earliest}/${s.lots}, by latest ${s.by_latest}/${s.lots}, at risk ${s.at_risk_units.toLocaleString()} (baseline: ${b.containers} ctr, by latest ${b.by_latest}/${b.lots}, at risk ${b.at_risk_units.toLocaleString()})`, scenario: { id: sc.id, name: sc.name, chosen: sc.chosen, summary: s }, baseline_summary: b, plan: resultOut(sc.result), screen: `#simulator/s/${r.data.id}` };
      },
    },
    {
      name: 'choose_scenario',
      description: 'Make one scenario of a simulation the chosen plan (the one Ask VelOzity will raise from), or remove a scenario.',
      input_schema: { type: 'object', properties: { simulation: { type: 'string' }, scenario: { type: 'string', description: 'scenario name or id; "baseline" for the baseline' }, remove: { type: 'boolean' } }, required: ['scenario'] },
      tier: 'auto', roles: ['admin', 'ops', 'client'], write: true,
      async run(a, ctx) {
        let key = str(a.simulation); if (!key) { const l = await latest(ctx); if (!l) return { error: 'no simulation yet' }; key = l.id; }
        const v = await load(ctx, key); if (!v.ok) return { error: `no simulation "${key}"` }; const k = str(a.scenario).toLowerCase(); const sc = v.data.scenarios.find(s => s.id === a.scenario) || v.data.scenarios.find(s => s.name.toLowerCase() === k) || (k === 'baseline' ? v.data.scenarios.find(s => s.baseline) : null) || v.data.scenarios.find(s => s.name.toLowerCase().includes(k));
        if (!sc) return { error: `no scenario "${a.scenario}" — scenarios: ${v.data.scenarios.map(s => s.name).join(', ')}` };
        const r = a.remove ? await callRoute(ctx, 'DELETE', `/sim/simulations/${v.data.id}/scenarios/${sc.id}`) : await callRoute(ctx, 'PUT', `/sim/simulations/${v.data.id}/scenarios/${sc.id}`, { choose: true }); if (!r.ok) return { error: r.error };
        return { ok: true, receipt: a.remove ? `Scenario "${sc.name}" removed from ${v.data.ref}` : `"${sc.name}" is now the chosen plan on ${v.data.ref}`, chosen_scenario: a.remove ? undefined : sc.name };
      },
    },
    {
      name: 'ask_velozity_from_simulation',
      description: 'Ask VelOzity to price the chosen plan of a simulation: one request (or booking, for a door-to-door client) per lot and mode, carrying the plan — containers, planned sailing, handover, FC window. VelOzity prices each; the client accepts per booking. Nothing is booked by this call.',
      input_schema: { type: 'object', properties: { simulation: { type: 'string' } } },
      tier: 'confirm', roles: ['admin', 'ops', 'client'], write: true,
      summary: (a, pre) => pre && pre.items ? `Ask VelOzity to price ${pre.items.length} ${pre.kind}${pre.items.length === 1 ? '' : 's'} from ${pre.ref} "${pre.scenario}": ${pre.items.map(i => `${i.lot} ${i.mode === 'Air' ? i.units.toLocaleString() + ' by air' : i.containers + ' × 40HQ'}`).join(', ')}` : `Ask VelOzity to price the simulation`,
      async prepare(a, ctx) {
        let key = str(a.simulation); if (!key) { const l = await latest(ctx); if (!l) return { error: 'no simulation yet' }; key = l.id; }
        const v = await load(ctx, key); if (!v.ok) return { error: `no simulation "${key}"` }; const p = await callRoute(ctx, 'GET', `/sim/simulations/${v.data.id}/ask`); if (!p.ok) return { error: p.error };
        if (p.data.readiness && !p.data.readiness.can_ask) return { error: `${v.data.ref} is still ${p.data.readiness.label.toLowerCase()} — ${p.data.readiness.next ? p.data.readiness.next.text : 'set the FC window on every lot first'}. Ask VelOzity once the plan is at the deciding stage.` };
        if (!p.data.items.length) return { error: 'the chosen plan has nothing to raise' }; return { id: v.data.id, ref: v.data.ref, kind: p.data.kind, scenario: p.data.scenario, items: p.data.items, already: p.data.already || [] };
      },
      async run(a, ctx) {
        const pre = await this.prepare(a, ctx); if (pre.error) return pre; const r = await callRoute(ctx, 'POST', `/sim/simulations/${pre.id}/ask`, {}); if (!r.ok) return { error: r.error };
        const d = r.data; return { ok: true, receipt: `${d.raised.length} ${d.kind}${d.raised.length === 1 ? '' : 's'} raised from ${pre.ref}: ${d.raised.map(x => `${x.ref} (${x.lot} ${x.mode.toLowerCase()}${x.still_needed ? ' · draft, still needed: ' + x.still_needed.join(', ') : ''})`).join(', ')}${d.failed.length ? ' · could not raise: ' + d.failed.map(x => `${x.lot} ${x.mode}: ${x.error}`).join('; ') : ''}. VelOzity prices each one; nothing is booked yet.`, raised: d.raised, failed: d.failed };
      },
    },
    {
      name: 'write_simulation_note',
      description: 'VelOzity only — write (or clear) the client-facing note on a simulation: Pulse\'s decision memo in the client\'s terms — what is doable by earliest, by latest, what is at risk, the recommended protection and the decision date. The client sees it on the simulation; it never carries cost, margin or a partner name.',
      input_schema: { type: 'object', properties: { simulation: { type: 'string' }, text: { type: 'string', description: 'the note, plain text, under 1,500 characters' } }, required: ['text'] },
      tier: 'confirm', roles: ['admin'], internalOnly: true, write: true,
      summary: (a, pre) => `Write the client note on ${pre && pre.ref ? pre.ref : 'the simulation'} (${String(a.text || '').length} characters)`,
      async prepare(a, ctx) { let key = str(a.simulation); if (!key) { const l = await latest(ctx); if (!l) return { error: 'no simulation yet' }; key = l.id; } const v = await load(ctx, key); if (!v.ok) return { error: `no simulation "${key}"` }; if (/\b(margin|cost|kerry|forwarder|partner)\b/i.test(String(a.text || ''))) return { error: 'the client note cannot mention cost, margin or a partner — rewrite it in the client\'s terms' }; return { id: v.data.id, ref: v.data.ref }; },
      async run(a, ctx) { const pre = await this.prepare(a, ctx); if (pre.error) return pre; const r = await callRoute(ctx, 'POST', `/sim/simulations/${pre.id}/note`, { text: String(a.text || '').slice(0, 4000) }); if (!r.ok) return { error: r.error }; return { ok: true, receipt: `Client note written on ${pre.ref}` }; },
    },
    {
      name: 'get_simulation_desk',
      description: 'VelOzity admins only — the internal view behind a simulation lane: sailing schedule state (published, as of, stale, covers), open schedule asks to the partner, every open simulation on the lane, measured supplier handover lateness, and the margin view — cost and price per container and per air kg from the last 90 days, with an estimate for a simulation\'s chosen plan when `simulation` is given. Use it to advise VelOzity staff on pricing and protection; none of it goes to a client.',
      input_schema: { type: 'object', properties: { simulation: { type: 'string' }, origin_port: { type: 'string' }, dest_port: { type: 'string' } } },
      tier: 'read', roles: ['admin'], internalOnly: true,
      async run(a, ctx) {
        let sim = null; if (str(a.simulation)) { const v = await load(ctx, a.simulation); if (!v.ok) return { error: `no simulation "${a.simulation}"` }; sim = v.data; }
        const o = str(a.origin_port || (sim && sim.origin_port)).toUpperCase(), d = str(a.dest_port || (sim && sim.dest_port)).toUpperCase();
        const r = await callRoute(ctx, 'GET', '/sim/internal/overview' + (o && d ? `?origin=${encodeURIComponent(o)}&dest=${encodeURIComponent(d)}` : '')); if (!r.ok) return { error: r.error }; const x = r.data;
        let estimate; if (sim) { const sc = sim.scenarios.find(s => s.id === sim.chosen_scenario_id) || sim.scenarios[0]; const t = sc && sc.result && sc.result.totals; const m = x.margin || {};
          if (t) estimate = { scenario: sc.name, containers: t.containers, air_kg: t.air_kg, sea: m.sea ? { cost: Math.round(t.containers * m.sea.cost_per_container), price: Math.round(t.containers * m.sea.price_per_container), margin: Math.round(t.containers * (m.sea.price_per_container - m.sea.cost_per_container)), margin_pct: m.sea.margin_pct, basis: m.sea.basis } : 'no sea cost history', air: m.air && t.air_kg ? { cost: Math.round(t.air_kg * m.air.cost_per_kg), price: Math.round(t.air_kg * m.air.price_per_kg), margin: Math.round(t.air_kg * (m.air.price_per_kg - m.air.cost_per_kg)), margin_pct: m.air.margin_pct, basis: m.air.basis } : (t.air_kg ? 'no air cost history' : undefined) }; }
        return { lane: `${x.origin_port} → ${x.dest_port}`, schedule: x.schedule, simulations: x.simulations, supplier_handover: x.suppliers.map(s => ({ supplier: s.supplier, on_time_rate: s.ready_on_time_rate, late_days_p50: s.ready_late_p50, late_days_p90: s.ready_late_p90, fill_rate_recent: s.fill_rate_recent, confidence: s.confidence })), margin: x.margin, estimate, partners: x.partners, note: 'Internal. Cost, margin and partner names never go to a client, in any form.' };
      },
    },
    {
      name: 'request_sailing_schedule',
      description: 'VelOzity admins only — ask the carrier partner for the sailing schedule on a lane by link: they upload or paste vessel, carrier, ETD, ETA (cut-off, blank sailings); it lands as a draft for VelOzity to publish. A reminder goes out after two days.',
      input_schema: { type: 'object', properties: { origin_port: { type: 'string' }, dest_port: { type: 'string' }, from_date: { type: 'string', description: 'YYYY-MM-DD' }, to_date: { type: 'string', description: 'YYYY-MM-DD' }, partner: { type: 'string', description: 'partner name; the client\'s sea partner if omitted' }, note: { type: 'string' } }, required: ['origin_port', 'dest_port'] },
      tier: 'confirm', roles: ['admin'], internalOnly: true, write: true,
      summary: (a, pre) => `Ask ${pre && pre.partner ? pre.partner : 'the carrier partner'} for the ${String(a.origin_port || '').toUpperCase()} → ${String(a.dest_port || '').toUpperCase()} sailing schedule${a.from_date ? ` ${fmtShort(a.from_date)} – ${fmtShort(a.to_date || addDays(a.from_date, 90))}` : ''}`,
      async prepare(a, ctx) { const r = await callRoute(ctx, 'GET', '/sim/partners'); if (!r.ok) return { error: r.error }; const ps = r.data.partners || []; const k = str(a.partner).toLowerCase(); const p = k ? ps.find(x => x.name.toLowerCase().includes(k)) : ps[0]; if (!p) return { error: k ? `no partner "${a.partner}"` : 'no sea partner set up for this client — add one under Quote Review' }; return { partner_id: p.id, partner: p.name }; },
      async run(a, ctx) { const pre = await this.prepare(a, ctx); if (pre.error) return pre; const r = await callRoute(ctx, 'POST', '/sim/schedules/request', { origin_port: a.origin_port, dest_port: a.dest_port, from_date: a.from_date, to_date: a.to_date, partner_id: pre.partner_id, note: a.note }); if (!r.ok) return { error: r.error }; return { ok: true, receipt: `Schedule link ${r.data.emailed ? 'emailed to' : 'made for'} ${r.data.partner} — ${String(a.origin_port).toUpperCase()} → ${String(a.dest_port).toUpperCase()}; it expires in ${r.data.expires_in_days} days` }; },
    },
  ];
};
