'use strict';
/* ── VelOzity Pinpoint — Pulse tools v1 ──
   What Pulse can look up, and later do, on demand. Before this, Pulse answered from one
   context block the browser handed it; now the model asks for what it needs through a
   catalogue of named tools with typed arguments, and the server runs them.

   HOW A TOOL RUNS — through Pinpoint's own HTTP routes, on the same process, as the caller:
   the user's bearer token and client header are forwarded to 127.0.0.1. That is deliberate.
   It means a tool can never do more than the person asking could do in the UI, because the
   route's own guards (authenticateRequest, requireRole, requireInternalOrg, tenancy) run on
   every call. A client session therefore cannot reach finance through Pulse even if the
   tool list were wrong — the route refuses it. The list is also filtered before the model
   sees it, so a client session never has a finance tool to call in the first place.

   TIERS — read: runs on sight. auto: a write that is cheap to undo and visible on a screen;
   runs on sight with a receipt (Phase 3). confirm: Pulse proposes it and waits for a yes
   (Phase 3). Phase 1 ships read tools only; the tier field is here so the registry does not
   change shape when writes arrive.

   RESULT SIZE — the model's context is finite and a board payload is not. Every tool trims
   what it returns to what a question could use, and caps lists. Trimming here is cheaper
   than paying for tokens the answer never needed.                                      */

module.exports = function makePulseTools(deps) {
  const { port, log } = deps;
  const logger = log || console;
  const PORT = port || process.env.PORT || 4000;

  // ── Plumbing ──
  const ymdOk = (s) => /^\d{4}-\d{2}-\d{2}$/.test(String(s || ''));
  // pick_option: resolve the request and label the chosen options for the proposal card.
  async function preparePick(a, ctx) { const r = await callRoute(ctx, 'GET', '/rq/requests'); if (!r.ok) return { error: r.error }; const x = (r.data.requests || []).find(q => String(q.ref).toLowerCase() === String(a.ref || '').toLowerCase()); if (!x) return { error: `no request ${a.ref}` }; const ids = a.option_ids || []; const labels = (x.options || []).filter(o => ids.includes(o.id)).map(o => `${o.mode} ${[o.carrier, o.service].filter(Boolean).join(' ')}${o.price != null ? ' ' + o.currency + ' ' + o.price : ''}`); if (labels.length !== ids.length) return { error: 'one or more option ids are not on this request' }; return { id: x.id, labels }; }
  const mondayOf = (ymd) => {
    const d = new Date(String(ymd).slice(0, 10) + 'T00:00:00Z');
    if (isNaN(d)) return null;
    const day = (d.getUTCDay() + 6) % 7;
    d.setUTCDate(d.getUTCDate() - day);
    return d.toISOString().slice(0, 10);
  };
  const addDays = (ymd, n) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
  const isoWeek = (ymd) => {
    const d = new Date(String(ymd).slice(0, 10) + 'T00:00:00Z'); if (isNaN(d)) return '';
    const day = (d.getUTCDay() + 6) % 7; d.setUTCDate(d.getUTCDate() - day + 3);
    const ft = new Date(Date.UTC(d.getUTCFullYear(), 0, 4));
    return 'W' + (1 + Math.round(((d - ft) / 86400000 - 3 + ((ft.getUTCDay() + 6) % 7)) / 7));
  };
  // "W46", "week 46", "wk46" → the Monday of that ISO week in the given year (default: this year).
  function weekFromText(text, today) {
    const m = String(text || '').match(/\b(?:w|wk|week)\s*(\d{1,2})\b/i);
    if (!m) return null;
    const wk = Number(m[1]); if (!(wk >= 1 && wk <= 53)) return null;
    const y = Number(String(today).slice(0, 4));
    const jan4 = new Date(Date.UTC(y, 0, 4));
    const mon1 = new Date(jan4); mon1.setUTCDate(jan4.getUTCDate() - ((jan4.getUTCDay() + 6) % 7));
    mon1.setUTCDate(mon1.getUTCDate() + (wk - 1) * 7);
    return mon1.toISOString().slice(0, 10);
  }
  const num = (v) => (v === null || v === undefined || v === '' ? null : (Number.isFinite(Number(v)) ? Number(v) : v));
  const take = (arr, n) => (Array.isArray(arr) ? arr.slice(0, n) : []);
  // move_pos: the plan fingerprint seen at proposal time, checked again at the yes (a plan save replaces the week).
  const _moveFp = new Map(); setInterval(() => { const cut = Date.now() - 30 * 60 * 1000; for (const [k, v] of _moveFp) if (v.at < cut) _moveFp.delete(k); }, 5 * 60 * 1000).unref();

  // Call one of Pinpoint's own routes as the caller. Bearer token and client header travel
  // with the request so identity, role and tenancy are exactly the user's.
  async function callRoute(ctx, method, path, body) {
    const headers = { 'content-type': 'application/json', 'x-pulse-enabled': '1', 'x-pulse-tool': '1' };
    if (ctx.authorization) headers['authorization'] = ctx.authorization;
    if (ctx.internalToken) headers['x-internal-token'] = ctx.internalToken;   // the mailbox answering as Pulse
    if (ctx.apiKey) headers['x-api-key'] = ctx.apiKey;   // a client's system asking through /v1/pulse/ask: the key carries to the tools
    if (ctx.client) headers['x-pinpoint-client'] = ctx.client;
    const ac = new AbortController();
    const t = setTimeout(() => ac.abort(), ctx.timeoutMs || 12000);
    try {
      const r = await fetch(`http://127.0.0.1:${PORT}${path}`, { method, headers, body: body ? JSON.stringify(body) : undefined, signal: ac.signal });
      const text = await r.text();
      let json; try { json = JSON.parse(text); } catch (_) { json = { raw: text.slice(0, 400) }; }
      if (!r.ok) return { ok: false, status: r.status, error: (json && (json.error || json.message)) || `HTTP ${r.status}` };
      return { ok: true, status: r.status, data: json };
    } catch (e) {
      return { ok: false, status: 0, error: e.name === 'AbortError' ? 'timed out' : String(e.message || e) };
    } finally { clearTimeout(t); }
  }

  // ── Shapers: what each tool hands back to the model ──
  const shapeMovement = (c) => ({
    uid: c.consignment_uid, reference: c.reference || 'not advised', mode: c.mode, size_ft: c.size_ft || null,
    vessel: c.vessel || null, carrier: c.carrier || null, week: c.week_start, status: c.status,
    health: c.health ? { key: c.health.key, label: c.health.label, why: c.health.why, held: !!c.health.held, late_days: c.health.late ?? null, lfd_in_days: c.health.lfd_in ?? null } : null,
    eta_fc: c.eta_fc || null, transit_confirmed: !!c.transit_confirmed,
    lanes: take(c.lanes || [], 8),
    milestones: (c.milestones || []).map(m => ({ stage: m.stage, planned: String(m.planned_at || '').slice(0, 10) || null,
      actual: m.state === 'assumed' ? null : String(m.actual_at || '').slice(0, 10) || null, state: m.state })),
    terminal: c.terminal ? { lfd: c.terminal.lfd || null, holds: c.terminal.holds || [] } : null,
  });

  // ── The registry ──
  // Each tool: name, description (what the model reads), input_schema, tier, roles,
  // internalOnly, run(args, ctx). `roles` uses Pinpoint's role labels; the filter below
  // matches on the caller's org type and role.
  const TOOLS = [
    {
      name: 'get_week_status',
      description: 'Transit & Clearing rollup for one week: every movement (container or AWB) with health, confirmed milestones, terminal holds and last free day, plus the plan lanes not yet on any movement. Use for "what is at risk this week", "which lanes have no container", "how many on time".',
      input_schema: { type: 'object', properties: { week: { type: 'string', description: 'Monday YYYY-MM-DD, or "W46"' } }, required: ['week'] },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const ws = resolveWeek(a.week, ctx);
        if (!ws) return { error: 'week not understood; give a Monday date or "W46"' };
        const r = await callRoute(ctx, 'GET', `/consignments/week-status?week=${ws}`);
        if (!r.ok) return { error: r.error };
        const st = r.data;
        return {
          week: ws, iso: isoWeek(ws), source: st.source, level: st.level, sea: st.sea_count, air: st.air_count, holds: st.holds,
          last_confirmed_milestone: st.last_milestone_at || null,
          lanes_without_movement: (st.lanes || []).filter(l => !(l.consignments || []).length && !l.no_lane).map(l => ({ supplier: l.supplier, ticket: l.ticket, mode: l.freight, planned_units: l.plannedUnits })).slice(0, 25),
          movements: take((st.consignments || []).map(shapeMovement), 40),
        };
      },
    },
    {
      name: 'find_movement',
      description: 'Find a container, AWB, Zendesk ticket, vendor or PO across all weeks. Returns matching movements with their week and health. Use when a question names a reference.',
      input_schema: { type: 'object', properties: { query: { type: 'string', description: 'container number, AWB, Zendesk ticket, PO number or vendor name' } }, required: ['query'] },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const q = String(a.query || '').trim(); if (!q) return { error: 'query required' };
        const r = await callRoute(ctx, 'GET', `/consignments/find?q=${encodeURIComponent(q)}`);
        if (!r.ok) return { error: r.error };
        const hits = Array.isArray(r.data) ? r.data : (r.data.results || r.data.hits || []);
        return { query: q, matches: take(hits.map(h => ({ uid: h.consignment_uid || h.uid, reference: h.reference, mode: h.mode, week: h.week_start, iso: isoWeek(h.week_start), matched_on: h.match || h.matched_on || null, supplier: h.supplier || null, ticket: h.zendesk || h.ticket || null, health: h.health ? (h.health.label || h.health.key) : (h.status || null) })), 12) };
      },
    },
    {
      name: 'get_movement',
      description: 'Full detail of one movement by its uid (from find_movement or get_week_status): milestones planned vs confirmed, terminal status, lanes, history of changes.',
      input_schema: { type: 'object', properties: { uid: { type: 'string' } }, required: ['uid'] },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const uid = String(a.uid || '').trim(); if (!uid) return { error: 'uid required' };
        const r = await callRoute(ctx, 'GET', `/consignments/${encodeURIComponent(uid)}`);
        if (!r.ok) return { error: r.error };
        const c = r.data.consignment || r.data;
        const out = shapeMovement(c);
        if (r.data.tracking) out.tracking = r.data.tracking;
        out.events = take((c.events || []).map(e => ({ at: String(e.at || '').slice(0, 16), kind: e.kind, text: e.text })), 12);
        out.notes = take((c.notes || []).map(n => ({ at: String(n.created_at || n.at || '').slice(0, 16), by: n.author || n.by || null, text: String(n.text || n.body || '').slice(0, 300) })), 8);
        return out;
      },
    },
    {
      name: 'get_requests',
      description: 'Door-to-door requests for this client: each request (period, origins → destination, need-by date, volume, state) with its options — mode, carrier/service, container size, departs, transit days, valid-to, Price (client price, never cost), state (approximate/picked/confirmed/firm/approved/expired). Use for "what options do we have for W49", "has VelOzity come back", "which option did we pick". States: requested (waiting on carrier options), with_velozity (VelOzity is pricing or confirming), options_ready (client can simulate and pick), picked, firm (approve now), approved, declined, expired.',
      input_schema: { type: 'object', properties: { ref: { type: 'string', description: 'optional: one request by reference (RQ-…) or period label (W49)' } } },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const r = await callRoute(ctx, 'GET', '/rq/requests'); if (!r.ok) return { error: r.error };
        let list = r.data.requests || [];
        if (a.ref) { const q = String(a.ref).toLowerCase(); list = list.filter(x => String(x.ref).toLowerCase() === q || String(x.period_label).toLowerCase() === q); }
        return { requests: list.slice(0, 8).map(x => ({ ref: x.ref, period: x.period_label, origins: x.origins, destination: x.destination, need_by: x.need_by, units: x.volume && x.volume.units, expected_units: x.volume && x.volume.expected_units, supplier_notes: x.volume && x.volume.supplier_notes, state: x.client_state, source: x.source,
          options: (x.options || []).filter(o => o.state !== 'withdrawn').slice(0, 12).map(o => ({ id: o.id, mode: o.mode, carrier: o.carrier, service: o.service, container_size: o.container_size, departs: o.departs, transit_days: o.transit_days, valid_until: o.valid_until, price: o.price, currency: o.currency, price_basis: o.price_basis, state: o.state, from_history: o.kind === 'history' })) })) };
      },
    },
    {
      name: 'request_options',
      description: 'Ask VelOzity for door-to-door options for a period (sea and air), or build them from history. Needs the period (a Monday date for a week, or YYYY-MM for a month) and ideally the date the goods must be in the Sydney FC. Volume and origins are pre-filled from the plan. Creates the request; carrier partners are asked and the client is told when options are ready.',
      input_schema: { type: 'object', properties: { period_start: { type: 'string', description: 'YYYY-MM-DD (any day of the week) or YYYY-MM for a month' }, period_type: { type: 'string', enum: ['week', 'month'] }, need_by: { type: 'string', description: 'YYYY-MM-DD the goods must be in the Sydney FC' }, source: { type: 'string', enum: ['ask', 'history'], description: 'ask = fresh options from carriers (default); history = instant options from what was shipped or quoted before' }, note: { type: 'string' } }, required: ['period_start'] },
      tier: 'confirm', roles: ['admin', 'ops', 'client'], write: true,
      summary: (a) => `${a.source === 'history' ? 'Build options from history' : 'Ask VelOzity for options'} for ${a.period_type === 'month' ? a.period_start.slice(0, 7) : 'the week of ' + a.period_start}${a.need_by ? `, in FC by ${fmtShort(a.need_by)}` : ''}`,
      async run(a, ctx) {
        const type = a.period_type === 'month' || /^\d{4}-\d{2}$/.test(String(a.period_start || '')) ? 'month' : 'week';
        const start = type === 'month' ? String(a.period_start).slice(0, 7) + '-01' : String(a.period_start);
        if (!ymdOk(start)) return { error: 'period_start must be YYYY-MM-DD or YYYY-MM' };
        if (a.need_by && !ymdOk(a.need_by)) return { error: 'need_by must be YYYY-MM-DD' };
        const r = await callRoute(ctx, 'POST', '/rq/requests', { period_type: type, period_start: start, need_by: a.need_by || null, source: a.source === 'history' ? 'history' : 'ask', note: a.note ? `Pulse: ${a.note}` : null });
        if (!r.ok) return { error: r.error };
        const x = r.data; return { ok: true, receipt: `${x.ref} created for ${x.period_label} · ${x.volume && x.volume.units} units${x.no_history ? ' · no history on these lanes yet — ask VelOzity instead' : (x.source === 'history' ? ` · ${x.options_count} option(s) ready` : ` · carrier partners asked (${x.partner_links_sent})`)}`, ref: x.ref, state: x.client_state, options: x.options_count };
      },
    },
    {
      name: 'simulate',
      description: 'Run the door-to-door simulation on a request: every released option and every sea/air split, each with Price, days to the Sydney FC (P50–P90, built from lane rules plus measured slip), and the chance of being in FC by the need-by date. Supplier adjustments (fill rate, packing-list lateness) are on by default; switch one off with adjust. Returns the recommended point (cheapest that clears 80% on time), the cheapest and the fastest, and per leg the ship-by, cargo-ready-by and ex-factory-by dates that make the need-by date (VAS days included). Use for "which option should we pick", "will option B make the date", "what if we send NIR\'s POs by air".',
      input_schema: { type: 'object', properties: { ref: { type: 'string', description: 'request reference, e.g. RQ-2611-07' }, need_by: { type: 'string', description: 'optional YYYY-MM-DD to test a different date' }, adjust_off: { type: 'array', items: { type: 'string' }, description: 'supplier names whose history adjustment to switch off' }, overrides: { type: 'object', description: 'PO number → option id to force a PO onto a leg' } }, required: ['ref'] },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const r = await callRoute(ctx, 'GET', '/rq/requests'); if (!r.ok) return { error: r.error }; const x = (r.data.requests || []).find(q => String(q.ref).toLowerCase() === String(a.ref || '').toLowerCase()); if (!x) return { error: `no request ${a.ref}` };
        const adjust = {}; for (const s of (a.adjust_off || [])) adjust[String(s).trim().toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim()] = false;
        const sres = await callRoute(ctx, 'POST', `/rq/requests/${encodeURIComponent(x.id)}/simulate`, { adjust, overrides: a.overrides || {}, need_by: a.need_by || null }); if (!sres.ok) return { error: sres.error };
        const o = sres.data; const pt = (p) => ({ id: p.id, label: p.label, kind: p.kind, price: p.price, currency: p.currency, price_per_unit: p.price_per_unit, in_fc_p50: p.fc_p50, in_fc_p90: p.fc_p90, days_p50: p.days_p50, days_p90: p.days_p90, on_time_pct: p.prob, frontier: p.frontier, legs: p.legs.map(l => ({ mode: l.mode, carrier: l.carrier, pos: l.po_count, units: l.units, price: l.price, departs: l.departs, in_fc_p50: l.fc_p50, rolled_to_next_departure: l.rolled, transit_quoted: l.transit_quoted, lane_sample: l.sample && l.sample.lane, ship_by: l.dates && l.dates.p50 ? l.dates.p50.ship_by : null, ship_by_safe: l.dates && l.dates.p90 ? l.dates.p90.ship_by : null, cargo_ready_by: l.dates && l.dates.p50 ? l.dates.p50.cargo_ready_by : null, ex_factory_by: l.dates && l.dates.p50 ? l.dates.p50.ex_factory_by : null, this_departure_needs: l.dates && l.dates.this_departure })), split: p.split ? { air_pos: p.split.air_pos, sea_pos: p.split.sea_pos } : undefined });
        return { ref: o.ref, period: o.period_label, need_by: o.need_by, units: o.total_units, expected_units: o.expected_units, suppliers: o.suppliers.map(s => ({ supplier: s.supplier, fill_rate: s.fill_rate, packing_list_late_p50: s.ready_late_p50, adjust: s.adjust, confidence: s.confidence })), assumptions: o.assumptions, recommendation: o.recommendation, recommended: o.recommended, cheapest: o.cheapest, fastest: o.fastest, points: o.points.slice(0, 10).map(pt) };
      },
    },
    {
      name: 'explain_option',
      description: 'Explain one simulated point on a request (an option id or a split id from simulate): the stage-by-stage dates for the latest PO, which POs roll to a later departure and why, the lane sample behind the transit, and the chance of making the date. Use for "why does option C make the date and B not", "what is holding the sea leg back".',
      input_schema: { type: 'object', properties: { ref: { type: 'string' }, point_id: { type: 'string', description: 'option id, or sea+air split id, from simulate' } }, required: ['ref', 'point_id'] },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const r = await callRoute(ctx, 'GET', '/rq/requests'); if (!r.ok) return { error: r.error }; const x = (r.data.requests || []).find(q => String(q.ref).toLowerCase() === String(a.ref || '').toLowerCase()); if (!x) return { error: `no request ${a.ref}` };
        const sres = await callRoute(ctx, 'POST', `/rq/requests/${encodeURIComponent(x.id)}/simulate`, {}); if (!sres.ok) return { error: sres.error };
        const p = (sres.data.points || []).find(q => q.id === a.point_id); if (!p) return { error: `no point ${a.point_id} on ${a.ref}; ids: ${(sres.data.points || []).map(q => q.id).join(', ')}` };
        return { ref: x.ref, point: p.label, price: p.price, currency: p.currency, in_fc_p50: p.fc_p50, in_fc_p90: p.fc_p90, on_time_pct: p.prob, need_by: sres.data.need_by,
          legs: p.legs.map(l => { const latest = l.pos.slice().sort((u, v) => (v.p50.fc > u.p50.fc ? 1 : -1))[0]; return { mode: l.mode, carrier: l.carrier, service: l.service, pos: l.po_count, units: l.units, price: l.price, basis: l.basis, explain: l.explain, lane_sample: l.sample, rolled_pos: l.pos.filter(q => q.p50.rolled > 0).map(q => ({ po: q.po, supplier: q.supplier, departures_missed: q.p50.rolled })),
            latest_po: latest ? { po: latest.po, supplier: latest.supplier, due: latest.due, on_time_pct: latest.prob == null ? null : Math.round(latest.prob * 100), p50: latest.p50, p90: latest.p90 } : null, at_risk_pos: l.pos.filter(q => q.prob != null && q.prob < 0.5).map(q => q.po) }; }) };
      },
    },
    {
      name: 'pick_option',
      description: 'Pick one or more released options on a door-to-door request (a split is two picks). Picking asks VelOzity to confirm the price; the client approves once it is firm. Option ids come from get_requests.',
      input_schema: { type: 'object', properties: { ref: { type: 'string', description: 'request reference, e.g. RQ-2611-07' }, option_ids: { type: 'array', items: { type: 'string' } } }, required: ['ref', 'option_ids'] },
      tier: 'confirm', roles: ['admin', 'ops', 'client'], write: true,
      summary: (a, pre) => `Pick ${pre && pre.labels ? pre.labels.join(' + ') : (a.option_ids || []).length + ' option(s)'} on ${a.ref} and ask VelOzity to confirm the price`,
      prepare: preparePick,
      async run(a, ctx) {
        const pre = await preparePick(a, ctx); if (pre.error) return pre;
        const r = await callRoute(ctx, 'POST', `/rq/requests/${encodeURIComponent(pre.id)}/pick`, { option_ids: a.option_ids });
        if (!r.ok) return { error: r.error };
        return { ok: true, receipt: `Picked ${pre.labels.join(' + ')} on ${a.ref} — VelOzity is confirming the price${r.data.confirm_links_sent ? '' : ' (no carrier link sent; VelOzity will confirm by hand)'}`, state: r.data.client_state };
      },
    },
    {
      name: 'get_signals',
      description: 'Measured performance over the last 26 weeks, computed nightly from Pinpoint records (never estimated): per supplier — fill rate (units applied vs planned), PO received/on-time/late/short rates, readiness lateness (packing list vs plan, median and P90), delivery accuracy (over_pct and under_pct are units above/below plan as a share of plan; accuracy_rate is POs within the tolerance), compliance from the Exception log (nc_rate = share of received POs with an incident, nc_units_per_1000 reworked units, nc_cartons_per_100 carton failures, nc_top_category the recurring issue), trend and confidence; per lane (by mode, carrier, supplier) — achieved transit P50/P90 vs quoted, door-to-door P50/P90, slip per stage and the slowest stage; weekly volume baseline per mode; price per unit/kg/container per week. Use it for "how reliable is X", "how long does Y really take", "what should we expect", or anything predictive. Quote the figures with their sample size; say "not enough history" when confidence is none. Never do the arithmetic yourself.',
      input_schema: { type: 'object', properties: { supplier: { type: 'string', description: 'optional: one supplier to focus on (partial name ok)' }, mode: { type: 'string', enum: ['Sea', 'Air'], description: 'optional: lanes of one mode' } } },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const r = await callRoute(ctx, 'GET', '/signals/overview');
        if (!r.ok) return { error: r.error };
        const o = r.data; const q = String(a.supplier || '').trim().toLowerCase();
        const pick = (s) => ({ supplier: s.supplier, weeks: s.weeks, pos: s.pos, fill_rate: s.fill_rate, fill_rate_recent: s.fill_rate_recent, received_rate: s.received_rate, on_time_rate: s.on_time_rate, late_days_p50: s.late_days_p50, late_days_p90: s.late_days_p90, short_rate: s.short_rate, ready_on_time_rate: s.ready_on_time_rate, ready_late_p50: s.ready_late_p50, ready_late_p90: s.ready_late_p90, over_pct: s.over_pct, under_pct: s.under_pct, accuracy_rate: s.accuracy_rate, tolerance_pct: s.tolerance_pct, nc_incidents: s.nc_incidents, nc_rate: s.nc_rate, nc_units_per_1000: s.nc_units_per_1000, nc_cartons_per_100: s.nc_cartons_per_100, nc_top_category: s.nc_top_category, nc_open: s.nc_open, trend: s.trend, confidence: s.confidence });
        const suppliers = (o.suppliers || []).filter(s => !q || s.supplier.toLowerCase().includes(q)).slice(0, q ? 5 : 12).map(pick);
        const lanes = (o.lanes || []).filter(l => !a.mode || l.mode === a.mode).filter(l => !q || l.grain !== 'supplier' || String(l.supplier || '').toLowerCase().includes(q)).slice(0, 20)
          .map(l => ({ grain: l.grain, mode: l.mode, carrier: l.carrier, supplier: l.supplier, movements: l.n, transit_p50: l.transit_p50, transit_p90: l.transit_p90, quoted_p50: l.quoted_p50, slip_vs_quote_p50: l.slip_p50, d2d_p50: l.d2d_p50, d2d_p90: l.d2d_p90, slowest_stage: l.slowest_stage, stage_slip: l.stage, confidence: l.confidence }));
        const price = (o.price || []).slice(-8);
        return { computed_at: o.computed_at, window_weeks: o.window_weeks, minimums: o.minimums, suppliers, lanes, volume_baseline: o.volume_baseline, price_recent_weeks: price };
      },
    },
    {
      name: 'get_products',
      description: 'Which products (PO x SKU lines from the weekly plan, with brand, department, description, colour, size, style) are delayed, on time, delivered or not yet booked, judged against the planned FC receipt date of the consignment carrying them. Defaults to the last four plan weeks. Returns period tiles (lines and units per status, on-time units %, days late median/max), why_late (the top reasons behind the late units, read off the legs of each movement — vessel departed late, longer on the water, held at the terminal, and so on — with the product types on each), the delayed lines (worst first), and brand → department roll-ups. Use for "what is late", "is SKU X delayed", "how is brand Y tracking", "what lands this week". Weeks before the consignment cut-over have no movement model and report as untracked. Only the current client\'s data is ever returned.',
      input_schema: { type: 'object', properties: {
        from: { type: 'string', description: 'optional: first plan week, YYYY-MM-DD (defaults to three weeks ago)' },
        to: { type: 'string', description: 'optional: last plan week, YYYY-MM-DD (defaults to this week)' },
        status: { type: 'string', enum: ['delayed', 'on_time', 'delivered', 'not_booked', 'untracked'], description: 'optional: only lines in this status (delayed includes delivered-late)' },
        q: { type: 'string', description: 'optional: text match on SKU, PO, description, brand, department, colour, size, style, supplier, ticket or container/AWB' },
        supplier: { type: 'string', description: 'optional: exact supplier name' }, brand: { type: 'string', description: 'optional: exact brand' }, department: { type: 'string', description: 'optional: exact department code' },
      } },
      tier: 'read', roles: ['admin', 'ops', 'client'],
      async run(a, ctx) {
        const p = new URLSearchParams(); for (const k of ['from', 'to', 'status', 'q', 'supplier', 'brand', 'department']) if (a[k]) p.set(k, String(a[k]));
        const r = await callRoute(ctx, 'GET', '/products/status' + (p.toString() ? '?' + p : ''));
        if (!r.ok) return { error: r.error };
        const d = r.data;
        const line = (i) => ({ week: i.week_start, po: i.po, sku: i.sku, description: i.description, brand: i.brand, department: i.department, colour: i.colour || undefined, size: i.size || undefined, supplier: i.supplier, freight: i.freight,
          planned_units: i.planned_units, applied_units: i.applied_units, status: i.status, delivered_late: i.delivered_late || undefined, days_late: i.days_late, planned_fc: i.planned_fc, current_fc: i.current_fc, actual_fc: i.actual_fc, why_late: i.reason || undefined, reference: i.movement && i.movement.reference || undefined });
        const items = d.items || [];
        const worst = items.filter(i => i.status === 'delayed' || (i.status === 'delivered' && i.delivered_late)).sort((x, y) => (y.days_late || 0) - (x.days_late || 0) || y.planned_units - x.planned_units);
        const shown = (a.status || a.q || a.supplier || a.brand || a.department) ? items.slice(0, 40) : worst.slice(0, 25);
        return { from: d.from, to: d.to, weeks: d.weeks, weeks_without_plan: d.weeks_no_plan, cutover_week: d.cutover_week, summary: d.summary, total_lines: d.total_lines, total_units: d.total_units,
          matched_lines: items.length, lines_shown: shown.length, has_more: shown.length < items.length, lines: shown.map(line),
          why_late: (d.reasons || []).map(r => ({ reason: r.label, because: r.why, units: r.units, lines: r.lines, days_late_median: r.days_median, movements: r.movements.slice(0, 6), product_types: r.categories.slice(0, 6).map(c => c.category + ' ' + c.units + ' u') })),
          by_brand: (d.groups || []).slice(0, 12).map(g => ({ brand: g.brand, lines: g.lines, units: g.units, delayed_units: g.delayed.units + g.delivered_late.units, on_time_units_pct: g.on_time_units_pct, departments: (g.departments || []).slice(0, 6).map(x => ({ department: x.department, units: x.units, delayed_units: x.delayed.units + x.delivered_late.units })) })) };
      },
    },
    {
      name: 'get_bookings',
      description: 'Bookings the client has asked for (GRBA-style door-to-door): reference, status (draft / requested — being priced / released — price with the client to accept / confirmed — in the plan / cancelled), mode and load type, pickups with goods-ready dates, delivery address, lines and units, the plan week once confirmed, and the price once set. Use for "where is my booking", "what has GRBA asked for", "what is waiting on us". Cost and the forwarder are never included for a client; for VelOzity staff the server includes cost so margin questions can be answered. Only the current client\'s bookings are ever returned.',
      input_schema: { type: 'object', properties: { status: { type: 'string', enum: ['draft', 'requested', 'quoted', 'confirmed', 'cancelled'], description: 'optional: only this status' }, ref: { type: 'string', description: 'optional: one booking by reference (BK-2612-001) for its full detail' } } },
      tier: 'read', roles: ['admin', 'ops', 'client'],
      async run(a, ctx) {
        const r = await callRoute(ctx, 'GET', '/bookings' + (a.status ? '?status=' + encodeURIComponent(a.status) : ''));
        if (!r.ok) return { error: r.error === 'not_found' ? 'Bookings are not switched on for this client.' : r.error };
        const list = r.data.bookings || [];
        const brief = (b) => ({ ref: b.ref, status: b.status, mode: b.mode, load_type: b.load_type || undefined, equipment: b.equipment && b.equipment.length ? b.equipment.map(e => e.qty + 'x' + e.size_ft).join(', ') : undefined, goods_ready: b.goods_ready_date, need_by: b.need_by_date, week: b.week_start || undefined, pickups: b.pickups_n, lines: b.lines_n, units: b.units, cartons: b.cartons, cbm: b.cbm, deliver_to: b.delivery ? [b.delivery.name, b.delivery.city].filter(Boolean).join(', ') : undefined, price_usd: b.price_amount == null ? undefined : b.price_amount, cost_usd: roleKey(ctx) === 'admin' && b.cost_amount != null ? b.cost_amount : undefined });
        if (a.ref) { const hit = list.find(b => String(b.ref).toUpperCase() === String(a.ref).toUpperCase()); if (!hit) return { error: `No booking ${a.ref} for this client.` };
          const d = await callRoute(ctx, 'GET', '/bookings/' + hit.id); if (!d.ok) return { error: d.error }; const b = d.data.booking;
          return { ...brief(b), pickups: b.pickups.map(p => ({ where: [p.address && p.address.name, p.address && p.address.city].filter(Boolean).join(', '), ready: p.ready_date, note: p.ready_note || undefined })), delivery: b.delivery, lines: b.lines.slice(0, 40).map(l => ({ po: l.po_number, sku: l.sku_code, description: l.description, type: l.product_type, units: l.units, cartons: l.cartons })), ports: [b.origin_port, b.dest_port].filter(Boolean).join(' -> ') || undefined, notes: b.notes || undefined, price_note: b.price_note || undefined, history: (b.events || []).slice(-6).map(e => `${String(e.at).slice(0, 10)} ${e.to_status}: ${e.detail || ''}`), still_needed: d.data.submit_errors && d.data.submit_errors.length ? d.data.submit_errors : undefined }; }
        return { count: list.length, has_more: list.length > 30, bookings: list.slice(0, 30).map(brief), counts: Object.fromEntries(['requested', 'quoted', 'draft', 'confirmed', 'cancelled'].map(k => [k, list.filter(b => b.status === k).length])) };
      },
    },
    // ── Drop 8a: the pages added since Pulse learned the dashboard — Operations, Pickups, the pricing
    //    desk (VelOzity only), Performance and Duty & taxes. Every list carries count / has_more so Pulse
    //    says "40 of 370" instead of implying it saw everything. ──
    {
      name: 'get_operations',
      description: 'The Operations board for a bookings client: every confirmed booking not long delivered, with its container / bill or AWB (or what is still missing), the six stages (picked up, at port, departed, arrived, cleared, delivered) planned vs actual, the current stage, expected delivery against the need-by date, what is still open (collect, container, mbl, a milestone to confirm) and state (booked / on_time / at_risk / late / delivered). Ask with ref for one booking in full.',
      input_schema: { type: 'object', properties: { ref: { type: 'string', description: 'optional: one booking (BK-2612-003) in full' }, state: { type: 'string', enum: ['late', 'at_risk', 'on_time', 'booked', 'delivered'], description: 'optional: only this state' }, open_only: { type: 'boolean', description: 'optional: only bookings with something still to do' } } },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const r = await callRoute(ctx, 'GET', ctx.isPartner ? '/partner/ops/bookings' : '/bookings/ops');
        if (!r.ok) return { error: r.status === 404 || r.status === 403 ? 'Operations is not switched on here.' : r.error };
        let list = r.data.bookings || [];
        const row = (b) => ({ ref: b.ref, state: b.state, mode: b.mode, load_type: b.load_type || undefined, suppliers: take(b.suppliers, 4), origin: b.origin, dest: b.dest, units: b.units, need_by: b.need_by_date, expected_delivery: b.expected_delivery, days_vs_need_by: b.days_vs_need_by,
          references: (b.consignments || []).map(c => c.reference || c.mbl).filter(Boolean), tracking: (b.consignments || []).map(c => c.tracking).filter(Boolean)[0] || undefined,
          stage: (b.stages || [])[b.current] ? b.stages[b.current].label : 'delivered', last: b.last_event ? b.last_event.label + ' ' + String(b.last_event.at || '').slice(0, 10) : undefined, open: b.open && b.open.length ? b.open : undefined });
        if (a.ref) { const hit = list.find(b => String(b.ref).toUpperCase() === String(a.ref).toUpperCase()); if (!hit) return { error: `No confirmed booking ${a.ref} on the board.` };
          return { ...row(hit), stages: (hit.stages || []).map(s => ({ stage: s.label, planned: s.planned || null, actual: s.actual || null, overdue: !!s.overdue, source: s.source || undefined })), consignments: hit.consignments }; }
        if (a.state) list = list.filter(b => b.state === a.state); if (a.open_only) list = list.filter(b => b.open && b.open.length);
        const order = { late: 0, at_risk: 1, on_time: 2, booked: 3, delivered: 4 }; list.sort((x, y) => (order[x.state] ?? 9) - (order[y.state] ?? 9) || String(x.need_by_date || '9').localeCompare(String(y.need_by_date || '9')));
        return { today: r.data.today, count: list.length, has_more: list.length > 30, bookings: take(list, 30).map(row), by_state: Object.fromEntries(Object.keys(order).map(k => [k, list.filter(b => b.state === k).length])) };
      },
    },
    {
      name: 'get_pickups',
      description: 'Every collection across live bookings: supplier and city, goods-ready date, collected date (and whether it was on the day, late, still to come or at risk — the day has passed and nothing is recorded), units and cartons, documents complete or not, and the booking it belongs to. Tiles: due this week, overdue, collected in the last 30 days, on-the-day %, average slip.',
      input_schema: { type: 'object', properties: { state: { type: 'string', enum: ['at_risk', 'booked', 'late', 'on_time', 'not_accepted'], description: 'optional: only this state' }, supplier: { type: 'string', description: 'optional: text match on the supplier' }, ref: { type: 'string', description: 'optional: one booking' } } },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const r = await callRoute(ctx, 'GET', ctx.isPartner ? '/partner/ops/pickups' : '/bookings/pickups');
        if (!r.ok) return { error: r.status === 404 || r.status === 403 ? 'Pickups are not switched on here.' : r.error };
        let rows = r.data.pickups || [];
        if (a.state) rows = rows.filter(p => p.state === a.state); if (a.supplier) { const q = String(a.supplier).toLowerCase(); rows = rows.filter(p => String(p.supplier || '').toLowerCase().includes(q)); } if (a.ref) rows = rows.filter(p => String(p.ref).toUpperCase() === String(a.ref).toUpperCase());
        const order = { at_risk: 0, late: 1, booked: 2, on_time: 3, not_accepted: 4 }; rows.sort((x, y) => (order[x.state] ?? 9) - (order[y.state] ?? 9) || String(x.ready_date || '9').localeCompare(String(y.ready_date || '9')));
        return { today: r.data.today, tiles: r.data.tiles, count: rows.length, has_more: rows.length > 40, pickups: take(rows, 40).map(p => ({ ref: p.ref, supplier: p.supplier, city: [p.city, p.country].filter(Boolean).join(', '), state: p.state, ready: p.ready_date, collected: p.collected_at || null, days_vs_ready: p.days_vs_ready, units: p.units, cartons: p.cartons, documents: p.documents ? `${p.documents.done}/${p.documents.required}` : undefined, need_by: p.need_by_date, note: p.ready_note || p.collected_note || undefined })) };
      },
    },
    {
      name: 'get_pricing_queue',
      description: 'VelOzity only — the pricing desk: bookings waiting for a price (requested), priced but not yet released, and released and waiting for the client to accept. For each: reference, mode and load, lanes, units, goods-ready and need-by, days waiting, our cost (and the partner) where it is in, the price and margin where set. Never for a client.',
      input_schema: { type: 'object', properties: { stage: { type: 'string', enum: ['to_price', 'to_release', 'with_client'], description: 'optional: one stage of the desk' } } },
      tier: 'read', roles: ['admin'], internalOnly: true,
      async run(a, ctx) {
        const r = await callRoute(ctx, 'GET', '/bookings');
        if (!r.ok) return { error: r.error };
        const t = ctx.today || new Date().toISOString().slice(0, 10); const days = (d) => d ? Math.round((new Date(t + 'T00:00:00Z') - new Date(String(d).slice(0, 10) + 'T00:00:00Z')) / 86400000) : null;
        const stageOf = (b) => b.status === 'requested' ? 'to_price' : b.status === 'quoted' ? 'to_release' : b.status === 'released' ? 'with_client' : null;
        let list = (r.data.bookings || []).filter(b => stageOf(b)); if (a.stage) list = list.filter(b => stageOf(b) === a.stage);
        const margin = (b) => b.price_amount != null && b.cost_amount != null && b.price_amount > 0 ? Math.round((b.price_amount - b.cost_amount) / b.price_amount * 1000) / 10 : undefined;
        list.sort((x, y) => (days(y.created_at) || 0) - (days(x.created_at) || 0));
        return { today: t, count: list.length, has_more: list.length > 30, by_stage: { to_price: list.filter(b => stageOf(b) === 'to_price').length, to_release: list.filter(b => stageOf(b) === 'to_release').length, with_client: list.filter(b => stageOf(b) === 'with_client').length },
          bookings: take(list, 30).map(b => ({ ref: b.ref, stage: stageOf(b), mode: b.mode, load_type: b.load_type || undefined, equipment: b.equipment && b.equipment.length ? b.equipment.map(e => e.qty + 'x' + e.size_ft).join(', ') : undefined, units: b.units, cbm: b.cbm, goods_ready: b.goods_ready_date, need_by: b.need_by_date, days_waiting: days(b.created_at), requested: String(b.created_at || '').slice(0, 10),
            options: b.options_n > 1 ? `${b.options_n} (${b.options_priced} priced${b.options_held ? ', ' + b.options_held + ' on hold' : ''})` : undefined, cost_usd: b.cost_amount == null ? undefined : b.cost_amount, partner: b.partner_name || undefined, price_usd: b.price_amount == null ? undefined : b.price_amount, margin_pct: margin(b), released: b.released_at ? String(b.released_at).slice(0, 10) : undefined })) };
      },
    },
    {
      name: 'get_lane_costs',
      description: 'VelOzity admins only — pricing intelligence for one booking on the desk: the partner\'s options with cost per unit and how each compares with the partner\'s recent costs on the same lane, what this client (and all clients) usually pay per unit on the lane, transit quoted vs achieved, margin achieved over 90 days, release→accept rate, RFQ turnaround, plus Pulse\'s internal note. Use it to answer "is this cost fair", "where is the room", "which option will they pick".',
      input_schema: { type: 'object', properties: { ref: { type: 'string', description: 'booking reference' } }, required: ['ref'] },
      tier: 'read', roles: ['admin'], internalOnly: true,
      async run(a, ctx) {
        const list = await callRoute(ctx, 'GET', '/bookings'); if (!list.ok) return { error: list.error };
        const hit = (list.data.bookings || []).find(b => String(b.ref).toUpperCase() === String(a.ref || '').toUpperCase()); if (!hit) return { error: `No booking ${a.ref}.` };
        const [ins, full] = await Promise.all([callRoute(ctx, 'GET', '/bookings/' + hit.id + '/insights'), callRoute(ctx, 'GET', '/bookings/' + hit.id)]);
        if (!ins.ok) return { error: ins.error }; const b = full.ok ? full.data.booking : {};
        return { ref: hit.ref, status: hit.status, need_by: hit.need_by_date, options: (b.options || []).map(o => ({ id: o.id, label: o.label, carrier: o.carrier || undefined, cost_usd: o.cost_amount, transit_days: o.transit_days, lands: o.plan && o.plan.lands, days_before_need_by: o.plan && o.plan.days_before_need_by, price_usd: o.price_amount == null ? undefined : o.price_amount, margin_pct: o.margin_pct == null ? undefined : o.margin_pct, hold: o.hold || undefined, recommended: o.recommended || undefined })), insights: ins.data.insights, pulse_internal_note: b.pulse_note_internal || undefined, client_note: b.pulse_note_client || undefined };
      },
    },
    {
      name: 'get_performance',
      description: 'Reports & Insights → Performance for a bookings client: what was measured over the last months — delivered bookings and units, on time in full %, door-to-door median days, fill, pickups on the day %, the misses with why (supplier / carrier / clearance / delivery / plan), supplier grades (on-the-day %, slip, documents) and lane results against the promise.',
      input_schema: { type: 'object', properties: { months: { type: 'integer', description: 'optional: how many months back (default 6, max 12)' }, supplier: { type: 'string', description: 'optional: text match on one supplier' } } },
      tier: 'read', roles: ['admin', 'ops', 'client'],
      async run(a, ctx) {
        const m = Math.max(1, Math.min(12, Number(a.months) || 6));
        const r = await callRoute(ctx, 'GET', '/bookings/performance?months=' + m);
        if (!r.ok) return { error: r.status === 404 || r.status === 403 ? 'Performance is not switched on here.' : r.error };
        const d = r.data; let sup = d.suppliers || []; if (a.supplier) { const q = String(a.supplier).toLowerCase(); sup = sup.filter(s => String(s.supplier || '').toLowerCase().includes(q)); }
        return { summary: d.summary, months: (d.series || []).map(s => ({ month: s.label, otif_pct: s.otif_pct, delivered_bookings: s.delivered_bookings, delivered_units: s.delivered_units, d2d_median: s.d2d_median, pickups: s.pickups, pickup_on_day_pct: s.pickup_on_day_pct })),
          misses: { count: (d.misses || []).length, has_more: (d.misses || []).length > 12, items: take(d.misses, 12).map(x => ({ ref: x.ref, delivered: x.delivered, late_days: x.late_days, units: x.units, why: x.why && x.why.kind, detail: x.why && x.why.text })) },
          suppliers: { count: sup.length, has_more: sup.length > 20, items: take(sup, 20).map(s => ({ supplier: s.supplier, city: s.city, grade: s.grade, pickups: s.pickups, on_the_day_pct: s.on_the_day_pct, avg_slip_days: s.avg_slip_days, worst_slip_days: s.worst_slip_days, documents_complete_pct: s.documents_complete_pct, trend: s.trend })) },
          lanes: take(d.lanes, 12).map(l => ({ lane: l.origin + ' → ' + l.dest, mode: l.mode, bookings: l.bookings, delivered: l.delivered, on_time_pct: l.on_time_pct, d2d_median: l.d2d_median, promise_days: l.promise_days, vs_promise: l.vs_promise })) };
      },
    },
    {
      name: 'get_duty',
      description: 'Duty & taxes on a bookings client\'s live bookings: for each, the duty & taxes estimate on the price (charged at cost on clearance) alongside freight and the pickup-clearance-delivery line, with the HS codes and origins behind it when asked for one booking. Use for "what duty am I paying", "which booking carries the most duty", "is duty estimated on BK-…".',
      input_schema: { type: 'object', properties: { ref: { type: 'string', description: 'optional: one booking for the line-level estimate' } } },
      tier: 'read', roles: ['admin', 'ops', 'client'],
      async run(a, ctx) {
        const r = await callRoute(ctx, 'GET', '/bookings'); if (!r.ok) return { error: r.error };
        const live = (r.data.bookings || []).filter(b => ['released', 'confirmed'].includes(b.status) && b.price_amount != null);
        const lineOf = (b, k) => { let L = b.price_lines_list || b.price_lines; if (typeof L === 'string') { try { L = JSON.parse(L); } catch (_) { L = null; } } L = (L && L.lines) || L; const x = Array.isArray(L) ? L.find(l => l.key === k) : null; return x ? x.amount : undefined; };
        if (a.ref) { const hit = live.find(b => String(b.ref).toUpperCase() === String(a.ref).toUpperCase()); if (!hit) return { error: `No priced booking ${a.ref}.` };
          const d = await callRoute(ctx, 'GET', '/bookings/' + hit.id); if (!d.ok) return { error: d.error }; const b = d.data.booking; const est = d.data.duty_estimate || null;
          return { ref: b.ref, status: b.status, price_usd: b.price_amount, freight_usd: lineOf(b, 'freight'), duty_usd: lineOf(b, 'duty'), other_usd: lineOf(b, 'other'), estimate: est ? { totals: est.totals, currency: est.currency, gst_pct: est.gst_pct, complete: est.complete, missing: take(est.missing, 10), lines: take(est.lines, 20).map(l => ({ line: l.line, sku: l.sku_code, hs: l.hs_code, origin: l.origin, units: l.units, value: l.value, rate_pct: l.rate_pct, agreement: l.agreement || undefined, duty: l.duty })), basis: est.basis } : undefined }; }
        const rows = live.map(b => ({ ref: b.ref, status: b.status, mode: b.mode, price_usd: b.price_amount, duty_usd: lineOf(b, 'duty'), freight_usd: lineOf(b, 'freight'), need_by: b.need_by_date })).sort((x, y) => (y.duty_usd || 0) - (x.duty_usd || 0));
        return { count: rows.length, has_more: rows.length > 30, total_duty_usd: Math.round(rows.reduce((s, x) => s + (x.duty_usd || 0), 0)), bookings: take(rows, 30), note: 'Duty & taxes are estimates on the price; they are charged at cost on clearance.' };
      },
    },
    {
      name: 'draft_booking',
      description: 'Make a DRAFT booking for a door-to-door client from what the person has said: pickups (supplier name as in the address book, goods-ready date), lines (SKU or description, units, optional PO), delivery (address name, optional need-by date), mode (Sea or Air; sea load FCL with containers, or LCL). Nothing is submitted: the draft appears on the Bookings page for the person to review and submit. Returns the reference, the estimated dated plan and what is still missing. The person must approve before it runs.',
      input_schema: { type: 'object', properties: {
        pickups: { type: 'array', items: { type: 'object', properties: { supplier: { type: 'string', description: 'supplier / pickup address name as in the address book' }, ready_date: { type: 'string', description: 'YYYY-MM-DD the goods are ready' }, note: { type: 'string' } }, required: ['supplier'] } },
        lines: { type: 'array', items: { type: 'object', properties: { sku: { type: 'string' }, description: { type: 'string' }, units: { type: 'number' }, po: { type: 'string' }, supplier: { type: 'string', description: 'which pickup this line is collected from, if more than one' } } } },
        delivery: { type: 'string', description: 'delivery address name as in the address book; the DC if omitted and there is only one' },
        need_by: { type: 'string', description: 'YYYY-MM-DD the goods are needed by' },
        mode: { type: 'string', enum: ['Sea', 'Air'] }, load_type: { type: 'string', enum: ['FCL', 'LCL'] },
        containers: { type: 'array', items: { type: 'object', properties: { size: { type: 'string', enum: ['20GP', '40GP', '40HQ', '45HQ'] }, qty: { type: 'number' } } } },
        notes: { type: 'string' } }, required: ['pickups', 'lines'] },
      tier: 'confirm', roles: ['admin', 'ops', 'client'], write: true,
      summary: (a) => `Draft a ${a.mode || 'sea'} booking: ${(a.lines || []).map(l => `${l.units ? l.units + ' × ' : ''}${l.sku || l.description || 'goods'}`).join(', ')} from ${(a.pickups || []).map(p => p.supplier).join(' + ')}${a.need_by ? `, needed by ${a.need_by}` : ''}`,
      async run(a, ctx) {
        const ad = await callRoute(ctx, 'GET', '/bookings/addresses'); if (!ad.ok) return { error: ad.error === 'not_found' ? 'Bookings are not switched on for this client.' : ad.error };
        const addrs = ad.data.addresses || []; const key = (x) => String(x || '').toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim();
        const find = (name, kinds) => { const k = key(name); if (!k) return null; const pool = addrs.filter(x => kinds.includes(x.kind) || x.kind === 'both'); return pool.find(x => key(x.name) === k || key(x.company) === k) || pool.find(x => key(x.name).includes(k) || k.includes(key(x.name))) || null; };
        const missing = []; const pickups = [];
        for (const p of (a.pickups || [])) { const hit = find(p.supplier, ['pickup']); if (!hit) { missing.push(`supplier "${p.supplier}" is not in the address book — add it under Catalogue → Suppliers (name, address, contact e-mail)`); continue; } pickups.push({ id: 'p' + (pickups.length + 1), address_id: hit.id, ready_date: p.ready_date && ymdOk(p.ready_date) ? p.ready_date : null, ready_note: p.note || null, _name: hit.name }); }
        if (!pickups.length) return { error: 'No pickup could be matched. ' + missing.join('; ') };
        let delivery = null; const dels = addrs.filter(x => x.kind === 'delivery' || x.kind === 'both'); if (a.delivery) delivery = find(a.delivery, ['delivery']); if (!delivery && dels.length === 1) delivery = dels[0]; if (!delivery) missing.push(a.delivery ? `delivery address "${a.delivery}" is not in the address book` : `which delivery address (${dels.map(d => d.name).join(', ') || 'none in the address book yet'})`);
        const pr = await callRoute(ctx, 'GET', '/bookings/products'); const products = pr.ok ? (pr.data.products || []) : [];
        const lines = (a.lines || []).map(l => { const k = key(l.sku || l.description); const prod = products.find(x => key(x.sku_code) === k || key(x.description) === k) || products.find(x => k && (key(x.description).includes(k) || key(x.sku_code).includes(k))) || null;
          const pk = l.supplier ? pickups.find(p => key(p._name) === key(l.supplier) || key(p._name).includes(key(l.supplier))) : (prod && prod.address_id ? pickups.find(p => p.address_id === prod.address_id) : null);
          return { pickup_id: (pk || pickups[0]).id, po_number: l.po || null, sku_code: l.sku || (prod && prod.sku_code) || null, description: l.description || (prod && prod.description) || null, product_type: prod ? prod.product_type : null, brand: prod ? prod.brand : null, units: l.units != null ? Number(l.units) : null,
            cartons: prod && prod.units_per_carton && l.units ? Math.ceil(l.units / prod.units_per_carton) : null, weight_kg: prod && prod.kg_per_unit && l.units ? Math.round(prod.kg_per_unit * l.units * 10) / 10 : null, cbm: prod && prod.cbm_per_unit && l.units ? Math.round(prod.cbm_per_unit * l.units * 100) / 100 : null, _known: !!prod }; });
        if (!lines.length) missing.push('at least one line (what, and how many units)'); for (const l of lines) if (!l.units) missing.push(`units for ${l.sku_code || l.description || 'the line'}`);
        const mode = a.mode === 'Air' ? 'Air' : 'Sea'; const load = mode === 'Sea' ? (a.load_type === 'LCL' ? 'LCL' : 'FCL') : null;
        const equipment = mode === 'Sea' && load === 'FCL' ? ((a.containers || []).length ? a.containers.map(c => ({ size_ft: c.size, qty: Number(c.qty) || 1 })) : [{ size_ft: '40HQ', qty: 1 }]) : [];
        // pickup ids on the booking are its own: map address → the pickup index the route assigns (by address_id order)
        const body = { mode, load_type: load, equipment, need_by_date: a.need_by && ymdOk(a.need_by) ? a.need_by : null, delivery_address_id: delivery ? delivery.id : null, pickups: pickups.map(p => ({ id: p.id, address_id: p.address_id, ready_date: p.ready_date, ready_note: p.ready_note })), lines: lines.map(l => { const { _known, ...rest } = l; return rest; }), notes: a.notes ? `Booked with Pulse. ${a.notes}` : 'Booked with Pulse.' };
        const r = await callRoute(ctx, 'POST', '/bookings', body); if (!r.ok) return { error: r.error };
        const b = r.data.booking; let plan = null; try { const pl = await callRoute(ctx, 'GET', '/bookings/' + b.id + '/plan'); if (pl.ok) plan = pl.data.plan; } catch (_) {}
        const still = [...missing, ...((r.data.submit_errors || []).filter(x => !missing.some(m => m.includes(x))))];
        return { ok: true, receipt: `${b.ref} drafted — ${lines.length} line${lines.length === 1 ? '' : 's'}, ${lines.reduce((x, l) => x + (l.units || 0), 0)} units, ${pickups.length} pickup${pickups.length === 1 ? '' : 's'}${still.length ? ' · still needed: ' + still.join('; ') : ' · ready to submit'}`,
          ref: b.ref, status: b.status, unknown_products: lines.filter(l => !l._known).map(l => l.sku_code || l.description), still_needed: still,
          plan: plan && plan.stages ? { estimated: true, stages: plan.stages.map(s => ({ stage: s.label, date: s.date })), lands: (plan.stages.slice(-1)[0] || {}).date, in_time: plan.need_by ? !plan.late : null, transit_days: plan.transit_days } : null,
          next: still.length ? 'Fill in what is still needed on the Bookings page, then submit.' : 'Review it on the Bookings page and submit; VelOzity prices it from there.' };
      },
    },
    {
      name: 'get_quote_intel',
      description: 'Pricing intelligence for one air quote (internal only): partner cost against the vendor\'s history, the client\'s usual sell per kg and per unit, the win curve by price position, the ceiling (lowest price the client has declined), and priced options — rate card, hold the average, best expected margin — each with sell, markup, gross margin, /kg and win likelihood. Use it for "what should we charge", "is this a margin opportunity", "what if we go 20%". Never do the arithmetic yourself; quote these figures. Sell and margin figures are never for the client or the partner.',
      input_schema: { type: 'object', properties: { ref: { type: 'string', description: 'quote reference like AQ-2611-003, or the quote id' } }, required: ['ref'] },
      tier: 'read', roles: ['admin'], internalOnly: true,
      async run(a, ctx) {
        const ref = String(a.ref || '').trim(); if (!ref) return { error: 'ref required' };
        const r = await callRoute(ctx, 'GET', `/air-quotes/intel?ref=${encodeURIComponent(ref)}`);
        if (!r.ok) return { error: r.error };
        const i = r.data.intel || r.data;
        // Trim what the model does not need to reason with.
        return { quote: i.quote, headline: i.headline, kind: i.kind, anchor: i.anchor, benchmarks: i.benchmarks, partner: { cost_kg: i.partner.cost_kg, median_kg: i.partner.median_kg, min_kg: i.partner.min_kg, max_kg: i.partner.max_kg, vs_median_pct: i.partner.vs_median_pct, vs_size_median_pct: i.partner.vs_size_median_pct, rank_low: i.partner.rank_low, n: i.partner.n, volatility_pct: i.partner.volatility_pct, by_size: i.partner.by_size, by_mode: i.partner.by_mode }, ceiling: i.ceiling, win_curve: i.win_curve, options: i.options, recommended: i.recommended };
      },
    },
    {
      name: 'get_transit_board',
      description: 'The live Transit Movements board across the last 12 weeks: counts by health, movements needing attention (late, held, unconfirmed), and recent progress. Use for cross-week questions like "what is late right now" or "what moved in the last 7 days".',
      input_schema: { type: 'object', properties: { week: { type: 'string', description: 'optional Monday or "W46" to narrow to one week' } } },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const ws = a.week ? resolveWeek(a.week, ctx) : null;
        const r = await callRoute(ctx, 'GET', `/consignments/board${ws ? `?week=${ws}` : ''}`);
        if (!r.ok) return { error: r.error };
        const all = (r.data.consignments || []).map(shapeMovement);
        const byHealth = {};
        for (const m of all) { const k = (m.health && m.health.key) || 'unknown'; byHealth[k] = (byHealth[k] || 0) + 1; }
        const attention = all.filter(m => m.health && (m.health.held || m.health.key === 'delayed' || m.health.key === 'behind' || m.health.key === 'not_booked'));
        return { weeks: [...new Set(all.map(m => m.week))].sort(), total: all.length, by_health: byHealth,
                 needs_attention: take(attention, 25), movements: ws ? take(all, 40) : undefined };
      },
    },
    {
      name: 'get_receiving',
      description: 'Receiving for one week: each PO with supplier, planned vs received cartons and units, received date, lateness, cartons replaced, discrepancies. Use for "which POs have not been received", "who is late", "how many cartons replaced".',
      input_schema: { type: 'object', properties: { week: { type: 'string' }, supplier: { type: 'string', description: 'optional supplier name filter (contains)' }, only_outstanding: { type: 'boolean' } }, required: ['week'] },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const ws = resolveWeek(a.week, ctx); if (!ws) return { error: 'week not understood' };
        // A PO that has not arrived has no receiving row, so the plan is the spine and
        // receiving is joined onto it; otherwise "not received yet" would always be empty.
        const [pr, rr] = await Promise.all([callRoute(ctx, 'GET', `/plan/weeks/${ws}`), callRoute(ctx, 'GET', `/receiving?weekStart=${ws}`)]);
        if (!rr.ok) return { error: rr.error };
        const planRows = pr.ok ? (Array.isArray(pr.data) ? pr.data : (pr.data.rows || pr.data.plan || [])) : [];
        const recRows = Array.isArray(rr.data) ? rr.data : (rr.data.rows || rr.data.receiving || []);
        const byPo = new Map();
        for (const x of planRows) {
          const po = String(x.po_number || '').trim(); if (!po) continue;
          const e = byPo.get(po) || { po, supplier: x.supplier_name || x.supplier || null, freight: x.freight_type || x.freight || null, ticket: x.zendesk_ticket || x.zendesk || null,
                                      planned_units: 0, due: String(x.due_date || x.ex_factory || '').slice(0, 10) || null, received_units: 0, cartons_in: 0, cartons_out: 0, cartons_replaced: 0, received_at: null, discrepancy: null };
          e.planned_units += Number(x.target_qty ?? x.planned_units ?? 0) || 0;
          byPo.set(po, e);
        }
        for (const x of recRows) {
          const po = String(x.po_number || '').trim(); if (!po) continue;
          const e = byPo.get(po) || { po, supplier: x.supplier_name || x.supplier || null, freight: x.freight_type || null, ticket: x.zendesk_ticket || null, planned_units: num(x.planned_units) || 0, due: null, received_units: 0, cartons_in: 0, cartons_out: 0, cartons_replaced: 0, received_at: null, discrepancy: null };
          e.received_units += Number(x.received_units ?? x.units_received ?? 0) || 0;
          e.cartons_in += Number(x.cartons_received ?? x.cartons_in ?? 0) || 0;
          e.cartons_out += Number(x.cartons_out ?? 0) || 0;
          e.cartons_replaced += Number(x.cartons_replaced ?? 0) || 0;
          const d = String(x.received_date || x.received_at || x.date_received || '').slice(0, 10);
          if (d && (!e.received_at || d < e.received_at)) e.received_at = d;
          if (x.discrepancy_note || x.discrepancy) e.discrepancy = x.discrepancy_note || x.discrepancy;
          if (!e.supplier && (x.supplier_name || x.supplier)) e.supplier = x.supplier_name || x.supplier;
          byPo.set(po, e);
        }
        let shaped = [...byPo.values()].map(e => ({ ...e, late: !!(e.received_at && e.due && e.received_at > e.due), status: e.received_at ? 'received' : 'not received' }));
        const sup = String(a.supplier || '').trim().toLowerCase();
        if (sup) shaped = shaped.filter(x => String(x.supplier || '').toLowerCase().includes(sup));
        const list = a.only_outstanding ? shaped.filter(s => !s.received_at) : shaped;
        const tot = (k) => shaped.reduce((s, x) => s + (Number(x[k]) || 0), 0);
        return { week: ws, iso: isoWeek(ws), pos: shaped.length, received: shaped.filter(s => s.received_at).length, outstanding: shaped.filter(s => !s.received_at).length,
                 planned_units: tot('planned_units'), received_units: tot('received_units'), cartons_replaced: tot('cartons_replaced'), rows: take(list, 60), truncated: list.length > 60 };
      },
    },
    {
      name: 'get_vas_progress',
      description: 'VAS (labelling) progress for one week: units planned vs applied by PO and supplier, completion %, and the daily run-rate. Use for "are we on track", "how much is left", "which suppliers are behind on VAS".',
      input_schema: { type: 'object', properties: { week: { type: 'string' } }, required: ['week'] },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const ws = resolveWeek(a.week, ctx); if (!ws) return { error: 'week not understood' };
        const [r, wc] = await Promise.all([callRoute(ctx, 'GET', `/summary/po_sku?week=${ws}`), callRoute(ctx, 'GET', `/flow/week/${ws}/counts`)]);
        if (!r.ok) return { error: r.error };
        const rows = Array.isArray(r.data) ? r.data : (r.data.rows || []);
        const counts = wc.ok ? wc.data : null;   // the server's count: same number as the Week Hub header and the VAS invoice
        const byPo = new Map();
        for (const x of rows) {
          const k = String(x.po_number || x.po || ''); if (!k) continue;
          const e = byPo.get(k) || { po: k, supplier: x.supplier_name || x.supplier || null, planned: 0, applied: 0 };
          e.planned += Number(x.planned ?? x.target_qty ?? 0) || 0; e.applied += Number(x.applied ?? x.applied_units ?? 0) || 0;
          byPo.set(k, e);
        }
        const pos = [...byPo.values()].map(p => ({ ...p, pct: p.planned ? Math.round(p.applied / p.planned * 100) : null })).sort((a2, b) => (b.planned - b.applied) - (a2.planned - a2.applied));
        const planned = pos.reduce((s, p) => s + p.planned, 0), applied = pos.reduce((s, p) => s + p.applied, 0);
        const bySup = {};
        for (const p of pos) { const s = p.supplier || 'Unknown'; bySup[s] = bySup[s] || { planned: 0, applied: 0 }; bySup[s].planned += p.planned; bySup[s].applied += p.applied; }
        const appliedAll = counts ? counts.applied : applied;
        return { week: ws, iso: isoWeek(ws), planned: counts ? counts.planned : planned, applied: appliedAll, applied_on_plan: counts ? counts.applied_on_plan : applied,
                 off_plan_units: counts ? counts.off_plan_units : null, off_plan: counts ? counts.off_plan.slice(0, 10) : undefined,
                 note: counts ? 'applied = every complete UID dated in the week (the Week Hub header and the VAS invoice use this number); applied_on_plan = the part on this week\'s plan; off_plan lists the POs that make up the difference, with the week whose plan carries them. Explain a difference only from off_plan — never guess.' : undefined,
                 remaining: Math.max(0, (counts ? counts.planned : planned) - appliedAll), pct: (counts ? counts.planned : planned) ? Math.round(appliedAll / (counts ? counts.planned : planned) * 100) : null,
                 by_supplier: Object.entries(bySup).map(([s, v]) => ({ supplier: s, ...v, remaining: Math.max(0, v.planned - v.applied) })).sort((x, y) => y.remaining - x.remaining).slice(0, 15),
                 top_remaining_pos: take(pos, 20) };
      },
    },
    {
      name: 'get_last_mile',
      description: 'Last-mile delivery for one week: each container with dock booking status (not scheduled / scheduled / delivered), slot time, delivered time, and whether it is cleared and waiting for a slot. Use for "what needs a dock booking", "what is delivering tomorrow".',
      input_schema: { type: 'object', properties: { week: { type: 'string' } }, required: ['week'] },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const ws = resolveWeek(a.week, ctx); if (!ws) return { error: 'week not understood' };
        const [st, fw] = await Promise.all([callRoute(ctx, 'GET', `/consignments/week-status?week=${ws}`), callRoute(ctx, 'GET', `/flow/week/${ws}/all`)]);
        if (!st.ok) return { error: st.error };
        const receipts = {};
        try {
          const d = fw.ok ? fw.data : null;
          const blobs = d && d.facilities ? Object.values(d.facilities).map(f => f && f.data).filter(Boolean)
                      : (Array.isArray(d) ? d.map(b => (typeof b.data === 'string' ? JSON.parse(b.data) : (b.data || b))) : (d ? [d] : []));
          for (const b of blobs) Object.assign(receipts, (b && b.lastmile_receipts) || {});
        } catch (_) {}
        const out = (st.data.consignments || []).map(c => {
          const rc = receipts[c.consignment_uid] || Object.values(receipts).find(x => x && String(x.container_id || '').trim() === String(c.reference || '').trim()) || null;
          const cleared = (c.milestones || []).some(m => m.stage === 'dest_cleared' && m.state !== 'assumed' && m.actual_at);
          const arrived = (c.milestones || []).some(m => m.stage === 'arrived' && m.state !== 'assumed' && m.actual_at);
          const status = rc && rc.delivery_local ? 'delivered' : (rc && rc.scheduled_for ? 'scheduled' : 'not scheduled');
          return { uid: c.consignment_uid, reference: c.reference || 'not advised', mode: c.mode, status, slot: rc && rc.scheduled_for ? String(rc.scheduled_for).slice(0, 16) : null,
                   delivered: rc && rc.delivery_local ? String(rc.delivery_local).slice(0, 16) : null, cleared, arrived,
                   needs_slot_now: status === 'not scheduled' && (cleared || arrived), eta_fc: c.eta_fc || null, lfd: c.terminal && c.terminal.lfd || null };
        });
        return { week: ws, iso: isoWeek(ws), total: out.length, delivered: out.filter(x => x.status === 'delivered').length, scheduled: out.filter(x => x.status === 'scheduled').length,
                 needs_slot_now: out.filter(x => x.needs_slot_now), not_yet_cleared: out.filter(x => x.status === 'not scheduled' && !x.needs_slot_now).length, containers: take(out, 40) };
      },
    },
    {
      name: 'get_uid_labels',
      description: 'UID label issuance for one week: runs, labels issued per PO, format (footwear / standard), POs flagged new department code, print and email status. Use for "have labels been issued", "how many labels for PO X".',
      input_schema: { type: 'object', properties: { week: { type: 'string' } }, required: ['week'] },
      tier: 'read', roles: ['admin', 'ops', 'partner'],
      async run(a, ctx) {
        const ws = resolveWeek(a.week, ctx); if (!ws) return { error: 'week not understood' };
        const r = await callRoute(ctx, 'GET', `/uid-labels/week/${ws}`);
        if (!r.ok) return { error: r.error };
        const d = r.data;
        return { week: ws, iso: isoWeek(ws), runs: take((d.runs || []).map(x => ({ id: x.id, kind: x.kind, at: String(x.created_at || '').slice(0, 16), reason: x.reason, labels: x.label_count ?? x.labels, pos: x.po_count ?? x.pos, emailed: !!(x.emailed_at || x.email_sent) })), 10),
                 pos: take((d.pos || d.rows || []).map(x => ({ po: x.po_number || x.po, format: x.format, issued: x.issued ?? x.label_count, planned: x.planned ?? x.planned_units, new_code: !!(x.flag_new || x.new_code), moved_from: x.moved_from || null })), 60),
                 totals: d.totals || d.tiles || null };
      },
    },
    {
      name: 'get_alerts',
      description: 'Open alerts on movements for a week: delivery date moved, milestone unconfirmed past its date, transit running on a guess. Each carries the uid, kind and signature needed to acknowledge it.',
      input_schema: { type: 'object', properties: { week: { type: 'string', description: 'YYYY-MM-DD Monday, "W46", "this week" (default), "last week"' } } },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const ws = resolveWeek(a.week || 'this week', ctx); if (!ws) return { error: 'could not read that week' };
        const r = await callRoute(ctx, 'GET', `/alerts?week=${ws}`);
        if (!r.ok) return { error: r.error };
        const items = Array.isArray(r.data) ? r.data : (r.data.alerts || r.data.items || []);
        const open = items.filter(x => !x.acknowledged_at);
        return { week: ws, iso: isoWeek(ws), count: open.length, acknowledged: items.length - open.length,
          alerts: take(open.map(x => ({ uid: x.consignment_uid, kind: x.kind, signature: x.signature, severity: x.severity, reference: x.reference,
            text: x.headline || x.text || x.title, detail: x.detail || null, action: x.action || x.suggested_action || null })), 30) };
      },
    },
    {
      name: 'get_air_quotes',
      description: 'Air freight quotes: state (requested, in review, quoted, approved, declined, expired), vendor, week, chargeable kg, cartons, units, sell price and per-kg/per-unit figures. VelOzity staff also see partner cost and margin. Use for "what quotes are waiting", "what did we quote for vendor X".',
      input_schema: { type: 'object', properties: { state: { type: 'string', description: 'optional: requested | in_review | quoted | approved | declined | expired' }, vendor: { type: 'string' } } },
      tier: 'read', roles: ['admin', 'ops', 'client'],
      async run(a, ctx) {
        const path = ctx.isInternal ? '/air-quotes/internal' : '/air-quotes';
        const r = await callRoute(ctx, 'GET', `${path}?client_id=${encodeURIComponent(ctx.client || '')}`);
        if (!r.ok) return { error: r.error };
        let q = r.data.quotes || (Array.isArray(r.data) ? r.data : []);
        if (a.state) q = q.filter(x => String(x.state || '').toLowerCase() === String(a.state).toLowerCase());
        if (a.vendor) q = q.filter(x => String(x.vendor_raw || x.vendor || '').toLowerCase().includes(String(a.vendor).toLowerCase()));
        q = q.filter(x => !x.superseded_by);
        return { count: q.length, quotes: take(q.map(x => Object.assign({ ref: x.ref, state: x.state, week: x.week_start, iso: isoWeek(x.week_start), vendor: x.vendor_raw || x.vendor, cartons: x.cartons, units: x.units, chargeable_kg: x.chargeable_kg,
            sell: x.sell_preview ?? x.sell, sell_per_kg: x.sell_per_kg, sell_per_unit: x.sell_per_unit, decided_at: String(x.decided_at || '').slice(0, 10) || null },
          ctx.isInternal ? { cost: x.cost, cost_per_kg: x.cost_per_kg, margin_pct: x.gross_margin_pct, partner: x.partner_name || null } : {})), 25) };
      },
    },
    {
      name: 'get_non_compliance',
      description: 'Supplier non-compliance incidents for one week: supplier, category, remedy (labelling or carton replacement), quantity, chargeable, cost. Use for "which suppliers had issues", "how many cartons replaced for supplier X".',
      input_schema: { type: 'object', properties: { week: { type: 'string' }, supplier: { type: 'string' } }, required: ['week'] },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const ws = resolveWeek(a.week, ctx); if (!ws) return { error: 'week not understood' };
        const r = await callRoute(ctx, 'GET', `/nc/incidents?week_start=${ws}${a.supplier ? `&supplier=${encodeURIComponent(a.supplier)}` : ''}`);
        if (!r.ok) return { error: r.error };
        const rows = Array.isArray(r.data) ? r.data : (r.data.incidents || r.data.rows || []);
        const bySup = {};
        for (const x of rows) { const s = x.supplier || 'Unknown'; bySup[s] = bySup[s] || { incidents: 0, qty: 0, cost: 0 }; bySup[s].incidents++; bySup[s].qty += Number(x.qty) || 0; bySup[s].cost += Number(x.cost) || 0; }
        return { week: ws, iso: isoWeek(ws), incidents: rows.length, by_supplier: Object.entries(bySup).map(([s, v]) => ({ supplier: s, ...v })).sort((x, y) => y.incidents - x.incidents),
                 rows: take(rows.map(x => ({ supplier: x.supplier, po: x.po_number, category: x.category_name || x.category, remedy: x.remedy_type, qty: x.qty, chargeable: !!x.chargeable, cost: ctx.isInternal ? x.cost : undefined, note: String(x.note || '').slice(0, 160) })), 40) };
      },
    },
    {
      name: 'get_ops_summary',
      description: 'Week Hub style summary of the operation right now: POs planned / received / applied, units, cartons, lanes, and the exceptions the Control Tower is showing. Good first call for "how is this week going".',
      input_schema: { type: 'object', properties: { week: { type: 'string' } }, required: ['week'] },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const ws = resolveWeek(a.week, ctx); if (!ws) return { error: 'week not understood' };
        const [rec, vas, st] = await Promise.all([this._rec(a, ctx, ws), this._vas(ctx, ws), callRoute(ctx, 'GET', `/consignments/week-status?week=${ws}`)]);
        return { week: ws, iso: isoWeek(ws), receiving: rec, vas, transit: st.ok ? { level: st.data.level, sea: st.data.sea_count, air: st.data.air_count, holds: st.data.holds, lanes_without_movement: st.data.unassigned_lanes } : { error: st.error } };
      },
      async _rec(a, ctx, ws) { const t = TOOLS.find(x => x.name === 'get_receiving'); const r = await t.run({ week: ws }, ctx); if (r.error) return r; delete r.rows; return r; },
      async _vas(ctx, ws) { const t = TOOLS.find(x => x.name === 'get_vas_progress'); const r = await t.run({ week: ws }, ctx); if (r.error) return r; delete r.top_remaining_pos; return r; },
    },
    {
      name: 'list_weeks',
      description: 'The weeks Pinpoint has a plan for (most recent first) with ISO labels, so "last week" or "W44" can be resolved. Call when unsure which week a question means.',
      input_schema: { type: 'object', properties: {} },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const r = await callRoute(ctx, 'GET', '/plan/weeks');
        if (!r.ok) return { error: r.error };
        const weeks = (Array.isArray(r.data) ? r.data : (r.data.weeks || [])).map(w => String(w.week_start || w).slice(0, 10)).filter(ymdOk).sort().reverse();
        return { today: ctx.today, current_week: mondayOf(ctx.today), weeks: take(weeks.map(w => ({ week: w, iso: isoWeek(w) })), 16) };
      },
    },
    // ── Internal-only (VelOzity staff) ──
    {
      name: 'get_invoices',
      description: 'VelOzity invoices for this client: type (VAS, SEA, AIR, MISC), week, reference, status (draft, sent, paid, overdue), subtotal, GST, total. Internal only.',
      input_schema: { type: 'object', properties: { week: { type: 'string' }, status: { type: 'string' }, type: { type: 'string' } } },
      tier: 'read', roles: ['admin'], internalOnly: true,
      async run(a, ctx) {
        const r = await callRoute(ctx, 'GET', '/finance/invoices');
        if (!r.ok) return { error: r.error };
        let inv = Array.isArray(r.data) ? r.data : (r.data.invoices || []);
        const ws = a.week ? resolveWeek(a.week, ctx) : null;
        if (ws) inv = inv.filter(i => i.week_start === ws);
        if (a.status) inv = inv.filter(i => String(i.status).toLowerCase() === String(a.status).toLowerCase());
        if (a.type) inv = inv.filter(i => String(i.type).toUpperCase() === String(a.type).toUpperCase());
        inv.sort((x, y) => String(y.week_start).localeCompare(String(x.week_start)));
        return { count: inv.length, invoices: take(inv.map(i => ({ ref: i.ref_number, type: i.type, week: i.week_start, iso: isoWeek(i.week_start), status: i.status, invoice_date: i.invoice_date, due: i.due_date, subtotal: i.subtotal, gst: i.gst, customs: i.customs, total: i.total })), 30) };
      },
    },
    {
      name: 'get_pl',
      description: 'Company P&L by month for a year: revenue by channel (VAS, sea, air, misc) net of GST, expenses by category, net result. Internal only. Note: revenue here is cash-basis tiles in some views; say which basis if asked.',
      input_schema: { type: 'object', properties: { year: { type: 'integer' } } },
      tier: 'read', roles: ['admin'], internalOnly: true,
      async run(a, ctx) {
        const y = a.year || Number(String(ctx.today).slice(0, 4));
        const r = await callRoute(ctx, 'GET', `/finance/pl?year=${y}`);
        if (!r.ok) return { error: r.error };
        const months = (r.data.months || []).map(m => ({ month: m.month || m.key || m.month_key, rev_vas: m.rev_vas, rev_sea: m.rev_sea, rev_air: m.rev_air, rev_misc: m.rev_misc, revenue: m.revenue ?? m.rev_total, expenses: m.expenses ?? m.exp_total, net: m.net ?? m.result }));
        return { year: y, months, totals: r.data.totals || r.data.aggregate || null };
      },
    },
    // ══════════════════════════════════════════════════════════════════════════════════════
    // WRITE TOOLS (Phase 3). Each is a thin wrapper over the route a person would call from
    // the screen, run as that person. `tier` decides what happens when the model asks for it:
    //   auto    — runs at once; the receipt and an undo link go back to the user
    //   confirm — nothing runs; the user sees "Pulse wants to: …" and must say yes
    // `summary(args, pre)` is the sentence read back; `undo(record, ctx)` reverses a run.
    // Admin only at launch (agreed 19 Nov). Adding a role is a one-word change per tool.
    // ══════════════════════════════════════════════════════════════════════════════════════
    {
      name: 'add_note',
      description: 'Add a short note to a movement (container or flight). The note shows on the Last Mile panel and in the weekly history. Use when someone says "note that…" or "make a note on…". Not for changing dates or statuses.',
      input_schema: { type: 'object', properties: { movement: { type: 'string', description: 'container number, AWB, Zendesk ticket or movement uid' }, note: { type: 'string' } }, required: ['movement', 'note'] },
      tier: 'auto', roles: ['admin'], write: true,
      summary: (a, pre) => `Add a note to ${pre && pre.label || a.movement}: “${String(a.note || '').trim()}”`,
      async run(a, ctx) {
        const note = String(a.note || '').trim(); if (!note) return { error: 'note is empty' };
        const mv = await resolveMovement(ctx, a.movement); if (mv.error) return mv;
        const rc = await readReceipts(ctx, mv); if (rc.error) return rc;
        const prev = rc.receipts[mv.uid] ? JSON.parse(JSON.stringify(rc.receipts[mv.uid])) : null;
        const stamp = `[Pulse ${fmtShort(ctx.today)}] ${note}`;
        const cur = String((prev && prev.last_mile_note) || '').trim();
        rc.receipts[mv.uid] = { ...(prev || {}), container_id: (prev && prev.container_id) || mv.reference || '', last_mile_note: cur ? `${cur} | ${stamp}` : stamp, _updatedAt: new Date().toISOString() };
        const w = await writeReceipts(ctx, mv, rc.receipts); if (w.error) return w;
        return { ok: true, receipt: `Noted on ${mv.label}: “${note}”`, undo: { kind: 'receipt', uid: mv.uid, week: mv.week, facility: mv.facility, prev } };
      },
      undo: (rec, ctx) => restoreReceipt(ctx, rec),
    },
    {
      name: 'confirm_milestone',
      description: 'Confirm a movement stage happened on its planned date — only when Pinpoint already has evidence: tracking shows the vessel departed/arrived/was released, the origin stages that run to schedule, or a last-mile delivery already recorded. If there is no evidence the tool refuses and tells you to use amend_milestone with the date the person gives. Stages: packing_list_ready, origin_cleared, departed, arrived, dest_cleared, fc_receipt.',
      input_schema: { type: 'object', properties: { movement: { type: 'string', description: 'container number, AWB, Zendesk ticket or uid' }, stage: { type: 'string', enum: ['packing_list_ready', 'origin_cleared', 'departed', 'arrived', 'dest_cleared', 'fc_receipt'] } }, required: ['movement', 'stage'] },
      tier: 'auto', roles: ['admin'], write: true,
      summary: (a, pre) => `Confirm ${STAGE_LABEL[a.stage] || a.stage} for ${pre && pre.label || a.movement} as planned`,
      async run(a, ctx) {
        const stage = String(a.stage || ''); if (!STAGE_LABEL[stage]) return { error: 'unknown stage' };
        const mv = await resolveMovement(ctx, a.movement); if (mv.error) return mv;
        const m = (mv.c.milestones || []).find(x => x.stage === stage) || {};
        if (m.state && m.state !== 'assumed') return { error: `${STAGE_LABEL[stage]} for ${mv.label} is already recorded as ${m.state}${m.actual_at ? ' on ' + String(m.actual_at).slice(0, 10) : ''}`, already: true };
        if (!mv.c.transit_confirmed) return { error: `${mv.label} has no carrier transit quote yet, so its planned dates are a guess; enter the details in Transit Movements first`, needs_confirmation: true };
        const ev = await corroboration(ctx, mv, stage);
        if (!ev) return { error: `No evidence in Pinpoint that ${STAGE_LABEL[stage]} happened for ${mv.label}. Ask the person for the date and use amend_milestone.`, needs_confirmation: true, hint: 'amend_milestone' };
        const r = await callRoute(ctx, 'POST', `/consignments/${encodeURIComponent(mv.uid)}/milestone`, { stage, note: `Pulse: ${ev}` });
        if (!r.ok) return { error: r.error };
        const row = ((r.data.consignment || {}).milestones || []).find(x => x.stage === stage) || {};
        return { ok: true, receipt: `Confirmed ${STAGE_LABEL[stage]} for ${mv.label} as ${fmtShort(row.actual_at || m.planned_at)} (${ev})`, undo: { kind: 'milestone', uid: mv.uid, stage, prev: { state: m.state || 'assumed', actual_at: m.actual_at || null, note: m.source_detail || null } } };
      },
      undo: (rec, ctx) => restoreMilestone(ctx, rec),
    },
    {
      name: 'amend_milestone',
      description: 'Record that a movement stage happened on a given date (confirming or correcting it) when a person states the date. The person must approve before it runs. Stages: packing_list_ready, origin_cleared, departed, arrived, dest_cleared, fc_receipt.',
      input_schema: { type: 'object', properties: { movement: { type: 'string' }, stage: { type: 'string', enum: ['packing_list_ready', 'origin_cleared', 'departed', 'arrived', 'dest_cleared', 'fc_receipt'] }, date: { type: 'string', description: 'YYYY-MM-DD' }, note: { type: 'string' } }, required: ['movement', 'stage', 'date'] },
      tier: 'confirm', roles: ['admin'], write: true,
      summary: (a, pre) => `Record ${STAGE_LABEL[a.stage] || a.stage} for ${pre && pre.label || a.movement} as ${fmtShort(a.date)}${a.note ? ` (${a.note})` : ''}`,
      async prepare(a, ctx) { const mv = await resolveMovement(ctx, a.movement); return mv.error ? mv : { label: mv.label, uid: mv.uid }; },
      async run(a, ctx) {
        const stage = String(a.stage || ''); if (!STAGE_LABEL[stage]) return { error: 'unknown stage' };
        if (!ymdOk(a.date)) return { error: 'date must be YYYY-MM-DD' };
        const mv = await resolveMovement(ctx, a.movement); if (mv.error) return mv;
        const m = (mv.c.milestones || []).find(x => x.stage === stage) || {};
        const r = await callRoute(ctx, 'POST', `/consignments/${encodeURIComponent(mv.uid)}/milestone`, { stage, actual_at: a.date, note: a.note ? `Pulse: ${a.note}` : 'Pulse: stated by user', clear: false });
        if (!r.ok) return { error: r.error };
        return { ok: true, receipt: `Recorded ${STAGE_LABEL[stage]} for ${mv.label} as ${fmtShort(a.date)}`, undo: { kind: 'milestone', uid: mv.uid, stage, prev: { state: m.state || 'assumed', actual_at: m.actual_at || null, note: m.source_detail || null } } };
      },
      undo: (rec, ctx) => restoreMilestone(ctx, rec),
    },
    {
      name: 'mark_last_mile',
      description: 'Record last-mile status for a movement: "scheduled" with the dock booking date and time, or "delivered" (received at the fulfilment centre). Use when someone says the dock is booked or the container has been delivered.',
      input_schema: { type: 'object', properties: { movement: { type: 'string' }, status: { type: 'string', enum: ['scheduled', 'delivered'] }, when: { type: 'string', description: 'scheduled: YYYY-MM-DDTHH:MM local; delivered: YYYY-MM-DD or YYYY-MM-DDTHH:MM (default now)' }, note: { type: 'string' } }, required: ['movement', 'status'] },
      tier: 'auto', roles: ['admin'], write: true,
      summary: (a, pre) => a.status === 'delivered' ? `Mark ${pre && pre.label || a.movement} delivered${a.when ? ' on ' + fmtShort(a.when) : ''}` : `Mark ${pre && pre.label || a.movement} delivery scheduled for ${fmtWhen(a.when)}`,
      async run(a, ctx) {
        const status = String(a.status || '');
        if (status === 'scheduled' && !/^\d{4}-\d{2}-\d{2}(T\d{2}:\d{2})?$/.test(String(a.when || ''))) return { error: 'scheduled needs when as YYYY-MM-DDTHH:MM' };
        if (a.when && !/^\d{4}-\d{2}-\d{2}(T\d{2}:\d{2})?$/.test(String(a.when))) return { error: 'when must be YYYY-MM-DD or YYYY-MM-DDTHH:MM' };
        const mv = await resolveMovement(ctx, a.movement); if (mv.error) return mv;
        const rc = await readReceipts(ctx, mv); if (rc.error) return rc;
        const prev = rc.receipts[mv.uid] ? JSON.parse(JSON.stringify(rc.receipts[mv.uid])) : null;
        const now = localNow();
        const base = { ...(prev || {}), container_id: (prev && prev.container_id) || mv.reference || '', _updatedAt: new Date().toISOString() };
        if (a.note) base.last_mile_note = [String((prev && prev.last_mile_note) || '').trim(), `[Pulse ${fmtShort(ctx.today)}] ${a.note}`].filter(Boolean).join(' | ');
        let receipt;
        if (status === 'scheduled') {
          const when = String(a.when).length === 10 ? a.when + 'T09:00' : a.when;
          Object.assign(base, { scheduled_for: when, scheduled_local: (prev && prev.scheduled_local) || now, rescheduled_local: prev && prev.scheduled_for ? now : undefined, status: 'Scheduled' });
          receipt = `${prev && prev.scheduled_for ? 'Rebooked' : 'Scheduled'} delivery of ${mv.label} for ${fmtWhen(when)}`;
        } else {
          const when = a.when ? (String(a.when).length === 10 ? a.when + 'T' + now.slice(11, 16) : a.when) : now;
          Object.assign(base, { delivery_local: when, status: 'Delivered', pod_received: true });
          receipt = `Marked ${mv.label} delivered ${fmtShort(when)}`;
        }
        rc.receipts[mv.uid] = base;
        const w = await writeReceipts(ctx, mv, rc.receipts); if (w.error) return w;
        return { ok: true, receipt, undo: { kind: 'receipt', uid: mv.uid, week: mv.week, facility: mv.facility, prev } };
      },
      undo: (rec, ctx) => restoreReceipt(ctx, rec),
    },
    {
      name: 'acknowledge_alert',
      description: 'Acknowledge an open alert (from get_alerts) so it stops showing as open: someone has dealt with it. Needs the alert uid, kind and signature exactly as get_alerts returned them.',
      input_schema: { type: 'object', properties: { uid: { type: 'string' }, kind: { type: 'string' }, signature: { type: 'string' } }, required: ['uid', 'kind', 'signature'] },
      tier: 'auto', roles: ['admin'], write: true,
      summary: (a, pre) => `Acknowledge the ${ALERT_LABEL[a.kind] || a.kind} alert on ${pre && pre.label || a.uid}`,
      async run(a, ctx) {
        const uid = String(a.uid || '').trim(), kind = String(a.kind || ''), sig = String(a.signature || '');
        if (!uid || !kind) return { error: 'uid and kind required' };
        const r = await callRoute(ctx, 'POST', '/alerts/ack', { consignment_uid: uid, kind, signature: sig });
        if (!r.ok) return { error: r.error };
        let label = uid; try { const mv = await resolveMovement(ctx, uid); if (!mv.error) label = mv.label; } catch (_) {}
        return { ok: true, receipt: `Acknowledged the ${ALERT_LABEL[kind] || kind} alert on ${label}`, undo: { kind: 'alert', uid, alert_kind: kind, signature: sig } };
      },
      async undo(rec, ctx) {
        const r = await callRoute(ctx, 'POST', '/alerts/ack', { consignment_uid: rec.uid, kind: rec.alert_kind, signature: rec.signature, clear: true });
        return r.ok ? { ok: true, receipt: 'Alert is open again' } : { error: r.error };
      },
    },
    // ── Phase 3b: Confirm-tier tools. Nothing below runs until the person says yes. ──
    {
      name: 'create_movement',
      description: 'Add a new container (sea) or flight (air) to a week and put lanes on it. Give the week, mode, reference (container number or flight), vessel or airline, carrier-quoted transit days, size (20/40/40HQ for sea) and the lanes by supplier name or Zendesk ticket. Lanes must exist in that week\'s plan. The person must approve before it runs.',
      input_schema: { type: 'object', properties: { week: { type: 'string', description: 'YYYY-MM-DD Monday, "W47", "this week", "next week"' }, mode: { type: 'string', enum: ['Sea', 'Air'] }, reference: { type: 'string', description: 'container number or flight/AWB' }, vessel: { type: 'string', description: 'vessel and voyage, or airline' }, transit_days: { type: 'number' }, size_ft: { type: 'string', description: '20 | 40 | 40HQ, sea only' }, lanes: { type: 'array', items: { type: 'string' }, description: 'supplier names or Zendesk tickets' } }, required: ['week', 'mode', 'reference', 'lanes'] },
      tier: 'confirm', roles: ['admin'], write: true,
      summary: (a, pre) => `Create ${a.mode === 'Air' ? 'flight' : 'container'} ${a.reference} in ${pre && pre.iso || a.week}${a.vessel ? ` on ${a.vessel}` : ''}${a.transit_days ? `, ${a.transit_days}-day transit` : ''}, carrying ${pre && pre.laneLabels ? pre.laneLabels.join(', ') : (a.lanes || []).join(', ')}`,
      async prepare(a, ctx) {
        const ws = resolveWeek(a.week, ctx); if (!ws) return { error: 'could not read that week' };
        const ref = String(a.reference || '').trim(); if (!ref) return { error: 'reference required' };
        const dup = await callRoute(ctx, 'GET', `/consignments/find?q=${encodeURIComponent(ref)}`);
        const hits = dup.ok ? (dup.data.hits || []) : [];
        if (hits.some(h => String(h.reference || '').toLowerCase() === ref.toLowerCase() && h.week_start === ws)) return { error: `${ref} already exists in ${isoWeek(ws)}; use amend_movement` };
        const ln = await resolveLanes(ctx, ws, a.mode, a.lanes); if (ln.error) return ln;
        return { ws, iso: isoWeek(ws), laneKeys: ln.keys, laneLabels: ln.labels, facility: ln.facility };
      },
      async run(a, ctx) {
        const pre = await this.prepare(a, ctx); if (pre.error) return pre;
        const body = { week_start: pre.ws, facility: pre.facility, mode: a.mode === 'Air' ? 'Air' : 'Sea', reference: String(a.reference).trim(), vessel: a.vessel || null,
          transit_days: Number.isFinite(Number(a.transit_days)) ? Number(a.transit_days) : undefined, size_ft: a.mode === 'Air' ? null : (a.size_ft || null), lanes: pre.laneKeys };
        const r = await callRoute(ctx, 'POST', '/consignments', body); if (!r.ok) return { error: r.error };
        const c = r.data.consignment || {};
        return { ok: true, receipt: `Created ${body.mode === 'Air' ? 'flight' : 'container'} ${body.reference} in ${pre.iso} with ${pre.laneLabels.length} lane${pre.laneLabels.length === 1 ? '' : 's'}${body.transit_days ? '' : ' (no carrier transit yet — dates are the rule default)'}`, uid: c.consignment_uid, undo: { kind: 'create', uid: c.consignment_uid } };
      },
      async undo(rec, ctx) {
        const r = await callRoute(ctx, 'DELETE', `/consignments/${encodeURIComponent(rec.uid)}`);
        return r.ok ? { ok: true, receipt: 'Removed the movement again' } : { error: r.error };
      },
    },
    {
      name: 'amend_movement',
      description: 'Change an existing movement: its reference (container number / flight), vessel or airline, carrier-quoted transit days, size, or add/remove lanes (by supplier or ticket). Only the fields given change. The person must approve before it runs.',
      input_schema: { type: 'object', properties: { movement: { type: 'string', description: 'current container number, AWB, ticket or uid' }, reference: { type: 'string' }, vessel: { type: 'string' }, transit_days: { type: 'number' }, size_ft: { type: 'string' }, add_lanes: { type: 'array', items: { type: 'string' } }, remove_lanes: { type: 'array', items: { type: 'string' } } }, required: ['movement'] },
      tier: 'confirm', roles: ['admin'], write: true,
      summary: (a, pre) => `Change ${pre && pre.label || a.movement}: ${(pre && pre.changes || ['(no change given)']).join('; ')}`,
      async prepare(a, ctx) {
        const mv = await resolveMovement(ctx, a.movement); if (mv.error) return mv;
        const c = mv.c, changes = [];
        if (a.reference && String(a.reference).trim() !== (c.reference || '')) changes.push(`reference → ${String(a.reference).trim()}`);
        if (a.vessel && a.vessel !== (c.vessel || '')) changes.push(`${c.mode === 'Air' ? 'airline' : 'vessel'} → ${a.vessel}`);
        if (Number.isFinite(Number(a.transit_days)) && Number(a.transit_days) !== Number(c.transit_days)) changes.push(`transit ${c.transit_confirmed ? c.transit_days + ' → ' : ''}${a.transit_days} days`);
        if (a.size_ft && a.size_ft !== (c.size_ft || '')) changes.push(`size → ${a.size_ft}`);
        let addKeys = [], removeKeys = [];
        if (Array.isArray(a.add_lanes) && a.add_lanes.length) { const ln = await resolveLanes(ctx, c.week_start, c.mode, a.add_lanes); if (ln.error) return ln; addKeys = ln.keys.filter(k => !(c.lanes || []).includes(k)); if (addKeys.length) changes.push(`add ${ln.labels.join(', ')}`); }
        if (Array.isArray(a.remove_lanes) && a.remove_lanes.length) {
          const want = a.remove_lanes.map(x => String(x).trim().toLowerCase());
          removeKeys = (c.lanes || []).filter(k => { const [sup, tk] = k.split('||'); return want.includes(sup.toLowerCase()) || want.includes(tk.toLowerCase()); });
          if (removeKeys.length !== want.length) return { error: `could not match every lane to remove on ${mv.label}; it carries: ${(c.lanes || []).map(k => k.split('||')[0] + ' (' + k.split('||')[1] + ')').join(', ')}` };
          changes.push(`remove ${removeKeys.map(k => k.split('||')[0]).join(', ')}`);
        }
        if (!changes.length) return { error: `nothing to change on ${mv.label}` };
        return { label: mv.label, uid: mv.uid, c, changes, addKeys, removeKeys };
      },
      async run(a, ctx) {
        const pre = await this.prepare(a, ctx); if (pre.error) return pre;
        const c = pre.c;
        const lanes = (c.lanes || []).filter(k => !pre.removeKeys.includes(k)).concat(pre.addKeys);
        const body = fullBody(c, { reference: a.reference ? String(a.reference).trim() : c.reference, vessel: a.vessel || c.vessel, size_ft: a.size_ft || c.size_ft,
          transit_days: Number.isFinite(Number(a.transit_days)) ? Number(a.transit_days) : c.transit_days, lanes });
        const r = await callRoute(ctx, 'POST', '/consignments', body); if (!r.ok) return { error: r.error };
        return { ok: true, receipt: `Changed ${pre.label}: ${pre.changes.join('; ')}`, undo: { kind: 'movement', body: fullBody(c, { lanes: c.lanes || [] }), label: pre.label } };
      },
      async undo(rec, ctx) {
        const r = await callRoute(ctx, 'POST', '/consignments', rec.body);
        return r.ok ? { ok: true, receipt: `${rec.label} is back as it was` } : { error: r.error };
      },
    },
    {
      name: 'issue_extra_labels',
      description: 'Print extra UID labels for one PO and SKU in a week (lost or torn labels, or a quantity change). The run is emailed to the warehouse as usual. Labels cannot be unprinted, so make sure the PO, SKU and quantity are exactly what the person said. The person must approve before it runs.',
      input_schema: { type: 'object', properties: { week: { type: 'string' }, po: { type: 'string' }, sku: { type: 'string' }, qty: { type: 'integer' }, reason: { type: 'string' } }, required: ['week', 'po', 'sku', 'qty'] },
      tier: 'confirm', roles: ['admin'], write: true,
      summary: (a, pre) => `Print ${a.qty} extra UID label${Number(a.qty) === 1 ? '' : 's'} for PO ${a.po}, SKU ${a.sku} in ${pre && pre.iso || a.week}${a.reason ? ` (${a.reason})` : ''} — this cannot be undone`,
      async prepare(a, ctx) {
        const ws = resolveWeek(a.week, ctx); if (!ws) return { error: 'could not read that week' };
        const qty = Math.floor(Number(a.qty)); if (!(qty >= 1 && qty <= 5000)) return { error: 'qty must be 1–5000' };
        const plan = await callRoute(ctx, 'GET', `/plan/weeks/${ws}`);
        const rows = plan.ok && Array.isArray(plan.data) ? plan.data : [];
        const po = String(a.po || '').trim().toUpperCase(), sku = String(a.sku || '').trim();
        const hit = rows.find(r => String(r.po_number || '').trim().toUpperCase() === po && String(r.sku_code || r.sku || '').trim() === sku);
        if (!hit) return { error: `PO ${po} with SKU ${sku} is not in the ${isoWeek(ws)} plan${rows.some(r => String(r.po_number || '').trim().toUpperCase() === po) ? ' (the PO is there with other SKUs)' : ''}` };
        return { ws, iso: isoWeek(ws), po, sku, qty };
      },
      async run(a, ctx) {
        const pre = await this.prepare(a, ctx); if (pre.error) return pre;
        const r = await callRoute(ctx, 'POST', '/uid-labels/extra', { week: pre.ws, po: pre.po, sku: pre.sku, qty: pre.qty, reason: a.reason ? `Pulse: ${a.reason}` : 'Pulse: requested by voice/chat' });
        if (!r.ok) return { error: r.error };
        return { ok: true, receipt: `Printed ${pre.qty} extra label${pre.qty === 1 ? '' : 's'} for PO ${pre.po} / ${pre.sku} in ${pre.iso} (run #${r.data.run_id}); the warehouse has been emailed` };
      },
    },
    {
      name: 'set_department_format',
      description: 'Set which UID label format a department code uses: footwear or standard. Codes are 4 characters (e.g. WFDA). Use when someone says a department is footwear, or a new code was flagged. The person must approve before it runs.',
      input_schema: { type: 'object', properties: { code: { type: 'string' }, format: { type: 'string', enum: ['footwear', 'standard'] } }, required: ['code', 'format'] },
      tier: 'confirm', roles: ['admin'], write: true,
      summary: (a, pre) => `Set department ${String(a.code || '').toUpperCase()} to ${a.format} labels${pre && pre.prev ? ` (currently ${pre.prev})` : (pre && pre.prev === null ? ' (new code)' : '')}`,
      async prepare(a, ctx) {
        const code = String(a.code || '').trim().toUpperCase(); if (!/^[A-Z0-9]{4}$/.test(code)) return { error: 'a department code is 4 letters/digits' };
        const r = await callRoute(ctx, 'GET', '/uid-labels/formats'); if (!r.ok) return { error: r.error };
        const rows = Array.isArray(r.data) ? r.data : (r.data.codes || r.data.formats || r.data.rows || []);
        const cur = rows.find(x => String(x.code).toUpperCase() === code);
        if (cur && cur.format === a.format) return { error: `${code} is already ${a.format}` };
        return { code, prev: cur ? cur.format : null };
      },
      async run(a, ctx) {
        const pre = await this.prepare(a, ctx); if (pre.error) return pre;
        const r = await callRoute(ctx, 'POST', '/uid-labels/formats', { code: pre.code, format: a.format }); if (!r.ok) return { error: r.error };
        return { ok: true, receipt: `Department ${pre.code} now prints ${a.format} labels`, undo: { kind: 'format', code: pre.code, prev: pre.prev } };
      },
      async undo(rec, ctx) {
        const r = rec.prev ? await callRoute(ctx, 'POST', '/uid-labels/formats', { code: rec.code, format: rec.prev }) : await callRoute(ctx, 'DELETE', `/uid-labels/formats/${rec.code}`);
        return r.ok ? { ok: true, receipt: rec.prev ? `${rec.code} is back to ${rec.prev}` : `${rec.code} mapping removed again` } : { error: r.error };
      },
    },
    {
      name: 'move_po',
      description: 'Move a purchase order from one week\'s plan to another (all its SKU lines). Refuses if any of it has already been received in the original week. UID labels already printed travel with the PO — nothing is reprinted. The person must approve before it runs.',
      input_schema: { type: 'object', properties: { po: { type: 'string' }, to_week: { type: 'string', description: 'YYYY-MM-DD Monday, "W48", "next week"' }, from_week: { type: 'string', description: 'optional; found from the plans if omitted' } }, required: ['po', 'to_week'] },
      tier: 'confirm', roles: ['admin'], write: true,
      summary: (a, pre) => `Move PO ${String(a.po || '').toUpperCase()}${pre ? ` (${pre.rows.length} line${pre.rows.length === 1 ? '' : 's'}, ${pre.units} units, ${pre.supplier})` : ''} from ${pre && pre.fromIso || a.from_week || '?'} to ${pre && pre.toIso || a.to_week}`,
      async prepare(a, ctx) {
        const po = String(a.po || '').trim().toUpperCase(); if (!po) return { error: 'PO required' };
        const to = resolveWeek(a.to_week, ctx); if (!to) return { error: 'could not read the destination week' };
        let from = a.from_week ? resolveWeek(a.from_week, ctx) : null;
        if (!from) {
          // Look back 6 weeks and ahead 6 for the PO.
          const base = mondayOf(ctx.today); const found = [];
          for (let i = -6; i <= 6; i++) { const ws = addDays(base, i * 7); if (ws === to) continue; const r = await callRoute(ctx, 'GET', `/plan/weeks/${ws}`); if (r.ok && Array.isArray(r.data) && r.data.some(x => String(x.po_number || '').trim().toUpperCase() === po)) found.push(ws); }
          if (!found.length) return { error: `PO ${po} is not in any plan within six weeks of today (other than ${isoWeek(to)})` };
          if (found.length > 1) return { error: `PO ${po} is in ${found.map(isoWeek).join(' and ')}; say which week to move it from` };
          from = found[0];
        }
        if (from === to) return { error: 'the PO is already in that week' };
        const [pa, pb, rr] = await Promise.all([callRoute(ctx, 'GET', `/plan/weeks/${from}`), callRoute(ctx, 'GET', `/plan/weeks/${to}`), callRoute(ctx, 'GET', `/receiving?weekStart=${from}`)]);
        if (!pa.ok || !pb.ok) return { error: (pa.error || pb.error) };
        const planA = Array.isArray(pa.data) ? pa.data : [], planB = Array.isArray(pb.data) ? pb.data : [];
        const rows = planA.filter(x => String(x.po_number || '').trim().toUpperCase() === po);
        if (!rows.length) return { error: `PO ${po} is not in the ${isoWeek(from)} plan` };
        if (planB.some(x => String(x.po_number || '').trim().toUpperCase() === po)) return { error: `PO ${po} is already in the ${isoWeek(to)} plan` };
        const rec = (rr.ok ? (Array.isArray(rr.data) ? rr.data : (rr.data.rows || [])) : []).filter(x => String(x.po_number || '').trim().toUpperCase() === po);
        if (rec.length) return { error: `PO ${po} has receiving recorded in ${isoWeek(from)} (${rec.reduce((s, x) => s + (Number(x.cartons_received) || 0), 0)} cartons); it cannot be moved` };
        const units = rows.reduce((s, x) => s + (Number(x.target_qty) || 0), 0);
        return { po, from, to, fromIso: isoWeek(from), toIso: isoWeek(to), rows, planA, planB, units, supplier: String(rows[0].supplier_name || rows[0].supplier || '').trim() || 'unknown supplier' };
      },
      async run(a, ctx) {
        const pre = await this.prepare(a, ctx); if (pre.error) return pre;
        const facility = (q) => { const f = String(((pre.rows[0] || {}).facility_name || (pre.rows[0] || {}).facility || '')).trim(); return f ? `?facility=${encodeURIComponent(f)}` : ''; };
        // Destination first: if that save fails nothing has left the original week.
        const rb = await callRoute(ctx, 'PUT', `/plan/weeks/${pre.to}${facility()}`, pre.planB.concat(pre.rows)); if (!rb.ok) return { error: `could not add to ${pre.toIso}: ${rb.error}` };
        const ra = await callRoute(ctx, 'PUT', `/plan/weeks/${pre.from}${facility()}`, pre.planA.filter(x => String(x.po_number || '').trim().toUpperCase() !== pre.po));
        if (!ra.ok) { await callRoute(ctx, 'PUT', `/plan/weeks/${pre.to}${facility()}`, pre.planB); return { error: `could not remove from ${pre.fromIso}: ${ra.error} (destination restored)` }; }
        // A lane left with no POs stays on whatever container it was assigned to; say so.
        const laneKey = `${pre.supplier}||${String(pre.rows[0].zendesk_ticket || '').trim()}`;
        const laneLeft = pre.planA.some(x => String(x.po_number || '').trim().toUpperCase() !== pre.po && `${String(x.supplier_name || x.supplier || '').trim()}||${String(x.zendesk_ticket || '').trim()}` === laneKey);
        return { ok: true, receipt: `Moved PO ${pre.po} (${pre.units} units, ${pre.supplier}) from ${pre.fromIso} to ${pre.toIso}${laneLeft ? '' : `; the ${pre.supplier} lane in ${pre.fromIso} now has no POs — check its container in Transit Movements`}`,
          undo: { kind: 'move_po', po: pre.po, from: pre.from, to: pre.to, planA: pre.planA, planB: pre.planB, facility: facility() } };
      },
      async undo(rec, ctx) {
        const ra = await callRoute(ctx, 'PUT', `/plan/weeks/${rec.from}${rec.facility}`, rec.planA); if (!ra.ok) return { error: ra.error };
        const rb = await callRoute(ctx, 'PUT', `/plan/weeks/${rec.to}${rec.facility}`, rec.planB); if (!rb.ok) return { error: rb.error };
        return { ok: true, receipt: `PO ${rec.po} is back in ${isoWeek(rec.from)}` };
      },
    },
    // ── Drop 9b: what the API and webhooks did (VelOzity admins) ──
    {
      name: 'get_api_activity',
      description: 'VelOzity only: what a client\'s own systems did through the Pinpoint API — calls in the last 24 h by key and by path, errors, and the webhook deliveries (ok, pending, dead) with the endpoints and their last success / failure. Use for "is Shelfbot\'s integration working", "are their webhooks failing", "what did the API do today".',
      input_schema: { type: 'object', properties: { client: { type: 'string', description: 'client code (defaults to the active client)' }, hours: { type: 'integer', description: 'window, default 24' } } },
      tier: 'read', roles: ['admin'], internalOnly: true,
      async run(a, ctx) {
        const c = String(a.client || ctx.client || '').toUpperCase(); if (!c) return { error: 'which client?' };
        const h = Math.max(1, Math.min(168, Number(a.hours) || 24)); const since = new Date(Date.now() - h * 3600000).toISOString();
        const r = await callRoute(ctx, 'GET', `/clients/${encodeURIComponent(c)}/api-keys`); if (!r.ok) return { error: r.error };
        const w = await callRoute(ctx, 'GET', `/clients/${encodeURIComponent(c)}/webhooks`); const dl = w.ok ? (w.data.deliveries || []) : [];
        const calls = (r.data.calls || []).filter(x => x.at >= since); const byPath = {}; for (const x of calls) { const k = x.method + ' ' + String(x.path).replace(/\/(BK-[\w-]+|bk_\w+|[0-9a-f]{16,})\b/g, '/{ref}').split('?')[0]; byPath[k] = byPath[k] || { calls: 0, errors: 0 }; byPath[k].calls++; if (x.status >= 400) byPath[k].errors++; }
        return { client: c, window_hours: h, sandbox: r.data.sandbox, keys: (r.data.keys || []).map(k => ({ name: k.name, scopes: k.scopes, last_used: k.last_used_at, revoked: !!k.revoked_at })), calls_24h: r.data.calls_24h, calls_in_window: calls.length, errors_in_window: calls.filter(x => x.status >= 400).length, by_path: byPath,
          webhooks: w.ok ? (w.data.endpoints || []).map(e => ({ url: e.url, events: e.events, active: e.active, last_success: e.last_success_at, last_failure: e.last_failure_at, failures_in_a_row: e.failures })) : [],
          deliveries: { ok: dl.filter(d => d.status === 'ok').length, pending: dl.filter(d => d.status === 'pending').length, dead: dl.filter(d => d.status === 'dead').length, last: take(dl, 10).map(d => ({ event: d.event, ref: d.ref, status: d.status, http: d.http_status, at: d.at, tries: d.attempt })) } };
      },
    },
    // ── Drop 8b: Pulse acts on the bookings world — every one proposes, waits for a yes, writes once, and can be undone where the route allows ──
    {
      name: 'move_pos',
      description: 'Move MANY purchase orders between plan weeks in ONE operation: all POs in a week, all POs of a supplier (or a lane: supplier + ticket), or a named list. Reads both weeks once, writes the destination once and the origin once — never in chunks, because a plan save replaces the whole week. POs with receiving already recorded are skipped and named. Refuses to write if either week changed between the proposal and the yes. Use this, not move_po, whenever more than one PO moves.',
      input_schema: { type: 'object', properties: { from_week: { type: 'string', description: 'YYYY-MM-DD Monday, "W50", "this week"' }, to_week: { type: 'string', description: 'YYYY-MM-DD Monday, "W51", "next week"' },
        pos: { type: 'array', items: { type: 'string' }, description: 'optional: only these PO numbers' }, supplier: { type: 'string', description: 'optional: only this supplier (exact name)' }, ticket: { type: 'string', description: 'optional: only this Zendesk ticket / lane' }, all: { type: 'boolean', description: 'true: every PO in from_week (needs no pos/supplier)' } }, required: ['from_week', 'to_week'] },
      tier: 'confirm', roles: ['admin'], write: true,
      summary: (a, pre) => pre ? `Move ${pre.moving.length} PO${pre.moving.length === 1 ? '' : 's'} (${pre.suppliers} supplier${pre.suppliers === 1 ? '' : 's'}, ${pre.units.toLocaleString('en-US')} units) from ${pre.fromIso} to ${pre.toIso}${pre.skipped.length ? `; ${pre.skipped.length} skipped — already receiving` : ''}` : `Move POs from ${a.from_week} to ${a.to_week}`,
      async prepare(a, ctx) {
        const from = resolveWeek(a.from_week, ctx), to = resolveWeek(a.to_week, ctx); if (!from || !to) return { error: 'could not read the weeks' }; if (from === to) return { error: 'the weeks are the same' };
        const [pa, pb, rr] = await Promise.all([callRoute(ctx, 'GET', `/plan/weeks/${from}`), callRoute(ctx, 'GET', `/plan/weeks/${to}`), callRoute(ctx, 'GET', `/receiving?weekStart=${from}`)]);
        if (!pa.ok || !pb.ok) return { error: pa.error || pb.error };
        const planA = Array.isArray(pa.data) ? pa.data : [], planB = Array.isArray(pb.data) ? pb.data : [];
        const PO = (x) => String(x.po_number || '').trim().toUpperCase(); const want = new Set((a.pos || []).map(x => String(x).trim().toUpperCase()).filter(Boolean));
        const sup = String(a.supplier || '').trim().toLowerCase(), tk = String(a.ticket || '').trim();
        if (!want.size && !sup && !tk && !a.all) return { error: 'say which POs: a list, a supplier, a ticket, or all' };
        const pick = (x) => (want.size ? want.has(PO(x)) : true) && (sup ? String(x.supplier_name || x.supplier || '').trim().toLowerCase() === sup : true) && (tk ? String(x.zendesk_ticket || '').trim() === tk : true);
        const rec = new Set((rr.ok ? (Array.isArray(rr.data) ? rr.data : (rr.data.rows || [])) : []).filter(x => (Number(x.cartons_received) || 0) > 0).map(PO));
        const inB = new Set(planB.map(PO)); const rowsAll = planA.filter(pick); const pos = [...new Set(rowsAll.map(PO))];
        if (!pos.length) return { error: `nothing in ${isoWeek(from)} matches` };
        const skipped = pos.filter(p => rec.has(p) || inB.has(p)); const moving = pos.filter(p => !skipped.includes(p));
        if (!moving.length) return { error: `every matching PO is already receiving in ${isoWeek(from)} or already in ${isoWeek(to)}: ${skipped.join(', ')}` };
        const notFound = [...want].filter(p => !pos.includes(p));
        const rows = rowsAll.filter(x => moving.includes(PO(x)));
        const fp = JSON.stringify([planA.map(PO).sort(), planB.map(PO).sort(), planA.length, planB.length]);
        _moveFp.set(`${ctx.client}|${from}|${to}`, { fp, at: Date.now() });
        return { from, to, fromIso: isoWeek(from), toIso: isoWeek(to), planA, planB, rows, moving, skipped, notFound, units: rows.reduce((s, x) => s + (Number(x.target_qty) || 0), 0), suppliers: new Set(rows.map(x => String(x.supplier_name || x.supplier || '').trim())).size, fp };
      },
      async run(a, ctx) {
        const first = _moveFp.get(`${ctx.client}|${resolveWeek(a.from_week, ctx)}|${resolveWeek(a.to_week, ctx)}`);
        const pre = await this.prepare(a, ctx); if (pre.error) return pre;
        if (first && first.fp !== pre.fp) return { error: `the plan changed between the proposal and your yes (${pre.fromIso} or ${pre.toIso} was edited); ask again so you see the current list` };
        const facility = (() => { const f = String(((pre.rows[0] || {}).facility_name || (pre.rows[0] || {}).facility || '')).trim(); return f ? `?facility=${encodeURIComponent(f)}` : ''; })();
        const PO = (x) => String(x.po_number || '').trim().toUpperCase(); const mv = new Set(pre.moving);
        const rb = await callRoute(ctx, 'PUT', `/plan/weeks/${pre.to}${facility}`, pre.planB.concat(pre.rows)); if (!rb.ok) return { error: `could not add to ${pre.toIso}: ${rb.error} — nothing moved` };
        const ra = await callRoute(ctx, 'PUT', `/plan/weeks/${pre.from}${facility}`, pre.planA.filter(x => !mv.has(PO(x))));
        if (!ra.ok) { await callRoute(ctx, 'PUT', `/plan/weeks/${pre.to}${facility}`, pre.planB); return { error: `could not clear ${pre.fromIso}: ${ra.error} (destination restored, nothing moved)` }; }
        _moveFp.delete(`${ctx.client}|${pre.from}|${pre.to}`);
        return { ok: true, receipt: `Moved ${pre.moving.length} PO${pre.moving.length === 1 ? '' : 's'} (${pre.suppliers} supplier${pre.suppliers === 1 ? '' : 's'}, ${pre.units.toLocaleString('en-US')} units) from ${pre.fromIso} to ${pre.toIso}${pre.skipped.length ? `; skipped ${pre.skipped.length} already receiving or already there: ${pre.skipped.slice(0, 8).join(', ')}${pre.skipped.length > 8 ? '…' : ''}` : ''}${pre.notFound.length ? `; not in ${pre.fromIso}: ${pre.notFound.slice(0, 8).join(', ')}` : ''}`,
          moved: pre.moving, skipped: pre.skipped, undo: { kind: 'move_pos', from: pre.from, to: pre.to, planA: pre.planA, planB: pre.planB, facility, n: pre.moving.length } };
      },
      async undo(rec, ctx) {
        const ra = await callRoute(ctx, 'PUT', `/plan/weeks/${rec.from}${rec.facility}`, rec.planA); if (!ra.ok) return { error: ra.error };
        const rb = await callRoute(ctx, 'PUT', `/plan/weeks/${rec.to}${rec.facility}`, rec.planB); if (!rb.ok) return { error: rb.error };
        return { ok: true, receipt: `${rec.n} PO${rec.n === 1 ? '' : 's'} back in ${isoWeek(rec.from)}` };
      },
    },
    {
      name: 'add_supplier',
      description: 'Add a supplier (a pickup address) to a bookings client\'s address book: name, address, country, contact name / e-mail / phone, hours note. The e-mail is what the document link is sent to. Refuses if a supplier of that name already exists.',
      input_schema: { type: 'object', properties: { name: { type: 'string' }, company: { type: 'string' }, line1: { type: 'string' }, line2: { type: 'string' }, city: { type: 'string' }, state: { type: 'string' }, postcode: { type: 'string' }, country: { type: 'string' }, contact_name: { type: 'string' }, contact_email: { type: 'string' }, contact_phone: { type: 'string' }, hours_note: { type: 'string' } }, required: ['name', 'country'] },
      tier: 'confirm', roles: ['admin', 'ops', 'client'], write: true,
      summary: (a) => `Add supplier ${a.name}${a.city ? ', ' + a.city : ''}${a.country ? ', ' + a.country : ''}${a.contact_email ? ' (' + a.contact_email + ')' : ''} to the address book`,
      async prepare(a, ctx) {
        const ad = await callRoute(ctx, 'GET', '/bookings/addresses'); if (!ad.ok) return { error: ad.error === 'not_found' ? 'Bookings are not switched on for this client.' : ad.error };
        const k = (x) => String(x || '').toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim(); const dup = (ad.data.addresses || []).find(x => ['pickup', 'both'].includes(x.kind) && k(x.name) === k(a.name));
        if (dup) return { error: `${dup.name} is already in the address book${dup.city ? ' (' + dup.city + ')' : ''}` };
        if (a.contact_email && !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(String(a.contact_email))) return { error: 'that e-mail does not look right' };
        return { ok: true };
      },
      async run(a, ctx) {
        const pre = await this.prepare(a, ctx); if (pre.error) return pre;
        const body = { kind: 'pickup', name: a.name, company: a.company || null, line1: a.line1 || null, line2: a.line2 || null, city: a.city || null, state: a.state || null, postcode: a.postcode || null, country: a.country, contact_name: a.contact_name || null, contact_email: a.contact_email || null, contact_phone: a.contact_phone || null, hours_note: a.hours_note || null };
        const r = await callRoute(ctx, 'POST', '/bookings/addresses', body); if (!r.ok) return { error: r.error };
        const x = r.data.address || {};
        return { ok: true, receipt: `${x.name} added as a supplier${x.city ? ' in ' + x.city : ''}${x.contact_email ? ', documents go to ' + x.contact_email : ' — no e-mail yet, so the document link cannot be sent until one is added'}`, id: x.id, undo: { kind: 'add_supplier', id: x.id, name: x.name } };
      },
      async undo(rec, ctx) { const r = await callRoute(ctx, 'DELETE', '/bookings/addresses/' + rec.id); if (!r.ok) return { error: r.error }; return { ok: true, receipt: `${rec.name} removed from the address book` }; },
    },
    {
      name: 'add_product',
      description: 'Add a product to a bookings client\'s catalogue: SKU and/or description (one of them is required — a line with neither is not a product), product type, brand, supplier (must be in the address book), HS code and unit value for duty, units per carton and carton kg / cbm for the plan. Updates the product if the same SKU already exists for that supplier.',
      input_schema: { type: 'object', properties: { sku: { type: 'string' }, description: { type: 'string' }, product_type: { type: 'string' }, brand: { type: 'string' }, supplier: { type: 'string', description: 'supplier name as in the address book' }, hs_code: { type: 'string' }, unit_value: { type: 'number' }, currency: { type: 'string' }, units_per_carton: { type: 'number' }, kg_per_carton: { type: 'number' }, cbm_per_carton: { type: 'number' } } },
      tier: 'confirm', roles: ['admin', 'ops', 'client'], write: true,
      summary: (a) => `Add product ${[a.sku, a.description].filter(Boolean).join(' — ')}${a.supplier ? ' from ' + a.supplier : ''} to the catalogue`,
      async prepare(a, ctx) {
        if (!String(a.sku || '').trim() && !String(a.description || '').trim()) return { error: 'a product needs a SKU or a description' };
        if (a.supplier) { const ad = await callRoute(ctx, 'GET', '/bookings/addresses'); if (!ad.ok) return { error: ad.error }; const k = (x) => String(x || '').toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim();
          if (!(ad.data.addresses || []).some(x => ['pickup', 'both'].includes(x.kind) && (k(x.name) === k(a.supplier) || k(x.company) === k(a.supplier)))) return { error: `supplier "${a.supplier}" is not in the address book — add the supplier first` }; }
        return { ok: true };
      },
      async run(a, ctx) {
        const pre = await this.prepare(a, ctx); if (pre.error) return pre;
        const row = { 'sku': a.sku || '', 'description': a.description || '', 'product type': a.product_type || '', 'brand': a.brand || '', 'supplier': a.supplier || '', 'hs code': a.hs_code || '', 'unit value': a.unit_value != null ? String(a.unit_value) : '', 'currency': a.currency || '', 'units per carton': a.units_per_carton != null ? String(a.units_per_carton) : '', 'kg per carton': a.kg_per_carton != null ? String(a.kg_per_carton) : '', 'cbm per carton': a.cbm_per_carton != null ? String(a.cbm_per_carton) : '' };
        const r = await callRoute(ctx, 'POST', '/bookings/products/import', { rows: [row] }); if (!r.ok) return { error: r.error };
        const l = (r.data.lines || [])[0] || {}; const warn = (r.data.problems || []).filter(p => p.level === 'warn').map(p => p.message);
        return { ok: true, receipt: `${[l.sku_code, l.description].filter(Boolean).join(' — ')} in the catalogue${l.supplier ? ' from ' + l.supplier : ''} (${l.product_type || 'other'})${warn.length ? ' · ' + warn.join('; ') : ''}`, product: l };
      },
    },
    {
      name: 'update_booking',
      description: 'Change a booking that is not yet confirmed (draft / requested / released): the need-by date, the goods-ready date of a pickup, units on a line (by SKU, description or PO), add a line, remove a line, mode (Sea / Air) or load type, notes. Lines and dates that change the freight on a submitted booking withdraw its price and send it back for pricing — say so. Confirmed bookings cannot be edited; cancel and rebook.',
      input_schema: { type: 'object', properties: { ref: { type: 'string' }, need_by: { type: 'string', description: 'YYYY-MM-DD' }, ready_date: { type: 'string', description: 'YYYY-MM-DD for the pickup (the only one, or the one named in ready_supplier)' }, ready_supplier: { type: 'string' },
        set_units: { type: 'array', items: { type: 'object', properties: { line: { type: 'string', description: 'SKU, description or PO of the line' }, units: { type: 'number' } }, required: ['line', 'units'] } },
        add_lines: { type: 'array', items: { type: 'object', properties: { sku: { type: 'string' }, description: { type: 'string' }, units: { type: 'number' }, po: { type: 'string' } } } },
        remove_lines: { type: 'array', items: { type: 'string' }, description: 'SKU, description or PO of lines to remove' },
        mode: { type: 'string', enum: ['Sea', 'Air'] }, load_type: { type: 'string', enum: ['FCL', 'LCL'] }, notes: { type: 'string' } }, required: ['ref'] },
      tier: 'confirm', roles: ['admin', 'ops', 'client'], write: true,
      summary: (a, pre) => `Change ${String(a.ref || '').toUpperCase()}: ${pre && pre.changes ? pre.changes.join('; ') : 'edit'}`,
      async prepare(a, ctx) {
        const list = await callRoute(ctx, 'GET', '/bookings'); if (!list.ok) return { error: list.error };
        const hit = (list.data.bookings || []).find(b => String(b.ref).toUpperCase() === String(a.ref || '').toUpperCase()); if (!hit) return { error: `No booking ${a.ref}.` };
        const d = await callRoute(ctx, 'GET', '/bookings/' + hit.id); if (!d.ok) return { error: d.error }; const b = d.data.booking;
        if (!['draft', 'requested', 'quoted', 'released'].includes(b.status)) return { error: `${b.ref} is ${b.status} and cannot be edited here${b.status === 'confirmed' ? ' — cancel and rebook to change it' : ''}` };
        const k = (x) => String(x || '').toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim(); const changes = [];
        const pickups = (b.pickups || []).map(p => ({ id: p.id, address_id: p.address && p.address.id || p.address_id, _name: p.address && p.address.name, ready_date: p.ready_date, ready_note: p.ready_note, cartons: p.cartons, weight_kg: p.weight_kg, cbm: p.cbm }));
        let lines = (b.lines || []).map(l => ({ pickup_id: l.pickup_id || (pickups[0] || {}).id, po_number: l.po_number, sku_code: l.sku_code, description: l.description, product_type: l.product_type, brand: l.brand, style: l.style, units: l.units, cartons: l.cartons, weight_kg: l.weight_kg, cbm: l.cbm, length_cm: l.length_cm, width_cm: l.width_cm, height_cm: l.height_cm }));
        const match = (q) => { const kk = k(q); return lines.find(l => k(l.sku_code) === kk || k(l.po_number) === kk || k(l.description) === kk) || lines.find(l => kk && (k(l.description).includes(kk) || k(l.sku_code).includes(kk))) || null; };
        for (const s of (a.set_units || [])) { const l = match(s.line); if (!l) return { error: `no line "${s.line}" on ${b.ref}` }; const u = Math.round(Number(s.units) || 0); if (u <= 0) return { error: 'units must be above zero; use remove_lines to drop a line' }; changes.push(`${l.sku_code || l.description}: ${l.units} → ${u} units`); l.units = u; }
        for (const q of (a.remove_lines || [])) { const l = match(q); if (!l) return { error: `no line "${q}" on ${b.ref}` }; lines = lines.filter(x => x !== l); changes.push(`remove ${l.sku_code || l.description}`); }
        for (const n of (a.add_lines || [])) { if (!n.sku && !n.description) return { error: 'a new line needs a SKU or a description' }; if (!(Number(n.units) > 0)) return { error: `units for ${n.sku || n.description}` }; lines.push({ pickup_id: (pickups[0] || {}).id, po_number: n.po || null, sku_code: n.sku || null, description: n.description || null, product_type: 'other', units: Math.round(Number(n.units)) }); changes.push(`add ${n.units} × ${n.sku || n.description}`); }
        if (!lines.length) return { error: 'a booking needs at least one line' };
        let need_by = b.need_by_date; if (a.need_by) { if (!ymdOk(a.need_by)) return { error: 'need_by must be YYYY-MM-DD' }; changes.push(`need-by ${b.need_by_date || '—'} → ${a.need_by}`); need_by = a.need_by; }
        if (a.ready_date) { if (!ymdOk(a.ready_date)) return { error: 'ready_date must be YYYY-MM-DD' }; const p = a.ready_supplier ? pickups.find(x => k(x._name) === k(a.ready_supplier) || k(x._name).includes(k(a.ready_supplier))) : (pickups.length === 1 ? pickups[0] : null); if (!p) return { error: pickups.length > 1 ? 'say which pickup (ready_supplier)' : 'no pickup on the booking' }; changes.push(`${p._name} ready ${p.ready_date || '—'} → ${a.ready_date}`); p.ready_date = a.ready_date; }
        const mode = a.mode || b.mode; if (a.mode && a.mode !== b.mode) changes.push(`${b.mode} → ${a.mode}`); const load = mode === 'Sea' ? (a.load_type || b.load_type || 'FCL') : null; if (a.load_type && a.load_type !== b.load_type) changes.push(`${b.load_type || '—'} → ${a.load_type}`);
        if (a.notes != null) changes.push('notes');
        if (!changes.length) return { error: 'nothing to change — say what should be different' };
        const body = { mode, load_type: load, equipment: mode === 'Sea' && load === 'FCL' ? (b.equipment && b.equipment.length ? b.equipment : [{ size_ft: '40HQ', qty: 1 }]) : [], need_by_date: need_by, delivery_date: b.delivery_date || null, origin_port: b.origin_port || null, dest_port: b.dest_port || null, notes: a.notes != null ? a.notes : (b.notes || null),
          delivery_address_id: b.delivery && b.delivery.id || b.delivery_address_id || null, delivery: !(b.delivery && b.delivery.id) && b.delivery ? b.delivery : undefined, pickups: pickups.map(p => ({ id: p.id, address_id: p.address_id, ready_date: p.ready_date, ready_note: p.ready_note, cartons: p.cartons, weight_kg: p.weight_kg, cbm: p.cbm })), lines };
        return { id: b.id, ref: b.ref, status: b.status, changes, body, priced: b.price_amount != null };
      },
      async run(a, ctx) {
        const pre = await this.prepare(a, ctx); if (pre.error) return pre;
        const r = await callRoute(ctx, 'PUT', '/bookings/' + pre.id, pre.body); if (!r.ok) return { error: r.error };
        const b = r.data.booking; const rev = r.data.revised;
        return { ok: true, receipt: `${pre.ref} changed — ${pre.changes.join('; ')}${rev && rev.length ? ` · the freight changed, so the price is withdrawn and VelOzity is pricing it again` : ''}${(r.data.submit_errors || []).length ? ' · still needed: ' + r.data.submit_errors.join(', ') : ''}`, status: b.status, revised: rev || undefined };
      },
    },
    {
      name: 'approve_booking',
      description: 'Accept the released price on a booking (the client\'s yes): the booking becomes confirmed, its lines go into the plan week, and the pickups are booked with the partner. Only a booking whose price has been released can be accepted. VelOzity staff may accept on the client\'s recorded instruction.',
      input_schema: { type: 'object', properties: { ref: { type: 'string' }, option: { type: 'string', description: 'when several options were released: the option to accept, by its label (e.g. "Via Singapore") or id; omitted = the recommended one' } }, required: ['ref'] },
      tier: 'confirm', roles: ['admin', 'client'], write: true,
      summary: (a, pre) => pre ? `Accept ${pre.option ? pre.option.label + ' on ' : 'the price on '}${pre.ref}: USD ${Number(pre.price || 0).toLocaleString('en-US')}${pre.need_by ? ', needed by ' + pre.need_by : ''} — it becomes confirmed and goes into the plan` : `Accept the price on ${String(a.ref || '').toUpperCase()}`,
      async prepare(a, ctx) {
        const list = await callRoute(ctx, 'GET', '/bookings'); if (!list.ok) return { error: list.error };
        const hit = (list.data.bookings || []).find(b => String(b.ref).toUpperCase() === String(a.ref || '').toUpperCase()); if (!hit) return { error: `No booking ${a.ref}.` };
        if (hit.status !== 'released') return { error: hit.status === 'confirmed' ? `${hit.ref} is already confirmed` : `${hit.ref} has no released price to accept yet (it is ${hit.status})` };
        const full = await callRoute(ctx, 'GET', '/bookings/' + hit.id); const opts = (full.ok && full.data.booking && full.data.booking.options) || [];
        const priceOf = (o) => o.price_amount != null ? o.price_amount : o.price;
        let option = null; if (opts.length > 1) { const want = String(a.option || '').trim().toLowerCase(); option = want ? opts.find(o => o.id === a.option || String(o.label).toLowerCase() === want) || opts.find(o => String(o.label).toLowerCase().includes(want)) : null; if (!option) return { error: `${hit.ref} has ${opts.length} options on offer: ${opts.map(o => `${o.label} (USD ${priceOf(o)})${o.recommended ? ' — recommended' : ''}`).join(', ')}. Say which one to accept.` }; }
        return { id: hit.id, ref: hit.ref, price: option ? priceOf(option) : hit.price_amount, need_by: hit.need_by_date, units: hit.units, option: option ? { id: option.id, label: option.label } : null, options: opts.length };
      },
      async run(a, ctx) {
        const pre = await this.prepare(a, ctx); if (pre.error) return pre;
        const r = await callRoute(ctx, 'POST', '/bookings/' + pre.id + '/accept', pre.option ? { option_id: pre.option.id } : {}); if (!r.ok) return { error: r.error };
        const b = r.data.booking; const n = (r.data.plan_rows || []).length;
        return { ok: true, receipt: `${pre.ref} confirmed at USD ${Number(pre.price || 0).toLocaleString('en-US')} — ${n} line${n === 1 ? '' : 's'} in the ${r.data.week_start ? isoWeek(r.data.week_start) + ' ' : ''}plan, pickups booked`, status: b.status, week: r.data.week_start };
      },
    },
    {
      name: 'cancel_booking',
      description: 'Cancel a booking with a reason. A client can cancel its own draft, requested or released booking; a confirmed booking (in the plan, pickups booked) can only be cancelled by VelOzity, and its plan rows are removed.',
      input_schema: { type: 'object', properties: { ref: { type: 'string' }, reason: { type: 'string' } }, required: ['ref', 'reason'] },
      tier: 'confirm', roles: ['admin', 'ops', 'client'], write: true,
      summary: (a, pre) => `Cancel ${pre ? pre.ref : String(a.ref || '').toUpperCase()}${pre ? ` (${pre.status}${pre.units ? ', ' + pre.units.toLocaleString('en-US') + ' units' : ''})` : ''} — ${a.reason}`,
      async prepare(a, ctx) {
        if (!String(a.reason || '').trim()) return { error: 'a reason is required' };
        const list = await callRoute(ctx, 'GET', '/bookings'); if (!list.ok) return { error: list.error };
        const hit = (list.data.bookings || []).find(b => String(b.ref).toUpperCase() === String(a.ref || '').toUpperCase()); if (!hit) return { error: `No booking ${a.ref}.` };
        if (hit.status === 'cancelled') return { error: `${hit.ref} is already cancelled` };
        if (hit.status === 'confirmed' && !ctx.isInternal) return { error: `${hit.ref} is confirmed and being worked — ask VelOzity to cancel it` };
        return { id: hit.id, ref: hit.ref, status: hit.status, units: hit.units };
      },
      async run(a, ctx) {
        const pre = await this.prepare(a, ctx); if (pre.error) return pre;
        const r = await callRoute(ctx, 'POST', '/bookings/' + pre.id + '/cancel', { reason: String(a.reason).slice(0, 300) }); if (!r.ok) return { error: r.error };
        return { ok: true, receipt: `${pre.ref} cancelled — ${a.reason}${pre.status === 'confirmed' ? ' · plan rows removed' : ''}` };
      },
    },
    {
      name: 'link_container',
      description: 'Put the container number (four letters + seven digits) and/or the MBL on a confirmed sea booking, or the AWB on a confirmed air booking, so tracking and the stages can run. VelOzity and the partner (Operations) may do this; a client may not.',
      input_schema: { type: 'object', properties: { ref: { type: 'string' }, reference: { type: 'string', description: 'container number or AWB' }, mbl: { type: 'string' }, hbl: { type: 'string' }, carrier: { type: 'string' }, vessel: { type: 'string' }, size_ft: { type: 'string', enum: ['20', '40', '45'] } }, required: ['ref'] },
      tier: 'confirm', roles: ['admin', 'ops', 'partner'], write: true,
      summary: (a, pre) => `Put ${[a.reference && (pre && pre.air ? 'AWB ' : 'container ') + String(a.reference).toUpperCase(), a.mbl && 'MBL ' + String(a.mbl).toUpperCase(), a.hbl && 'HBL ' + String(a.hbl).toUpperCase()].filter(Boolean).join(', ') || 'the reference'} on ${pre ? pre.ref : String(a.ref || '').toUpperCase()}${pre && !pre.air ? ' and start tracking' : ''}`,
      async prepare(a, ctx) {
        if (!a.reference && !a.mbl) return { error: 'give the container number / AWB or the MBL' };
        const r = await callRoute(ctx, 'GET', ctx.isPartner ? '/partner/ops/bookings' : '/bookings/ops'); if (!r.ok) return { error: r.error };
        const hit = (r.data.bookings || []).find(b => String(b.ref).toUpperCase() === String(a.ref || '').toUpperCase()); if (!hit) return { error: `No confirmed booking ${a.ref} on the Operations board.` };
        const air = hit.mode === 'Air'; const ref = String(a.reference || '').toUpperCase().replace(/\s+/g, '');
        if (ref && !air && String(hit.load_type).toUpperCase() !== 'LCL' && !/^[A-Z]{4}\d{7}$/.test(ref)) return { error: 'a container number is four letters and seven digits, e.g. CMAU1234567' };
        return { id: hit.id, ref: hit.ref, air, existing: (hit.consignments || []).map(c => c.reference || c.mbl).filter(Boolean) };
      },
      async run(a, ctx) {
        const pre = await this.prepare(a, ctx); if (pre.error) return pre;
        const body = { reference: a.reference || null, mbl: a.mbl || null, hbl: a.hbl || null, carrier: a.carrier || null, vessel: a.vessel || null, size_ft: a.size_ft || null };
        const r = await callRoute(ctx, 'POST', ctx.isPartner ? `/partner/ops/bookings/${pre.id}/link` : `/bookings/${pre.id}/ops/link`, body); if (!r.ok) return { error: r.error };
        const tr = r.data.tracking; const trk = tr ? (tr.status === 200 ? ' · tracking requested from the carrier' : ' · tracking not started (' + (tr.error || tr.message || 'carrier did not accept it') + ')') : '';
        return { ok: true, receipt: `${pre.ref}: ${[a.reference && (pre.air ? 'AWB ' : 'container ') + String(a.reference).toUpperCase(), a.mbl && 'MBL ' + String(a.mbl).toUpperCase()].filter(Boolean).join(', ')} linked${trk}` };
      },
    },
    {
      name: 'mark_stage',
      description: 'Mark a stage on a confirmed booking as done on a date (VelOzity or the partner): origin cleared, departed, arrived, destination cleared, delivered (fc_receipt). The booking needs its container / AWB first. Use when tracking has not seen it or the partner says so.',
      input_schema: { type: 'object', properties: { ref: { type: 'string' }, stage: { type: 'string', enum: ['origin_cleared', 'departed', 'arrived', 'dest_cleared', 'fc_receipt'] }, date: { type: 'string', description: 'YYYY-MM-DD (today if omitted)' }, note: { type: 'string' } }, required: ['ref', 'stage'] },
      tier: 'confirm', roles: ['admin', 'ops', 'partner'], write: true,
      summary: (a, pre) => `Mark ${pre ? pre.ref : String(a.ref || '').toUpperCase()} ${({ origin_cleared: 'cleared at origin', departed: 'departed', arrived: 'arrived', dest_cleared: 'cleared at destination', fc_receipt: 'delivered' })[a.stage] || a.stage} on ${a.date || 'today'}`,
      async prepare(a, ctx) {
        if (a.date && !ymdOk(a.date)) return { error: 'date must be YYYY-MM-DD' }; if (a.date && a.date > ctx.today) return { error: 'a stage cannot be in the future' };
        const r = await callRoute(ctx, 'GET', ctx.isPartner ? '/partner/ops/bookings' : '/bookings/ops'); if (!r.ok) return { error: r.error };
        const hit = (r.data.bookings || []).find(b => String(b.ref).toUpperCase() === String(a.ref || '').toUpperCase()); if (!hit) return { error: `No confirmed booking ${a.ref} on the Operations board.` };
        if (!(hit.consignments || []).length) return { error: `${hit.ref} has no ${hit.mode === 'Air' ? 'AWB' : 'container'} yet — link it first` };
        return { id: hit.id, ref: hit.ref };
      },
      async run(a, ctx) {
        const pre = await this.prepare(a, ctx); if (pre.error) return pre;
        const r = await callRoute(ctx, 'POST', ctx.isPartner ? `/partner/ops/bookings/${pre.id}/milestone` : `/bookings/${pre.id}/ops/milestone`, { stage: a.stage, date: a.date || ctx.today, note: a.note || null }); if (!r.ok) return { error: r.error };
        return { ok: true, receipt: `${pre.ref} ${a.stage.replace('_', ' ')} on ${a.date || ctx.today}${a.note ? ' — ' + a.note : ''}`, undo: { kind: 'mark_stage', id: pre.id, ref: pre.ref, stage: a.stage } };
      },
      async undo(rec, ctx) { const r = await callRoute(ctx, 'POST', ctx.isPartner ? `/partner/ops/bookings/${rec.id}/milestone` : `/bookings/${rec.id}/ops/milestone`, { stage: rec.stage, clear: true }); if (!r.ok) return { error: r.error }; return { ok: true, receipt: `${rec.ref} ${rec.stage.replace('_', ' ')} cleared` }; },
    },
    {
      name: 'mark_collected',
      description: 'Record that a pickup on a confirmed booking was collected on a date (VelOzity or the partner). The pickup is named by its supplier.',
      input_schema: { type: 'object', properties: { ref: { type: 'string' }, supplier: { type: 'string', description: 'which pickup; optional when the booking has one' }, date: { type: 'string', description: 'YYYY-MM-DD (today if omitted)' }, note: { type: 'string' } }, required: ['ref'] },
      tier: 'confirm', roles: ['admin', 'ops', 'partner'], write: true,
      summary: (a, pre) => `Record ${pre ? pre.ref + ' collected at ' + pre.supplier : String(a.ref || '').toUpperCase() + ' collected'} on ${a.date || 'today'}`,
      async prepare(a, ctx) {
        if (a.date && !ymdOk(a.date)) return { error: 'date must be YYYY-MM-DD' };
        const r = await callRoute(ctx, 'GET', ctx.isPartner ? '/partner/ops/pickups' : '/bookings/pickups'); if (!r.ok) return { error: r.error };
        const k = (x) => String(x || '').toLowerCase(); let rows = (r.data.pickups || []).filter(p => String(p.ref).toUpperCase() === String(a.ref || '').toUpperCase() && p.booking_status === 'confirmed');
        if (!rows.length) return { error: `No confirmed booking ${a.ref} with pickups.` }; if (a.supplier) rows = rows.filter(p => k(p.supplier).includes(k(a.supplier)));
        if (rows.length !== 1) return { error: rows.length ? `say which pickup: ${rows.map(p => p.supplier).join(', ')}` : `no pickup at "${a.supplier}" on ${a.ref}` };
        const p = rows[0]; if (p.collected_at) return { error: `${p.supplier} on ${p.ref} is already recorded as collected on ${p.collected_at}` };
        return { id: p.booking_id, pid: p.id, ref: p.ref, supplier: p.supplier, ready: p.ready_date };
      },
      async run(a, ctx) {
        const pre = await this.prepare(a, ctx); if (pre.error) return pre;
        const r = await callRoute(ctx, 'POST', ctx.isPartner ? `/partner/ops/pickups/${pre.id}/${pre.pid}/collected` : `/bookings/${pre.id}/pickups/${pre.pid}/collected`, { date: a.date || ctx.today, note: a.note || null }); if (!r.ok) return { error: r.error };
        const d = a.date || ctx.today; const late = pre.ready && d > pre.ready;
        return { ok: true, receipt: `${pre.ref} collected at ${pre.supplier} on ${d}${late ? ' (after the goods-ready date ' + pre.ready + ')' : ''}`, undo: { kind: 'mark_collected', id: pre.id, pid: pre.pid, ref: pre.ref, supplier: pre.supplier } };
      },
      async undo(rec, ctx) { const r = await callRoute(ctx, 'POST', ctx.isPartner ? `/partner/ops/pickups/${rec.id}/${rec.pid}/collected` : `/bookings/${rec.id}/pickups/${rec.pid}/collected`, { clear: true }); if (!r.ok) return { error: r.error }; return { ok: true, receipt: `${rec.ref}: collection at ${rec.supplier} cleared` }; },
    },
    // ── Pinpoint Go: the phone's queue, read and decided by voice ──
    // The cards come from GET /go/queue, the same ones the page shows, and each carries the HTTP action it offers.
    // go_decide finds the card, reads its sentence back as the proposal, and on yes calls the route the desk would.
    {
      name: 'go_queue',
      description: 'What is waiting on this person right now, as the Pinpoint Go queue shows it: for VelOzity admins the prices to release, partner charges to review, invoices to issue and delivery re-bookings; for a client the prices to accept (with the options), deliveries to acknowledge and charges to acknowledge, plus every live shipment and its stage; for a partner the next stage on each booking, deliveries to book and documents due. Use it for "what needs me", "read them", "what is next", and before go_decide.',
      input_schema: { type: 'object', properties: {} },
      tier: 'read', roles: ['admin', 'ops', 'client', 'partner'],
      async run(a, ctx) {
        const r = await callRoute({ ...ctx, client: null }, 'GET', '/go/queue'); if (!r.ok) return { error: r.error };
        const cards = (r.data.cards || []).map((c, i) => ({ n: i + 1, id: c.id, kind: c.kind, ref: c.ref, client: c.client, title: c.title, sub: c.sub, amount_usd: c.amount == null ? undefined : c.amount, pulse: c.pulse || undefined, blocked: c.blocked || undefined,
          options: c.options ? c.options.map(o => ({ label: o.label, price_usd: o.price, lands: o.lands, recommended: o.recommended || undefined })) : undefined, need_by: c.need_by || undefined,
          delivery: c.delivery || undefined, next: c.next ? { label: c.next.label, say: c.next.say, needs: c.next.needs || undefined } : undefined, docs_missing: c.docs ? c.docs.map(d => d.label + (d.due ? ' due ' + d.due : '')) : undefined,
          yes: c.yes ? { label: c.yes.label, say: c.yes.say, needs: c.yes.needs || undefined } : undefined, no: c.no ? { label: c.no.label, say: c.no.say, needs: c.no.needs || undefined } : undefined, waiting_min: c.age_min == null ? undefined : c.age_min }));
        const motion = (r.data.motion || []).map(m => ({ ref: m.ref, mode: m.mode, headline: m.headline, note: m.note, stage: (m.stages[m.current] || m.stages[5] || {}).label, late: m.tone === 'bad' || undefined }));
        return { role: r.data.role, count: cards.length, cards: take(cards, 20), in_motion: motion.length ? take(motion, 20) : undefined, guide: 'Read the cards in order, one short sentence each (what it is, the amount, the one thing that matters). To act, call go_decide with the card number or reference and yes / no.' };
      },
    },
    {
      name: 'go_decide',
      description: 'Decide a card on the Pinpoint Go queue by voice: yes takes the card\'s action (release the price, send the charge, issue the invoice, accept the price, acknowledge the delivery or charge, mark the next stage, book the delivery); no takes its alternative (decline a charge with a reason, ask to change a delivery). Say which card by its number in the queue ("the first one"), its reference, or its id. Some actions need a detail first: a reason to decline, a date and window to book a delivery, the change the client wants, the container number or AWB — pass it, or ask the person for it.',
      input_schema: { type: 'object', properties: { item: { type: 'string', description: 'card number (1 = first), booking reference, or card id' }, decision: { type: 'string', enum: ['yes', 'no'] }, option: { type: 'string', description: 'when a price has several options: which one to accept, by name (Air, Sea direct, Sea indirect)' }, reason: { type: 'string' }, date: { type: 'string', description: 'YYYY-MM-DD' }, window: { type: 'string', description: 'e.g. 14:00–16:00' }, change: { type: 'string', description: 'what the client wants changed about the delivery' }, reference: { type: 'string', description: 'container number or AWB' } }, required: ['item', 'decision'] },
      tier: 'confirm', roles: ['admin', 'client', 'partner'], write: true,
      summary: (a, pre) => pre ? pre.say + '?' : `${a.decision === 'no' ? 'Decline' : 'Approve'} ${a.item}`,
      async prepare(a, ctx) {
        const r = await callRoute({ ...ctx, client: null }, 'GET', '/go/queue'); if (!r.ok) return { error: r.error };
        const cards = r.data.cards || []; const key = String(a.item || '').trim(); const k = key.toLowerCase();
        const ord = { first: 1, one: 1, second: 2, two: 2, third: 3, three: 3, fourth: 4, four: 4, fifth: 5, five: 5, last: cards.length }[k] || (/^\d+$/.test(k) ? Number(k) : null);
        let card = ord ? cards[ord - 1] : cards.find(c => c.id === key) || cards.find(c => String(c.ref).toUpperCase() === key.toUpperCase()) || cards.find(c => String(c.ref).toUpperCase().endsWith(key.toUpperCase()));
        if (!card) return { error: cards.length ? `Nothing on the queue matches "${key}". The queue has: ${cards.map((c, i) => (i + 1) + '. ' + c.ref + ' (' + c.kind + ')').join(', ')}.` : 'The queue is empty — nothing is waiting.' };
        let act = a.decision === 'no' ? card.no : (card.yes || card.next || (card.delivery && card.delivery.book));
        if (!act) return { error: `${card.ref} has no "${a.decision}" action${card.kind === 'ops' && a.decision === 'yes' ? ' — the delivery must be booked before it can be marked delivered' : ''}.` };
        if (act.local) return { error: `${card.ref}: "${act.label}" only sets the card aside on the phone — nothing to record. Say so.` };
        if (card.blocked && a.decision === 'yes') return { error: `${card.ref} cannot be released yet: ${card.blocked}.` };
        const body = { ...(act.body || {}) }; let say = act.say;
        if (act.choose === 'option_id' && card.options && card.options.length > 1) { const w = String(a.option || '').toLowerCase().trim(); const o = w ? card.options.find(x => x.label.toLowerCase() === w) || card.options.find(x => x.label.toLowerCase().includes(w)) : card.options.find(x => x.recommended); if (!o) return { error: `${card.ref} has ${card.options.length} options: ${card.options.map(x => x.label + ' USD ' + x.price).join(', ')}. Say which.` }; body.option_id = o.id; say = `Accept ${o.label} on ${card.ref} at USD ${Number(o.price).toLocaleString('en-US')}`; }
        if (act.needs === 'reason') { if (!String(a.reason || '').trim()) return { needs_confirmation: true, error: 'a reason is needed to decline — ask for it' }; body.reason = String(a.reason).slice(0, 300); say += ' — ' + body.reason; }
        if (act.needs === 'change') { if (!String(a.change || '').trim()) return { needs_confirmation: true, error: 'ask what day or time the client wants instead' }; body.change = String(a.change).slice(0, 400); say += ': ' + body.change; }
        if (act.needs === 'date_window') { if (!ymdOk(a.date || '')) return { needs_confirmation: true, error: 'ask for the delivery date (and window)' }; body.date = a.date; if (a.window) body.window = String(a.window).replace(/\s*-\s*/, '–'); say += ` for ${a.date}${a.window ? ' ' + a.window : ''}`; }
        if (act.needs === 'reference') { if (!String(a.reference || '').trim()) return { needs_confirmation: true, error: 'ask for the container number or AWB' }; const ref = String(a.reference).toUpperCase().replace(/\s+/g, ''); if (card.mode === 'Air') body.reference = ref; else if (/^[A-Z]{4}\d{7}$/.test(ref)) body.reference = ref; else body.mbl = ref; say += ': ' + ref; }
        return { say, card: card.id, ref: card.ref, client: card.client, method: act.method, path: act.path, body };
      },
      async run(a, ctx) {
        const pre = await this.prepare(a, ctx); if (pre.error) return pre;
        const r = await callRoute({ ...ctx, client: pre.client }, pre.method, pre.path, pre.body); if (!r.ok) return { error: r.error };
        return { ok: true, receipt: pre.say.replace(/\?$/, '') + ' — done' };
      },
    },
    // ── Phase 3c: Pulse as an actor — tasks and its own mailbox ──
    {
      name: 'list_tasks',
      description: 'Pulse\'s task list for this client: things handed to Pulse or to people in chat and meetings, with owner, due date, status (open, waiting for a reply, replied, done) and any email replies received. Use for "what is outstanding", "did Kerry reply", "what did you send".',
      input_schema: { type: 'object', properties: { status: { type: 'string', description: 'open (default) | done | cancelled | all' } } },
      tier: 'read', roles: ['admin'], internalOnly: true,
      async run(a, ctx) {
        const r = await callRoute(ctx, 'GET', `/pulse/tasks?status=${encodeURIComponent(a.status || 'open')}`); if (!r.ok) return { error: r.error };
        return { count: (r.data.tasks || []).length, open: r.data.open, today: ctx.today,
          tasks: take((r.data.tasks || []).map(t => ({ id: t.id, title: t.title, owner: t.owner, status: t.status, due: t.due_at, about: t.about, created: String(t.created_at).slice(0, 10), outcome: t.outcome || null,
            overdue: !!(t.due_at && String(t.due_at).slice(0, 10) < ctx.today && ['open', 'waiting', 'replied'].includes(t.status)),
            emails: (t.emails || []).map(e => ({ to: e.to, subject: e.subject, status: e.status, sent: e.sent_at ? String(e.sent_at).slice(0, 16) : null })),
            replies: (t.replies || []).map(x => ({ from: x.from_addr, at: String(x.received_at).slice(0, 16), text: String(x.text || '').slice(0, 400) })) })), 40) };
      },
    },
    {
      name: 'create_task',
      description: 'Record a task: something for Pulse or a person to do, with an optional due date and what it is about. Use for "remind me to…", "add a task…", "Yash to chase…", or an action agreed in a meeting that cannot be done right now. If the task is an email Pulse should send, use send_email instead.',
      input_schema: { type: 'object', properties: { title: { type: 'string' }, detail: { type: 'string' }, owner: { type: 'string', description: '"pulse", "me", or a person\'s name (default pulse)' }, due: { type: 'string', description: 'YYYY-MM-DD or YYYY-MM-DDTHH:MM' }, about: { type: 'string', description: 'movement reference, PO or week it concerns' } }, required: ['title'] },
      tier: 'auto', roles: ['admin'], internalOnly: true, write: true,
      summary: (a) => `Add task “${a.title}”${a.owner && a.owner !== 'pulse' ? ` for ${a.owner}` : ''}${a.due ? ` due ${fmtWhen(a.due)}` : ''}`,
      async run(a, ctx) {
        const title = String(a.title || '').trim(); if (!title) return { error: 'title required' };
        const owner = !a.owner || /^pulse$/i.test(a.owner) ? 'pulse' : (/^me$/i.test(a.owner) ? (ctx.userName || 'me') : String(a.owner).trim());
        const r = await callRoute(ctx, 'POST', '/pulse/tasks', { title, detail: a.detail || null, owner, due_at: a.due || null, about: a.about || null, source: ctx.style === 'spoken' ? 'voice' : 'chat', created_by_name: ctx.userName || null });
        if (!r.ok) return { error: r.error };
        const t = r.data.task;
        return { ok: true, receipt: `Task #${t.id}: ${t.title}${owner !== 'pulse' ? ` — ${owner}` : ''}${t.due_at ? `, due ${fmtWhen(t.due_at)}` : ''}`, task_id: t.id, undo: { kind: 'task_cancel', id: t.id } };
      },
      async undo(rec, ctx) { const r = await callRoute(ctx, 'PATCH', `/pulse/tasks/${rec.id}`, { status: 'cancelled', outcome: 'Undone' }); return r.ok ? { ok: true, receipt: `Task #${rec.id} removed` } : { error: r.error }; },
    },
    {
      name: 'update_task',
      description: 'Close, reopen, reassign or re-date a task from list_tasks: status done | cancelled | open, with an outcome line; or a new owner or due date.',
      input_schema: { type: 'object', properties: { id: { type: 'integer' }, status: { type: 'string', enum: ['done', 'cancelled', 'open'] }, outcome: { type: 'string' }, owner: { type: 'string' }, due: { type: 'string' } }, required: ['id'] },
      tier: 'auto', roles: ['admin'], internalOnly: true, write: true,
      summary: (a) => `${a.status === 'done' ? 'Close' : a.status === 'cancelled' ? 'Cancel' : 'Update'} task #${a.id}${a.outcome ? `: ${a.outcome}` : ''}`,
      async run(a, ctx) {
        const body = {}; if (a.status) body.status = a.status; if (a.outcome !== undefined) body.outcome = a.outcome; if (a.owner) body.owner = a.owner; if (a.due) body.due_at = a.due;
        const r = await callRoute(ctx, 'PATCH', `/pulse/tasks/${Number(a.id)}`, body); if (!r.ok) return { error: r.error };
        const t = r.data.task;
        return { ok: true, receipt: `Task #${t.id} ${t.status === 'done' ? 'closed' : t.status === 'cancelled' ? 'cancelled' : 'updated'}: ${t.title}`, undo: { kind: 'task_restore', id: t.id, previous: r.data.previous } };
      },
      async undo(rec, ctx) { const p = rec.previous || {}; const r = await callRoute(ctx, 'PATCH', `/pulse/tasks/${rec.id}`, { status: p.status || 'open', outcome: p.outcome || '', due_at: p.due_at || null, owner: p.owner || 'pulse' }); return r.ok ? { ok: true, receipt: `Task #${rec.id} is back to ${p.status || 'open'}` } : { error: r.error }; },
    },
    {
      name: 'send_email',
      description: 'Send an email from Pulse\'s own mailbox (pulseAI@velozity.au) on behalf of the person asking — to a client, partner or colleague at a known address. Write a short, plain, professional body; do not add a greeting signature, Pulse signs it. Pulse holds the message for 60 seconds before it goes, so the person can say "Pulse, stop". Only addresses at known client, partner or VelOzity domains are accepted. Always state recipient and gist in your reply.',
      input_schema: { type: 'object', properties: { to: { type: 'array', items: { type: 'string' } }, cc: { type: 'array', items: { type: 'string' } }, subject: { type: 'string' }, body: { type: 'string' }, about: { type: 'string', description: 'movement reference, PO or week this concerns' }, task_id: { type: 'integer', description: 'existing task this email belongs to, if any' } }, required: ['to', 'subject', 'body'] },
      tier: 'auto', roles: ['admin'], internalOnly: true, write: true, hold: true,
      summary: (a) => `Email ${(a.to || []).join(', ')}: “${a.subject}”`,
      async run(a, ctx) {
        const r = await callRoute(ctx, 'POST', '/pulse/email', { to: a.to, cc: a.cc || [], subject: a.subject, body: a.body, about: a.about || null, task_id: a.task_id || null, source: ctx.style === 'spoken' ? 'voice' : 'chat', created_by_name: ctx.userName || null });
        if (!r.ok) return { error: r.error };
        const d = r.data;
        return { ok: true, receipt: `Emailing ${d.to.join(', ')}${d.cc && d.cc.length ? ` (cc ${d.cc.join(', ')})` : ''}: “${d.subject}” — sends in ${d.hold_seconds} seconds unless you say stop. Task #${d.task_id}.`,
          hold_until: d.hold_until, task_id: d.task_id, undo: { kind: 'email_recall', id: d.email_id, task_id: d.task_id } };
      },
      async undo(rec, ctx) { const r = await callRoute(ctx, 'POST', `/pulse/email/${rec.id}/recall`, {}); return r.ok ? { ok: true, receipt: 'Stopped — the email was not sent' } : { error: r.error }; },
    },
  ];
  // Simulator (multi-lot) tools — their own module; same registry, same guards.
  TOOLS.push(...require('./pulse_sim_tools')({ callRoute, ymdOk, mondayOf, addDays, weekFromText, fmtShort: (s) => fmtShort(s), take }));
  TOOLS.push(...require('./pulse_sea_tools')({ callRoute, take }));
  TOOLS.push(...require('./pulse_overage_tools')({ callRoute, take }));

  // ── Write-tool helpers ──
  const STAGE_LABEL = { packing_list_ready: 'packing list ready', origin_cleared: 'origin cleared', departed: 'departure', arrived: 'arrival', dest_cleared: 'destination clearance', fc_receipt: 'FC receipt' };
  const ALERT_LABEL = { fc_moved: 'delivery date moved', unconfirmed: 'milestone unconfirmed', no_quote: 'no carrier quote' };
  const fmtShort = (ymd) => { const s = String(ymd || '').slice(0, 10); const d = new Date(s + 'T00:00:00Z'); return isNaN(d) ? s : d.toLocaleDateString('en-AU', { day: 'numeric', month: 'short', timeZone: 'UTC' }); };
  const fmtWhen = (dt) => { const s = String(dt || ''); return s.length > 10 ? `${fmtShort(s)} ${s.slice(11, 16)}` : fmtShort(s); };
  const localNow = () => { const p = new Intl.DateTimeFormat('en-CA', { timeZone: 'Australia/Sydney', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', hour12: false }).formatToParts(new Date()); const g = (t) => (p.find(x => x.type === t) || {}).value; return `${g('year')}-${g('month')}-${g('day')}T${g('hour') === '24' ? '00' : g('hour')}:${g('minute')}`; };

  // Lanes named by supplier or ticket → lane keys from the week's plan (via week status).
  async function resolveLanes(ctx, ws, mode, names) {
    const want = (Array.isArray(names) ? names : [names]).map(x => String(x || '').trim()).filter(Boolean);
    if (!want.length) return { error: 'at least one lane (supplier or ticket) is required' };
    const st = await callRoute(ctx, 'GET', `/consignments/week-status?week=${ws}`); if (!st.ok) return { error: st.error };
    const lanes = (st.data.lanes || []).filter(l => !mode || String(l.freight || '').toLowerCase() === String(mode).toLowerCase() || !l.freight);
    const keys = [], labels = [], missing = [];
    for (const w of want) {
      const wl = w.toLowerCase();
      const hit = lanes.filter(l => String(l.ticket || '').toLowerCase() === wl || String(l.supplier || '').toLowerCase() === wl || String(l.supplier || '').toLowerCase().startsWith(wl));
      if (hit.length === 1) { keys.push(hit[0].key); labels.push(`${hit[0].supplier} (${hit[0].ticket})`); }
      else if (hit.length > 1) return { error: `“${w}” matches ${hit.length} lanes in ${isoWeek(ws)}: ${hit.map(l => l.supplier + ' ' + l.ticket).join(', ')} — give the ticket` };
      else missing.push(w);
    }
    if (missing.length) return { error: `no ${mode || ''} lane in the ${isoWeek(ws)} plan for: ${missing.join(', ')}`, lanes_in_week: take(lanes.map(l => `${l.supplier} (${l.ticket}, ${l.freight})`), 12) };
    let facility = '';
    try { const plan = await callRoute(ctx, 'GET', `/plan/weeks/${ws}`); facility = (Array.isArray(plan.data) ? plan.data : []).map(r => String(r.facility_name || r.facility || '').trim()).find(Boolean) || ''; } catch (_) {}
    if (!facility) { const cs = st.data.consignments || []; facility = (cs.find(c => c.facility) || {}).facility || 'VOZ_KY'; }
    return { keys, labels, facility };
  }
  // The consignment POST overwrites every field it knows, so an amendment must resend them all.
  function fullBody(c, patch) {
    return Object.assign({ consignment_uid: c.consignment_uid, week_start: c.week_start, facility: c.facility, mode: c.mode, reference: c.reference, size_ft: c.size_ft, carrier: c.carrier,
      vessel: c.vessel, transit_days: c.transit_days, departure_planned: c.departure_planned, shipment_ref: c.shipment_ref, hbl: c.hbl, mbl: c.mbl, status: c.status, lanes: c.lanes || [] }, patch);
  }
  // A movement named any way a person would: uid, container, AWB, ticket. One match or an
  // error that lists the candidates — a write must never guess between two containers.
  async function resolveMovement(ctx, text) {
    const q = String(text || '').trim(); if (!q) return { error: 'which movement? give a container number, AWB, ticket or uid' };
    const get = async (uid) => { const r = await callRoute(ctx, 'GET', `/consignments/${encodeURIComponent(uid)}`); return r.ok ? r.data : null; };
    let d = /^[0-9a-f]{8}-[0-9a-f]{4}-/i.test(q) || /^cg[_-]/i.test(q) ? await get(q) : null;
    if (!d) {
      const f = await callRoute(ctx, 'GET', `/consignments/find?q=${encodeURIComponent(q)}`);
      if (!f.ok) return { error: f.error };
      let hits = Array.isArray(f.data) ? f.data : (f.data.hits || f.data.results || []);
      const exact = hits.filter(h => String(h.reference || '').trim().toLowerCase() === q.toLowerCase());
      if (exact.length) hits = exact;
      if (!hits.length) return { error: `no movement matches “${q}” in the last 10 weeks` };
      if (hits.length > 1) return { error: `“${q}” matches ${hits.length} movements; say which`, candidates: take(hits.map(h => ({ uid: h.uid || h.consignment_uid, reference: h.reference, mode: h.mode, week: h.week_start, iso: isoWeek(h.week_start) })), 6) };
      d = await get(hits[0].uid || hits[0].consignment_uid);
      if (!d) return { error: 'could not load that movement' };
    }
    const c = d.consignment || d;
    return { uid: c.consignment_uid, c, tracking: d.tracking || null, reference: c.reference || '', week: c.week_start, facility: c.facility || '', mode: c.mode,
      label: c.reference ? `${c.mode === 'Air' ? 'flight' : 'container'} ${c.reference}` : `the unadvised ${String(c.mode || '').toLowerCase()} movement in ${isoWeek(c.week_start)}` };
  }
  // Evidence that a stage happened, or null. The rule agreed 21 Nov: Auto-tier confirms only
  // where tracking (or a recorded delivery) shows it; the two origin stages run to schedule.
  async function corroboration(ctx, mv, stage) {
    if (stage === 'packing_list_ready' || stage === 'origin_cleared') return 'origin schedule';
    const evs = ((mv.tracking && mv.tracking.events) || []).map(e => String(e.event || ''));
    const has = (re) => evs.some(e => re.test(e));
    if (stage === 'departed' && has(/vessel_departed$/)) return 'tracking shows the vessel departed';
    if (stage === 'arrived' && has(/vessel_arrived$|vessel_discharged$/)) return 'tracking shows the vessel arrived';
    if (stage === 'dest_cleared' && has(/\.available$|full_out$/)) return 'tracking shows the container released';
    if (stage === 'fc_receipt') { const rc = await readReceipts(ctx, mv); const r = !rc.error && rc.receipts[mv.uid]; if (r && r.delivery_local) return `delivered ${fmtShort(r.delivery_local)} per last mile`; }
    return null;
  }
  async function readReceipts(ctx, mv) {
    if (!mv.facility) return { error: `${mv.label} has no facility recorded, so its last-mile record cannot be found` };
    const r = await callRoute(ctx, 'GET', `/flow/week/${mv.week}?facility=${encodeURIComponent(mv.facility)}`);
    if (!r.ok) return { error: r.error };
    const data = (r.data && r.data.data) || {};
    const receipts = (data.lastmile_receipts && typeof data.lastmile_receipts === 'object') ? data.lastmile_receipts : {};
    return { receipts, data };
  }
  async function writeReceipts(ctx, mv, receipts) {
    const r = await callRoute(ctx, 'POST', `/flow/week/${mv.week}?facility=${encodeURIComponent(mv.facility)}`, { lastmile_receipts: receipts });
    return r.ok ? { ok: true } : { error: r.error };
  }
  async function restoreReceipt(ctx, rec) {
    const mv = { uid: rec.uid, week: rec.week, facility: rec.facility, label: rec.uid };
    const rc = await readReceipts(ctx, mv); if (rc.error) return rc;
    if (rec.prev) rc.receipts[rec.uid] = rec.prev; else delete rc.receipts[rec.uid];
    const w = await writeReceipts(ctx, mv, rc.receipts); if (w.error) return w;
    return { ok: true, receipt: 'Put the last-mile record back as it was' };
  }
  async function restoreMilestone(ctx, rec) {
    const body = rec.prev && rec.prev.state !== 'assumed' && rec.prev.actual_at
      ? { stage: rec.stage, actual_at: rec.prev.actual_at, note: rec.prev.note || undefined }
      : { stage: rec.stage, clear: true };
    const r = await callRoute(ctx, 'POST', `/consignments/${encodeURIComponent(rec.uid)}/milestone`, body);
    return r.ok ? { ok: true, receipt: body.clear ? `${STAGE_LABEL[rec.stage]} is back to planned (unconfirmed)` : `${STAGE_LABEL[rec.stage]} is back to ${fmtShort(rec.prev.actual_at)}` } : { error: r.error };
  }

  // Week text → Monday. Accepts a date, "W46", "this week", "last week".
  function resolveWeek(text, ctx) {
    const s = String(text || '').trim().toLowerCase();
    if (!s || s === 'this week' || s === 'current') return mondayOf(ctx.today);
    if (s === 'last week' || s === 'previous week') return addDays(mondayOf(ctx.today), -7);
    if (s === 'next week') return addDays(mondayOf(ctx.today), 7);
    if (ymdOk(s)) return mondayOf(s);
    return weekFromText(s, ctx.today);
  }

  // ── Role filter: the only tools the model is ever shown ──
  // ctx.role is Pinpoint's label (Admin, Ops, Client, Facility/partner); ctx.isInternal is
  // the org type. A tool is visible only if both pass; the route guard still runs on call.
  function roleKey(ctx) {
    const r = String(ctx.role || '').toLowerCase();
    if (!ctx.isInternal) return ctx.isPartner ? 'partner' : 'client';
    if (r.startsWith('admin')) return 'admin';
    return 'ops';
  }
  // PULSE_WRITES=off on Render hides every write tool at once — the kill switch for Phase 3.
  const writesOff = () => /^(off|0|false|no)$/i.test(String(process.env.PULSE_WRITES || ''));
  function toolsFor(ctx) {
    const rk = roleKey(ctx);
    // noInternalOnly: a meeting room may have a client in it, so finance never reaches the model there.
    return TOOLS.filter(t => (!t.internalOnly || (ctx.isInternal && !ctx.noInternalOnly)) && t.roles.includes(rk) && !(t.write && (writesOff() || ctx.readOnly)));   // readOnly: the API channel answers, never acts
  }
  function anthropicTools(ctx) {
    return toolsFor(ctx).map(t => ({ name: t.name, description: t.description, input_schema: t.input_schema }));
  }

  // ── Run one tool ──
  async function runTool(name, args, ctx) {
    const t = toolsFor(ctx).find(x => x.name === name);
    if (!t) return { error: `tool ${name} is not available to this user` };
    const started = Date.now();
    try {
      const out = await t.run(args || {}, ctx);
      const text = JSON.stringify(out);
      // Hard cap on what goes back to the model. Trimmed shapes above keep this rare.
      const MAX = 14000;
      const result = text.length > MAX ? { truncated: true, note: 'result cut at ' + MAX + ' characters; ask a narrower question', preview: text.slice(0, MAX) } : out;
      return { ok: !out || !out.error, result, ms: Date.now() - started, tier: t.tier };
    } catch (e) {
      logger.warn('[pulse-tools] ' + name + ' failed:', e.message);
      return { ok: false, result: { error: String(e.message || e) }, ms: Date.now() - started, tier: t.tier };
    }
  }

  // ── Spoken mode ──
  // In a meeting the answer is heard, not read. Short, no tables, references spelled so a
  // listener can write them down, numbers rounded unless the exact figure is the point.
  // ── a partner's email, read into what it asks Pinpoint to record ──
  const EXTRACT_GUIDE = (persona) => [
    'EXTRACTION. An email from VelOzity\'s partner (the forwarder / origin agent) about a booking follows. Read it and answer with ONE JSON object and nothing else — no prose, no markdown fence.',
    `Shape: {"booking_ref": "<the Pinpoint reference in the mail, e.g. ${persona && persona.ref_example || 'SHB-2612-004'}, or null>", "items": [ ... ], "summary": "<one plain sentence of what the partner says>"}`,
    'Each item is one of:',
    '  {"kind":"charge","category":"magnetic_inspection|dg_inspection|customs_exam|remeasure|storage|fumigation|redelivery|other","cost_amount":<number, the partner\'s cost>,"currency":"USD","description":"<why, in the partner\'s words, one line>"}',
    '  {"kind":"delivery","date":"YYYY-MM-DD","window":"HH:MM–HH:MM or null","note":"<dock, contact, or null>"}',
    '  {"kind":"stage","stage":"collected|origin_cleared|departed|arrived|dest_cleared|fc_receipt","date":"YYYY-MM-DD","reference":"<container number, AWB or MBL if given, else null>"}',
    '  {"kind":"document","label":"<which document>","note":"<what about it>"}',
    'Rules: only what the mail states — never infer an amount, a date or a stage. Dates relative to the mail ("tomorrow", "Friday") resolve from the mail\'s date given to you; if none can be resolved, use null. A currency other than USD stays as written in currency. "fc_receipt" means delivered to the client\'s door. If the mail asks nothing of Pinpoint (a thank-you, a question), items is [].',
  ].join('\n');

  // ── /v1/pulse/ask: a client's own system asking ──
  const API_GUIDE = [
    '## API channel',
    'This question arrived through the client\'s API (POST /v1/pulse/ask), from their own system, not a person at a screen. Answer in plain text: 1–4 short sentences, no markdown, no bullet symbols, no tables, no greeting. State facts with their dates and references spelled normally (MSKU1234567).',
    'You can only READ here. If the question asks for a change (accept, rebook, confirm, amend, cancel), say in one sentence that changes go through the API\'s own endpoints (documented at /v1/docs) or Ask VelOzity, and answer whatever part is a question.',
    'Never mention cost, margin, markup, VelOzity\'s partner or who does the work. If the question is outside this client\'s shipments, say so in one sentence.',
  ].join('\n');

  // ── Pinpoint Go: the phone ──
  // The person is on a phone with the queue in front of them. One card at a time, decisions by voice.
  const GO_GUIDE = [
    '## Pinpoint Go (phone)',
    'The person is on their phone, in Pinpoint Go: the screen shows the cards of the queue (go_queue) and a microphone. Keep to the queue unless they ask something else.',
    '- "What needs me", "read them", "next": call go_queue and read ONE card per sentence — the reference, what it is, the amount, the one fact that matters (lands early / above the auto line / delivered Tuesday). Say how many there are first ("Four. First —"). Never read all the detail of every card.',
    '- "Approve / release / send / accept / acknowledge / done / yes" on a card: call go_decide with that card and yes. "Approve the first two": two go_decide calls. The tool proposes; the page shows the sentence and the person confirms with a tap or by saying yes — do not ask a second question.',
    '- "Decline / reject / no / change": go_decide with no. If it needs a reason, a date, a window or a change, ask for that one thing in one short sentence.',
    '- For a client: never mention cost, margin, markup, VelOzity\'s partner or who does the work. "Ask VelOzity" is the phrase. Recommend what serves the client\'s need-by date and budget, and say why in one sentence.',
    '- For a partner: stages, deliveries, documents and charges only; never a price.',
    '- Say a booking reference as its last four characters once it has been introduced ("zero zero four").',
  ].join('\n');
  const SPOKEN_GUIDE = [
    '## Spoken mode',
    'Your answer will be read aloud by a voice. Write for the ear:',
    '- Two or three short sentences. Lead with the answer, then one reason or one next step. Never more than 60 words unless asked for detail.',
    '- No markdown, no bullet points, no tables, no headings, no emoji.',
    '- Spell container numbers and AWBs letter by letter with spaces, digits in groups of three or four: "M S K U, nine nine nine, zero zero zero one". Zendesk tickets as digits: "eight three one seven nine". Weeks as "week forty-six".',
    '- Round units to the nearest hundred unless the exact count is what was asked. Say dates as "the sixteenth of October".',
    '- If something is planned and not yet confirmed, say "planned" or "awaiting confirmation", never "done".',
    '- If you do not have it, say so in one sentence and name where it would be.',
  ].join('\n');

  // Reference spelling for text-to-speech, applied to the final spoken string so the model
  // does not have to get it right every time.
  function speakable(text) {
    const digits = (d) => d.split('').join(' ');
    return String(text || '')
      // Container numbers: four letters, seven digits → "M S K U, 9 9 9, 0 0 0 1"
      .replace(/\b([A-Z]{4})(\d{3})(\d{4})\b/g, (m, a, d1, d2) => `${a.split('').join(' ')}, ${digits(d1)}, ${digits(d2)}`)
      // Zendesk-style 5–6 digit tickets → spaced digits
      .replace(/\b(\d{5,6})\b/g, (m, d) => digits(d))
      .replace(/\bW(\d{1,2})\b/g, (m, n) => 'week ' + n)
      .replace(/[*_#`>]/g, '');
  }

  // How Pulse writes when it is answering an EMAIL rather than a chat (Phase 3d).
  const EMAIL_GUIDE = (persona) => [
    'EMAIL MODE. You are replying to an email sent to Pulse\'s mailbox. ' + (persona && persona.as === 'client'
      ? `The sender is a client user at ${persona.client || 'the client'}; answer only from that client\'s data. `
      : 'The sender is a VelOzity colleague or partner replying on a thread Pulse started. ') +
    'Write 2–6 short plain sentences, no markdown, no bullet symbols, no tables, no greeting and no sign-off (Pulse adds those). State facts with their dates. Spell references normally (MSKU1234567), not letter by letter.',
    'You can only READ. If the email asks for a change (rebooking, confirming, amending, labels, invoices) or for something you cannot answer from the tools, say in one sentence that you have passed it to the VelOzity team, and end your reply with the exact token [[HANDOVER]] on its own line. Never promise an action, never invent a figure, never mention tools or Pinpoint internals.',
    'If the email is just an acknowledgement or thanks with no question, reply with exactly [[NOREPLY]].',
  ].join('\n');
  // In a meeting (Phase 4): spoken, brief, and nothing is changed live.
  const MEETING_GUIDE = (p) => [
    `MEETING MODE. You are a participant in a ${p.title ? `meeting "${p.title}"` : 'meeting'} for ${p.client || 'the client'}${Array.isArray(p.attendees) && p.attendees.length ? ` with ${p.attendees.slice(0, 8).join(', ')}` : ''}. ${p.speaker ? `${p.speaker} just addressed you.` : ''}`,
    'Answer in ONE or TWO short sentences for the ear; offer "I can put the detail in the notes" rather than listing. Figures rounded, dates as day and month, references spoken plainly.',
    'Nothing changes during the meeting. If asked to do something, the tool will return {proposed:true}: reply with one short sentence that it is noted and will be confirmed in Pinpoint after the meeting. Never say it is done.',
    'Finance, margins and costs are never discussed in a meeting.',
    p.context ? `What was said in the last ${20} minutes (oldest first):\n${p.context}` : 'Nothing has been said yet.',
  ].join('\n');
  const findTool = (name, ctx) => toolsFor(ctx).find(x => x.name === name) || null;
  // Undo a previous run, through the tool that made it.
  async function undoTool(name, record, ctx) {
    const t = findTool(name, ctx);
    if (!t || typeof t.undo !== 'function') return { ok: false, result: { error: 'this action cannot be undone' } };
    const started = Date.now();
    try { const out = await t.undo(record, ctx); return { ok: !out || !out.error, result: out, ms: Date.now() - started }; }
    catch (e) { return { ok: false, result: { error: String(e.message || e) }, ms: Date.now() - started }; }
  }
  return { TOOLS, toolsFor, anthropicTools, runTool, undoTool, findTool, resolveWeek, isoWeek, mondayOf, EXTRACT_GUIDE, API_GUIDE, GO_GUIDE, SPOKEN_GUIDE, EMAIL_GUIDE, MEETING_GUIDE, speakable, callRoute };
};
