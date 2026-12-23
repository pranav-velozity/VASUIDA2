// Pulse tools for sea freight quotes: read the week's sailings with Pulse's Plan A / B, and approve one.
// Everything goes through the /sea routes as the caller, so a client never sees cost, margin or the
// partner, and a VelOzity admin sees all of it. Same registry, same guards as the other tools.
module.exports = function seaTools({ callRoute, take }) {
  const fmt = (ymd) => { const s = String(ymd || '').slice(0, 10); const d = new Date(s + 'T00:00:00Z'); return isNaN(d) ? s : d.toLocaleDateString('en-AU', { weekday: 'short', day: 'numeric', month: 'short', timeZone: 'UTC' }).replace(',', ''); };
  const shape = (d) => ({ id: d.id, week: d.label, anchor: d.anchor_kind === 'week' ? 'ex-factory ' + fmt(d.anchor_date) : 'goods ready ' + fmt(d.anchor_date), cutoffs_from: fmt(d.cutoff_from), state: d.state, decide_by: fmt(d.decide_by),
    containers: { '20': d.containers_20, '40hq': d.containers_40, same_sailing: d.same_sailing }, approved: d.state === 'approved' ? { by: d.approved_by, at: d.approved_at, how: d.approved_how, total_usd: d.approved_total } : null,
    pulse: d.pulse ? { plan_a: d.pulse.plan_a, plan_b: d.pulse.plan_b, why_a: d.pulse.why_a, why_b: d.pulse.why_b } : null,
    sailings: d.sailings.map(s => ({ id: s.id, carrier: s.name, service: s.service, bookable: s.bookable, not_bookable_because: s.bookable ? undefined : s.reason, cutoff: fmt(s.cutoff), sails: fmt(s.etd), arrives_port: fmt(s.eta), at_fc: fmt(s.at_fc), transit_port_to_port_days: s.transit_days, door_to_door_days: s.door_to_door,
      usd_20: s.price_20, usd_40hq: s.price_40, week_total_usd: s.total, plan: s.is_a ? 'A' : s.is_b ? 'B' : (d.pulse && d.pulse.plan_a === s.id ? 'Pulse suggests A' : d.pulse && d.pulse.plan_b === s.id ? 'Pulse suggests B' : null),
      last_10_arrivals: s.performance && s.performance.n ? { on_time: s.performance.on_time, of: s.performance.n, avg_days_late: s.performance.avg_late, rolled: s.performance.rolled } : 'no history on this lane',
      ...(s.cost_20 != null ? { cost_20: s.cost_20, cost_40hq: s.cost_40, margin_usd: s.margin } : {}), note: s.note || undefined, on_this_one: d.pulse && d.pulse.on && d.pulse.on[s.carrier_id] || undefined })) });
  return [
    {
      name: 'get_sea_quotes',
      description: 'Sea freight quotes: the weeks open for a sailing decision and the recent approvals — every carrier on the panel with cut-off, sailing, arrival, at-the-FC date, transit (port to port and door to door), 20\' / 40\' HQ prices, the week total for the planned containers, each carrier\'s last ten arrivals on the lane, and Pulse\'s Plan A / Plan B with the reasoning. Use for "which sailing", "what did Pulse suggest for W05", "how reliable is Evergreen", "what did we approve last week". A week not listed is not open.',
      input_schema: { type: 'object', properties: { week: { type: 'string', description: 'optional: "W05" or the ex-factory Monday YYYY-MM-DD; omit for every open week and the last approvals' } } },
      tier: 'read', roles: ['admin', 'ops', 'client'],
      async run(a, ctx) {
        const r = await callRoute(ctx, 'GET', '/sea/decisions?limit=12'); if (!r.ok) return { error: r.status === 404 ? 'sea quotes are not on for this client' : r.error };
        const q = String(a.week || '').trim().toUpperCase(); let list = r.data.decisions || [];
        if (q) list = list.filter(d => d.label === q || d.anchor_date === q || d.week_start === q);
        if (q && !list.length) return { error: `${q} is not open — opened weeks: ${(r.data.decisions || []).map(d => d.label).join(', ') || 'none'}` };
        return { client: r.data.client, stats: r.data.stats, open: take(list.filter(d => d.state !== 'approved').map(shape), 4), approved: take(list.filter(d => d.state === 'approved').map(shape), 6) };
      },
    },
    {
      name: 'approve_sailing',
      description: 'Approve the sailing for an open week: Plan A (and optionally Plan B) by carrier name or sailing id. Omit plan_a to approve Pulse\'s suggestion. Freezes the price; VelOzity books it. A client may only approve its own weeks. Ask before calling unless the person has clearly said to approve.',
      input_schema: { type: 'object', properties: { week: { type: 'string', description: '"W05" or the ex-factory Monday' }, plan_a: { type: 'string', description: 'carrier name or sailing id; omit for Pulse\'s A' }, plan_b: { type: 'string', description: 'carrier name or sailing id; omit for Pulse\'s B' }, containers_20: { type: 'integer' }, containers_40: { type: 'integer' } }, required: ['week'] },
      tier: 'confirm', roles: ['admin', 'client'], write: true,
      async run(a, ctx) {
        const r = await callRoute(ctx, 'GET', '/sea/decisions?limit=12'); if (!r.ok) return { error: r.error };
        const q = String(a.week || '').trim().toUpperCase(); const d = (r.data.decisions || []).find(x => x.label === q || x.anchor_date === q || x.week_start === q);
        if (!d) return { error: `${q} is not open` }; if (d.state === 'approved') return { error: `${d.label} is already approved` };
        const find = (v) => { if (!v) return null; const t = String(v).trim().toLowerCase(); const s = d.sailings.find(x => x.id === v) || d.sailings.find(x => x.name.toLowerCase() === t) || d.sailings.find(x => x.name.toLowerCase().includes(t)); return s; };
        const A = a.plan_a ? find(a.plan_a) : null; if (a.plan_a && !A) return { error: `no carrier "${a.plan_a}" on ${d.label}: ${d.sailings.map(s => s.name).join(', ')}` }; if (A && !A.bookable) return { error: `${A.name} is not bookable for ${d.label}: ${A.reason}` };
        const B = a.plan_b ? find(a.plan_b) : null; if (a.plan_b && !B) return { error: `no carrier "${a.plan_b}" on ${d.label}` };
        if (a.containers_20 != null || a.containers_40 != null) { const p = await callRoute(ctx, 'PUT', `/sea/decisions/${d.id}`, { ...(a.containers_20 != null ? { containers_20: a.containers_20 } : {}), ...(a.containers_40 != null ? { containers_40: a.containers_40 } : {}) }); if (!p.ok) return { error: p.error }; }
        const body = {}; if (A) body.plan_a = A.id; if (B) body.plan_b = B.id;
        const x = await callRoute(ctx, 'POST', `/sea/decisions/${d.id}/approve`, body); if (!x.ok) return { error: x.error };
        const v = x.data; const pa = v.sailings.find(s => s.is_a) || {}, pb = v.sailings.find(s => s.is_b);
        return { ok: true, week: v.label, plan_a: pa.name, plan_b: pb ? pb.name : null, at_fc: fmt(pa.at_fc), total_usd: v.approved_total, receipt: `${v.label}: ${pa.name}${pb ? ' with ' + pb.name + ' as Plan B' : ''} approved${v.approved_total != null ? ' at USD ' + Number(v.approved_total).toLocaleString('en-US') : ''} — at the FC ${fmt(pa.at_fc)}. VelOzity books it.` };
      },
    },
  ];
};
