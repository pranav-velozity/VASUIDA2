// Pulse tools for overages: read the week's lines above plan with Pulse's verdict on each, and decide
// them. Everything goes through the /overages routes as the caller — a client sees its own lines, a
// VelOzity admin the same plus the mail status; ops read only. Same registry and guards as the others.
module.exports = function overageTools({ callRoute, take }) {
  const fmt = (s) => { const d = new Date(String(s || '').slice(0, 10) + 'T00:00:00Z'); return isNaN(d) ? String(s || '') : d.toLocaleDateString('en-AU', { weekday: 'short', day: 'numeric', month: 'short', timeZone: 'UTC' }).replace(',', ''); };
  const line = (l) => ({ id: l.id, supplier: l.supplier, brand: l.brand, department: l.dept_code, po: l.po, sku: l.sku, product: l.product, planned: l.planned, received: l.applied, over: l.over, unit_cost_usd: l.unit_cost, value_usd: l.value,
    state: l.state, decided: l.state === 'open' ? undefined : { by: l.decided_by, at: l.decided_at, how: l.decided_how }, pulse: l.pulse.decision + ' — ' + l.pulse.why });
  const sumBy = (lines, k) => { const o = {}; for (const l of lines) { const key = l[k] || '(none)'; o[key] = o[key] || { lines: 0, units: 0, value_usd: 0 }; o[key].lines++; o[key].units += l.over; o[key].value_usd += Number(l.value) || 0; } return o; };
  return [
    {
      name: 'get_overages',
      description: 'Overages: units a supplier delivered above the plan plus the tolerance, by PO × SKU, for the week — supplier, brand, department (code and owner), planned vs received, units over, value at the plan\'s unit cost, the state (open / accepted / rejected), the Friday 10:00 Sydney deadline, Pulse\'s verdict on each line with the reason, the supplier\'s last five weeks, totals by supplier, brand and department, and (VelOzity) the return batches of rejected units with their stage — to pick, picked, packed, told, collected — storage days, and the stock on hold at VelOzity (UIDs pulled for return, not yet collected). A pulled UID is out of the client\'s stock counts and still billed on the VAS invoice. Use for "what is over this week", "which supplier over-delivers", "what should we reject".',
      input_schema: { type: 'object', properties: { week: { type: 'string', description: 'optional: the week\'s Monday YYYY-MM-DD; omit for the week with open lines' } } },
      tier: 'read', roles: ['admin', 'ops', 'client'],
      async run(a, ctx) {
        const r = await callRoute(ctx, 'GET', '/overages' + (a.week ? '?week=' + encodeURIComponent(a.week) : '')); if (!r.ok) return { error: r.status === 404 ? 'overages are not on for this client' : r.error };
        const v = r.data; const open = v.lines.filter(l => l.state === 'open');
        let hold_stock; try { const hs = await callRoute(ctx, 'GET', '/overages/hold-stock'); if (hs.ok && hs.data.units) hold_stock = { as_of: hs.data.as_of, units: hs.data.units, batches: hs.data.batches.map(b => ({ ref: b.ref, supplier: b.supplier, week: b.week, units: b.units, days_held: b.days_held, state: b.state })) }; } catch (_) {}
        let returns; try { const rr = await callRoute(ctx, 'GET', '/overages/returns'); if (rr.ok) returns = take((rr.data.batches || []).map(b => ({ ref: b.ref, week: b.label, supplier: b.supplier, units: b.units, value_usd: b.value, state: b.state, next: b.next, cartons: b.cartons, storage_days: b.storage.days, told_to: b.stages.told.to, collected: b.stages.collected.at ? { at: b.stages.collected.at, by: b.stages.collected.by, mode: b.stages.collected.mode } : null, lines: b.items.map(i => `${i.product} · PO ${i.po} · ${i.sku} · ${i.picked_units == null ? i.over : i.picked_units} units`) })), 10); } catch (_) {}
        return { client: v.client, week: v.label, week_start: v.week_start, tolerance_units: v.tolerance, decide_by: `${fmt(v.decide_by)} ${v.decide_by.slice(11)} Sydney`, closed: v.closed, stats: v.stats,
          departments: v.departments, by_supplier: sumBy(v.lines, 'supplier'), by_brand: sumBy(v.lines, 'brand'), by_department: sumBy(v.lines, 'dept_code'),
          last_5_weeks: { weeks: v.history.weeks.map(w => w.label), by_supplier: Object.fromEntries(Object.entries(v.history.by.supplier).map(([k, h]) => [k, { units_by_week: h.units, weeks_over: h.weeks_over, rejected_lines: h.rejected }])) },
          open: take(open.map(line), 40), decided: take(v.lines.filter(l => l.state !== 'open').map(line), 20), ...(returns ? { returns } : {}), ...(hold_stock ? { hold_stock } : {}), ...(v.mail ? { mail: { to: v.mail.to, cc: v.mail.cc, last: v.last_mail } } : {}) };
      },
    },
    {
      name: 'decide_overages',
      description: 'Accept or reject overage lines for the week: by line ids, or everything from a supplier, brand or department, or "pulse" to apply Pulse\'s recommendation to every open line. Accepted units join the week; rejected units go back to the supplier (return charges follow on the RTV invoice). Closed after Friday 10:00 Sydney. A client decides its own lines; a VelOzity admin may decide for the client on their recorded instruction. Ask before calling.',
      input_schema: { type: 'object', properties: { decision: { type: 'string', enum: ['accept', 'reject', 'undo', 'pulse'] }, ids: { type: 'array', items: { type: 'string' }, description: 'line ids from get_overages' }, supplier: { type: 'string' }, brand: { type: 'string' }, department: { type: 'string', description: 'department code, e.g. WADA' }, week: { type: 'string' }, note: { type: 'string' } }, required: ['decision'] },
      tier: 'confirm', roles: ['admin', 'client'], write: true,
      async run(a, ctx) {
        if (a.decision === 'pulse') { const x = await callRoute(ctx, 'POST', '/overages/pulse/apply', { week_start: a.week || undefined }); if (!x.ok) return { error: x.error }; return { ok: true, receipt: x.data.receipt }; }
        let ids = Array.isArray(a.ids) ? a.ids.map(String) : [];
        if (!ids.length) { const r = await callRoute(ctx, 'GET', '/overages' + (a.week ? '?week=' + encodeURIComponent(a.week) : '')); if (!r.ok) return { error: r.error };
          const t = (v) => String(v || '').trim().toLowerCase(); const lines = r.data.lines.filter(l => l.state === 'open' || a.decision === 'undo')
            .filter(l => !a.supplier || t(l.supplier).includes(t(a.supplier))).filter(l => !a.brand || t(l.brand).includes(t(a.brand))).filter(l => !a.department || t(l.dept_code) === t(a.department));
          if (!lines.length) return { error: 'no matching lines' + (a.supplier || a.brand || a.department ? ' for ' + [a.supplier, a.brand, a.department].filter(Boolean).join(' / ') : '') }; ids = lines.map(l => l.id); }
        const x = await callRoute(ctx, 'POST', '/overages/decide', { ids, decision: a.decision, note: a.note || undefined }); if (!x.ok) return { error: x.error };
        return { ok: true, decided: x.data.decided.length, closed: x.data.closed.length, receipt: x.data.receipt };
      },
    },
  ];
};
