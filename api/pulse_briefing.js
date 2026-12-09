/* ── Pulse briefings (Drop 8a) ──
   GET /pulse/briefing?kind=ceo|coo|cfo|warehouse[&refresh=1]

   Three pills anyone can tap — CEO, COO, CFO — and one for the warehouse (a partner login).
   Each briefing is a handful of plain lines with real numbers, built from the same read tools
   Pulse uses in chat, so what it says and what the pages show cannot drift apart. No model call:
   it is computed from data, cached per person-scope until midnight (Chicago), and "refresh"
   recomputes. Every line carries an `ask` — the question that opens the detail in chat.

   Scope follows tenancy exactly as chat does: a client sees its own world (never cost, margin
   or a partner's name); VelOzity with a client chosen sees that client, with none chosen sees
   every client in turn; a partner gets the warehouse briefing for the client it is working as.
   The tools themselves refuse what a role may not see, so nothing here needs its own gate. */
module.exports = function mountPulseBriefing({ app, db, authenticateRequest, pulseTools, tenancyResolve, curClient, today, log }) {
  const warn = (m) => (log || console).warn('[pulse-briefing] ' + m);
  const cache = new Map();   // key → { at, day, body }
  const KINDS = ['ceo', 'coo', 'cfo', 'warehouse'];
  const TITLE = { ceo: 'CEO briefing', coo: 'COO briefing', cfo: 'CFO briefing', warehouse: 'Warehouse briefing' };
  const n = (v) => (Number(v) || 0).toLocaleString('en-US');
  const usd = (v) => 'USD ' + (Math.round(Number(v) || 0)).toLocaleString('en-US');
  const plural = (c, one, many) => c + ' ' + (c === 1 ? one : (many || one + 's'));
  const capsOf = (client) => { try { return db.prepare('SELECT capability FROM client_capability WHERE client_id = ? AND enabled = 1').all(client).map(r => r.capability); } catch (_) { return []; } };
  const nameOf = (client) => { try { const r = db.prepare('SELECT name FROM client WHERE id = ?').get(client); return r && r.name || client; } catch (_) { return client; } };

  async function tool(name, args, ctx) { try { const r = await pulseTools.runTool(name, args || {}, ctx); return r && r.ok && r.result && !r.result.error ? r.result : null; } catch (e) { warn(name + ': ' + e.message); return null; } }

  // ── one client, bookings world (GRBA-style door to door) ──
  async function bookingsWorld(kind, ctx, L) {
    const [ops, pk, bk] = await Promise.all([tool('get_operations', {}, ctx), tool('get_pickups', {}, ctx), tool('get_bookings', {}, ctx)]);
    const late = ops ? (ops.bookings || []).filter(b => b.state === 'late') : [], risk = ops ? (ops.bookings || []).filter(b => b.state === 'at_risk') : [];
    const moving = ops ? (ops.bookings || []).filter(b => !['delivered', 'booked'].includes(b.state)) : [];
    const units = moving.reduce((a, b) => a + (b.units || 0), 0);
    const landing = ops ? (ops.bookings || []).filter(b => b.expected_delivery && b.expected_delivery >= ctx.today && b.expected_delivery <= addDays(ctx.today, 6) && b.state !== 'delivered') : [];
    const counts = bk && bk.counts || {}; const all = bk && bk.bookings || []; counts.released = all.filter(b => b.status === 'released').length; if (!ctx.isInternal) counts.quoted = 0;
    if (kind === 'ceo') {
      L.push(line('truck', moving.length ? `${plural(moving.length, 'booking')} moving, ${n(units)} units; ${landing.length ? plural(landing.length, 'booking') + ' land this week' : 'nothing lands this week'}.` : 'Nothing is on the move right now.', 'Where is everything, one line per booking?'));
      if (late.length || risk.length) L.push(line('warning', `${late.length ? plural(late.length, 'booking') + ' late' + (late[0] && late[0].days_vs_need_by ? ' — worst ' + late[0].days_vs_need_by + ' d past need-by (' + late[0].ref + ')' : '') : ''}${late.length && risk.length ? '; ' : ''}${risk.length ? plural(risk.length, 'booking') + ' at risk' : ''}.`, 'Which bookings are late or at risk, and why?'));
      else if (moving.length) L.push(line('check', 'Everything moving is on time.', 'Is anything at risk of missing its need-by date?'));
      if (counts.released || counts.requested) L.push(line('clock', `${counts.released ? plural(counts.released, 'price') + ' waiting for ' + (ctx.isInternal ? 'the client' : 'you') + ' to accept' : ''}${counts.released && counts.requested ? '; ' : ''}${counts.requested ? plural(counts.requested, 'booking') + ' being priced' : ''}.`, 'Which bookings are waiting on a decision, and from whom?'));
    }
    if (kind === 'coo') {
      if (ops) { const open = (ops.bookings || []).filter(b => b.open && b.open.length);
        L.push(line('truck', `${plural(moving.length, 'booking')} on the board: ${ops.by_state.late || 0} late, ${ops.by_state.at_risk || 0} at risk, ${ops.by_state.on_time || 0} on time, ${ops.by_state.booked || 0} booked not moving.`, 'Walk me through the Operations board, late first.'));
        if (open.length) { const kinds = {}; for (const b of open) for (const k of b.open) kinds[k] = (kinds[k] || 0) + 1; const say = { collect: 'collection to record', container: 'container number to advise', awb: 'AWB to advise', mbl: 'MBL to add' };
          L.push(line('note', `Open on ${plural(open.length, 'booking')}: ` + Object.entries(kinds).map(([k, c]) => c + ' ' + (say[k] || k + ' to confirm')).join(', ') + '.', 'What is still open on the Operations board and who moves it?')); }
        for (const b of late.slice(0, 2)) L.push(line('warning', `${b.ref} ${b.origin || ''} → ${b.dest || ''}: ${b.days_vs_need_by} d past need-by, at ${b.stage}${b.last ? ' — ' + b.last : ''}.`, `Why is ${b.ref} late and what is the new delivery date?`)); }
      if (pk && pk.tiles) { const t = pk.tiles; L.push(line('box', `Pickups: ${t.due_this_week || 0} due this week, ${t.overdue || 0} overdue${t.on_the_day_pct != null ? ', ' + t.on_the_day_pct + '% collected on the day over 30 days' : ''}.`, 'Which pickups are overdue or due this week?')); }
      if (landing.length) L.push(line('clock', `Landing this week: ` + landing.slice(0, 3).map(b => b.ref + ' ' + String(b.expected_delivery).slice(5)).join(', ') + (landing.length > 3 ? ` and ${landing.length - 3} more` : '') + '.', 'Which bookings land this week, and are any behind?'));
    }
    if (kind === 'cfo') {
      const duty = await tool('get_duty', {}, ctx);
      const live = (bk && bk.bookings || []).filter(b => ['released', 'confirmed'].includes(b.status) && b.price_usd != null);
      const priced = live.reduce((a, b) => a + (b.price_usd || 0), 0);
      if (counts.released) L.push(line('clock', `${plural(counts.released, 'price')} ${ctx.isInternal ? 'with the client' : 'with you'} to accept — ` + all.filter(b => b.status === 'released').slice(0, 3).map(b => b.ref + (b.price_usd != null ? ' ' + usd(b.price_usd) : '')).join(', ') + '.', 'Which prices are waiting for acceptance, and what do they cover?'));
      L.push(line('chart', live.length ? `${plural(live.length, 'live booking')} priced at ${usd(priced)} in all.` : 'No priced bookings live.', 'What is the total committed on live bookings, by booking?'));
      if (duty && duty.count) L.push(line('note', `Duty & taxes estimated at ${usd(duty.total_duty_usd)} across ${plural(duty.count, 'booking')} — charged at cost on clearance.`, 'Which bookings carry the most duty, and is any estimate incomplete?'));
      if (ctx.isInternal) { const q = await tool('get_pricing_queue', {}, ctx); if (q && q.count) { const m = q.bookings.filter(b => b.margin_pct != null); const low = m.filter(b => b.margin_pct < 15);
          L.push(line('warning', `Pricing desk: ${q.by_stage.to_price} to price, ${q.by_stage.to_release} to release, ${q.by_stage.with_client} with the client${m.length ? '; margin ' + Math.min(...m.map(b => b.margin_pct)) + '–' + Math.max(...m.map(b => b.margin_pct)) + '%' : ''}${low.length ? ', ' + plural(low.length, 'booking') + ' under 15%' : ''}.`, 'Show me the pricing desk, thinnest margin first.')); } }
    }
  }

  // ── one client, VAS world (ICONIC-style plan → receiving → labels → transit) ──
  async function vasWorld(kind, ctx, L) {
    const [wk, rc, al] = await Promise.all([tool('get_week_status', { week: 'this week' }, ctx), tool('get_receiving', { week: 'this week' }, ctx), tool('get_alerts', { week: 'this week' }, ctx)]);
    const mv = wk ? (wk.movements || []) : []; const bad = mv.filter(m => m.health && /late|risk|hold|held/i.test(m.health.key + ' ' + m.health.label)); const held = mv.filter(m => m.health && m.health.held);
    if (kind === 'ceo' || kind === 'coo') {
      if (wk) L.push(line('truck', `${wk.iso}: ${plural(mv.length, 'movement')} (${wk.sea || 0} sea, ${wk.air || 0} air)${bad.length ? ', ' + bad.length + ' late or at risk' : ', all healthy'}${held.length ? ', ' + plural(held.length, 'container') + ' on hold' : ''}${(wk.lanes_without_movement || []).length ? '; ' + plural(wk.lanes_without_movement.length, 'lane') + ' with no container yet' : ''}.`, 'What is at risk in transit this week, and why?'));
      if (rc) L.push(line('box', `Receiving: ${rc.received} of ${plural(rc.pos, 'PO')} in, ${n(rc.received_units)} of ${n(rc.planned_units)} units${rc.cartons_replaced ? ', ' + n(rc.cartons_replaced) + ' cartons replaced' : ''}.`, 'Which POs have not been received yet this week, and who is behind?'));
    }
    if (kind === 'coo') {
      for (const m of bad.slice(0, 2)) L.push(line('warning', `${m.reference} (${m.mode}${m.vessel ? ', ' + m.vessel : ''}): ${m.health.label}${m.health.why ? ' — ' + m.health.why : ''}${m.eta_fc ? ', FC ' + String(m.eta_fc).slice(0, 10) : ''}.`, `Where is ${m.reference} and what is the plan?`));
      if (al && al.count) L.push(line('warning', `${plural(al.count, 'open alert')} on movements — dates moved, milestones unconfirmed past their date.`, 'What alerts are open this week and what should we do about each?'));
      const lab = labels(await tool('get_uid_labels', { week: 'this week' }, ctx)); if (lab) L.push(line('note', lab, 'Have UID labels been issued for every PO this week?'));
    }
    if (kind === 'cfo') {
      if (ctx.isInternal) { const inv = await tool('get_invoices', {}, ctx); if (inv) { const open = (inv.invoices || []).filter(i => ['sent', 'overdue'].includes(i.status)), od = open.filter(i => i.status === 'overdue');
          L.push(line('chart', `${plural(open.length, 'invoice')} outstanding${od.length ? ', ' + od.length + ' overdue' : ''}, ${usd(open.reduce((a, i) => a + (i.total || 0), 0))} in all.`, 'Which invoices are outstanding or overdue, oldest first?')); } }
      const aq = await tool('get_air_quotes', {}, ctx); if (aq && aq.count) { const wait = (aq.quotes || []).filter(q => /request|review|quoted/i.test(q.state));
        if (wait.length) L.push(line('clock', `${plural(wait.length, 'air quote')} open — ` + wait.slice(0, 3).map(q => q.ref + (q.vendor ? ' ' + q.vendor : '')).join(', ') + '.', 'Which air quotes are waiting, and on whom?')); }
      if (rc && rc.cartons_replaced) L.push(line('note', `${n(rc.cartons_replaced)} cartons replaced this week — a chargeable VAS line.`, 'How many cartons were replaced this week and for which suppliers?'));
    }
    if (kind === 'warehouse') {
      if (rc) L.push(line('box', `${rc.received} of ${plural(rc.pos, 'PO')} received, ${rc.outstanding} still to come (${n(Math.max(0, (rc.planned_units || 0) - (rc.received_units || 0)))} units).`, 'Which POs are still outstanding this week?'));
      const lab = labels(await tool('get_uid_labels', { week: 'this week' }, ctx)); if (lab) L.push(line('note', lab, 'Which label runs have not been emailed or printed yet?'));
      if (wk) L.push(line('truck', `${plural(mv.length, 'movement')} this week${held.length ? ', ' + plural(held.length, 'container') + ' on hold' : ''}${(wk.lanes_without_movement || []).length ? ', ' + plural(wk.lanes_without_movement.length, 'lane') + ' not yet on a container' : ''}.`, 'Which containers are due out this week and which have no booking yet?'));
      const pk = await tool('get_pickups', {}, ctx); if (pk && pk.tiles && (pk.tiles.due_this_week || pk.tiles.overdue)) L.push(line('clock', `Pickups: ${pk.tiles.due_this_week || 0} due this week, ${pk.tiles.overdue || 0} overdue.`, 'Which pickups are due this week?'));
    }
  }

  // "UID labels: 12 runs, 4,120 labels on 37 POs, 2 flagged new code" — from the week's runs and POs.
  function labels(d) { if (!d) return null; const runs = d.runs || [], pos = d.pos || []; const issued = pos.reduce((a, p) => a + (Number(p.issued) || 0), 0) || runs.reduce((a, r) => a + (Number(r.labels) || 0), 0); const flagged = pos.filter(p => p.new_code).length; const unsent = runs.filter(r => !r.emailed).length;
    if (!runs.length && !pos.length) return 'UID labels: none issued yet this week.';
    return `UID labels: ${plural(runs.length, 'run')}, ${n(issued)} labels on ${plural(pos.length, 'PO')}${flagged ? ', ' + flagged + ' flagged new department code' : ''}${unsent ? ', ' + plural(unsent, 'run') + ' not emailed' : ''}.`; }
  const addDays = (ymd, k) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + k); return d.toISOString().slice(0, 10); };
  const line = (icon, text, ask) => ({ icon, text, ask });

  async function build(kind, scope, ctxBase) {
    const sections = [];
    for (const client of scope) {
      const caps = capsOf(client); const ctx = { ...ctxBase, client };
      const L = [];
      if (kind === 'warehouse') { if (caps.includes('receiving_ops') || caps.includes('vas_ops') || caps.includes('week_hub')) await vasWorld('warehouse', ctx, L); else if (caps.includes('bookings')) { const pk = await tool('get_pickups', {}, ctx); if (pk && pk.tiles) L.push(line('clock', `Pickups: ${pk.tiles.due_this_week || 0} due this week, ${pk.tiles.overdue || 0} overdue.`, 'Which pickups are due this week?')); } }
      else { if (caps.includes('bookings')) await bookingsWorld(kind, ctx, L); if (caps.includes('week_hub') || caps.includes('receiving_ops') || caps.includes('transit_clearing')) await vasWorld(kind, ctx, L); }
      if (!L.length) L.push(line('check', 'Nothing needs you here today.', null));
      sections.push({ client, name: nameOf(client), lines: L.slice(0, 7) });
    }
    return sections;
  }

  app.get('/pulse/briefing', authenticateRequest, async (req, res) => {
    try {
      const kind = String(req.query.kind || 'ceo').toLowerCase(); if (!KINDS.includes(kind)) return res.status(400).json({ error: 'kind' });
      const t = tenancyResolve(req.auth && req.auth.orgId, req.auth && req.auth.orgRole) || {};
      if (t.denied_reason) return res.status(403).json({ error: t.denied_reason });
      const isInternal = !t.org_type || t.org_type === 'internal', isPartner = t.org_type === 'partner';
      if (isPartner && kind !== 'warehouse') return res.status(403).json({ error: 'partner_warehouse_only' });
      const chosen = req.get('x-pinpoint-client') || null;
      let scope; if (isInternal) scope = chosen && (t.client_ids || []).includes(chosen) ? [chosen] : (t.client_ids || []).filter(c => c !== 'VOZ'); else scope = chosen && (t.client_ids || []).includes(chosen) ? [chosen] : (t.client_ids || []).slice(0, 1);
      if (!scope.length) return res.json({ kind, title: TITLE[kind], as_of: today(), sections: [] });
      const roleLabel = { 'org:admin_auth': 'Admin', 'org:supplier_auth': 'Facility', 'org:client_auth': 'Client' }[req.auth && req.auth.orgRole] || 'User';
      const ctxBase = { authorization: req.headers['authorization'] || '', role: roleLabel, isInternal, isPartner, today: today(), userId: req.auth && req.auth.userId || null, timeoutMs: 15000 };
      const day = today(); const key = [kind, isInternal ? 'i' : isPartner ? 'p' : 'c', roleLabel, scope.join('+')].join('|');
      const hit = cache.get(key);
      if (hit && hit.day === day && !req.query.refresh) return res.json({ ...hit.body, cached: true });
      const sections = await build(kind, scope, ctxBase);
      const body = { kind, title: TITLE[kind], as_of: day, built_at: new Date().toISOString(), scope: scope.length > 1 ? 'all' : scope[0], sections };
      cache.set(key, { day, body }); if (cache.size > 500) cache.delete(cache.keys().next().value);
      res.json({ ...body, cached: false });
    } catch (e) { warn(e.message); res.status(500).json({ error: String(e.message || e) }); }
  });
  return { _internals: { build, cache } };
};
