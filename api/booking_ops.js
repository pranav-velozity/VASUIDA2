/* ── VelOzity Pinpoint — Operations on a booking ──
   The write path for a confirmed booking after "BOOKED — please proceed": who collected, which
   container / bill (or AWB) is carrying it, and the six stages as they happen.

     · link      — container + MBL (sea) or AWB + MAWB (air), carrier, vessel/flight → creates the
                   consignment the booking is tracked by (linked by booking_id, no naming convention),
                   puts it on Transit Movements, and for sea asks Terminal49 to follow it so departed /
                   arrived come from the carrier.
     · milestone — a stage marked by a person (origin cleared, cleared, delivered — and departed /
                   arrived when tracking has nothing), with the date and who said so; clearable.
     · view      — the Operations card: references, tracking state, the six stages planned vs actual
                   with their source (pickups page / tracking / person), what is still open.

   Two doors to the same functions, both in booking_routes.js / server.js:
     /bookings/:id/ops*        VelOzity staff (requireInternal); clients may GET the view
     /partner/ops/*            the partner (Kerry) — a partner organisation whose facilities serve the
                               client, when the client has capability partner_ops. Nothing in the
                               partner shape carries a price, cost or margin. The same door mirrors
                               the client's Dashboard, booking detail, Products, Performance and
                               Reports, scrubbed of every money field (mountPartner). */
'use strict';
module.exports = function ({ db, log, CI, T49, load, datedPlan, linkedConsignments, track, pickedUp, event, today, dayDiff, mondayOf, pickupRows, markCollected, coordsOf, progressOf, docs, RULE, charges, onDelivered }) {
  const str = (v) => (v == null ? '' : String(v)).trim();
  const isYmd = (s) => /^\d{4}-\d{2}-\d{2}$/.test(s);
  const crypto = require('crypto');
  try { db.exec('ALTER TABLE consignment ADD COLUMN booking_id TEXT'); } catch (_) {}
  try { db.exec('CREATE INDEX IF NOT EXISTS idx_consignment_booking ON consignment(booking_id)'); } catch (_) {}

  // the booking's consignments: by booking_id first, then the lane-key convention Transit & Clearing used
  function consignmentsOf(client, b) {
    const byId = db.prepare(`SELECT consignment_uid FROM consignment WHERE client_id = ? AND booking_id = ? AND status <> 'cancelled'`).all(client, b.id).map(r => r.consignment_uid);
    const linked = linkedConsignments(client, b); const seen = new Set(linked.map(c => c.uid));
    for (const uid of byId) if (!seen.has(uid)) { const row = db.prepare('SELECT * FROM consignment WHERE consignment_uid = ?').get(uid); if (row) linked.push(shapeLite(row)); }
    return linked;
  }
  function shapeLite(c) { let sh = null; try { sh = CI.shape ? CI.shape(c) : null; } catch (_) {} const ms = Object.fromEntries(((sh && sh.milestones) || []).map(m => [m.stage, m])); const act = (m) => m && m.actual_at && m.state !== 'assumed' ? String(m.actual_at).slice(0, 10) : null;
    return { uid: c.consignment_uid, reference: c.reference || null, carrier: c.carrier || null, vessel: c.vessel || null, size_ft: c.size_ft || null, eta_fc: sh && sh.eta_fc || null, health: null, actual: { origin_cleared: act(ms.origin_cleared), departed: act(ms.departed), arrived: act(ms.arrived), dest_cleared: act(ms.dest_cleared), delivered: act(ms.fc_receipt) }, holds: [], lfd: null }; }
  const row = (uid) => db.prepare('SELECT * FROM consignment WHERE consignment_uid = ?').get(uid);
  const trackingOf = (client, uid) => { try { return db.prepare('SELECT state, request_type, request_number, scac, failed_reason, updated_at FROM t49_link WHERE client_id = ? AND consignment_uid = ?').get(client, uid) || null; } catch (_) { return null; } };
  const STAGE_KEY = { pickup: null, gate: 'origin_cleared', depart: 'departed', arrive: 'arrived', cleared: 'dest_cleared', delivered: 'fc_receipt' };
  const MANUAL = ['origin_cleared', 'departed', 'arrived', 'dest_cleared', 'fc_receipt'];

  // ── the Operations view ──
  function view(client, b, opts) {
    const partner = !!(opts && opts.partner); const plan = datedPlan(b); const cons = b.status === 'confirmed' ? consignmentsOf(client, b) : []; b._picked = b.status === 'confirmed' ? pickedUp(client, b) : null;
    const tr = b.status === 'confirmed' ? track(b, plan, cons) : null;
    const refs = cons.map(c => { const r = row(c.uid) || {}; const t = trackingOf(client, c.uid); const ms = CI.milestonesFor ? CI.milestonesFor(c.uid) : {};
      return { uid: c.uid, reference: r.reference || null, mbl: r.mbl || null, hbl: r.hbl || null, carrier: r.carrier || null, vessel: r.vessel || null, scac: r.scac || null, size_ft: r.size_ft || null, transit_days: r.transit_days, tracking: t ? { state: t.state, by: t.request_type, number: t.request_number, scac: t.scac, failed: t.failed_reason || null, at: t.updated_at } : null,
        milestones: Object.fromEntries(MANUAL.map(k => [k, ms[k] ? { planned: ms[k].planned_at ? String(ms[k].planned_at).slice(0, 10) : null, actual: ms[k].actual_at && ms[k].state !== 'assumed' ? String(ms[k].actual_at).slice(0, 10) : null, state: ms[k].state, by: ms[k].source_user || null, note: ms[k].source_detail || null, at: ms[k].recorded_at || null } : null])) }; });
    const stages = tr ? tr.stages.map(s => { const k = STAGE_KEY[s.key]; const srcs = k ? refs.map(r => r.milestones[k]).filter(m => m && m.actual) : [];
      const source = s.key === 'pickup' ? (b._picked ? 'pickups' : s.actual ? 'implied' : null) : srcs.length ? (srcs.some(m => m.by === 'tracking' || m.state === 'tracking') ? 'tracking' : 'person') : (s.actual ? 'implied' : null);
      return { key: s.key, label: s.label, planned: s.planned || null, actual: s.actual || null, state: s.state, overdue: !!s.overdue, source, manual_key: k, note: srcs[0] && srcs[0].note || null, by: srcs[0] && srcs[0].by || null }; }) : [];
    const pickups = (b.pickups || []).map(p => ({ id: p.id, supplier: p.address && (p.address.name || p.address.company) || 'Pickup', city: p.address && p.address.city || null, ready_date: p.ready_date, collected_at: p.picked_up_at ? String(p.picked_up_at).slice(0, 10) : null, note: p.picked_up_note || null }));
    const open = []; if (b.status === 'confirmed') { if (pickups.some(p => !p.collected_at)) open.push('collect'); if (!refs.length) open.push(b.mode === 'Air' ? 'awb' : 'container'); else if (b.mode === 'Sea' && !refs.some(r => r.mbl)) open.push('mbl'); for (const s of stages) if (!s.actual && s.key !== 'pickup' && s.key !== 'depart' && s.key !== 'arrive' && (s.state === 'next')) open.push(s.key); }
    const out = { booking: { id: b.id, ref: b.ref, status: b.status, mode: b.mode, load_type: b.load_type, equipment: b.equipment || [], origin_port: b.origin_port, dest_port: b.dest_port, origin: plan.origin, dest: plan.dest, goods_ready_date: b.goods_ready_date, need_by_date: b.need_by_date, week_start: b.week_start, units: b.units, cartons: b.cartons, cbm: b.cbm, weight_kg: b.weight_kg, delivery: b.delivery && { name: b.delivery.name, city: b.delivery.city } || null, lines: (b.lines || []).map(l => ({ po_number: l.po_number, sku_code: l.sku_code, description: l.description, units: l.units, cartons: l.cartons })) },
      pickups, consignments: refs, stages, expected_delivery: tr ? tr.expected_delivery : null, days_vs_need_by: tr ? tr.days_vs_need_by : null, open, tracking_available: !!process.env.T49_API_KEY && b.mode === 'Sea', partner,
      delivery: { scheduled_date: b.delivery_scheduled_date || null, window: b.delivery_window || null, note: b.delivery_scheduled_note || null, scheduled_at: b.delivery_scheduled_at || null, confirmed_at: b.delivery_confirmed_at || null, change_request: b.delivery_change_request || null, address: b.delivery ? [b.delivery.name, b.delivery.line1, b.delivery.city].filter(Boolean).join(', ') : null, required_before_delivered: d2dClient(client) } };
    // additional charges: the partner sees their own cost and where it stands; VelOzity sees the client's figure too
    try { const CH = charges && charges(); if (CH && b.status === 'confirmed') { const all = CH.list(client, b.id); out.charges = all.map(c => partner ? { id: c.id, category: c.category, label: c.label, description: c.description, cost_amount: c.cost_amount, status: c.status === 'pending_review' ? 'with VelOzity' : c.status === 'voided' ? 'declined' : c.status === 'acknowledged' ? 'acknowledged by the client' : 'sent to the client', created_at: c.created_at, added_name: c.added_name } : { ...c }); out.charge_categories = Object.fromEntries(Object.entries(CH.CATEGORIES).map(([k, v]) => [k, v[0]])); } } catch (_) {}
    // the partner's documents (bill of lading, arrival notice): what is due when, so the partner can upload from here too
    try { if (b.status === 'confirmed' && docs) { const D = docs(); D.clock().plan(client, b); out.documents = D.rows(client, b.id).filter(d => !d.pickup_id).map(d => ({ id: d.id, key: d.doc_key, label: d.label, hint: d.hint, status: d.status, due: d.due_told || null, late: !!(d.due_told && d.status === 'missing' && d.due_told < today()), file_name: d.file_name || null, waived_reason: d.waived_reason || null, waived_by: d.waived_by || null })); } } catch (e) { (log || console).warn('[ops] documents', e.message); }
    return out;
  }
  // the board: every confirmed booking not long delivered, with what is still open
  function list(client, opts) {
    const t = today(); const out = [];
    for (const r of db.prepare(`SELECT id FROM booking WHERE client_id = ? AND status = 'confirmed' ORDER BY COALESCE(goods_ready_date, created_at)`).all(client)) { const b = load(client, r.id); const v = view(client, b, opts); const dl = v.stages[5] && v.stages[5].actual; if (dl && dayDiff(dl, t) > 14) continue;
      const cur = v.stages.findIndex(s => !s.actual); const late = v.days_vs_need_by != null && v.days_vs_need_by > 0 && !dl;
      // for the map: pickup and delivery coordinates, progress along the journey, the last movement
      const tr = { stages: v.stages, current: cur < 0 ? 6 : cur }; const lastDone = v.stages.filter(s => s.actual).slice(-1)[0] || null; const geo = (a) => { try { return coordsOf ? coordsOf(client, a) : { lat: null, lng: null }; } catch (_) { return { lat: null, lng: null }; } };
      out.push({ id: b.id, ref: b.ref, mode: b.mode, load_type: b.load_type, equipment: b.equipment || [], suppliers: v.pickups.map(p => p.supplier), origin: v.booking.origin, dest: v.booking.dest,
        map_pickups: (b.pickups || []).map(p => ({ name: p.address && p.address.name, picked_up_at: p.picked_up_at || null, ...geo(p.address) })), map_delivery: b.delivery ? { name: b.delivery.name, ...geo(b.delivery) } : null, progress: progressOf ? progressOf({ track: tr }, t) : null, last_event: lastDone ? { key: lastDone.key, label: lastDone.label, at: lastDone.actual } : null, need_by_date: b.need_by_date, goods_ready_date: b.goods_ready_date, week_start: b.week_start, units: b.units, consignments: v.consignments.map(c => ({ uid: c.uid, reference: c.reference, mbl: c.mbl, tracking: c.tracking && c.tracking.state })), stages: v.stages.map(s => ({ key: s.key, label: s.label, planned: s.planned, actual: s.actual, overdue: s.overdue, source: s.source })), current: cur < 0 ? 6 : cur, expected_delivery: v.expected_delivery, days_vs_need_by: v.days_vs_need_by, open: v.open, state: dl ? 'delivered' : late ? 'late' : v.stages.some(s => s.overdue) ? 'at_risk' : cur > 0 ? 'on_time' : 'booked' }); }
    return out;
  }

  // ── link: the container / bill or AWB that carries the booking ──
  function link(client, b, body, user) {
    if (b.status !== 'confirmed') return { status: 409, body: { error: 'wrong_state', message: 'Only a confirmed booking carries a container.' } };
    const x = body || {}; const air = b.mode === 'Air'; const reference = str(x.reference).toUpperCase().replace(/\s+/g, '') || null; const mbl = str(x.mbl).toUpperCase() || null; const hbl = str(x.hbl).toUpperCase() || null;
    if (!reference && !mbl) return { status: 400, body: { error: 'reference', message: air ? 'Enter the AWB number.' : 'Enter the container number or the MBL.' } };
    if (reference && !air && !/^[A-Z]{4}\d{7}$/.test(reference) && String(b.load_type).toUpperCase() !== 'LCL') return { status: 400, body: { error: 'reference', message: 'A container number is four letters and seven digits, e.g. CMAU1234567.' } };
    const plan = datedPlan(b); const existing = consignmentsOf(client, b); const uid = str(x.uid) || (existing.find(c => c.reference === reference) || {}).uid || (existing.length === 1 && !existing[0].reference ? existing[0].uid : null) || ('bk-' + crypto.randomBytes(8).toString('hex'));
    const ws = b.week_start || (b.goods_ready_date ? mondayOf(b.goods_ready_date) : mondayOf(today())); const now = new Date().toISOString();
    const transit = plan.transit_days != null ? Number(plan.transit_days) : null; const lanes = [...new Set((b.pickups || []).map(p => `${(p.address && (p.address.name || p.address.company)) || 'Pickup'}||${b.ref}||${b.mode}`))];
    const size = str(x.size_ft) || ((b.equipment || [])[0] && b.equipment[0].size_ft) || null; const carrier = str(x.carrier) || null, vessel = str(x.vessel) || null, scac = str(x.scac).toUpperCase() || null;
    const ex = row(uid);
    if (ex) db.prepare(`UPDATE consignment SET reference = COALESCE(?, reference), mbl = COALESCE(?, mbl), hbl = COALESCE(?, hbl), carrier = COALESCE(?, carrier), vessel = COALESCE(?, vessel), scac = COALESCE(?, scac), size_ft = COALESCE(?, size_ft), booking_id = ?, transit_days = COALESCE(transit_days, ?), transit_confirmed = CASE WHEN transit_days IS NOT NULL OR ? IS NOT NULL THEN 1 ELSE transit_confirmed END, updated_at = ? WHERE consignment_uid = ?`).run(reference, mbl, hbl, carrier, vessel, scac, size, b.id, transit, transit, now, uid);
    else { db.prepare(`INSERT INTO consignment (consignment_uid, client_id, week_start, facility, mode, reference, size_ft, carrier, vessel, transit_days, transit_confirmed, departure_planned, shipment_ref, hbl, mbl, status, updated_at, load_type, origin_port, origin_port_name, dest_port, dest_port_name, scac, booking_id) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
      .run(uid, client, ws, null, b.mode, reference, size, carrier, vessel, transit, transit != null ? 1 : 0, air ? (plan.stages || []).filter(s => s.key === 'depart').map(s => s.date)[0] || null : null, b.ref, hbl, mbl, 'planned', now, b.load_type || null, b.origin_port || null, plan.origin && plan.origin.name || null, b.dest_port || null, plan.dest && plan.dest.name || null, scac, b.id);
      const ins = db.prepare('INSERT OR IGNORE INTO consignment_lane (consignment_uid, lane_key, week_start, client_id) VALUES (?,?,?,?)'); for (const k of lanes) ins.run(uid, k, ws, client); }
    try { if (CI.refreshPlanned) CI.refreshPlanned(uid); } catch (e) { (log || console).warn('[ops] refreshPlanned', e.message); }
    event(client, b.id, user, b.status, b.status, `${air ? 'AWB' : 'container'} ${reference || ''}${mbl ? (reference ? ' · ' : '') + (air ? 'MAWB ' : 'MBL ') + mbl : ''}${carrier ? ' · ' + carrier : ''}${vessel ? ' · ' + vessel : ''} ${ex ? 'updated' : 'added'}`.replace(/\s+/g, ' ').trim());
    return { status: 200, body: { ok: true, uid, created: !ex } };
  }
  async function linkAndTrack(client, b, body, user) {
    const out = link(client, b, body, user); if (out.status !== 200) return out; let tracking = null;
    if (b.mode === 'Sea' && T49 && T49.subscribe && process.env.T49_API_KEY && String(body && body.track) !== 'false') { try { const r = await T49.subscribe(client, out.body.uid, { scac: body && body.scac }); tracking = { status: r.status, ...r.body }; if (r.status === 200) event(client, b.id, user, b.status, b.status, `tracking requested from the carrier (${r.body.request_type} ${r.body.request_number})`); } catch (e) { tracking = { status: 500, ok: false, error: String(e.message || e) }; } }
    return { status: 200, body: { ...out.body, tracking, ops: view(client, load(client, b.id), { partner: user && user.role === 'partner' }) } };
  }

  // ── milestone: a person marks a stage ──
  const d2dClient = (client) => { try { return Number((RULE ? RULE(client) : {}).d2d_pricing) === 1; } catch (_) { return false; } };
  function milestone(client, b, body, user) {
    if (b.status !== 'confirmed') return { status: 409, body: { error: 'wrong_state' } };
    if (str((body || {}).stage) === 'fc_receipt' && !(body || {}).clear && d2dClient(client) && !b.delivery_scheduled_date) return { status: 409, body: { error: 'schedule_first', message: 'Schedule the delivery (day and window) before marking it delivered — the client is told the day it is booked for.' } };
    const x = body || {}; const stage = str(x.stage); if (!MANUAL.includes(stage)) return { status: 400, body: { error: 'stage', message: 'Stage must be one of ' + MANUAL.join(', ') } };
    const cons = consignmentsOf(client, b); if (!cons.length) return { status: 409, body: { error: 'no_consignment', message: b.mode === 'Air' ? 'Add the AWB first.' : 'Add the container first.' } };
    const uid = str(x.uid) || cons[0].uid; if (!cons.some(c => c.uid === uid)) return { status: 404, body: { error: 'consignment' } };
    const c = row(uid); const ms = CI.milestonesFor(uid); const { planned } = CI.computePlanned(c, ms); const now = new Date().toISOString();
    if (x.clear) { CI.upsertMilestone.run({ uid, stage, planned: planned[stage] || null, actual: null, state: 'assumed', user: null, detail: null, at: null }); }
    else { const d = isYmd(str(x.date)) ? str(x.date) : today(); if (d > today()) return { status: 400, body: { error: 'future', message: 'A milestone cannot be in the future.' } };
      CI.upsertMilestone.run({ uid, stage, planned: planned[stage] || null, actual: d, state: 'amended', user: (user && (user.user || user.name)) || (user && user.role) || 'person', detail: str(x.note).slice(0, 200) || null, at: now }); }
    try { CI.refreshPlanned(uid); } catch (_) {}
    if (stage === 'fc_receipt' && !x.clear && onDelivered) { try { onDelivered(client, b.id); } catch (_) {} }   // delivered: the invoice is drafted (door-to-door)
    const LBL = { origin_cleared: b.mode === 'Air' ? 'at the airport' : 'at the port', departed: b.mode === 'Air' ? 'flown' : 'sailed', arrived: 'arrived', dest_cleared: 'cleared', fc_receipt: 'delivered' };
    event(client, b.id, user, b.status, b.status, x.clear ? `${LBL[stage]} cleared back to planned` : `${LBL[stage]} ${isYmd(str(x.date)) ? str(x.date) : today()}${c.reference ? ' · ' + c.reference : ''}${str(x.note) ? ' · ' + str(x.note).slice(0, 120) : ''}`);
    return { status: 200, body: { ok: true, ops: view(client, load(client, b.id), { partner: user && user.role === 'partner' }) } };
  }

  // ── the partner door: a partner organisation serving the client, capability partner_ops ──
  function partnerClient(req, res, tenancyResolve) {
    let t = null; try { t = tenancyResolve(req.auth && req.auth.orgId, req.auth && req.auth.orgRole); } catch (_) {}
    if (!t || t.org_type !== 'partner') { res.status(403).json({ error: 'partner_only' }); return null; }
    const want = str(req.query.client || req.headers['x-pinpoint-client']).toUpperCase(); const ids = t.client_ids || [];
    const client = want && ids.includes(want) ? want : (ids.length === 1 ? ids[0] : null);
    if (!client) { res.status(ids.length ? 409 : 403).json({ error: ids.length ? 'client_not_selected' : 'no_client', clients: ids }); return null; }
    const on = db.prepare(`SELECT 1 x FROM client_capability WHERE client_id = ? AND capability = 'partner_ops' AND enabled = 1`).get(client) && db.prepare(`SELECT 1 x FROM client_capability WHERE client_id = ? AND capability = 'bookings' AND enabled = 1`).get(client);
    if (!on) { res.status(403).json({ error: 'not_enabled', message: 'Operations is not switched on for this partner and client.' }); return null; }
    return { client, who: { user: (req.auth && req.auth.userId) || null, role: 'partner', name: t.org_name || 'partner' } };
  }
  function mountPartner(app, authenticateRequest, tenancyResolve, auditLog, writeOpLimiter, extra) {
    const guard = (req, res) => partnerClient(req, res, tenancyResolve); const J = (fn) => async (req, res) => { const g = guard(req, res); if (!g) return; try { await fn(req, res, g); } catch (e) { (log || console).error('[partner ops]', e); res.status(500).json({ error: String(e.message || e) }); } };
    app.get('/partner/ops/whoami', authenticateRequest, J(async (req, res, g) => res.json({ client: g.client, partner: g.who.name })));
    // ── what the partner may read beyond the board: the client's pages, every money field removed ──
    // A partner organisation logs in once and works the client's Dashboard, Operations, Products and
    // Reports & Insights. The ordinary client routes refuse partner organisations (they carry the sell
    // price), so these mirror them under the partner door and scrub the payload: any key that names a
    // price, cost, margin, option or quote is dropped, at every depth, and 'USD 1,234' is cut out of
    // prose. The scrub is the guarantee — not the builders remembering.
    const X = extra || {};
    const MONEY_KEY = /price|cost|margin|_usd$|^usd|^options$|option_|recommendation|duty_estimate|gst_estimate|quote|partner_name|^basis$|release_note|^invoices$|unit_value|value_currency/i;   // the partner also never sees the note to the client, the invoices or the purchase prices
    const scrub = (v) => { if (Array.isArray(v)) return v.map(scrub); if (v && typeof v === 'object') { const o = {}; for (const [k, x] of Object.entries(v)) { if (MONEY_KEY.test(k)) continue; o[k] = scrub(x); } return o; } if (typeof v === 'string') return v.replace(/\s*·?\s*USD\s?[\d,]+(\.\d+)?/g, '').replace(/^\s*·\s*|\s*·\s*$/g, '').trim(); return v; };
    const OPEN = ['requested', 'quoted', 'released'];
    const pending = (client) => db.prepare(`SELECT id FROM booking WHERE client_id = ? AND status IN ('requested','quoted','released') ORDER BY COALESCE(goods_ready_date, created_at)`).all(client).map(r => { const b = load(client, r.id); const plan = datedPlan(b); return { id: b.id, ref: b.ref, status: b.status, mode: b.mode, load_type: b.load_type, equipment: b.equipment || [], suppliers: (b.pickups || []).map(p => p.address && p.address.name).filter(Boolean), origin: plan && plan.origin, dest: plan && plan.dest, goods_ready_date: b.goods_ready_date || null, need_by: b.need_by_date || null, units: (b.lines || []).reduce((a, l) => a + (Number(l.units) || 0), 0), lines: (b.lines || []).length, created_at: b.created_at }; });
    app.get('/partner/ops/bookings', authenticateRequest, auditLog('partner_ops_list'), J(async (req, res, g) => res.json({ client: g.client, bookings: list(g.client, { partner: true }), pending: pending(g.client), today: today(), partner: true })));
    // the booking as the client sees it — pickups, lines, documents, history — without the price; any status but draft
    app.get('/partner/ops/bookings/:id/detail', authenticateRequest, auditLog('partner_ops_detail'), J(async (req, res, g) => {
      const b = load(g.client, req.params.id); if (!b || b.status === 'draft') return res.status(404).json({ error: 'not_found' });
      const booking = scrub(X.forClient ? X.forClient(b, false) : b); booking.partner_view = true;
      let receiving = []; try { receiving = X.receiving ? X.receiving(g.client, b) : []; } catch (_) {}
      res.json({ booking, receiving, submit_errors: [], ref: X.ref ? scrub(X.ref(g.client)) : null, partner: true });
    }));
    app.get('/partner/ops/dashboard', authenticateRequest, auditLog('partner_ops_dashboard'), J(async (req, res, g) => { if (!X.dashboardData) return res.status(404).json({ error: 'not_found' }); const d = scrub(await X.dashboardData(g.client, false)); d.internal = false; d.partner = true; res.json(d); }));
    app.get('/partner/ops/products/overview', authenticateRequest, auditLog('partner_ops_products'), J(async (req, res, g) => { if (!X.productsOverview) return res.status(404).json({ error: 'not_found' }); const d = scrub(await X.productsOverview(g.client, false)); d.internal = false; d.partner = true; res.json(d); }));
    app.get('/partner/ops/performance', authenticateRequest, auditLog('partner_ops_performance'), J(async (req, res, g) => { if (!X.performance) return res.status(404).json({ error: 'not_found' }); res.json({ ...scrub(X.performance(g.client, req.query || {})), partner: true }); }));
    app.get('/partner/ops/reports', authenticateRequest, J(async (req, res, g) => res.json({ reports: [{ key: 'bookings', name: 'Bookings & transit', path: '/partner/ops/reports/bookings.xlsx', desc: 'Every booking with the six stages planned vs actual and the need-by verdict; one row per line.' }, { key: 'suppliers', name: 'Supplier punctuality', path: '/partner/ops/reports/suppliers.xlsx', desc: 'Every pickup against its goods-ready day, by supplier.' }], partner: true })));
    const sendWb = async (req, res, g, name, build) => { const { wb, data } = await build(g.client, { ...(req.query || {}), partner: true }); if (String(req.query.format || '') === 'json') return res.json(scrub(data)); const buf = await wb.xlsx.writeBuffer(); res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet'); res.setHeader('Content-Disposition', `attachment; filename="${g.client}-${name}-${data.summary.window_to}.xlsx"`); res.end(Buffer.from(buf)); };
    app.get('/partner/ops/reports/bookings.xlsx', authenticateRequest, auditLog('partner_ops_report_bookings'), J(async (req, res, g) => { if (!X.reports) return res.status(404).json({ error: 'not_found' }); await sendWb(req, res, g, 'bookings-transit', X.reports.bookingsWorkbook); }));
    app.get('/partner/ops/reports/suppliers.xlsx', authenticateRequest, auditLog('partner_ops_report_suppliers'), J(async (req, res, g) => { if (!X.reports) return res.status(404).json({ error: 'not_found' }); await sendWb(req, res, g, 'supplier-punctuality', X.reports.suppliersWorkbook); }));
    app.get('/partner/ops/bookings/:id', authenticateRequest, J(async (req, res, g) => { const b = load(g.client, req.params.id); if (!b || b.status !== 'confirmed') return res.status(404).json({ error: 'not_found' }); res.json({ ops: view(g.client, b, { partner: true }) }); }));
    app.post('/partner/ops/bookings/:id/link', authenticateRequest, writeOpLimiter, auditLog('partner_ops_link'), J(async (req, res, g) => { const b = load(g.client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const out = await linkAndTrack(g.client, b, req.body, g.who); res.status(out.status).json(out.body); }));
    // partner documents from the Operations drawer (the link page does the same without a login)
    const multer = require('multer'); const up = multer({ storage: multer.memoryStorage(), limits: { fileSize: 15 * 1024 * 1024, files: 1 } });
    app.post('/partner/ops/bookings/:id/documents/:docId/upload', authenticateRequest, writeOpLimiter, auditLog('partner_ops_doc_upload'), (req, res, next) => up.single('file')(req, res, (e) => e ? res.status(400).json({ error: e.code === 'LIMIT_FILE_SIZE' ? 'That file is over 15 MB.' : e.message }) : next()), J(async (req, res, g) => {
      const b = load(g.client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const D = docs(); const doc = db.prepare('SELECT * FROM booking_document WHERE id = ? AND booking_id = ? AND pickup_id IS NULL').get(req.params.docId, b.id); if (!doc) return res.status(404).json({ error: 'not_found', message: 'Not a partner document on this booking.' });
      const r = await D.storeUpload(g.client, doc, req.file, 'partner'); if (r.error) return res.status(400).json({ error: r.error });
      event(g.client, b.id, { user: null, role: 'partner' }, b.status, b.status, `${doc.label} received from the partner`); res.json({ ok: true, ops: view(g.client, load(g.client, b.id), { partner: true }) }); }));
    app.post('/partner/ops/bookings/:id/documents/:docId/na', authenticateRequest, writeOpLimiter, auditLog('partner_ops_doc_na'), J(async (req, res, g) => {
      const b = load(g.client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const doc = db.prepare('SELECT * FROM booking_document WHERE id = ? AND booking_id = ? AND pickup_id IS NULL').get(req.params.docId, b.id); if (!doc || doc.status !== 'missing') return res.status(409).json({ error: 'wrong_state' });
      const reason = String((req.body || {}).reason || '').trim().slice(0, 160) || 'not applicable'; const t = new Date().toISOString();
      db.prepare(`UPDATE booking_document SET status = 'waived', waived_at = ?, waived_by = 'partner', waived_reason = ?, updated_at = ? WHERE id = ?`).run(t, reason, t, doc.id);
      event(g.client, b.id, { user: null, role: 'partner' }, b.status, b.status, `${doc.label} marked not applicable by the partner: ${reason}`); res.json({ ok: true, ops: view(g.client, load(g.client, b.id), { partner: true }) }); }));
    // the partner adds a charge after acceptance: cost and reason in their words; markup and the client's figure are not theirs to see
    app.post('/partner/ops/bookings/:id/charges', authenticateRequest, writeOpLimiter, auditLog('partner_ops_charge'), J(async (req, res, g) => { const b = load(g.client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const CH = extra && extra.charges; if (!CH) return res.status(501).json({ error: 'unavailable' }); const r = await CH.add(g.client, b, req.body, g.who); if (r.error) return res.status(r.error === 'not_found' ? 404 : 409).json({ error: r.error, message: r.message }); res.json({ ok: true, charge: { id: r.charge.id, category: r.charge.category, label: r.charge.label, cost_amount: r.charge.cost_amount, status: r.auto ? 'sent to the client' : 'with VelOzity for review', created_at: r.charge.created_at } }); }));
    app.get('/partner/ops/bookings/:id/charges', authenticateRequest, J(async (req, res, g) => { const CH = extra && extra.charges; if (!CH) return res.json({ charges: [], categories: {} }); res.json({ charges: CH.list(g.client, req.params.id).map(c => ({ id: c.id, category: c.category, label: c.label, description: c.description, cost_amount: c.cost_amount, status: c.status === 'pending_review' ? 'with VelOzity' : c.status === 'voided' ? 'declined' : 'sent to the client', created_at: c.created_at, added_name: c.added_name })), categories: Object.fromEntries(Object.entries(CH.CATEGORIES).map(([k, v]) => [k, v[0]])) }); }));
    app.post('/partner/ops/bookings/:id/delivery', authenticateRequest, writeOpLimiter, auditLog('partner_ops_delivery'), J(async (req, res, g) => { const b = load(g.client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); if (!extra || !extra.scheduleDelivery) return res.status(501).json({ error: 'unavailable' }); const r = await extra.scheduleDelivery(g.client, b, req.body, g.who); if (r.error) return res.status(409).json({ error: r.error, message: r.message }); res.json({ ok: true, changed: !!r.changed, unchanged: !!r.unchanged, ops: view(g.client, load(g.client, b.id), { partner: true }) }); }));
    app.post('/partner/ops/bookings/:id/milestone', authenticateRequest, writeOpLimiter, auditLog('partner_ops_milestone'), J(async (req, res, g) => { const b = load(g.client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const out = milestone(g.client, b, req.body, g.who); res.status(out.status).json(out.body); }));
    app.get('/partner/ops/pickups', authenticateRequest, auditLog('partner_ops_pickups'), J(async (req, res, g) => res.json({ ...pickupRows.page(g.client), internal: true, partner: true })));
    app.post('/partner/ops/pickups/:id/:pid/collected', authenticateRequest, writeOpLimiter, auditLog('partner_ops_collected'), J(async (req, res, g) => { const b = load(g.client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const out = markCollected(g.client, b, req.params.pid, req.body, g.who); res.status(out.status).json(out.body); }));
  }
  return { view, list, link, linkAndTrack, milestone, consignmentsOf, mountPartner, MANUAL };
};
