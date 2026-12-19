/* ── Webhooks (Drop 9b) ──
   A client registers an endpoint (from Finance → Clients → API, or itself through POST /v1/webhooks)
   and Pinpoint pushes signed events to it: what the API's /v1/events feed shows, delivered as it
   happens, plus the shipment stages as tracking records them.

   Two tails feed one outbox (api_event):
     booking_event   → booking.created / submitted / revised / cancelled, price.released,
                       booking.confirmed, pickup.collected, document.requested / uploaded
     consignment_milestone (for consignments linked to a confirmed booking)
                     → shipment.origin_cleared / departed / arrived / dest_cleared / delivered,
                       shipment.eta_revised
   Each event is delivered to every active endpoint of that client whose filter matches, with
   retries (1 m, 5 m, 30 m, 2 h, 12 h, then dead) and a delivery log the client's page shows.

   Signature: X-Pinpoint-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, t + "." + body)>.
   The secret is shown once when the endpoint is created. Clients verify and reject anything
   older than five minutes. Same rule as the screens: nothing internal (cost, partner, margin)
   is in a payload — the data block is built from the client-safe booking read. */
const crypto = require('crypto');

module.exports = function mountWebhooks({ app, db, PORT, authenticateRequest, requireRole, requireInternalOrg, curClient, log }) {
  const hooks = { priceReader: null };   // set by the booking routes once they exist: (client, bookingId) → { options, recommendation, … }
  const warnLog = (m) => (log || console).warn && (log || console).warn('[webhooks] ' + m);
  const L = log || console; const now = () => new Date().toISOString(); const str = (v) => (v == null ? '' : String(v)).trim();
  const TICK = Number(process.env.WEBHOOK_TICK_MS) || 15000;
  const BACKOFF_MIN = [1, 5, 30, 120, 720];   // minutes between attempts; after the last, dead
  db.exec(`CREATE TABLE IF NOT EXISTS client_webhook (
    id TEXT PRIMARY KEY, client_id TEXT NOT NULL, url TEXT NOT NULL, secret TEXT NOT NULL, events TEXT NOT NULL DEFAULT '*', description TEXT,
    active INTEGER NOT NULL DEFAULT 1, created_by TEXT, created_at TEXT NOT NULL, last_success_at TEXT, last_failure_at TEXT, failures INTEGER NOT NULL DEFAULT 0);
    CREATE INDEX IF NOT EXISTS idx_client_webhook_client ON client_webhook(client_id);
    CREATE TABLE IF NOT EXISTS api_event (id TEXT PRIMARY KEY, client_id TEXT NOT NULL, event TEXT NOT NULL, booking_id TEXT, ref TEXT, client_ref TEXT, payload TEXT NOT NULL, at TEXT NOT NULL, source TEXT);
    CREATE INDEX IF NOT EXISTS idx_api_event_client ON api_event(client_id, at);
    CREATE TABLE IF NOT EXISTS webhook_delivery (id TEXT PRIMARY KEY, webhook_id TEXT NOT NULL, client_id TEXT NOT NULL, event_id TEXT NOT NULL, event TEXT NOT NULL,
      attempt INTEGER NOT NULL DEFAULT 0, status TEXT NOT NULL DEFAULT 'pending', http_status INTEGER, response TEXT, at TEXT, next_at TEXT NOT NULL, created_at TEXT NOT NULL);
    CREATE INDEX IF NOT EXISTS idx_webhook_delivery_due ON webhook_delivery(status, next_at);
    CREATE INDEX IF NOT EXISTS idx_webhook_delivery_hook ON webhook_delivery(webhook_id, created_at);
    CREATE TABLE IF NOT EXISTS webhook_cursor (name TEXT PRIMARY KEY, value TEXT);
    CREATE TABLE IF NOT EXISTS webhook_stage_seen (consignment_uid TEXT NOT NULL, stage TEXT NOT NULL, actual_at TEXT, planned_at TEXT, PRIMARY KEY (consignment_uid, stage));`);

  const EVENTS = ['booking.created', 'booking.submitted', 'booking.revised', 'booking.cancelled', 'price.released', 'booking.confirmed', 'pickup.collected', 'document.requested', 'document.uploaded',
    'shipment.origin_cleared', 'shipment.departed', 'shipment.arrived', 'shipment.dest_cleared', 'shipment.delivered', 'shipment.eta_revised', 'ping', 'booking.cleared', 'invoice.issued', 'charge.added', 'charge.acknowledged', 'delivery.scheduled', 'delivery.rescheduled', 'delivery.today', 'delivery.confirmed'];
  const newId = (p) => p + '_' + crypto.randomBytes(9).toString('hex');
  const cursor = { get: (n) => { const r = db.prepare('SELECT value FROM webhook_cursor WHERE name = ?').get(n); return r ? r.value : null; }, set: (n, v) => db.prepare('INSERT INTO webhook_cursor (name, value) VALUES (?,?) ON CONFLICT(name) DO UPDATE SET value = excluded.value').run(n, v) };

  // ── client-safe booking snapshot for payloads (the same fields /v1 returns, never internal ones) ──
  function snapshot(client, bookingId) {
    const b = db.prepare('SELECT id, ref, client_ref, status, mode, load_type, need_by_date, units, cartons, cbm, weight_kg, price_amount, price_currency, released_at, accepted_at, confirmed_at, cancelled_at, cancelled_reason AS cancel_reason, updated_at FROM booking WHERE id = ? AND client_id = ?').get(bookingId, client);
    if (!b) return null;
    const out = { id: b.id, ref: b.ref, client_ref: b.client_ref || null, status: b.status === 'quoted' ? 'requested' : b.status, mode: b.mode, load_type: b.load_type, need_by_date: b.need_by_date, units: b.units, cartons: b.cartons, cbm: b.cbm, weight_kg: b.weight_kg, updated_at: b.updated_at };
    if (['released', 'confirmed'].includes(b.status) && b.price_amount != null) { out.price = { amount: b.price_amount, currency: b.price_currency || 'USD', released_at: b.released_at || null, accepted_at: b.accepted_at || null };
      // the options, Pulse's note and each price's basis ride along, exactly as /v1/bookings/{ref}/price gives them
      try { const pr = hooks.priceReader ? hooks.priceReader(client, bookingId) : null; if (pr) Object.assign(out.price, pr); } catch (e) { warnLog('price reader: ' + e.message); } }
    if (b.cancelled_at) { out.cancelled_at = b.cancelled_at; out.cancel_reason = b.cancel_reason || null; }
    return out;
  }
  function emit(client, event, bookingId, data, source) {
    const bk = bookingId ? snapshot(client, bookingId) : null; if (bookingId && !bk) return null;
    const id = newId('evt'); const at = now();
    const payload = { id, event, at, client, booking: bk, data: data || {} };
    db.prepare('INSERT INTO api_event (id, client_id, event, booking_id, ref, client_ref, payload, at, source) VALUES (?,?,?,?,?,?,?,?,?)').run(id, client, event, bookingId || null, bk ? bk.ref : null, bk ? bk.client_ref : null, JSON.stringify(payload), at, source || null);
    const hooks = db.prepare('SELECT id, events FROM client_webhook WHERE client_id = ? AND active = 1').all(client);
    for (const h of hooks) { const want = h.events === '*' ? null : h.events.split(',').map(s => s.trim()).filter(Boolean); if (want && !want.includes(event)) continue;
      db.prepare('INSERT INTO webhook_delivery (id, webhook_id, client_id, event_id, event, next_at, created_at) VALUES (?,?,?,?,?,?,?)').run(newId('dlv'), h.id, client, id, event, at, at); }
    return id;
  }

  // ── tail 1: booking events → named events ──
  function mapEvent(e) {
    const d = str(e.detail).toLowerCase(), role = e.by_role, to = e.to_status, from = e.from_status;
    if (['partner', 'internal-cost', 'internal-price'].includes(role)) return null;
    if (role === 'system') { if (/^document links sent/.test(d)) return 'document.requested'; if (/^cleared: /.test(d)) return 'booking.cleared'; if (/^invoice issued/.test(d)) return 'invoice.issued'; if (/^charge added: /.test(d)) return 'charge.added'; if (/^delivery scheduled /.test(d)) return 'delivery.scheduled'; if (/^delivery rescheduled /.test(d)) return 'delivery.rescheduled'; if (/^delivery today /.test(d)) return 'delivery.today'; return null; }
    if (role === 'client' && /^charge acknowledged: /.test(d)) return 'charge.acknowledged';
    if (role === 'client' && /^delivery confirmed by the client/.test(d)) return 'delivery.confirmed';
    if (d === 'created') return 'booking.created';
    if (d === 'submitted' || (to === 'requested' && from === 'draft')) return 'booking.submitted';
    if (to === 'released' && from !== 'released') return 'price.released';
    if (to === 'confirmed' && from !== 'confirmed') return 'booking.confirmed';
    if (to === 'cancelled') return 'booking.cancelled';
    if (/^collected at /.test(d)) return 'pickup.collected';
    if (/ uploaded( for |$)/.test(d)) return 'document.uploaded';
    if (/^changed after submission/.test(d)) return 'booking.revised';
    return null;
  }
  function tailBookings() {
    const since = cursor.get('booking_event') || now();   // from now on; nothing retroactive the first time
    const rows = db.prepare('SELECT rowid AS rid, client_id, booking_id, at, by_role, from_status, to_status, detail FROM booking_event WHERE at > ? ORDER BY at, rowid LIMIT 500').all(since);
    let last = since;
    for (const e of rows) { last = e.at > last ? e.at : last; const name = mapEvent(e); if (!name) continue;
      const data = { detail: e.detail, by: e.by_role === 'internal' ? 'velozity' : e.by_role };
      if (name === 'pickup.collected') { const m = /collected at (.+?) on (\d{4}-\d{2}-\d{2})/.exec(str(e.detail)); if (m) { data.supplier = m[1]; data.collected_on = m[2]; } }
      if (/^delivery\./.test(name)) { const m = /^delivery (?:scheduled|rescheduled|today|confirmed by the client for) (\d{4}-\d{2}-\d{2})(?: (\S+–\S+))?(?: \(was (\d{4}-\d{2}-\d{2})(?: (\S+))?\))?/.exec(str(e.detail)); if (m) { data.date = m[1]; data.window = m[2] || null; if (m[3]) { data.was_date = m[3]; data.was_window = m[4] || null; } } }
      if (name === 'charge.added' || name === 'charge.acknowledged') { const m = /^charge (?:added|acknowledged): (.+?) · USD ([\d.]+).* · (\S+) (chg_\S+)$/.exec(str(e.detail)); if (m) { data.label = m[1]; data.amount = Number(m[2]); data.category = m[3]; data.charge_id = m[4]; data.currency = 'USD'; } }
      if (name === 'price.released') { const m = /\(revised, was USD ([\d.]+)\)/.exec(str(e.detail)); data.revised = !!m; if (m) data.previous_amount = Number(m[1]); }
      if (name === 'document.uploaded') { const m = /^(.+?) uploaded(?: for (.+))?$/.exec(str(e.detail)); if (m) { data.document = m[1]; data.supplier = m[2] || null; } }
      if (name === 'invoice.issued') { const m = /^invoice issued (\S+)(?: · (\S+))?(?: · USD ([\d.]+))?/.exec(str(e.detail)); if (m) { data.ref_number = m[1]; data.kind = m[2] || 'invoice'; data.amount = m[3] ? Number(m[3]) : null; data.currency = 'USD'; } }
      try { emit(e.client_id, name, e.booking_id, data, 'booking_event'); } catch (err) { L.warn('[webhooks] emit', err.message); } }
    if (last !== since) cursor.set('booking_event', last);
  }
  // ── tail 2: shipment stages on consignments linked to confirmed bookings ──
  const STAGE_EVENT = { origin_cleared: 'shipment.origin_cleared', departed: 'shipment.departed', arrived: 'shipment.arrived', dest_cleared: 'shipment.dest_cleared', fc_receipt: 'shipment.delivered' };
  function tailStages() {
    let rows; try { rows = db.prepare(`SELECT cm.consignment_uid, cm.stage, cm.actual_at, cm.planned_at, cm.state, c.booking_id, c.reference, c.mbl, b.client_id FROM consignment_milestone cm JOIN consignment c ON c.consignment_uid = cm.consignment_uid JOIN booking b ON b.id = c.booking_id WHERE c.booking_id IS NOT NULL AND b.status = 'confirmed' AND cm.stage IN ('origin_cleared','departed','arrived','dest_cleared','fc_receipt')`).all(); } catch (e) { L.warn('[webhooks] stages', e.message); return; }
    const first = !cursor.get('stages_primed');
    for (const r of rows) {
      const seen = db.prepare('SELECT actual_at, planned_at FROM webhook_stage_seen WHERE consignment_uid = ? AND stage = ?').get(r.consignment_uid, r.stage);
      if (!seen) { db.prepare('INSERT INTO webhook_stage_seen (consignment_uid, stage, actual_at, planned_at) VALUES (?,?,?,?)').run(r.consignment_uid, r.stage, r.actual_at, r.planned_at); if (first) continue; if (r.actual_at) emit(r.client_id, STAGE_EVENT[r.stage], r.booking_id, { stage: r.stage, actual: r.actual_at, planned: r.planned_at, reference: r.reference || null, mbl: r.mbl || null, source: r.state }, 'milestone'); continue; }
      if (r.actual_at && r.actual_at !== seen.actual_at) emit(r.client_id, STAGE_EVENT[r.stage], r.booking_id, { stage: r.stage, actual: r.actual_at, planned: r.planned_at, reference: r.reference || null, mbl: r.mbl || null, source: r.state }, 'milestone');
      else if (!r.actual_at && r.planned_at && seen.planned_at && r.planned_at !== seen.planned_at && ['arrived', 'fc_receipt'].includes(r.stage)) emit(r.client_id, 'shipment.eta_revised', r.booking_id, { stage: r.stage, was: seen.planned_at, now: r.planned_at, reference: r.reference || null }, 'milestone');
      if (r.actual_at !== seen.actual_at || r.planned_at !== seen.planned_at) db.prepare('UPDATE webhook_stage_seen SET actual_at = ?, planned_at = ? WHERE consignment_uid = ? AND stage = ?').run(r.actual_at, r.planned_at, r.consignment_uid, r.stage);
    }
    if (first) cursor.set('stages_primed', now());
  }

  // ── delivery ──
  const sign = (secret, ts, body) => crypto.createHmac('sha256', secret).update(ts + '.' + body).digest('hex');
  async function deliver(d) {
    const h = db.prepare('SELECT * FROM client_webhook WHERE id = ?').get(d.webhook_id); const ev = db.prepare('SELECT payload FROM api_event WHERE id = ?').get(d.event_id);
    if (!h || !h.active || !ev) { db.prepare(`UPDATE webhook_delivery SET status = 'dead', at = ?, response = ? WHERE id = ?`).run(now(), !h ? 'endpoint removed' : !h.active ? 'endpoint paused' : 'event missing', d.id); return; }
    const body = ev.payload; const ts = String(Math.floor(Date.now() / 1000)); const ac = new AbortController(); const t = setTimeout(() => ac.abort(), 10000);
    let ok = false, httpStatus = null, resp = '';
    try { const r = await fetch(h.url, { method: 'POST', headers: { 'content-type': 'application/json', 'user-agent': 'Pinpoint-Webhooks/1', 'x-pinpoint-event': d.event, 'x-pinpoint-delivery': d.id, 'x-pinpoint-signature': `t=${ts},v1=${sign(h.secret, ts, body)}` }, body, signal: ac.signal });
      httpStatus = r.status; resp = (await r.text()).slice(0, 300); ok = r.status >= 200 && r.status < 300; }
    catch (e) { resp = e.name === 'AbortError' ? 'timed out after 10 s' : String(e.message || e).slice(0, 300); }
    finally { clearTimeout(t); }
    const attempt = d.attempt + 1; const at = now();
    if (ok) { db.prepare(`UPDATE webhook_delivery SET status = 'ok', attempt = ?, http_status = ?, response = ?, at = ? WHERE id = ?`).run(attempt, httpStatus, resp, at, d.id); db.prepare('UPDATE client_webhook SET last_success_at = ?, failures = 0 WHERE id = ?').run(at, h.id); }
    else { const dead = attempt > BACKOFF_MIN.length; const next = dead ? at : new Date(Date.now() + BACKOFF_MIN[attempt - 1] * 60000).toISOString();
      db.prepare(`UPDATE webhook_delivery SET status = ?, attempt = ?, http_status = ?, response = ?, at = ?, next_at = ? WHERE id = ?`).run(dead ? 'dead' : 'pending', attempt, httpStatus, resp, at, next, d.id);
      db.prepare('UPDATE client_webhook SET last_failure_at = ?, failures = failures + 1 WHERE id = ?').run(at, h.id);
      if (dead) L.warn(`[webhooks] ${h.client_id} ${d.event} → ${h.url}: dead after ${attempt} attempts (${httpStatus || resp})`); }
  }
  let busy = false;
  async function tick() {
    if (busy) return; busy = true;
    try { tailBookings(); tailStages();
      const due = db.prepare(`SELECT * FROM webhook_delivery WHERE status = 'pending' AND next_at <= ? ORDER BY next_at LIMIT 50`).all(now());
      for (const d of due) { try { await deliver(d); } catch (e) { L.warn('[webhooks] deliver', e.message); } } }
    catch (e) { L.warn('[webhooks] tick', e.message); } finally { busy = false; }
  }
  if (String(process.env.WEBHOOKS || 'on').toLowerCase() !== 'off') { cursor.get('booking_event') || cursor.set('booking_event', now()); setInterval(tick, TICK).unref(); setTimeout(tick, 2000).unref(); }

  // ── shared handlers (admin card and /v1) ──
  const pubHook = (h) => ({ id: h.id, url: h.url, events: h.events === '*' ? ['*'] : h.events.split(','), description: h.description || null, active: !!h.active, created_at: h.created_at, last_success_at: h.last_success_at, last_failure_at: h.last_failure_at, failures: h.failures });
  function create(client, body, by) {
    const url = str(body && body.url); if (!/^https:\/\/[^\s]+$/i.test(url) && !(process.env.WEBHOOK_ALLOW_HTTP === '1' && /^http:\/\//i.test(url))) return { status: 400, body: { error: 'invalid', message: 'url must be https://…' } };
    let events = Array.isArray(body && body.events) ? body.events.map(str).filter(Boolean) : ['*']; if (!events.length || events.includes('*')) events = ['*']; const bad = events.filter(e => e !== '*' && !EVENTS.includes(e)); if (bad.length) return { status: 400, body: { error: 'invalid', message: 'unknown events: ' + bad.join(', '), events: EVENTS } };
    if (db.prepare('SELECT COUNT(*) n FROM client_webhook WHERE client_id = ? AND active = 1').get(client).n >= 10) return { status: 400, body: { error: 'too_many', message: 'Up to 10 active endpoints per client.' } };
    const secret = 'whsec_' + crypto.randomBytes(24).toString('base64url'); const row = { id: newId('wh'), client_id: client, url, secret, events: events.join(','), description: str(body && body.description).slice(0, 120) || null, created_by: by || null, created_at: now() };
    db.prepare('INSERT INTO client_webhook (id, client_id, url, secret, events, description, created_by, created_at) VALUES (@id,@client_id,@url,@secret,@events,@description,@created_by,@created_at)').run(row);
    return { status: 201, body: { ...pubHook({ ...row, active: 1, failures: 0 }), secret, note: 'This is the only time the secret is shown. Verify X-Pinpoint-Signature with it.' } };
  }
  function list(client) { return { endpoints: db.prepare('SELECT * FROM client_webhook WHERE client_id = ? ORDER BY created_at DESC').all(client).map(pubHook), events: EVENTS.filter(e => e !== 'ping'),
    deliveries: db.prepare('SELECT d.id, d.webhook_id, d.event, d.status, d.attempt, d.http_status, d.response, d.at, d.next_at, e.ref, e.client_ref FROM webhook_delivery d LEFT JOIN api_event e ON e.id = d.event_id WHERE d.client_id = ? ORDER BY d.created_at DESC LIMIT 30').all(client) }; }
  function remove(client, id) { return db.prepare('DELETE FROM client_webhook WHERE id = ? AND client_id = ?').run(id, client).changes > 0; }
  function pause(client, id, active) { return db.prepare('UPDATE client_webhook SET active = ? WHERE id = ? AND client_id = ?').run(active ? 1 : 0, id, client).changes > 0; }
  async function ping(client, id) { const h = db.prepare('SELECT * FROM client_webhook WHERE id = ? AND client_id = ?').get(id, client); if (!h) return null;
    const evId = newId('evt'); const at = now(); const payload = { id: evId, event: 'ping', at, client, booking: null, data: { message: 'Pinpoint can reach this endpoint.' } };
    db.prepare('INSERT INTO api_event (id, client_id, event, payload, at, source) VALUES (?,?,?,?,?,?)').run(evId, client, 'ping', JSON.stringify(payload), at, 'ping');
    const dId = newId('dlv'); db.prepare('INSERT INTO webhook_delivery (id, webhook_id, client_id, event_id, event, next_at, created_at) VALUES (?,?,?,?,?,?,?)').run(dId, h.id, client, evId, 'ping', at, at);
    await deliver(db.prepare('SELECT * FROM webhook_delivery WHERE id = ?').get(dId)); return db.prepare('SELECT status, http_status, response, attempt FROM webhook_delivery WHERE id = ?').get(dId); }
  async function redeliver(client, deliveryId) { const d = db.prepare('SELECT * FROM webhook_delivery WHERE id = ? AND client_id = ?').get(deliveryId, client); if (!d) return null; db.prepare(`UPDATE webhook_delivery SET status = 'pending', next_at = ? WHERE id = ?`).run(now(), d.id); await deliver({ ...d, attempt: 0 }); return db.prepare('SELECT status, http_status, response, attempt FROM webhook_delivery WHERE id = ?').get(d.id); }

  // admin (VelOzity admins), on the API card
  const admin = [authenticateRequest, requireRole(['admin']), requireInternalOrg];
  app.get('/clients/:id/webhooks', ...admin, (req, res) => res.json(list(str(req.params.id).toUpperCase())));
  app.post('/clients/:id/webhooks', ...admin, (req, res) => { const r = create(str(req.params.id).toUpperCase(), req.body, req.auth && req.auth.userId); res.status(r.status).json(r.body); });
  app.delete('/clients/:id/webhooks/:hid', ...admin, (req, res) => res.json({ ok: remove(str(req.params.id).toUpperCase(), req.params.hid) }));
  app.put('/clients/:id/webhooks/:hid', ...admin, (req, res) => res.json({ ok: pause(str(req.params.id).toUpperCase(), req.params.hid, !!(req.body && req.body.active)) }));
  app.post('/clients/:id/webhooks/:hid/ping', ...admin, async (req, res) => { const r = await ping(str(req.params.id).toUpperCase(), req.params.hid); if (!r) return res.status(404).json({ error: 'not_found' }); res.json(r); });
  app.post('/clients/:id/webhooks/deliveries/:did/redeliver', ...admin, async (req, res) => { const r = await redeliver(str(req.params.id).toUpperCase(), req.params.did); if (!r) return res.status(404).json({ error: 'not_found' }); res.json(r); });

  // the client's own, through /v1 (same auth path as the rest of /v1: api key or a staff login with x-pinpoint-client)
  const v1client = (req, res) => { if (req.auth && req.auth.apiKey) return req.auth.apiKey.client_id; const c = str(req.get('x-pinpoint-client')); if (!c) { res.status(400).json({ error: 'no_client', message: 'Send x-pinpoint-client when calling /v1 with a staff login.' }); return null; } return curClient(); };
  const writeScope = (req, res) => { if (req.auth && req.auth.apiKey && !req.auth.apiKey.scopes.includes('write')) { res.status(403).json({ error: 'read_only_key', message: 'This key can read but not write.' }); return false; } return true; };
  app.get('/v1/webhooks', authenticateRequest, (req, res) => { const c = v1client(req, res); if (!c) return; const l = list(c); res.json({ endpoints: l.endpoints, events: l.events, deliveries: l.deliveries.map(d => ({ id: d.id, endpoint_id: d.webhook_id, event: d.event, booking_ref: d.ref, client_ref: d.client_ref, status: d.status, attempt: d.attempt, http_status: d.http_status, at: d.at, next_at: d.status === 'pending' ? d.next_at : null })) }); });
  app.post('/v1/webhooks', authenticateRequest, (req, res) => { const c = v1client(req, res); if (!c) return; if (!writeScope(req, res)) return; const r = create(c, req.body, req.auth && req.auth.userId); res.status(r.status).json(r.body); });
  app.delete('/v1/webhooks/:hid', authenticateRequest, (req, res) => { const c = v1client(req, res); if (!c) return; if (!writeScope(req, res)) return; res.json({ ok: remove(c, req.params.hid) }); });
  app.post('/v1/webhooks/:hid/ping', authenticateRequest, async (req, res) => { const c = v1client(req, res); if (!c) return; const r = await ping(c, req.params.hid); if (!r) return res.status(404).json({ error: 'not_found' }); res.json(r); });

  return { emit, tick, EVENTS, sign, hooks, _internals: { mapEvent, tailBookings, tailStages, deliver } };
};
