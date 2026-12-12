/* ── Pinpoint public API v1 (Drop 9a) ──
   A client's own systems book, upload products and purchase orders, read prices, accept, and follow
   tracking without a person signed in. Three parts:

   1. API keys per client (client_api_key). A key is issued from Finance → Clients → API, shown once,
      stored as a SHA-256 hash, revocable, rate-limited per key, and every call is logged.
      A request carrying x-api-key resolves to EXACTLY the tenancy a signed-in user of that client
      has: same org_map row, the viewer role, the client pinned. Nothing a client cannot see today
      becomes visible through the API — it is the same code path.

   2. /v1 — a thin, versioned facade over the routes the screens use (loopback, same auth). The
      shapes here are stable; the screens can change underneath. Internal-only fields (cost, partner,
      margin) are stripped again here, belt and braces, even for VelOzity staff who try /v1 with a login.

   3. /v1/openapi.json and /v1/docs — the contract, generated from the same table the router mounts. */
const crypto = require('crypto');

module.exports = function mountPublicApi({ app, db, PORT, authenticateRequest, requireRole, requireInternalOrg, curClient, log, webhooks }) {
  const L = log || console; const now = () => new Date().toISOString();
  const str = (v) => (v == null ? '' : String(v)).trim();

  db.exec(`CREATE TABLE IF NOT EXISTS client_api_key (
    id TEXT PRIMARY KEY, client_id TEXT NOT NULL, name TEXT NOT NULL, prefix TEXT NOT NULL, key_hash TEXT NOT NULL UNIQUE,
    scopes TEXT NOT NULL DEFAULT 'read,write', created_by TEXT, created_at TEXT NOT NULL, last_used_at TEXT, revoked_at TEXT, revoked_by TEXT);
    CREATE INDEX IF NOT EXISTS idx_client_api_key_client ON client_api_key(client_id);
    CREATE TABLE IF NOT EXISTS api_request_log (id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, key_id TEXT, client_id TEXT, method TEXT, path TEXT, status INTEGER, ms INTEGER, ip TEXT);
    CREATE INDEX IF NOT EXISTS idx_api_request_log_client ON api_request_log(client_id, at);
    CREATE TABLE IF NOT EXISTS api_idempotency (key_id TEXT NOT NULL, idem_key TEXT NOT NULL, method TEXT, path TEXT, status INTEGER, body TEXT, created_at TEXT NOT NULL, PRIMARY KEY (key_id, idem_key));`);
  // booking.client_ref lives with the booking migrations (booking_routes.js), which run after this mounts.

  // ── keys ──
  const hash = (k) => crypto.createHash('sha256').update(k).digest('hex');
  const newId = (p) => p + '_' + crypto.randomBytes(9).toString('hex');
  function issue(client, name, scopes, by) {
    const prefix = crypto.randomBytes(4).toString('hex'); const secret = crypto.randomBytes(24).toString('base64url');
    const key = `pp_live_${prefix}_${secret}`; const row = { id: newId('key'), client_id: client, name: str(name) || 'API key', prefix, key_hash: hash(key), scopes: scopes || 'read,write', created_by: by || null, created_at: now() };
    db.prepare(`INSERT INTO client_api_key (id, client_id, name, prefix, key_hash, scopes, created_by, created_at) VALUES (@id,@client_id,@name,@prefix,@key_hash,@scopes,@created_by,@created_at)`).run(row);
    return { key, row };
  }
  const pub = (r) => ({ id: r.id, name: r.name, prefix: 'pp_live_' + r.prefix + '_…', scopes: r.scopes.split(',').filter(Boolean), created_at: r.created_at, created_by: r.created_by, last_used_at: r.last_used_at, revoked_at: r.revoked_at });

  // per-key limiter: a sliding minute, RL_API_PER_MIN (600 by default)
  const buckets = new Map(); const PER_MIN = Number(process.env.RL_API_PER_MIN) || 600;
  function allow(keyId) { const t = Date.now(); let b = buckets.get(keyId); if (!b || t - b.start > 60000) { b = { start: t, n: 0 }; buckets.set(keyId, b); } b.n++; return b.n <= PER_MIN; }
  setInterval(() => { const t = Date.now(); for (const [k, b] of buckets) if (t - b.start > 120000) buckets.delete(k); }, 60000).unref();

  // Authenticate an x-api-key request: fills req.auth like Clerk would, pins the client, logs the call.
  function authenticate(req, res, next) {
    const key = str(req.get('x-api-key')); const m = /^pp_live_([0-9a-f]{8})_[A-Za-z0-9_-]{20,}$/.exec(key);
    if (!m) return res.status(401).json({ error: 'invalid_api_key', message: 'The API key is not valid.' });
    const row = db.prepare('SELECT * FROM client_api_key WHERE key_hash = ?').get(hash(key));
    if (!row) return res.status(401).json({ error: 'invalid_api_key', message: 'The API key is not valid.' });
    if (row.revoked_at) return res.status(401).json({ error: 'revoked_api_key', message: 'This API key was revoked.' });
    const org = db.prepare(`SELECT clerk_org_id FROM org_map WHERE client_id = ? AND org_type = 'client' AND active = 1 ORDER BY clerk_org_id LIMIT 1`).get(row.client_id);
    if (!org) return res.status(403).json({ error: 'client_not_set_up', message: 'This client has no organisation in Pinpoint yet.' });
    if (!allow(row.id)) return res.status(429).json({ error: 'rate_limited', message: `More than ${PER_MIN} requests in a minute on this key.` });
    req.auth = { userId: 'apikey:' + row.id, sessionId: null, orgId: org.clerk_org_id, orgRole: 'org:client_auth', orgSlug: null, apiKey: { id: row.id, client_id: row.client_id, name: row.name, scopes: row.scopes.split(',') } };
    req.headers['x-pinpoint-client'] = row.client_id;   // the client is the key's, whatever the caller sent
    const t0 = Date.now();
    res.on('finish', () => { try { db.prepare('INSERT INTO api_request_log (at, key_id, client_id, method, path, status, ms, ip) VALUES (?,?,?,?,?,?,?,?)').run(now(), row.id, row.client_id, req.method, String(req.originalUrl || req.url).slice(0, 200), res.statusCode, Date.now() - t0, String(req.ip || '').slice(0, 64));
      if (!row.last_used_at || Date.now() - Date.parse(row.last_used_at) > 60000) db.prepare('UPDATE client_api_key SET last_used_at = ? WHERE id = ?').run(now(), row.id); } catch (e) { L.warn('[api] log', e.message); } });
    next();
  }

  const sandboxOf = (client) => { try { const r = db.prepare(`SELECT value FROM client_rule WHERE client_id = ? AND key = 'sandbox'`).get(client); return !!(r && /^(1|true|on)$/i.test(String(r.value))); } catch (_) { return false; } };

  // ── admin: keys, log, sandbox (VelOzity admins) ──
  const admin = [authenticateRequest, requireRole(['admin']), requireInternalOrg];
  app.get('/clients/:id/api-keys', ...admin, (req, res) => {
    const c = str(req.params.id).toUpperCase();
    res.json({ client: c, sandbox: sandboxOf(c), keys: db.prepare('SELECT * FROM client_api_key WHERE client_id = ? ORDER BY created_at DESC').all(c).map(pub),
      calls: db.prepare('SELECT at, key_id, method, path, status, ms FROM api_request_log WHERE client_id = ? ORDER BY id DESC LIMIT 25').all(c),
      calls_24h: db.prepare(`SELECT COUNT(*) n FROM api_request_log WHERE client_id = ? AND at > ?`).get(c, new Date(Date.now() - 86400000).toISOString()).n });
  });
  app.post('/clients/:id/api-keys', ...admin, (req, res) => {
    const c = str(req.params.id).toUpperCase(); if (!db.prepare('SELECT 1 FROM client WHERE id = ?').get(c)) return res.status(404).json({ error: 'no_client' });
    const scopes = Array.isArray(req.body && req.body.scopes) ? req.body.scopes.filter(s => ['read', 'write'].includes(s)) : ['read', 'write']; if (!scopes.length) scopes.push('read');
    const { key, row } = issue(c, req.body && req.body.name, scopes.join(','), req.auth && req.auth.userId);
    L.info && L.info(`[api] key issued for ${c} (${row.id}) by ${req.auth && req.auth.userId}`);
    res.status(201).json({ key, ...pub(row), note: 'This is the only time the key is shown.' });
  });
  app.delete('/clients/:id/api-keys/:keyId', ...admin, (req, res) => {
    const r = db.prepare('UPDATE client_api_key SET revoked_at = ?, revoked_by = ? WHERE id = ? AND client_id = ? AND revoked_at IS NULL').run(now(), req.auth && req.auth.userId, req.params.keyId, str(req.params.id).toUpperCase());
    res.json({ ok: r.changes > 0 });
  });
  app.put('/clients/:id/sandbox', ...admin, (req, res) => {
    const c = str(req.params.id).toUpperCase(); const on = !!(req.body && req.body.on);
    db.prepare(`INSERT INTO client_rule (client_id, key, value, updated_by) VALUES (?,?,?,?) ON CONFLICT(client_id, key) DO UPDATE SET value = excluded.value, updated_by = excluded.updated_by, updated_at = datetime('now')`).run(c, 'sandbox', on ? '1' : '0', req.auth && req.auth.userId);
    res.json({ ok: true, sandbox: on });
  });

  // ── /v1 ──
  const express = require('express'); const v1 = express.Router();
  const INTERNAL = new Set(['cost_amount', 'cost_currency', 'cost_note', 'cost_legs', 'costed_at', 'partner_name', 'partner_transit_days', 'margin', 'margin_pct', 'quoted_by', 'released_by', 'cost_request_token']);
  const scrub = (o) => { if (Array.isArray(o)) return o.map(scrub); if (o && typeof o === 'object') { const out = {}; for (const [k, v] of Object.entries(o)) if (!INTERNAL.has(k)) out[k] = scrub(v); return out; } return o; };
  const client = (req) => req.auth && req.auth.apiKey ? req.auth.apiKey.client_id : curClient();
  const writeScope = (req, res, next) => { if (req.method === 'GET') return next(); if (req.auth && req.auth.apiKey && !req.auth.apiKey.scopes.includes('write')) return res.status(403).json({ error: 'read_only_key', message: 'This key can read but not write.' }); next(); };
  const requireClient = (req, res, next) => { if (!(req.auth && req.auth.apiKey) && !str(req.get('x-pinpoint-client'))) return res.status(400).json({ error: 'no_client', message: 'Send x-pinpoint-client when calling /v1 with a staff login.' }); const c = client(req); if (!c || c === 'VOZ') return res.status(400).json({ error: 'no_client', message: 'Send x-pinpoint-client when calling /v1 with a staff login.' }); req.v1client = c; next(); };
  v1.use(authenticateRequest, requireClient, writeScope);

  async function fwd(req, method, path, body, multipart) {
    const headers = { 'x-pinpoint-client': req.v1client, 'x-pinpoint-internal-call': '1' };
    if (req.get('x-api-key')) headers['x-api-key'] = req.get('x-api-key'); else if (req.headers.authorization) headers['authorization'] = req.headers.authorization;
    let payload; if (multipart) { payload = multipart; } else if (body !== undefined) { headers['content-type'] = 'application/json'; payload = JSON.stringify(body); }
    const r = await fetch(`http://127.0.0.1:${PORT}${path}`, { method, headers, body: payload });
    const text = await r.text(); let json; try { json = JSON.parse(text); } catch (_) { json = { raw: text.slice(0, 400) }; }
    return { status: r.status, body: json };
  }
  const pass = (res, r, map) => res.status(r.status >= 200 && r.status < 300 ? r.status : r.status).json(r.status < 300 && map ? map(r.body) : (r.status < 300 ? scrub(r.body) : { error: r.body.error || 'error', message: r.body.message || r.body.error || `HTTP ${r.status}`, ...(r.body.errors ? { errors: r.body.errors } : {}), ...(r.body.problems ? { problems: r.body.problems } : {}) }));
  const wrap = (fn) => async (req, res) => { try { await fn(req, res); } catch (e) { L.error('[api v1]', req.method, req.path, e.message); res.status(500).json({ error: 'server_error', message: 'Pinpoint could not complete that; VelOzity has been told.' }); } };

  // idempotent creates: same key + same Idempotency-Key replays the first answer
  async function idempotent(req, res, run) {
    const ik = str(req.get('idempotency-key')); const kid = req.auth && req.auth.apiKey ? req.auth.apiKey.id : 'login:' + (req.auth && req.auth.userId);
    if (ik) { const hit = db.prepare('SELECT * FROM api_idempotency WHERE key_id = ? AND idem_key = ?').get(kid, ik); if (hit) { res.set('idempotent-replayed', 'true'); return res.status(hit.status).json(JSON.parse(hit.body)); } }
    const out = await run(); if (ik && out.status < 500) db.prepare('INSERT OR IGNORE INTO api_idempotency (key_id, idem_key, method, path, status, body, created_at) VALUES (?,?,?,?,?,?,?)').run(kid, ik, req.method, req.path, out.status, JSON.stringify(out.body), now());
    return res.status(out.status).json(out.body);
  }

  const bookingOut = (b) => b && scrub({ id: b.id, ref: b.ref, client_ref: b.client_ref || null, status: b.status, mode: b.mode, load_type: b.load_type, equipment: b.equipment || [], origin_port: b.origin_port, dest_port: b.dest_port, need_by_date: b.need_by_date, delivery_date: b.delivery_date || null, expected_delivery: b.expected_delivery || b.planned_delivery || null,
    units: b.units, cartons: b.cartons, weight_kg: b.weight_kg, cbm: b.cbm, notes: b.notes || null, delivery: b.delivery || null,
    pickups: (b.pickups || []).map(p => ({ id: p.id, address: p.address || null, ready_date: p.ready_date, ready_note: p.ready_note || null, collected_at: p.collected_at || null, cartons: p.cartons, weight_kg: p.weight_kg, cbm: p.cbm })),
    lines: (b.lines || []).map(l => ({ id: l.id, pickup_id: l.pickup_id || null, po_number: l.po_number, sku_code: l.sku_code, description: l.description, product_type: l.product_type, brand: l.brand, units: l.units, cartons: l.cartons, weight_kg: l.weight_kg, cbm: l.cbm })),
    price: priceOut(b),
    documents: b.documents_summary || b.documents || undefined, events: (b.events || []).map(e => ({ at: e.at, by: e.by_role, from: e.from_status, to: e.to_status, detail: e.detail })),
    created_at: b.created_at, updated_at: b.updated_at, submitted_at: b.submitted_at || null, confirmed_at: b.confirmed_at || null, cancelled_at: b.cancelled_at || null, cancel_reason: b.cancel_reason || null });
  // the released price: one or more options, Pulse's recommendation, and the basis of each option's price
  const optOut = (o) => ({ id: o.id, label: o.label, carrier: o.carrier || null, price: o.price, currency: o.currency || 'USD', transit_days: o.transit_days, etd: o.etd || null, eta: o.eta || null, lands: o.lands || null, days_before_need_by: o.days_before_need_by, recommended: !!o.recommended, accepted: !!o.accepted, basis: (o.basis || []).map(l => ({ key: l.key, item: l.label, amount: l.amount })), excluded: (o.excluded || []).map(x => ({ item: x.item, estimate: x.estimate == null ? null : x.estimate })) });
  const priceOut = (b) => { if (!b || b.price_amount == null || !['released', 'confirmed'].includes(b.status)) return null; const opts = (b.options || []).map(optOut); const rec = b.recommendation || null; const recId = rec ? rec.option_id : ((opts.find(o => o.recommended) || {}).id || null);
    return { amount: b.price_amount, currency: b.price_currency || 'USD', lines: priceLines(b), released_at: b.released_at || null, accepted_at: b.accepted_at || null, options: opts, recommended_option_id: recId, accepted_option_id: (opts.find(o => o.accepted) || {}).id || null, recommendation: rec ? { option_id: rec.option_id, headline: rec.headline, reason: rec.reason, author: rec.author } : null }; };
  const priceLines = (b) => { let Lns = b.price_lines_list || b.price_lines; if (typeof Lns === 'string') { try { Lns = JSON.parse(Lns); } catch (_) { Lns = null; } } Lns = (Lns && Lns.lines) || Lns; return Array.isArray(Lns) ? Lns.map(l => ({ key: l.key, label: l.label, amount: l.amount })) : []; };

  // resolve :ref → booking id (ref BK-…, our id, or the client's own reference)
  function findBooking(c, ref) {
    const r = str(ref); if (!r) return null;
    return db.prepare(`SELECT id FROM booking WHERE client_id = ? AND (id = ? OR UPPER(ref) = UPPER(?) OR client_ref = ?) ORDER BY CASE WHEN id = ? THEN 0 WHEN UPPER(ref) = UPPER(?) THEN 1 ELSE 2 END LIMIT 1`).get(c, r, r, r, r, r);
  }
  const notFound = (res, what) => res.status(404).json({ error: 'not_found', message: `No ${what || 'booking'} with that reference.` });

  v1.get('/me', wrap(async (req, res) => { const c = req.v1client; const row = db.prepare('SELECT id, name FROM client WHERE id = ?').get(c) || { id: c };
    res.json({ client: row.id, name: row.name || row.id, sandbox: sandboxOf(c), key: req.auth.apiKey ? { id: req.auth.apiKey.id, name: req.auth.apiKey.name, scopes: req.auth.apiKey.scopes } : null, as: req.auth.apiKey ? 'api_key' : 'login', version: 'v1' }); }));

  // addresses
  v1.get('/addresses', wrap(async (req, res) => { const r = await fwd(req, 'GET', '/bookings/addresses'); pass(res, r, (b) => ({ addresses: (b.addresses || []).filter(a => !req.query.kind || a.kind === req.query.kind || a.kind === 'both') })); }));
  v1.post('/addresses', wrap(async (req, res) => { const b = req.body || {}; if (!['pickup', 'delivery', 'both'].includes(b.kind)) return res.status(400).json({ error: 'invalid', message: 'kind must be pickup, delivery or both' }); if (!str(b.name) || !str(b.country)) return res.status(400).json({ error: 'invalid', message: 'name and country are required' });
    await idempotent(req, res, async () => { const r = await fwd(req, 'POST', '/bookings/addresses', b); return { status: r.status === 200 ? 201 : r.status, body: r.status < 300 ? { address: r.body.address } : r.body }; }); }));

  // products & purchase orders
  v1.get('/products', wrap(async (req, res) => { const r = await fwd(req, 'GET', '/bookings/products' + (req.query.q ? '?q=' + encodeURIComponent(req.query.q) : '')); pass(res, r, (b) => ({ count: (b.products || b.lines || []).length, products: (b.products || b.lines || []).map(p => ({ id: p.id, sku_code: p.sku_code, description: p.description, product_type: p.product_type, brand: p.brand, supplier: p.supplier_name, address_id: p.address_id || null, hs_code: p.hs_code || null, unit_value: p.unit_value ?? null, currency: p.value_currency || null, units_per_carton: p.units_per_carton ?? null, kg_per_carton: p.kg_per_carton ?? null, cbm_per_carton: p.cbm_per_carton ?? null, moves: p.moves, units_moved: p.units_moved, last_moved: p.last_moved })) })); }));
  v1.post('/products/import', wrap(async (req, res) => { const rows = req.body && Array.isArray(req.body.rows) ? req.body.rows : null; if (!rows || !rows.length) return res.status(400).json({ error: 'invalid', message: 'rows: an array of products (sku_code, description, product_type, brand, supplier, hs_code, unit_value, currency, units_per_carton, kg_per_carton, cbm_per_carton)' });
    const r = await fwd(req, 'POST', '/bookings/products/import', { rows }); pass(res, r, (b) => ({ ok: true, imported: (b.lines || []).length, created: b.created, updated: b.updated, problems: b.problems || [] })); }));
  v1.post('/purchase-orders', wrap(async (req, res) => { const rows = req.body && Array.isArray(req.body.rows) ? req.body.rows : null; if (!rows || !rows.length) return res.status(400).json({ error: 'invalid', message: 'rows: an array of PO lines (po_number, supplier, cargo_ready_date, sku_code, description, units, cartons, weight_kg, cbm, value, currency, hs_code)' });
    await idempotent(req, res, async () => { const r = await fwd(req, 'POST', '/bookings/pos', { rows }); return { status: r.status, body: r.status < 300 ? { ok: true, pos: r.body.pos, lines: r.body.lines, replaced_lines: r.body.replaced_lines, products_learned: r.body.products_learned, units: r.body.units, problems: r.body.problems || [] } : r.body }; }); }));
  v1.get('/purchase-orders', wrap(async (req, res) => { const r = await fwd(req, 'GET', '/bookings/pos' + (String(req.query.open) === '1' ? '?open=1' : '')); pass(res, r, (b) => ({ count: (b.pos || []).length, purchase_orders: b.pos || [] })); }));

  // bookings
  v1.get('/bookings', wrap(async (req, res) => { const r = await fwd(req, 'GET', '/bookings'); if (r.status >= 300) return pass(res, r);
    let list = r.body.bookings || []; const q = req.query;
    if (q.status) list = list.filter(b => String(q.status).split(',').includes(b.status)); if (q.since) list = list.filter(b => String(b.updated_at || b.created_at) >= String(q.since)); if (q.client_ref) list = list.filter(b => b.client_ref === q.client_ref);
    const lim = Math.min(200, Math.max(1, Number(q.limit) || 100)), off = Math.max(0, Number(q.offset) || 0);
    res.json({ count: list.length, offset: off, limit: lim, bookings: list.slice(off, off + lim).map(b => scrub({ id: b.id, ref: b.ref, client_ref: b.client_ref || null, status: b.status, mode: b.mode, load_type: b.load_type, origin_port: b.origin_port, dest_port: b.dest_port, need_by_date: b.need_by_date, units: b.units, price: b.price_amount != null ? { amount: b.price_amount, currency: b.price_currency || 'USD' } : null, created_at: b.created_at, updated_at: b.updated_at })) }); }));
  v1.get('/bookings/:ref', wrap(async (req, res) => { const hit = findBooking(req.v1client, req.params.ref); if (!hit) return notFound(res); const r = await fwd(req, 'GET', '/bookings/' + hit.id); pass(res, r, (b) => ({ booking: bookingOut(b.booking) })); }));
  const bodyIn = (b) => { const out = { ...b }; if (b.client_ref !== undefined) out.client_ref = str(b.client_ref).slice(0, 80) || null; return out; };
  v1.post('/bookings', wrap(async (req, res) => { const b = req.body || {}; if (!Array.isArray(b.lines) || !b.lines.length) return res.status(400).json({ error: 'invalid', message: 'lines: at least one line (sku_code or description, units)' }); if (!Array.isArray(b.pickups) || !b.pickups.length) return res.status(400).json({ error: 'invalid', message: 'pickups: at least one (address_id or address, ready_date)' });
    if (b.lines.some(l => !str(l.sku_code) && !str(l.description))) return res.status(400).json({ error: 'invalid', message: 'every line needs a sku_code or a description' });
    await idempotent(req, res, async () => {
      const r = await fwd(req, 'POST', '/bookings', bodyIn(b)); if (r.status >= 300) return { status: r.status, body: r.body };
      let bk = r.body.booking; if (b.client_ref) { db.prepare('UPDATE booking SET client_ref = ? WHERE id = ? AND client_id = ?').run(str(b.client_ref).slice(0, 80), bk.id, req.v1client); }
      let submit = null; if (b.submit === true) { if (bk.status && bk.status !== 'draft') submit = { ok: true }; else { const s = await fwd(req, 'POST', `/bookings/${bk.id}/submit`, {}); submit = s.status < 300 ? { ok: true } : { ok: false, status: s.status, message: s.body.message || s.body.error, errors: s.body.errors || s.body.missing || undefined }; } }
      const d = await fwd(req, 'GET', '/bookings/' + bk.id); return { status: 201, body: { booking: bookingOut(d.body.booking || bk), submitted: submit } };
    }); }));
  v1.put('/bookings/:ref', wrap(async (req, res) => { const hit = findBooking(req.v1client, req.params.ref); if (!hit) return notFound(res); const b = req.body || {};
    const r = await fwd(req, 'PUT', '/bookings/' + hit.id, bodyIn(b)); if (r.status >= 300) return pass(res, r); if (b.client_ref !== undefined) db.prepare('UPDATE booking SET client_ref = ? WHERE id = ? AND client_id = ?').run(str(b.client_ref).slice(0, 80) || null, hit.id, req.v1client);
    const d = await fwd(req, 'GET', '/bookings/' + hit.id); res.json({ booking: bookingOut(d.body.booking), revised: r.body.revised || undefined, still_needed: r.body.submit_errors || undefined }); }));
  const action = (name, path, bodyOf) => v1.post('/bookings/:ref/' + name, wrap(async (req, res) => { const hit = findBooking(req.v1client, req.params.ref); if (!hit) return notFound(res);
    const r = await fwd(req, 'POST', `/bookings/${hit.id}/${path}`, bodyOf ? bodyOf(req.body || {}) : {}); if (r.status >= 300) return pass(res, r);
    const d = await fwd(req, 'GET', '/bookings/' + hit.id); res.json({ ok: true, booking: bookingOut(d.body.booking), ...(r.body.week_start ? { plan_week: r.body.week_start } : {}) }); }));
  action('submit', 'submit'); action('accept', 'accept', (b) => (str(b.option_id) ? { option_id: str(b.option_id) } : {})); action('cancel', 'cancel', (b) => ({ reason: str(b.reason).slice(0, 300) || 'cancelled via API' }));
  v1.get('/bookings/:ref/price', wrap(async (req, res) => { const hit = findBooking(req.v1client, req.params.ref); if (!hit) return notFound(res); const r = await fwd(req, 'GET', '/bookings/' + hit.id); if (r.status >= 300) return pass(res, r); const b = r.body.booking;
    res.json({ ref: b.ref, client_ref: b.client_ref || null, status: b.status, priced: b.status === 'released' || b.status === 'confirmed', price: priceOut(b), accept: b.status === 'released' ? `POST /v1/bookings/${b.ref}/accept${(b.options || []).length > 1 ? ' with { "option_id" }' : ''}` : null }); }));
  v1.get('/bookings/:ref/tracking', wrap(async (req, res) => { const hit = findBooking(req.v1client, req.params.ref); if (!hit) return notFound(res); const r = await fwd(req, 'GET', '/bookings/ops'); if (r.status >= 300) return pass(res, r);
    const b = (r.body.bookings || []).find(x => x.id === hit.id); if (!b) { const d = await fwd(req, 'GET', '/bookings/' + hit.id); const bk = d.body.booking || {}; return res.json({ ref: bk.ref, client_ref: bk.client_ref || null, status: bk.status, tracking: null, message: bk.status === 'confirmed' ? 'Confirmed but not yet on the board.' : 'Tracking starts once the booking is confirmed.' }); }
    res.json({ ref: b.ref, client_ref: b.client_ref || null, status: b.state, mode: b.mode, origin: b.origin, dest: b.dest, need_by_date: b.need_by_date, expected_delivery: b.expected_delivery, days_vs_need_by: b.days_vs_need_by, current_stage: (b.stages || [])[b.current] ? b.stages[b.current].key : 'delivered',
      stages: (b.stages || []).map(s => ({ key: s.key, label: s.label, planned: s.planned || null, actual: s.actual || null, overdue: !!s.overdue })), consignments: (b.consignments || []).map(c => ({ reference: c.reference || null, mbl: c.mbl || null, hbl: c.hbl || null, carrier: c.carrier || null, vessel: c.vessel || null, size_ft: c.size_ft || null, tracking: c.tracking || null, eta: c.eta || null, etd: c.etd || null, last_free_day: c.last_free_day || null })),
      pickups: (b.pickups || []).map(p => ({ supplier: p.supplier || p.name, ready_date: p.ready_date, collected_at: p.collected_at || null, state: p.state })), last_event: b.last_event || null, open: b.open || [] }); }));
  v1.get('/bookings/:ref/documents', wrap(async (req, res) => { const hit = findBooking(req.v1client, req.params.ref); if (!hit) return notFound(res); const r = await fwd(req, 'GET', `/bookings/${hit.id}/documents`); pass(res, r, (b) => ({ ref: req.params.ref, documents: (b.documents || b.summary && b.summary.documents || []).map(d => ({ id: d.id, label: d.label, kind: d.kind || d.doc_type || null, supplier: d.supplier_name || null, status: d.status, required: d.required !== false, uploaded_at: d.uploaded_at || null, filename: d.filename || null })), summary: b.summary ? { required: b.summary.required, done: b.summary.done } : undefined })); }));
  v1.post('/bookings/:ref/documents/:docId', wrap(async (req, res) => { const hit = findBooking(req.v1client, req.params.ref); if (!hit) return notFound(res); const b = req.body || {}; if (!str(b.content_base64) || !str(b.filename)) return res.status(400).json({ error: 'invalid', message: 'filename and content_base64 are required' });
    const buf = Buffer.from(String(b.content_base64), 'base64'); if (!buf.length || buf.length > 20 * 1024 * 1024) return res.status(400).json({ error: 'invalid', message: 'the file is empty or over 20 MB' });
    const fd = new FormData(); fd.append('file', new Blob([buf], { type: str(b.content_type) || 'application/octet-stream' }), str(b.filename).slice(0, 120));
    const r = await fwd(req, 'POST', `/bookings/${hit.id}/documents/${encodeURIComponent(req.params.docId)}/upload`, undefined, fd); pass(res, r, (x) => ({ ok: true, summary: x.summary ? { required: x.summary.required, done: x.summary.done } : undefined })); }));

  // pickups across bookings
  v1.get('/pickups', wrap(async (req, res) => { const r = await fwd(req, 'GET', '/bookings/pickups'); pass(res, r, (b) => ({ today: b.today, tiles: b.tiles, count: (b.pickups || []).length, pickups: (b.pickups || []).map(p => ({ booking_ref: p.ref, booking_status: p.booking_status, supplier: p.supplier, city: p.city, country: p.country, state: p.state, ready_date: p.ready_date, collected_at: p.collected_at || null, days_vs_ready: p.days_vs_ready, units: p.units, cartons: p.cartons, documents: p.documents, need_by_date: p.need_by_date })) })); }));

  // events: what happened, across the client's bookings, since a time — poll this until webhooks (9b)
  v1.get('/events', wrap(async (req, res) => { const c = req.v1client; const since = str(req.query.since) || new Date(Date.now() - 7 * 86400000).toISOString(); const lim = Math.min(500, Math.max(1, Number(req.query.limit) || 200));
    // The same visibility rule as a client's booking detail (booking_routes forClient): the partner's,
    // the pricing desk's and the system's own lines never reach a client — margin lives in one of them.
    const rows = db.prepare(`SELECT e.at, e.by_role, e.from_status, e.to_status, e.detail, b.ref, b.client_ref FROM booking_event e JOIN booking b ON b.id = e.booking_id AND b.client_id = e.client_id WHERE e.client_id = ? AND e.at > ? AND e.by_role NOT IN ('partner', 'internal-cost', 'internal-price', 'system') ORDER BY e.at LIMIT ?`).all(c, since, lim);
    const st = (x) => x === 'quoted' ? 'requested' : x;
    res.json({ since, count: rows.length, next_since: rows.length ? rows[rows.length - 1].at : since, events: rows.map(e => ({ at: e.at, booking_ref: e.ref, client_ref: e.client_ref || null, by: e.by_role === 'internal' ? 'velozity' : e.by_role, from: st(e.from_status), to: st(e.to_status), detail: e.detail })) }); }));

  // ── the contract ──
  const EVENT_LIST = (webhooks && webhooks.EVENTS ? webhooks.EVENTS.filter(e => e !== 'ping') : []).join(', ');
  const spec = openapi();
  app.get('/v1/openapi.json', (req, res) => res.json(spec));
  app.get('/v1/docs', (req, res) => res.type('html').send(`<!doctype html><html><head><meta charset="utf-8"><title>Pinpoint API v1</title><meta name="viewport" content="width=device-width,initial-scale=1"><style>body{margin:0}</style></head><body><redoc spec-url="/v1/openapi.json" hide-download-button></redoc><script src="https://cdn.jsdelivr.net/npm/redoc@2.1.5/bundles/redoc.standalone.js"></script></body></html>`));
  app.use('/v1', v1);

  function openapi() {
    const S = (props, required) => ({ type: 'object', properties: props, ...(required ? { required } : {}) });
    const s = (d, ex) => ({ type: 'string', description: d, ...(ex !== undefined ? { example: ex } : {}) }), n = (d) => ({ type: 'number', description: d }), b = (d) => ({ type: 'boolean', description: d }), arr = (i) => ({ type: 'array', items: i });
    const Address = S({ kind: s('pickup | delivery | both'), name: s('supplier or site name', 'Nova Textiles'), company: s(''), line1: s(''), line2: s(''), city: s('', 'Dongguan'), state: s(''), postcode: s(''), country: s('', 'China'), contact_name: s(''), contact_email: s('documents link is sent here'), contact_phone: s(''), hours_note: s('') }, ['kind', 'name', 'country']);
    const Line = S({ po_number: s('your PO'), sku_code: s('your SKU'), description: s('required if no sku_code'), product_type: s('top, bottom, dress, footwear, accessory, other'), brand: s(''), units: n('required'), cartons: n(''), weight_kg: n(''), cbm: n('') }, ['units']);
    const Pickup = S({ address_id: s('an address from /v1/addresses (or send address)'), address: Address, ready_date: s('YYYY-MM-DD goods-ready', '2027-01-20'), ready_note: s(''), cartons: n(''), weight_kg: n(''), cbm: n('') }, ['ready_date']);
    const BookingIn = S({ client_ref: s('your reference, unique per booking; usable in place of our ref in every URL', 'SO-10422'), mode: s('Sea | Air', 'Sea'), load_type: s('FCL | LCL (sea)', 'FCL'), equipment: arr(S({ size_ft: s('20, 40, 40HQ, 45'), qty: n('') })), need_by_date: s('YYYY-MM-DD when the goods must be at the door', '2027-03-01'), origin_port: s('UN/LOCODE or IATA', 'CNNGB'), dest_port: s('', 'AUSYD'), delivery_address_id: s('a delivery address from /v1/addresses'), delivery: Address, pickups: arr(Pickup), lines: arr(Line), notes: s(''), submit: b('true: submit for pricing in the same call') }, ['mode', 'need_by_date', 'pickups', 'lines']);
    const Option = S({ id: s('pass this to accept', 'opt_8f2…'), label: s('the service as the client sees it', 'Via Singapore'), carrier: s('carrier, when named'), price: n('USD, door to door'), currency: s(''), transit_days: n('port to port'), etd: s('planned departure'), eta: s('planned arrival'), lands: s('planned delivery at your door'), days_before_need_by: n('against need_by_date'), recommended: b('the one Pulse recommends'), accepted: b(''), basis: arr(S({ key: s(''), item: s('what this line covers'), amount: n('USD; the lines sum to the price') })), excluded: arr(S({ item: s(''), estimate: n('USD, when estimable') })) });
    const Price = S({ amount: n('USD — the recommended option until one is accepted, then the accepted one'), currency: s(''), lines: arr(S({ key: s(''), label: s(''), amount: n('') })), released_at: s(''), accepted_at: s(''), options: arr(Option), recommended_option_id: s(''), accepted_option_id: s(''), recommendation: S({ option_id: s(''), headline: s(''), reason: s('why, in your terms — written by Pulse, VelOzity may edit it'), author: s('pulse | velozity') }) });
    const Booking = S({ id: s(''), ref: s('Pinpoint reference', 'SHB-2612-003'), client_ref: s(''), status: s('draft | requested | released | confirmed | cancelled — "released" means a price is waiting for your acceptance'), mode: s(''), load_type: s(''), need_by_date: s(''), expected_delivery: s(''), units: n(''), price: Price, pickups: arr(Pickup), lines: arr(Line), events: arr(S({ at: s(''), by: s(''), from: s(''), to: s(''), detail: s('') })) });
    const Err = S({ error: s('machine code'), message: s('what to do') });
    const sec = [{ ApiKey: [] }]; const R = (desc, schema) => ({ description: desc, content: { 'application/json': { schema } } }); const E = { 400: R('invalid', Err), 401: R('bad or revoked key', Err), 403: R('read-only key, or not allowed', Err), 404: R('not found', Err), 429: R('rate limited (600/min per key)', Err) };
    const P = (name, desc, where) => ({ name, in: where || 'path', required: where !== 'query', schema: { type: 'string' }, description: desc });
    return { openapi: '3.0.3', info: { title: 'Pinpoint API', version: '1.0.0', description: 'Book door-to-door freight, upload products and purchase orders, read prices, accept, and follow every stage — the same Pinpoint your team sees, for your systems. All amounts USD. Dates YYYY-MM-DD. Send your API key in the x-api-key header. Writes that create something take an Idempotency-Key header: the same key replays the first answer instead of creating twice. Poll /v1/events for changes, or register a webhook (POST /v1/webhooks) and Pinpoint pushes them to you.\n\n**Webhooks.** Each delivery is a POST of `{ id, event, at, client, booking, data }` with headers `X-Pinpoint-Event`, `X-Pinpoint-Delivery` and `X-Pinpoint-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, t + "." + raw body)>`. Verify with the secret shown when the endpoint was created and reject a `t` older than five minutes. Reply 2xx within 10 seconds; anything else is retried after 1 m, 5 m, 30 m, 2 h and 12 h, then marked dead. Events: ' + EVENT_LIST + '.' },
      servers: [{ url: (process.env.API_PUBLIC_BASE || process.env.API_BASE || 'https://vasuida1.onrender.com') }], security: sec,
      components: { securitySchemes: { ApiKey: { type: 'apiKey', in: 'header', name: 'x-api-key' } }, schemas: { Address, Line, Pickup, BookingIn, Booking, Error: Err } },
      paths: {
        '/v1/me': { get: { summary: 'Who am I', responses: { 200: R('the client this key belongs to', S({ client: s(''), name: s(''), sandbox: b('true: mail is muted for this client'), key: S({ id: s(''), name: s(''), scopes: arr(s('')) }) })), ...E } } },
        '/v1/addresses': { get: { summary: 'Address book', parameters: [P('kind', 'pickup | delivery', 'query')], responses: { 200: R('', S({ addresses: arr(Address) })), ...E } }, post: { summary: 'Add a supplier or delivery address', requestBody: { content: { 'application/json': { schema: Address } } }, responses: { 201: R('', S({ address: Address })), ...E } } },
        '/v1/products': { get: { summary: 'Catalogue', parameters: [P('q', 'text match', 'query')], responses: { 200: R('', S({ count: n(''), products: arr(S({ id: s(''), sku_code: s(''), description: s(''), product_type: s(''), brand: s(''), supplier: s(''), hs_code: s(''), unit_value: n(''), currency: s(''), units_per_carton: n(''), kg_per_carton: n(''), cbm_per_carton: n('') })) })), ...E } } },
        '/v1/products/import': { post: { summary: 'Add or update products', description: 'A product needs a sku_code or a description. supplier must match an address-book name. Same sku_code for the same supplier updates.', requestBody: { content: { 'application/json': { schema: S({ rows: arr(S({ sku_code: s(''), description: s(''), product_type: s(''), brand: s(''), supplier: s(''), hs_code: s(''), unit_value: n(''), currency: s(''), units_per_carton: n(''), kg_per_carton: n(''), cbm_per_carton: n('') })) }, ['rows']) } } }, responses: { 201: R('', S({ ok: b(''), imported: n(''), problems: arr(S({ level: s(''), message: s('') })) })), ...E } } },
        '/v1/purchase-orders': { get: { summary: 'Purchase orders uploaded', parameters: [P('open', '1: only POs not yet on a booking', 'query')], responses: { 200: R('', S({ count: n(''), purchase_orders: arr(S({ po_number: s(''), supplier_name: s(''), cargo_ready_date: s(''), units: n(''), lines: arr(Line) })) })), ...E } }, post: { summary: 'Upload purchase orders', description: 'Lines of the same PO replace what was uploaded before for that PO (unless it is already on a booking). Products are learned from the lines.', requestBody: { content: { 'application/json': { schema: S({ rows: arr(S({ po_number: s(''), supplier: s('address-book name'), cargo_ready_date: s('YYYY-MM-DD'), sku_code: s(''), description: s(''), product_type: s(''), brand: s(''), units: n(''), cartons: n(''), weight_kg: n(''), cbm: n(''), value: n(''), currency: s(''), hs_code: s('') }, ['po_number'])) }, ['rows']) } } }, responses: { 201: R('', S({ ok: b(''), pos: n(''), lines: n(''), units: n(''), problems: arr(S({ level: s(''), message: s('') })) })), ...E } } },
        '/v1/bookings': { get: { summary: 'List bookings', parameters: [P('status', 'comma list', 'query'), P('since', 'ISO time: updated after', 'query'), P('client_ref', '', 'query'), P('limit', '≤200', 'query'), P('offset', '', 'query')], responses: { 200: R('', S({ count: n(''), bookings: arr(Booking) })), ...E } }, post: { summary: 'Create a booking', description: 'Draft by default; submit: true sends it for pricing at once. When a price is released, status becomes "released" and /price carries it; accept it with /accept.', parameters: [P('Idempotency-Key', 'replay-safe create', 'header')], requestBody: { content: { 'application/json': { schema: BookingIn } } }, responses: { 201: R('', S({ booking: Booking, submitted: S({ ok: b(''), message: s(''), errors: arr(s('')) }) })), ...E } } },
        '/v1/bookings/{ref}': { get: { summary: 'One booking in full', parameters: [P('ref', 'the Pinpoint reference (SHB-2612-003), our id, or your client_ref')], responses: { 200: R('', S({ booking: Booking })), ...E } }, put: { summary: 'Change a booking not yet confirmed', description: 'Send the full booking (as for create). On a submitted booking a change to lines or dates withdraws the price and sends it back for pricing; the reply says so in "revised".', parameters: [P('ref', '')], requestBody: { content: { 'application/json': { schema: BookingIn } } }, responses: { 200: R('', S({ booking: Booking, revised: arr(s('')), still_needed: arr(s('')) })), ...E } } },
        '/v1/bookings/{ref}/submit': { post: { summary: 'Submit for pricing', parameters: [P('ref', '')], responses: { 200: R('', S({ ok: b(''), booking: Booking })), ...E } } },
        '/v1/bookings/{ref}/price': { get: { summary: 'The price, once released', parameters: [P('ref', '')], responses: { 200: R('', S({ ref: s(''), status: s(''), priced: b(''), price: Price, accept: s('the call that accepts it') })), ...E } } },
        '/v1/bookings/{ref}/accept': { post: { summary: 'Accept the released price', description: 'The booking becomes confirmed, goes into the plan week, and the pickups are booked. When more than one option was released, say which with option_id (from price.options); with a single option the body may be empty.', parameters: [P('ref', '')], requestBody: { content: { 'application/json': { schema: S({ option_id: s('one of price.options[].id — required when several options are on offer') }) } } }, responses: { 200: R('', S({ ok: b(''), booking: Booking, plan_week: s('') })), ...E } } },
        '/v1/bookings/{ref}/cancel': { post: { summary: 'Cancel', description: 'Draft, requested or released bookings. A confirmed booking is cancelled by VelOzity — ask.', parameters: [P('ref', '')], requestBody: { content: { 'application/json': { schema: S({ reason: s('') }, ['reason']) } } }, responses: { 200: R('', S({ ok: b(''), booking: Booking })), ...E } } },
        '/v1/bookings/{ref}/tracking': { get: { summary: 'Where it is', description: 'Confirmed bookings: the six stages planned vs actual (picked up, at port, departed, arrived, cleared, delivered), container / AWB, ETA, what is still open.', parameters: [P('ref', '')], responses: { 200: R('', S({ ref: s(''), status: s('booked | on_time | at_risk | late | delivered'), expected_delivery: s(''), days_vs_need_by: n('negative = early'), current_stage: s(''), stages: arr(S({ key: s(''), label: s(''), planned: s(''), actual: s(''), overdue: b('') })), consignments: arr(S({ reference: s('container or AWB'), mbl: s(''), carrier: s(''), vessel: s(''), eta: s(''), etd: s('') })), pickups: arr(S({ supplier: s(''), ready_date: s(''), collected_at: s(''), state: s('') })), open: arr(s('what is still to do')) })), ...E } } },
        '/v1/bookings/{ref}/documents': { get: { summary: 'Document checklist', parameters: [P('ref', '')], responses: { 200: R('', S({ documents: arr(S({ id: s(''), label: s(''), supplier: s(''), status: s('missing | uploaded | accepted | waived'), uploaded_at: s('') })) })), ...E } } },
        '/v1/bookings/{ref}/documents/{docId}': { post: { summary: 'Upload a document', parameters: [P('ref', ''), P('docId', 'from the checklist')], requestBody: { content: { 'application/json': { schema: S({ filename: s(''), content_type: s(''), content_base64: s('the file, base64; up to 20 MB') }, ['filename', 'content_base64']) } } }, responses: { 200: R('', S({ ok: b('') })), ...E } } },
        '/v1/pickups': { get: { summary: 'Every collection across live bookings', responses: { 200: R('', S({ tiles: S({ due_this_week: n(''), overdue: n(''), on_the_day_pct: n('') }), pickups: arr(S({ booking_ref: s(''), supplier: s(''), state: s('at_risk | booked | late | on_time | not_accepted'), ready_date: s(''), collected_at: s(''), days_vs_ready: n('') })) })), ...E } } },
        '/v1/webhooks': { get: { summary: 'Your webhook endpoints and the last deliveries', responses: { 200: R('', S({ endpoints: arr(S({ id: s(''), url: s(''), events: arr(s('')), active: b(''), last_success_at: s(''), last_failure_at: s(''), failures: n('consecutive') })), events: arr(s('every event name')), deliveries: arr(S({ id: s(''), endpoint_id: s(''), event: s(''), booking_ref: s(''), client_ref: s(''), status: s('pending | ok | dead'), attempt: n(''), http_status: n(''), at: s(''), next_at: s('') })) })), ...E } },
          post: { summary: 'Register an endpoint', description: 'https only. events: a list from the catalogue, or ["*"] for all. The secret in the reply is shown once.', requestBody: { content: { 'application/json': { schema: S({ url: s('', 'https://erp.example.com/pinpoint'), events: arr(s('')), description: s('') }, ['url']) } } }, responses: { 201: R('', S({ id: s(''), url: s(''), events: arr(s('')), secret: s('whsec_… — shown once') })), ...E } } },
        '/v1/webhooks/{id}': { delete: { summary: 'Remove an endpoint', parameters: [P('id', '')], responses: { 200: R('', S({ ok: b('') })), ...E } } },
        '/v1/webhooks/{id}/ping': { post: { summary: 'Send a ping event now', parameters: [P('id', '')], responses: { 200: R('the delivery result', S({ status: s(''), http_status: n(''), response: s(''), attempt: n('') })), ...E } } },
        '/v1/events': { get: { summary: 'What changed since', description: 'Every status change and note across your bookings, oldest first. Store next_since and pass it as since next time.', parameters: [P('since', 'ISO time (default: 7 days ago)', 'query'), P('limit', '≤500', 'query')], responses: { 200: R('', S({ since: s(''), next_since: s(''), count: n(''), events: arr(S({ at: s(''), booking_ref: s(''), client_ref: s(''), by: s(''), from: s(''), to: s(''), detail: s('') })) })), ...E } } },
      } };
  }

  return { authenticate, sandboxOf, _internals: { issue, hash } };
};
