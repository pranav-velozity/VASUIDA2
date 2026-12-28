/* ── VelOzity Pinpoint — bookings v1 ──
   A client's ask, in the client's words: "collect these goods from these places on these days,
   by sea or air, deliver them here by then". One booking → several pickups → (later) several
   containers. The booking is the plan; the containers are consignments, which Transit Movements
   and the Products page already understand.

   Lifecycle
     draft       the client is still typing
     requested   submitted — VelOzity and the forwarder are told; the forwarder gets a link to cost it
     quoted      VelOzity has put a price on it (the client sees the price, never the cost)
     confirmed   VelOzity confirmed it — the plan rows are written for its week, so Receiving
                 pre-populates (the forwarder records what was collected there, as today) and
                 Products / Transit Movements see the lines
     cancelled

   Three rules, enforced in code:
     · every read and write filters on client_id; the partner (forwarder) reaches only the token page
     · the plan is written once, at confirmation, and never moves with reality
     · cost, margin and partner names are stripped by forClient() before anything reaches a client org

   Mount: app.use('/bookings', require('./booking_routes')({ express, db, authenticateRequest, requireRole,
            curClient, tenancyResolve, auditLog, writeOpLimiter, parseEmailList, sendViaResend, escHtml, log }));
   Environment (all optional): BOOKING_INTERNAL_EMAIL_TO, BOOKING_PARTNER_EMAIL_TO (falls back to
   AIR_QUOTE_PARTNER_EMAIL_TO), EXCEPTION_EMAIL_FROM (the sender), PUBLIC_API_URL, PUBLIC_APP_URL. */
'use strict';

const crypto = require('crypto');

module.exports = function mountBookings(deps) {
  const { express, db, authenticateRequest, requireRole, curClient, tenancyResolve, auditLog, writeOpLimiter, parseEmailList, sendViaResend, escHtml, log, rulesFor, mailFor, clientRules, getAnthropic, consignments, products: PRODUCTS_STATUS, r2 } = deps;
  let DOCS = null;   // booking_documents internals, bound once the router below is built
  const router = express.Router();
  const esc = escHtml || ((s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c])));
  const str = (v) => (v === null || v === undefined) ? '' : String(v).trim();
  const hsClean = (h) => { const d = str(h).replace(/[^0-9]/g, ''); return d.length >= 4 && d.length <= 10 ? d : null; };
  const num = (v) => { if (v === '' || v == null) return null; const n = Number(v); return Number.isFinite(n) ? n : null; };
  const id = (p) => p + '_' + crypto.randomBytes(9).toString('hex');
  const now = () => new Date().toISOString();
  const mondayOf = (ymd) => { const d = new Date(String(ymd) + 'T00:00:00Z'); if (isNaN(d.getTime())) return null; d.setUTCDate(d.getUTCDate() - ((d.getUTCDay() + 6) % 7)); return d.toISOString().slice(0, 10); };
  const isYmd = (s) => /^\d{4}-\d{2}-\d{2}$/.test(String(s || ''));

  db.exec(`
    CREATE TABLE IF NOT EXISTS client_address (
      id TEXT PRIMARY KEY, client_id TEXT NOT NULL, kind TEXT NOT NULL DEFAULT 'pickup',   -- pickup | delivery | both
      name TEXT NOT NULL, company TEXT, line1 TEXT, line2 TEXT, city TEXT, state TEXT, postcode TEXT, country TEXT,
      contact_name TEXT, contact_phone TEXT, contact_email TEXT, hours_note TEXT, lat REAL, lng REAL,
      active INTEGER NOT NULL DEFAULT 1, created_by TEXT, created_at TEXT NOT NULL DEFAULT (datetime('now')), updated_at TEXT
    );
    CREATE INDEX IF NOT EXISTS ix_client_address ON client_address(client_id, active, kind);

    CREATE TABLE IF NOT EXISTS booking (
      id TEXT PRIMARY KEY, client_id TEXT NOT NULL, ref TEXT NOT NULL,
      status TEXT NOT NULL DEFAULT 'draft',          -- draft | requested | quoted | confirmed | cancelled
      mode TEXT NOT NULL DEFAULT 'Sea',              -- Sea | Air
      load_type TEXT,                                -- FCL | LCL (sea only)
      equipment TEXT,                                -- JSON [{size_ft:'40HQ',qty:2}] for FCL
      goods_ready_date TEXT, need_by_date TEXT, week_start TEXT,
      origin_port TEXT, origin_port_name TEXT, dest_port TEXT, dest_port_name TEXT,
      delivery_address_id TEXT, delivery_json TEXT, delivery_date TEXT,
      notes TEXT,
      cartons INTEGER, weight_kg REAL, cbm REAL, units INTEGER,
      -- the client sees these
      price_amount REAL, price_currency TEXT NOT NULL DEFAULT 'USD', price_note TEXT, quoted_at TEXT, quoted_by TEXT,
      -- internal only: forClient() strips every one of these
      cost_amount REAL, cost_currency TEXT, cost_note TEXT, partner_name TEXT, costed_at TEXT, partner_transit_days INTEGER, partner_pickup_note TEXT,
      created_by TEXT, created_at TEXT NOT NULL DEFAULT (datetime('now')), updated_at TEXT,
      requested_at TEXT, confirmed_at TEXT, confirmed_by TEXT, cancelled_at TEXT, cancelled_reason TEXT
    );
    CREATE INDEX IF NOT EXISTS ix_booking_client ON booking(client_id, status, week_start);
    CREATE UNIQUE INDEX IF NOT EXISTS ux_booking_ref ON booking(client_id, ref);

    CREATE TABLE IF NOT EXISTS booking_pickup (
      id TEXT PRIMARY KEY, booking_id TEXT NOT NULL, client_id TEXT NOT NULL, seq INTEGER NOT NULL DEFAULT 1,
      address_id TEXT, address_json TEXT NOT NULL, ready_date TEXT, ready_note TEXT,
      cartons INTEGER, weight_kg REAL, cbm REAL, picked_up_at TEXT, picked_up_note TEXT
    );
    CREATE INDEX IF NOT EXISTS ix_booking_pickup ON booking_pickup(client_id, booking_id);

    CREATE TABLE IF NOT EXISTS booking_line (
      id TEXT PRIMARY KEY, booking_id TEXT NOT NULL, client_id TEXT NOT NULL, pickup_id TEXT, seq INTEGER NOT NULL DEFAULT 1,
      po_number TEXT, sku_code TEXT, description TEXT, product_type TEXT, brand TEXT, style TEXT,
      units INTEGER, cartons INTEGER, weight_kg REAL, cbm REAL, length_cm REAL, width_cm REAL, height_cm REAL
    );
    CREATE INDEX IF NOT EXISTS ix_booking_line ON booking_line(client_id, booking_id);

    CREATE TABLE IF NOT EXISTS booking_token (
      token TEXT PRIMARY KEY, booking_id TEXT NOT NULL, client_id TEXT NOT NULL, purpose TEXT NOT NULL,
      expires_at TEXT NOT NULL, used_at TEXT, created_at TEXT NOT NULL DEFAULT (datetime('now'))
    );
    CREATE TABLE IF NOT EXISTS booking_event (
      id TEXT PRIMARY KEY, booking_id TEXT NOT NULL, client_id TEXT NOT NULL, at TEXT NOT NULL,
      by_user TEXT, by_role TEXT, from_status TEXT, to_status TEXT, detail TEXT
    );
    CREATE INDEX IF NOT EXISTS ix_booking_event ON booking_event(client_id, booking_id, at);
  `);

  try { db.exec(`ALTER TABLE client_address ADD COLUMN precision TEXT`); } catch (_) {}   // rooftop | street | city | area | given (dragged on the canvas)
  try { db.exec(`ALTER TABLE booking ADD COLUMN split_from TEXT`); } catch (_) {}
  try { db.exec(`ALTER TABLE booking ADD COLUMN revised_at TEXT`); } catch (_) {}
  try { db.exec(`ALTER TABLE booking ADD COLUMN goods_value_usd REAL`); } catch (_) {}   // the client's purchase price of the goods, typed by Finance for the import GST line
  try { db.exec(`ALTER TABLE booking ADD COLUMN client_ref TEXT`); db.exec(`CREATE INDEX IF NOT EXISTS idx_booking_client_ref ON booking(client_id, client_ref)`); } catch (_) {}   // the client's own reference (public API)
  for (const c of ['released_at TEXT', 'released_by TEXT', 'accepted_at TEXT', 'accepted_by TEXT', 'accepted_role TEXT', 'cost_legs TEXT', 'price_lines TEXT']) { try { db.exec(`ALTER TABLE booking ADD COLUMN ${c}`); } catch (_) {} }
  // customs on the line: HS code and unit purchase price, so duty and GST are checked before a price goes out (the catalogue fills in what the line leaves blank)
  for (const c of ['hs_code TEXT', 'unit_value REAL', 'value_currency TEXT']) { try { db.exec(`ALTER TABLE booking_line ADD COLUMN ${c}`); } catch (_) {} }
  try { db.exec(`ALTER TABLE booking ADD COLUMN release_note TEXT`); } catch (_) {}
  try { db.exec(`ALTER TABLE booking ADD COLUMN options_wanted INTEGER NOT NULL DEFAULT 0`); } catch (_) {}
  // delivery, scheduled: the date and window the client is told, by whom, confirmed by the client, told on the morning
  for (const c of ['delivery_scheduled_date TEXT', 'delivery_window TEXT', 'delivery_scheduled_note TEXT', 'delivery_scheduled_at TEXT', 'delivery_scheduled_by TEXT', 'delivery_confirmed_at TEXT', 'delivery_change_request TEXT', 'delivery_today_sent_at TEXT', 'delivery_reschedules INTEGER NOT NULL DEFAULT 0']) { try { db.exec(`ALTER TABLE booking ADD COLUMN ${c}`); } catch (_) {} }   // the client has a ready date only: quote air / sea direct / sea economy
  for (const c of ['release_count INTEGER NOT NULL DEFAULT 0', 'prev_price_amount REAL', 'prev_price_lines TEXT', 'reopened_at TEXT', 'reopened_by TEXT', 'reopen_reason TEXT']) { try { db.exec(`ALTER TABLE booking ADD COLUMN ${c}`); } catch (_) {} }   // revisions: what the client last saw, for the "revised" mail   // what the client reads with the price: validity, GST at clearance, DG — written at release            // last freight-changing edit after submission; cleared when re-priced            // the ref this booking was split from (sea/air, or a second delivery)

  // ── ports: the ones these lanes actually use. UN/LOCODE for sea, IATA for air. ──
  const PORTS = {
    Sea: [['CNYTN', 'Yantian, Shenzhen'], ['CNSZX', 'Shekou, Shenzhen'], ['CNSHA', 'Shanghai'], ['CNNGB', 'Ningbo'], ['CNXMN', 'Xiamen'], ['CNTAO', 'Qingdao'], ['HKHKG', 'Hong Kong'], ['VNSGN', 'Ho Chi Minh City'], ['VNHPH', 'Haiphong'], ['INNSA', 'Nhava Sheva'], ['BDCGP', 'Chittagong'],
      ['AUSYD', 'Sydney'], ['AUMEL', 'Melbourne'], ['AUBNE', 'Brisbane'], ['AUFRE', 'Fremantle'], ['AUADL', 'Adelaide'], ['NZAKL', 'Auckland'], ['USLAX', 'Los Angeles'], ['USLGB', 'Long Beach']],
    Air: [['SZX', 'Shenzhen Bao\'an'], ['CAN', 'Guangzhou Baiyun'], ['HKG', 'Hong Kong'], ['PVG', 'Shanghai Pudong'], ['PEK', 'Beijing Capital'], ['SGN', 'Ho Chi Minh City'], ['HAN', 'Hanoi'], ['DEL', 'Delhi'], ['DAC', 'Dhaka'],
      ['SYD', 'Sydney'], ['MEL', 'Melbourne'], ['BNE', 'Brisbane'], ['PER', 'Perth'], ['ADL', 'Adelaide'], ['AKL', 'Auckland'], ['LAX', 'Los Angeles'], ['DFW', 'Dallas Fort Worth']],
  };
  // Where the ports are, for the canvas. Lon/lat.
  const PORT_LL = { CNYTN: [114.27, 22.57], CNSZX: [113.88, 22.48], CNSHA: [121.8, 31.2], CNNGB: [121.84, 29.93], CNXMN: [118.07, 24.48], CNTAO: [120.3, 36.07], HKHKG: [114.17, 22.3], VNSGN: [106.7, 10.77], VNHPH: [106.7, 20.85], INNSA: [72.95, 18.95], BDCGP: [91.8, 22.3],
    AUSYD: [151.21, -33.97], AUMEL: [144.92, -37.84], AUBNE: [153.17, -27.38], AUFRE: [115.75, -32.05], AUADL: [138.5, -34.8], NZAKL: [174.78, -36.84], USLAX: [-118.27, 33.74], USLGB: [-118.21, 33.75],
    SZX: [113.81, 22.64], CAN: [113.3, 23.39], HKG: [113.92, 22.31], PVG: [121.8, 31.14], PEK: [116.6, 40.08], SGN: [106.65, 10.82], HAN: [105.8, 21.22], DEL: [77.1, 28.56], DAC: [90.4, 23.84],
    SYD: [151.18, -33.94], MEL: [144.84, -37.67], BNE: [153.12, -27.38], PER: [115.97, -31.94], ADL: [138.53, -34.95], AKL: [174.79, -37.0], LAX: [-118.41, 33.94], DFW: [-97.04, 32.9] };

  // ── lanes: how long a port pair typically takes, so the dates on a booking are the lane's, not a flat guess ──
  // Seeded from the corridors VelOzity runs (port-to-port days, door legs added by datedPlan); every row is
  // editable by VelOzity staff and a hand-set row survives re-seeding. A pair with no row falls back to the
  // consignment rules' default, and says so (transit_source).
  const REGION = { CN: ['CNYTN', 'CNSZX', 'CNSHA', 'CNNGB', 'CNXMN', 'CNTAO', 'HKHKG', 'SZX', 'CAN', 'HKG', 'PVG', 'PEK'], VN: ['VNSGN', 'VNHPH', 'SGN', 'HAN'], IN: ['INNSA', 'DEL'], BD: ['BDCGP', 'DAC'],
    AUE: ['AUSYD', 'AUMEL', 'AUBNE', 'AUADL', 'SYD', 'MEL', 'BNE', 'ADL'], AUW: ['AUFRE', 'PER'], NZ: ['NZAKL', 'AKL'], US: ['USLAX', 'USLGB', 'LAX', 'DFW'] };
  const regionOf = (code) => Object.keys(REGION).find(k => REGION[k].includes(code)) || null;
  // [sea days, air days] by region pair; port-to-port
  const LANE_DAYS = { 'CN>AUE': [16, 2], 'CN>AUW': [14, 2], 'CN>NZ': [18, 2], 'CN>US': [16, 2], 'VN>AUE': [18, 2], 'VN>AUW': [16, 2], 'VN>NZ': [20, 2], 'VN>US': [20, 2],
    'IN>AUE': [22, 3], 'IN>AUW': [18, 3], 'IN>NZ': [25, 3], 'IN>US': [30, 3], 'BD>AUE': [26, 3], 'BD>AUW': [22, 3], 'BD>NZ': [28, 3], 'BD>US': [32, 3],
    'US>AUE': [21, 2], 'US>AUW': [28, 2], 'US>NZ': [18, 2], 'US>CN': [18, 2], 'AUE>US': [20, 2], 'AUE>NZ': [5, 1], 'AUE>CN': [18, 2], 'AUW>AUE': [8, 1], 'AUE>AUW': [8, 1], 'NZ>AUE': [5, 1] };
  db.exec(`CREATE TABLE IF NOT EXISTS booking_lane (origin_port TEXT NOT NULL, dest_port TEXT NOT NULL, mode TEXT NOT NULL, transit_days INTEGER NOT NULL, source TEXT NOT NULL DEFAULT 'seed', updated_by TEXT, updated_at TEXT NOT NULL DEFAULT (datetime('now')), PRIMARY KEY (origin_port, dest_port, mode))`);
  (function seedLanes() {
    const ins = db.prepare(`INSERT OR IGNORE INTO booking_lane (origin_port, dest_port, mode, transit_days, source) VALUES (?,?,?,?,'seed')`);
    const tx = db.transaction(() => { for (const mode of ['Sea', 'Air']) for (const [o] of PORTS[mode]) for (const [d] of PORTS[mode]) { if (o === d) continue; const k = regionOf(o) + '>' + regionOf(d); const days = LANE_DAYS[k]; if (days) ins.run(o, d, mode, days[mode === 'Sea' ? 0 : 1]); } });
    try { tx(); } catch (e) { (log || console).warn('[bookings] lane seed:', e.message); }
  })();
  // transit for a pair: the stored lane, else the region pair, else nothing (the caller falls back and says so)
  function laneDays(o, d, mode) {
    if (!o || !d) return null;
    const row = db.prepare('SELECT transit_days, source FROM booking_lane WHERE origin_port = ? AND dest_port = ? AND mode = ?').get(o, d, mode);
    if (row) return { days: row.transit_days, source: row.source === 'manual' ? 'lane, set by VelOzity' : 'lane' };
    const k = regionOf(o) + '>' + regionOf(d); const days = LANE_DAYS[k]; return days ? { days: days[mode === 'Sea' ? 0 : 1], source: 'lane' } : null;
  }
  // the other mode's port for the same place, so "air would land on the 24th" can be worked out from a sea booking
  const SISTER = { CNYTN: 'SZX', CNSZX: 'SZX', CNSHA: 'PVG', CNNGB: 'PVG', CNXMN: 'SZX', CNTAO: 'PEK', HKHKG: 'HKG', VNSGN: 'SGN', VNHPH: 'HAN', INNSA: 'DEL', BDCGP: 'DAC', AUSYD: 'SYD', AUMEL: 'MEL', AUBNE: 'BNE', AUFRE: 'PER', AUADL: 'ADL', NZAKL: 'AKL', USLAX: 'LAX', USLGB: 'LAX' };
  for (const [sea, airc] of Object.entries(SISTER)) if (!SISTER[airc]) SISTER[airc] = sea;
  // City centroids, so an address with no key and no geocode still lands on the map at city level.
  const CITY_LL = { dongguan: [113.75, 23.02], shenzhen: [114.06, 22.54], guangzhou: [113.26, 23.13], foshan: [113.12, 23.02], huizhou: [114.42, 23.11], zhongshan: [113.39, 22.52], zhuhai: [113.58, 22.27], 'hong kong': [114.17, 22.3], xiamen: [118.09, 24.48], quanzhou: [118.59, 24.87], fuzhou: [119.3, 26.07], ningbo: [121.55, 29.87], shanghai: [121.47, 31.23], hangzhou: [120.15, 30.27], suzhou: [120.58, 31.3], qingdao: [120.38, 36.07], yiwu: [120.08, 29.31], wenzhou: [120.7, 28.0], nanjing: [118.8, 32.06], tianjin: [117.2, 39.13], beijing: [116.4, 39.9], 'ho chi minh': [106.7, 10.78], hanoi: [105.85, 21.03], haiphong: [106.68, 20.86], dhaka: [90.41, 23.81], chittagong: [91.8, 22.35], delhi: [77.21, 28.61], mumbai: [72.88, 19.08], tiruppur: [77.34, 11.11], bangalore: [77.59, 12.97],
    sydney: [151.21, -33.87], 'eastern creek': [150.86, -33.8], erskine: [150.8, -33.81], parramatta: [151.0, -33.82], 'port botany': [151.22, -33.97], melbourne: [144.96, -37.81], truganina: [144.75, -37.82], laverton: [144.77, -37.86], dandenong: [145.21, -37.99], brisbane: [153.03, -27.47], perth: [115.86, -31.95], adelaide: [138.6, -34.93], auckland: [174.76, -36.85], 'los angeles': [-118.24, 34.05], dallas: [-96.8, 32.78], houston: [-95.37, 29.76] };
  function cityGuess(a) { const hay = [a.city, a.state, a.line1, a.line2, a.name].map(str).join(' ').toLowerCase(); for (const [k, ll] of Object.entries(CITY_LL)) if (hay.includes(k)) return { lat: ll[1], lng: ll[0], precision: 'city' }; return null; }
  // Google Geocoding, server-side only (GOOGLE_MAPS_SERVER_KEY). Nothing in the browser ever sees the key.
  async function geocode(a) {
    const key = process.env.GOOGLE_MAPS_SERVER_KEY; const text = [a.name, a.company, a.line1, a.line2, a.city, a.state, a.postcode, a.country].map(str).filter(Boolean).join(', ');
    if (!key || !text) return null;
    try {
      const cc = { china: 'cn', australia: 'au', vietnam: 'vn', bangladesh: 'bd', india: 'in', 'hong kong': 'hk', 'new zealand': 'nz', 'united states': 'us', usa: 'us' }[str(a.country).toLowerCase()];
      const u = `https://maps.googleapis.com/maps/api/geocode/json?address=${encodeURIComponent(text)}${cc ? '&region=' + cc : ''}&key=${encodeURIComponent(key)}`;
      const ac = new AbortController(); const tm = setTimeout(() => ac.abort(), 6000);
      const r = await fetch(u, { signal: ac.signal }); clearTimeout(tm); const j = await r.json();
      const hit = j && j.results && j.results[0]; if (!hit || !hit.geometry) return null;
      const lt = hit.geometry.location_type; return { lat: hit.geometry.location.lat, lng: hit.geometry.location.lng, precision: lt === 'ROOFTOP' ? 'rooftop' : lt === 'RANGE_INTERPOLATED' ? 'street' : /locality|postal/.test((hit.types || []).join(',')) ? 'city' : 'area', formatted: hit.formatted_address || null };
    } catch (e) { (log || console).warn('[bookings] geocode failed:', e.message); return null; }
  }
  async function locate(a) { if (num(a.lat) != null && num(a.lng) != null) return { lat: num(a.lat), lng: num(a.lng), precision: str(a.precision) || 'given' }; return (await geocode(a)) || cityGuess(a); }
  const portName = (mode, code) => { const p = (PORTS[mode] || []).find(x => x[0] === code); return p ? p[1] : null; };
  const PRODUCT_TYPES = ['dress', 'top', 'knit', 'outerwear', 'bottoms', 'shoes', 'bag', 'accessory', 'swim', 'active', 'other'];
  const TYPE_LABEL = { dress: 'Dresses', top: 'Tops', knit: 'Knitwear', outerwear: 'Outerwear', bottoms: 'Bottoms', shoes: 'Shoes', bag: 'Bags', accessory: 'Accessories', swim: 'Swim', active: 'Active', other: 'Other' };

  // ── guards ──
  function orgType(req) { try { const t = tenancyResolve(req.auth && req.auth.orgId, req.auth && req.auth.orgRole); return t ? t.org_type : null; } catch (_) { return null; } }
  function requireBookings(req, res, next) {
    const client = curClient();
    const on = db.prepare(`SELECT 1 x FROM client_capability WHERE client_id = ? AND capability = 'bookings' AND enabled = 1`).get(client);
    if (!on) return res.status(404).json({ error: 'not_found', message: 'Bookings are not switched on for this client.' });
    const ot = orgType(req); if (ot !== 'internal' && ot !== 'client') return res.status(403).json({ error: 'not_available' });
    req.bookingsInternal = ot === 'internal';
    next();
  }
  const requireInternal = (req, res, next) => req.bookingsInternal ? next() : res.status(403).json({ error: 'internal_only' });
  const who = (req) => ({ user: (req.auth && req.auth.userId) || null, role: req.bookingsInternal ? 'internal' : 'client' });

  // ── shape ──
  const J = (s, f) => { try { const v = JSON.parse(s); return v == null ? f : v; } catch (_) { return f; } };
  const INTERNAL_ONLY = ['cost_amount', 'cost_currency', 'cost_note', 'partner_name', 'costed_at', 'partner_transit_days', 'partner_pickup_note', 'cost_legs', 'cost_legs_list', 'prev_price_lines', 'reopened_by', 'delivery_scheduled_by', 'delivery_today_sent_at'];
  // ── the partner's cost, leg by leg ──
  // Five legs every door-to-door move has; the partner can add lines (origin fumigation, a detention
  // day) and they carry through. Main carriage days are the port-to-port transit the dates use.
  const COST_LEGS = [['pickup', 'Pickup / milk run', 'collect at the factories, deliver to the port'], ['origin', 'Origin port & handling', 'terminal, documentation, export clearance'], ['carriage', 'Main carriage', 'port to port'], ['destination', 'Destination clearing & port', 'import clearance, terminal, quarantine'], ['lastmile', 'Last mile', 'port to the delivery address']];
  const LEG_LABEL = Object.fromEntries(COST_LEGS.map(l => [l[0], l[1]]));
  function readLegs(src) {
    // src: array of {key,label,amount,days,note} or the flat form fields leg_<key>_amount / leg_<key>_days / extra_label_n / extra_amount_n
    let legs = [];
    if (Array.isArray(src)) legs = src.map((l, i) => ({ key: str(l.key) || 'extra' + i, label: str(l.label) || LEG_LABEL[str(l.key)] || 'Other', amount: num(l.amount), days: num(l.days), note: str(l.note).slice(0, 300) || null }));
    else if (src && typeof src === 'object') {
      for (const [k, label] of COST_LEGS) legs.push({ key: k, label, amount: num(src['leg_' + k + '_amount']), days: num(src['leg_' + k + '_days']), note: str(src['leg_' + k + '_note']).slice(0, 300) || null });
      for (let i = 0; i < 10; i++) { const lb = str(src['extra_label_' + i]), am = num(src['extra_amount_' + i]); if (lb || am != null) legs.push({ key: 'extra' + i, label: lb || 'Other', amount: am, days: num(src['extra_days_' + i]), note: null }); }
    }
    legs = legs.map(l => ({ ...l, amount: l.amount != null && l.amount >= 0 ? Math.round(l.amount * 100) / 100 : null }));
    const total = legs.reduce((a, l) => a + (l.amount || 0), 0); const carriage = legs.find(l => l.key === 'carriage');
    return { legs, total: Math.round(total * 100) / 100, transit_days: carriage && carriage.days != null ? carriage.days : null, any: legs.some(l => l.amount != null) };
  }
  const parseLegs = (b) => { try { return b && b.cost_legs ? JSON.parse(b.cost_legs) : []; } catch (_) { return []; } };
  // ── what the client sees: three lines ──
  // Freight & handling (the containers), Duty & taxes (an estimate at booking, at cost on clearance — no margin),
  // and everything else (pickup, clearance, delivery). The total is the price; the lines explain it.
  const PRICE_LINES = [['freight', 'Freight & handling'], ['duty', 'Duty & taxes'], ['other', 'Pickup, clearance & delivery']];
  function readPriceLines(x, total) {
    const lines = {}; let any = false; for (const [k] of PRICE_LINES) { const v = num(x['price_' + k]); if (v != null) { lines[k] = Math.round(v * 100) / 100; any = true; } }
    if (!any) return null; const sum = Object.values(lines).reduce((a, v) => a + v, 0);
    if (total != null && Math.abs(sum - total) > 0.5) return { error: `The three lines add to ${sum.toLocaleString()}, the price is ${Number(total).toLocaleString()}.` };
    return { lines: PRICE_LINES.map(([k, label]) => ({ key: k, label, amount: lines[k] != null ? lines[k] : 0, note: k === 'duty' ? 'estimate — charged at cost on clearance' : null })) };
  }
  const parsePriceLines = (b) => { try { return b && b.price_lines ? JSON.parse(b.price_lines) : null; } catch (_) { return null; } };
  // options: several partner quotes per booking, priced one by one, released together, one accepted (booking_options.js)
  const OPTS = require('./booking_options')({ db, log, getAnthropic, RULE: (c) => RULE(c), now, id, num, str, J, datedPlan: (b) => datedPlan(b), dayDiff: (a, c) => dayDiff(a, c) });

  function load(client, bid) {
    const b = db.prepare('SELECT * FROM booking WHERE client_id = ? AND id = ?').get(client, bid); if (!b) return null;
    b.equipment = J(b.equipment, []); b.delivery = J(b.delivery_json, null); delete b.delivery_json;
    b.pickups = db.prepare('SELECT * FROM booking_pickup WHERE client_id = ? AND booking_id = ? ORDER BY seq').all(client, bid).map(p => ({ ...p, address: J(p.address_json, null), address_json: undefined }));
    b.lines = db.prepare('SELECT * FROM booking_line WHERE client_id = ? AND booking_id = ? ORDER BY seq').all(client, bid);
    b.events = db.prepare('SELECT at, by_role, from_status, to_status, detail FROM booking_event WHERE client_id = ? AND booking_id = ? ORDER BY at').all(client, bid);
    b.cost_legs_list = parseLegs(b); b.price_lines_list = parsePriceLines(b);
    try { b.documents = DOCS ? DOCS.summary(client, bid) : null; } catch (_) { b.documents = null; }
    try { b.charges = db.prepare('SELECT * FROM booking_charge WHERE client_id = ? AND booking_id = ? ORDER BY created_at').all(client, bid); } catch (_) { b.charges = []; }
    try { b.invoices = db.prepare("SELECT id, ref_number, type, total, currency, invoice_date, due_date, status, sent_at FROM fin_invoices WHERE booking_id = ? AND client_id = ? ORDER BY created_at").all(bid, client).map(i => { let pt = 0; try { pt = db.prepare('SELECT COALESCE(SUM(total), 0) t FROM fin_invoice_lines WHERE invoice_id = ? AND pass_through = 1').get(i.id).t; } catch (_) {} return { ...i, kind: i.type === 'GST' ? 'gst_advice' : 'invoice', pass_through_total: Math.round(pt * 100) / 100, services_total: Math.round(((Number(i.total) || 0) - pt) * 100) / 100 }; }); } catch (_) { b.invoices = []; }
    try { const opts = OPTS.list(client, bid); b.options = OPTS.forInternal(b, opts); b.options_client = OPTS.forClient(b, opts); b.recommendation = OPTS.recommendationFor(b, opts); } catch (e) { (log || console).warn('[bookings] options', e.message); b.options = []; b.options_client = []; b.recommendation = null; }
    return b;
  }
  function forClient(b, internal) { if (internal || !b) return b; const o = { ...b }; for (const k of INTERNAL_ONLY) delete o[k];
    if (Array.isArray(o.invoices)) o.invoices = o.invoices.filter(i => i.status !== 'draft');   // a draft is VelOzity's until it is sent
    // options: only released ones, without cost; the internal note never leaves
    o.options = o.options_client || []; delete o.options_client; delete o.pulse_note_internal; delete o.pulse_option_id; if (o.status !== 'released' && o.status !== 'confirmed') { o.options = []; o.recommendation = null; }
    // A price exists for VelOzity from the moment it is set; the client sees it only once it is released to them.
    if (o.status === 'quoted') { o.status = 'requested'; o.price_amount = null; o.price_note = null; o.quoted_at = null; o.quoted_by = null; } if (!['released', 'confirmed'].includes(o.status)) o.release_note = null; o.charges = (o.charges || []).filter(c => ['sent', 'acknowledged'].includes(c.status)).map(c => CHARGES.forClient({ ...c, label: CHARGES.label(c.category), explain: (CHARGES.CATEGORIES[c.category] || CHARGES.CATEGORIES.other)[1] })); o.invoices = (o.invoices || []).filter(i => i.status !== 'draft').map(i => ({ ref_number: i.ref_number, kind: i.kind, total: i.total, services_total: i.services_total, pass_through_total: i.pass_through_total, currency: i.currency || 'USD', invoice_date: i.invoice_date, due_date: i.due_date, status: i.status })); o.events = (o.events || []).filter(e => !['partner', 'internal-cost', 'internal-price', 'system'].includes(e.by_role)); return o; }
  const SPINE = deps.spine || null;
  function event(client, bid, w, from, to, detail) { db.prepare('INSERT INTO booking_event (id, booking_id, client_id, at, by_user, by_role, from_status, to_status, detail) VALUES (?,?,?,?,?,?,?,?,?)').run(id('bke'), bid, client, now(), w.user, w.role, from, to, detail || null);
    try {   // spine: every booking status change and every noted step (delivery scheduled / confirmed / change requested …)
      if (SPINE) { const kind = from !== to ? `booking.${String(to || '').replace(/[^a-z_]/gi, '_').toLowerCase()}` : `booking.note`;
        const src = w && w.role === 'partner' ? 'partner' : (w && w.role === 'client' ? 'client' : (w && (w.user === 'pulse' || w.role === 'pulse') ? 'pulse' : 'person'));
        SPINE.emit(kind, { type: 'booking', id: bid }, { client, source: src, actor: w && w.user || null, payload: { from, to, detail: detail ? String(detail).slice(0, 300) : null } }); }
    } catch (_) {} }
  // Reference: <client code>-<yymm>-<nnn>, e.g. SHB-2612-001. The code is the client's invoice code (Finance → Clients),
  // falling back to the first three letters of the client id. Counted per client and month; the loop guarantees the
  // reference is unused by ANY client, so it is unique across Pinpoint even though the unique index is per client.
  // References issued before client codes (BK-…) are left as they are.
  function refCode(client) {
    let code = null; try { const r = db.prepare('SELECT invoice_code FROM client WHERE id = ?').get(client); code = r && r.invoice_code; } catch (e) {}
    code = String(code || String(client || '').replace(/[^A-Za-z]/g, '').slice(0, 3) || 'BK').toUpperCase().replace(/[^A-Z]/g, '');
    return code || 'BK';
  }
  function nextRef(client) {
    const d = new Date(); const ym = String(d.getUTCFullYear()).slice(2) + String(d.getUTCMonth() + 1).padStart(2, '0');
    const code = refCode(client);
    let n = db.prepare(`SELECT COUNT(*) n FROM booking WHERE client_id = ? AND ref LIKE ?`).get(client, `${code}-${ym}-%`).n;
    const used = db.prepare('SELECT 1 x FROM booking WHERE ref = ?');
    for (let i = 0; i < 10000; i++) { const ref = `${code}-${ym}-${String(n + 1).padStart(3, '0')}`; if (!used.get(ref)) return ref; n++; }
    throw new Error('could not allocate a booking reference');
  }

  // ── validation of the client's ask ──
  function readBody(b, client) {
    const out = {}; const errs = [];
    out.mode = b.mode === 'Air' ? 'Air' : 'Sea';
    out.load_type = out.mode === 'Sea' ? (b.load_type === 'LCL' ? 'LCL' : 'FCL') : null;
    out.equipment = out.load_type === 'FCL' && Array.isArray(b.equipment) ? b.equipment.map(e => ({ size_ft: str(e.size_ft) || '40HQ', qty: Math.max(1, Math.round(num(e.qty) || 1)) })).filter(e => e.qty > 0) : [];
    out.need_by_date = isYmd(b.need_by_date) ? b.need_by_date : null;
    out.options_wanted = b.options_wanted === true || b.options_wanted === 1 || b.options_wanted === '1' || b.options_wanted === 'true' ? 1 : 0;
    out.delivery_date = isYmd(b.delivery_date) ? b.delivery_date : null;
    out.origin_port = str(b.origin_port).toUpperCase() || null; out.origin_port_name = out.origin_port ? (portName(out.mode, out.origin_port) || str(b.origin_port_name) || null) : null;
    out.dest_port = str(b.dest_port).toUpperCase() || null; out.dest_port_name = out.dest_port ? (portName(out.mode, out.dest_port) || str(b.dest_port_name) || null) : null;
    out.notes = str(b.notes).slice(0, 4000) || null;
    // delivery: an address-book id, or an address typed in
    let delivery = null;
    if (str(b.delivery_address_id)) { const a = db.prepare('SELECT * FROM client_address WHERE client_id = ? AND id = ?').get(client, str(b.delivery_address_id)); if (a) delivery = addrSnapshot(a); else errs.push('delivery address not found'); }
    else if (b.delivery && typeof b.delivery === 'object' && str(b.delivery.name)) delivery = addrSnapshot(b.delivery);
    out.delivery_address_id = delivery && delivery.id || null; out.delivery_json = delivery ? JSON.stringify(delivery) : null;
    // pickups — ids are issued here, every save (the rows are rewritten), and the form's own ids
    // are only used to tie lines to pickups within this request
    const pidMap = {};
    out.pickups = (Array.isArray(b.pickups) ? b.pickups : []).map((p, i) => {
      let a = null; if (str(p.address_id)) { const row = db.prepare('SELECT * FROM client_address WHERE client_id = ? AND id = ?').get(client, str(p.address_id)); if (row) a = addrSnapshot(row); } if (!a && p.address && typeof p.address === 'object' && str(p.address.name)) a = addrSnapshot(p.address);
      if (!a) errs.push(`pickup ${i + 1}: address missing`);
      const nid = id('bkp'); if (str(p.id)) pidMap[str(p.id)] = nid;
      return { id: nid, seq: i + 1, address_id: a && a.id || null, address: a, ready_date: isYmd(p.ready_date) ? p.ready_date : null, ready_note: str(p.ready_note) || null, cartons: num(p.cartons), weight_kg: num(p.weight_kg), cbm: num(p.cbm) };
    });
    // lines
    out.lines = (Array.isArray(b.lines) ? b.lines : []).map((l, i) => ({ id: id('bkl'), seq: i + 1, pickup_id: pidMap[str(l.pickup_id)] || null, po_number: str(l.po_number) || null, sku_code: str(l.sku_code) || null, description: str(l.description) || null,
      product_type: PRODUCT_TYPES.includes(str(l.product_type)) ? str(l.product_type) : 'other', brand: str(l.brand) || null, style: str(l.style) || null, units: Math.max(0, Math.round(num(l.units) || 0)), cartons: num(l.cartons), weight_kg: num(l.weight_kg), cbm: num(l.cbm), hs_code: hsClean(l.hs_code), unit_value: num(l.unit_value) > 0 ? num(l.unit_value) : null, value_currency: /^[A-Z]{3}$/.test(str(l.value_currency).toUpperCase()) ? str(l.value_currency).toUpperCase() : null, length_cm: num(l.length_cm), width_cm: num(l.width_cm), height_cm: num(l.height_cm) }))
      .filter(l => l.po_number || l.sku_code || l.description || l.units);
    // a line's pickup must be one of this booking's pickups
    const pids = new Set(out.pickups.map(p => p.id)); for (const l of out.lines) if (l.pickup_id && !pids.has(l.pickup_id)) l.pickup_id = null;
    // totals: lines first, pickups as the fallback
    const sum = (arr, f) => arr.reduce((a, x) => a + (f(x) || 0), 0);
    out.units = sum(out.lines, l => l.units) || null;
    out.cartons = sum(out.lines, l => l.cartons) || sum(out.pickups, p => p.cartons) || null;
    out.weight_kg = sum(out.lines, l => l.weight_kg) || sum(out.pickups, p => p.weight_kg) || null;
    out.cbm = sum(out.lines, l => l.cbm) || sum(out.lines, l => l.length_cm && l.width_cm && l.height_cm && l.cartons ? l.length_cm * l.width_cm * l.height_cm / 1e6 * l.cartons : 0) || sum(out.pickups, p => p.cbm) || null;
    const ready = out.pickups.map(p => p.ready_date).filter(Boolean).sort();
    out.goods_ready_date = ready[0] || (isYmd(b.goods_ready_date) ? b.goods_ready_date : null);
    out.week_start = out.goods_ready_date ? mondayOf(out.goods_ready_date) : null;
    return { out, errs };
  }
  function addrSnapshot(a) { return { id: a.id || null, name: str(a.name), company: str(a.company) || null, line1: str(a.line1) || null, line2: str(a.line2) || null, city: str(a.city) || null, state: str(a.state) || null, postcode: str(a.postcode) || null, country: str(a.country) || null, contact_name: str(a.contact_name) || null, contact_phone: str(a.contact_phone) || null, contact_email: str(a.contact_email) || null, hours_note: str(a.hours_note) || null, lat: num(a.lat), lng: num(a.lng) }; }
  const addrLine = (a) => a ? [a.name, a.company && a.company !== a.name ? a.company : null, a.line1, a.line2, [a.city, a.state, a.postcode].filter(Boolean).join(' '), a.country].filter(Boolean).join(', ') : '';
  // what has to be there before a client can submit
  function submitErrors(bk) {
    const e = [];
    if (!bk.pickups.length) e.push('at least one pickup'); if (bk.pickups.some(p => !p.ready_date)) e.push('a goods-ready date on every pickup');
    if (!bk.delivery) e.push('a delivery address'); if (!bk.lines.length) e.push('at least one line (PO, SKU or description with units)');
    if (bk.mode === 'Sea' && bk.load_type === 'FCL' && !bk.equipment.length) e.push('container size and quantity');
    return e;
  }

  function writeBooking(client, bid, o) {
    db.prepare(`UPDATE booking SET mode=@mode, load_type=@load_type, equipment=@equipment, goods_ready_date=@goods_ready_date, need_by_date=@need_by_date, week_start=@week_start,
      origin_port=@origin_port, origin_port_name=@origin_port_name, dest_port=@dest_port, dest_port_name=@dest_port_name, delivery_address_id=@delivery_address_id, delivery_json=@delivery_json, delivery_date=@delivery_date,
      notes=@notes, cartons=@cartons, weight_kg=@weight_kg, cbm=@cbm, units=@units, options_wanted=@options_wanted, updated_at=@now WHERE client_id=@client AND id=@id`)
      .run({ ...o, equipment: JSON.stringify(o.equipment), now: now(), client, id: bid });
    db.prepare('DELETE FROM booking_pickup WHERE client_id = ? AND booking_id = ?').run(client, bid);
    db.prepare('DELETE FROM booking_line WHERE client_id = ? AND booking_id = ?').run(client, bid);
    const ip = db.prepare('INSERT INTO booking_pickup (id, booking_id, client_id, seq, address_id, address_json, ready_date, ready_note, cartons, weight_kg, cbm) VALUES (?,?,?,?,?,?,?,?,?,?,?)');
    for (const p of o.pickups) ip.run(p.id, bid, client, p.seq, p.address_id, JSON.stringify(p.address), p.ready_date, p.ready_note, p.cartons, p.weight_kg, p.cbm);
    const il = db.prepare('INSERT INTO booking_line (id, booking_id, client_id, pickup_id, seq, po_number, sku_code, description, product_type, brand, style, units, cartons, weight_kg, cbm, length_cm, width_cm, height_cm, hs_code, unit_value, value_currency) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)');
    try { const byPid = Object.fromEntries(o.pickups.map(p => [p.id, p.address])); for (const l of o.lines) PRODUCTS.learn(client, { ...l, currency: l.value_currency }, byPid[l.pickup_id] || o.pickups[0] && o.pickups[0].address, { source: 'booking' }); } catch (_) {}
    for (const l of o.lines) il.run(l.id, bid, client, l.pickup_id, l.seq, l.po_number, l.sku_code, l.description, l.product_type, l.brand, l.style, l.units, l.cartons, l.weight_kg, l.cbm, l.length_cm, l.width_cm, l.height_cm, l.hs_code, l.unit_value, l.value_currency);
  }

  // ── the plan: written once, at confirmation ──
  // One plan row per line, in the shape the weekly upload produces, so Receiving, Products and the
  // lane key (supplier || ticket || mode) work unchanged. supplier = the pickup's name, ticket = the
  // booking ref, department = the product type.
  function planRowsFor(b) {
    const byPickup = Object.fromEntries(b.pickups.map(p => [p.id, p]));
    return b.lines.map((l, i) => { const p = (l.pickup_id && byPickup[l.pickup_id]) || b.pickups[0] || {};
      return { po_number: l.po_number || b.ref, sku_code: l.sku_code || `${b.ref}-${String(i + 1).padStart(2, '0')}`, target_qty: l.units || 0, supplier_name: (p.address && (p.address.name || p.address.company)) || 'Pickup', zendesk_ticket: b.ref, freight_type: b.mode === 'Air' ? 'AIR' : 'SEA',
        facility_name: 'VOZ_KY', item_description: l.description || '', brand_name: l.brand || '', department_code: TYPE_LABEL[l.product_type] || 'Other', item_color: '', item_size: '', style: l.style || '', due_date: b.need_by_date || '', booking_id: b.id, booking_ref: b.ref, pickup_ready: p.ready_date || b.goods_ready_date || '' }; });
  }
  function writePlan(client, b) {
    const ws = b.week_start; if (!ws) throw new Error('no week: every pickup needs a goods-ready date');
    const row = db.prepare('SELECT data FROM plans WHERE client_id = ? AND week_start = ?').get(client, ws);
    const existing = row ? J(row.data, []) : [];
    const kept = existing.filter(r => r.booking_id !== b.id); const rows = kept.concat(planRowsFor(b));
    if (row) db.prepare(`UPDATE plans SET data = ?, updated_at = datetime('now') WHERE client_id = ? AND week_start = ?`).run(JSON.stringify(rows), client, ws);
    else db.prepare(`INSERT INTO plans (client_id, week_start, data, updated_at) VALUES (?, ?, ?, datetime('now'))`).run(client, ws, JSON.stringify(rows));
    return rows.length - kept.length;
  }
  function removePlan(client, b) {
    if (!b.week_start) return 0; const row = db.prepare('SELECT data FROM plans WHERE client_id = ? AND week_start = ?').get(client, b.week_start); if (!row) return 0;
    const existing = J(row.data, []); const kept = existing.filter(r => r.booking_id !== b.id); if (kept.length === existing.length) return 0;
    db.prepare(`UPDATE plans SET data = ?, updated_at = datetime('now') WHERE client_id = ? AND week_start = ?`).run(JSON.stringify(kept), client, b.week_start); return existing.length - kept.length;
  }

  // ── mail ──
  // who mail is from and goes to, for this client (client_mail row, else the environment)
  const mailCfg = (client) => { try { if (typeof mailFor === 'function') return mailFor(client); } catch (_) {} return { from: process.env.BOOKING_EMAIL_FROM || process.env.EXCEPTION_EMAIL_FROM, internal_to: process.env.BOOKING_INTERNAL_EMAIL_TO || process.env.D2D_INTERNAL_EMAIL_TO || process.env.AIR_QUOTE_INTERNAL_EMAIL_TO, client_to: process.env.BOOKING_CLIENT_EMAIL_TO, partner_to: process.env.BOOKING_PARTNER_EMAIL_TO || process.env.AIR_QUOTE_PARTNER_EMAIL_TO, partner_name: null }; };
  const fromAddr = (client) => mailCfg(client).from;
  // Absolute, or the one-use link in the partner mail is relative and Outlook cannot open it.
  const apiBase = (req) => String(process.env.PUBLIC_API_URL || (req ? `${String(req.get('x-forwarded-proto') || req.protocol).split(',')[0]}://${req.get('host')}` : '')).replace(/\/+$/, '');
  const appBase = () => String(process.env.PUBLIC_APP_URL || '').replace(/\/+$/, '');
  // Sandbox clients (Finance → Clients → API): nothing leaves the building — a client's developers
  // can book, submit and accept against a test client without a single real e-mail.
  const sandbox = (client) => { try { const r = db.prepare(`SELECT value FROM client_rule WHERE client_id = ? AND key = 'sandbox'`).get(client); return !!(r && /^(1|true|on)$/i.test(String(r.value))); } catch (_) { return false; } };
  async function mail(to, subject, html, text, client, slot) {
    if (sandbox(client)) { (log || console).info && (log || console).info(`[bookings:mail] sandbox ${client}: not sent — ${subject}`); return { skipped: true, reason: 'sandbox' }; }
    const list = parseEmailList(to); const from = fromAddr(client);
    if (!list.length || !from) { const r = { skipped: true, reason: !from ? 'no sender configured' : 'no recipients' }; if (slot && list.length === 0 && from) await tellUnset(client, slot, subject); return r; }
    try { const r = await sendViaResend({ from, to: list, subject, html, text }); return { id: r.id, to: list }; }
    catch (e) { (log || console).error('[bookings:mail]', subject, e.message); return { error: String(e.message || e) }; }
  }
  // A client or partner mail with nowhere to go is not silently dropped: VelOzity's inbox for that
  // client hears what was not sent and where to fix it. Never falls back to another client's people.
  async function tellUnset(client, slot, subject) {
    try { const cfg = mailCfg(client); const from = cfg.from; const to = parseEmailList(cfg.internal_to); (log || console).warn(`[bookings:mail] ${client}: no ${slot} recipients — not sent: ${subject}`);
      if (!from || !to.length) return;
      const what = slot === 'partner_to' ? 'partner' : 'client';
      await sendViaResend({ from, to, subject: `Not sent — ${client} has no ${what} recipients: ${subject}`,
        html: shell(`${client}: ${what} mail not sent`, `<p style="font-size:13px;">Pinpoint had this to send to ${client}'s ${what} but no ${what} recipients are set for ${client}, so nothing went out.</p><p style="font-size:13px;"><b>${esc(subject)}</b></p><p style="font-size:13px;">Set them under <a href="${esc(appBase() + '/#finance')}" style="color:#990033;font-weight:600;">Finance → Clients → ${esc(client)} → Mail</a>, then resend from the booking.</p>`),
        text: `Not sent — ${client} has no ${what} recipients set: ${subject}. Set them under Finance → Clients → ${client} → Mail.` }); } catch (e) { (log || console).error('[bookings:mail] tellUnset', e.message); }
  }
  const shell = (title, body) => `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;background:#F5F5F7;padding:24px;"><div style="max-width:620px;margin:0 auto;background:#fff;border-radius:14px;padding:22px 24px;border:.5px solid rgba(0,0,0,.08);">
      <div style="font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:#6E6E73;font-weight:600;">VelOzity Pinpoint · Bookings</div><h2 style="margin:6px 0 12px;font-size:18px;color:#1C1C1E;">${esc(title)}</h2>${body}
      <div style="margin-top:18px;font-size:11px;color:#AEAEB2;">Sent by Pinpoint. Reply to your VelOzity contact, not to this address.</div></div></div>`;
  const facts = (rows) => `<table style="width:100%;border-collapse:collapse;font-size:13px;">${rows.filter(r => r[1] != null && r[1] !== '').map(([k, v]) => `<tr><td style="padding:4px 0;color:#6E6E73;width:40%;">${esc(k)}</td><td style="padding:4px 0;color:#1C1C1E;">${esc(String(v))}</td></tr>`).join('')}</table>`;
  function summaryRows(b) { return [['Reference', b.ref], ['Mode', b.options_wanted ? 'Options wanted — air, sea direct, sea economy' : b.mode + (b.load_type ? ' · ' + b.load_type : '')], ['Equipment', b.equipment.length ? b.equipment.map(e => `${e.qty} × ${e.size_ft}'`).join(', ') : null], ['Goods ready', b.goods_ready_date], ['Need by', b.need_by_date], ['Pickups', b.pickups.map(p => `${addrLine(p.address)} (${p.ready_date || 'date tbc'})`).join(' · ')], ['Delivery', addrLine(b.delivery)], ['Ports', [b.origin_port_name || b.origin_port, b.dest_port_name || b.dest_port].filter(Boolean).join(' → ') || null], ['Goods', `${b.lines.length} line${b.lines.length === 1 ? '' : 's'} · ${(b.units || 0).toLocaleString()} units · ${b.cartons || '—'} cartons · ${b.weight_kg || '—'} kg · ${b.cbm ? b.cbm.toFixed(2) : '—'} cbm`], ['Notes', b.notes]]; }
  function makeToken(client, bid, purpose, days) { const t = crypto.randomBytes(24).toString('base64url'); db.prepare('INSERT INTO booking_token (token, booking_id, client_id, purpose, expires_at) VALUES (?,?,?,?,?)').run(t, bid, client, purpose, new Date(Date.now() + days * 86400000).toISOString()); return t; }
  async function notifyRequested(client, b, req, revised) {
    const cfg = mailCfg(client); const internalTo = cfg.internal_to, partnerTo = cfg.partner_to;
    // a revision kills the earlier one-use link: the partner must cost what the booking is now, not what it was
    if (revised) db.prepare(`DELETE FROM booking_token WHERE booking_id = ? AND purpose = 'partner_quote' AND used_at IS NULL`).run(b.id);
    const link = apiBase(req) + '/bookings/partner?token=' + makeToken(client, b.id, 'partner_quote', 14);
    const changed = revised && revised.length ? `<div style="margin:12px 0 6px;font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:#990033;font-weight:700;">What changed</div><ul style="margin:0 0 4px 18px;padding:0;font-size:13px;color:#1C1C1E;">${revised.map(x => `<li>${esc(x)}</li>`).join('')}</ul>` : '';
    const tag = revised ? 'REVISED · ' : '';
    const r1 = await mail(internalTo, `${tag}${revised ? 'Booking' : 'New booking'} ${b.ref} from ${client} — ${b.mode}${b.load_type ? ' ' + b.load_type : ''}, ${b.pickups.length} pickup${b.pickups.length === 1 ? '' : 's'}`,
      shell(`${b.ref} — ${revised ? 'changed after submission, price needed again' : 'booking requested'}`, changed + facts(summaryRows(b)) + `<p style="font-size:13px;margin-top:14px;"><a href="${esc(appBase() + '/#bookings')}" style="color:#990033;font-weight:600;">Open in Pinpoint</a> to price and confirm it once the partner cost is in.</p>`),
      `Booking ${b.ref} ${revised ? 'revised' : 'requested'} by ${client}.`, client);
    // The forwarder never sees the client's name as a price signal — only what has to move, from where, by when.
    const optAsk = b.options_wanted ? `<div style="background:#F2F2F7;border-radius:12px;padding:12px 16px;margin:0 0 12px;font-size:13px;line-height:1.5;"><b>Three options, please — one door-to-door rate each:</b><br>1. <b>Air</b> — the fastest door to door.<br>2. <b>Sea direct</b> — the next direct sailing from the origin port, no transhipment. LCL unless the volume makes a container cheaper, then say so.<br>3. <b>Sea economy</b> — the same pickup window, a slower <i>routing</i> (transhipment or a slower carrier), not a later sailing. Cargo is collected within 5 days of goods-ready on both sea options; nothing is held at origin to wait for a cheaper vessel.<br>If a tier does not exist on this lane, leave it blank and say why.</div>` : '';
    const r2 = await mail(partnerTo, `${tag}${b.options_wanted ? 'Three options wanted' : 'Pickup & freight cost request'} ${b.ref} — ${b.options_wanted ? 'air · sea direct · sea economy' : b.mode + (b.load_type ? ' ' + b.load_type : '')}, ready ${b.goods_ready_date || 'tbc'}`,
      shell(`${b.ref} — ${revised ? 'the movement has changed, please cost it again' : b.options_wanted ? 'please cost three options' : 'please cost this movement'}`, changed + optAsk + facts(summaryRows(b)) + `<p style="font-size:13px;margin-top:14px;">${revised ? 'The earlier link no longer works. ' : ''}Open the link to enter your cost${b.options_wanted ? 's' : ''} and confirm the pickup days. It works once and expires in 14 days.</p><p><a href="${esc(link)}" style="display:inline-block;background:#1C1C1E;color:#fff;text-decoration:none;padding:10px 16px;border-radius:9px;font-weight:600;font-size:13px;">Cost this booking</a></p>`),
      `Cost request ${b.ref}: ${link}`, client, 'partner_to');
    event(client, b.id, { user: null, role: 'system' }, 'requested', 'requested', `${revised ? 're-' : ''}notified: internal ${r1.id ? 'sent' : (r1.skipped ? 'skipped (' + r1.reason + ')' : 'failed')}, partner ${r2.id ? 'sent' : (r2.skipped ? 'skipped (' + r2.reason + ')' : 'failed')}`);
    return { internal: r1, partner: r2 };
  }

  // ── reference data ──
  const EQUIP = { '20GP': { cbm: 33, kg: 21700, teu: 1 }, '40GP': { cbm: 67, kg: 26500, teu: 2 }, '40HQ': { cbm: 76, kg: 26500, teu: 2 }, '45HQ': { cbm: 86, kg: 26500, teu: 2.25 } };
  // per-client rules (Finance → Clients); environment / defaults when no row
  const RULE = (client) => { try { if (typeof clientRules === 'function') return clientRules(client); } catch (_) {} return { margin_floor_pct: Number(process.env.BOOKING_MARGIN_FLOOR_PCT) > 0 ? Number(process.env.BOOKING_MARGIN_FLOOR_PCT) : 15, pricing_hours: 24, docs_lead_days: 5, digest: 0, digest_hour: 7 }; };
  const MARGIN_FLOOR_OF = (client) => RULE(client).margin_floor_pct;   // below this, Quote Review warns before release
  // the client's products and purchase orders (booking_products.js): /products, /pos — before /:id
  const PRODUCTS_ROUTER = require('./booking_products')({ db, authenticateRequest, requireBookings, writeOpLimiter, auditLog, curClient, log, PRODUCT_TYPES, TYPE_LABEL, r2, locate, who });
  const PRODUCTS = PRODUCTS_ROUTER._internals; router.use(PRODUCTS_ROUTER);
  // duty & taxes estimate (duty.js): HS code and unit value from the line or the catalogue, origin from the pickup
  const DUTY = require('./duty')({ db, log });
  function catalogueLookup(client) { const q = db.prepare('SELECT sku_code, hs_code, unit_value, value_currency FROM client_product WHERE client_id = ? AND product_key = ? ORDER BY CASE WHEN supplier_key = ? THEN 0 ELSE 1 END, CASE WHEN hs_code IS NOT NULL THEN 0 ELSE 1 END LIMIT 1'); return (l, addr) => { try { return q.get(client, PRODUCTS.productKey(l), PRODUCTS.supplierKey(addr)); } catch (_) { return null; } }; }
  function dutyEstimate(client, b) { const PL = b.price_lines_list || parsePriceLines(b); const L = (PL && PL.lines) || PL || []; const fr = Array.isArray(L) ? ((L.find(x => x.key === 'freight') || L.find(x => x.key === 'door_to_door') || L.find(x => x.key === 'carriage') || {}).amount || null) : null; return DUTY.estimate(client, b, catalogueLookup(client), fr); }
  // the client's duty-rate table (Finance → Clients → Duty rates); staff write, anyone with bookings reads
  // staff may name the client (?client=) so Finance → Clients can edit any bookings client's table
  function dutyClient(req, res) { const q = str(req.query.client).toUpperCase(); if (!q) return curClient(); if (!req.bookingsInternal) { res.status(403).json({ error: 'internal_only' }); return null; } if (!/^[A-Z0-9_-]{2,24}$/.test(q) || !db.prepare(`SELECT 1 x FROM client_capability WHERE client_id = ? AND capability = 'bookings' AND enabled = 1`).get(q)) { res.status(404).json({ error: 'not_found' }); return null; } return q; }
  router.get('/duty-rates', authenticateRequest, requireBookings, (req, res) => { const c = dutyClient(req, res); if (!c) return; res.json({ client: c, rates: DUTY.list(c), general: DUTY.GENERAL, fta: DUTY.FTA, gst_pct: DUTY.GST_PCT }); });
  router.put('/duty-rates', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('set_duty_rates'), (req, res) => { const c = dutyClient(req, res); if (!c) return; const out = DUTY.set(c, Array.isArray(req.body && req.body.rates) ? req.body.rates : [], who(req).user); if (out.error) return res.status(400).json({ error: 'invalid', message: out.error }); res.json({ ok: true, client: c, ...out }); });
  // downloadable reports for bookings clients (booking_reports.js): Bookings & transit, Supplier punctuality — before /:id
  const REPORTS = require('./booking_reports')({ db, load, datedPlan: (b) => datedPlan(b), linkedConsignments: (c, b) => linkedConsignments(c, b), track: (b, p, c) => track(b, p, c), pickedUp: (c, b) => pickedUp(c, b), pickupRows: (c) => pickupRows(c), dutyEstimate: (c, b) => dutyEstimate(c, b), dayDiff: (a, b) => dayDiff(a, b), today: () => today(), TYPE_LABEL, log });
  REPORTS.mount(router, authenticateRequest, requireBookings, auditLog, curClient);
  router.post('/duty-estimate', authenticateRequest, requireBookings, (req, res) => { try { const client = curClient(); const { out } = readBody(req.body || {}, client); res.json({ duty_estimate: dutyEstimate(client, { ...out, client_id: client }) }); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
  router.get('/ports', authenticateRequest, requireBookings, (req, res) => res.json({ ports: PORTS, ...(req.bookingsInternal ? { margin_floor_pct: MARGIN_FLOOR_OF(curClient()), rules: RULE(curClient()) } : { rules: (({ pricing_hours, docs_lead_days, d2d_pricing, cost_model_d2d }) => ({ pricing_hours, docs_lead_days, options_offer: Number(d2d_pricing) === 1 && Number(cost_model_d2d) === 1 ? 1 : 0 }))(RULE(curClient())) }), port_ll: PORT_LL, product_types: PRODUCT_TYPES.map(k => ({ key: k, label: TYPE_LABEL[k] })), equipment: Object.keys(EQUIP), equipment_capacity: EQUIP, geocoding: !!process.env.GOOGLE_MAPS_SERVER_KEY }));

  // ── lanes: readable by anyone who can book (the dates come from them), editable by VelOzity ──
  router.get('/lanes', authenticateRequest, requireBookings, (req, res) => res.json({ lanes: db.prepare('SELECT origin_port, dest_port, mode, transit_days, source, updated_at FROM booking_lane ORDER BY mode, origin_port, dest_port').all() }));
  router.put('/lanes', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_lane_set'), (req, res) => {
    const o = str(req.body && req.body.origin_port).toUpperCase(), d = str(req.body && req.body.dest_port).toUpperCase(), mode = str(req.body && req.body.mode) === 'Air' ? 'Air' : 'Sea', days = Number(req.body && req.body.transit_days);
    if (!o || !d || o === d) return res.status(400).json({ error: 'ports' }); if (!Number.isFinite(days) || days < 1 || days > 90) return res.status(400).json({ error: 'transit_days must be 1–90' });
    db.prepare(`INSERT INTO booking_lane (origin_port, dest_port, mode, transit_days, source, updated_by, updated_at) VALUES (?,?,?,?,'manual',?,?) ON CONFLICT(origin_port, dest_port, mode) DO UPDATE SET transit_days = excluded.transit_days, source = 'manual', updated_by = excluded.updated_by, updated_at = excluded.updated_at`).run(o, d, mode, Math.round(days), who(req).user, now());
    res.json({ ok: true, lane: { origin_port: o, dest_port: d, mode, transit_days: Math.round(days), source: 'manual' } });
  });

  // ── the dated plan behind a booking: what the canvas draws and the client reads as "when" ──
  // Pickup → gate-in at the port → sail → arrive → cleared → delivered, from the consignment rules
  // the Week Hub already runs on, the forwarder's transit when it is in, else the lane default.
  // Estimates, and say so; once a container is booked, Transit Movements' dates take over.
  const addDays = (ymd, n) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
  const WD = require('./workdays'); const ORIGIN = { holidays: false };
  const dayDiff = (a, b) => Math.round((new Date(b + 'T00:00:00Z') - new Date(a + 'T00:00:00Z')) / 86400000);
  function datedPlan(b) {
    const legs = []; const ready = b.goods_ready_date; if (!ready) return { estimated: true, legs, note: 'No goods-ready date yet.' };
    let r = null; try { r = rulesFor ? rulesFor(b.client_id, 'VOZ_KY', b.mode) : null; } catch (_) {}
    const air = b.mode === 'Air'; const lane = laneDays(b.origin_port, b.dest_port, b.mode);
    const transit = b.partner_transit_days != null ? b.partner_transit_days : lane ? lane.days : (r && r.default_transit_days) || (air ? 2 : 20);
    const transitSource = b.partner_transit_days != null ? 'partner quote' : lane ? lane.source : 'default';
    // door legs by mode: ready → at the port/airport → sails/flies … arrives → cleared → delivered
    const legsFor = (isAir, rr) => ({ gate: isAir ? 1 : 2, depart: isAir ? 1 : 3, cleared: (rr && rr.arrived_to_dest_cleared_days) || (isAir ? 1 : 2), deliver: (rr && rr.dest_cleared_to_fc_days) || (isAir ? 1 : 3) });
    const L = legsFor(air, r);
    // Transit is calendar days (ships and planes move on weekends). The legs either side are working days: origin
    // legs skip weekends, destination legs (clearance, delivery) skip weekends and NSW public holidays too.
    const walk = (from, LL, tr) => { const gate = WD.addWorkdays(from, LL.gate, ORIGIN); const depart = WD.addWorkdays(gate, LL.depart, ORIGIN); const arrive = addDays(depart, tr); const cleared = WD.addWorkdays(arrive, LL.cleared); const delivered = WD.addWorkdays(cleared, LL.deliver); return { gate, depart, arrive, cleared, delivered }; };
    const { gate, depart, arrive, cleared, delivered } = walk(ready, L, transit);
    // Need-by is the client's constraint, not an input to the dates: when the lane misses it, say so and say what would make it —
    // the other mode if it lands in time, otherwise the goods-ready date that would.
    const needBy = b.need_by_date || b.delivery_date || null; let alternative = null, readyBy = null;
    if (needBy && delivered > needBy) {
      // the latest goods-ready date whose walk still lands by need-by (working days make the door time uneven, so walk back)
      let rb = addDays(needBy, -dayDiff(ready, delivered)); for (let i = 0; i < 7 && walk(addDays(rb, 1), L, transit).delivered <= needBy; i++) rb = addDays(rb, 1); for (let i = 0; i < 14 && walk(rb, L, transit).delivered > needBy; i++) rb = addDays(rb, -1); readyBy = rb;
      const otherMode = air ? 'Sea' : 'Air'; const oo = SISTER[b.origin_port] || null, od = SISTER[b.dest_port] || null; const ol = laneDays(oo, od, otherMode);
      if (ol) { let rr2 = null; try { rr2 = rulesFor ? rulesFor(b.client_id, 'VOZ_KY', otherMode) : null; } catch (_) {} const L2 = legsFor(!air, rr2);
        const d2 = walk(ready, L2, ol.days).delivered;
        alternative = { mode: otherMode, origin_port: oo, dest_port: od, transit_days: ol.days, delivered: d2, makes_it: d2 <= needBy }; }
    }
    const origin = b.origin_port ? { code: b.origin_port, name: b.origin_port_name || b.origin_port, ll: PORT_LL[b.origin_port] || null } : { code: null, name: air ? 'Origin airport' : 'Port of loading', ll: null };
    const dest = b.dest_port ? { code: b.dest_port, name: b.dest_port_name || b.dest_port, ll: PORT_LL[b.dest_port] || null } : { code: null, name: air ? 'Destination airport' : 'Port of discharge', ll: null };
    return { estimated: true, transit_days: transit, transit_source: transitSource, legs: L, origin, dest, need_by: needBy, late: !!(needBy && delivered > needBy), ready_by: readyBy, alternative,
      stages: [{ key: 'pickup', label: 'Picked up', date: ready, note: b.pickups.length > 1 ? b.pickups.length + ' pickups' : null }, { key: 'gate', label: air ? 'At the airport' : 'At the port', date: gate }, { key: 'depart', label: air ? 'Flies' : 'Sails', date: depart }, { key: 'arrive', label: 'Arrives', date: arrive }, { key: 'cleared', label: 'Cleared', date: cleared }, { key: 'delivered', label: 'Delivered', date: delivered, need_by: b.need_by_date || b.delivery_date || null, late: !!((b.need_by_date || b.delivery_date) && delivered > (b.need_by_date || b.delivery_date)) }] };
  }
  function utilisation(b) {
    const cbm = Number(b.cbm) || 0, kg = Number(b.weight_kg) || 0;
    if (b.mode === 'Air') { const vol = cbm * 167; return { mode: 'Air', actual_kg: kg, volumetric_kg: Math.round(vol), chargeable_kg: Math.round(Math.max(kg, vol)), basis: vol > kg ? 'volume' : 'weight' }; }
    if (b.load_type === 'LCL') return { mode: 'LCL', cbm, kg, chargeable_cbm: Math.max(cbm, kg / 1000), basis: kg / 1000 > cbm ? 'weight' : 'volume' };
    const boxes = []; for (const e of (b.equipment || [])) for (let i = 0; i < (e.qty || 1); i++) boxes.push({ size_ft: e.size_ft, cap: EQUIP[e.size_ft] || EQUIP['40HQ'] });
    const capCbm = boxes.reduce((a, x) => a + x.cap.cbm, 0), capKg = boxes.reduce((a, x) => a + x.cap.kg, 0);
    // fill boxes in order, biggest first, so the drawing shows which box is the loose one
    let left = cbm, leftKg = kg; const filled = boxes.sort((a, b2) => b2.cap.cbm - a.cap.cbm).map(x => { const take = Math.min(left, x.cap.cbm), takeKg = Math.min(leftKg, x.cap.kg); left -= take; leftKg -= takeKg; return { ...x, cbm: Math.round(take * 10) / 10, kg: Math.round(takeKg), fill_pct: Math.round(take / x.cap.cbm * 100), kg_pct: Math.round(takeKg / x.cap.kg * 100) }; });
    return { mode: 'FCL', boxes: filled, cbm, kg, capacity_cbm: capCbm, capacity_kg: capKg, fill_pct: capCbm ? Math.round(cbm / capCbm * 100) : null, over_cbm: Math.max(0, Math.round((cbm - capCbm) * 10) / 10), over_kg: Math.max(0, Math.round(kg - capKg)), suggestion: cbm > capCbm ? `Over by ${Math.round((cbm - capCbm) * 10) / 10} cbm — add a ${cbm - capCbm > 33 ? '40HQ' : '20GP'}` : (boxes.length > 1 && cbm <= capCbm - (boxes[boxes.length - 1].cap.cbm) ? `Fits without the ${boxes[boxes.length - 1].size_ft}` : null) };
  }
  router.get('/:id/plan', authenticateRequest, requireBookings, (req, res) => { const b = load(curClient(), req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const v = forClient(b, req.bookingsInternal); res.json({ plan: withActuals(b, datedPlan(b)), utilisation: utilisation(b), addresses: freshAddresses(b), booking: { id: v.id, ref: v.ref, mode: v.mode, load_type: v.load_type, pickups: v.pickups.map(p => ({ address_id: p.address_id, address: p.address, ready_date: p.ready_date, picked_up_at: p.picked_up_at || null })), delivery: v.delivery, delivery_address_id: v.delivery_address_id } }); });
  // The canvas draws the pin where the address book says it is NOW (a pin dragged after the booking was made moves the booking too).
  function freshAddresses(b) { const ids = [...new Set([b.delivery_address_id, ...b.pickups.map(p => p.address_id)].filter(Boolean))]; const out = {}; if (ids.length) for (const a of db.prepare(`SELECT id, lat, lng, precision FROM client_address WHERE client_id = ? AND id IN (${ids.map(() => '?').join(',')})`).all(b.client_id, ...ids)) out[a.id] = a; return out; }
  // What a form that is still being typed would look like — same plan and utilisation, nothing saved.
  router.post('/preview', authenticateRequest, requireBookings, (req, res) => { try { const client = curClient(); const { out } = readBody(req.body || {}, client); const b = { ...out, client_id: client, pickups: out.pickups, partner_transit_days: null }; let de = null; try { de = dutyEstimate(client, b); } catch (_) {} res.json({ plan: datedPlan(b), utilisation: utilisation(b), totals: { units: out.units, cartons: out.cartons, weight_kg: out.weight_kg, cbm: out.cbm }, week_start: out.week_start, duty_estimate: de }); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });

  // ── address book ──
  router.get('/addresses', authenticateRequest, requireBookings, (req, res) => {
    const kind = str(req.query.kind); const rows = db.prepare(`SELECT * FROM client_address WHERE client_id = ? AND active = 1 ${kind ? "AND (kind = ? OR kind = 'both')" : ''} ORDER BY name`).all(...(kind ? [curClient(), kind] : [curClient()]));
    res.json({ addresses: rows });
  });
  function readAddress(b) { const a = addrSnapshot(b); if (!a.name) return { error: 'name is required' }; const kind = ['pickup', 'delivery', 'both'].includes(str(b.kind)) ? str(b.kind) : 'pickup'; return { a, kind }; }
  router.post('/addresses', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_address_save'), async (req, res) => {
    const r = readAddress(req.body || {}); if (r.error) return res.status(400).json({ error: 'invalid', message: r.error });
    const loc = await locate({ ...r.a, precision: req.body && req.body.precision });
    const aid = id('adr'); db.prepare(`INSERT INTO client_address (id, client_id, kind, name, company, line1, line2, city, state, postcode, country, contact_name, contact_phone, contact_email, hours_note, lat, lng, precision, created_by) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
      .run(aid, curClient(), r.kind, r.a.name, r.a.company, r.a.line1, r.a.line2, r.a.city, r.a.state, r.a.postcode, r.a.country, r.a.contact_name, r.a.contact_phone, r.a.contact_email, r.a.hours_note, loc ? loc.lat : null, loc ? loc.lng : null, loc ? loc.precision : null, who(req).user);
    res.status(201).json({ address: db.prepare('SELECT * FROM client_address WHERE id = ?').get(aid) });
  });
  router.put('/addresses/:id', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_address_save'), async (req, res) => {
    const ex = db.prepare('SELECT * FROM client_address WHERE client_id = ? AND id = ?').get(curClient(), req.params.id); if (!ex) return res.status(404).json({ error: 'not_found' });
    const b = req.body || {}; const r = readAddress({ ...ex, ...b }); if (r.error) return res.status(400).json({ error: 'invalid', message: r.error });
    // A pin dragged on the canvas is the person's word and is kept ('given'); an edited address line re-geocodes.
    const dragged = num(b.lat) != null && num(b.lng) != null; const textChanged = ['name', 'company', 'line1', 'line2', 'city', 'state', 'postcode', 'country'].some(k => k in b && str(b[k]) !== str(ex[k]));
    const loc = dragged ? { lat: num(b.lat), lng: num(b.lng), precision: 'given' } : (textChanged || ex.lat == null) ? await locate({ ...r.a, lat: null, lng: null }) : { lat: ex.lat, lng: ex.lng, precision: ex.precision };
    db.prepare(`UPDATE client_address SET kind=?, name=?, company=?, line1=?, line2=?, city=?, state=?, postcode=?, country=?, contact_name=?, contact_phone=?, contact_email=?, hours_note=?, lat=?, lng=?, precision=?, updated_at=? WHERE client_id = ? AND id = ?`)
      .run(r.kind, r.a.name, r.a.company, r.a.line1, r.a.line2, r.a.city, r.a.state, r.a.postcode, r.a.country, r.a.contact_name, r.a.contact_phone, r.a.contact_email, r.a.hours_note, loc ? loc.lat : null, loc ? loc.lng : null, loc ? loc.precision : null, now(), curClient(), req.params.id);
    res.json({ address: db.prepare('SELECT * FROM client_address WHERE id = ?').get(req.params.id) });
  });
  // Look an address up before saving it (the form's "find on map"). Server key only; candidates, never the key.
  router.get('/geocode', authenticateRequest, requireBookings, async (req, res) => {
    const a = { line1: str(req.query.q), country: str(req.query.country) }; if (!a.line1) return res.status(400).json({ error: 'q required' });
    const g = await geocode(a); const c = g || cityGuess({ line1: a.line1 }); res.json({ result: c, source: g ? 'google' : c ? 'city' : null, configured: !!process.env.GOOGLE_MAPS_SERVER_KEY });
  });
  router.delete('/addresses/:id', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_address_delete'), (req, res) => {
    const r = db.prepare('UPDATE client_address SET active = 0, updated_at = ? WHERE client_id = ? AND id = ?').run(now(), curClient(), req.params.id);   // soft: bookings keep their snapshot anyway
    res.json({ ok: r.changes > 0 });
  });

  // ── the forwarder's page: no login, one token, 14 days ──
  const pageShell = (title, body) => `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${esc(title)}</title>
    <style>:root{color-scheme:light}body{margin:0;background:#F7F8FA;color:#1C1C1E;font:14px/1.5 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif}.wrap{max-width:760px;margin:0 auto;padding:26px 20px 60px}.card{background:#fff;border:.5px solid rgba(16,18,27,.10);border-radius:14px;padding:18px 20px;margin-bottom:14px}h1{font-size:19px;margin:0 0 4px}.muted{color:#6E6E73;font-size:12.5px}label{display:block;font-size:10px;color:#AEAEB2;text-transform:uppercase;letter-spacing:.05em;margin-top:10px}input,select,textarea{display:block;width:100%;box-sizing:border-box;font:inherit;font-size:13px;border:.5px solid rgba(0,0,0,.18);border-radius:9px;padding:9px 10px;margin-top:4px;background:#fff}.g2{display:grid;grid-template-columns:1fr 1fr;gap:12px}@media(max-width:600px){.g2{grid-template-columns:1fr}}button{font:inherit;font-weight:600;font-size:13px;border-radius:10px;padding:11px 18px;cursor:pointer;background:#1C1C1E;color:#fff;border:0;margin-top:14px}table{width:100%;border-collapse:collapse;font-size:12.5px}td,th{padding:6px 4px;border-bottom:.5px solid rgba(0,0,0,.06);text-align:left}th{font-size:10px;color:#AEAEB2;text-transform:uppercase;letter-spacing:.05em}.brand{font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:#990033;font-weight:700;margin-bottom:8px}</style></head><body><div class="wrap"><div class="brand">VelOzity Pinpoint</div>${body}</div></body></html>`;
  function tokenLookup(t) { const tok = db.prepare('SELECT * FROM booking_token WHERE token = ? AND purpose = ?').get(str(t), 'partner_quote'); if (!tok) return { error: 'invalid' }; if (tok.expires_at < now()) return { error: 'expired' }; const b = load(tok.client_id, tok.booking_id); if (!b) return { error: 'invalid' }; return { tok, b }; }
  router.get('/partner', (req, res) => {
    const look = tokenLookup(req.query.token);
    if (look.error) return res.status(look.error === 'expired' ? 410 : 404).send(pageShell('Link', `<div class="card"><h1>${look.error === 'expired' ? 'This link has expired' : 'This link is not valid'}</h1><p class="muted">Ask your VelOzity contact to send a fresh one.</p></div>`));
    const { tok, b } = look; const d2d = Number(RULE(tok.client_id).cost_model_d2d) === 1;   // one door-to-door rate instead of legs (Finance → Clients → Rules)
    const tiers = b.options_wanted && d2d;   // three fixed options: air · sea direct · sea economy
    const TIERS = [['air', 'Air', 'Air — fastest', 'Quickest door to door, airport to airport on the next available flight.'], ['sea_direct', 'Sea', 'Sea direct — standard', 'Next direct sailing from the origin port, no transhipment. LCL unless the volume makes a container cheaper — if so, quote the box and tick FCL.'], ['sea_economy', 'Sea', 'Sea economy — lowest cost', 'Same pickup window (within 5 days of goods-ready), slower routing: a transhipment service or a slower carrier. Not a later sailing — nothing waits at origin.']];
    if (tok.used_at || b.status === 'cancelled') return res.send(pageShell(b.ref, `<div class="card"><h1>${esc(b.ref)} — ${b.status === 'cancelled' ? 'cancelled' : 'thank you'}</h1><p class="muted">${b.status === 'cancelled' ? 'This booking was cancelled.' : 'Your cost has been received. VelOzity will be in touch if anything changes.'}</p></div>`));
    const pick = b.pickups.map((p, i) => `<tr><td>${i + 1}</td><td>${esc(addrLine(p.address))}${p.address && p.address.contact_name ? `<div class="muted">${esc([p.address.contact_name, p.address.contact_phone].filter(Boolean).join(' · '))}</div>` : ''}${p.address && p.address.hours_note ? `<div class="muted">${esc(p.address.hours_note)}</div>` : ''}</td><td>${esc(p.ready_date || 'tbc')}</td><td>${[p.cartons ? p.cartons + ' ctn' : '', p.weight_kg ? p.weight_kg + ' kg' : '', p.cbm ? p.cbm + ' cbm' : ''].filter(Boolean).join(' · ') || '—'}</td></tr>`).join('');
    res.send(pageShell(b.ref, `<div class="card"><h1>${esc(b.ref)} — please cost this movement</h1><p class="muted">${esc(b.mode)}${b.load_type ? ' · ' + esc(b.load_type) : ''}${b.equipment.length ? ' · ' + esc(b.equipment.map(e => `${e.qty} × ${e.size_ft}'`).join(', ')) : ''} · goods ready ${esc(b.goods_ready_date || 'tbc')}${b.need_by_date ? ' · needed by ' + esc(b.need_by_date) : ''}${b.origin_port || b.dest_port ? ' · ' + esc([b.origin_port_name || b.origin_port, b.dest_port_name || b.dest_port].filter(Boolean).join(' → ')) : ''}</p>
      <table><thead><tr><th>#</th><th>Pickup</th><th>Ready</th><th>Volume</th></tr></thead><tbody>${pick}</tbody></table>
      <p style="margin-top:10px"><b>Deliver to</b> ${esc(addrLine(b.delivery))}${b.delivery_date ? ' by ' + esc(b.delivery_date) : ''}</p>
      <p class="muted">${b.lines.length} line${b.lines.length === 1 ? '' : 's'} · ${(b.units || 0).toLocaleString()} units · ${b.cartons || '—'} cartons · ${b.weight_kg || '—'} kg · ${b.cbm ? b.cbm.toFixed(2) : '—'} cbm${b.notes ? ' · ' + esc(b.notes) : ''}</p></div>
      <form class="card" method="post" action="${esc(apiBase() + '/bookings/partner')}" id="pf"><input type="hidden" name="token" value="${esc(tok.token)}">
        <p class="muted" style="margin:0 0 4px"><b>${tiers ? 'Three options, one door-to-door rate each (USD).' : d2d ? 'Your cost, door to door (USD).' : 'Your cost, leg by leg (USD).'}</b> ${tiers ? 'The client has a goods-ready date and no deadline; VelOzity will put air, sea direct and sea economy to them side by side. Cargo is collected within 5 days of goods-ready on every option — economy means a slower routing, never a later pickup. If a tier does not exist on this lane, tick “cannot offer” and say why.' : 'Leave a leg blank if it is not yours; add a line for anything else. If you can offer more than one routing or service — a direct sailing and one via a hub, a priority service — add it as a second option: VelOzity will put the choice to the client.'}</p>
        <div id="opts"></div>
        ${tiers ? '' : `<p><a href="#" id="addopt" style="color:#990033;font-weight:600;text-decoration:none;font-size:12.5px">+ offer another option</a></p>`}
        <template id="opt-t"><div class="opt" style="border:.5px solid rgba(0,0,0,.1);border-radius:12px;padding:12px 14px;margin:10px 0"><div style="display:flex;justify-content:space-between;align-items:center;gap:10px"><b class="opt-name" style="font-size:13px">Option A</b><a href="#" class="opt-rm muted" style="text-decoration:none;display:none">remove</a>${tiers ? `<label class="muted" style="margin:0;font-weight:500;display:flex;gap:6px;align-items:center;font-size:12px"><input type="checkbox" data-n="skip" value="1" style="width:auto;height:auto">cannot offer</label>` : ''}</div>
          <input type="hidden" data-n="tier"><input type="hidden" data-n="mode"><div class="opt-hint muted" style="display:none;margin:4px 0 6px"></div>
          <div class="g2"><div><label>Service / routing</label><input data-n="label" placeholder="e.g. Direct sailing · Via Singapore · Priority"></div><div><label>Carrier</label><input data-n="carrier" placeholder="e.g. COSCO, Maersk, Cathay"></div></div>
          ${tiers ? `<div class="g2 opt-sea" style="display:none"><div><label>Sea load</label><select data-n="load_type"><option value="LCL">LCL (consolidation)</option><option value="FCL">FCL — a container is cheaper at this volume</option></select></div><div></div></div>` : ''}
          ${d2d ? `<table style="margin-top:8px"><thead><tr><th>Door to door, all inclusive</th><th style="width:130px">Cost (USD)</th><th style="width:80px">Days</th></tr></thead><tbody>
            <tr><td><b>One rate, door to door</b><div class="muted">pickup, export clearance, carrier, import clearance and delivery — everything but duty and GST</div></td><td><input data-n="cost_amount" type="number" step="0.01" min="0" placeholder="0.00" data-amt></td><td><input data-n="transit_days" type="number" min="0" placeholder="door to door"></td></tr>
            <tr><td><label style="margin:0">Valid until</label></td><td colspan="2"><input data-n="valid_until" type="date"></td></tr>
            <tr><td></td><td><b class="total">USD 0.00</b></td><td></td></tr></tbody></table>` : `          <table style="margin-top:8px"><thead><tr><th>Leg</th><th style="width:130px">Cost (USD)</th><th style="width:80px">Days</th></tr></thead><tbody>
            ${COST_LEGS.map(([k, label, hint]) => `<tr><td><b>${esc(label)}</b><div class="muted">${esc(hint)}</div></td><td><input data-n="leg_${k}_amount" type="number" step="0.01" min="0" placeholder="0.00" data-amt></td><td><input data-n="leg_${k}_days" type="number" min="0" step="1" placeholder="${k === 'carriage' ? 'port to port' : ''}"></td></tr>`).join('')}
            ${[0, 1, 2].map(i => `<tr class="extra" style="display:none"><td><input data-n="extra_label_${i}" placeholder="what it is (e.g. origin fumigation)"></td><td><input data-n="extra_amount_${i}" type="number" step="0.01" min="0" data-amt></td><td><input data-n="extra_days_${i}" type="number" min="0" step="1"></td></tr>`).join('')}
            <tr><td><a href="#" class="addline" style="color:#990033;font-weight:600;text-decoration:none;font-size:12.5px">+ add a line</a></td><td><b class="total">USD 0.00</b></td><td></td></tr></tbody></table>`}
          <div class="g2"><div><label>Sails / flies on (optional)</label><input data-n="etd" type="date"></div><div><label>Arrives (optional)</label><input data-n="eta" type="date"></div></div>
          <label>Notes on this option (surcharges, validity, anything we should know)</label><textarea data-n="note" rows="2"></textarea></div></template>
        <script>(function(){var host=document.getElementById('opts'),tpl=document.getElementById('opt-t'),n=0;function fmt(t){return 'USD '+t.toLocaleString(undefined,{minimumFractionDigits:2,maximumFractionDigits:2});}
          function add(){var i=n++;var el=tpl.content.firstElementChild.cloneNode(true);el.querySelector('.opt-name').textContent='Option '+String.fromCharCode(65+i);el.querySelectorAll('[data-n]').forEach(function(x){x.name='opt_'+i+'_'+x.getAttribute('data-n');});var ex=0;el.querySelector('.addline').onclick=function(e){e.preventDefault();var rows=el.querySelectorAll('.extra');if(ex<rows.length){rows[ex].style.display='';ex++;}};
            function tot(){var t=0;el.querySelectorAll('[data-amt]').forEach(function(x){t+=Number(x.value)||0;});el.querySelector('.total').textContent=fmt(t);}el.querySelectorAll('input').forEach(function(x){x.addEventListener('input',tot);});var rm=el.querySelector('.opt-rm');rm.onclick=function(e){e.preventDefault();el.remove();relabel();};host.appendChild(el);relabel();}
          function relabel(){var all=host.querySelectorAll('.opt');all.forEach(function(el,i){if(el.querySelector('[data-n="tier"]').value)return;el.querySelector('.opt-name').textContent='Option '+String.fromCharCode(65+i);el.querySelector('.opt-rm').style.display=all.length>1?'':'none';});}
          var TIERS=${JSON.stringify(tiers ? TIERS : [])};
          if(TIERS.length){TIERS.forEach(function(t,i){add();var el=host.querySelectorAll('.opt')[i];el.querySelector('.opt-name').textContent=t[2];el.querySelector('[data-n="tier"]').value=t[0];el.querySelector('[data-n="mode"]').value=t[1];var lb=el.querySelector('[data-n="label"]');lb.value=t[2].split(' — ')[0];var h=el.querySelector('.opt-hint');h.textContent=t[3];h.style.display='';if(t[1]==='Sea'){el.querySelector('.opt-sea').style.display='';}el.querySelector('.opt-rm').style.display='none';
            var sk=el.querySelector('[data-n="skip"]');sk.onchange=function(){el.querySelectorAll('input,select,textarea').forEach(function(x){if(x!==sk&&x.type!=='hidden'&&x.getAttribute('data-n')!=='note')x.disabled=sk.checked;});el.querySelector('[data-n="note"]').placeholder=sk.checked?'why this option is not available on this lane':'surcharges, validity, anything we should know';};});
            var all=host.querySelectorAll('.opt');all.forEach(function(el){el.querySelector('.opt-rm').style.display='none';});}
          else{document.getElementById('addopt').onclick=function(e){e.preventDefault();if(host.querySelectorAll('.opt').length<5)add();};add();}})();</script>
        <div class="g2"><div><label>Your company</label><input name="partner_name" placeholder="as it should appear on our records"></div><div><label>Pickup days you can do</label><input name="pickup_note" placeholder="e.g. all three on 12 Jan, truck 1 then truck 2"></div></div>
        <label>Notes (anything that applies to every option)</label><textarea name="cost_note" rows="3"></textarea>
        <button type="submit">Send to VelOzity</button><p class="muted" style="margin-top:8px">This link works once. Your costs are seen by VelOzity only; the client sees VelOzity's price.</p></form>`));
  });
  // the form posts opt_<i>_<field>; an older page (or a system posting the flat leg_* fields) is one option
  function partnerOptions(body) {
    const idx = [...new Set(Object.keys(body || {}).map(k => (k.match(/^opt_(\d+)_/) || [])[1]).filter(Boolean))].map(Number).sort((a, b) => a - b);
    const one = (pre) => { const g = (k) => body[pre + k]; const legs = COST_LEGS.map(([k, label]) => ({ key: k, label, amount: num(g('leg_' + k + '_amount')), days: num(g('leg_' + k + '_days')), note: null })); for (let i = 0; i < 10; i++) { const lb = str(g('extra_label_' + i)), am = num(g('extra_amount_' + i)); if (lb || am != null) legs.push({ key: 'extra' + i, label: lb || 'Other', amount: am, days: num(g('extra_days_' + i)), note: null }); }
      const vu = isYmd(str(g('valid_until'))) ? str(g('valid_until')) : null;
      return { label: str(g('label')), carrier: str(g('carrier')), legs, cost_amount: num(g('cost_amount')), transit_days: num(g('transit_days')), etd: str(g('etd')), eta: str(g('eta')), note: [vu ? 'Valid until ' + vu + '.' : '', str(g('note'))].filter(Boolean).join(' '), tier: str(g('tier')) || null, mode: str(g('mode')) || null, load_type: str(g('load_type')) || null, skip: str(g('skip')) === '1' }; };
    const src = idx.length ? idx.map(i => one('opt_' + i + '_')) : [one('')];
    return src.filter(o => !o.skip && (o.legs.some(l => l.amount != null && l.amount > 0) || (o.cost_amount != null && o.cost_amount > 0)));
  }
  router.post('/partner', express.urlencoded({ extended: false }), async (req, res) => {
    const look = tokenLookup(req.body && req.body.token);
    if (look.error) return res.status(look.error === 'expired' ? 410 : 404).send(pageShell('Link', `<div class="card"><h1>This link is not valid</h1></div>`));
    const { tok, b } = look; if (tok.used_at) return res.send(pageShell(b.ref, `<div class="card"><h1>Already received</h1></div>`));
    const src = partnerOptions(req.body); if (!src.length) return res.status(400).send(pageShell(b.ref, `<div class="card"><h1>A cost is required</h1><p class="muted">Go back and enter your cost, leg by leg, for at least one option.</p></div>`));
    const made = OPTS.replaceOptions(tok.client_id, b, src, { partner_name: req.body.partner_name });
    if (!made.length) return res.status(400).send(pageShell(b.ref, `<div class="card"><h1>A cost is required</h1></div>`));
    // tiers the partner could not offer, with their reason, kept with the cost note so the desk and Pulse know why there are two cards, not three
    const skipped = Object.keys(req.body).filter(k => /^opt_\d+_skip$/.test(k) && str(req.body[k]) === '1').map(k => k.replace(/_skip$/, '_')).map(pre => ({ tier: str(req.body[pre + 'tier']), why: str(req.body[pre + 'note']) })).filter(x => x.tier);
    const costNote = [str(req.body.cost_note).slice(0, 1500), ...skipped.map(x => `${({ air: 'Air', sea_direct: 'Sea direct', sea_economy: 'Sea economy' })[x.tier] || x.tier} not offered${x.why ? ': ' + x.why.slice(0, 300) : ''}.`)].filter(Boolean).join(' ');
    db.prepare('UPDATE booking SET cost_note = ?, partner_name = ?, partner_pickup_note = ?, costed_at = ?, updated_at = ? WHERE id = ?').run(costNote.slice(0, 2000) || null, str(req.body.partner_name).slice(0, 120) || null, str(req.body.pickup_note).slice(0, 500) || null, now(), now(), b.id);
    OPTS.mirror(tok.client_id, b.id);
    db.prepare('UPDATE booking_token SET used_at = ? WHERE token = ?').run(now(), tok.token);
    const amt = made[0].cost_amount, tdays = made[0].transit_days;
    event(tok.client_id, b.id, { user: null, role: 'partner' }, b.status, b.status, made.length === 1 ? `partner cost ${amt} USD${tdays != null ? ' · transit ' + tdays + ' d' : ''}${made[0].cost_legs_list.length ? ' · ' + made[0].cost_legs_list.filter(l => l.amount != null).map(l => l.label + ' ' + l.amount).join(', ') : ''}` : `partner sent ${made.length} options: ${made.map(o => `${o.label} ${o.cost_amount} USD${o.transit_days != null ? ' · ' + o.transit_days + ' d' : ''}`).join('; ')}`);
    try { await OPTS.notes(tok.client_id, load(tok.client_id, b.id), 'internal'); } catch (e) { (log || console).warn('[bookings] pulse note', e.message); }
    const internalTo = mailCfg(b.client_id).internal_to;
    await mail(internalTo, `Cost in for ${b.ref} — ${made.length === 1 ? amt + ' USD' : made.length + ' options'}`, shell(`${b.ref} — partner cost received`, made.map(o => facts([[o.label + (o.carrier ? ' · ' + o.carrier : ''), `${o.cost_amount} USD${o.transit_days != null ? ' · ' + o.transit_days + ' d' : ''}`], ...o.cost_legs_list.filter(l => l.amount != null).map(l => ['· ' + l.label, `${l.amount} USD${l.days != null ? ' · ' + l.days + ' d' : ''}`]), ...(o.cost_note ? [['Note', o.cost_note]] : [])])).join('') + facts([['Pickup days', str(req.body.pickup_note) || null], ['Notes', str(req.body.cost_note) || null]]) + `<p style="font-size:13px;margin-top:14px;"><a href="${esc(appBase() + '/#bookings')}" style="color:#990033;font-weight:600;">Price and release in Pinpoint</a></p>`), `Cost in for ${b.ref}: ${made.map(o => o.label + ' ' + o.cost_amount + ' USD').join('; ')}`, b.client_id);
    res.send(pageShell(b.ref, `<div class="card"><h1>Thank you</h1><p class="muted">Your ${made.length === 1 ? 'cost' : made.length + ' options'} for ${esc(b.ref)} ${made.length === 1 ? 'is' : 'are'} with VelOzity.</p></div>`));
  });

  // the Command & Control layer over the dashboard data (booking_command.js)
  const COMMAND = require('./booking_command')({ db, log, getAnthropic, TYPE_LABEL, utilisation: (b) => utilisation(b), dayDiff: (a, b) => dayDiff(a, b), today: () => today() });
  // the daily digest per client (booking_digest.js): /digest/run (cron or staff), /digest/preview, /digest/status
  const DIGEST = require('./booking_digest')({ express, db, authenticateRequest, requireInternalOrg: (req, res, next) => orgType(req) === 'internal' ? next() : res.status(403).json({ error: 'internal_only' }), auditLog, writeOpLimiter, log, mail, mailCfg, rules: RULE, dashboardData, appBase, esc, getAnthropic, clients: () => { const q = (sql) => { try { return db.prepare(sql).all().map(x => x.client_id); } catch (_) { return []; } }; return [...new Set([...q('SELECT DISTINCT client_id FROM booking'), ...q('SELECT DISTINCT client_id FROM client_rule')])].filter(Boolean); } });
  router.use('/digest', DIGEST);
  // documents per supplier (booking_documents.js): /supplier (token pages) and /:id/documents
  const DOCS_ROUTER = require('./booking_documents')({ express, db, spine: SPINE, authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog, curClient, log, r2, mail, mailCfg, makeToken, appBase, apiBase, pageShell, esc, addrLine, event, load, forClient, datedPlan: (b) => datedPlan(b), getAnthropic, ops: () => OPS, who, RULE });
  DOCS = DOCS_ROUTER._internals; router.use(DOCS_ROUTER);
  // ── bookings ──
  // ?all=1 (VelOzity staff): every client's bookings in one list — the Quote Review queue
  function listFor(client, st, internal) {
    const rows = db.prepare(`SELECT * FROM booking WHERE client_id = ? ${st ? 'AND status = ?' : ''} ORDER BY CASE status WHEN 'released' THEN 0 WHEN 'requested' THEN 1 WHEN 'quoted' THEN 1 WHEN 'draft' THEN 2 WHEN 'confirmed' THEN 3 ELSE 4 END, COALESCE(goods_ready_date, created_at) DESC`).all(...(st ? [client, st] : [client]));
    const pk = db.prepare('SELECT booking_id, COUNT(*) n, MIN(ready_date) first_ready, SUM(CASE WHEN picked_up_at IS NOT NULL THEN 1 ELSE 0 END) done FROM booking_pickup WHERE client_id = ? GROUP BY booking_id').all(client); const pm = Object.fromEntries(pk.map(x => [x.booking_id, x]));
    const ln = db.prepare('SELECT booking_id, COUNT(*) n FROM booking_line WHERE client_id = ? GROUP BY booking_id').all(client); const lm = Object.fromEntries(ln.map(x => [x.booking_id, x.n]));
    let om = {}; try { om = Object.fromEntries(db.prepare('SELECT booking_id, COUNT(*) n, SUM(CASE WHEN price_amount IS NOT NULL THEN 1 ELSE 0 END) priced, SUM(hold) held FROM booking_option WHERE client_id = ? GROUP BY booking_id').all(client).map(x => [x.booking_id, x])); } catch (_) {}
    let dm = {}; try { dm = Object.fromEntries(db.prepare(`SELECT booking_id, SUM(required) required, SUM(CASE WHEN required = 1 AND status <> 'missing' THEN 1 ELSE 0 END) done FROM booking_document WHERE client_id = ? GROUP BY booking_id`).all(client).map(x => [x.booking_id, { required: x.required, done: x.done, complete: x.required > 0 && x.done === x.required }])); } catch (_) {}
    return rows.map(b => forClient({ ...b, equipment: J(b.equipment, []), delivery: J(b.delivery_json, null), delivery_json: undefined, pickups_n: (pm[b.id] || {}).n || 0, pickups_done: (pm[b.id] || {}).done || 0, lines_n: lm[b.id] || 0, documents: dm[b.id] || null, options_n: (om[b.id] || {}).n || 0, options_priced: (om[b.id] || {}).priced || 0, options_held: (om[b.id] || {}).held || 0 }, internal));
  }
  router.get('/', authenticateRequest, requireBookings, auditLog('view_bookings'), (req, res) => {
    const client = curClient(); const st = str(req.query.status);
    if (String(req.query.all || '') === '1' && req.bookingsInternal) {
      const clients = db.prepare(`SELECT client_id FROM client_capability WHERE capability = 'bookings' AND enabled = 1 AND client_id <> '__meta' ORDER BY client_id`).all().map(r => r.client_id);
      return res.json({ bookings: clients.flatMap(c => listFor(c, st, true)), internal: true, clients, all: true });
    }
    const rows = db.prepare(`SELECT * FROM booking WHERE client_id = ? ${st ? 'AND status = ?' : ''} ORDER BY CASE status WHEN 'released' THEN 0 WHEN 'requested' THEN 1 WHEN 'quoted' THEN 1 WHEN 'draft' THEN 2 WHEN 'confirmed' THEN 3 ELSE 4 END, COALESCE(goods_ready_date, created_at) DESC`).all(...(st ? [client, st] : [client]));
    const pk = db.prepare('SELECT booking_id, COUNT(*) n, MIN(ready_date) first_ready, SUM(CASE WHEN picked_up_at IS NOT NULL THEN 1 ELSE 0 END) done FROM booking_pickup WHERE client_id = ? GROUP BY booking_id').all(client); const pm = Object.fromEntries(pk.map(x => [x.booking_id, x]));
    const ln = db.prepare('SELECT booking_id, COUNT(*) n FROM booking_line WHERE client_id = ? GROUP BY booking_id').all(client); const lm = Object.fromEntries(ln.map(x => [x.booking_id, x.n]));
    let om = {}; try { om = Object.fromEntries(db.prepare('SELECT booking_id, COUNT(*) n, SUM(CASE WHEN price_amount IS NOT NULL THEN 1 ELSE 0 END) priced, SUM(hold) held FROM booking_option WHERE client_id = ? GROUP BY booking_id').all(client).map(x => [x.booking_id, x])); } catch (_) {}
    let dm = {}; try { dm = Object.fromEntries(db.prepare(`SELECT booking_id, SUM(required) required, SUM(CASE WHEN required = 1 AND status <> 'missing' THEN 1 ELSE 0 END) done FROM booking_document WHERE client_id = ? GROUP BY booking_id`).all(client).map(x => [x.booking_id, { required: x.required, done: x.done, complete: x.required > 0 && x.done === x.required }])); } catch (_) {}
    res.json({ bookings: rows.map(b => forClient({ ...b, equipment: J(b.equipment, []), delivery: J(b.delivery_json, null), delivery_json: undefined, pickups_n: (pm[b.id] || {}).n || 0, pickups_done: (pm[b.id] || {}).done || 0, lines_n: lm[b.id] || 0, documents: dm[b.id] || null, options_n: (om[b.id] || {}).n || 0, options_priced: (om[b.id] || {}).priced || 0, options_held: (om[b.id] || {}).held || 0 }, req.bookingsInternal)), internal: !!req.bookingsInternal });
  });
  // ── the dashboard: what is moving for this client, read from bookings and the containers carrying them ──
  // A booking links to its containers through the lane key the plan rows carry (pickup name || booking ref || mode),
  // which is how Transit Movements assigned them. Planned dates come from the booking's plan; actual dates from the
  // consignment's milestones (carrier tracking / the partner), the pickup from Receiving. Nothing here is typed twice.
  const CI = consignments || {};
  function linkedConsignments(client, b) {
    try {
      const keys = [...new Set(b.pickups.map(p => `${(p.address && (p.address.name || p.address.company)) || 'Pickup'}||${b.ref}||${b.mode}`))]; if (!keys.length) return [];
      const rows = db.prepare(`SELECT DISTINCT c.* FROM consignment c JOIN consignment_lane l ON l.consignment_uid = c.consignment_uid WHERE c.client_id = ? AND l.lane_key IN (${keys.map(() => '?').join(',')}) AND c.status <> 'cancelled'`).all(client, ...keys);
      return rows.map(c => { let sh = null, health = null, term = null; try { sh = CI.shape ? CI.shape(c) : null; term = CI.terminalFor ? CI.terminalFor(c.consignment_uid) : null; health = CI.statusOf && sh ? CI.statusOf(c, sh, term, today()) : null; } catch (_) {}
        const ms = Object.fromEntries(((sh && sh.milestones) || []).map(m => [m.stage, m]));
        return { uid: c.consignment_uid, reference: c.reference || null, carrier: c.carrier || null, vessel: c.vessel || null, size_ft: c.size_ft || null, eta_fc: sh && sh.eta_fc || null, health: health ? { key: health.key, label: health.label, why: health.why, held: !!health.held, late: health.late } : null,
          actual: { origin_cleared: act(ms.origin_cleared), departed: act(ms.departed), arrived: act(ms.arrived), dest_cleared: act(ms.dest_cleared), delivered: act(ms.fc_receipt) }, holds: term && term.holds || [], lfd: term && term.lfd || null }; });
    } catch (e) { (log || console).warn('[bookings] linked consignments', e.message); return []; }
  }
  const act = (m) => m && m.actual_at && m.state !== 'assumed' ? String(m.actual_at).slice(0, 10) : null;
  const today = () => new Date().toISOString().slice(0, 10);
  function pickedUp(client, b) {
    const marked = (b.pickups || []).map(p => p.picked_up_at && String(p.picked_up_at).slice(0, 10)).filter(Boolean).sort()[0] || null; if (marked) return marked;
    if (!b.week_start) return null;
    try { const pos = [...new Set(b.lines.map(l => l.po_number || b.ref))]; if (!pos.length) return null; const r = db.prepare(`SELECT MIN(COALESCE(received_at_local, received_at_utc)) d FROM receiving WHERE client_id = ? AND week_start = ? AND po_number IN (${pos.map(() => '?').join(',')})`).get(client, b.week_start, ...pos); return r && r.d ? String(r.d).slice(0, 10) : null; } catch (_) { return null; }
  }
  function track(b, plan, cons) {
    const P = Object.fromEntries((plan.stages || []).map(s => [s.key, s.date]));
    const first = (k) => cons.map(c => c.actual[k]).filter(Boolean).sort()[0] || null, last = (k) => cons.map(c => c.actual[k]).filter(Boolean).sort().slice(-1)[0] || null;
    const stages = [
      { key: 'pickup', label: 'Picked up', planned: P.pickup, actual: b._picked || null },
      { key: 'gate', label: b.mode === 'Air' ? 'At airport' : 'At port', planned: P.gate, actual: first('origin_cleared') },
      { key: 'depart', label: b.mode === 'Air' ? 'Flown' : 'Sailed', planned: P.depart, actual: first('departed') },
      { key: 'arrive', label: 'Arrived', planned: P.arrive, actual: last('arrived') },
      { key: 'cleared', label: 'Cleared', planned: P.cleared, actual: last('dest_cleared') },
      { key: 'delivered', label: 'Delivered', planned: P.delivered, actual: last('delivered') },
    ];
    // a later actual implies the earlier ones happened, whatever was recorded
    for (let i = stages.length - 1; i > 0; i--) if (stages[i].actual && !stages[i - 1].actual) stages[i - 1].actual = stages[i - 1].actual || stages[i].actual;
    const t = today(); let cur = stages.findIndex(s => !s.actual); if (cur === -1) cur = stages.length;
    stages.forEach((s, i) => { s.state = s.actual ? 'done' : i === cur ? 'next' : 'future'; s.overdue = !s.actual && s.planned && s.planned < t; });
    const expected = (cons.map(c => c.eta_fc).filter(Boolean).sort().slice(-1)[0]) || P.delivered || null;
    const needBy = plan.need_by || null; const deliveredAt = stages[5].actual;
    const vs = needBy && (deliveredAt || expected) ? dayDiff(needBy, deliveredAt || expected) : null;   // + = late
    return { stages, current: cur, expected_delivery: deliveredAt || expected, need_by: needBy, days_vs_need_by: vs, outlook: deliveredAt ? (vs != null && vs > 0 ? `delivered ${vs}d late` : 'delivered') : vs == null ? 'no need-by date' : vs > 0 ? `${vs}d behind` : vs < 0 ? `${-vs}d early` : 'on the day' };
  }
  // The booking page draws the same stages Transit Movements marks: an actual date wins over the plan, the stages
  // after the last actual re-plan from it (transit in calendar days, the rest in working days), and 'estimated'
  // is only true while nothing has happened yet. One source for the client's page, the API and Go.
  function withActuals(b, plan) {
    if (!plan || !plan.stages || !plan.stages.length) return plan;
    try {
      const cons = linkedConsignments(b.client_id, b); const picked = pickedUp(b.client_id, b); const T = track({ ...b, _picked: picked }, plan, cons);
      const A = Object.fromEntries(T.stages.map(s => [s.key, s])); const air = b.mode === 'Air'; const L = plan.legs || {};
      const keys = plan.stages.map(s => s.key); let lastActual = null, lastKey = null;
      for (const s of plan.stages) { const a = A[s.key]; s.planned = s.date; s.actual = a && a.actual || null; s.state = a && a.state || 'future'; if (s.actual) { lastActual = s.actual; lastKey = s.key; } }
      if (lastActual) {
        // re-plan what is still to come from the last thing that happened
        let from = lastActual, k = keys.indexOf(lastKey);
        for (let i = k + 1; i < plan.stages.length; i++) { const s = plan.stages[i];
          const next = s.key === 'gate' ? WD.addWorkdays(from, L.gate || (air ? 1 : 2), ORIGIN) : s.key === 'depart' ? WD.addWorkdays(from, L.depart || (air ? 1 : 3), ORIGIN) : s.key === 'arrive' ? addDays(from, plan.transit_days || 0) : s.key === 'cleared' ? WD.addWorkdays(from, L.cleared || (air ? 1 : 2)) : WD.addWorkdays(from, L.deliver || (air ? 1 : 3));
          s.date = s.actual || next; from = s.date; }
        for (const s of plan.stages) if (s.actual) s.date = s.actual;
        plan.estimated = false; plan.current = T.current; plan.expected_delivery = plan.stages[plan.stages.length - 1].date;
        const last = plan.stages[plan.stages.length - 1]; if (plan.need_by) { plan.late = last.date > plan.need_by; last.late = plan.late; last.need_by = plan.need_by; }
      }
      plan.outlook = T.outlook;
    } catch (e) { (log || console).warn('[bookings] plan actuals', e.message); }
    return plan;
  }
  // current coordinates for an address on a booking (the address book may have been corrected since)
  function coordsOf(client, a) { if (!a) return { lat: null, lng: null }; let r = null; try { if (a.id) r = db.prepare('SELECT lat, lng FROM client_address WHERE client_id = ? AND id = ?').get(client, a.id); } catch (_) {} const la = r && Number.isFinite(r.lat) ? r.lat : Number.isFinite(a.lat) ? a.lat : null, ln = r && Number.isFinite(r.lng) ? r.lng : Number.isFinite(a.lng) ? a.lng : null; return { lat: la, lng: ln }; }
  // The dashboard's data, for the page and for the daily digest (booking_digest.js) alike.
  async function dashboardData(client, internal) {
    const req = { bookingsInternal: !!internal };
    {
      const t = today();
      const rows = db.prepare(`SELECT id FROM booking WHERE client_id = ? AND status IN ('requested','quoted','released','confirmed') ORDER BY COALESCE(goods_ready_date, created_at)`).all(client).map(r => load(client, r.id));
      const items = []; const updates = []; const exceptions = [];
      const push = (kind, title, detail, next, owner, b) => exceptions.push({ kind, title, detail, next, owner, booking_id: b.id, ref: b.ref });
      for (const b of rows) {
        const plan = datedPlan(b); const cons = b.status === 'confirmed' ? linkedConsignments(client, b) : []; b._picked = b.status === 'confirmed' ? pickedUp(client, b) : null;
        const tr = b.status === 'confirmed' ? track(b, plan, cons) : null; const vis = forClient(b, req.bookingsInternal);
        const delivered = tr && tr.stages[5].actual;
        if (!(delivered && dayDiff(delivered, t) > 14)) items.push({ id: b.id, ref: b.ref, status: vis.status, mode: b.mode, load_type: b.load_type, equipment: b.equipment, units: b.units, cartons: b.cartons, cbm: b.cbm, goods_ready_date: b.goods_ready_date, need_by_date: b.need_by_date, week_start: b.week_start,
          origin: plan.origin, dest: plan.dest, pickups: b.pickups.map(p => ({ id: p.address && p.address.id, name: p.address && p.address.name, city: p.address && p.address.city, ready_date: p.ready_date, picked_up_at: p.picked_up_at || null, ...coordsOf(client, p.address) })), delivery: b.delivery && { id: b.delivery.id, name: b.delivery.name, city: b.delivery.city, ...coordsOf(client, b.delivery) }, lines: (b.lines || []).map(l => ({ po_number: l.po_number, sku_code: l.sku_code, description: l.description, product_type: l.product_type, units: l.units, cartons: l.cartons })), price_amount: vis.price_amount, revised_at: b.revised_at, released_at: b.released_at,
          plan: { late: plan.late, alternative: plan.alternative, ready_by: plan.ready_by, transit_days: plan.transit_days, transit_source: plan.transit_source }, track: tr, documents: b.status === 'confirmed' ? b.documents : null, containers: cons.map(c => ({ reference: c.reference, carrier: c.carrier, size_ft: c.size_ft, health: c.health, eta_fc: c.eta_fc, holds: c.holds })) });
        // updates: the booking's own client-visible events, newest first, plus container actuals
        for (const e of (vis.events || []).filter(e => e.detail !== 'created').slice(-4)) updates.push({ at: e.at, ref: b.ref, booking_id: b.id, text: e.detail || e.to_status, kind: 'booking' });
        for (const c of cons) for (const [k, v] of Object.entries(c.actual)) if (v) updates.push({ at: v, ref: b.ref, booking_id: b.id, text: `${{ origin_cleared: 'Origin cleared', departed: b.mode === 'Air' ? 'Flown' : 'Sailed', arrived: 'Arrived', dest_cleared: 'Cleared', delivered: 'Delivered' }[k]}${c.reference ? ' · ' + c.reference : ''}`, kind: 'milestone' });
        // exceptions: what is off plan or waiting on somebody, each with who moves it
        if (b.status === 'released') push('decision', 'Price ready to accept', `USD ${Number(b.price_amount || 0).toLocaleString()} · released ${String(b.released_at || '').slice(0, 10)}`, 'Accept the booking so pickups can be arranged', 'client', b);
        if (['requested', 'quoted'].includes(b.status)) { const hrs = RULE(client).pricing_hours; const since = (Date.now() - new Date(b.requested_at || b.created_at || t).getTime()) / 36e5; if (since > hrs) push('pricing', `Pricing past the ${hrs}-hour promise`, `requested ${String(b.requested_at || b.created_at || '').slice(0, 16).replace('T', ' ')} · ${Math.floor(since)} h ago`, 'VelOzity is on it — ask if you need it today', 'velozity', b); }
        if (plan.late && b.status !== 'confirmed') push('needby', `Lane misses the need-by date`, `lands ${(plan.stages || []).slice(-1)[0] && (plan.stages || []).slice(-1)[0].date}, needed ${plan.need_by}`, plan.alternative && plan.alternative.makes_it ? `${plan.alternative.mode} would land ${plan.alternative.delivered} — ask VelOzity to switch` : `Goods ready by ${plan.ready_by} would make it`, 'client', b);
        if (tr) {
          const s = tr.stages;
          if (s[0].overdue && !s[0].actual) push('pickup', 'Pickup not recorded', `planned ${s[0].planned}, ${dayDiff(s[0].planned, t)} days ago`, 'VelOzity is chasing the partner for the pickup', 'partner', b);
          if (b.documents && b.documents.required && !b.documents.complete && !s[2].actual && s[2].planned && dayDiff(t, s[2].planned) <= RULE(client).docs_lead_days) push('documents', `${b.documents.missing} of ${b.documents.required} documents still missing`, `${s[2].label.toLowerCase()} planned ${s[2].planned}${(b.documents.by_pickup || []).filter(x => x.done < x.required).map(x => ` · ${x.supplier_name || 'pickup'} ${x.done}/${x.required}`).join('')}`, 'The supplier uploads them through the link VelOzity sent — or upload them here', 'client', b);
          if (s[0].actual && !cons.length && dayDiff(s[0].actual, t) >= 3) push('container', 'Container not advised', `picked up ${s[0].actual}, no container number yet`, 'VelOzity is chasing the partner for the number', 'partner', b);
          for (const c of cons) if (c.health && c.health.held) push('hold', `Held at the terminal${c.reference ? ' · ' + c.reference : ''}`, c.health.why, 'VelOzity is working the release with the partner', 'velozity', b);
          if (tr.days_vs_need_by != null && tr.days_vs_need_by > 0 && !delivered) push('late', `${tr.days_vs_need_by} day${tr.days_vs_need_by === 1 ? '' : 's'} behind the need-by date`, `expected ${tr.expected_delivery}, needed ${tr.need_by}`, 'VelOzity will confirm the revised delivery day', 'velozity', b);
        }
      }
      // ── the product layer: what is moving, by product ──
      // Lines on live bookings, bucketed by where their booking is: asked (not yet confirmed) → to pick up →
      // on the way → landing (arrives within 7 days) → delivered. Late-by-product and the reason come from the
      // Products engine (plan rows the confirmed bookings wrote), so the two pages never disagree.
      const stageOf = (it) => { const tr = it.track; if (!tr) return it.status === 'released' ? 'asked' : 'asked'; if (tr.stages[5].actual) return 'delivered'; if (tr.stages[2].actual) { const exp = tr.expected_delivery; return exp && dayDiff(t, exp) <= 7 ? 'landing' : 'on_the_way'; } return 'to_pick_up'; };
      const byStage = { asked: { units: 0, products: new Set(), bookings: 0 }, to_pick_up: { units: 0, products: new Set(), bookings: 0 }, on_the_way: { units: 0, products: new Set(), bookings: 0 }, landing: { units: 0, products: new Set(), bookings: 0 }, delivered: { units: 0, products: new Set(), bookings: 0 } };
      const byProduct = {};
      for (const b of rows) { const it = items.find(i => i.id === b.id); if (!it) continue; const stg = stageOf(it); byStage[stg].bookings++;
        for (const l of b.lines) { const pk = (l.sku_code || '').toUpperCase() || (l.description || '').toLowerCase() || 'line'; byStage[stg].units += l.units || 0; byStage[stg].products.add(pk);
          const p = byProduct[pk] || (byProduct[pk] = { key: pk, sku_code: l.sku_code || null, description: l.description || null, product_type: l.product_type || 'other', brand: l.brand || null, units: 0, by_stage: {}, bookings: new Set(), landing_date: null, late_units: 0, reason: null });
          p.units += l.units || 0; p.by_stage[stg] = (p.by_stage[stg] || 0) + (l.units || 0); p.bookings.add(b.ref);
          if ((stg === 'landing' || stg === 'on_the_way') && it.track && it.track.expected_delivery && (!p.landing_date || it.track.expected_delivery < p.landing_date)) p.landing_date = it.track.expected_delivery; } }
      let lateByProduct = [], reasons = [];
      try { if (PRODUCTS_STATUS && PRODUCTS_STATUS.collect) { const from = addDays(t, -56), to = addDays(t, 56); const ps = PRODUCTS_STATUS.collect(client, { from, to, status: 'delayed' });
        const g = {}; for (const i of ps.items || []) { if (!(i.days_late > 0)) continue; const k = i.product_key || i.sku || i.description; const x = g[k] || (g[k] = { key: k, sku_code: i.sku, description: i.description, category: i.category, units: 0, lines: 0, days_late: 0, reason: i.reason || null, booking_ref: i.booking_ref || null }); x.units += i.planned_units || 0; x.lines++; x.days_late = Math.max(x.days_late, i.days_late || 0); if (!x.reason && i.reason) x.reason = i.reason; }
        lateByProduct = Object.values(g).sort((a, b2) => b2.units - a.units).slice(0, 8); reasons = (ps.reasons || []).slice(0, 5); } } catch (e) { (log || console).warn('[bookings] dashboard products', e.message); }
      const productLayer = { by_stage: Object.fromEntries(Object.entries(byStage).map(([k, v]) => [k, { units: v.units, products: v.products.size, bookings: v.bookings }])),
        landing: Object.values(byProduct).filter(p => (p.by_stage.landing || 0) > 0).sort((a, b2) => (a.landing_date || '').localeCompare(b2.landing_date || '') || b2.units - a.units).slice(0, 10).map(p => ({ ...p, bookings: [...p.bookings] })),
        top: Object.values(byProduct).sort((a, b2) => b2.units - a.units).slice(0, 10).map(p => ({ ...p, bookings: [...p.bookings] })), products: Object.keys(byProduct).length, late: lateByProduct, reasons };
      updates.sort((a, b2) => String(b2.at).localeCompare(String(a.at)));
      const confirmed = items.filter(i => i.track); const inTransit = confirmed.filter(i => i.track.stages[2].actual && !i.track.stages[5].actual); const behind = confirmed.filter(i => i.track.days_vs_need_by > 0 && !i.track.stages[5].actual);
      const payload = ({ today: t, client, items, updates: updates.slice(0, 20), exceptions, products: productLayer,
        tiles: { awaiting_price: items.filter(i => i.status === 'requested').length, to_accept: items.filter(i => i.status === 'released').length, in_transit: inTransit.length, behind: behind.length, worst_days: Math.max(0, ...behind.map(i => i.track.days_vs_need_by)), units_in_transit: inTransit.reduce((a, i) => a + (i.units || 0), 0), containers_in_transit: inTransit.reduce((a, i) => a + (i.containers.length || (i.equipment || []).reduce((x, e) => x + (e.qty || 1), 0)), 0), delivered_30d: confirmed.filter(i => i.track.stages[5].actual && dayDiff(i.track.stages[5].actual, t) <= 30).length } });
      try { await COMMAND.enrich(client, payload, { rows }); } catch (e) { (log || console).warn('[bookings] command layer', e.message); }
      return payload;
    }
  }
  // ── Products overview: the shelf for a bookings client — one card per product across live bookings ──
  // Joins the catalogue (client_product: photo, HS code, carton data) to the lines on requested/accepted
  // bookings and to what landed in the last 30 days. States are the dashboard's five, per booking.
  const STATE_RANK = { late: 4, at_risk: 3, not_accepted: 2, booked: 1, on_time: 0 };
  async function productsOverview(client, internal) {
    const t = today(); const d = await dashboardData(client, internal); const wkEnd = addDays(mondayOf(t), 6);
    const cat = db.prepare('SELECT * FROM client_product WHERE client_id = ?').all(client); const byKey = {}; for (const c of cat) (byKey[c.product_key] = byKey[c.product_key] || []).push(c);
    const prods = {}; const sup = (it, l) => { const p = (it.pickups || []).find(x => x.id === l.pickup_id) || (it.pickups || [])[0]; return p ? p.name : null; };
    const get = (l) => { const k = PRODUCTS.productKey(l); if (!prods[k]) { const cs = byKey[k] || []; const c0 = cs.find(c => c.photo_key) || cs[0] || {};
      prods[k] = { key: k, sku_code: l.sku_code || c0.sku_code || null, description: l.description || c0.description || null, product_type: l.product_type || c0.product_type || 'other', brand: c0.brand || null, hs_code: c0.hs_code || null, unit_value: c0.unit_value ?? null, value_currency: c0.value_currency || null, units_per_carton: c0.units_per_carton ?? null, cbm_per_carton: c0.cbm_per_carton ?? null, kg_per_carton: c0.kg_per_carton ?? null, photo_key: c0.photo_key || null, in_catalogue: cs.length > 0, suppliers: new Set(cs.map(c => c.supplier_name).filter(Boolean)),
        requested: 0, booked: 0, in_transit: 0, landing_week: 0, landed_30d: 0, late: 0, worst: null, bookings: [] }; } return prods[k]; };
    const stageOf = (it) => { const tr = it.track; if (!tr) return it.status === 'released' ? 'price ready to accept' : it.status === 'quoted' || it.status === 'requested' ? 'being priced' : it.status; if (tr.stages[5].actual) return 'delivered ' + tr.stages[5].actual; const c = tr.current; return c > 0 ? tr.stages[c - 1].label.toLowerCase() : 'to pick up ' + (tr.stages[0].planned || ''); };
    for (const it of d.items) { const tr = it.track; const delivered = tr && tr.stages[5].actual; const transit = tr && tr.stages[2].actual && !delivered; const landing = tr && !delivered && tr.expected_delivery && tr.expected_delivery >= t && tr.expected_delivery <= wkEnd;
      for (const l of it.lines || []) { const p = get(l); const u = l.units || 0; const sn = sup(it, l); if (sn) p.suppliers.add(sn);
        if (it.state === 'not_accepted') p.requested += u; else if (!delivered) p.booked += u; if (transit) p.in_transit += u; if (landing) p.landing_week += u; if (delivered && dayDiff(delivered, t) <= 30) p.landed_30d += u; if (it.state === 'late') p.late += u;
        if (!delivered && (p.worst == null || STATE_RANK[it.state] > STATE_RANK[p.worst])) p.worst = it.state;
        p.bookings.push({ id: it.id, ref: it.ref, state: delivered ? 'delivered' : it.state, stage: stageOf(it), eta: tr ? tr.expected_delivery : null, need_by: it.need_by_date, units: u, cartons: l.cartons || null, po_number: l.po_number || null, supplier: sn, mode: it.mode, containers: (it.containers || []).map(c => c.reference).filter(Boolean) }); } }
    // what landed 15–30 days ago is past the dashboard's window: pick it up from the confirmed bookings directly
    const seen = new Set(d.items.map(i => i.id));
    for (const r of db.prepare(`SELECT id FROM booking WHERE client_id = ? AND status = 'confirmed'`).all(client)) { if (seen.has(r.id)) continue; const b = load(client, r.id); const plan = datedPlan(b); const cons = linkedConsignments(client, b); b._picked = pickedUp(client, b); const tr = track(b, plan, cons); const dl = tr.stages[5].actual; if (!dl || dayDiff(dl, t) > 30) continue;
      for (const l of b.lines || []) { const p = get(l); p.landed_30d += l.units || 0; const pk = b.pickups.find(x => x.id === l.pickup_id) || b.pickups[0]; p.bookings.push({ id: b.id, ref: b.ref, state: 'delivered', stage: 'delivered ' + dl, eta: dl, need_by: b.need_by_date, units: l.units || 0, cartons: l.cartons || null, po_number: l.po_number || null, supplier: pk && pk.address && pk.address.name || null, mode: b.mode, containers: cons.map(c => c.reference).filter(Boolean) }); } }
    // catalogue-only products (uploaded, never booked) still sit on the shelf, quiet
    for (const c of cat) { if (prods[c.product_key]) continue; const p = get({ sku_code: c.sku_code, description: c.description, product_type: c.product_type }); if (c.supplier_name) p.suppliers.add(c.supplier_name); }
    const list = await Promise.all(Object.values(prods).map(async p => ({ ...p, photo_key: undefined, photo_url: await PRODUCTS.photoUrl(p.photo_key), suppliers: [...p.suppliers].sort(), type_label: TYPE_LABEL[p.product_type] || p.product_type, worst: p.worst || (p.requested ? 'not_accepted' : null), live: p.requested + p.booked })));
    list.sort((a, b) => (STATE_RANK[b.worst] ?? -1) - (STATE_RANK[a.worst] ?? -1) || b.live - a.live || String(a.description || a.sku_code).localeCompare(String(b.description || b.sku_code)));
    const sum = (k) => list.reduce((a, p) => a + p[k], 0);
    return { today: t, products: list, categories: d.categories, tiles: { products: list.filter(p => p.live > 0).length, units_booked: sum('booked'), units_requested: sum('requested'), in_transit: sum('in_transit'), landing_week: sum('landing_week'), landed_30d: sum('landed_30d'), late: sum('late') }, suppliers: [...new Set(list.flatMap(p => p.suppliers))].sort(), internal: !!internal };
  }
  router.get('/products/overview', authenticateRequest, requireBookings, auditLog('view_products_overview'), async (req, res) => {
    try { res.json(await productsOverview(curClient(), req.bookingsInternal)); }
    catch (e) { (log || console).error('[bookings] products overview', e); res.status(500).json({ error: String(e.message || e) }); }
  });
  router.get('/dashboard', authenticateRequest, requireBookings, auditLog('view_bookings_dashboard'), async (req, res) => {
    try { res.json(await dashboardData(curClient(), req.bookingsInternal)); }
    catch (e) { (log || console).error('[bookings] dashboard', e); res.status(500).json({ error: String(e.message || e) }); }
  });

  // ── pickups: every collection across live bookings, with where it stands ──
  // state: collected on the goods-ready day → on_time; collected after it → late; not collected and the
  // day has passed → at_risk; still to come → booked. VelOzity marks a collection; the client sees it.
  function pickupRows(client) {
    const t = today(); const rows = db.prepare(`SELECT id FROM booking WHERE client_id = ? AND status IN ('released','confirmed') ORDER BY COALESCE(goods_ready_date, created_at)`).all(client).map(r => load(client, r.id));
    const out = [];
    for (const b of rows) { const docs = b.documents && b.documents.by_pickup ? Object.fromEntries(b.documents.by_pickup.map(x => [x.pickup_id, x])) : {}; const scan = b.status === 'confirmed' ? pickedUp(client, { ...b, pickups: [] }) : null;
      for (const p of b.pickups) { const lines = b.lines.filter(l => (l.pickup_id || b.pickups[0].id) === p.id); const collected = p.picked_up_at ? String(p.picked_up_at).slice(0, 10) : (b.pickups.length === 1 ? scan : null);
        const state = b.status !== 'confirmed' ? 'not_accepted' : collected ? (p.ready_date && collected > p.ready_date ? 'late' : 'on_time') : (p.ready_date && p.ready_date < t ? 'at_risk' : 'booked');
        out.push({ id: p.id, booking_id: b.id, ref: b.ref, booking_status: b.status, mode: b.mode, seq: p.seq, supplier: p.address && (p.address.name || p.address.company) || 'Pickup', city: p.address && p.address.city, country: p.address && p.address.country, contact: p.address && [p.address.contact_name, p.address.contact_phone].filter(Boolean).join(' · ') || null, contact_email: p.address && p.address.contact_email || null,
          ready_date: p.ready_date, ready_note: p.ready_note, collected_at: collected, collected_note: p.picked_up_note || null, collected_source: p.picked_up_at ? 'marked' : collected ? 'receiving' : null, days_vs_ready: collected && p.ready_date ? dayDiff(p.ready_date, collected) : null,
          units: lines.reduce((a, l) => a + (l.units || 0), 0), cartons: lines.reduce((a, l) => a + (l.cartons || 0), 0), cbm: Math.round(lines.reduce((a, l) => a + (l.cbm || 0), 0) * 100) / 100, lines: lines.map(l => ({ po_number: l.po_number, sku_code: l.sku_code, description: l.description, units: l.units, cartons: l.cartons })),
          documents: docs[p.id] ? { required: docs[p.id].required, done: docs[p.id].done, complete: docs[p.id].required > 0 && docs[p.id].done >= docs[p.id].required } : null, state, need_by_date: b.need_by_date, week_start: b.week_start }); } }
    return out.sort((a, b2) => String(a.ready_date || '9').localeCompare(String(b2.ready_date || '9')) || a.ref.localeCompare(b2.ref));
  }
  function pickupsPage(client) {
    const t = today(); const rows = pickupRows(client); const wk = (d) => { const x = new Date(d + 'T00:00:00Z'); x.setUTCDate(x.getUTCDate() - ((x.getUTCDay() + 6) % 7)); return x.toISOString().slice(0, 10); }; const thisWeek = wk(t);
      const conf = rows.filter(r => r.booking_status === 'confirmed'); const done = conf.filter(r => r.collected_at); const last30 = done.filter(r => dayDiff(r.collected_at, t) <= 30);
    return { today: t, pickups: rows, tiles: { due_this_week: conf.filter(r => !r.collected_at && r.ready_date && wk(r.ready_date) === thisWeek).length, overdue: conf.filter(r => r.state === 'at_risk').length, collected_30d: last30.length, on_the_day_pct: last30.length ? Math.round(last30.filter(r => r.days_vs_ready != null && r.days_vs_ready <= 0).length / last30.length * 100) : null, avg_slip_days: last30.length ? Math.round(last30.reduce((a, r) => a + Math.max(0, r.days_vs_ready || 0), 0) / last30.length * 10) / 10 : null, awaiting_acceptance: rows.filter(r => r.booking_status !== 'confirmed').length }, suppliers: [...new Set(rows.map(r => r.supplier))].sort() };
  }
  pickupRows.page = pickupsPage;
  router.get('/pickups', authenticateRequest, requireBookings, auditLog('view_pickups'), (req, res) => {
    try { res.json({ ...pickupsPage(curClient()), internal: !!req.bookingsInternal }); }
    catch (e) { (log || console).error('[bookings] pickups', e); res.status(500).json({ error: String(e.message || e) }); }
  });
  function markCollected(client, b, pid, body, w) {
    const p = b.pickups.find(x => x.id === pid); if (!p) return { status: 404, body: { error: 'pickup_not_found' } }; if (b.status !== 'confirmed') return { status: 409, body: { error: 'wrong_state', message: 'Only a confirmed booking can be collected.' } };
    const x = body || {}; const clear = x.collected === false || x.clear === true; const d = clear ? null : (isYmd(str(x.date)) ? str(x.date) : today()); if (!clear && d > today()) return { status: 400, body: { error: 'future', message: 'A collection cannot be in the future.' } };
    db.prepare('UPDATE booking_pickup SET picked_up_at = ?, picked_up_note = ? WHERE id = ? AND client_id = ?').run(d, clear ? null : (str(x.note).slice(0, 300) || null), p.id, client);
    event(client, b.id, w, b.status, b.status, clear ? `collection at ${p.address && p.address.name} cleared` : `collected at ${p.address && p.address.name} on ${d}${p.ready_date && d > p.ready_date ? ` (${dayDiff(p.ready_date, d)} d after goods-ready)` : ''}${str(x.note) ? ' · ' + str(x.note).slice(0, 120) : ''}`);
    return { status: 200, body: { ok: true, pickup: pickupRows(client).find(r => r.id === p.id) || { id: p.id, collected_at: d }, booking: forClient(load(client, b.id), true) } };
  }
  router.post('/:id/pickups/:pid/collected', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_pickup_collected'), (req, res) => {
    const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const out = markCollected(client, b, req.params.pid, req.body, who(req)); res.status(out.status).json(out.body);
  });
  // ── Operations: container / AWB, tracking, milestones (booking_ops.js) — staff write, clients read ──
  const OPS = require('./booking_ops')({ db, log, CI, T49: deps.t49 || null, docs: () => DOCS, RULE, charges: () => CHARGES, load, datedPlan: (b) => datedPlan(b), linkedConsignments: (c, b) => linkedConsignments(c, b), track: (b, p, c) => track(b, p, c), pickedUp: (c, b) => pickedUp(c, b), event, today: () => today(), dayDiff: (a, b) => dayDiff(a, b), mondayOf, pickupRows, markCollected, coordsOf: (c, a) => coordsOf(c, a), progressOf: (it, t) => COMMAND.progressOf(it, t) , onDelivered: (c, id) => { try { if (router._internals && router._internals.onDelivered) router._internals.onDelivered(c, id); } catch (e) { (log || console).warn('[bookings] on delivered', e.message); } } });
  // Performance (Reports & Insights): twelve months of what was measured — booking_performance.js
  const PERF = require('./booking_performance')({ db, load, datedPlan: (b) => datedPlan(b), linkedConsignments: (c, b) => linkedConsignments(c, b), track: (b, p, c) => track(b, p, c), pickedUp: (c, b) => pickedUp(c, b), pickupRows: (c) => pickupRows(c), utilisation: (b) => utilisation(b), dayDiff: (a, b) => dayDiff(a, b), today: () => today(), TYPE_LABEL });
  PERF.mount(router, authenticateRequest, requireBookings, auditLog, curClient, log);
  router.get('/ops', authenticateRequest, requireBookings, auditLog('view_ops'), (req, res) => { try { res.json({ bookings: OPS.list(curClient()), today: today(), internal: !!req.bookingsInternal }); } catch (e) { (log || console).error('[bookings] ops', e); res.status(500).json({ error: String(e.message || e) }); } });
  router.get('/:id/ops', authenticateRequest, requireBookings, (req, res) => { const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); try { res.json({ ops: OPS.view(client, b), internal: !!req.bookingsInternal }); } catch (e) { (log || console).error('[bookings] ops view', e); res.status(500).json({ error: String(e.message || e) }); } });
  router.post('/:id/ops/link', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_ops_link'), async (req, res) => { const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); try { const out = await OPS.linkAndTrack(client, b, req.body, who(req)); res.status(out.status).json(out.body); } catch (e) { (log || console).error('[bookings] ops link', e); res.status(500).json({ error: String(e.message || e) }); } });
  router.post('/:id/ops/milestone', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_ops_milestone'), (req, res) => { const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); try { const out = OPS.milestone(client, b, req.body, who(req)); res.status(out.status).json(out.body); } catch (e) { (log || console).error('[bookings] ops milestone', e); res.status(500).json({ error: String(e.message || e) }); } });
  // The link in the charge email: one click acknowledges, no sign-in. One use, 14 days; a used or expired link says so.
  router.get('/charge-ack', (req, res) => {
    try {
      const tok = db.prepare(`SELECT * FROM booking_token WHERE token = ? AND purpose LIKE 'charge_ack:%'`).get(str(req.query.token));
      const page = (title, body) => res.status(200).send(pageShell(title, `<div class="card"><h1>${title}</h1>${body}</div>`));
      if (!tok) return res.status(404).send(pageShell('Link', `<div class="card"><h1>This link is not valid</h1><p>Open the booking in Pinpoint, or reply to the email and we will record it for you.</p></div>`));
      if (tok.expires_at < now()) return res.status(410).send(pageShell('Link', `<div class="card"><h1>This link has expired</h1><p>Reply to the email and we will send a fresh one.</p></div>`));
      const b = load(tok.client_id, tok.booking_id); const cid = tok.purpose.slice('charge_ack:'.length); const c = b && CHARGES.get(tok.client_id, cid);
      if (!b || !c) return res.status(404).send(pageShell('Link', `<div class="card"><h1>This link is not valid</h1></div>`));
      const money = 'USD ' + Number(c.amount).toLocaleString(undefined, { minimumFractionDigits: 0, maximumFractionDigits: 2 });
      if (c.status === 'acknowledged') return page('Already acknowledged', `<p><b>${esc(b.ref)}</b> · ${esc(c.label)} · ${money}</p><p>Thank you — nothing more to do.</p>`);
      if (tok.used_at) return page('This link was already used', `<p>The charge on <b>${esc(b.ref)}</b> is recorded.</p>`);
      const cfg = mailCfg(tok.client_id); const whoAck = 'email:' + (Array.isArray(cfg.client_to) ? cfg.client_to[0] : (cfg.client_to || 'client'));
      const r = CHARGES.acknowledge(tok.client_id, b, cid, { user: whoAck, role: 'client' }); if (r.error) return page('Could not record it', `<p>Open the booking in Pinpoint, or reply to the email.</p>`);
      db.prepare('UPDATE booking_token SET used_at = ? WHERE token = ?').run(now(), tok.token);
      return page('Acknowledged', `<p><b>${esc(b.ref)}</b> · ${esc(c.label)} · ${money}</p><p>Recorded against the booking. It will appear on the invoice for this shipment. Thank you.</p>`);
    } catch (e) { (log || console).error('[bookings] charge-ack', e); res.status(500).send(pageShell('Link', `<div class="card"><h1>Something went wrong</h1><p>Reply to the email and we will record it for you.</p></div>`)); }
  });
  router.get('/:id', authenticateRequest, requireBookings, (req, res) => { const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); let de = null; try { de = dutyEstimate(client, b); } catch (e) { (log || console).warn('[bookings] duty estimate', e.message); } let ge = null, bl = []; if (req.bookingsInternal) { ge = gstEstimate(client, b); bl = ['requested', 'quoted'].includes(b.status) ? releaseBlockers(client, b) : []; } res.json({ booking: forClient(b, req.bookingsInternal), submit_errors: submitErrors(b), duty_estimate: de, gst_estimate: ge, release_blockers: bl }); });

  router.post('/', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_create'), async (req, res) => {
    try {
      const client = curClient(); const { out, errs } = readBody(req.body || {}, client); if (errs.length) return res.status(400).json({ error: 'invalid', message: errs.join('; ') });
      const bid = id('bk'); const ref = nextRef(client);
      db.prepare('INSERT INTO booking (id, client_id, ref, status, created_by) VALUES (?,?,?,?,?)').run(bid, client, ref, 'draft', who(req).user);
      writeBooking(client, bid, out); event(client, bid, who(req), null, 'draft', 'created');
      let b = load(client, bid); let notify = null;
      if (req.body && req.body.submit) { const se = submitErrors(b); if (se.length) return res.status(400).json({ error: 'incomplete', message: 'Still needed: ' + se.join(', '), booking: forClient(b, req.bookingsInternal) });
        db.prepare('UPDATE booking SET status = ?, requested_at = ?, updated_at = ? WHERE id = ?').run('requested', now(), now(), bid); event(client, bid, who(req), 'draft', 'requested', 'submitted'); b = load(client, bid); notify = await notifyRequested(client, b, req); b = load(client, bid); }
      res.status(201).json({ booking: forClient(b, req.bookingsInternal), notify: req.bookingsInternal ? notify : undefined, submit_errors: submitErrors(b) });
    } catch (e) { (log || console).error('[bookings] create', e); res.status(500).json({ error: String(e.message || e) }); }
  });
  // What an edit changed that a price depends on — in words, for the history and the revised cost request.
  // A driver note or a PO number is not here on purpose: those do not move the price.
  function freightDiff(ex, out) {
    const d = []; const eq = (e) => (e || []).map(x => x.qty + '×' + x.size_ft).join(', ') || 'none';
    const modeA = ex.mode + (ex.load_type ? ' ' + ex.load_type : ''), modeB = out.mode + (out.load_type ? ' ' + out.load_type : '');
    if (modeA !== modeB) d.push(`mode ${modeA} → ${modeB}`);
    if (eq(ex.equipment) !== eq(out.equipment)) d.push(`containers ${eq(ex.equipment)} → ${eq(out.equipment)}`);
    if ((ex.origin_port || '') !== (out.origin_port || '') || (ex.dest_port || '') !== (out.dest_port || '')) d.push(`ports ${ex.origin_port || '?'} → ${ex.dest_port || '?'} becomes ${out.origin_port || '?'} → ${out.dest_port || '?'}`);
    if ((ex.goods_ready_date || '') !== (out.goods_ready_date || '')) d.push(`goods ready ${ex.goods_ready_date || '—'} → ${out.goods_ready_date || '—'}`);
    if ((ex.need_by_date || '') !== (out.need_by_date || '')) d.push(`needed by ${ex.need_by_date || '—'} → ${out.need_by_date || '—'}`);
    const pk = (ps) => ps.map(p => (p.address && p.address.name) || p.address_id || '?').join(' · ');
    if (pk(ex.pickups) !== pk(out.pickups)) d.push(`pickups ${pk(ex.pickups) || 'none'} → ${pk(out.pickups) || 'none'}`);
    if (((ex.delivery && ex.delivery.name) || '') !== (((out.delivery_json && JSON.parse(out.delivery_json)) || {}).name || '')) d.push(`delivery → ${(((out.delivery_json && JSON.parse(out.delivery_json)) || {}).name) || 'none'}`);
    const n = (v) => Number(v) || 0; const r1 = (v) => Math.round(n(v) * 10) / 10;
    if (n(ex.units) !== n(out.units)) d.push(`units ${n(ex.units).toLocaleString()} → ${n(out.units).toLocaleString()}`);
    if (n(ex.cartons) !== n(out.cartons)) d.push(`cartons ${n(ex.cartons)} → ${n(out.cartons)}`);
    if (r1(ex.weight_kg) !== r1(out.weight_kg)) d.push(`weight ${r1(ex.weight_kg)} → ${r1(out.weight_kg)} kg`);
    if (r1(ex.cbm) !== r1(out.cbm)) d.push(`volume ${r1(ex.cbm)} → ${r1(out.cbm)} cbm`);
    return d;
  }
  router.put('/:id', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_update'), async (req, res) => {
    try {
      const client = curClient(); const ex = load(client, req.params.id); if (!ex) return res.status(404).json({ error: 'not_found' });
      if (!['draft', 'requested', 'quoted', 'released'].includes(ex.status) && !req.bookingsInternal) return res.status(409).json({ error: 'locked', message: `A ${ex.status} booking cannot be edited. Ask VelOzity.` });
      if (ex.status === 'confirmed' && req.bookingsInternal) return res.status(409).json({ error: 'locked', message: 'Confirmed bookings are the plan. Cancel and rebook to change them.' });
      const { out, errs } = readBody(req.body || {}, client); if (errs.length) return res.status(400).json({ error: 'invalid', message: errs.join('; ') });
      const diff = ['requested', 'quoted', 'released'].includes(ex.status) ? freightDiff(ex, out) : [];
      writeBooking(client, ex.id, out);
      let notify = null;
      if (diff.length) {
        // The freight changed after submission: whatever price was on it no longer applies. Back to Requested,
        // the old price kept in the history, and the partner and VelOzity asked again with what changed.
        db.prepare('UPDATE booking_option SET price_amount = NULL, price_lines = NULL, margin_pct = NULL, priced_at = NULL, released_at = NULL, updated_at = ? WHERE booking_id = ? AND accepted = 0').run(now(), ex.id); db.prepare('UPDATE booking SET pulse_note_client = NULL, pulse_note_client_edited = 0 WHERE id = ?').run(ex.id);
        db.prepare('UPDATE booking SET status = ?, price_amount = NULL, price_note = NULL, quoted_at = NULL, quoted_by = NULL, released_at = NULL, released_by = NULL, revised_at = ?, updated_at = ? WHERE id = ?').run('requested', now(), now(), ex.id);
        event(client, ex.id, who(req), ex.status, 'requested', `changed after submission: ${diff.join('; ')}${ex.price_amount != null ? ` · price USD ${ex.price_amount} withdrawn` : ''}`);
        notify = await notifyRequested(client, load(client, ex.id), req, diff);
      } else event(client, ex.id, who(req), ex.status, ex.status, 'edited');
      const b = load(client, ex.id);
      res.json({ booking: forClient(b, req.bookingsInternal), submit_errors: submitErrors(b), revised: diff.length ? diff : undefined, notify: req.bookingsInternal ? notify : undefined });
    } catch (e) { res.status(500).json({ error: String(e.message || e) }); }
  });
  // ── split: one booking is one mode and one delivery, so the air part, or the second drop, becomes its own booking ──
  // Lines ticked move across (a confirmed booking is the plan, so from one of those they are copied, never moved);
  // nothing ticked copies everything (a second delivery of the same goods). Pickups, dates and notes carry over;
  // ports switch to the sister airport/seaport when the mode changes. The new booking is a draft to finish and submit.
  router.post('/:id/split', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_split'), (req, res) => {
    try {
      const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' });
      if (b.status === 'cancelled') return res.status(409).json({ error: 'cancelled', message: 'A cancelled booking cannot be split.' });
      const body = req.body || {}; const mode = body.mode === 'Air' ? 'Air' : body.mode === 'Sea' ? 'Sea' : b.mode; const sw = mode !== b.mode;
      const ids = Array.isArray(body.line_ids) ? body.line_ids.map(String) : []; const chosen = ids.length ? b.lines.filter(l => ids.includes(l.id)) : b.lines;
      if (ids.length && !chosen.length) return res.status(400).json({ error: 'lines', message: 'None of those lines are on this booking.' });
      const move = ids.length > 0 && b.status !== 'confirmed' && chosen.length < b.lines.length;
      const port = (c) => sw ? (SISTER[c] || null) : c;
      const payload = { mode, load_type: mode === 'Sea' ? (b.load_type || 'FCL') : null, equipment: mode === 'Sea' && !sw ? b.equipment : (mode === 'Sea' ? [{ size_ft: '40HQ', qty: 1 }] : []),
        need_by_date: body.need_by_date && isYmd(body.need_by_date) ? body.need_by_date : b.need_by_date, delivery_date: b.delivery_date, origin_port: port(b.origin_port), dest_port: port(b.dest_port), notes: b.notes,
        delivery_address_id: str(body.delivery_address_id) || b.delivery_address_id || null, delivery: str(body.delivery_address_id) ? null : b.delivery,
        pickups: b.pickups.map(p => ({ id: p.id, address_id: p.address_id, address: p.address, ready_date: p.ready_date, ready_note: p.ready_note })),
        lines: chosen.map(l => ({ ...l })) };
      const { out, errs } = readBody(payload, client); if (errs.length) return res.status(400).json({ error: 'invalid', message: errs.join('; ') });
      const nid = id('bk'); const ref = nextRef(client);
      db.prepare('INSERT INTO booking (id, client_id, ref, status, created_by, split_from) VALUES (?,?,?,?,?,?)').run(nid, client, ref, 'draft', who(req).user, b.ref);
      writeBooking(client, nid, out); event(client, nid, who(req), null, 'draft', `split from ${b.ref}${sw ? ' as ' + mode : ''}${move ? ' · ' + chosen.length + ' line' + (chosen.length === 1 ? '' : 's') + ' moved' : ' · lines copied'}`);
      if (move) { const keep = b.lines.filter(l => !ids.includes(l.id)); const { out: o2 } = readBody({ ...b, delivery: b.delivery, delivery_address_id: null, pickups: b.pickups.map(p => ({ id: p.id, address_id: p.address_id, address: p.address, ready_date: p.ready_date, ready_note: p.ready_note })), lines: keep }, client);
        writeBooking(client, b.id, o2); event(client, b.id, who(req), b.status, b.status, `${chosen.length} line${chosen.length === 1 ? '' : 's'} moved to ${ref}${sw ? ' (' + mode + ')' : ''}`); }
      const nb = load(client, nid); res.status(201).json({ booking: forClient(nb, req.bookingsInternal), from: forClient(load(client, b.id), req.bookingsInternal), submit_errors: submitErrors(nb) });
    } catch (e) { (log || console).error('[bookings] split', e); res.status(500).json({ error: String(e.message || e) }); }
  });

  router.post('/:id/submit', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_submit'), async (req, res) => {
    try {
      const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' });
      if (b.status !== 'draft') return res.status(409).json({ error: 'not_draft', message: `Already ${b.status}.` });
      const se = submitErrors(b); if (se.length) return res.status(400).json({ error: 'incomplete', message: 'Still needed: ' + se.join(', ') });
      db.prepare('UPDATE booking SET status = ?, requested_at = ?, updated_at = ? WHERE id = ?').run('requested', now(), now(), b.id); event(client, b.id, who(req), 'draft', 'requested', 'submitted');
      const notify = await notifyRequested(client, load(client, b.id), req);
      res.json({ booking: forClient(load(client, b.id), req.bookingsInternal), notify: req.bookingsInternal ? notify : undefined });
    } catch (e) { res.status(500).json({ error: String(e.message || e) }); }
  });
  router.post('/:id/cancel', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_cancel'), (req, res) => {
    const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' });
    if (b.status === 'cancelled') return res.json({ booking: forClient(b, req.bookingsInternal) });
    if (b.status === 'confirmed' && !req.bookingsInternal) return res.status(409).json({ error: 'locked', message: 'A confirmed booking is being worked. Ask VelOzity to cancel it.' });
    const removed = b.status === 'confirmed' ? removePlan(client, b) : 0; PRODUCTS.release(client, b.id);
    db.prepare('UPDATE booking SET status = ?, cancelled_at = ?, cancelled_reason = ?, updated_at = ? WHERE id = ?').run('cancelled', now(), str(req.body && req.body.reason) || null, now(), b.id);
    event(client, b.id, who(req), b.status, 'cancelled', (str(req.body && req.body.reason) || 'cancelled') + (removed ? ` · ${removed} plan rows removed` : ''));
    res.json({ booking: forClient(load(client, b.id), req.bookingsInternal) });
  });

  // ── internal: cost (what the forwarder said, or typed in), price (what the client sees), confirm ──
  router.post('/:id/cost', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_cost'), async (req, res) => {
    const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const x = req.body || {};
    // body.options: [{label, carrier, legs, cost_amount, transit_days, etd, eta, note}] — or the single-cost shape (legs / cost_amount / partner_transit_days)
    const single = { label: str(x.label), carrier: str(x.carrier), legs: Array.isArray(x.legs) ? x.legs : [], cost_amount: num(x.cost_amount), transit_days: num(x.partner_transit_days), note: str(x.cost_note) };
    let made;
    if (Array.isArray(x.options) && x.options.length) made = OPTS.replaceOptions(client, b, x.options, { partner_name: str(x.partner_name) || b.partner_name });
    else { const target = str(x.option_id) ? OPTS.get(client, b.id, str(x.option_id)) : OPTS.primaryOf((b.options || []).filter(o => !o.accepted)); const u = target ? OPTS.updateCost(client, b, target.id, single, { partner_name: str(x.partner_name) || b.partner_name }) : null; made = u ? [u] : OPTS.replaceOptions(client, b, [single], { partner_name: str(x.partner_name) || b.partner_name }); }
    if (!made.length) return res.status(400).json({ error: 'invalid', message: 'A cost above zero is required (legs or a total).' });
    db.prepare('UPDATE booking SET cost_note = COALESCE(?, cost_note), partner_name = COALESCE(?, partner_name), costed_at = ?, updated_at = ? WHERE id = ?').run(str(x.cost_note) || null, str(x.partner_name) || null, now(), now(), b.id); OPTS.mirror(client, b.id);
    event(client, b.id, { ...who(req), role: 'internal-cost' }, b.status, b.status, made.length === 1 ? `cost entered: ${made[0].cost_amount} USD` : `${made.length} options entered: ${made.map(o => o.label + ' ' + o.cost_amount).join(', ')} USD`);
    try { await OPTS.notes(client, load(client, b.id), 'internal'); } catch (_) {}
    res.json({ booking: load(client, b.id) });
  });
  // re-send the cost request to the partner (a fresh one-use link); for the pricing desk
  router.post('/:id/cost-request', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_cost_request'), async (req, res) => {
    const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); if (!['requested', 'quoted'].includes(b.status)) return res.status(409).json({ error: 'wrong_state', message: 'Only a requested booking can be sent for cost.' });
    try { const n = await notifyRequested(client, b, req, null); event(client, b.id, { ...who(req), role: 'internal-cost' }, b.status, b.status, 'cost request re-sent to the partner'); res.json({ ok: true, notify: n || null, booking: load(client, b.id) }); } catch (e) { res.status(500).json({ error: String(e.message || e) }); }
  });
  router.post('/:id/quote', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_quote'), async (req, res) => {
    const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const x = req.body || {};
    if (!['requested', 'quoted', 'released'].includes(b.status)) return res.status(409).json({ error: 'wrong_state', message: `Cannot price a ${b.status} booking.` });
    try { const d = dutyEstimate(client, b); if (d) b.duty_estimate = d; } catch (_) {}
    let body = x;
    if (!Array.isArray(x.options)) {
      // the single-price shape: price_amount (+ the legacy three lines) on the primary option
      const amt = num(x.price_amount); if (amt == null || amt < 0) return res.status(400).json({ error: 'invalid', message: 'price_amount is required.' });
      const prim = OPTS.ensurePrimary(client, b);
      const PL = readPriceLines(x, amt); if (PL && PL.error) return res.status(400).json({ error: 'invalid', message: PL.error });
      body = { options: [{ id: prim.id, price_amount: amt, lines: PL ? PL.lines : undefined }] };
    }
    const r = OPTS.price(client, b, body, who(req)); if (r.errs.length && !r.results.length) return res.status(400).json({ error: 'invalid', message: r.errs.join(' ') });
    // the "not included" estimate once the price exists: freight joins the GST base, so the figure matches the GST line the client reads
    try { const fb = load(client, b.id); fb.duty_estimate = dutyEstimate(client, fb); OPTS.refreshExclusions(client, fb); } catch (_) {}
    if (str(x.price_note)) db.prepare('UPDATE booking SET price_note = ? WHERE id = ?').run(str(x.price_note), b.id);
    if (b.status === 'released' && b.price_amount != null) { const prim0 = OPTS.primaryOf(b.options || []); db.prepare('UPDATE booking SET prev_price_amount = ?, prev_price_lines = ? WHERE id = ?').run(b.price_amount, JSON.stringify((prim0 && prim0.price_lines_list) || []), b.id); }
    db.prepare('UPDATE booking SET status = ?, quoted_at = ?, quoted_by = ?, revised_at = NULL, released_at = NULL, released_by = NULL, updated_at = ? WHERE id = ?').run('quoted', now(), who(req).user, now(), b.id);
    const ovr = r.results.filter(o => o.override_reason); if (ovr.length) event(client, b.id, { ...who(req), role: 'internal-price' }, b.status, 'quoted', `price overridden: ${ovr.map(o => `${o.label} — ${o.override_reason}`).join('; ')}`);
    const floor = MARGIN_FLOOR_OF(client); const low = r.results.filter(o => o.margin_pct != null && o.margin_pct < floor);
    event(client, b.id, { ...who(req), role: 'internal-price' }, b.status, 'quoted', `priced ${r.results.map(o => `${o.label} ${o.price_amount} USD${o.margin_pct != null ? ' (' + o.margin_pct + '%)' : ''}${o.hold ? ' [hold]' : ''}`).join('; ')}${low.length ? ` · below the ${floor}% floor: ${low.map(o => o.label).join(', ')}` : ''}${b.status === 'released' ? ' · re-priced, needs releasing again' : ''}`);
    try { await OPTS.notes(client, load(client, b.id), 'both'); } catch (e) { (log || console).warn('[bookings] pulse note', e.message); }
    const nb = load(client, b.id); const prim = OPTS.primaryOf(nb.options || []);
    res.json({ booking: nb, options: r.results, errors: r.errs, margin_pct: prim ? prim.margin_pct : null, below_floor: low.length > 0, margin_floor_pct: floor, price_lines: prim ? prim.price_lines_list : null });
  });
  // one more option, sourced by VelOzity (the others keep their prices)
  router.post('/:id/options', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_option_add'), async (req, res) => {
    const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); if (['confirmed', 'cancelled'].includes(b.status)) return res.status(409).json({ error: 'wrong_state' });
    const o = OPTS.addOption(client, b, req.body || {}, { partner_name: str((req.body || {}).partner_name) || b.partner_name }); if (!o) return res.status(400).json({ error: 'invalid', message: 'A cost above zero is required (legs or a total).' });
    event(client, b.id, { ...who(req), role: 'internal-cost' }, b.status, b.status, `option added: ${o.label} ${o.cost_amount} USD${o.transit_days != null ? ' · ' + o.transit_days + ' d' : ''}`);
    try { await OPTS.notes(client, load(client, b.id), 'internal'); } catch (_) {}
    res.json({ booking: load(client, b.id), option: o });
  });
  // remove an option that is not accepted or released
  router.delete('/:id/options/:oid', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_option_remove'), (req, res) => {
    const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const o = OPTS.get(client, b.id, req.params.oid); if (!o) return res.status(404).json({ error: 'not_found' }); if (o.accepted || o.released_at) return res.status(409).json({ error: 'wrong_state', message: 'That option is with the client.' });
    db.prepare('DELETE FROM booking_option WHERE id = ?').run(o.id); if (o.recommended) OPTS.pickRecommended(client, b); OPTS.mirror(client, b.id);
    event(client, b.id, { ...who(req), role: 'internal-price' }, b.status, b.status, `option removed: ${o.label}`); res.json({ booking: load(client, b.id) });
  });
  // hold / un-hold one option, move the recommendation, or edit the client-facing note; regenerate Pulse's notes
  router.put('/:id/options/:oid', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_option'), (req, res) => {
    const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const o = OPTS.get(client, b.id, req.params.oid); if (!o) return res.status(404).json({ error: 'not_found' }); const x = req.body || {};
    if (x.hold != null) OPTS.setHold(client, b.id, o.id, !!x.hold);
    if (x.recommended) { db.prepare('UPDATE booking_option SET recommended = CASE WHEN id = ? THEN 1 ELSE 0 END WHERE client_id = ? AND booking_id = ?').run(o.id, client, b.id); db.prepare('UPDATE booking SET pulse_note_client_edited = 0 WHERE id = ?').run(b.id); OPTS.mirror(client, b.id); }
    event(client, b.id, { ...who(req), role: 'internal-price' }, b.status, b.status, `${o.label}: ${x.hold != null ? (x.hold ? 'held back from the client' : 'release allowed') : ''}${x.recommended ? ' now the recommended option' : ''}`.trim());
    if (x.recommended) OPTS.notes(client, load(client, b.id), 'client').catch(() => {});
    res.json({ booking: load(client, b.id) });
  });
  router.post('/:id/notes', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_notes'), async (req, res) => {
    const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const x = req.body || {};
    if (x.release_note !== undefined) { const t = str(x.release_note).slice(0, 2000) || null; db.prepare('UPDATE booking SET release_note = ?, updated_at = ? WHERE id = ?').run(t, now(), b.id); event(client, b.id, { ...who(req), role: 'internal-price' }, b.status, b.status, t ? 'note to the client set' : 'note to the client cleared'); }
    if (x.client_note !== undefined) { OPTS.setClientNote(client, b, x.client_note); event(client, b.id, { ...who(req), role: 'internal-price' }, b.status, b.status, str(x.client_note) ? 'client note edited' : 'client note cleared — Pulse will write it again'); }
    if (x.regenerate) { db.prepare('UPDATE booking SET pulse_note_client_edited = 0 WHERE id = ?').run(b.id); try { await OPTS.notes(client, load(client, b.id), x.regenerate === 'internal' || x.regenerate === 'client' ? x.regenerate : 'both'); } catch (e) { return res.status(500).json({ error: String(e.message || e) }); } }
    res.json({ booking: load(client, b.id) });
  });
  router.get('/:id/insights', authenticateRequest, requireBookings, requireInternal, (req, res) => { const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); try { res.json({ insights: OPTS.insights(client, b) }); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
  // import GST and duty beside the price: estimated from the lines' HS codes and unit values (the catalogue fills blanks),
  // GST base = customs value + duty + international freight. Shown as an estimate; the entry decides the figure.
  function gstEstimate(client, b) {
    try {
      const PL = b.price_lines_list || parsePriceLines(b); const prim = (b.options || []).find(o => o.recommended) || (b.options || [])[0];
      const lines = (prim && Array.isArray(prim.price_lines_list) && prim.price_lines_list) || (prim && Array.isArray(prim.basis) && prim.basis) || (PL && PL.lines) || (Array.isArray(PL) ? PL : []);
      const fr = (lines.find(l => l.key === 'door_to_door') || lines.find(l => l.key === 'freight') || lines.find(l => l.key === 'carriage') || {}).amount || null;
      const d = DUTY.estimate(client, b, catalogueLookup(client), fr); if (!d) return null;
      const t = d.totals || {}; return { value: t.value || 0, duty: d.complete ? (t.duty || 0) : null, gst: t.gst || 0, freight_in_base: t.freight_in_base || null, gst_base: t.gst_base || 0, complete: !!d.complete, missing: d.missing || [], currency: d.currency || 'USD', duty_free: d.complete && !(t.duty > 0) };
    } catch (e) { (log || console).warn('[bookings] gst estimate', e.message); return null; }
  }
  // what blocks a release: every line needs an HS code and a unit purchase price when the client's rules say so
  function releaseBlockers(client, b) {
    const errs = []; const rule = RULE(client);
    if (Number(rule.hs_required) === 1) { const cat = catalogueLookup(client); const byPid = Object.fromEntries((b.pickups || []).map(p => [p.id, p.address]));
      for (const l of (b.lines || [])) { const c = cat(l, byPid[l.pickup_id]) || {}; const name = l.sku_code || l.description || ('line ' + l.seq); if (!(l.hs_code || c.hs_code)) errs.push(`${name}: HS code`); if (!((l.unit_value ?? c.unit_value) > 0)) errs.push(`${name}: unit purchase price`); } }
    return errs;
  }
  // the booking as the client will see it once released (status, options, note) — for the preview, nothing is written
  function asReleased(client, b) {
    if (!b || ['released', 'confirmed'].includes(b.status)) return b;
    const c = { ...b, status: 'released', released_at: b.released_at || now() };
    const opts = OPTS.list(client, b.id).map(o => (o.price_amount != null && !o.hold) ? { ...o, released_at: o.released_at || c.released_at } : o);
    c.options_client = OPTS.forClient(c, opts); c.recommendation = OPTS.recommendationFor(c, opts); c.options = c.options_client;
    return c;
  }
  // the release mail, built once so "Preview as client" shows the exact mail the client will get
  function releaseMail(client, nb, b) {
    const opts = nb.options_client || []; const rec = opts.find(o => o.recommended) || opts[0]; if (!rec) return null;
      const money = (v) => 'USD ' + Number(v).toLocaleString();
      const pleaseNote = str(nb.release_note) ? `<div style="background:#FFF8E6;border:1px solid #F2D27A;border-radius:12px;padding:12px 16px;margin:14px 0 0;"><div style="font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:#8A6D00;font-weight:700;margin-bottom:4px;">Please note</div><div style="font-size:13px;line-height:1.5;white-space:pre-wrap;">${esc(nb.release_note)}</div></div>` : '';
      const gstEst = nb.gst_estimate && nb.gst_estimate.gst > 0 ? `<div style="font-size:11.5px;color:#6E6E73;margin-top:6px;">Import GST, estimated ${money(Math.round(nb.gst_estimate.gst))}, is paid at clearance and invoiced separately at cost${nb.gst_estimate.duty > 0 ? `; duty estimated ${money(Math.round(nb.gst_estimate.duty))}` : nb.gst_estimate.duty === 0 ? '; no duty applies' : ''}.</div>` : '';
      const optRows = opts.map(o => `<tr><td style="padding:8px 12px 8px 0;vertical-align:top;"><b>${esc(o.label)}</b>${o.recommended ? ' <span style="font-size:10px;background:#C8F902;border-radius:999px;padding:1px 7px;font-weight:700;">Recommended</span>' : ''}<div style="font-size:12px;color:#6E6E73;">${o.transit_days != null ? o.transit_days + ' days port to port' : ''}${o.lands ? ` · lands ${esc(o.lands)}` : ''}${o.days_before_need_by != null ? ` · ${o.days_before_need_by} days before you need it` : ''}</div></td><td style="padding:8px 0;text-align:right;font-weight:700;font-size:16px;white-space:nowrap;vertical-align:top;">${money(o.price)}</td></tr>`).join('');
      const basis = rec && rec.basis && rec.basis.length ? `<div style="font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:#990033;font-weight:700;margin:14px 0 6px;">What the price covers${opts.length > 1 ? ' · ' + esc(rec.label) : ''}</div><table style="border-collapse:collapse;font-size:12.5px;">${rec.basis.map(l => `<tr><td style="padding:3px 14px 3px 0;color:#6E6E73;">${esc(l.label)}</td><td style="padding:3px 0;text-align:right;font-weight:600;white-space:nowrap;">${money(l.amount)}</td></tr>`).join('')}</table>${(rec.excluded || []).length ? `<div style="font-size:11.5px;color:#6E6E73;margin-top:6px;">Not included: ${rec.excluded.map(x => esc(x.item) + (x.estimate != null ? ` (estimated ${money(x.estimate)})` : x.note ? ` (${esc(x.note)})` : '')).join('; ')}.</div>` : ''}` : '';
      const note = nb.recommendation && nb.recommendation.reason ? `<div style="background:#1C1C1E;color:#fff;border-radius:12px;padding:14px 16px;margin:0 0 14px;"><div style="font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:#C8F902;font-weight:700;margin-bottom:4px;">Pulse recommends · ${esc(nb.recommendation.headline)}</div><div style="font-size:13.5px;line-height:1.5;">${esc(nb.recommendation.reason)}</div></div>` : '';
      // a revision: the client has seen a price before — say so, and show what moved
      const revised = (Number(nb.release_count) || 0) > 0 && nb.prev_price_amount != null; const prevLines = revised ? J(nb.prev_price_lines, []) : [];
      const movedRows = revised && rec && rec.basis ? rec.basis.map(l => { const p = prevLines.find(q => q.key === l.key || q.label === l.label); return p && p.amount !== l.amount ? `<tr><td style="padding:3px 14px 3px 0;color:#6E6E73;">${esc(l.label)}</td><td style="padding:3px 0;text-align:right;color:#8E8E93;text-decoration:line-through;white-space:nowrap;">${money(p.amount)}</td><td style="padding:3px 0 3px 14px;text-align:right;font-weight:600;white-space:nowrap;">${money(l.amount)}</td></tr>` : ''; }).join('') : '';
      const revisedBox = revised ? `<div style="background:#FFF8E6;border:1px solid #F2D27A;border-radius:12px;padding:12px 16px;margin:0 0 14px;"><div style="font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:#8A6D00;font-weight:700;margin-bottom:4px;">Revised price</div><div style="font-size:13px;line-height:1.5;">This replaces the price of ${money(nb.prev_price_amount)} sent earlier${nb.reopen_reason ? ` — ${esc(nb.reopen_reason)}` : ''}.${nb.accepted_at && nb.status !== 'confirmed' ? ' Your earlier acceptance no longer applies; please accept again if you are happy to go ahead.' : ''}</div>${movedRows ? `<table style="border-collapse:collapse;font-size:12.5px;margin-top:6px;">${movedRows}</table>` : ''}</div>` : '';
      const subject = revised ? `Revised price for ${b.ref} — ${money(rec.price)} (was ${money(nb.prev_price_amount)})` : opts.length === 1 ? `Your price for ${b.ref} is ready — ${money(rec.price)}` : `Your options for ${b.ref} are ready — ${opts.length} to choose from`;
      const html = shell(`${b.ref} — ${revised ? 'revised price' : opts.length === 1 ? 'your price is ready' : 'your options are ready'}`, revisedBox + note + `<table style="border-collapse:collapse;width:100%;margin:0 0 6px;">${optRows}</table>` + basis + gstEst + pleaseNote + facts(summaryRows(b).filter(x => x[0] !== 'Notes')) + `<p style="font-size:13px;margin-top:14px;">Open the booking and tap <b>Accept</b>${opts.length > 1 ? ' on the option you want' : ''} to go ahead. Nothing moves until you do.</p><p><a href="${esc(appBase() + '/#bookings/' + b.id)}" style="display:inline-block;background:#990033;color:#fff;text-decoration:none;padding:10px 16px;border-radius:9px;font-weight:600;font-size:13px;">Review and accept</a></p>`);
      const text = `${revised ? 'Revised price' : opts.length === 1 ? 'Price' : 'Options'} for ${b.ref}: ${opts.map(o => o.label + ' ' + money(o.price)).join('; ')}.${revised ? ' This replaces the price of ' + money(nb.prev_price_amount) + ' sent earlier.' : ''}${str(nb.release_note) ? ' Please note: ' + str(nb.release_note) : ''} Open Pinpoint to accept: ${appBase()}/#bookings/${b.id}`;
      return { subject, html, text, to: mailCfg(client).client_to, options: opts.length, revised };
  }
  // ── delivery, scheduled: the partner (or VelOzity) books the day and window; the client is told at once, and again on the morning ──
  const WINDOW_RE = /^([01]?\d|2[0-3]):[0-5]\d\s*[–-]\s*([01]?\d|2[0-3]):[0-5]\d$/;
  async function scheduleDelivery(client, b, body, w) {
    const x = body || {}; const date = str(x.date); const win = str(x.window).replace(/\s*-\s*/, '–').slice(0, 20); const note = str(x.note).slice(0, 300) || null;
    if (b.status !== 'confirmed') return { error: 'wrong_state', message: 'Only a confirmed booking is scheduled for delivery.' };
    if (!isYmd(date)) return { error: 'date_required', message: 'A delivery date (YYYY-MM-DD) is required.' }; if (date < today()) return { error: 'past', message: 'The delivery date is in the past.' };
    if (win && !WINDOW_RE.test(win)) return { error: 'window', message: 'The window looks like 10:00–12:00.' };
    const again = !!b.delivery_scheduled_date; const changed = again && (b.delivery_scheduled_date !== date || (b.delivery_window || '') !== win);
    if (again && !changed && (b.delivery_scheduled_note || '') === (note || '')) return { ok: true, unchanged: true };
    const t = now(); db.prepare('UPDATE booking SET delivery_scheduled_date = ?, delivery_window = ?, delivery_scheduled_note = ?, delivery_scheduled_at = ?, delivery_scheduled_by = ?, delivery_confirmed_at = NULL, delivery_change_request = NULL, delivery_today_sent_at = CASE WHEN delivery_scheduled_date = ? THEN delivery_today_sent_at ELSE NULL END, delivery_reschedules = delivery_reschedules + ?, updated_at = ? WHERE id = ? AND client_id = ?')
      .run(date, win || null, note, t, w.name || w.user || w.role || null, date, changed ? 1 : 0, t, b.id, client);
    const reason = str(x.reason).slice(0, 200);
    event(client, b.id, { user: w.user || null, role: 'system' }, b.status, b.status, `delivery ${changed ? 'rescheduled' : 'scheduled'} ${date}${win ? ' ' + win : ''}${changed && b.delivery_scheduled_date ? ` (was ${b.delivery_scheduled_date}${b.delivery_window ? ' ' + b.delivery_window : ''})` : ''}${reason ? ' — ' + reason : ''}${w.name ? ' · by ' + w.name : ''}`);
    const nb = load(client, b.id); const r = await deliveryMail(client, nb, changed ? 'rescheduled' : 'scheduled', reason);
    return { ok: true, booking: nb, changed, notify: r };
  }
  const fmtDay = (d) => { try { return new Date(d + 'T00:00:00Z').toLocaleDateString('en-AU', { weekday: 'long', day: 'numeric', month: 'long', timeZone: 'UTC' }); } catch (_) { return d; } };
  async function deliveryMail(client, b, kind, reason) {
    const cfg = mailCfg(client); const where = b.delivery ? addrLine(b.delivery) : 'your address'; const when = `${fmtDay(b.delivery_scheduled_date)}${b.delivery_window ? ', ' + b.delivery_window : ''}`;
    const head = kind === 'today' ? `${b.ref} is being delivered today` : kind === 'rescheduled' ? `${b.ref} — delivery moved` : `${b.ref} — delivery booked`;
    const lead = kind === 'today' ? `<p style="font-size:14px;margin:0 0 10px;"><b>Today${b.delivery_window ? ', ' + esc(b.delivery_window) : ''}</b> — ${esc(b.units ? b.units.toLocaleString() + ' units' : 'your goods')}${b.cartons ? ', ' + b.cartons + ' cartons' : ''} to <b>${esc(where)}</b>.</p>` : `<p style="font-size:14px;margin:0 0 10px;">Delivery of <b>${esc(b.ref)}</b> is booked for <b>${esc(when)}</b> to <b>${esc(where)}</b>${reason ? ` — ${esc(reason)}` : ''}.</p>`;
    const note = b.delivery_scheduled_note ? `<p style="font-size:12.5px;color:#6E6E73;margin:0 0 10px;">${esc(b.delivery_scheduled_note)}</p>` : '';
    const ask = kind === 'today' ? `<p style="font-size:13px;">Please have someone there to receive and sign. If anything has changed on your side, reply to this mail now.</p>` : `<p style="font-size:13px;">If someone will be there, confirm on the booking; if the day or time does not work, ask for a change there and we will re-book.</p><p><a href="${esc(appBase() + '/#bookings/' + b.id)}" style="display:inline-block;background:#990033;color:#fff;text-decoration:none;padding:10px 16px;border-radius:9px;font-weight:600;font-size:13px;">Confirm delivery</a></p>`;
    const r = await mail(cfg.client_to, kind === 'today' ? `Delivering today: ${b.ref}${b.delivery_window ? ' · ' + b.delivery_window : ''}` : kind === 'rescheduled' ? `Delivery moved: ${b.ref} — now ${when}` : `Delivery booked: ${b.ref} — ${when}`, shell(head, lead + note + ask + facts(summaryRows(b).filter(x => ['Reference', 'Goods', 'Deliver to'].includes(x[0])))), `${head}: ${when} to ${where}.${b.delivery_scheduled_note ? ' ' + b.delivery_scheduled_note : ''}`, client, 'client_to');
    event(client, b.id, { user: null, role: 'system' }, b.status, b.status, `client told of delivery (${kind}): ${r.id ? 'sent' : (r.skipped ? 'skipped (' + r.reason + ')' : 'failed')}`);
    return r;
  }
  router.post('/:id/delivery', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_delivery_schedule'), async (req, res) => {
    try { const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const r = await scheduleDelivery(client, b, req.body, { ...who(req), name: 'VelOzity' }); if (r.error) return res.status(409).json(r); res.json(r); }
    catch (e) { (log || console).error('[bookings] delivery', e); res.status(500).json({ error: String(e.message || e) }); } });
  // the client: confirm someone will be there, or ask for a change (free text) — the partner and VelOzity are told
  router.post('/:id/delivery/confirm', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_delivery_confirm'), async (req, res) => {
    try { const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); if (!b.delivery_scheduled_date) return res.status(409).json({ error: 'not_scheduled' });
      const x = req.body || {}; const t = now();
      if (x.ok === false || str(x.change)) { const txt = str(x.change || x.note).slice(0, 400) || 'the client asked for a different day or time'; db.prepare('UPDATE booking SET delivery_change_request = ?, delivery_confirmed_at = NULL, updated_at = ? WHERE id = ?').run(txt, t, b.id);
        event(client, b.id, who(req), b.status, b.status, `delivery change requested: ${txt}`); const cfg = mailCfg(client);
        // the slot-change fee (client rule, USD as the client sees it): one additional charge, sent at once, no review —
        // the client asked for the change knowing the fee. The cost is backed out of the markup so the amount lands exactly.
        let fee = null; try { const f = Number(RULE(client).delivery_change_fee_usd) || 0; if (f > 0 && CHARGES) { const mk = Math.max(0, Number(RULE(client).surcharge_markup_pct) || 0); const r = await CHARGES.add(client, b, { category: 'other', description: `Delivery slot change (was ${fmtDay(b.delivery_scheduled_date)}${b.delivery_window ? ', ' + b.delivery_window : ''})`, cost_amount: Math.round(f / (1 + mk / 100) * 100) / 100, send: true }, { ...who(req), role: 'internal-price', name: 'VelOzity' }); fee = r && r.charge ? r.charge.amount : f; } } catch (e) { (log || console).warn('[bookings] change fee', e.message); }
        const body = shell(`${b.ref} — the client asks to change the delivery`, `<p style="font-size:13px;">Booked ${esc(fmtDay(b.delivery_scheduled_date))}${b.delivery_window ? ', ' + esc(b.delivery_window) : ''} to ${esc(b.delivery ? addrLine(b.delivery) : '')}. The client says:</p><blockquote style="margin:0 0 12px;padding:10px 14px;background:#F2F2F7;border-radius:10px;font-size:13px;">${esc(txt)}</blockquote><p style="font-size:13px;">Re-book it in Operations; the client is told automatically.</p>`);
        const r1 = await mail(cfg.partner_to, `Delivery change requested: ${b.ref}`, body, `Delivery change requested on ${b.ref}: ${txt}`, client, 'partner_to'); const r2 = await mail(cfg.internal_to, `Delivery change requested: ${b.ref} — ${client}`, body, `Delivery change requested on ${b.ref}: ${txt}`, client);
        return res.json({ ok: true, change_requested: true, booking: forClient(load(client, b.id), req.bookingsInternal), notify: { partner: r1, internal: r2 } }); }
      db.prepare('UPDATE booking SET delivery_confirmed_at = ?, delivery_change_request = NULL, updated_at = ? WHERE id = ?').run(t, t, b.id);
      event(client, b.id, who(req), b.status, b.status, `delivery confirmed by the client for ${b.delivery_scheduled_date}${b.delivery_window ? ' ' + b.delivery_window : ''}`);
      res.json({ ok: true, booking: forClient(load(client, b.id), req.bookingsInternal) }); }
    catch (e) { (log || console).error('[bookings] delivery confirm', e); res.status(500).json({ error: String(e.message || e) }); } });
  // the morning of: once, when the delivery date has arrived in Sydney (UTC+10/11), the client gets "delivering today"
  async function deliveryTodayTick(opts) {
    const off = Number(process.env.DELIVERY_TZ_OFFSET_H) || 10; const local = new Date(Date.now() + off * 3600000); const day = (opts && opts.today) || local.toISOString().slice(0, 10); const hour = local.getUTCHours();
    if (!(opts && opts.force) && hour < 7) return { sent: 0 };
    const rows = db.prepare(`SELECT id, client_id FROM booking WHERE status = 'confirmed' AND delivery_scheduled_date = ? AND delivery_today_sent_at IS NULL`).all(day); let n = 0;
    for (const r of rows) { try { const b = load(r.client_id, r.id); if (!b) continue; db.prepare('UPDATE booking SET delivery_today_sent_at = ? WHERE id = ?').run(now(), b.id); await deliveryMail(r.client_id, b, 'today'); event(r.client_id, b.id, { user: null, role: 'system' }, b.status, b.status, `delivery today ${b.delivery_scheduled_date}${b.delivery_window ? ' ' + b.delivery_window : ''}`); n++; } catch (e) { (log || console).warn('[bookings] delivery today', e.message); } }
    return { sent: n, day };
  }
  if (process.env.DELIVERY_TICK !== 'off') { setTimeout(() => deliveryTodayTick().catch(() => {}), 30000); setInterval(() => deliveryTodayTick().catch(() => {}), 30 * 60 * 1000).unref(); }
  router.post('/delivery/tick', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_delivery_tick'), async (req, res) => { try { res.json(await deliveryTodayTick({ today: str((req.body || {}).today) || undefined, force: !!(req.body || {}).force })); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
  // ── additional charges after acceptance (partner-entered, marked up, acknowledged by the client) ──
  // a one-use acknowledge link for a charge email: token carries the charge id in its purpose
  const ackLink = (client, b, c) => apiBase() + '/bookings/charge-ack?token=' + makeToken(client, b.id, 'charge_ack:' + c.id, 14);
  const CHARGES = require('./booking_charges')({ db, log, now, id, num, str, RULE, OPTS, event, mail, mailCfg, shell, facts, esc, appBase, summaryRows, load, ackLink });
  router.get('/:id/charges', authenticateRequest, requireBookings, (req, res) => { const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const all = CHARGES.list(client, b.id); res.json({ charges: req.bookingsInternal ? all : all.filter(CHARGES.visibleToClient).map(CHARGES.forClient), categories: req.bookingsInternal ? CHARGES.CATEGORIES : undefined }); });
  router.post('/:id/charges', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_charge_add'), async (req, res) => {
    try { const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const r = await CHARGES.add(client, b, req.body, { ...who(req), name: 'VelOzity' }); if (r.error) return res.status(r.error === 'not_found' ? 404 : 409).json(r); res.json({ ...r, booking: load(client, b.id) }); }
    catch (e) { (log || console).error('[bookings] charge add', e); res.status(500).json({ error: String(e.message || e) }); } });
  router.post('/:id/charges/:cid/review', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_charge_review'), async (req, res) => {
    try { const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const r = await CHARGES.review(client, b, req.params.cid, req.body, who(req)); if (r.error) return res.status(r.error === 'not_found' ? 404 : 409).json(r); res.json({ ...r, booking: load(client, b.id) }); }
    catch (e) { (log || console).error('[bookings] charge review', e); res.status(500).json({ error: String(e.message || e) }); } });
  router.post('/:id/charges/:cid/void', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_charge_void'), (req, res) => {
    const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const r = CHARGES.voidCharge(client, b, req.params.cid, (req.body || {}).reason, who(req)); if (r.error) return res.status(r.error === 'not_found' ? 404 : 409).json(r); res.json({ ...r, booking: load(client, b.id) }); });
  router.post('/:id/charges/:cid/resend', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_charge_resend'), async (req, res) => {
    try { const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const r = await CHARGES.resend(client, b, req.params.cid, who(req)); if (r.error) return res.status(r.error === 'not_found' ? 404 : 409).json(r); res.json(r); }
    catch (e) { (log || console).error('[bookings] charge resend', e); res.status(500).json({ error: String(e.message || e) }); } });
  router.post('/:id/charges/:cid/acknowledge', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_charge_ack'), (req, res) => {
    const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const r = CHARGES.acknowledge(client, b, req.params.cid, who(req)); if (r.error) return res.status(404).json(r); res.json({ charge: CHARGES.forClient(r.charge), booking: forClient(load(client, b.id), req.bookingsInternal) }); });
  // ── customs on the lines: HS code and unit purchase price, set from the desk; the catalogue learns them ──
  router.put('/:id/lines/customs', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_lines_customs'), (req, res) => {
    const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); if (['cancelled'].includes(b.status)) return res.status(409).json({ error: 'wrong_state' });
    const x = req.body || {}; const rows = Array.isArray(x.lines) ? x.lines : []; const errs = []; let n = 0;
    const up = db.prepare('UPDATE booking_line SET hs_code = ?, unit_value = ?, value_currency = ? WHERE id = ? AND booking_id = ? AND client_id = ?');
    const byPid = Object.fromEntries(b.pickups.map(p => [p.id, p.address]));
    for (const r of rows) { const l = b.lines.find(q => q.id === str(r.id)); if (!l) { errs.push(`${r.id}: not on this booking`); continue; }
      const hs = r.hs_code === '' || r.hs_code == null ? null : hsClean(r.hs_code); if (r.hs_code && !hs) { errs.push(`${l.sku_code || l.description || 'line'}: HS code is 4–10 digits`); continue; }
      const uv = r.unit_value === '' || r.unit_value == null ? null : num(r.unit_value); if (r.unit_value != null && r.unit_value !== '' && !(uv > 0)) { errs.push(`${l.sku_code || l.description || 'line'}: unit price must be above zero`); continue; }
      const cur = /^[A-Z]{3}$/.test(str(r.value_currency).toUpperCase()) ? str(r.value_currency).toUpperCase() : (l.value_currency || 'USD');
      up.run(hs, uv, uv != null ? cur : l.value_currency, l.id, b.id, client); n++;
      try { PRODUCTS.learn(client, { ...l, hs_code: hs, unit_value: uv, currency: cur }, byPid[l.pickup_id] || (b.pickups[0] && b.pickups[0].address), { source: 'desk' }); } catch (_) {} }
    if (n) event(client, b.id, { ...who(req), role: 'internal-price' }, b.status, b.status, `customs details set on ${n} line${n === 1 ? '' : 's'}`);
    if (n) { try { const fb = load(client, b.id); fb.duty_estimate = dutyEstimate(client, fb); OPTS.refreshExclusions(client, fb); } catch (_) {} }
    const nb = load(client, b.id); res.json({ booking: nb, updated: n, errors: errs, gst_estimate: gstEstimate(client, nb), release_blockers: releaseBlockers(client, nb) });
  });
  // ── preview before release: the client's page, the mail, and the API payload, exactly as they will go out. Reads only. ──
  router.get('/:id/preview', authenticateRequest, requireBookings, requireInternal, (req, res) => {
    try {
      const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' });
      const nb = asReleased(client, b); nb.gst_estimate = gstEstimate(client, nb);
      const cl = forClient(nb, false); const mail = releaseMail(client, nb, b);
      const price = clientPrice(client, b.id, nb);
      const api = price ? { event: 'price.released', booking: { id: b.id, ref: b.ref, client_ref: b.client_ref || null, status: 'released', mode: b.mode, load_type: b.load_type, need_by_date: b.need_by_date, units: b.units, cartons: b.cartons, cbm: b.cbm, weight_kg: b.weight_kg, price: { amount: (price.options.find(o => o.recommended) || price.options[0] || {}).price || null, currency: 'USD', ...price } } } : null;
      res.json({ client: cl, mail: mail ? { to: mail.to, subject: mail.subject, html: mail.html, text: mail.text } : null, api, blockers: releaseBlockers(client, b), gst_estimate: nb.gst_estimate, release_note: b.release_note || null, released: ['released', 'confirmed'].includes(b.status) });
    } catch (e) { (log || console).error('[bookings] preview', e); res.status(500).json({ error: String(e.message || e) }); }
  });
  // ── release: the price goes to the client. Until now only VelOzity could see it. ──
  router.post('/:id/release', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_release'), async (req, res) => {
    try {
      const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' });
      if (b.status !== 'quoted') return res.status(409).json({ error: 'wrong_state', message: b.status === 'released' ? 'Already released.' : 'Set a price first.' });
      const rel = OPTS.releasable(client, b.id); if (!rel.length) return res.status(409).json({ error: 'wrong_state', message: OPTS.priced(client, b.id).length ? 'Every priced option is on hold — release at least one.' : 'Set a price first.' });
      const blockers = releaseBlockers(client, b); if (blockers.length) return res.status(409).json({ error: 'customs_incomplete', message: 'Before the price goes out, every line needs an HS code and a unit purchase price: ' + blockers.join('; ') + '.', missing: blockers });
      const x = req.body || {}; if (x.release_note !== undefined) { db.prepare('UPDATE booking SET release_note = ? WHERE id = ?').run(str(x.release_note).slice(0, 2000) || null, b.id); b.release_note = str(x.release_note).slice(0, 2000) || null; }
      if (!b.pulse_note_client) { try { await OPTS.notes(client, b, 'client'); } catch (_) {} }
      OPTS.release(client, b.id, who(req));
      db.prepare('UPDATE booking SET status = ?, released_at = ?, released_by = ?, updated_at = ? WHERE id = ?').run('released', now(), who(req).user, now(), b.id);
      const nb = load(client, b.id); nb.gst_estimate = gstEstimate(client, nb); const opts = nb.options_client || []; const rec = opts.find(o => o.recommended) || opts[0];
      db.prepare('UPDATE booking SET release_count = COALESCE(release_count, 0) + 1 WHERE id = ?').run(b.id); nb.release_count = (Number(b.release_count) || 0) + 1;
      const cfg = mailCfg(client); const m = releaseMail(client, nb, b);
      event(client, b.id, who(req), 'quoted', 'released', (opts.length === 1 ? `price USD ${rec.price} released to the client` : `${opts.length} options released to the client: ${opts.map(o => `${o.label} USD ${o.price}`).join(', ')}`) + (m.revised ? ` (revised, was USD ${nb.prev_price_amount})` : ''));
      const r = await mail(cfg.client_to, m.subject, m.html, m.text, client, 'client_to');
      event(client, b.id, { user: null, role: 'system' }, 'released', 'released', `client told${m.revised ? ' of the revised price' : ''}: ${r.id ? 'sent' : (r.skipped ? 'skipped (' + r.reason + ')' : 'failed')}`);
      res.json({ booking: load(client, b.id), notify: r, released: opts.length, revised: !!m.revised });
    } catch (e) { (log || console).error('[bookings] release', e); res.status(500).json({ error: String(e.message || e) }); }
  });
  // ── accept: the client says go. Confirms the booking, writes the plan, tells the partner to proceed. ──
  async function doConfirm(client, b, req, how, again) {
    const rows = writePlan(client, b); const w = who(req);
    try { PRODUCTS.claim(client, b, b.lines); const byPid = Object.fromEntries(b.pickups.map(p => [p.id, p.address])); for (const l of b.lines) PRODUCTS.learn(client, l, byPid[l.pickup_id] || (b.pickups[0] && b.pickups[0].address), { source: 'booking', moved: true, ref: b.ref }); } catch (_) {}
    db.prepare('UPDATE booking SET prev_price_amount = NULL, prev_price_lines = NULL, reopen_reason = NULL, reopened_at = NULL WHERE id = ?').run(b.id);   // the revision is accepted; the next change starts clean
    db.prepare('UPDATE booking SET status = ?, confirmed_at = ?, confirmed_by = ?, accepted_at = ?, accepted_by = ?, accepted_role = ?, updated_at = ? WHERE id = ?').run('confirmed', now(), w.user, now(), w.user, how, now(), b.id);
    event(client, b.id, w, b.status, 'confirmed', `${how === 'client' ? 'accepted by the client' : 'confirmed by VelOzity on the client\'s behalf'} · ${rows} plan rows written to week ${b.week_start}`);
    const cfg = mailCfg(client);
    const pk = b.pickups.map((p, i) => `<li><b>${esc((p.address && p.address.name) || 'Pickup ' + (i + 1))}</b> — ${esc(addrLine(p.address))}<br><span style="color:#6E6E73;">ready ${esc(p.ready_date || 'tbc')}${p.ready_note ? ' · ' + esc(p.ready_note) : ''}${p.address && p.address.contact_name ? ' · ' + esc([p.address.contact_name, p.address.contact_phone].filter(Boolean).join(' ')) : ''}</span></li>`).join('');
    const r1 = again ? { skipped: true, reason: 'already told to proceed' } : await mail(cfg.partner_to, `BOOKED · ${b.ref} — ${b.mode}${b.load_type ? ' ' + b.load_type : ''}, ${b.equipment.length ? b.equipment.map(e => e.qty + '×' + e.size_ft).join(', ') + ', ' : ''}collect from ${b.goods_ready_date || 'tbc'}`,
      shell(`${b.ref} — booked, please proceed`, `<p style="font-size:13px;margin:0 0 10px;">${cfg.partner_name ? esc(cfg.partner_name) + ', the' : 'The'} booking you costed is confirmed. Please arrange the pickups and advise the container number${b.equipment.reduce((a, e) => a + (e.qty || 1), 0) > 1 ? 's' : ''} as soon as booked.</p><div style="font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:#990033;font-weight:700;margin:12px 0 6px;">Pickups</div><ul style="margin:0 0 10px 18px;padding:0;font-size:13px;">${pk}</ul>` + facts(summaryRows(b).filter(x => !['Pickups', 'Notes'].includes(x[0])).concat([['Notes', b.notes]])) + `<p style="font-size:12px;color:#6E6E73;margin-top:14px;">Milestones are recorded on Pinpoint against this reference; reply to your VelOzity contact with anything that changes.</p>`),
      `Booked: ${b.ref}. Please proceed with the pickups.`, client, 'partner_to');
    const r2 = await mail(cfg.internal_to, `${again ? 'Re-accepted' : 'Confirmed'} ${b.ref} — ${client}, ${how === 'client' ? 'accepted by the client' : 'confirmed by VelOzity'}${again ? ' at the revised price' : ''}`,
      shell(`${b.ref} — confirmed`, facts(summaryRows(b).concat([['Price', `USD ${Number(b.price_amount || 0).toLocaleString()}`]])) + `<p style="font-size:13px;margin-top:14px;">${rows} plan rows written to week ${esc(b.week_start || '')}. The partner has been told to proceed (${r1.id ? 'sent' : r1.skipped ? 'skipped: ' + esc(r1.reason) : 'failed'}).</p>`),
      `Confirmed ${b.ref}.`, client);
    event(client, b.id, { user: null, role: 'system' }, 'confirmed', 'confirmed', `partner told to proceed: ${r1.id ? 'sent' : (r1.skipped ? 'skipped (' + r1.reason + ')' : 'failed')}; internal ${r2.id ? 'sent' : (r2.skipped ? 'skipped' : 'failed')}`);
    // documents: the checklist is created now; the clock asks each owner when their window opens (today, for anything already due soon)
    let docs = null; try { const nb = load(client, b.id); DOCS.ensure(client, nb); docs = again ? { sent: [] } : await DOCS.clock().runBooking(client, load(client, b.id), { askAll: true });
      const sent = (docs.sent || []).filter(x => x.owner === 'supplier').map(x => ({ supplier_name: x.who, url: x.url, mail: x.mail })); const seen = new Set(sent.map(x => x.supplier_name));
      for (const l of DOCS.supplierLinks(client, nb, req)) if (!seen.has(l.supplier_name)) sent.push({ supplier_name: l.supplier_name, url: l.url, mail: l.email ? 'sent' : 'skipped: no supplier e-mail' });
      await DOCS.linksMail(client, load(client, b.id), sent); } catch (e) { (log || console).warn('[bookings] document clock', e.message); }
    return { rows, notify: { partner: r1, internal: r2, documents: docs } };
  }
  // ── resend: the same released price, the same mail again (the client missed it). Nothing changes. ──
  router.post('/:id/resend', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_resend'), async (req, res) => {
    try {
      const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' });
      if (b.status !== 'released') return res.status(409).json({ error: 'wrong_state', message: b.status === 'confirmed' ? 'The client has accepted — there is nothing to resend.' : 'No released price to resend yet.' });
      const nb = load(client, b.id); nb.gst_estimate = gstEstimate(client, nb); const m = releaseMail(client, nb, b); if (!m) return res.status(409).json({ error: 'wrong_state', message: 'No released option to send.' });
      const cfg = mailCfg(client); const r = await mail(cfg.client_to, m.subject, m.html, m.text, client, 'client_to');
      event(client, b.id, who(req), 'released', 'released', `price resent to the client: ${r.id ? 'sent' : (r.skipped ? 'skipped (' + r.reason + ')' : 'failed')}`);
      res.json({ booking: load(client, b.id), notify: r });
    } catch (e) { (log || console).error('[bookings] resend', e); res.status(500).json({ error: String(e.message || e) }); }
  });
  // ── reopen: a confirmed price goes back to VelOzity. The client's acceptance is voided; operations carry on
  //    (plan rows and the partner's go-ahead stand); the client is told, re-prices, releases, and the client accepts again. ──
  router.post('/:id/reopen', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_reopen'), async (req, res) => {
    try {
      const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const x = req.body || {};
      if (b.status !== 'confirmed') return res.status(409).json({ error: 'wrong_state', message: 'Only a confirmed booking is reopened; a released price is simply revised.' });
      if ((b.invoices || []).some(i => i.status !== 'draft')) return res.status(409).json({ error: 'invoiced', message: 'This booking has been invoiced — credit or reissue the invoice instead of reopening the price.' });
      const reason = str(x.reason).slice(0, 300); if (!reason) return res.status(400).json({ error: 'reason_required', message: 'Say why the price is being reopened; the client reads it.' });
      const prim = OPTS.primaryOf(b.options || []);
      db.prepare('UPDATE booking SET status = ?, prev_price_amount = ?, prev_price_lines = ?, reopened_at = ?, reopened_by = ?, reopen_reason = ?, confirmed_at = NULL, confirmed_by = NULL, updated_at = ? WHERE id = ?')
        .run('released', b.price_amount, JSON.stringify((prim && prim.price_lines_list) || []), now(), who(req).user, reason, now(), b.id);
      OPTS.unaccept(client, b.id);
      event(client, b.id, { ...who(req), role: 'internal-price' }, 'confirmed', 'released', `price reopened — ${reason}`);
      res.json({ booking: load(client, b.id) });
    } catch (e) { (log || console).error('[bookings] reopen', e); res.status(500).json({ error: String(e.message || e) }); }
  });
  router.post('/:id/accept', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_accept'), async (req, res) => {
    try {
      const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' });
      if (b.status !== 'released') return res.status(409).json({ error: 'wrong_state', message: b.status === 'confirmed' ? 'Already confirmed.' : 'There is no released price to accept yet.' });
      const se = submitErrors(b); if (se.length) return res.status(400).json({ error: 'incomplete', message: 'Still needed: ' + se.join(', ') });
      const pick = OPTS.accept(client, b.id, str((req.body || {}).option_id) || null); if (pick.error) return res.status(400).json({ error: 'option_required', message: pick.error, options: (b.options_client || []).map(o => ({ id: o.id, label: o.label, price: o.price })) });
      if ((b.options_client || []).length > 1) event(client, b.id, who(req), b.status, b.status, `option chosen: ${pick.option.label} at USD ${pick.option.price_amount}`);
      const { rows, notify } = await doConfirm(client, load(client, b.id), req, req.bookingsInternal ? 'velozity' : 'client', !!b.reopened_at);
      res.json({ booking: forClient(load(client, b.id), req.bookingsInternal), plan_rows: rows, week_start: b.week_start, notify: req.bookingsInternal ? notify : undefined });
    } catch (e) { (log || console).error('[bookings] accept', e); res.status(500).json({ error: String(e.message || e) }); }
  });
  router.post('/:id/confirm', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_confirm'), async (req, res) => {
    try {
      const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' });
      if (!['requested', 'quoted', 'released'].includes(b.status)) return res.status(409).json({ error: 'wrong_state', message: `Cannot confirm a ${b.status} booking.` });
      const se = submitErrors(b); if (se.length) return res.status(400).json({ error: 'incomplete', message: 'Still needed: ' + se.join(', ') });
      if ((b.options || []).length) { const oid = str((req.body || {}).option_id) || null; const o = oid ? (b.options || []).find(k => k.id === oid) : OPTS.primaryOf(b.options); if (o) { db.prepare('UPDATE booking_option SET accepted = CASE WHEN id = ? THEN 1 ELSE 0 END WHERE client_id = ? AND booking_id = ?').run(o.id, client, b.id); OPTS.mirror(client, b.id); } }
      const { rows, notify } = await doConfirm(client, load(client, b.id), req, 'velozity');
      res.json({ booking: load(client, b.id), plan_rows: rows, week_start: b.week_start, notify });
    } catch (e) { res.status(500).json({ error: String(e.message || e) }); }
  });
  // what the forwarder recorded at pickup, read off the receiving rows the plan pre-populated
  router.get('/:id/receiving', authenticateRequest, requireBookings, (req, res) => {
    const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); if (!b.week_start) return res.json({ rows: [] });
    let rows = []; try { const pos = [...new Set(b.lines.map(l => l.po_number || b.ref))]; rows = db.prepare(`SELECT po_number, supplier_name, received_at_utc, received_at_local, cartons_received, cartons_damaged FROM receiving WHERE client_id = ? AND week_start = ? AND po_number IN (${pos.map(() => '?').join(',')})`).all(client, b.week_start, ...pos); } catch (_) {}
    res.json({ rows });
  });

  // for webhooks: what /v1 gives as price.options / recommendation, from the client's side of the fence
  function clientPrice(client, bid, pre) { const b = forClient(pre || load(client, bid), false); if (!b || !['released', 'confirmed'].includes(b.status)) return null; const opts = b.options || []; return { note: b.release_note || null, options: opts.map(o => ({ id: o.id, label: o.label, carrier: o.carrier || null, price: o.price, currency: 'USD', transit_days: o.transit_days, etd: o.etd || null, eta: o.eta || null, lands: o.lands || null, days_before_need_by: o.days_before_need_by, recommended: !!o.recommended, accepted: !!o.accepted, basis: (o.basis || []).map(l => ({ key: l.key, item: l.label, amount: l.amount })), excluded: o.excluded || [] })), recommended_option_id: b.recommendation ? b.recommendation.option_id : ((opts.find(o => o.recommended) || {}).id || null), accepted_option_id: (opts.find(o => o.accepted) || {}).id || null, recommendation: b.recommendation ? { option_id: b.recommendation.option_id, headline: b.recommendation.headline, reason: b.recommendation.reason, author: b.recommendation.author } : null }; }
  router._internals = { mail, shell, apiBase, appBase, OPS, clientPrice, dashboardData, docs: () => DOCS, CHARGES, scheduleDelivery, deliveryTodayTick, event, gstEstimate, releaseBlockers, productsOverview, PERF, REPORTS, RULE, mailCfg, laneDays, readBody, submitErrors, planRowsFor, writePlan, removePlan, forClient, load, PORTS, PORT_LL, PRODUCT_TYPES, TYPE_LABEL, addrLine, datedPlan, utilisation, cityGuess, EQUIP };
  (log || console).log('[bookings] v1 mounted');
  return router;
};
