/* ── Pinpoint: per-client mail settings ──
   Who an outbound mail is from and who it goes to depends on the client it is about. One
   environment value for the whole system was fine with one client and wrong with two (GRBA's
   first cost request went to ICONIC's forwarder). Every module that mails resolves through
   here; the environment values stay as the fallback so nothing that works today stops.

   Row per client: sender (must be a Resend-verified address), VelOzity's internal inbox for
   that client, the client's own recipients (price ready, summaries, exceptions), the partner
   that collects and moves for them (cost requests, booked-proceed, milestone chases).

   Rules per client (client_rule, key/value): margin_floor_pct, pricing_hours, docs_lead_days,
   digest (0/1), digest_hour (Sydney). Each has a default; a client row overrides it.

   Routes (VelOzity staff only):
     GET  /mail-settings            every client's row (env fallbacks shown as such) + rules
     PUT  /mail-settings/:client    set any of from_addr, internal_to, client_to, partner_to, partner_name
     PUT  /mail-settings/:client/rules   set any rule by key
     PUT  /mail-settings/:client/pages   (admins) turn a client's pages on or off — the capabilities behind the menu
   Internals: resolve(client) → { from, internal_to, client_to, partner_to, partner_name, source }
              rules(client) → { margin_floor_pct, pricing_hours, docs_lead_days, digest, digest_hour, source } */
'use strict';

module.exports = function ({ express, db, authenticateRequest, requireInternalOrg, requireRole, auditLog, writeOpLimiter, parseEmailList }) {
  db.exec(`CREATE TABLE IF NOT EXISTS client_mail (
    client_id TEXT PRIMARY KEY, from_addr TEXT, internal_to TEXT, client_to TEXT, partner_to TEXT, partner_name TEXT,
    updated_by TEXT, updated_at TEXT NOT NULL DEFAULT (datetime('now'))
  )`);
  for (const col of ['overages_to', 'overages_cc']) { try { db.exec(`ALTER TABLE client_mail ADD COLUMN ${col} TEXT`); } catch (_) {} }
  db.exec(`CREATE TABLE IF NOT EXISTS client_rule (client_id TEXT NOT NULL, key TEXT NOT NULL, value TEXT, updated_by TEXT, updated_at TEXT NOT NULL DEFAULT (datetime('now')), PRIMARY KEY (client_id, key))`);
  const str = (v) => (v === null || v === undefined) ? '' : String(v).trim();
  // Rules: key → [default, min, max, label, hint]. The margin floor keeps its environment fallback.
  const RULES = {
    margin_floor_pct: [() => Number(process.env.BOOKING_MARGIN_FLOOR_PCT) > 0 ? Number(process.env.BOOKING_MARGIN_FLOOR_PCT) : 15, 0, 90, 'Margin floor', 'Quote Review warns before releasing a price below this margin. A lower margin is allowed, flagged.', '%'],
    pricing_hours:    [() => 24, 1, 168, 'Pricing promise', 'What the client is told: a price within this many hours of booking. The dashboard flags pricing that runs past it.', 'h'],
    docs_lead_days:   [() => 5, 0, 30, 'Documents lead', 'Days before sailing (or the flight) by which supplier documents must be in; the dashboard and digest raise it from here.', 'days'],
    digest:           [() => 0, 0, 1, 'Daily digest', 'Each morning when something needs attention, and every Monday regardless: a Pulse note, the exceptions with who moves each, and what is moving. To the client recipients, VelOzity copied.', 'on/off'],
    digest_hour:      [() => 7, 0, 23, 'Digest hour', 'Sydney time.', 'h'],
    margin_pct:       [() => 25, 0, 90, 'Target margin', 'Where Quote Review starts each option\'s price: cost ÷ (1 − margin). Editable per option before release.', '%'],
    handling_fee_usd: [() => 0, 0, 5000, 'Handling line', 'A fixed "VelOzity handling, document collection and tracking" line on every door-to-door price basis. 0 hides the line; the margin then spreads across the other lines.', 'USD'],
    // ── Door-to-door pricing (Shelfbot shape): three lines the client reads, computed, not typed ──
    d2d_pricing:      [() => 0, 0, 1, 'Door-to-door pricing', '1: the price is three lines — door to door all inclusive (the partner\'s cost plus the markup below), the VelOzity service charge (per kg or per unit, whichever is higher, within the floor and cap), and import GST estimated at cost. 0: the per-leg basis above.', 'on/off'],
    cost_model_d2d:   [() => 0, 0, 1, 'Partner cost: one rate', '1: the partner is asked for one door-to-door amount (plus transit days and validity) instead of five legs.', 'on/off'],
    markup_air:       [() => 25, 0, 100, 'Markup · air', 'Markup on the partner\'s door-to-door cost for an air option, inside line 1.', '%'],
    markup_sea:       [() => 15, 0, 100, 'Markup · sea', 'Markup on the partner\'s door-to-door cost for a sea option (direct or economy), inside line 1.', '%'],
    surcharge_markup_pct: [() => 15, 0, 100, 'Additional charges markup', 'Markup on a charge the partner adds after acceptance (inspection, exam, storage…). The client sees the marked-up amount only.', '%'],
    surcharge_auto_release_usd: [() => 300, 0, 1000000, 'Additional charge: send without review up to', 'A partner-added charge at or under this (marked up, USD) in a recognised category goes to the client at once; above it, or “other”, it waits for one click on the desk.', 'USD'],
    service_per_kg:   [() => 0.5, 0, 50, 'Service charge per kg', 'The VelOzity service charge: per chargeable kg or per unit, whichever is higher.', 'USD'],
    service_per_unit: [() => 0.5, 0, 50, 'Service charge per unit', 'See per kg.', 'USD'],
    service_min_usd:  [() => 150, 0, 5000, 'Service charge floor', 'The least the service line can be on one shipment.', 'USD'],
    service_cap_usd:  [() => 750, 0, 50000, 'Service charge cap', 'The most the service line can be on one shipment (a container).', 'USD'],
    invoice_gst_free: [() => 1, 0, 1, 'Invoice lines GST-free', '1: the door-to-door and service lines carry no GST (international transport and arranging it, to the place of consignment). 0: 10% GST is added to the invoice. Confirm with the accountant.', 'on/off'],
    payment_terms_days: [() => 14, 0, 90, 'Payment terms', 'Days from invoice date to due date on this client\'s invoices.', 'd'],
    docs_mail_mode:   [() => 0, 0, 1, 'Document mail: daily digest', '0: each booking mails its owners as documents fall due (ask, reminder, overdue, second chase). 1: the ask at confirmation still goes per booking; after that, each partner or supplier gets one digest a day across all bookings, only on days with something new or overdue. VelOzity is copied only when something is overdue.', 'on/off'],
    docs_digest_hour: [() => 9, 0, 23, 'Digest hour', 'Local hour at which the daily document digest goes out.', 'h'],
    docs_digest_utc_offset: [() => 8, -12, 14, 'Digest time zone', 'UTC offset of the digest hour (8 = China / Singapore / Perth, 10 or 11 = Sydney).', 'UTC'],
    spare_uid_labels: [() => 0, 0, 50, 'Spare UID labels', 'With each plan upload, this many extra UID labels per PO / SKU the first time it gets labels in a week — a separate run and PDF per PO, never counted against the plan. 0: none.', 'labels'],
    week_invoices: [() => 0, 0, 1, 'Week invoices', 'Once a week shows Receiving and VAS signed off in the Week Hub, its VAS, SEA and AIR invoices are created as drafts (06:00 Sydney, daily look-back of four weeks) and put on the VelOzity admin queue in Pinpoint Go to send. 1: on.', 'on/off'],
    pulse_api_daily_cap: [() => 200, 0, 5000, 'Pulse API calls per day', 'How many questions a day this client may ask Pulse through POST /v1/pulse/ask across all its API keys (Sydney day). 0: the API channel is off for this client. Every call is metered to the client in Finance.', 'calls'],
    delivery_change_fee_usd: [() => 0, 0, 5000, 'Delivery slot change fee', 'Charged to the client (USD, as shown to them) when they ask to move a booked delivery day or window; 0: no fee. Added as an additional charge the moment the change is asked for.', 'USD'],
    // ── Sea freight quotes: the client chooses the sailing (Freight quotes → Sea) ──
    sea_quotes:       [() => 0, 0, 2, 'Sea quotes', '0: off — nothing runs, nothing shows. 1: internal — the partner costs each week, VelOzity sees the page, the client sees nothing. 2: on — the client approves Plan A / B; the approved sailing feeds the plan and the SEA invoice.', '0 off · 1 internal · 2 on'],
    // ── Overages: units above plan + tolerance, by PO × SKU — the client accepts or rejects (Operations → Overages) ──
    readiness:        [() => 0, 0, 2, 'Vendor readiness', '0: off. 1: on — a link per supplier per plan week asking for handover dates, sent from the Commitments page. 2: on with chases — Pulse sends the link after the plan upload, chases twice, then tells the client (Drop 3).', '0 off · 1 on · 2 chased'],
    commitments:      [() => 0, 0, 2, 'Commitments', '0: measure only — KPI and obligation clocks run and the scorecard is computed, nothing reaches an invoice. 1: propose — credits and Part B charges are drafted and held for a VelOzity admin. 2: commit — credit notes and charge lines go to invoices. The Commitments page shows for VelOzity at every level and for the client from level 1.', '0 measure · 1 propose · 2 commit'],
    overages:         [() => 0, 0, 2, 'Overages', '0: off — nothing runs, nothing shows. 1: internal — VelOzity sees the page and the Control Tower row, the client sees nothing, no mail. 2: on — the client decides on Pinpoint or Go, Accept / Reject mail at 06:00 Tue–Fri from Pulse when something new was reported, Friday 10:00 Sydney closes the week (undecided = accepted).', '0 off · 1 internal · 2 on'],
    sea_anchor:       [() => 0, 0, 1, 'Sea quotes anchor', '0: the goods-ready date on each booking. 1: the ex-factory week — every Monday the week “weeks ahead” out is opened and the partner asked to cost it (ICONIC).', '0 goods ready · 1 ex-factory week'],
    sea_lead_days:    [() => 2, 0, 15, 'Sea sailing lead', 'Working days from the anchor (handover Monday or goods ready) to the earliest usable cut-off; a sailing closing before that is shown but not bookable. ICONIC: 4 (Monday → Friday).', 'days'],
    sea_markup_pct:   [() => 12, 0, 100, 'Markup · sea quotes', 'On the carrier’s published container rate, ocean freight only; origin and destination charges stay on the rate card. Overridable per week on the VelOzity view.', '%'],
    sea_horizon_weeks: [() => 4, 1, 8, 'Sea quotes weeks ahead', 'For the ex-factory anchor: how many weeks ahead the week is opened each Monday.', 'weeks'],
    sea_auto_choose:  [() => 1, 0, 1, 'Sea quotes Friday auto-choice', 'No approval by Friday: the carrier of the last approval (closest transit, else Pulse’s pick) is booked and marked auto. 0: the week waits.', 'on/off'],
    hs_required:      [() => 0, 0, 1, 'HS code and value before release', '1: a price cannot be released until every line carries an HS code and a unit purchase price, so duty and GST are checked before the client sees a number.', 'on/off'],
  };
  function rules(client) {
    const out = { client_id: client, source: {} }; let rows = []; try { rows = db.prepare('SELECT key, value FROM client_rule WHERE client_id = ?').all(client); } catch (_) {}
    const set = Object.fromEntries(rows.map(r => [r.key, r.value]));
    for (const [k, [dflt]] of Object.entries(RULES)) { const v = set[k]; if (v !== undefined && v !== null && v !== '' && Number.isFinite(Number(v))) { out[k] = Number(v); out.source[k] = 'client'; } else { out[k] = dflt(); out.source[k] = k === 'margin_floor_pct' && Number(process.env.BOOKING_MARGIN_FLOOR_PCT) > 0 ? 'env:BOOKING_MARGIN_FLOOR_PCT' : 'default'; } }
    return out;
  }
  // Pages: the capabilities that decide a client's menu, with the words the menu uses. Anything not
  // listed here (ICONIC's VAS/UID/APO set, SFTP…) stays code-managed and is neither shown nor touched.
  const PAGES = [
    ['dashboard', 'Dashboard', 'the door-to-door home: bookings in flight, exceptions, products — also enables Performance'],
    ['bookings', 'Bookings', 'the client writes the ask; VelOzity prices it'],
    ['live_map', 'Transit Movements', 'containers and flights on the shared board'],
    ['receiving_ops', 'Receiving', 'what arrived, by PO'],
    ['partner_ops', 'Partner operations', 'the partner (forwarder) organisation serving this client may collect, add containers / AWBs and mark milestones — Operations only, never prices'],
    ['pickup_receiving', 'Pickup wording', 'Receiving reads as Pickups; suppliers as pickup addresses'],
    ['reports', 'Reports', 'weekly ops overview and transit & delivery tracking (VAS / UID / APO cards stay ICONIC-only)'],
    ['week_hub', 'Week Hub', 'the weekly plan upload view (ICONIC, EHP)'],
    ['executive', 'Executive', 'the executive summary page'],
  ];
  function pages(client) { let on = []; try { on = db.prepare('SELECT capability FROM client_capability WHERE client_id = ? AND enabled = 1').all(client).map(r => r.capability); } catch (_) {} return PAGES.map(([key, label, hint]) => ({ key, label, hint, on: on.includes(key) })); }
  const ruleCatalogue = () => Object.entries(RULES).map(([key, [dflt, min, max, label, hint, unit]]) => ({ key, default: dflt(), min, max, label, hint, unit }));
  const list = (v) => (parseEmailList ? parseEmailList(v) : str(v).split(',').map(s => s.trim()).filter(Boolean));
  const okAddr = (a) => /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(a);

  // Environment fallbacks, by purpose. Bookings first, then the older per-feature values, so a
  // client with no row behaves exactly as before this table existed.
  const ENV = {
    from:        ['BOOKING_EMAIL_FROM', 'PULSE_SUMMARY_FROM', 'EXCEPTION_EMAIL_FROM'],
    internal_to: ['BOOKING_INTERNAL_EMAIL_TO', 'D2D_INTERNAL_EMAIL_TO', 'AIR_QUOTE_INTERNAL_EMAIL_TO', 'EXCEPTION_EMAIL_TO_INTERNAL'],
    client_to:   ['BOOKING_CLIENT_EMAIL_TO', 'EXCEPTION_EMAIL_TO_CLIENT'],
    partner_to:  ['BOOKING_PARTNER_EMAIL_TO', 'AIR_QUOTE_PARTNER_EMAIL_TO'],
  };
  const envFirst = (keys) => { for (const k of keys) if (str(process.env[k])) return { value: str(process.env[k]), key: k }; return { value: '', key: null }; };

  function row(client) { return db.prepare('SELECT * FROM client_mail WHERE client_id = ?').get(client) || null; }
  // The environment values were set up for one client (MAIL_ENV_CLIENT, ICONIC unless told
  // otherwise). The sender and VelOzity's own inbox are safe to lend to every client; the client's
  // recipients and the partner are not — an empty slot on another client used to send that
  // client's price-ready mail to ICONIC's people. For any other client those two slots fall back to
  // nothing, and the send site tells VelOzity the mail was not sent.
  const ENV_OWNER = () => str(process.env.MAIL_ENV_CLIENT || 'ICONIC').toUpperCase();
  const OWN_ONLY = new Set(['client_to', 'partner_to']);
  function resolve(client) {
    const r = row(client) || {}; const out = { client_id: client, source: {}, missing: [] };
    const lend = str(client).toUpperCase() === ENV_OWNER();
    for (const k of ['from', 'internal_to', 'client_to', 'partner_to']) {
      const col = k === 'from' ? 'from_addr' : k;
      if (str(r[col])) { out[k] = str(r[col]); out.source[k] = 'client'; }
      else if (OWN_ONLY.has(k) && !lend) { out[k] = ''; out.source[k] = 'unset'; out.missing.push(k); }
      else { const e = envFirst(ENV[k]); out[k] = e.value; out.source[k] = e.key ? 'env:' + e.key : 'unset'; if (!e.value) out.missing.push(k); }
    }
    out.partner_name = str(r.partner_name) || null;
    out.overages_to = str(r.overages_to) || ''; out.source.overages_to = out.overages_to ? 'client' : 'unset';
    out.overages_cc = str(r.overages_cc) || ''; out.source.overages_cc = out.overages_cc ? 'client' : (out.internal_to ? 'internal' : 'unset');
    out.env_owner = ENV_OWNER();
    return out;
  }

  const router = express.Router();
  router.get('/', authenticateRequest, requireInternalOrg, auditLog('view_mail_settings'), (req, res) => {
    const q = (sql) => { try { return db.prepare(sql).all().map(x => x.client_id); } catch (_) { return []; } };
    const clients = [...new Set([...q("SELECT DISTINCT client_id FROM client_capability WHERE client_id <> '__meta'"), ...q('SELECT DISTINCT client_id FROM booking'), ...q('SELECT client_id FROM client_mail')])].filter(Boolean).sort();
    res.json({ clients: clients.map(c => ({ ...resolve(c), set: row(c) || null, rules: rules(c), pages: pages(c) })), rule_catalogue: ruleCatalogue() });
  });
  router.put('/:client', authenticateRequest, requireInternalOrg, writeOpLimiter, auditLog('set_mail_settings'), (req, res) => {
    const client = str(req.params.client).toUpperCase(); if (!/^[A-Z0-9_-]{2,24}$/.test(client)) return res.status(400).json({ error: 'client' });
    const b = req.body || {}; const vals = {}; const errs = [];
    for (const k of ['from_addr', 'internal_to', 'client_to', 'partner_to', 'overages_to', 'overages_cc']) {
      if (!(k in b)) continue; const v = str(b[k]);
      if (v) { const addrs = k === 'from_addr' ? [v.replace(/^.*<([^>]+)>.*$/, '$1')] : list(v); const bad = addrs.filter(a => !okAddr(a)); if (bad.length) errs.push(`${k}: ${bad.join(', ')} is not an address`); if (k !== 'from_addr' && addrs.length > 10) errs.push(`${k}: at most 10 addresses`); }
      vals[k] = v || null;
    }
    if ('partner_name' in b) vals.partner_name = str(b.partner_name).slice(0, 80) || null;
    if (errs.length) return res.status(400).json({ error: 'invalid', message: errs.join('; ') });
    if (!Object.keys(vals).length) return res.status(400).json({ error: 'nothing to set' });
    const ex = row(client) || {}; const merged = { ...ex, ...vals };
    db.prepare(`INSERT INTO client_mail (client_id, from_addr, internal_to, client_to, partner_to, partner_name, overages_to, overages_cc, updated_by, updated_at) VALUES (@client_id,@from_addr,@internal_to,@client_to,@partner_to,@partner_name,@overages_to,@overages_cc,@updated_by,@updated_at)
      ON CONFLICT(client_id) DO UPDATE SET from_addr=excluded.from_addr, internal_to=excluded.internal_to, client_to=excluded.client_to, partner_to=excluded.partner_to, partner_name=excluded.partner_name, overages_to=excluded.overages_to, overages_cc=excluded.overages_cc, updated_by=excluded.updated_by, updated_at=excluded.updated_at`)
      .run({ client_id: client, from_addr: merged.from_addr || null, internal_to: merged.internal_to || null, client_to: merged.client_to || null, partner_to: merged.partner_to || null, partner_name: merged.partner_name || null, overages_to: merged.overages_to || null, overages_cc: merged.overages_cc || null, updated_by: (req.auth && req.auth.userId) || null, updated_at: new Date().toISOString() });
    res.json({ ok: true, ...resolve(client), set: row(client) });
  });

  router.put('/:client/rules', authenticateRequest, requireInternalOrg, writeOpLimiter, auditLog('set_client_rules'), (req, res) => {
    const client = str(req.params.client).toUpperCase(); if (!/^[A-Z0-9_-]{2,24}$/.test(client)) return res.status(400).json({ error: 'client' });
    const b = req.body || {}; const errs = []; const ups = [];
    for (const [k, [, min, max, label]] of Object.entries(RULES)) {
      if (!(k in b)) continue; const raw = b[k];
      if (raw === null || raw === '') { ups.push([k, null]); continue; }
      const v = typeof raw === 'boolean' ? (raw ? 1 : 0) : Number(raw);
      if (!Number.isFinite(v) || v < min || v > max) { errs.push(`${label}: ${min}–${max}`); continue; }
      ups.push([k, String(v)]);
    }
    if (errs.length) return res.status(400).json({ error: 'invalid', message: errs.join('; ') });
    if (!ups.length) return res.status(400).json({ error: 'nothing to set' });
    const by = (req.auth && req.auth.userId) || null; const t = new Date().toISOString();
    const put = db.prepare(`INSERT INTO client_rule (client_id, key, value, updated_by, updated_at) VALUES (?,?,?,?,?) ON CONFLICT(client_id, key) DO UPDATE SET value=excluded.value, updated_by=excluded.updated_by, updated_at=excluded.updated_at`);
    const del = db.prepare('DELETE FROM client_rule WHERE client_id = ? AND key = ?');
    db.transaction(() => { for (const [k, v] of ups) v === null ? del.run(client, k) : put.run(client, k, v, by, t); })();
    res.json({ ok: true, rules: rules(client) });
  });

  router.put('/:client/pages', authenticateRequest, requireRole ? requireRole(['admin']) : requireInternalOrg, requireInternalOrg, writeOpLimiter, auditLog('set_client_pages'), (req, res) => {
    const client = str(req.params.client).toUpperCase(); if (!/^[A-Z0-9_-]{2,24}$/.test(client)) return res.status(400).json({ error: 'client' });
    const b = req.body || {}; const keys = new Set(PAGES.map(p => p[0])); const ups = Object.entries(b).filter(([k]) => keys.has(k)).map(([k, v]) => [k, v === true || v === 1 || v === '1' || v === 'on' ? 1 : 0]);
    if (!ups.length) return res.status(400).json({ error: 'nothing to set' });
    const put = db.prepare(`INSERT INTO client_capability (client_id, capability, enabled) VALUES (?,?,?) ON CONFLICT(client_id, capability) DO UPDATE SET enabled=excluded.enabled`);
    db.transaction(() => { for (const [k, v] of ups) put.run(client, k, v); })();
    res.json({ ok: true, pages: pages(client) });
  });

  router._internals = { resolve, row, rules, RULES, pages, PAGES };
  return router;
};
