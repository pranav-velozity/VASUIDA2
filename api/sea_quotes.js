// ── Sea freight quotes: the client chooses the sailing; the plan, the containers and the invoice follow ──
// Everything here sits behind the client rule `sea_quotes`: 0 off (nothing runs, nothing shows),
// 1 internal (the partner costs the week, VelOzity sees the page, the client sees nothing), 2 on.
//
// Shape: a DECISION is one choice of sailing. For an ex-factory client (ICONIC) it is a week —
// every Monday the week `sea_horizon_weeks` out is opened and the partner is asked to cost it. For
// a bookings client it hangs off the booking's goods-ready date. Either way the anchor date plus
// `sea_lead_days` working days is the earliest usable cut-off; a sailing that closes before that
// is shown but not bookable.
//
// Rates are MONTHLY per carrier (the carrier's published container rate, ocean only — origin and
// destination charges stay on the rate card as today); sailings are WEEKLY per carrier. The partner
// gets one link per decision covering every carrier on the client's panel, prefilled from the month's
// rates so they touch only what changed; from the 15th the link also asks for next month's rates.
// Price = cost × (1 + markup). Approval freezes the prices and the sailing on the decision.
//
// Drop 1: rules, panel, rates, sailings, the Monday opener, the partner link, performance, the
// VelOzity view, approval by an admin. Drop 2: the client page, alerts, Friday auto-choice, Pulse,
// Go. Drop 3: hand-off into the week plan, the SEA invoice, the partner booking mail, /v1.
module.exports = function seaQuotes(deps) {
  const { db, RULE, BI, consignments, authenticateRequest, requireRole, requireInternalOrg, tenancyResolve, writeOpLimiter, log } = deps; const L = log || console;
  const SPINE = deps.spine || null;
  const crypto = require('crypto'); const WD = require('./workdays'); const ORIGIN = { holidays: false };
  const str = (v) => String(v == null ? '' : v).trim(); const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n : null; };
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const now = () => new Date().toISOString(); const id = (p) => p + '_' + crypto.randomBytes(8).toString('hex');
  const isYmd = (s) => /^\d{4}-\d{2}-\d{2}$/.test(String(s || ''));
  const sydDay = (t) => new Intl.DateTimeFormat('en-CA', { timeZone: 'Australia/Sydney', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date(t == null ? Date.now() : t));
  const sydHour = () => Number(new Intl.DateTimeFormat('en-GB', { timeZone: 'Australia/Sydney', hour: '2-digit', hour12: false }).format(new Date()));
  const sydDow = () => new Date(sydDay() + 'T00:00:00Z').getUTCDay();   // 0 Sun … 6 Sat
  const addDays = (ymd, n) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
  const dayDiff = (a, b) => Math.round((new Date(b + 'T00:00:00Z') - new Date(a + 'T00:00:00Z')) / 86400000);
  const mondayOf = (ymd) => { const d = new Date(ymd + 'T00:00:00Z'); const wd = (d.getUTCDay() + 6) % 7; d.setUTCDate(d.getUTCDate() - wd); return d.toISOString().slice(0, 10); };
  const isoWeek = (ymd) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + 4 - ((d.getUTCDay() + 6) % 7 + 1)); const y = new Date(Date.UTC(d.getUTCFullYear(), 0, 1)); return 'W' + String(Math.ceil(((d - y) / 86400000 + 1) / 7)).padStart(2, '0'); };
  const monthOf = (ymd) => String(ymd || '').slice(0, 7);
  const nextMonth = (ym) => { const [y, m] = ym.split('-').map(Number); return m === 12 ? `${y + 1}-01` : `${y}-${String(m + 1).padStart(2, '0')}`; };
  const fmtD = (ymd) => { if (!isYmd(ymd)) return '—'; const d = new Date(ymd + 'T00:00:00Z'); return d.toLocaleDateString('en-AU', { weekday: 'short', day: 'numeric', month: 'short', timeZone: 'UTC' }).replace(',', ''); };
  const money = (v) => 'USD ' + Number(v || 0).toLocaleString('en-US', { maximumFractionDigits: 0 });
  const round = (v) => Math.round(Number(v || 0));

  db.exec(`
    CREATE TABLE IF NOT EXISTS sq_carrier (
      id TEXT PRIMARY KEY, client_id TEXT NOT NULL, seq INTEGER NOT NULL DEFAULT 1,
      name TEXT NOT NULL, scac TEXT, service TEXT, origin_port TEXT, dest_port TEXT,
      active INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL, updated_at TEXT
    );
    CREATE INDEX IF NOT EXISTS idx_sq_carrier ON sq_carrier(client_id, active, seq);
    CREATE TABLE IF NOT EXISTS sq_rate (
      id TEXT PRIMARY KEY, carrier_id TEXT NOT NULL, month TEXT NOT NULL,
      cost_20 REAL, cost_40 REAL, valid_to TEXT, transit_days REAL,
      entered_by TEXT, entered_at TEXT NOT NULL, UNIQUE (carrier_id, month)
    );
    CREATE TABLE IF NOT EXISTS sq_decision (
      id TEXT PRIMARY KEY, client_id TEXT NOT NULL,
      anchor_kind TEXT NOT NULL,           -- week | booking
      anchor_date TEXT NOT NULL,           -- handover Monday, or goods ready
      week_start TEXT, booking_id TEXT,
      origin_port TEXT, dest_port TEXT,
      lead_days INTEGER NOT NULL DEFAULT 2, cutoff_from TEXT NOT NULL,
      state TEXT NOT NULL DEFAULT 'open',  -- open | costed | approved
      containers_20 INTEGER NOT NULL DEFAULT 0, containers_40 INTEGER NOT NULL DEFAULT 0, same_sailing INTEGER NOT NULL DEFAULT 1,
      markup_pct REAL NOT NULL DEFAULT 0,
      plan_a TEXT, plan_b TEXT,
      approved_by TEXT, approved_at TEXT, approved_how TEXT, approved_total REAL,
      partner_sent_at TEXT, partner_costed_at TEXT, partner_by TEXT, partner_note TEXT, partner_told_at TEXT,
      alerts TEXT, created_at TEXT NOT NULL, updated_at TEXT,
      UNIQUE (client_id, anchor_kind, anchor_date, booking_id)
    );
    CREATE INDEX IF NOT EXISTS idx_sq_decision ON sq_decision(client_id, anchor_date);
    CREATE TABLE IF NOT EXISTS sq_sailing (
      id TEXT PRIMARY KEY, decision_id TEXT NOT NULL, carrier_id TEXT NOT NULL,
      cutoff TEXT, etd TEXT, eta TEXT, transit_days REAL,
      cost_20 REAL, cost_40 REAL, price_20 REAL, price_40 REAL,
      bookable INTEGER NOT NULL DEFAULT 0, reason TEXT, note TEXT, updated_at TEXT,
      UNIQUE (decision_id, carrier_id)
    );
    CREATE TABLE IF NOT EXISTS sq_token (
      token TEXT PRIMARY KEY, decision_id TEXT NOT NULL, purpose TEXT NOT NULL,
      expires_at TEXT NOT NULL, used_at TEXT, created_at TEXT NOT NULL
    );
  `);
  try { db.exec('ALTER TABLE sq_decision ADD COLUMN partner_told_at TEXT'); } catch (_) {}

  // ── rules ──
  const rule = (client, k, dflt) => { try { const v = RULE(client)[k]; return v == null ? dflt : Number(v); } catch (_) { return dflt; } };
  const level = (client) => rule(client, 'sea_quotes', 0);
  const cfg = (client) => ({ level: level(client), anchor: rule(client, 'sea_anchor', 0) === 1 ? 'week' : 'booking', lead_days: rule(client, 'sea_lead_days', 2), markup_pct: rule(client, 'sea_markup_pct', 12), auto_choose: rule(client, 'sea_auto_choose', 1) === 1, horizon_weeks: rule(client, 'sea_horizon_weeks', 4) });

  // ── carriers (the panel) ──
  const carriers = (client, all) => db.prepare(`SELECT * FROM sq_carrier WHERE client_id = ? ${all ? '' : 'AND active = 1'} ORDER BY seq, name`).all(client);
  const carrier = (cid) => db.prepare('SELECT * FROM sq_carrier WHERE id = ?').get(cid);
  function putCarrier(client, c, who) {
    const name = str(c.name).slice(0, 80); if (!name) return { error: 'name' };
    const scac = str(c.scac).toUpperCase().slice(0, 6) || null; const service = str(c.service).slice(0, 80) || null;
    const op = str(c.origin_port).toUpperCase().slice(0, 8) || null; const dp = str(c.dest_port).toUpperCase().slice(0, 8) || null;
    const seq = num(c.seq) || 1; const active = c.active === false || Number(c.active) === 0 ? 0 : 1; const t = now();
    if (c.id) { const ex = carrier(c.id); if (!ex || ex.client_id !== client) return { error: 'not_found' };
      db.prepare('UPDATE sq_carrier SET name = ?, scac = ?, service = ?, origin_port = ?, dest_port = ?, seq = ?, active = ?, updated_at = ? WHERE id = ?').run(name, scac, service, op, dp, seq, active, t, c.id); return { id: c.id }; }
    if (carriers(client).length >= 5 && active) return { error: 'panel_full', message: 'A panel holds five carriers; retire one first.' };
    const cid = id('car'); db.prepare('INSERT INTO sq_carrier (id, client_id, seq, name, scac, service, origin_port, dest_port, active, created_at) VALUES (?,?,?,?,?,?,?,?,?,?)').run(cid, client, seq, name, scac, service, op, dp, active, t); return { id: cid };
  }
  // Normalise a free-text carrier (the link form, the weekly cost capture) onto the panel: SCAC first,
  // then the panel name inside the text, then the text inside the panel name. Nothing matched → null.
  function matchCarrier(client, text, scac) {
    const list = carriers(client, true); const s = str(scac).toUpperCase(); const t = str(text).toUpperCase();
    if (s) { const m = list.find(c => c.scac && c.scac === s); if (m) return m; }
    if (!t) return null;
    return list.find(c => t.includes(c.name.toUpperCase())) || list.find(c => c.name.toUpperCase().includes(t)) || list.find(c => c.scac && t.includes(c.scac)) || null;
  }

  // ── monthly rates ──
  const rates = (client, months) => { const ph = months.map(() => '?').join(','); return db.prepare(`SELECT r.*, c.name, c.seq FROM sq_rate r JOIN sq_carrier c ON c.id = r.carrier_id WHERE c.client_id = ? AND r.month IN (${ph}) ORDER BY r.month, c.seq`).all(client, ...months); };
  const rateFor = (cid, month) => db.prepare('SELECT * FROM sq_rate WHERE carrier_id = ? AND month = ?').get(cid, month) || db.prepare('SELECT * FROM sq_rate WHERE carrier_id = ? AND month < ? ORDER BY month DESC LIMIT 1').get(cid, month);
  function putRate(cid, month, r, who) {
    if (!/^\d{4}-\d{2}$/.test(String(month || ''))) return { error: 'month' };
    const c20 = num(r.cost_20), c40 = num(r.cost_40); if (c20 == null && c40 == null) return { skipped: 'empty' };
    const validTo = isYmd(r.valid_to) ? r.valid_to : null; const tr = num(r.transit_days); const t = now();
    db.prepare(`INSERT INTO sq_rate (id, carrier_id, month, cost_20, cost_40, valid_to, transit_days, entered_by, entered_at) VALUES (?,?,?,?,?,?,?,?,?)
      ON CONFLICT(carrier_id, month) DO UPDATE SET cost_20 = excluded.cost_20, cost_40 = excluded.cost_40, valid_to = COALESCE(excluded.valid_to, sq_rate.valid_to), transit_days = COALESCE(excluded.transit_days, sq_rate.transit_days), entered_by = excluded.entered_by, entered_at = excluded.entered_at`)
      .run(id('rate'), cid, month, c20, c40, validTo, tr, who || null, t);
    return { ok: true };
  }

  // ── decisions ──
  const price = (cost, pct) => cost == null ? null : Math.round(Number(cost) * (1 + Number(pct || 0) / 100));
  const decision = (did) => db.prepare('SELECT * FROM sq_decision WHERE id = ?').get(did);
  const sailings = (did) => db.prepare('SELECT s.*, c.name, c.scac, c.service, c.seq FROM sq_sailing s JOIN sq_carrier c ON c.id = s.carrier_id WHERE s.decision_id = ? ORDER BY c.seq').all(did);
  // Open (or find) the decision for an anchor. Sailing rows are created empty for every active
  // carrier so the partner form and the page always show the whole panel.
  function open(client, kind, anchorDate, extra) {
    const C = cfg(client); const bid = extra && extra.booking_id || null;
    let d = db.prepare('SELECT * FROM sq_decision WHERE client_id = ? AND anchor_kind = ? AND anchor_date = ? AND COALESCE(booking_id, \'\') = COALESCE(?, \'\')').get(client, kind, anchorDate, bid);
    const t = now();
    if (!d) {
      const cutoffFrom = WD.addWorkdays(anchorDate, C.lead_days, ORIGIN);
      const did = id('sqd');
      db.prepare(`INSERT INTO sq_decision (id, client_id, anchor_kind, anchor_date, week_start, booking_id, origin_port, dest_port, lead_days, cutoff_from, state, containers_20, containers_40, same_sailing, markup_pct, created_at)
        VALUES (?,?,?,?,?,?,?,?,?,?,'open',?,?,1,?,?)`).run(did, client, kind, anchorDate, kind === 'week' ? mondayOf(anchorDate) : null, bid, extra && extra.origin_port || null, extra && extra.dest_port || null, C.lead_days, cutoffFrom, num(extra && extra.containers_20) || 0, num(extra && extra.containers_40) || 0, C.markup_pct, t);
      d = decision(did);
    }
    for (const c of carriers(client)) db.prepare('INSERT OR IGNORE INTO sq_sailing (id, decision_id, carrier_id, bookable) VALUES (?,?,?,0)').run(id('sail'), d.id, c.id);
    return d;
  }
  // A sailing is bookable when its cut-off is on or after the anchor + lead, and it has an ETD.
  function judge(d, s) {
    if (!isYmd(s.etd)) return { bookable: 0, reason: 'no sailing this week' };
    if (!isYmd(s.cutoff)) return { bookable: 0, reason: 'no cut-off given' };
    if (s.cutoff < d.cutoff_from) return { bookable: 0, reason: `cut-off before ${fmtD(d.cutoff_from)}` };
    if (s.cost_20 == null && s.cost_40 == null) return { bookable: 0, reason: 'not costed' };
    return { bookable: 1, reason: null };
  }
  function writeSailing(d, carrierId, s, who) {
    const cutoff = isYmd(s.cutoff) ? s.cutoff : null, etd = isYmd(s.etd) ? s.etd : null; let eta = isYmd(s.eta) ? s.eta : null;
    let tr = num(s.transit_days); if (etd && eta) tr = dayDiff(etd, eta); else if (etd && tr != null && !eta) eta = addDays(etd, tr);
    const c20 = num(s.cost_20), c40 = num(s.cost_40); const pct = d.markup_pct;
    const row = { cutoff, etd, eta, transit_days: tr, cost_20: c20, cost_40: c40, price_20: price(c20, pct), price_40: price(c40, pct), note: str(s.note).slice(0, 300) || null };
    const j = s.absent ? { bookable: 0, reason: 'no sailing this week' } : judge(d, row);
    db.prepare(`UPDATE sq_sailing SET cutoff = ?, etd = ?, eta = ?, transit_days = ?, cost_20 = ?, cost_40 = ?, price_20 = ?, price_40 = ?, bookable = ?, reason = ?, note = ?, updated_at = ? WHERE decision_id = ? AND carrier_id = ?`)
      .run(row.cutoff, row.etd, row.eta, row.transit_days, row.cost_20, row.cost_40, row.price_20, row.price_40, j.bookable, j.reason, row.note, now(), d.id, carrierId);
  }
  // Re-price every unapproved sailing from the decision's markup (an override, or a rate-card change).
  function reprice(d) { if (d.state === 'approved') return; for (const s of sailings(d.id)) db.prepare('UPDATE sq_sailing SET price_20 = ?, price_40 = ? WHERE id = ?').run(price(s.cost_20, d.markup_pct), price(s.cost_40, d.markup_pct), s.id); }
  const weekTotal = (d, s) => (s.price_20 == null && s.price_40 == null) || !((d.containers_20 || 0) + (d.containers_40 || 0)) ? null : round((d.containers_20 || 0) * (s.price_20 || 0) + (d.containers_40 || 0) * (s.price_40 || 0));
  const weekCost = (d, s) => (s.cost_20 == null && s.cost_40 == null) || !((d.containers_20 || 0) + (d.containers_40 || 0)) ? null : round((d.containers_20 || 0) * (s.cost_20 || 0) + (d.containers_40 || 0) * (s.cost_40 || 0));

  // ── the container counts, from the plan when the client has one ──
  function plannedContainers(client, weekStart) {
    try { const rows = db.prepare(`SELECT size_ft, COUNT(*) n FROM consignment WHERE client_id = ? AND week_start = ? AND mode = 'Sea' AND COALESCE(status,'') <> 'cancelled' GROUP BY size_ft`).all(client, weekStart);
      let c20 = 0, c40 = 0; for (const r of rows) { if (/20/.test(String(r.size_ft || ''))) c20 += r.n; else c40 += r.n; } return { containers_20: c20, containers_40: c40, known: rows.length > 0 }; } catch (_) { return { containers_20: 0, containers_40: 0, known: false }; }
  }

  // ── approval: freeze ──
  function approve(d, planA, planB, who, how) {
    const list = sailings(d.id); const a = list.find(s => s.id === planA || s.carrier_id === planA); const b = planB ? list.find(s => s.id === planB || s.carrier_id === planB) : null;
    if (!((d.containers_20 || 0) + (d.containers_40 || 0))) return { error: 'containers', message: 'How many containers? Set the 20\' and 40\' HQ counts first.' };
    if (!a) return { error: 'plan_a' }; if (!a.bookable) return { error: 'plan_a_not_bookable', message: a.reason };
    if (b && b.id === a.id) return { error: 'plan_b_same' }; if (b && !b.bookable) return { error: 'plan_b_not_bookable', message: b.reason };
    const t = now(); const total = weekTotal(d, a);
    db.prepare(`UPDATE sq_decision SET state = 'approved', plan_a = ?, plan_b = ?, approved_by = ?, approved_at = ?, approved_how = ?, approved_total = ?, updated_at = ? WHERE id = ?`).run(a.id, b ? b.id : null, who || null, t, how || 'client', total, t, d.id);
    L.log(`[sea] ${d.client_id} ${label(d)}: approved ${a.name}${b ? ' · B ' + b.name : ''} ${money(total)} by ${who || how}`);
    try {   // spine: the week's sea option approved — by the client, VelOzity, or auto-chosen (auto = the B44 evidence)
      if (SPINE) SPINE.emit('sea_option.approved', { type: 'week', id: d.week_start || d.anchor_date, week: d.week_start || d.anchor_date }, { client: d.client_id, source: how === 'auto' ? 'pulse' : (how === 'client' ? 'client' : 'person'), actor: who || how,
        payload: { decision_id: d.id, carrier: a.name || null, transit_days: a.transit_days != null ? a.transit_days : null, cutoff: a.cutoff || a.cut_off || null, etd: a.etd || null, containers_20: d.containers_20 || 0, containers_40: d.containers_40 || 0, how, total } });
    } catch (_) {}
    return { ok: true, plan_a: a.id, plan_b: b ? b.id : null, total };
  }
  const label = (d) => d.anchor_kind === 'week' ? isoWeek(d.anchor_date) : (d.booking_id || d.anchor_date);

  // ── performance: the carrier's last ten arrivals on the client's lane, promised vs achieved ──
  // Achieved transit (departed → arrived actuals) against the first quote (baseline, else the quote),
  // which is what the client experienced; a carrier that re-quotes late every week does not score
  // on time. Rolled = sailed more than two days after the planned departure.
  function performance(client) {
    const panel = carriers(client, true); const out = {};
    for (const c of panel) out[c.id] = { carrier_id: c.id, name: c.name, sailings: [], on_time: 0, late_1_2: 0, late_3: 0, rolled: 0, avg_late: null, n: 0 };
    let rows = []; try { rows = db.prepare(`SELECT c.consignment_uid uid, c.carrier, c.scac, c.transit_days, c.baseline_transit_days,
        (SELECT actual_at FROM consignment_milestone m WHERE m.consignment_uid = c.consignment_uid AND m.stage = 'departed') dep_act,
        (SELECT planned_at FROM consignment_milestone m WHERE m.consignment_uid = c.consignment_uid AND m.stage = 'departed') dep_plan,
        (SELECT actual_at FROM consignment_milestone m WHERE m.consignment_uid = c.consignment_uid AND m.stage = 'arrived') arr_act
        FROM consignment c WHERE c.client_id = ? AND c.mode = 'Sea' AND COALESCE(c.status,'') <> 'cancelled' AND c.carrier IS NOT NULL ORDER BY c.week_start DESC LIMIT 400`).all(client); } catch (_) {}
    for (const r of rows) {
      const c = matchCarrier(client, r.carrier, r.scac); if (!c || !out[c.id]) continue; const o = out[c.id]; if (o.sailings.length >= 10) continue;
      const dep = String(r.dep_act || '').slice(0, 10), arr = String(r.arr_act || '').slice(0, 10); if (!isYmd(dep) || !isYmd(arr)) continue;
      const promised = num(r.baseline_transit_days) != null ? num(r.baseline_transit_days) : num(r.transit_days); if (promised == null) continue;
      const achieved = dayDiff(dep, arr); const slip = achieved - promised; const rolled = isYmd(String(r.dep_plan || '').slice(0, 10)) && dayDiff(String(r.dep_plan).slice(0, 10), dep) > 2;
      o.sailings.push({ uid: r.uid, departed: dep, arrived: arr, promised, achieved, slip, rolled, tone: slip <= 0 ? 'on_time' : slip <= 2 ? 'late' : 'very_late' });
      if (slip <= 0) o.on_time++; else if (slip <= 2) o.late_1_2++; else o.late_3++; if (rolled) o.rolled++;
    }
    for (const o of Object.values(out)) { o.sailings.reverse(); o.n = o.sailings.length; const lates = o.sailings.filter(s => s.slip > 0).map(s => s.slip); o.avg_late = lates.length ? Math.round(lates.reduce((a, b) => a + b, 0) / lates.length * 10) / 10 : null; }
    return out;
  }

  // ── Pulse's Plan A / B: a rule the client can read back, not a model's mood ──
  // A: the earliest at the FC among bookable sailings; the carrier of the last approval keeps A when it
  // lands within a day of that (the habit is worth a day). Ties go to the cheaper. B: another carrier,
  // sailing after A so it still catches the cargo if A rolls, earliest at the FC among those.
  const atFc = (eta) => eta ? WD.addWorkdays(WD.addWorkdays(eta, 2), 1) : null;
  function lastApproved(client, before) { return db.prepare(`SELECT d.*, s.carrier_id a_carrier, s.transit_days a_transit, c.name a_name FROM sq_decision d JOIN sq_sailing s ON s.id = d.plan_a JOIN sq_carrier c ON c.id = s.carrier_id WHERE d.client_id = ? AND d.state = 'approved' AND d.anchor_date < ? ORDER BY d.anchor_date DESC LIMIT 1`).get(client, before || '9999'); }
  function streak(client, carrierId, before) { let n = 0; for (const r of db.prepare(`SELECT s.carrier_id FROM sq_decision d JOIN sq_sailing s ON s.id = d.plan_a WHERE d.client_id = ? AND d.state = 'approved' AND d.anchor_date < ? ORDER BY d.anchor_date DESC LIMIT 12`).all(client, before || '9999')) { if (r.carrier_id === carrierId) n++; else break; } return n; }
  function recommend(d, perf) {
    const list = sailings(d.id).map(s => ({ ...s, at_fc: atFc(s.eta), total: weekTotal(d, s), p: (perf || {})[s.carrier_id] || null })).filter(s => s.bookable && s.at_fc);
    if (!list.length) return { a: null, b: null, why_a: 'No bookable sailing yet — the partner has not costed the week.', why_b: null, on: {} };
    const byFc = [...list].sort((x, y) => x.at_fc < y.at_fc ? -1 : x.at_fc > y.at_fc ? 1 : (x.total || 0) - (y.total || 0));
    const last = lastApproved(d.client_id, d.anchor_date); let a = byFc[0]; let habit = 0;
    if (last) { const l = list.find(s => s.carrier_id === last.a_carrier); if (l && dayDiff(byFc[0].at_fc, l.at_fc) <= 1) { a = l; habit = streak(d.client_id, l.carrier_id, d.anchor_date); } }
    const others = list.filter(s => s.id !== a.id); const after = others.filter(s => s.etd && a.etd && s.etd > a.etd);
    const b = (after.length ? after : others).sort((x, y) => x.at_fc < y.at_fc ? -1 : x.at_fc > y.at_fc ? 1 : (x.total || 0) - (y.total || 0))[0] || null;
    const cheapest = [...list].sort((x, y) => (x.total || 0) - (y.total || 0))[0];
    const cap = (x) => x ? x.charAt(0).toUpperCase() + x.slice(1) : x; const join = (parts) => parts.filter(Boolean).map(cap).join('. ') + '.';
    const perfTxt = (s) => s.p && s.p.n ? `${s.p.on_time} of ${s.p.n} on time on this lane` : 'no history on this lane yet';
    const gap = (x, y) => x.total != null && y.total != null && x.id !== y.id ? (x.total > y.total ? `USD ${round(x.total - y.total).toLocaleString('en-US')} more than ${y.name}` : x.total < y.total ? `USD ${round(y.total - x.total).toLocaleString('en-US')} less than ${y.name}` : `the same price as ${y.name}`) : null;
    const dd = (x, y) => Math.abs(dayDiff(x.at_fc, y.at_fc));
    const why_a = join([`At your FC ${fmtD(a.at_fc)}${a.id === byFc[0].id ? ', the earliest this week' : ''}`, perfTxt(a), habit ? `your pick ${habit} week${habit === 1 ? '' : 's'} running` : null, a.total == null ? null : cheapest.id !== a.id && gap(a, cheapest) ? `${gap(a, cheapest)}${dd(a, cheapest) ? ` for ${dd(a, cheapest)} day${dd(a, cheapest) === 1 ? '' : 's'}` : ''}` : 'the cheapest this week']);
    const why_b = b ? join([b.etd && a.etd && b.etd > a.etd ? `Sails ${dayDiff(a.etd, b.etd)} day${dayDiff(a.etd, b.etd) === 1 ? '' : 's'} after ${a.name}, so it still catches the cargo if ${a.name} rolls` : `Sails with or before ${a.name} — a fallback only while its cut-off holds`, `at your FC ${fmtD(b.at_fc)}`, perfTxt(b)]) : null;
    const on = {}; for (const s of list) { if (s.id === a.id || (b && s.id === b.id)) continue; on[s.carrier_id] = join([`${s.total != null ? 'USD ' + round(s.total).toLocaleString('en-US') + ' this week' : 'priced'}`, perfTxt(s), `at your FC ${fmtD(s.at_fc)}`, s.total != null && s.id === cheapest.id ? `the cheapest — a good Plan A if ${fmtD(s.at_fc)} works for the week's units` : (dd(s, a) ? `${dd(s, a)} day${dd(s, a) === 1 ? '' : 's'} ${s.at_fc > a.at_fc ? 'after' : 'before'} ${a.name}` : `the same day as ${a.name}`)]); }
    return { a, b, why_a, why_b, on };
  }

  // ── what the page reads ──
  function view(d, opts) {
    const internal = !!(opts && opts.internal); const perf = (opts && opts.perf) || {}; const list = sailings(d.id);
    const rows = list.map(s => { const p = perf[s.carrier_id] || null; const o = { id: s.id, carrier_id: s.carrier_id, name: s.name, service: s.service, scac: s.scac, cutoff: s.cutoff, etd: s.etd, eta: s.eta, transit_days: s.transit_days, price_20: s.price_20, price_40: s.price_40, total: weekTotal(d, s), bookable: !!s.bookable, reason: s.reason, note: s.note,
        at_fc: atFc(s.eta), door_to_door: null, is_a: d.plan_a === s.id, is_b: d.plan_b === s.id,
        performance: p ? { n: p.n, on_time: p.on_time, late_1_2: p.late_1_2, late_3: p.late_3, rolled: p.rolled, avg_late: p.avg_late, dots: p.sailings.map(x => x.tone) } : null };
      if (o.at_fc) o.door_to_door = dayDiff(d.anchor_date, o.at_fc);
      if (internal) { o.cost_20 = s.cost_20; o.cost_40 = s.cost_40; o.cost_total = weekCost(d, s); o.margin = o.total != null && o.cost_total != null ? o.total - o.cost_total : null; }
      return o; });
    const out = { id: d.id, client: d.client_id, label: label(d), anchor_kind: d.anchor_kind, anchor_date: d.anchor_date, week_start: d.week_start, booking_id: d.booking_id, lead_days: d.lead_days, cutoff_from: d.cutoff_from, state: d.state,
      containers_20: d.containers_20, containers_40: d.containers_40, same_sailing: !!d.same_sailing, plan_a: d.plan_a, plan_b: d.plan_b, approved_by: d.approved_by, approved_at: d.approved_at, approved_how: d.approved_how, approved_total: d.approved_total,
      costed: !!d.partner_costed_at, sailings: rows };
    const R = recommend(d, perf); out.pulse = { plan_a: R.a ? R.a.id : null, plan_b: R.b ? R.b.id : null, why_a: R.why_a, why_b: R.why_b, on: R.on }; out.decide_by = decideBy(d); out.reopen_until = reopenUntil(d);
    if (internal) { out.markup_pct = d.markup_pct; out.partner_sent_at = d.partner_sent_at; out.partner_costed_at = d.partner_costed_at; out.partner_by = d.partner_by; out.partner_note = d.partner_note; out.alerts = (() => { try { return JSON.parse(d.alerts || '[]'); } catch (_) { return []; } })(); }
    return out;
  }
  function stats(client) {
    const rows = db.prepare(`SELECT d.*, s.price_20, s.price_40, s.transit_days FROM sq_decision d JOIN sq_sailing s ON s.id = d.plan_a WHERE d.client_id = ? AND d.state = 'approved' ORDER BY d.anchor_date DESC LIMIT 12`).all(client);
    const avg = (xs) => xs.length ? Math.round(xs.reduce((a, b) => a + b, 0) / xs.length) : null;
    return { per_40: avg(rows.map(r => r.price_40).filter(v => v != null)), per_20: avg(rows.map(r => r.price_20).filter(v => v != null)), transit: avg(rows.map(r => r.transit_days).filter(v => v != null)), decided_in_time: rows.filter(r => r.approved_how !== 'auto').length, decided_n: rows.length };
  }

  // ── the partner link ──
  const mailBits = () => ({ mail: BI && BI.mail, shell: BI && BI.shell, mailCfg: BI && BI.mailCfg, apiBase: BI && BI.apiBase, appBase: BI && BI.appBase });
  function makeToken(did, purpose, days) { const t = crypto.randomBytes(24).toString('base64url'); db.prepare('INSERT INTO sq_token (token, decision_id, purpose, expires_at, created_at) VALUES (?,?,?,?,?)').run(t, did, purpose, new Date(Date.now() + days * 86400000).toISOString(), now()); return t; }
  const tokenLookup = (t, purpose) => { const tok = db.prepare('SELECT * FROM sq_token WHERE token = ? AND purpose = ?').get(str(t), purpose); if (!tok) return { error: 'invalid' }; if (tok.expires_at < now()) return { error: 'expired' }; const d = decision(tok.decision_id); if (!d) return { error: 'invalid' }; return { tok, d }; };
  async function sendPartnerLink(d, req, again) {
    const { mail, shell, mailCfg, apiBase } = mailBits(); if (!mail) return { error: 'mail_unavailable' };
    const cfgm = mailCfg(d.client_id); const to = cfgm.partner_to; const C = cfg(d.client_id);
    db.prepare(`DELETE FROM sq_token WHERE decision_id = ? AND purpose = 'partner' AND used_at IS NULL`).run(d.id);
    const link = `${apiBase(req)}/sea/partner?token=${makeToken(d.id, 'partner', 21)}`;
    const panel = carriers(d.client_id); const wk = label(d);
    const html = shell(`${d.client_id} · ${wk}: sea rates and sailings, please`, `<p style="font-size:13px;">${again ? 'A reminder: ' : ''}${esc(d.client_id)} will choose its sailing for <b>${esc(wk)}</b> (${d.anchor_kind === 'week' ? 'ex-factory ' : 'goods ready '}${esc(fmtD(d.anchor_date))}, cargo at the terminal from <b>${esc(fmtD(d.cutoff_from))}</b>). Please give, for each line on the panel, the sailing after that date — cut-off, ETD, ETA — and the published container rate for 20' and 40' HQ, ocean freight only.</p>
      <p style="font-size:13px;">Carriers: ${panel.map(c => esc(c.name) + (c.service ? ' · ' + esc(c.service) : '')).join(' · ')}.</p>
      <p style="font-size:13px;">The form is prefilled with the rates you gave for the month; change only what has changed.${Number(sydDay().slice(8, 10)) >= 15 ? ' It also asks for next month\'s rates so the weeks that sail then are priced right.' : ''}</p>
      <p style="margin:18px 0;"><a href="${esc(link)}" style="display:inline-block;background:#990033;color:#fff;text-decoration:none;font-weight:600;font-size:13px;padding:11px 18px;border-radius:9px;">Open the week's sailings</a></p>
      <p style="font-size:11px;color:#6E6E73;">This link is unique to ${esc(wk)} and works for 21 days. Reply to this mail if something does not fit the form.</p>`);
    const r = await mail(to, `${d.client_id} · ${wk}: sea rates and sailings`, html, `${d.client_id} ${wk}: sea rates and sailings — ${link}`, d.client_id, 'partner_to');
    if (r && !r.error && !r.skipped) db.prepare('UPDATE sq_decision SET partner_sent_at = ?, updated_at = ? WHERE id = ?').run(now(), now(), d.id);
    return { ...r, link: process.env.NODE_ENV === 'test' || process.env.SEA_LINK_DEBUG ? link : undefined };
  }
  // the form: one page, every carrier, the month's rates on top
  function partnerPage(d, msg) {
    const panel = carriers(d.client_id); const list = sailings(d.id); const wk = label(d); const today = sydDay();
    const m0 = monthOf(d.cutoff_from); const months = [m0]; if (Number(today.slice(8, 10)) >= 15) months.push(nextMonth(m0));
    const monthName = (ym) => new Date(ym + '-01T00:00:00Z').toLocaleDateString('en-AU', { month: 'long', year: 'numeric', timeZone: 'UTC' });
    const rateRows = months.map(ym => `<div class="card"><h1>${esc(monthName(ym))} rates <span class="sub" style="display:inline">· published container rate, ocean freight only, USD</span></h1>
      <table class="t"><thead><tr><th>Carrier</th><th>20'</th><th>40' HQ</th><th>Valid to</th></tr></thead><tbody>
      ${panel.map(c => { const r = db.prepare('SELECT * FROM sq_rate WHERE carrier_id = ? AND month = ?').get(c.id, ym) || {}; const prev = !r.cost_20 && !r.cost_40 ? rateFor(c.id, ym) : null; return `<tr data-rate="${esc(c.id)}" data-month="${ym}"><td><b>${esc(c.name)}</b>${c.service ? `<div class="sub">${esc(c.service)}</div>` : ''}</td>
        <td><input class="f" data-k="cost_20" type="number" min="0" step="1" value="${r.cost_20 != null ? esc(r.cost_20) : ''}" placeholder="${prev && prev.cost_20 != null ? esc(prev.cost_20) : ''}"></td>
        <td><input class="f" data-k="cost_40" type="number" min="0" step="1" value="${r.cost_40 != null ? esc(r.cost_40) : ''}" placeholder="${prev && prev.cost_40 != null ? esc(prev.cost_40) : ''}"></td>
        <td><input class="f" data-k="valid_to" type="date" value="${esc(r.valid_to || '')}"></td></tr>`; }).join('')}</tbody></table></div>`).join('');
    const sailRows = panel.map(c => { const s = list.find(x => x.carrier_id === c.id) || {}; const r = rateFor(c.id, m0) || {}; return `<div class="card" data-sail="${esc(c.id)}"><h1>${esc(c.name)}${c.service ? ` <span class="sub" style="display:inline">· ${esc(c.service)}</span>` : ''}</h1>
      <label class="chk"><input type="checkbox" data-k="absent" ${s.reason === 'no sailing this week' && !s.etd ? 'checked' : ''}> no sailing from this line after ${esc(fmtD(d.cutoff_from))}</label>
      <div class="row3"><div><label>Cut-off</label><input class="f" data-k="cutoff" type="date" value="${esc(s.cutoff || '')}" min="${esc(d.anchor_date)}"></div><div><label>ETD</label><input class="f" data-k="etd" type="date" value="${esc(s.etd || '')}"></div><div><label>ETA (port)</label><input class="f" data-k="eta" type="date" value="${esc(s.eta || '')}"></div></div>
      <div class="row3"><div><label>20' this sailing</label><input class="f" data-k="cost_20" type="number" min="0" step="1" value="${s.cost_20 != null ? esc(s.cost_20) : ''}" placeholder="${r.cost_20 != null ? esc(r.cost_20) : 'month rate'}"></div><div><label>40' HQ this sailing</label><input class="f" data-k="cost_40" type="number" min="0" step="1" value="${s.cost_40 != null ? esc(s.cost_40) : ''}" placeholder="${r.cost_40 != null ? esc(r.cost_40) : 'month rate'}"></div><div><label>Note</label><input class="f" data-k="note" value="${esc(s.note || '')}" placeholder="optional"></div></div>
      <div class="sub" style="margin-top:6px">Leave the rate blank to use the month's rate. A cut-off before ${esc(fmtD(d.cutoff_from))} is shown to ${esc(d.client_id)} as not bookable.</div></div>`; }).join('');
    const body = `<div class="card"><h1>${esc(d.client_id)} · ${esc(wk)} · sailings from ${esc(d.origin_port || panel[0] && panel[0].origin_port || 'origin')}</h1>
      <div class="sub">${d.anchor_kind === 'week' ? 'Ex-factory' : 'Goods ready'} ${esc(fmtD(d.anchor_date))} · cargo at the terminal from ${esc(fmtD(d.cutoff_from))} · ${d.containers_20 || 0} × 20' · ${d.containers_40 || 0} × 40' HQ planned</div>
      ${d.partner_costed_at ? `<div class="chg"><b>Costed ${esc(fmtD(d.partner_costed_at.slice(0, 10)))}</b><div class="n">You can correct anything below until the client approves.</div></div>` : ''}</div>
      ${rateRows}${sailRows}
      <div class="card"><label>Your name</label><input id="who" placeholder="so the desk knows who to call"><label>Anything the desk should know</label><textarea id="note">${esc(d.partner_note || '')}</textarea>
      <button id="go">Send to VelOzity</button><div id="msg" class="msg"></div></div>
      <script>
        const T = ${JSON.stringify(req_token_placeholder)};
        document.getElementById('go').onclick = async () => { const b = document.getElementById('go'); b.disabled = true; const msg = document.getElementById('msg'); msg.className = 'msg';
          const rates = [...document.querySelectorAll('tr[data-rate]')].map(tr => ({ carrier_id: tr.dataset.rate, month: tr.dataset.month, ...Object.fromEntries([...tr.querySelectorAll('[data-k]')].map(i => [i.dataset.k, i.value])) }));
          const sails = [...document.querySelectorAll('[data-sail]')].map(c => ({ carrier_id: c.dataset.sail, ...Object.fromEntries([...c.querySelectorAll('[data-k]')].map(i => [i.dataset.k, i.type === 'checkbox' ? i.checked : i.value])) }));
          try { const r = await fetch('/sea/partner/submit', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ token: T, who: document.getElementById('who').value, note: document.getElementById('note').value, rates, sailings: sails }) }); const j = await r.json();
            if (!r.ok || j.error) { msg.className = 'msg err'; msg.textContent = j.message || j.error || 'Could not save'; b.disabled = false; return; }
            msg.className = 'msg ok'; msg.textContent = 'Saved — ' + j.bookable + ' of ' + j.sailings + ' sailings bookable for ' + ${JSON.stringify(wk)} + '. Thank you.'; }
          catch (e) { msg.className = 'msg err'; msg.textContent = 'Could not reach Pinpoint: ' + e.message; b.disabled = false; } };
      </script>`;
    return body;
  }
  const PAGE_CSS = `.t{width:100%;border-collapse:collapse;font-size:13px}.t th{text-align:left;font-size:10px;text-transform:uppercase;letter-spacing:.05em;color:#AEAEB2;padding:6px 4px;border-bottom:.5px solid rgba(0,0,0,.1)}.t td{padding:6px 4px;vertical-align:top}.t input{padding:8px 9px}.row3{display:grid;grid-template-columns:1fr 1fr 1fr;gap:10px}.chk{display:flex;gap:8px;align-items:center;font-size:12px;color:#6E6E73;margin:10px 0 0}.chk input{width:auto}`;
  function pageShell(body, title) {
    return `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${esc(title)}</title><style>
      :root{--brand:#990033;--dark:#1C1C1E;--mid:#6E6E73;--light:#AEAEB2;--line:rgba(0,0,0,.1);}*{box-sizing:border-box;}body{margin:0;background:#F5F5F7;color:var(--dark);font:14px/1.5 -apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;}
      .wrap{max-width:720px;margin:0 auto;padding:24px 18px 48px;}.card{background:#fff;border:.5px solid var(--line);border-radius:14px;padding:20px 22px;box-shadow:0 1px 2px rgba(0,0,0,.04),0 4px 12px rgba(0,0,0,.06);margin-bottom:14px;}
      h1{font-size:17px;margin:0 0 2px;letter-spacing:-.01em;}.sub{font-size:11px;color:var(--light);}.chg{margin-top:14px;padding:11px 13px;background:#F5F5F7;border-radius:10px;}.chg .n{font-size:10px;color:var(--mid);margin-top:3px;}
      label{display:block;font-size:11px;font-weight:600;color:var(--mid);margin:12px 0 4px;}input,textarea{width:100%;padding:10px 11px;border:.5px solid var(--line);border-radius:9px;font:inherit;color:var(--dark);background:#fff;}
      input:focus,textarea:focus{outline:2px solid rgba(153,0,51,.25);outline-offset:1px;}textarea{min-height:64px;resize:vertical;}
      button{width:100%;margin-top:18px;padding:13px;border:0;border-radius:10px;background:var(--brand);color:#fff;font:600 14px inherit;cursor:pointer;}button:disabled{opacity:.55;cursor:default;}
      .msg{margin-top:12px;padding:11px 13px;border-radius:9px;font-size:12px;display:none;}.msg.ok{background:#E8F6EC;color:#1B7F3B;display:block;}.msg.err{background:#FBEAEA;color:#B33F40;display:block;}
      .foot{text-align:center;font-size:10px;color:var(--light);margin-top:18px;}.done{text-align:center;padding:26px 10px;}${PAGE_CSS}</style></head><body><div class="wrap">${body}<div class="foot">VelOzity Pinpoint · this link is unique to this week</div></div></body></html>`;
  }
  function submitPartner(d, body) {
    const C = cfg(d.client_id); const who = str(body.who).slice(0, 80) || null; const panel = carriers(d.client_id); const ids = new Set(panel.map(c => c.id));
    db.transaction(() => {
      for (const r of (Array.isArray(body.rates) ? body.rates : [])) { if (!ids.has(str(r.carrier_id))) continue; putRate(str(r.carrier_id), str(r.month), r, who); }
      if (d.state === 'approved') return;
      for (const s of (Array.isArray(body.sailings) ? body.sailings : [])) { if (!ids.has(str(s.carrier_id))) continue;
        const m = monthOf(isYmd(s.etd) ? s.etd : d.cutoff_from); const r = rateFor(str(s.carrier_id), m) || {};
        writeSailing(d, str(s.carrier_id), { ...s, absent: s.absent === true || s.absent === 'true', cost_20: num(s.cost_20) != null ? s.cost_20 : r.cost_20, cost_40: num(s.cost_40) != null ? s.cost_40 : r.cost_40 }, who); }
      const t = now(); const any = sailings(d.id).some(s => s.bookable);
      db.prepare(`UPDATE sq_decision SET state = CASE WHEN state = 'approved' THEN state ELSE ? END, partner_costed_at = ?, partner_by = ?, partner_note = ?, updated_at = ? WHERE id = ?`).run(any ? 'costed' : 'open', t, who, str(body.note).slice(0, 2000) || null, t, d.id);
    })();
    const list = sailings(d.id); return { sailings: list.length, bookable: list.filter(s => s.bookable).length };
  }

  // ── the Monday opener (daily at 06:00 Sydney; opens the week `horizon` out for week-anchored clients) ──
  let busy = false;
  async function run(opts) {
    if (busy) return { skipped: 'busy' }; busy = true; const out = { opened: [], sent: [], skipped: [], errors: [] };
    try {
      const clients = (opts && opts.client ? [opts.client] : db.prepare(`SELECT client_id FROM client_rule WHERE key = 'sea_quotes' AND CAST(value AS INTEGER) >= 1`).all().map(r => r.client_id)).filter(c => level(c) >= 1);
      const today = opts && opts.today || sydDay(); const monday = mondayOf(today);
      for (const client of clients) { const C = cfg(client); if (C.anchor !== 'week') { out.skipped.push(`${client}: booking-anchored`); continue; }
        if (!carriers(client).length) { out.skipped.push(`${client}: no carrier panel`); continue; }
        const anchor = addDays(monday, 7 * C.horizon_weeks); const pc = plannedContainers(client, anchor);
        const before = db.prepare('SELECT id, partner_sent_at FROM sq_decision WHERE client_id = ? AND anchor_kind = ? AND anchor_date = ?').get(client, 'week', anchor);
        const d = open(client, 'week', anchor, pc.known ? pc : null); if (!before) out.opened.push({ client, week: label(d), anchor });
        if (!d.partner_sent_at && !(opts && opts.no_mail)) { try { const r = await sendPartnerLink(d, opts && opts.req); if (r && !r.error && !r.skipped) out.sent.push({ client, week: label(d), to: r.to }); else out.skipped.push(`${client} ${label(d)}: mail ${r && (r.reason || r.error) || '?'}`); } catch (e) { out.errors.push(`${client} ${label(d)}: ${e.message}`); } }
        else if (before) out.skipped.push(`${client} ${label(d)}: already open`);
      }
    } catch (e) { out.errors.push(String(e.message || e)); } finally { busy = false; }
    return out;
  }
  let lastRunDay = null;
  function start() { setInterval(() => { try { if (sydHour() !== 6 || sydDow() !== 1) return; const d = sydDay(); if (lastRunDay === d) return; lastRunDay = d; run().then(r => { if (r.opened.length || r.sent.length) L.log('[sea] opened ' + JSON.stringify(r.opened) + ' sent ' + JSON.stringify(r.sent)); }).catch(e => L.warn('[sea] ' + e.message)); } catch (_) {} }, 10 * 60 * 1000).unref(); L.log('[sea] Monday opener at 06:00 Sydney'); }

  // ── the week: alerted Tuesday, Thursday, Friday; Friday late the auto-choice ──
  const decideBy = (d) => { const C = cfg(d.client_id); return d.anchor_kind === 'week' ? addDays(d.anchor_date, -7 * C.horizon_weeks + 4) : addDays(d.cutoff_from, -3); };
  const reopenUntil = (d) => { if (d.state !== 'approved' || d.approved_how !== 'auto' || !d.approved_at) return null; const day = sydDay(new Date(d.approved_at)); return addDays(mondayOf(addDays(day, 1)), 7) + 'T12:00'; };
  const sydNowStr = () => { const d = sydDay(); const h = String(sydHour()).padStart(2, '0'); return `${d}T${h}:00`; };
  const alertsOf = (d) => { try { return JSON.parse(d.alerts || '[]') || []; } catch (_) { return []; } };
  const approvers = (client) => { const { mailCfg } = mailBits(); try { return mailCfg(client).client_to || null; } catch (_) { return null; } };
  async function alertClient(d, kind, req) {
    const { mail, shell, appBase } = mailBits(); if (!mail) return { error: 'mail_unavailable' };
    const perf = performance(d.client_id); const R = recommend(d, perf); if (!R.a) return { skipped: 'nothing_bookable' };
    const wk = label(d); const page = appBase() + '/#freight-quotes'; const by = decideBy(d);
    const line = (s, tag) => `<tr><td style="padding:6px 10px 6px 0;font-size:13px;"><b>${tag}</b> ${esc(s.name)}${s.service ? ' · ' + esc(s.service) : ''}</td><td style="padding:6px 10px;font-size:13px;">sails ${esc(fmtD(s.etd))} · at your FC <b>${esc(fmtD(s.at_fc))}</b></td><td style="padding:6px 0;font-size:13px;text-align:right;">${s.total != null ? money(s.total) : ''}</td></tr>`;
    const head = kind === 'first' ? `The sailings for <b>${esc(wk)}</b> (ex-factory ${esc(fmtD(d.anchor_date))}) are priced.` : kind === 'auto' ? `Nobody chose a sailing for <b>${esc(wk)}</b> by ${esc(fmtD(by))}, so Pinpoint has booked the one below — the same line as your last approval where it could.` : `A reminder: <b>${esc(wk)}</b> (ex-factory ${esc(fmtD(d.anchor_date))}) still needs a sailing${kind === 'last' ? ` — <b>by ${esc(fmtD(by))}</b>, after which it is booked as below` : ''}.`;
    const html = shell(`${wk} · ${kind === 'auto' ? 'sailing booked' : 'choose the sailing'}`, `<p style="font-size:13px;">${head}</p>
      <table style="border-collapse:collapse;width:100%;margin:10px 0;">${line(R.a, 'Plan A')}${R.b ? line(R.b, 'Plan B') : ''}</table>
      <p style="font-size:12.5px;color:#1C1C1E;"><b>Pulse:</b> ${esc(R.why_a)}${R.why_b ? ' Plan B — ' + esc(R.why_b) : ''}</p>
      <p style="font-size:12.5px;color:#6E6E73;">${d.containers_20 || 0} × 20' · ${d.containers_40 || 0} × 40' HQ · ${kind === 'auto' ? `Change it on Pinpoint until Monday noon; after that the booking stands.` : `Decide by ${esc(fmtD(by))}${cfg(d.client_id).auto_choose ? ', else it is booked as above' : ''}.`}</p>
      <p style="margin:18px 0;"><a href="${esc(page)}" style="display:inline-block;background:#990033;color:#fff;text-decoration:none;font-weight:600;font-size:13px;padding:11px 18px;border-radius:9px;">${kind === 'auto' ? 'See it on Pinpoint' : 'Choose the sailing on Pinpoint'}</a></p>
      <p style="font-size:11px;color:#6E6E73;">Approval is on Pinpoint (Freight quotes → Sea) or in Pinpoint Go, signed in — never from this mail. All five lines, with their last ten arrivals and both plans, are there.</p>`);
    const subj = kind === 'auto' ? `${wk} · sailing booked: ${R.a.name}` : `${wk} · choose the sailing${kind === 'last' ? ' — by ' + fmtD(by) : ''}`;
    const r = await mail(approvers(d.client_id), subj, html, `${subj} — ${page}`, d.client_id, 'client_to');
    if (r && !r.error && !r.skipped) db.prepare('UPDATE sq_decision SET alerts = ?, updated_at = ? WHERE id = ?').run(JSON.stringify([...alertsOf(d), { kind, at: now(), to: r.to }]), now(), d.id);
    return r;
  }
  // Friday: the carrier of the last approval if it is bookable; else the bookable sailing closest to that
  // transit; else Pulse's A. B is Pulse's. Marked auto; the client can undo it until Monday noon.
  function autoChoose(d) {
    const perf = performance(d.client_id); const R = recommend(d, perf); if (!R.a) return { skipped: 'nothing_bookable' };
    const list = sailings(d.id).filter(s => s.bookable); const last = lastApproved(d.client_id, d.anchor_date); let a = null;
    if (last) { a = list.find(s => s.carrier_id === last.a_carrier) || null; if (!a && last.a_transit != null) a = [...list].filter(s => s.transit_days != null).sort((x, y) => Math.abs(x.transit_days - last.a_transit) - Math.abs(y.transit_days - last.a_transit))[0] || null; }
    if (!a) a = list.find(s => s.id === R.a.id); const b = R.b && R.b.id !== a.id ? R.b : (R.a.id !== a.id ? R.a : null);
    if (!((d.containers_20 || 0) + (d.containers_40 || 0))) { const pc = plannedContainers(d.client_id, d.week_start || d.anchor_date); if (pc.known) db.prepare('UPDATE sq_decision SET containers_20 = ?, containers_40 = ? WHERE id = ?').run(pc.containers_20, pc.containers_40, d.id); else return { skipped: 'no_containers' }; d = decision(d.id); }
    return approve(d, a.id, b ? b.id : null, 'auto', 'auto');
  }
  async function alertRun(opts) {
    const today = opts && opts.today || sydDay(); const hour = opts && opts.hour != null ? opts.hour : sydHour(); const dow = new Date(today + 'T00:00:00Z').getUTCDay();
    const out = { sent: [], auto: [], skipped: [] };
    const clients = (opts && opts.client ? [opts.client] : db.prepare(`SELECT client_id FROM client_rule WHERE key = 'sea_quotes' AND CAST(value AS INTEGER) = 2`).all().map(r => r.client_id)).filter(c => level(c) === 2);
    for (const client of clients) for (const d of db.prepare(`SELECT * FROM sq_decision WHERE client_id = ? AND state = 'costed' AND cutoff_from > ? ORDER BY anchor_date`).all(client, today)) {
      const by = decideBy(d); const al = alertsOf(d); const kinds = al.map(x => x.kind); const wk = label(d);
      try {
        if (dow === 5 && today >= by && hour >= 16 && cfg(client).auto_choose) { const r = autoChoose(d); if (r.ok) { out.auto.push({ client, week: wk, plan_a: r.plan_a }); await alertClient(decision(d.id), 'auto', opts && opts.req); await afterApprove(d.id, opts && opts.req); } else out.skipped.push(`${client} ${wk}: auto ${r.skipped || r.error}`); continue; }
        if (hour < 9 || hour >= 16) continue;
        const want = dow === 2 ? 'first' : dow === 4 ? 'reminder' : dow === 5 ? 'last' : null; if (!want) continue;
        if (al.some(x => x.at.slice(0, 10) === today)) continue;
        const kind = kinds.includes('first') ? want === 'first' ? null : want : 'first'; if (!kind) continue;
        const r = await alertClient(d, kind, opts && opts.req); if (r && !r.error && !r.skipped) out.sent.push({ client, week: wk, kind, to: r.to }); else out.skipped.push(`${client} ${wk}: ${r && (r.reason || r.error || r.skipped) || '?'}`);
      } catch (e) { out.skipped.push(`${client} ${wk}: ${e.message}`); }
    }
    return out;
  }
  let lastAlertKey = null;
  function startAlerts() { setInterval(() => { try { const h = sydHour(); if (![9, 16].includes(h)) return; const k = sydDay() + ':' + h; if (lastAlertKey === k) return; lastAlertKey = k; alertRun().then(r => { if (r.sent.length || r.auto.length) L.log('[sea] alerts ' + JSON.stringify(r.sent) + ' auto ' + JSON.stringify(r.auto)); }).catch(e => L.warn('[sea] alerts ' + e.message)); } catch (_) {} }, 10 * 60 * 1000).unref(); }

  // ── Pinpoint Go: the client's card (choose and approve), VelOzity's mirror (send the reminder) ──
  function cards(client, role) {
    const out = []; const lv = level(client); if (lv < (role === 'client' ? 2 : 1)) return out;
    const perf = performance(client);
    for (const d of db.prepare(`SELECT * FROM sq_decision WHERE client_id = ? AND state = 'costed' ORDER BY anchor_date`).all(client)) {
      const v = view(d, { internal: role !== 'client', perf }); const R = v.pulse; const wk = v.label; const a = v.sailings.find(s => s.id === R.plan_a); const bookable = v.sailings.filter(s => s.bookable && s.at_fc);
      const age = d.partner_costed_at ? Math.max(0, Math.round((Date.now() - new Date(d.partner_costed_at).getTime()) / 60000)) : null;
      if (role === 'client') {
        if (!a) continue;
        out.push({ client, booking_id: null, ref: wk, mode: 'Sea', id: 'sea:' + d.id, kind: 'accept', title: `${wk} · sea`, sub: `Choose the sailing · ex-factory ${fmtD(d.anchor_date)} · decide by ${fmtD(v.decide_by)}`,
          amount: a.total, options: bookable.map(s => ({ id: s.id, label: s.name, price: s.total, lands: s.at_fc, recommended: s.id === R.plan_a, days_before_need_by: null })), need_by: null, pulse: R.why_a, age_min: age,
          yes: { label: 'Approve', say: `Approve ${a.name} for ${wk}${R.plan_b ? ' with ' + (v.sailings.find(s => s.id === R.plan_b) || {}).name + ' as Plan B' : ''}${a.total != null ? ' at ' + money(a.total) : ''}`, method: 'POST', path: `/sea/decisions/${d.id}/approve`, body: {}, choose: 'plan_a' }, no: null });
      } else {
        const al = alertsOf(d); const chips = [{ text: `${bookable.length} of ${v.sailings.length} bookable · costed by ${d.partner_by || 'the partner'}`, tone: 'grey' }, { text: al.length ? `${al.length} alert${al.length === 1 ? '' : 's'} sent · last ${fmtD(al[al.length - 1].at.slice(0, 10))}` : lv === 2 ? 'not yet alerted' : 'internal — the client sees nothing', tone: al.length ? 'grey' : 'warn' }];
        if (a) chips.push({ text: `Pulse: ${a.name}${R.plan_b ? ' · B ' + (v.sailings.find(s => s.id === R.plan_b) || {}).name : ''}${a.margin != null ? ' · margin ' + money(a.margin) : ''}`, tone: 'grey' });
        out.push({ client, booking_id: null, ref: wk, mode: 'Sea', id: 'sea:' + d.id, kind: 'sea', title: `${wk} · sea · awaiting ${client}`, sub: `ex-factory ${fmtD(d.anchor_date)} · decide by ${fmtD(v.decide_by)}`, amount: a ? a.total : null, age_min: age, chips,
          blocked: lv < 2 ? 'internal — turn Sea quotes to 2 for the client to see it' : !approvers(client) ? 'no client recipients — Finance → Clients → Mail' : null,
          yes: { label: 'Remind', say: `Send ${client} the ${wk} sailings again`, method: 'POST', path: `/sea/decisions/${d.id}/remind`, body: {} }, no: { label: 'Later', say: `Leave ${wk} for now`, local: true } });
      }
    }
    return out;
  }

  // ── drop 3: the approved sailing drives the week plan, the SEA invoice and the partner's booking ──
  // The approved decision for a client's week, with its Plan A sailing — what the invoice and the plan read.
  function approvedFor(client, weekStart) {
    if (level(client) < 2) return null;
    const d = db.prepare(`SELECT * FROM sq_decision WHERE client_id = ? AND anchor_kind = 'week' AND anchor_date = ? AND state = 'approved'`).get(client, weekStart); if (!d || !d.plan_a) return null;
    const a = sailings(d.id).find(s => s.id === d.plan_a); if (!a) return null; const b = d.plan_b ? sailings(d.id).find(s => s.id === d.plan_b) : null;
    return { decision_id: d.id, label: label(d), week_start: d.anchor_date, carrier: a.name, scac: a.scac, service: a.service, cutoff: a.cutoff, etd: a.etd, eta: a.eta, transit_days: a.transit_days, price_20: a.price_20, price_40: a.price_40, containers_20: d.containers_20, containers_40: d.containers_40, approved_at: d.approved_at, approved_how: d.approved_how, plan_b: b ? { carrier: b.name, service: b.service, cutoff: b.cutoff, etd: b.etd, eta: b.eta, transit_days: b.transit_days } : null };
  }
  // Into a Sea consignment of that week: carrier, ETD, ETA and transit where nobody typed them (a person's
  // own carrier or quote is never overwritten; a rule default is). Returns true when the row changed.
  function applyToConsignment(c) {
    if (!c || c.mode !== 'Sea' || !c.week_start || level(c.client_id) < 2) return false;
    const ap = approvedFor(c.client_id, c.week_start); if (!ap) return false;
    const sets = []; const vals = [];
    if (!str(c.carrier)) { sets.push('carrier = ?'); vals.push(ap.carrier); if (!str(c.scac) && ap.scac) { sets.push('scac = ?'); vals.push(ap.scac); } }
    if (!c.carrier_etd && ap.etd) { sets.push('carrier_etd = ?'); vals.push(ap.etd); }
    if (!c.carrier_eta && ap.eta) { sets.push('carrier_eta = ?'); vals.push(ap.eta); }
    if (!Number(c.transit_confirmed) && ap.transit_days != null) { sets.push('transit_days = ?', 'transit_confirmed = 1'); vals.push(ap.transit_days); }
    if (!sets.length) return false;
    sets.push('carrier_est_at = COALESCE(carrier_est_at, ?)', 'updated_at = ?'); vals.push(now(), now());
    db.prepare(`UPDATE consignment SET ${sets.join(', ')} WHERE consignment_uid = ?`).run(...vals, c.consignment_uid); return true;
  }
  // After an approval: every Sea consignment already on the week gets the sailing and a fresh plan.
  function pushToPlan(d) {
    if (d.anchor_kind !== 'week' || !consignments || !consignments.refreshPlanned) return 0; let n = 0;
    for (const r of db.prepare(`SELECT consignment_uid FROM consignment WHERE client_id = ? AND week_start = ? AND mode = 'Sea' AND COALESCE(status,'') <> 'cancelled'`).all(d.client_id, d.anchor_date)) { try { consignments.refreshPlanned(r.consignment_uid); n++; } catch (e) { L.warn('[sea] plan ' + r.consignment_uid + ': ' + e.message); } }
    return n;
  }
  if (consignments && consignments.HOOKS) consignments.HOOKS.beforePlan = applyToConsignment;
  // The partner: book it. One mail per approval (and one if an auto-choice is undone).
  async function tellPartner(d, kind, req) {
    const { mail, shell, mailCfg, appBase } = mailBits(); if (!mail) return { error: 'mail_unavailable' };
    const wk = label(d); const a = sailings(d.id).find(s => s.id === d.plan_a); const b = d.plan_b ? sailings(d.id).find(s => s.id === d.plan_b) : null; const to = mailCfg(d.client_id).partner_to;
    if (kind === 'reopened') { const r = await mail(to, `${d.client_id} · ${wk}: hold the booking`, shell(`${wk}: hold the booking`, `<p style="font-size:13px;">${esc(d.client_id)} is choosing again for <b>${esc(wk)}</b>; please hold any booking made from the earlier note. A new one follows once they decide.</p>`), `${wk}: hold the booking`, d.client_id, 'partner_to'); return r; }
    if (!a) return { skipped: 'no_plan_a' };
    const boxes = [d.containers_20 ? `${d.containers_20} × 20'` : null, d.containers_40 ? `${d.containers_40} × 40' HQ` : null].filter(Boolean).join(' + ') || 'containers to be confirmed';
    const html = shell(`${d.client_id} · ${wk}: please book ${a.name}`, `<p style="font-size:13px;">${esc(d.client_id)} has chosen the sailing for <b>${esc(wk)}</b> (ex-factory ${esc(fmtD(d.anchor_date))}). Please book:</p>
      <table style="border-collapse:collapse;font-size:13px;"><tr><td style="padding:4px 14px 4px 0;color:#6E6E73;">Carrier</td><td><b>${esc(a.name)}</b>${a.service ? ' · ' + esc(a.service) : ''}</td></tr><tr><td style="padding:4px 14px 4px 0;color:#6E6E73;">Cut-off</td><td>${esc(fmtD(a.cutoff))}</td></tr><tr><td style="padding:4px 14px 4px 0;color:#6E6E73;">ETD · ETA</td><td>${esc(fmtD(a.etd))} · ${esc(fmtD(a.eta))} (${a.transit_days != null ? a.transit_days + ' d' : '—'})</td></tr><tr><td style="padding:4px 14px 4px 0;color:#6E6E73;">Containers</td><td>${esc(boxes)}</td></tr>${b ? `<tr><td style="padding:4px 14px 4px 0;color:#6E6E73;">If it rolls</td><td>Plan B ${esc(b.name)}${b.service ? ' · ' + esc(b.service) : ''}, cut-off ${esc(fmtD(b.cutoff))}, ETD ${esc(fmtD(b.etd))} — book it and tell us</td></tr>` : ''}</table>
      <p style="font-size:13px;margin-top:14px;">Once booked, record each container and the MBL in Pinpoint (Transit Movements) so tracking starts; the plan dates follow the sailing above.</p>
      <p style="font-size:11px;color:#6E6E73;">Rates as costed on your link for ${esc(wk)}${a.cost_20 != null || a.cost_40 != null ? `: ${a.cost_20 != null ? 'USD ' + round(a.cost_20).toLocaleString('en-US') + " / 20'" : ''}${a.cost_20 != null && a.cost_40 != null ? ' · ' : ''}${a.cost_40 != null ? 'USD ' + round(a.cost_40).toLocaleString('en-US') + " / 40' HQ" : ''}` : ''}.</p>`);
    const r = await mail(to, `${d.client_id} · ${wk}: please book ${a.name}${a.service ? ' ' + a.service : ''} · ${boxes}`, html, `${wk}: book ${a.name}, cut-off ${fmtD(a.cutoff)}, ETD ${fmtD(a.etd)}, ${boxes}`, d.client_id, 'partner_to');
    if (r && !r.error && !r.skipped) db.prepare('UPDATE sq_decision SET partner_told_at = ?, updated_at = ? WHERE id = ?').run(now(), now(), d.id);
    return r;
  }
  // what follows an approval, however it came (client, admin, auto, Pulse): the plan, the partner
  async function afterApprove(did, req) { const d = decision(did); if (!d || d.state !== 'approved') return; let planned = 0; try { planned = pushToPlan(d); } catch (e) { L.warn('[sea] push to plan: ' + e.message); } try { if (level(d.client_id) >= 2) await tellPartner(d, 'book', req); } catch (e) { L.warn('[sea] partner mail: ' + e.message); } return { planned }; }

  // ── who is asking ──
  function who(req) {
    let t = null; try { t = tenancyResolve(req.auth && req.auth.orgId, req.auth && req.auth.orgRole); } catch (_) {}
    if (!t || t.denied_reason) return { role: null };
    if (t.org_type === 'internal') { const h = str(req.get && req.get('x-pinpoint-client') || req.query.client).toUpperCase(); return { role: String(req.auth && req.auth.orgRole || '') === 'org:admin_auth' ? 'admin' : 'ops', client: h || null, internal: true }; }
    if (t.org_type === 'client') return { role: 'client', client: t.client_ids[0] || null, internal: false };
    return { role: null };
  }
  function gate(req, res, minLevel) {
    const w = who(req); if (!w.role) { res.status(403).json({ error: 'forbidden' }); return null; }
    if (!w.client) { res.status(400).json({ error: 'client', message: 'which client? (x-pinpoint-client)' }); return null; }
    const lv = level(w.client); if (lv < (w.internal ? 1 : 2) || lv < (minLevel || 0)) { res.status(404).json({ error: 'off', message: 'Sea quotes are not on for ' + w.client }); return null; }
    return w;
  }

  function mount(app) {
    const admin = [authenticateRequest, requireRole(['admin']), requireInternalOrg];
    // status: what the UI needs to decide whether to show anything
    app.get('/sea/status', authenticateRequest, (req, res) => { const w = who(req); if (!w.role || !w.client) return res.json({ level: 0 }); const C = cfg(w.client); res.json({ client: w.client, role: w.role, ...C, shown: C.level >= (w.internal ? 1 : 2), carriers: carriers(w.client).length }); });
    // the panel
    app.get('/sea/carriers', authenticateRequest, requireInternalOrg, (req, res) => { const w = who(req); if (!w.client) return res.status(400).json({ error: 'client' }); res.json({ client: w.client, carriers: carriers(w.client, true), config: cfg(w.client) }); });
    app.put('/sea/carriers', ...admin, writeOpLimiter, (req, res) => { const w = who(req); if (!w.client) return res.status(400).json({ error: 'client' }); const list = Array.isArray(req.body) ? req.body : [req.body]; const out = []; for (const c of list) { const r = putCarrier(w.client, c || {}, req.auth && req.auth.userId); if (r.error) return res.status(400).json(r); out.push(r.id); } res.json({ ok: true, ids: out, carriers: carriers(w.client, true) }); });
    app.get('/sea/rates', authenticateRequest, requireInternalOrg, (req, res) => { const w = who(req); if (!w.client) return res.status(400).json({ error: 'client' }); const m0 = monthOf(sydDay()); const months = [m0, nextMonth(m0), nextMonth(nextMonth(m0))]; const prev = (() => { const [y, m] = m0.split('-').map(Number); return m === 1 ? `${y - 1}-12` : `${y}-${String(m - 1).padStart(2, '0')}`; })(); res.json({ client: w.client, months: [prev, ...months], rates: rates(w.client, [prev, ...months]) }); });
    app.put('/sea/rates', ...admin, writeOpLimiter, (req, res) => { const w = who(req); if (!w.client) return res.status(400).json({ error: 'client' }); const list = Array.isArray(req.body) ? req.body : [req.body]; for (const r of list) { const c = carrier(str(r.carrier_id)); if (!c || c.client_id !== w.client) return res.status(400).json({ error: 'carrier' }); const x = putRate(c.id, str(r.month), r, req.auth && req.auth.userId); if (x.error) return res.status(400).json(x); } res.json({ ok: true }); });
    // decisions
    app.get('/sea/decisions', authenticateRequest, (req, res) => { const w = gate(req, res); if (!w) return; const perf = performance(w.client); const lim = Math.min(52, num(req.query.limit) || 12);
      const rows = db.prepare('SELECT * FROM sq_decision WHERE client_id = ? ORDER BY anchor_date DESC LIMIT ?').all(w.client, lim);
      res.json({ client: w.client, config: w.internal ? cfg(w.client) : (({ anchor, lead_days, horizon_weeks, auto_choose }) => ({ anchor, lead_days, horizon_weeks, auto_choose }))(cfg(w.client)), stats: stats(w.client), decisions: rows.map(d => view(d, { internal: w.internal, perf })) }); });
    app.get('/sea/decisions/:id', authenticateRequest, (req, res) => { const w = gate(req, res); if (!w) return; const d = decision(req.params.id); if (!d || d.client_id !== w.client) return res.status(404).json({ error: 'not_found' }); res.json(view(d, { internal: w.internal, perf: performance(w.client) })); });
    app.post('/sea/open', ...admin, writeOpLimiter, (req, res) => { const w = who(req); if (!w.client) return res.status(400).json({ error: 'client' }); const b = req.body || {}; const anchor = isYmd(b.anchor_date) ? b.anchor_date : null; if (!anchor) return res.status(400).json({ error: 'anchor_date' }); const kind = cfg(w.client).anchor === 'week' ? 'week' : 'booking'; if (kind === 'week' && anchor !== mondayOf(anchor)) return res.status(400).json({ error: 'anchor_date', message: 'the ex-factory anchor is a Monday' }); if (!carriers(w.client).length) return res.status(400).json({ error: 'no_panel', message: 'Set the carrier panel first (Finance → Rates)' }); const pc = kind === 'week' ? plannedContainers(w.client, anchor) : null; const d = open(w.client, kind, anchor, pc && pc.known ? pc : { booking_id: b.booking_id }); res.json(view(d, { internal: true, perf: performance(w.client) })); });
    app.put('/sea/decisions/:id', authenticateRequest, writeOpLimiter, (req, res) => { const w = gate(req, res); if (!w) return; if (w.internal && w.role !== 'admin') return res.status(403).json({ error: 'forbidden' }); const d = decision(req.params.id); if (!d || d.client_id !== w.client) return res.status(404).json({ error: 'not_found' }); const b = req.body || {}; const sets = [];
      if (b.containers_20 != null) sets.push(['containers_20', Math.max(0, Math.min(50, Math.round(num(b.containers_20) || 0)))]); if (b.containers_40 != null) sets.push(['containers_40', Math.max(0, Math.min(50, Math.round(num(b.containers_40) || 0)))]);
      if (b.same_sailing != null) sets.push(['same_sailing', b.same_sailing ? 1 : 0]); if (b.markup_pct != null && d.state !== 'approved' && w.internal) { const m = num(b.markup_pct); if (m == null || m < 0 || m > 100) return res.status(400).json({ error: 'markup_pct' }); sets.push(['markup_pct', m]); }
      if (!sets.length) return res.status(400).json({ error: 'nothing to set' });
      db.prepare(`UPDATE sq_decision SET ${sets.map(([k]) => k + ' = ?').join(', ')}, updated_at = ? WHERE id = ?`).run(...sets.map(([, v]) => v), now(), d.id); const d2 = decision(d.id); if (sets.some(([k]) => k === 'markup_pct')) reprice(d2);
      if (d2.state === 'approved' && d2.plan_a) { const a = sailings(d2.id).find(s => s.id === d2.plan_a); if (a) db.prepare('UPDATE sq_decision SET approved_total = ? WHERE id = ?').run(weekTotal(d2, a), d2.id); }
      res.json(view(decision(d.id), { internal: w.internal, perf: performance(w.client) })); });
    app.post('/sea/decisions/:id/approve', authenticateRequest, writeOpLimiter, (req, res) => { const w = gate(req, res); if (!w) return; if (w.internal && w.role !== 'admin') return res.status(403).json({ error: 'forbidden' }); const d = decision(req.params.id); if (!d || d.client_id !== w.client) return res.status(404).json({ error: 'not_found' }); if (d.state === 'approved') return res.status(409).json({ error: 'approved', message: 'already approved' }); const b = req.body || {};
      const R = recommend(d, performance(w.client)); const planA = str(b.plan_a) || (R.a && R.a.id); const planB = 'plan_b' in b ? (str(b.plan_b) || null) : (R.b && R.b.id !== planA ? R.b.id : (R.a && R.a.id !== planA ? R.a.id : null));
      const r = approve(d, planA, planB, (req.auth && (req.auth.email || req.auth.userId)) || w.role, w.internal ? 'admin' : 'client'); if (r.error) return res.status(400).json(r); afterApprove(d.id, req).catch(() => {}); res.json(view(decision(d.id), { internal: w.internal, perf: performance(w.client) })); });
    // an auto-chosen week can be undone until Monday noon Sydney; it goes back to costed for a real choice
    app.post('/sea/decisions/:id/reopen', authenticateRequest, writeOpLimiter, (req, res) => { const w = gate(req, res); if (!w) return; const d = decision(req.params.id); if (!d || d.client_id !== w.client) return res.status(404).json({ error: 'not_found' }); const until = reopenUntil(d); if (!until) return res.status(409).json({ error: 'not_auto', message: 'only an auto-chosen week can be reopened' }); if (sydNowStr() > until && !(w.internal && w.role === 'admin')) return res.status(409).json({ error: 'too_late', message: 'the booking stands from Monday noon' });
      const told = !!d.partner_told_at; db.prepare(`UPDATE sq_decision SET state = 'costed', plan_a = NULL, plan_b = NULL, approved_by = NULL, approved_at = NULL, approved_how = NULL, approved_total = NULL, partner_told_at = NULL, updated_at = ? WHERE id = ?`).run(now(), d.id); if (told) tellPartner(d, 'reopened', req).catch(() => {}); res.json(view(decision(d.id), { internal: w.internal, perf: performance(w.client) })); });
    app.post('/sea/decisions/:id/remind', ...admin, writeOpLimiter, async (req, res) => { const w = who(req); const d = decision(req.params.id); if (!d || d.client_id !== w.client) return res.status(404).json({ error: 'not_found' }); if (level(w.client) < 2) return res.status(409).json({ error: 'internal', message: 'Sea quotes are internal for ' + w.client + '; the client is not alerted' }); try { const r = await alertClient(d, alertsOf(d).length ? 'reminder' : 'first', req); res.json(r); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
    app.post('/sea/decisions/:id/tell-partner', ...admin, writeOpLimiter, async (req, res) => { const w = who(req); const d = decision(req.params.id); if (!d || d.client_id !== w.client) return res.status(404).json({ error: 'not_found' }); if (d.state !== 'approved') return res.status(409).json({ error: 'not_approved' }); try { res.json(await tellPartner(d, 'book', req)); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
    // the client's systems: the approved sailing per week (and the open ones), never cost
    app.get('/sea/sailings', authenticateRequest, (req, res) => { const w = gate(req, res, 2); if (!w) return; const wk = str(req.query.week).toUpperCase(); const rows = db.prepare('SELECT * FROM sq_decision WHERE client_id = ? ORDER BY anchor_date DESC LIMIT 26').all(w.client).filter(d => !wk || label(d) === wk || d.anchor_date === wk);
      res.json({ client: w.client, weeks: rows.map(d => { const v = view(d, { internal: false }); const a = v.sailings.find(s => s.is_a) || null, b = v.sailings.find(s => s.is_b) || null; const pick = (s) => s ? { carrier: s.name, service: s.service, cutoff: s.cutoff, etd: s.etd, eta: s.eta, at_fc: s.at_fc, transit_days: s.transit_days, usd_20: s.price_20, usd_40hq: s.price_40 } : null;
        return { week: v.label, ex_factory: v.anchor_date, status: v.state, decide_by: v.decide_by, containers_20: v.containers_20, containers_40hq: v.containers_40, plan_a: pick(a), plan_b: pick(b), approved: v.state === 'approved' ? { at: v.approved_at, by: v.approved_by, how: v.approved_how, total_usd: v.approved_total } : null, sailings_offered: v.state === 'approved' ? undefined : v.sailings.filter(s => s.bookable).map(pick) }; }) }); });
    app.post('/sea/alerts/run', ...admin, writeOpLimiter, async (req, res) => { const b = req.body || {}; try { res.json(await alertRun({ client: str(b.client).toUpperCase() || undefined, today: isYmd(b.today) ? b.today : undefined, hour: num(b.hour), req })); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
    app.post('/sea/decisions/:id/partner-link', ...admin, writeOpLimiter, async (req, res) => { const w = who(req); const d = decision(req.params.id); if (!d || d.client_id !== w.client) return res.status(404).json({ error: 'not_found' }); try { res.json(await sendPartnerLink(d, req, !!d.partner_sent_at)); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
    app.get('/sea/performance', authenticateRequest, (req, res) => { const w = gate(req, res); if (!w) return; res.json({ client: w.client, carriers: Object.values(performance(w.client)) }); });
    app.post('/sea/run', ...admin, writeOpLimiter, async (req, res) => { try { res.json(await run({ client: str((req.body || {}).client).toUpperCase() || undefined, today: isYmd((req.body || {}).today) ? req.body.today : undefined, req })); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
    app.get('/sea/partner', (req, res) => { const r = tokenLookup(req.query.token, 'partner'); if (r.error) return res.status(403).type('html').send(pageShell(`<div class="card done"><h1>${r.error === 'expired' ? 'This link has expired.' : 'This link is not valid.'}</h1><div class="sub">Please contact operations@velozity.au.</div></div>`, 'Link unavailable')); res.type('html').send(pageShell(partnerPage(r.d).replace(JSON.stringify(req_token_placeholder), JSON.stringify(str(req.query.token))), `${r.d.client_id} · ${label(r.d)} sailings`)); });
    app.post('/sea/partner/submit', writeOpLimiter, (req, res) => { const b = req.body || {}; const r = tokenLookup(b.token, 'partner'); if (r.error) return res.status(403).json({ error: r.error }); try { const out = submitPartner(r.d, b); db.prepare('UPDATE sq_token SET used_at = COALESCE(used_at, ?) WHERE token = ?').run(now(), r.tok.token); res.json({ ok: true, ...out }); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
  }
  const req_token_placeholder = '__SEA_TOKEN__';
  return { mount, start: () => { start(); startAlerts(); }, run, alertRun, open, approve, approvedFor, applyToConsignment, pushToPlan, afterApprove, performance, view, recommend, cards, cfg, level, carriers, matchCarrier, _internals: { putCarrier, putRate, writeSailing, submitPartner, decision, sailings, plannedContainers, stats } };
};
