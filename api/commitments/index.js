'use strict';
// commitments — the commitment engine, calculation layer.
//
// A definition (commitment_def, versioned per client, loaded from defs/*.json) says what is promised, by whom
// (VelOzity / client / vendor / carrier), on which subject (week, consignment, PO, overage, batch…), how it is
// measured, what it depends on, what lapses it, and what it is worth (credit % or Part B charge). The evaluator
// reads the event spine (and a few tables for things that exist as rows, not events), instantiates one
// observation per definition × subject, inherits lapses from the week's root breaches, and rolls a monthly
// scorecard (Part A + Part B) by plan week. Level 0 = measure only: nothing here touches an invoice.
//
// Statuses: open (clock running) · met · missed · lapsed (prerequisite breached by the other side) ·
// excluded (standing exclusion) · unmeasured (no capture point yet — listed so the gap is visible).
const fs = require('fs'); const path = require('path');

module.exports = function commitments(deps) {
  const { db, spine, RULE, authenticateRequest, requireRole, requireInternalOrg, curClient, writeOpLimiter, log } = deps; const L = log || console;
  const CAL = require('./calendars')(db);
  const str = (v) => String(v == null ? '' : v).trim(); const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n : null; };
  const rule = (client, k, dflt) => { try { const v = RULE(client)[k]; return v == null ? dflt : Number(v); } catch (_) { return dflt; } };
  const level = (client) => rule(client, 'commitments', 0);
  const now = () => new Date().toISOString();
  let ASOF = null; const NOW = () => ASOF ? new Date(ASOF) : new Date();   // evaluation clock: real time, or as_of for replay and tests

  db.exec(`
    CREATE TABLE IF NOT EXISTS commitment_def (
      client_id TEXT NOT NULL, version INTEGER NOT NULL, key TEXT NOT NULL, spec TEXT NOT NULL,
      effective_from TEXT, created_at TEXT NOT NULL, PRIMARY KEY (client_id, version, key));
    CREATE TABLE IF NOT EXISTS commitment_version (
      client_id TEXT NOT NULL, version INTEGER NOT NULL, label TEXT, settings TEXT, effective_from TEXT, created_at TEXT NOT NULL, spec_hash TEXT, PRIMARY KEY (client_id, version));
    CREATE TABLE IF NOT EXISTS commitment_client (
      client_id TEXT PRIMARY KEY, commencement_date TEXT, settings TEXT, updated_at TEXT);
    CREATE TABLE IF NOT EXISTS commitment_obs (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      client_id TEXT NOT NULL, version INTEGER NOT NULL, def_key TEXT NOT NULL, part TEXT NOT NULL, obligor TEXT NOT NULL,
      subject_type TEXT NOT NULL, subject_id TEXT NOT NULL, week_start TEXT, period TEXT,
      status TEXT NOT NULL, value REAL, unit TEXT, target REAL, due_at TEXT, closed_at TEXT,
      lapse_by TEXT, lapse_reason TEXT, excluded_reason TEXT, credit_eligible INTEGER NOT NULL DEFAULT 1,
      evidence TEXT, detail TEXT, charge TEXT, computed_at TEXT NOT NULL,
      UNIQUE (client_id, version, def_key, subject_type, subject_id));
    CREATE INDEX IF NOT EXISTS idx_cobs_client_period ON commitment_obs(client_id, period, def_key);
    CREATE INDEX IF NOT EXISTS idx_cobs_client_week ON commitment_obs(client_id, week_start);
    CREATE TABLE IF NOT EXISTS commitment_month (
      client_id TEXT NOT NULL, period TEXT NOT NULL, version INTEGER NOT NULL, status TEXT NOT NULL DEFAULT 'draft',
      data TEXT NOT NULL, computed_at TEXT NOT NULL, issued_at TEXT, signed_at TEXT, PRIMARY KEY (client_id, period));
  `);
  try { db.exec('ALTER TABLE commitment_version ADD COLUMN spec_hash TEXT'); } catch (_) {}

  // ── definitions ──
  function seedFromFiles() {
    const dir = path.join(__dirname, 'defs'); let files = []; try { files = fs.readdirSync(dir).filter(f => f.endsWith('.json')); } catch (_) { return; }
    for (const f of files) {
      try {
        const raw = fs.readFileSync(path.join(dir, f), 'utf8'); const j = JSON.parse(raw); const client = str(j.client).toUpperCase(); const v = Number(j.version) || 1;
        const hash = require('crypto').createHash('sha1').update(raw).digest('hex').slice(0, 16);
        const have = db.prepare('SELECT * FROM commitment_version WHERE client_id = ? AND version = ?').get(client, v);
        if (have && have.spec_hash === hash) continue;
        const t = now(); const tx = db.transaction(() => {
          // same version = same contract terms; a changed file only refreshes how a definition is measured (new capture points), so the specs are replaced in place
          db.prepare('INSERT INTO commitment_version (client_id, version, label, settings, effective_from, created_at, spec_hash) VALUES (?,?,?,?,?,?,?) ON CONFLICT(client_id, version) DO UPDATE SET label = excluded.label, settings = excluded.settings, spec_hash = excluded.spec_hash').run(client, v, j.label || null, JSON.stringify(j.settings || {}), j.effective_from || null, t, hash);
          const ins = db.prepare('INSERT INTO commitment_def (client_id, version, key, spec, effective_from, created_at) VALUES (?,?,?,?,?,?) ON CONFLICT(client_id, version, key) DO UPDATE SET spec = excluded.spec');
          for (const d of j.defs || []) ins.run(client, v, d.key, JSON.stringify(d), j.effective_from || null, t);
        }); tx(); L.log(`[commitments] ${have ? 'refreshed' : 'loaded'} ${client} v${v}: ${(j.defs || []).length} definitions from ${f}`);
      } catch (e) { L.warn('[commitments] seed ' + f + ': ' + e.message); }
    }
  }
  function versionFor(client) { const r = db.prepare('SELECT * FROM commitment_version WHERE client_id = ? ORDER BY version DESC LIMIT 1').get(client); if (!r) return null; r.settings = JSON.parse(r.settings || '{}'); return r; }
  function defsFor(client) {
    const v = versionFor(client); if (!v) return { version: null, settings: {}, defs: [] };
    const defs = db.prepare('SELECT spec FROM commitment_def WHERE client_id = ? AND version = ? ORDER BY key').all(client, v.version).map(r => JSON.parse(r.spec));
    defs.sort((a, b) => (a.part === b.part ? a.n - b.n : (a.part < b.part ? -1 : 1)));
    return { version: v.version, label: v.label, settings: v.settings, defs };
  }
  function clientSettings(client) { const r = db.prepare('SELECT * FROM commitment_client WHERE client_id = ?').get(client); return { commencement_date: r && r.commencement_date || null, ...(r && r.settings ? JSON.parse(r.settings) : {}) }; }
  function setClientSettings(client, patch) {
    const cur = clientSettings(client); const next = { ...cur, ...patch }; const { commencement_date, ...rest } = next;
    db.prepare('INSERT INTO commitment_client (client_id, commencement_date, settings, updated_at) VALUES (?,?,?,?) ON CONFLICT(client_id) DO UPDATE SET commencement_date = excluded.commencement_date, settings = excluded.settings, updated_at = excluded.updated_at')
      .run(client, commencement_date ? str(commencement_date).slice(0, 10) : null, JSON.stringify(rest), now());
    return clientSettings(client);
  }

  // ── week helpers ──
  const mondayOf = (ymd) => { const d = new Date(String(ymd).slice(0, 10) + 'T00:00:00Z'); const dow = d.getUTCDay() || 7; d.setUTCDate(d.getUTCDate() - (dow - 1)); return CAL.ymd(d); };
  const isoWeek = (ws) => { const d = new Date(ws + 'T00:00:00Z'); const t = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate())); const dn = t.getUTCDay() || 7; t.setUTCDate(t.getUTCDate() + 4 - dn); const y0 = new Date(Date.UTC(t.getUTCFullYear(), 0, 1)); return 'W' + String(Math.ceil(((t - y0) / 86400000 + 1) / 7)).padStart(2, '0'); };
  const periodOf = (ws) => String(ws).slice(0, 7);          // scorecard month = the plan week's month (decision: plan week = invoice week)
  // deadline on a week: { dow (1=Mon..7=Sun), weeks_before, time, zone } → UTC instant
  function weekDeadline(ws, d) { const day = CAL.addDays(ws, (Number(d.dow) - 1) - 7 * (Number(d.weeks_before) || 0)); return CAL.instant(day, d.time || '12:00', d.zone || 'sz'); }
  function implementation(client, settings, ws, def) {
    const cs = clientSettings(client); const start = cs.commencement_date ? mondayOf(cs.commencement_date) : null;
    if (!start) return { in_scope: true, implementation: false, week_no: null, note: 'no commencement date set: measured, nothing credited' };
    const weekNo = Math.floor((new Date(ws + 'T00:00:00Z') - new Date(start + 'T00:00:00Z')) / (7 * 86400000)) + 1;
    const implWeeks = def && def.impl_weeks ? def.impl_weeks : (settings.implementation_weeks || 8);
    return { in_scope: weekNo >= 1, implementation: weekNo >= 1 && weekNo <= implWeeks, week_no: weekNo };
  }

  // ── reads: plan, records, consignments, overages, batches ──
  const planRows = (client, ws) => { const r = db.prepare('SELECT data FROM plans WHERE client_id = ? AND week_start = ?').get(client, ws); try { return r ? JSON.parse(r.data || '[]') : []; } catch (_) { return []; } };
  const weeksWithPlan = (client, from, to) => db.prepare('SELECT week_start FROM plans WHERE client_id = ? AND week_start >= ? AND week_start <= ? ORDER BY week_start').all(client, from, to).map(r => r.week_start);
  const consignmentsOf = (client, ws) => db.prepare(`SELECT consignment_uid uid, mode, week_start, origin_port, size_ft, transit_days, baseline_transit_days, status FROM consignment WHERE client_id = ? AND week_start = ?`).all(client, ws);
  const ev = (client, kind, type, id) => spine.first(client, kind, type, id);
  const evLast = (client, kind, type, id) => spine.last(client, kind, type, id);

  // ── observation writer ──
  const upObs = db.prepare(`INSERT INTO commitment_obs (client_id, version, def_key, part, obligor, subject_type, subject_id, week_start, period, status, value, unit, target, due_at, closed_at, lapse_by, lapse_reason, excluded_reason, credit_eligible, evidence, detail, charge, computed_at)
    VALUES (@client_id, @version, @def_key, @part, @obligor, @subject_type, @subject_id, @week_start, @period, @status, @value, @unit, @target, @due_at, @closed_at, @lapse_by, @lapse_reason, @excluded_reason, @credit_eligible, @evidence, @detail, @charge, @computed_at)
    ON CONFLICT(client_id, version, def_key, subject_type, subject_id) DO UPDATE SET week_start = excluded.week_start, period = excluded.period, status = excluded.status, value = excluded.value, unit = excluded.unit, target = excluded.target, due_at = excluded.due_at, closed_at = excluded.closed_at, lapse_by = excluded.lapse_by, lapse_reason = excluded.lapse_reason, excluded_reason = excluded.excluded_reason, credit_eligible = excluded.credit_eligible, evidence = excluded.evidence, detail = excluded.detail, charge = excluded.charge, computed_at = excluded.computed_at`);
  function obs(client, version, def, subjectType, subjectId, ws, o) {
    const impl = implementation(client, {}, ws, def);
    upObs.run({ client_id: client, version, def_key: def.key, part: def.part, obligor: def.obligor, subject_type: subjectType, subject_id: String(subjectId), week_start: ws || null, period: ws ? periodOf(ws) : null,
      status: o.status, value: o.value == null ? null : o.value, unit: o.unit || null, target: o.target == null ? null : o.target, due_at: o.due_at || null, closed_at: o.closed_at || null,
      lapse_by: o.lapse_by || null, lapse_reason: o.lapse_reason || null, excluded_reason: o.excluded_reason || null, credit_eligible: impl.implementation || !impl.in_scope ? 0 : 1,
      evidence: JSON.stringify(o.evidence || []), detail: o.detail ? JSON.stringify(o.detail) : null, charge: o.charge ? JSON.stringify(o.charge) : null, computed_at: now() });
  }

  // ═══ measurers — each returns { status, value, unit, target, due_at, closed_at, evidence, detail, charge? } ═══
  const M = {};
  // Part B: Final Plan by Thu 12:00 SZ of the week before. First upload of the week's plan vs the deadline.
  M.final_plan_lock = (client, def, ws) => {
    const dl = weekDeadline(ws, def.measure.deadline); const ups = spine.list(client, { kind: 'plan.uploaded', subject_type: 'week', subject_id: ws });
    if (!ups.length) return { status: NOW() < new Date(dl) ? 'open' : 'missed', due_at: dl, value: null, unit: 'hours_late', evidence: [], detail: { note: 'no plan uploaded' } };
    const firstUp = ups[0]; const late = (new Date(firstUp.event_at) - new Date(dl)) / 3600000;
    const bdLate = late > 0 ? CAL.workdaysBetween(CAL.local(dl, 'sz').day, CAL.local(firstUp.event_at, 'sz').day, 'sz') : 0;
    const charge = late > 0 && bdLate > (def.measure.late_charge_after_bd || 1) && def.charge && def.charge.usd ? { usd: def.charge.usd, qty: 1, code: def.charge.code, text: `Final Plan ${isoWeek(ws)} ${bdLate} bd late` } : null;
    return { status: late <= 0 ? 'met' : 'missed', value: Math.round(Math.max(0, late) * 10) / 10, unit: 'hours_late', target: 0, due_at: dl, closed_at: firstUp.event_at, evidence: [firstUp.id], detail: { uploads: ups.length, first_at: firstUp.event_at, bd_late: bdLate }, charge };
  };
  // Part B: planned units received by Wed 17:00 SZ. Received = POs with a po.received before the deadline; units from the plan.
  M.units_received_by = (client, def, ws) => {
    const dl = weekDeadline(ws, def.measure.deadline); const plan = planRows(client, ws); if (!plan.length) return null;
    const units = new Map(); for (const r of plan) { const po = str(r.po_number); if (!po) continue; units.set(po, (units.get(po) || 0) + (num(r.target_qty) || 0)); }
    const planned = [...units.values()].reduce((a, b) => a + b, 0); let got = 0; const evid = []; const missing = [];
    for (const [po, u] of units) { const e = ev(client, 'po.received', 'po', po); if (e && e.event_at <= dl) { got += u; evid.push(e.id); } else missing.push({ po, units: u, received_at: e ? e.event_at : null }); }
    const pct = planned ? Math.round(got / planned * 1000) / 10 : null; const open = NOW() < new Date(dl);
    const short = planned - got; const rateRow = short > 0 && def.charge && def.charge.rate_code ? db.prepare('SELECT rate FROM client_rate WHERE client_id = ? AND service_code = ? AND active = 1').get(client, def.charge.rate_code) : null;
    const charge = !open && short > 0 ? { usd: rateRow ? Math.round(short * (num(rateRow.rate) || 0) * 100) / 100 : null, qty: short, rate_code: def.charge.rate_code, code: def.charge.code, invoice: def.charge.invoice, text: `${short} planned units not received by Wed 17:00 SZ (${isoWeek(ws)})` } : null;
    return { status: open ? 'open' : (pct >= def.measure.target_pct ? 'met' : 'missed'), value: pct, unit: 'pct', target: def.measure.target_pct, due_at: dl, closed_at: open ? null : dl, evidence: evid, detail: { planned, received: got, missing: missing.slice(0, 50) }, charge };
  };
  // Part B: plan changes after the lock (PO set differences between the locked upload and later uploads)
  function lockedAndLater(client, ws) {
    const dl = weekDeadline(ws, { dow: 4, weeks_before: 1, time: '12:00', zone: 'sz' }); const ups = spine.list(client, { kind: 'plan.uploaded', subject_type: 'week', subject_id: ws });
    if (!ups.length) return null; const before = ups.filter(u => u.event_at <= dl); const locked = before.length ? before[before.length - 1] : ups[0];
    const later = ups.filter(u => u.event_at > locked.event_at); const lockedSet = new Set((locked.payload && locked.payload.po_list) || []);
    const added = new Set(), removed = new Set(); let last = lockedSet;
    for (const u of later) { const cur = new Set((u.payload && u.payload.po_list) || []); for (const p of cur) if (!lockedSet.has(p)) added.add(p); for (const p of lockedSet) if (!cur.has(p)) removed.add(p); last = cur; }
    return { dl, locked, later, lockedSet, added, removed };
  }
  M.plan_changes = (client, def, ws) => {
    const x = lockedAndLater(client, ws); if (!x) return null; const changed = x.added.size + x.removed.size; const pct = x.lockedSet.size ? Math.round(changed / x.lockedSet.size * 1000) / 10 : 0;
    const weekEnd = CAL.instant(CAL.addDays(ws, 6), '23:59', 'sz'); const open = NOW() < new Date(weekEnd);
    const charge = changed > 0 && def.charge && def.charge.usd ? { usd: def.charge.usd * changed, qty: changed, code: def.charge.code, text: `${changed} PO(s) changed after the Final Plan lock (${isoWeek(ws)})` } : null;
    return { status: open && changed === 0 ? 'open' : (pct <= def.measure.max_pct_pos ? 'met' : 'missed'), value: pct, unit: 'pct_pos', target: def.measure.max_pct_pos, due_at: weekEnd, closed_at: open ? null : weekEnd, evidence: x.later.map(u => u.id), detail: { locked_pos: x.lockedSet.size, added: [...x.added].slice(0, 50), removed: [...x.removed].slice(0, 50) }, charge };
  };
  M.plan_additions = (client, def, ws) => {
    const x = lockedAndLater(client, ws); if (!x) return null; const n = x.added.size; const weekEnd = CAL.instant(CAL.addDays(ws, 6), '23:59', 'sz'); const open = NOW() < new Date(weekEnd);
    const beyond = Math.max(0, n - def.measure.max_pos); const charge = beyond > 0 && def.charge && def.charge.usd ? { usd: def.charge.usd * beyond, qty: beyond, code: def.charge.code, text: `${beyond} mid-week PO addition(s) beyond three (${isoWeek(ws)})` } : null;
    return { status: open && n === 0 ? 'open' : (n <= def.measure.max_pos ? 'met' : 'missed'), value: n, unit: 'pos', target: def.measure.max_pos, due_at: weekEnd, closed_at: open ? null : weekEnd, evidence: x.later.map(u => u.id), detail: { added: [...x.added].slice(0, 50) }, charge };
  };
  // Part B: the week's sea option approved by a person (auto-chosen = not approved in time)
  M.approval_within_validity = (client, def, ws) => {
    const e = evLast(client, 'sea_option.approved', 'week', ws); const dl = CAL.instant(CAL.addDays(ws, -28), '12:00', 'syd');
    if (!e) return { status: NOW() < new Date(dl) ? 'open' : 'unmeasured', due_at: dl, evidence: [], detail: { note: 'no sea option approved for the week (sea quotes off, or not yet costed)' } };
    const auto = e.payload && e.payload.how === 'auto';
    return { status: auto ? 'missed' : 'met', value: auto ? 0 : 1, unit: 'approved', target: 1, due_at: dl, closed_at: e.event_at, evidence: [e.id], detail: { carrier: e.payload && e.payload.carrier, transit_days: e.payload && e.payload.transit_days, how: e.payload && e.payload.how } };
  };
  // Part A: carrier transit departed → arrived (calendar days) against the band; frozen quote in detail
  M.interval_events = (client, def, ws, c) => {
    const m = def.measure; if (m.filter && m.filter.mode && String(c.mode || '').toLowerCase() !== m.filter.mode) return null;
    const s = ev(client, m.start, 'consignment', c.uid), e = ev(client, m.end, 'consignment', c.uid);
    const max = (m.max_by_origin && c.origin_port && m.max_by_origin[c.origin_port]) || m.max;
    if (!s) return { status: 'open', due_at: null, target: max, unit: m.unit, evidence: [], detail: { note: `waiting for ${m.start}` } };
    const due = new Date(new Date(s.event_at).getTime() + max * 86400000).toISOString();
    if (!e) return { status: NOW() <= new Date(due) ? 'open' : 'missed', due_at: due, target: max, unit: m.unit, value: Math.round((NOW().getTime() - new Date(s.event_at)) / 86400000 * 10) / 10, evidence: [s.id], detail: { note: `waiting for ${m.end}`, quoted_transit: c.baseline_transit_days || c.transit_days || null } };
    const days = Math.round((new Date(e.event_at) - new Date(s.event_at)) / 86400000 * 10) / 10;
    return { status: days <= max ? 'met' : 'missed', value: days, unit: m.unit, target: max, due_at: due, closed_at: e.event_at, evidence: [s.id, e.id], detail: { quoted_transit: c.baseline_transit_days || c.transit_days || null, origin: c.origin_port || null } };
  };
  // Part A: VelOzity cargo-ready (Friday of the plan week, until the event is captured) → departed
  M.handover_to_departure = (client, def, ws, c) => {
    const mode = String(c.mode || '').toLowerCase(); const max = mode === 'air' ? def.measure.max_days_air : def.measure.max_days_sea;
    const ready = ev(client, 'week.cargo_ready', 'week', ws); const readyAt = ready ? ready.event_at : CAL.instant(CAL.addDays(ws, 4), '17:00', 'sz');
    const d = ev(client, 'consignment.departed', 'consignment', c.uid); const due = new Date(new Date(readyAt).getTime() + max * 86400000).toISOString();
    if (!d) return { status: NOW() <= new Date(due) ? 'open' : 'missed', due_at: due, target: max, unit: 'days', evidence: ready ? [ready.id] : [], detail: { cargo_ready: readyAt, basis: ready ? 'event' : 'friday_of_plan_week' } };
    const days = Math.round((new Date(d.event_at) - new Date(readyAt)) / 86400000 * 10) / 10;
    return { status: days <= max ? 'met' : 'missed', value: days, unit: 'days', target: max, due_at: due, closed_at: d.event_at, evidence: [...(ready ? [ready.id] : []), d.id], detail: { cargo_ready: readyAt, basis: ready ? 'event' : 'friday_of_plan_week', mode } };
  };
  // Part A: human milestones logged within 2 business hours of the event (origin stages on SZ, destination on SYD)
  M.milestones_logged = (client, def, ws, c) => {
    const rows = spine.list(client, { kind: 'consignment.', subject_type: 'consignment', subject_id: c.uid }).filter(e => !/\.cleared$/.test(e.kind) && e.source !== 't49' && e.source !== 'system');
    if (!rows.length) return { status: 'open', evidence: [], detail: { note: 'no human milestones yet' }, target: 100, unit: 'pct' };
    let ok = 0; const bad = [];
    for (const e of rows) { const stage = e.kind.split('.')[1]; const zone = ['dest_cleared', 'fc_receipt', 'delivered'].includes(stage) ? 'syd' : 'sz'; const h = CAL.businessHours(e.event_at, e.logged_at, zone); if (h <= def.measure.max_business_hours) ok++; else bad.push({ stage, hours: h, event_at: e.event_at, logged_at: e.logged_at }); }
    const pct = Math.round(ok / rows.length * 1000) / 10;
    return { status: pct >= 100 ? 'met' : 'missed', value: pct, unit: 'pct', target: 100, closed_at: rows[rows.length - 1].logged_at, evidence: rows.map(e => e.id), detail: { milestones: rows.length, late: bad.slice(0, 10) } };
  };
  // Part A: VAS done per PO by Day 4 (Day 0 = plan-week Monday, business days SZ): last applied UID of the PO
  M.vas_po_lead_time = (client, def, ws, po) => {
    const day4 = CAL.addWorkdays(ws, def.measure.max_business_days, def.measure.zone); const dl = CAL.instant(day4, '23:59', def.measure.zone);
    const r = db.prepare(`SELECT MAX(date_local) last, COUNT(*) n FROM records_applied WHERE client_id = ? AND po_number = ? AND status = 'complete' AND date_local >= ? AND date_local <= ?`).get(client, po, ws, CAL.addDays(ws, 13));
    const planned = db.prepare(`SELECT 1`).get(); void planned;
    if (!r || !r.n) return { status: NOW() <= new Date(dl) ? 'open' : 'missed', due_at: dl, target: def.measure.max_business_days, unit: 'day', evidence: [], detail: { note: 'nothing applied yet' } };
    const lastDay = String(r.last).slice(0, 10); const dayN = CAL.workdaysBetween(ws, lastDay, def.measure.zone) + (lastDay === ws ? 0 : 0);
    const done = lastDay <= day4; const rec = ev(client, 'po.received', 'po', po);
    return { status: done ? 'met' : 'missed', value: dayN, unit: 'day', target: def.measure.max_business_days, due_at: dl, closed_at: lastDay + 'T12:00:00.000Z', evidence: rec ? [rec.id] : [], detail: { last_applied: lastDay, units: r.n, received_at: rec ? rec.event_at : null } };
  };
  // Part A: a stamp recorded before a reference event (cut-off / arrival / departure), hours before it
  M.stamp_before = (client, def, ws, c) => {
    const m = def.measure; if (m.filter && m.filter.mode && String(c.mode || '').toLowerCase() !== m.filter.mode) return null;
    const ref = ev(client, m.before.event, 'consignment', c.uid); const st = evLast(client, m.stamp, 'consignment', c.uid);
    const hours = (m.before.hours_air != null && String(c.mode || '').toLowerCase() === 'air') ? m.before.hours_air : (m.before.hours || 0);
    let dl = null, basis = null;
    if (m.before.from_payload) { const ap = evLast(client, 'sea_option.approved', 'week', ws); const v = ap && ap.payload && ap.payload[m.before.from_payload]; if (v) { const d = new Date(/^\d{4}-\d{2}-\d{2}$/.test(String(v)) ? v + 'T12:00:00Z' : v); if (!isNaN(d)) { dl = d.toISOString(); basis = m.before.from_payload; } } }
    if (!dl && ref) { dl = new Date(new Date(ref.event_at).getTime() - hours * 3600000).toISOString(); basis = `${hours} h before ${m.before.event.split('.')[1]}`; }
    if (!dl) return { status: st ? 'met' : 'open', value: st ? 1 : null, unit: 'stamped', target: 1, evidence: st ? [st.id] : [], detail: { note: st ? 'recorded; reference event not yet known' : `waiting for ${m.before.event.split('.')[1]}` } };
    if (!st) return { status: NOW() <= new Date(dl) ? 'open' : 'missed', due_at: dl, unit: 'stamped', target: 1, value: 0, evidence: ref ? [ref.id] : [], detail: { basis, note: 'not recorded' } };
    const ok = st.event_at <= dl;
    return { status: ok ? 'met' : 'missed', value: ok ? 1 : 0, unit: 'stamped', target: 1, due_at: dl, closed_at: st.event_at, evidence: [st.id, ...(ref ? [ref.id] : [])], detail: { basis, at: st.event_at, hours_early: Math.round((new Date(dl) - new Date(st.event_at)) / 3600000 * 10) / 10, note: st.payload && st.payload.note || undefined }, reason: ok ? undefined : `recorded ${Math.round((new Date(st.event_at) - new Date(dl)) / 3600000)} h after the limit` };
  };
  // Part A: entries amended / lodged, inverted (100% = none amended)
  M.stamp_ratio = (client, def, ws, c) => {
    const m = def.measure; const den = spine.list(client, { kind: m.denominator, subject_type: 'consignment', subject_id: c.uid }); if (!den.length) return { status: 'open', evidence: [], detail: { note: `waiting for ${m.denominator.split('.')[1]}` }, target: m.target_pct, unit: 'pct' };
    const num_ = spine.list(client, { kind: m.numerator, subject_type: 'consignment', subject_id: c.uid }); const pct = m.invert ? (num_.length ? 0 : 100) : Math.round(num_.length / den.length * 1000) / 10;
    return { status: pct >= m.target_pct ? 'met' : 'missed', value: pct, unit: 'pct', target: m.target_pct, closed_at: den[den.length - 1].event_at, evidence: [...den, ...num_].map(e => e.id), detail: { lodged: den.length, amended: num_.length, notes: num_.map(e => e.payload && e.payload.note).filter(Boolean).slice(0, 5) } };
  };
  // Part A: POD by 17:00 Sydney on the delivery day (delivery after 15:00 → next morning)
  M.pod_same_day = (client, def, ws, c) => {
    const m = def.measure; const d = ev(client, m.delivered, 'consignment', c.uid); const st = evLast(client, m.stamp, 'consignment', c.uid);
    if (!d) return { status: st ? 'met' : 'open', evidence: st ? [st.id] : [], detail: { note: st ? 'POD recorded before delivery was' : 'not delivered yet' }, unit: 'stamped', target: 1 };
    const L0 = CAL.local(d.event_at, m.zone); const lateDay = L0.hour * 60 + L0.minute > (+m.late_delivery_after.split(':')[0] * 60 + +m.late_delivery_after.split(':')[1]);
    const dl = lateDay ? CAL.instant(CAL.addWorkdays(L0.day, 1, m.zone), m.next_morning, m.zone) : CAL.instant(L0.day, m.by, m.zone);
    if (!st) return { status: NOW() <= new Date(dl) ? 'open' : 'missed', due_at: dl, unit: 'stamped', target: 1, value: 0, evidence: [d.id], detail: { delivered: d.event_at, note: 'POD not sent' } };
    const ok = st.event_at <= dl; return { status: ok ? 'met' : 'missed', value: ok ? 1 : 0, unit: 'stamped', target: 1, due_at: dl, closed_at: st.event_at, evidence: [d.id, st.id], detail: { delivered: d.event_at, pod_at: st.event_at, late_delivery: lateDay }, reason: ok ? undefined : 'POD after the deadline' };
  };
  // Part A: receipt on or before the handover date the vendor confirmed (unmeasured without a confirmation)
  M.handover_on_time = (client, def, ws, po) => {
    const vr = evLast(client, 'po.vendor_ready', 'po', po); if (!vr || !(vr.payload && vr.payload.handover)) return { status: 'unmeasured', evidence: [], detail: { note: 'no handover date confirmed by the vendor' } };
    const hand = String(vr.payload.handover).slice(0, 10); const dl = CAL.instant(hand, '17:00', 'sz'); const rec = ev(client, 'po.received', 'po', po);
    if (!rec) return { status: NOW() <= new Date(dl) ? 'open' : 'missed', due_at: dl, unit: 'on_time', target: 1, value: 0, evidence: [vr.id], detail: { handover: hand, note: 'not received' } };
    const ok = CAL.local(rec.event_at, 'sz').day <= hand; return { status: ok ? 'met' : 'missed', value: ok ? 1 : 0, unit: 'on_time', target: 1, due_at: dl, closed_at: rec.event_at, evidence: [vr.id, rec.id], detail: { handover: hand, received: rec.event_at, days_late: ok ? 0 : CAL.calendarDays(hand, CAL.local(rec.event_at, 'sz').day) }, reason: ok ? undefined : `received ${CAL.calendarDays(hand, CAL.local(rec.event_at, 'sz').day)} d after the confirmed handover` };
  };
  // Part B: vendors answer the readiness ask — POs with a confirmation / planned POs
  M.vendor_confirmed = (client, def, ws) => {
    const pos = [...new Set(planRows(client, ws).map(r => str(r.po_number)).filter(Boolean))]; if (!pos.length) return null;
    const dl = CAL.instant(CAL.addDays(ws, -2), '17:00', 'sz');   // Saturday before the plan week: 48 bh before Monday's receipt
    let ok = 0; const evid = []; const esc_ = []; for (const po of pos) { const e = ev(client, 'po.vendor_ready', 'po', po); if (e) { ok++; evid.push(e.id); } const x = evLast(client, 'po.readiness_escalated', 'po', po); if (x) esc_.push({ po, supplier: x.payload && x.payload.supplier }); }
    const pct = Math.round(ok / pos.length * 1000) / 10; const open = NOW() < new Date(dl) && pct < def.measure.target_pct;
    const charge = esc_.length && def.charge && def.charge.usd ? { usd: def.charge.usd * esc_.length, qty: esc_.length, code: def.charge.code, text: `${esc_.length} PO(s) escalated after two chases (${isoWeek(ws)})` } : null;
    return { status: open ? 'open' : (pct >= def.measure.target_pct ? 'met' : 'missed'), value: pct, unit: 'pct', target: def.measure.target_pct, due_at: dl, closed_at: open ? null : dl, evidence: evid, detail: { pos: pos.length, confirmed: ok, escalated: esc_.slice(0, 20) }, charge };
  };
  // incidents (loss / damage / D&D / VAS damage / slot change) against a population for the week
  const incidents = (client, ws, kinds, attributed) => db.prepare(`SELECT * FROM incident WHERE client_id = ? AND week_start = ? AND kind IN (${kinds.map(() => '?').join(',')}) ${attributed ? 'AND attributed = ?' : ''} AND voided_at IS NULL`).all(client, ws, ...kinds, ...(attributed ? [attributed] : []));
  M.incident_ratio = (client, def, ws) => {
    const m = def.measure; const inc = incidents(client, ws, m.kinds, m.attributed); const q = inc.reduce((a, i) => a + (Number(i.quantity) || 1), 0);
    let pop = 0; if (m.per === 'units') pop = db.prepare(`SELECT COUNT(*) n FROM records_applied WHERE client_id = ? AND status = 'complete' AND date_local >= ? AND date_local <= ?`).get(client, ws, CAL.addDays(ws, 6)).n;
    else if (m.per === 'cartons') pop = db.prepare(`SELECT COALESCE(SUM(cartons_received),0) n FROM receiving WHERE client_id = ? AND week_start = ?`).get(client, ws).n;
    else if (m.per === 'containers') pop = consignmentsOf(client, ws).filter(c => String(c.mode || '').toLowerCase() === 'sea').length;
    if (!pop) return { status: inc.length ? 'missed' : 'open', value: inc.length ? 100 : 0, unit: 'pct', target: m.max_pct, evidence: [], detail: { incidents: inc.length, population: 0, note: inc.length ? 'incidents recorded, population unknown' : 'nothing to measure yet' } };
    const pct = Math.round(q / pop * 10000) / 100; const weekEnd = CAL.instant(CAL.addDays(ws, 27), '23:59', 'syd'); const open = NOW() < new Date(weekEnd) && pct <= m.max_pct;
    return { status: open ? 'open' : (pct <= m.max_pct ? 'met' : 'missed'), value: pct, unit: 'pct_of', target: m.max_pct, due_at: weekEnd, closed_at: open ? null : weekEnd, evidence: inc.map(i => i.event_id).filter(Boolean), detail: { incidents: inc.length, quantity: q, population: pop, per: m.per, causes: inc.slice(0, 10).map(i => i.cause) } };
  };
  M.incident_count = (client, def, ws) => {
    const m = def.measure; const inc = incidents(client, ws, m.kinds, m.attributed); const weekEnd = CAL.instant(CAL.addDays(ws, 27), '23:59', 'syd'); const open = NOW() < new Date(weekEnd) && inc.length <= m.max;
    const charge = inc.length > m.max && def.charge && def.charge.usd ? { usd: def.charge.usd * (inc.length - m.max), qty: inc.length - m.max, code: def.charge.code, text: `${inc.length} slot / address change(s) inside 24 h (${isoWeek(ws)})` } : null;
    return { status: open ? 'open' : (inc.length <= m.max ? 'met' : 'missed'), value: inc.length, unit: 'incidents', target: m.max, due_at: weekEnd, closed_at: open ? null : weekEnd, evidence: inc.map(i => i.event_id).filter(Boolean), detail: { incidents: inc.slice(0, 10).map(i => ({ ref: i.subject_id, cause: i.cause, at: i.at })) }, charge };
  };
  // Part B: paid within 30 days of the invoice date (sent invoices of the plan week)
  M.invoice_paid = (client, def, ws, inv) => {
    const base = inv.invoice_date || String(inv.created_at || '').slice(0, 10); if (!base) return null; const dl = CAL.instant(CAL.addDays(base, def.measure.days), '23:59', 'syd');
    const paid = evLast(client, 'invoice.paid', 'week', ws); const paidAt = paid && paid.payload && paid.payload.invoice_id === inv.id ? paid.event_at : null;
    if (!paidAt) return { status: NOW() <= new Date(dl) ? 'open' : 'missed', due_at: dl, unit: 'days', target: def.measure.days, value: Math.round((NOW() - new Date(base + 'T00:00:00Z')) / 86400000), evidence: [], detail: { ref: inv.ref_number, total: inv.total, status: inv.status } };
    const days = CAL.calendarDays(base, paidAt.slice(0, 10)); return { status: days <= def.measure.days ? 'met' : 'missed', value: days, unit: 'days', target: def.measure.days, due_at: dl, closed_at: paidAt, evidence: [paid.id], detail: { ref: inv.ref_number, total: inv.total } };
  };
  // Part A: air quote within 1 business day of a complete request (requests before 12:00 SZ count that day)
  M.quote_turnaround = (client, def, ws, rq) => {
    const m = def.measure; const s0 = ev(client, m.start, 'request', rq.id); if (!s0) return null; const e = ev(client, m.end, 'request', rq.id);
    const L0 = CAL.local(s0.event_at, m.zone); const [ch, cm] = m.cutoff.split(':').map(Number); const day0 = (L0.hour * 60 + L0.minute) <= (ch * 60 + cm) ? L0.day : CAL.addWorkdays(L0.day, 1, m.zone);
    const dl = CAL.instant(CAL.addWorkdays(day0, m.business_days, m.zone), '18:00', m.zone);
    if (!e) return { status: NOW() <= new Date(dl) ? 'open' : 'missed', due_at: dl, unit: 'bd', target: m.business_days, value: CAL.workdaysBetween(day0, CAL.local(NOW().toISOString(), m.zone).day, m.zone), evidence: [s0.id], detail: { ref: rq.ref, vendor: rq.vendor_raw, requested: s0.event_at } };
    const bd = CAL.workdaysBetween(day0, CAL.local(e.event_at, m.zone).day, m.zone); const ok = e.event_at <= dl;
    return { status: ok ? 'met' : 'missed', value: bd, unit: 'bd', target: m.business_days, due_at: dl, closed_at: e.event_at, evidence: [s0.id, e.id], detail: { ref: rq.ref, vendor: rq.vendor_raw, requested: s0.event_at, quoted: e.event_at } };
  };
  // Part B: a named approver and a roster are on file (client settings)
  M.named_approver = (client, def, ws) => { const cs = clientSettings(client); const ok = !!(cs.named_approver && cs.roster); return { status: ok ? 'met' : 'missed', value: ok ? 1 : 0, unit: 'on_file', target: 1, evidence: [], detail: { named_approver: cs.named_approver || null, roster: cs.roster ? 'on file' : 'missing' }, reason: ok ? undefined : (cs.named_approver ? 'no roster on file' : 'no named approver on file') }; };
  // cases — A14 exception alert ≤ 60 min (opened = detection; first escalation step 0 = the alert), A18 urgent response same day,
  // B43 SOP notice ≥ 10 bd, B49 Yennora feedback ≤ 5 bd after delivery, B54 dispute ≤ 14 d after the invoice
  const caseEsc = (id) => db.prepare('SELECT at FROM pcase_escalation WHERE case_id = ? AND step = 0').get(id);
  M.exception_alert = (client, def, ws, c) => { if (c.kind !== 'exception') return null; const dl = new Date(new Date(c.opened_at).getTime() + def.measure.minutes * 60000).toISOString(); const e0 = caseEsc(c.id); const ev = evLast(client, 'case.escalated', 'case', c.id);
    if (!e0) return { status: NOW() <= new Date(dl) ? 'open' : 'missed', due_at: dl, unit: 'min', target: def.measure.minutes, value: Math.round((NOW() - new Date(c.opened_at)) / 60000), evidence: [], detail: { ref: c.ref, title: c.title, note: 'alert not sent' } };
    const min = Math.round((new Date(e0.at) - new Date(c.opened_at)) / 60000); return { status: min <= def.measure.minutes ? 'met' : 'missed', value: min, unit: 'min', target: def.measure.minutes, due_at: dl, closed_at: e0.at, evidence: ev ? [ev.id] : [], detail: { ref: c.ref, title: c.title, detected: c.opened_at, alerted: e0.at } }; };
  M.support_response = (client, def, ws, c) => { if (c.kind !== 'support' || !def.measure.priorities.includes(c.priority)) return null; const dl = c.due_at; const ev = evLast(client, 'case.responded', 'case', c.id);
    if (!c.first_response_at) return { status: NOW() <= new Date(dl) ? 'open' : 'missed', due_at: dl, unit: 'responded', target: 1, value: 0, evidence: [], detail: { ref: c.ref, priority: c.priority, title: c.title } };
    const ok = c.first_response_at <= dl; return { status: ok ? 'met' : 'missed', value: ok ? 1 : 0, unit: 'responded', target: 1, due_at: dl, closed_at: c.first_response_at, evidence: ev ? [ev.id] : [], detail: { ref: c.ref, priority: c.priority, minutes: Math.round((new Date(c.first_response_at) - new Date(c.opened_at)) / 60000) }, reason: ok ? undefined : 'responded after the same-day cut-off' }; };
  M.sop_notice = (client, def, ws, c) => { if (c.kind !== 'sop') return null; const eff = c.meta && c.meta.effective_date ? String(c.meta.effective_date).slice(0, 10) : null; if (!eff) return { status: 'unmeasured', evidence: [], detail: { ref: c.ref, note: 'no effective date on the notice' } };
    const bd = CAL.workdaysBetween(CAL.local(c.opened_at, def.measure.zone).day, eff, def.measure.zone); const ok = bd >= def.measure.business_days; return { status: ok ? 'met' : 'missed', value: bd, unit: 'bd_notice', target: def.measure.business_days, closed_at: c.opened_at, evidence: [], detail: { ref: c.ref, effective: eff }, reason: ok ? undefined : `${bd} business days' notice (needs ${def.measure.business_days})` }; };
  M.feedback_window = (client, def, ws, c) => { const d = ev(client, 'consignment.fc_receipt', 'consignment', c.uid); if (!d) return null; const dl = CAL.instant(CAL.addWorkdays(CAL.local(d.event_at, def.measure.zone).day, def.measure.business_days, def.measure.zone), '17:00', def.measure.zone);
    const fb = db.prepare(`SELECT * FROM pcase WHERE client_id = ? AND kind = 'feedback' AND subject_type = 'consignment' AND subject_id = ? ORDER BY opened_at LIMIT 1`).get(client, c.uid);
    if (!fb) return { status: NOW() <= new Date(dl) ? 'open' : 'met', due_at: dl, unit: 'bd', target: def.measure.business_days, value: null, evidence: [d.id], detail: { note: NOW() <= new Date(dl) ? 'window open' : 'no discrepancy raised in the window — nothing to charge' } };
    const ok = fb.opened_at <= dl; const bd = CAL.workdaysBetween(CAL.local(d.event_at, def.measure.zone).day, CAL.local(fb.opened_at, def.measure.zone).day, def.measure.zone);
    const charge = !ok && def.charge && def.charge.usd ? { usd: def.charge.usd, qty: 1, code: def.charge.code, text: `Discrepancy feedback on ${c.uid} ${bd} bd after delivery` } : null;
    return { status: ok ? 'met' : 'missed', value: bd, unit: 'bd', target: def.measure.business_days, due_at: dl, closed_at: fb.opened_at, evidence: [d.id], detail: { case: fb.ref, delivered: d.event_at, raised: fb.opened_at }, charge }; };
  M.dispute_window = (client, def, ws, c) => { if (c.kind !== 'dispute') return null; const inv = c.meta && c.meta.invoice_date ? String(c.meta.invoice_date).slice(0, 10) : null; if (!inv) return { status: 'unmeasured', evidence: [], detail: { ref: c.ref, note: 'no invoice date on the dispute' } };
    const days = CAL.calendarDays(inv, c.opened_at.slice(0, 10)); const ok = days <= def.measure.days; return { status: ok ? 'met' : 'missed', value: days, unit: 'days', target: def.measure.days, closed_at: c.opened_at, evidence: [], detail: { ref: c.ref, invoice_date: inv }, reason: ok ? undefined : `raised ${days} days after the invoice — deemed accepted` }; };
  // A11: on every Sydney business day of the week with a lodgement, the FTA report went out (customs.fta_report event for that day)
  M.fta_report_days = (client, def, ws) => {
    const days = []; for (let i = 0; i < 7; i++) days.push(CAL.addDays(ws, i)); const need = [], got = [];
    for (const d of days) { if (!CAL.isWorkday(d, 'syd')) continue; const from = CAL.instant(d, '00:00', 'syd'), to = CAL.instant(CAL.addDays(d, 1), '00:00', 'syd');
      const n = db.prepare(`SELECT COUNT(*) n FROM event WHERE client_id = ? AND kind = 'consignment.customs_lodged' AND event_at >= ? AND event_at < ?`).get(client, from, to).n; if (!n) continue; need.push(d);
      if (db.prepare(`SELECT 1 FROM event WHERE client_id = ? AND kind = 'customs.fta_report' AND subject_id = ?`).get(client, d)) got.push(d); }
    if (!need.length) return { status: NOW() < new Date(CAL.instant(CAL.addDays(ws, 7), '12:00', 'syd')) ? 'open' : 'excluded', detail: { note: 'no lodgements this week' } };
    const lastDue = CAL.instant(CAL.addDays(need[need.length - 1], 1), '12:00', 'syd'); const pct = Math.round(got.length / need.length * 100);
    if (NOW() < new Date(lastDue) && got.length < need.length) return { status: 'open', value: pct, unit: '%', target: def.measure.target_pct || 100, due_at: lastDue, detail: { needed: need.length, sent: got.length } };
    return { status: pct >= (def.measure.target_pct || 100) ? 'met' : 'missed', value: pct, unit: '%', target: def.measure.target_pct || 100, closed_at: lastDue, detail: { needed: need.length, sent: got.length, missing: need.filter(d => !got.includes(d)) } };
  };
  // A12: Mobiledock compliance — delivered on the day the dock booked (date-level until an arrival time reaches us from Mobiledock)
  M.dock_slot_day = (client, def, ws, c) => {
    const b = db.prepare(`SELECT * FROM dock_booking WHERE client_id = ? AND consignment_uid = ? AND status IN ('approved','delivered') AND booked_for IS NOT NULL ORDER BY id DESC LIMIT 1`).get(client, c.uid); if (!b) return null;
    const fc = evLast(client, 'consignment.fc_receipt', 'consignment', c.uid); const bookedDay = CAL.local(b.booked_for, 'syd').day;
    if (!fc) return { status: NOW() < new Date(CAL.instant(CAL.addDays(bookedDay, 2), '00:00', 'syd')) ? 'open' : 'missed', target: 100, unit: 'day', due_at: b.booked_for, detail: { booked: b.booked_for, ref: b.booking_ref, note: fc ? undefined : 'not delivered on the booked day' } };
    const day = String(fc.event_at).slice(0, 10); const same = day === bookedDay || CAL.local(fc.event_at, 'syd').day === bookedDay;
    return { status: same ? 'met' : 'missed', value: same ? 0 : CAL.calendarDays(bookedDay, CAL.local(fc.event_at, 'syd').day), unit: 'day', target: 0, closed_at: fc.event_at, evidence: [fc.id], detail: { booked: b.booked_for, delivered: fc.event_at, ref: b.booking_ref } };
  };
  // Part B: the monthly scorecard signed off within 10 business days of issue — deemed accepted after that (B55); one obs per period, keyed to the month's last plan week
  M.scorecard_signoff = (client, def, period) => {
    const m = db.prepare('SELECT status, issued_at, due_at, signed_at FROM commitment_month WHERE client_id = ? AND period = ?').get(client, period); if (!m || !m.issued_at) return null;
    const bd = def.measure.business_days || 10; const dl = m.due_at || CAL.instant(CAL.addWorkdays(CAL.local(m.issued_at, 'syd').day, bd, 'syd'), '17:00', 'syd'); const e = evLast(client, m.status === 'deemed' ? 'scorecard.deemed' : 'scorecard.signed', 'month', period); const iss = evLast(client, 'scorecard.issued', 'month', period);
    if (m.status === 'issued') return { status: NOW() <= new Date(dl) ? 'open' : 'missed', due_at: dl, target: bd, unit: 'bd', evidence: iss ? [iss.id] : [], detail: { issued_at: m.issued_at, note: 'awaiting sign-off' } };
    const took = m.signed_at ? CAL.workdaysBetween(CAL.local(m.issued_at, 'syd').day, CAL.local(m.signed_at, 'syd').day, 'syd') : null;
    return { status: m.status === 'deemed' ? 'missed' : (took <= bd ? 'met' : 'missed'), value: took, unit: 'bd', target: bd, due_at: dl, closed_at: m.signed_at, evidence: [iss && iss.id, e && e.id].filter(Boolean), detail: { status: m.status, note: m.status === 'deemed' ? 'deemed accepted — no sign-off' : 'signed' } };
  };
  // Part B: held stock decided within 3 business days of detection
  M.overage_decision = (client, def, ws, o) => {
    const dl = CAL.instant(CAL.addWorkdays(CAL.local(o.detected_at, 'syd').day, def.measure.max_business_days, 'syd'), '17:00', 'syd');
    if (!o.decided_at || o.state === 'open') return { status: NOW() <= new Date(dl) ? 'open' : 'missed', due_at: dl, target: def.measure.max_business_days, unit: 'bd', evidence: [], detail: { po: o.po, sku: o.sku, over: o.over } };
    const bd = CAL.workdaysBetween(CAL.local(o.detected_at, 'syd').day, CAL.local(o.decided_at, 'syd').day, 'syd'); const e = evLast(client, 'overage.' + o.state, 'overage', o.id);
    return { status: bd <= def.measure.max_business_days ? 'met' : 'missed', value: bd, unit: 'bd', target: def.measure.max_business_days, due_at: dl, closed_at: o.decided_at, evidence: e ? [e.id] : [], detail: { po: o.po, sku: o.sku, over: o.over, how: o.decided_how } };
  };
  // Part B: collection within 7 days of the supplier being told (storage from the Saturday of the handover week is the invoice's business)
  M.rtv_collection = (client, def, ws, b) => {
    const from = b.told_at || b.packed_at; if (!from) return { status: 'open', evidence: [], detail: { ref: b.ref, note: 'not yet packed / told' }, target: def.measure.max_days, unit: 'days' };
    const dl = new Date(new Date(from).getTime() + def.measure.max_days * 86400000).toISOString();
    if (!b.collected_at) return { status: NOW() <= new Date(dl) ? 'open' : 'missed', due_at: dl, target: def.measure.max_days, unit: 'days', evidence: [], detail: { ref: b.ref, told_at: from } };
    const days = Math.round((new Date(b.collected_at) - new Date(from)) / 86400000 * 10) / 10; const e = evLast(client, 'rtv.collected', 'batch', b.id);
    return { status: days <= def.measure.max_days ? 'met' : 'missed', value: days, unit: 'days', target: def.measure.max_days, due_at: dl, closed_at: b.collected_at, evidence: e ? [e.id] : [], detail: { ref: b.ref, told_at: from, collected_at: b.collected_at } };
  };

  // ═══ evaluation ═══
  function evaluateWeek(client, ws) {
    const D = defsFor(client); if (!D.version) return { week: ws, evaluated: 0 };
    const V = D.version; let n = 0; const breaches = new Map();   // Part B key → reason text (for lapse inheritance)
    const said = (o) => { if (o.reason) return o.reason; if (o.detail && o.detail.note) return o.detail.note; const v = o.value, t = o.target; switch (o.unit) {
      case 'hours_late': return v >= 48 ? `${Math.round(v / 24)} days late` : `${Math.round(v)} h late`; case 'pct': return `${v}% against ${t}%`; case 'pct_pos': return `${v}% of POs changed (limit ${t}%)`; case 'pos': return `${v} POs added (limit ${t})`;
      case 'approved': return 'auto-chosen, not approved in time'; case 'stamped': return v ? 'recorded late' : 'not recorded'; case 'on_time': return v ? 'on time' : 'after the confirmed handover'; case 'pct_of': return `${v}% (limit ${t}%)`; case 'incidents': return `${v} (limit ${t})`; case 'on_file': return v ? 'on file' : 'not on file'; case 'min': return `${v} min (limit ${t})`; case 'responded': return v ? 'responded in time' : 'no response by the cut-off'; case 'bd_notice': return `${v} bd notice (needs ${t})`; case 'bd': return `${v} business days (limit ${t})`; case 'days': case 'calendar_days': return `${v} days (limit ${t})`; case 'day': return `Day ${v} (limit Day ${t})`; default: return v != null ? `${v}${o.unit ? ' ' + o.unit : ''}` : 'missed'; } };
    const run = (def, subjectType, subjectId, fn) => { try { const o = fn(); if (!o) return; obs(client, V, def, subjectType, subjectId, ws, o); n++; if (def.part === 'B' && o.status === 'missed') breaches.set(def.key, `${def.key} ${def.label} — ${said(o)}`); } catch (e) { L.warn(`[commitments] ${def.key} ${subjectType}:${subjectId}: ${e.message}`); } };
    const cons = consignmentsOf(client, ws); const pos = [...new Set(planRows(client, ws).map(r => str(r.po_number)).filter(Boolean))];
    const ovgs = db.prepare(`SELECT * FROM overage WHERE client_id = ? AND week_start = ?`).all(client, ws);
    const batches = (() => { try { return db.prepare(`SELECT * FROM rtv_batch WHERE client_id = ? AND week_start = ?`).all(client, ws); } catch (_) { return []; } })();
    const invoices = db.prepare(`SELECT id, ref_number, type, total, status, invoice_date, due_date, created_at FROM fin_invoices WHERE client_id = ? AND week_start = ? AND status IN ('sent','paid','overdue')`).all(client, ws);
    const requests = (() => { try { return db.prepare(`SELECT id, ref, vendor_raw, state, created_at FROM air_quote WHERE client_id = ? AND week_start = ?`).all(client, ws); } catch (_) { return []; } })();
    const casesOf = (() => { try { return db.prepare(`SELECT * FROM pcase WHERE client_id = ? AND week_start = ?`).all(client, ws).map(c => { try { c.meta = c.meta ? JSON.parse(c.meta) : {}; } catch (_) { c.meta = {}; } return c; }); } catch (_) { return []; } })();
    // Part B first (roots), then Part A with inheritance
    for (const pass of ['B', 'A']) for (const def of D.defs.filter(d => d.part === pass)) {
      if (!def.measure) {   // unmeasured: one placeholder per week so the gap shows on the page
        obs(client, V, def, 'week', ws, ws, { status: 'unmeasured', evidence: [], detail: { note: def.capture_note || 'no capture point yet' } }); n++; continue;
      }
      const lapse = def.part === 'A' ? (def.lapses_on || []).map(k => breaches.has(k) ? { by: k, reason: breaches.get(k) } : null).find(Boolean) : null;
      const wrap = (fn) => () => { const o = fn(); if (!o) return o; if (lapse && (o.status === 'missed' || o.status === 'open' || o.status === 'met')) { o.lapse_by = lapse.by; o.lapse_reason = lapse.reason; if (o.status === 'missed') o.status = 'lapsed'; } return o; };
      const m = M[def.measure.kind]; if (!m) { L.warn('[commitments] no measurer ' + def.measure.kind); continue; }
      switch (def.subject) {
        case 'week': run(def, 'week', ws, wrap(() => m(client, def, ws))); break;
        case 'consignment': for (const c of cons) run(def, 'consignment', c.uid, wrap(() => m(client, def, ws, c))); break;
        case 'po': for (const po of pos) run(def, 'po', po, wrap(() => m(client, def, ws, po))); break;
        case 'overage': for (const o of ovgs) run(def, 'overage', o.id, wrap(() => m(client, def, ws, o))); break;
        case 'batch': for (const b of batches) run(def, 'batch', b.id, wrap(() => m(client, def, ws, b))); break;
        case 'invoice': for (const inv of invoices) run(def, 'invoice', inv.id, wrap(() => m(client, def, ws, inv))); break;
        case 'request': for (const rq of requests) run(def, 'request', rq.id, wrap(() => m(client, def, ws, rq))); break;
        case 'case': for (const cs of casesOf) run(def, 'case', cs.id, wrap(() => m(client, def, ws, cs))); break;
        default: break;
      }
    }
    return { week: ws, evaluated: n, breaches: [...breaches.keys()] };
  }
  // definitions whose subject is the month itself (B55): one obs per period, keyed to the month's last plan week
  function monthSubjects(client, period) {
    const D = defsFor(client); if (!D.version) return; const last = db.prepare('SELECT MAX(week_start) w FROM commitment_obs WHERE client_id = ? AND period = ?').get(client, period); const ws = last && last.w; if (!ws) return;
    for (const def of D.defs.filter(d => d.subject === 'month' && d.measure)) { const m = M[def.measure.kind]; if (!m) continue; try { const o = m(client, def, period); if (o) obs(client, D.version, def, 'month', period, ws, o); } catch (e) { L.warn('[commitments] month ' + def.key + ': ' + e.message); } }
  }
  function evaluate(client, opts) {
    const o = opts || {}; ASOF = o.as_of ? String(o.as_of) : null; try { return evaluateInner(client, o); } finally { ASOF = null; }
  }
  function evaluateInner(client, o) {
    const today = CAL.ymd(NOW()); const from = o.from || CAL.addDays(mondayOf(today), -7 * 8), to = o.to || CAL.addDays(mondayOf(today), 7 * 5);
    const weeks = weeksWithPlan(client, from, to); const out = []; for (const ws of weeks) out.push(evaluateWeek(client, ws));
    for (const p of new Set(weeks.map(periodOf))) { monthSubjects(client, p); rollMonth(client, p); }
    return { client, from, to, weeks: out };
  }

  // ═══ monthly scorecard ═══
  function creditBase(client, period) {
    // "month's set price, hub to door" = the set-price container / LCL lines on the month's SEA invoices (plan weeks in the month).
    // Until the new rate card is loaded, the carrier container lines stand in; the basis is named in the response.
    const invs = db.prepare(`SELECT id, ref_number, week_start, subtotal FROM fin_invoices WHERE client_id = ? AND type = 'SEA' AND substr(week_start, 1, 7) = ? AND status IN ('draft','sent','paid','overdue')`).all(client, period);
    let base = 0, basis = 'sea_set_price'; let lines = 0;
    for (const inv of invs) {
      const rows = db.prepare(`SELECT description, total FROM fin_invoice_lines WHERE invoice_id = ?`).all(inv.id);
      const sp = rows.filter(r => /set price/i.test(r.description || '')); const use = sp.length ? sp : rows.filter(r => /^Container\b/i.test(r.description || ''));
      if (!sp.length && use.length) basis = 'container_lines';
      for (const r of use) { base += num(r.total) || 0; lines++; }
    }
    return { usd: Math.round(base * 100) / 100, basis, invoices: invs.length, lines };
  }
  function rollMonth(client, period) {
    const D = defsFor(client); if (!D.version) return null; const S = D.settings || {};
    // a signed or deemed month is closed: what was signed is what stands (the credit note was cut from it)
    const prior = db.prepare('SELECT status, data FROM commitment_month WHERE client_id = ? AND period = ?').get(client, period);
    if (prior && (prior.status === 'signed' || prior.status === 'deemed')) return { ...JSON.parse(prior.data), status: prior.status };
    const keep = (() => { try { const d = prior ? JSON.parse(prior.data) : {}; return d.credit_note ? { credit_note: d.credit_note } : {}; } catch (_) { return {}; } })();
    const rows = db.prepare(`SELECT * FROM commitment_obs WHERE client_id = ? AND version = ? AND period = ?`).all(client, D.version, period);
    const by = new Map(); for (const r of rows) { if (!by.has(r.def_key)) by.set(r.def_key, []); by.get(r.def_key).push(r); }
    const base = creditBase(client, period); const items = []; let credits = 0, missedA = 0; const charges = [];
    for (const def of D.defs) {
      const list = by.get(def.key) || []; const c = { n: list.length, met: 0, missed: 0, lapsed: 0, excluded: 0, open: 0, unmeasured: 0 };
      for (const r of list) c[r.status] = (c[r.status] || 0) + 1;
      const measured = c.met + c.missed; const pct = measured ? Math.round(c.met / measured * 1000) / 10 : null;
      const target = def.measure && def.measure.target_pct != null ? def.measure.target_pct : (def.measure && def.measure.target_pct_weeks != null ? def.measure.target_pct_weeks : 100);
      let result = 'unmeasured'; if (c.open && !measured) result = 'open'; else if (measured) result = pct >= target ? 'met' : 'missed';
      const eligible = list.some(r => r.credit_eligible) && def.part === 'A' && def.credit;
      const credit = def.part === 'A' && result === 'missed' && eligible ? (S.credit_pct_per_kpi || 3) : 0; if (credit) { credits += credit; missedA++; }
      for (const r of list) if (r.charge) { try { const ch = JSON.parse(r.charge); if (ch && (ch.usd || ch.qty)) charges.push({ def: def.key, subject: r.subject_id, week_start: r.week_start, ...ch, credit_eligible: !!r.credit_eligible }); } catch (_) {} }
      items.push({ key: def.key, part: def.part, n: def.n, label: def.label, obligor: def.obligor, capture: def.capture, counts: c, pct, target, result, credit_pct: credit, lapsed_by: [...new Set(list.map(r => r.lapse_by).filter(Boolean))] });
    }
    const cap = S.credit_cap_pct || 15; const creditPct = Math.min(cap, credits);
    const data = { period, version: D.version, base, credit_pct: creditPct, credit_usd: Math.round(base.usd * creditPct) / 100, kpis_missed: missedA, cap_pct: cap,
      charges, charges_usd: Math.round(charges.reduce((a, c) => a + (num(c.usd) || 0), 0) * 100) / 100, items, level: level(client), computed_at: now(), ...keep };
    db.prepare(`INSERT INTO commitment_month (client_id, period, version, status, data, computed_at) VALUES (?,?,?,'draft',?,?) ON CONFLICT(client_id, period) DO UPDATE SET version = excluded.version, data = excluded.data, computed_at = excluded.computed_at`).run(client, period, D.version, JSON.stringify(data), now());
    return data;
  }
  const month = (client, period) => { const r = db.prepare('SELECT * FROM commitment_month WHERE client_id = ? AND period = ?').get(client, period); return r ? { ...JSON.parse(r.data), status: r.status, issued_at: r.issued_at, due_at: r.due_at || null, signed_at: r.signed_at, signed_by: r.signed_by || null } : null; };

  // ═══ clocks (what the page shows) ═══
  function clocks(client, ws, opts) {
    const D = defsFor(client); const internal = !!(opts && opts.internal);
    const rows = db.prepare(`SELECT * FROM commitment_obs WHERE client_id = ? AND version = ? AND week_start = ? ORDER BY part, def_key, subject_type, subject_id`).all(client, D.version || 0, ws);
    const defByKey = new Map(D.defs.map(d => [d.key, d])); const items = rows.map(r => {
      const d = defByKey.get(r.def_key) || {}; const o = { id: r.id, key: r.def_key, part: r.part, n: d.n, label: d.label, obligor: r.obligor, subject_type: r.subject_type, subject_id: r.subject_id, status: r.status, value: r.value, unit: r.unit, target: r.target, due_at: r.due_at, closed_at: r.closed_at, lapse_by: r.lapse_by, lapse_reason: r.lapse_reason, credit_eligible: !!r.credit_eligible, capture: d.capture, evidence: JSON.parse(r.evidence || '[]'), detail: r.detail ? JSON.parse(r.detail) : null };
      if (internal && r.charge) o.charge = JSON.parse(r.charge); return o; });
    const open = items.filter(i => i.status === 'open'); const breached = items.filter(i => i.status === 'missed'); const lapsed = items.filter(i => i.status === 'lapsed');
    const soon = open.filter(i => i.due_at && (new Date(i.due_at) - Date.now()) < 48 * 3600000).sort((a, b) => (a.due_at || '').localeCompare(b.due_at || ''));
    const impl = implementation(client, D.settings, ws, null);
    return { week_start: ws, iso: isoWeek(ws), version: D.version, implementation: impl, counts: { open: open.length, at_risk: soon.length, breached: breached.length, lapsed: lapsed.length, met: items.filter(i => i.status === 'met').length, unmeasured: items.filter(i => i.status === 'unmeasured').length }, at_risk: soon, breached, lapsed, items };
  }

  // ═══ routes ═══
  function mount(app) {
    const who = (req) => { try { const t = (req.auth && req.auth.orgId && typeof deps.tenancyResolve === 'function') ? deps.tenancyResolve(req.auth.orgId, req.auth.orgRole) : null; return { internal: !t || t.org_type === 'internal', partner: !!(t && t.org_type === 'partner'), admin: !t || (t.org_type === 'internal' && (req.auth.orgRole === 'org:admin' || req.auth.orgRole === 'admin')) }; } catch (_) { return { internal: true, admin: true }; } };
    const on = (req, res) => { const c = curClient(); if (level(c) < 1 && !who(req).internal) { res.status(404).json({ error: 'off' }); return null; } return c; };
    app.get('/commitments/defs', authenticateRequest, (req, res) => { const c = curClient(); const D = defsFor(c); const w = who(req); res.json({ client: c, version: D.version, label: D.label, settings: D.settings, client_settings: clientSettings(c), level: level(c), defs: D.defs.map(d => w.internal ? d : { ...d, charge: undefined, credit: undefined }) }); });
    app.get('/commitments/clocks', authenticateRequest, (req, res) => { const c = on(req, res); if (!c) return; const ws = mondayOf(str(req.query.week) || CAL.ymd(new Date())); res.json(clocks(c, ws, who(req))); });
    app.get('/commitments/scorecard', authenticateRequest, (req, res) => { const c = on(req, res); if (!c) return; const p = str(req.query.month) || CAL.ymd(new Date()).slice(0, 7); const m = month(c, p) || rollMonth(c, p); const w = who(req);
      if (!m) return res.status(404).json({ error: 'no_definitions' }); if (!w.internal) { delete m.base; delete m.credit_usd; delete m.charges; delete m.charges_usd; } res.json(m); });
    app.post('/commitments/run', authenticateRequest, requireRole(['admin']), requireInternalOrg, writeOpLimiter, (req, res) => { try { const b = req.body || {}; const c = str(b.client).toUpperCase() || curClient(); res.json(evaluate(c, { from: b.from, to: b.to, as_of: b.as_of })); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
    app.get('/commitments/settings', authenticateRequest, requireRole(['admin']), requireInternalOrg, (req, res) => res.json({ client: curClient(), ...clientSettings(curClient()), level: level(curClient()) }));
    app.put('/commitments/settings', authenticateRequest, requireRole(['admin']), requireInternalOrg, writeOpLimiter, (req, res) => { const b = req.body || {}; const patch = {}; if ('commencement_date' in b) { if (b.commencement_date && !/^\d{4}-\d{2}-\d{2}$/.test(String(b.commencement_date))) return res.status(400).json({ error: 'date' }); patch.commencement_date = b.commencement_date || null; }
      for (const k of ['named_approver', 'approver_email', 'roster']) if (k in b) patch[k] = b[k] ? String(b[k]).slice(0, 600) : null; res.json(setClientSettings(curClient(), patch)); });
    app.get('/commitments/obs/:id', authenticateRequest, (req, res) => { const c = on(req, res); if (!c) return; const r = db.prepare('SELECT * FROM commitment_obs WHERE id = ? AND client_id = ?').get(req.params.id, c); if (!r) return res.status(404).json({ error: 'not_found' });
      const ids = JSON.parse(r.evidence || '[]'); const events = ids.length ? db.prepare(`SELECT * FROM event WHERE id IN (${ids.map(() => '?').join(',')}) ORDER BY event_at`).all(...ids) : []; for (const e of events) { try { e.payload = e.payload ? JSON.parse(e.payload) : null; } catch (_) {} }
      const w = who(req); res.json({ ...r, evidence: ids, detail: r.detail ? JSON.parse(r.detail) : null, charge: w.internal && r.charge ? JSON.parse(r.charge) : undefined, events }); });
  }
  // nightly: 01:00 Sydney, every client with a definition set
  function nightly() {
    try { const h = CAL.local(now(), 'syd').hour; const day = CAL.local(now(), 'syd').day; if (h !== 1 || nightly.last === day) return; nightly.last = day;
      for (const r of db.prepare('SELECT DISTINCT client_id FROM commitment_version').all()) { try { evaluate(r.client_id); } catch (e) { L.warn('[commitments] nightly ' + r.client_id + ': ' + e.message); } } } catch (_) {}
  }
  seedFromFiles();
  if (process.env.COMMITMENTS_TIMER !== 'off') setInterval(nightly, 10 * 60 * 1000).unref();
  return { mount, evaluate, evaluateWeek, rollMonth, month, clocks, defsFor, clientSettings, setClientSettings, CAL, _measurers: M };
};
