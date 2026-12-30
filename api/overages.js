/* ── VelOzity Pinpoint — Overages v1 (drop 1: the decision loop) ──
   Units a supplier delivered above the plan plus the client's tolerance, by PO × SKU, as the UID
   upload reports them (the same rule as the discrepancy report: over = applied − planned − tolerance).
   The client accepts them into the week or rejects them for return to the supplier.

   Behind the client rule `overages` (0 off · 1 internal · 2 on):
     · detection runs after every UID import, when the page is opened, and hourly — nothing is typed
     · one row per client × week × PO × SKU; state open | accepted | rejected; who, when, how
       (user | pulse | default | go)
     · decide by Friday 10:00 Sydney of the week, whenever the line was reported. At the deadline every
       open line is accepted by default and the buttons close; a line reported later closes at once.
     · mail at 06:00 Sydney Tue–Fri from Pulse's mailbox, only when something new was reported
       since the last mail; grouped by supplier with brand and department; one button → #overages.
       Recipients: Mail → "Overages · decide" (to) and "Overages · copy" (cc, VelOzity's inbox by default).
     · Email from the page: the same card(s), to the same people plus anyone typed, logged on the lines
     · Pulse: a verdict on every line (deterministic, from the supplier's five-week record and the
       value); "accept Pulse's recommendation" applies them all, each line still undoable until Friday
     · Go: a card per supplier batch for the client (Accept all / Reject all); the VelOzity admin card
       re-sends the mail
   Never on this page: cost rates, margins, the RTV invoice — those are drops 2 and 3, VelOzity only. */
'use strict';

module.exports = function overages(deps) {
  const SPINE = deps.spine || null;
  const { db, RULE, BI, overDelivery, toleranceFor, pulseFrom, recordOutbound, sendViaResend, parseEmailList, authenticateRequest, requireRole, requireInternalOrg, tenancyResolve, writeOpLimiter, log } = deps; const L = log || console;
  const crypto = require('crypto');
  const str = (v) => String(v == null ? '' : v).trim(); const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n : null; };
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const now = () => new Date().toISOString(); const id = (p) => p + '_' + crypto.randomBytes(8).toString('hex');
  const sydDay = (t) => new Intl.DateTimeFormat('en-CA', { timeZone: 'Australia/Sydney', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date(t == null ? Date.now() : t));
  const sydHour = (t) => Number(new Intl.DateTimeFormat('en-GB', { timeZone: 'Australia/Sydney', hour: '2-digit', hour12: false }).format(new Date(t == null ? Date.now() : t))) % 24;
  const sydMin = (t) => Number(new Intl.DateTimeFormat('en-GB', { timeZone: 'Australia/Sydney', minute: '2-digit' }).format(new Date(t == null ? Date.now() : t)));
  const sydNowStr = (t) => `${sydDay(t)}T${String(sydHour(t)).padStart(2, '0')}:${String(sydMin(t)).padStart(2, '0')}`;   // Sydney wall clock, sortable
  const sydDow = (t) => new Date(sydDay(t) + 'T00:00:00Z').getUTCDay();   // 0 Sun … 6 Sat
  const addDays = (ymd, n) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
  const mondayOf = (ymd) => { const d = new Date(ymd + 'T00:00:00Z'); const wd = (d.getUTCDay() + 6) % 7; d.setUTCDate(d.getUTCDate() - wd); return d.toISOString().slice(0, 10); };
  const isoWeek = (ymd) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + 4 - ((d.getUTCDay() + 6) % 7 + 1)); const y = new Date(Date.UTC(d.getUTCFullYear(), 0, 1)); return 'W' + String(Math.ceil(((d - y) / 86400000 + 1) / 7)).padStart(2, '0'); };
  const fmtD = (ymd) => { if (!/^\d{4}-\d{2}-\d{2}/.test(String(ymd || ''))) return '—'; const d = new Date(String(ymd).slice(0, 10) + 'T00:00:00Z'); return d.toLocaleDateString('en-AU', { weekday: 'short', day: 'numeric', month: 'short', timeZone: 'UTC' }).replace(',', ''); };
  const money = (v) => 'USD ' + Number(v || 0).toLocaleString('en-US', { maximumFractionDigits: 0 });
  const r2 = (v) => Math.round(Number(v || 0) * 100) / 100;
  const J = (s, f) => { try { const v = JSON.parse(s); return v == null ? f : v; } catch (_) { return f; } };
  const hasCol = (t, c) => { try { return db.prepare(`PRAGMA table_info(${t})`).all().some(x => x.name === c); } catch (_) { return false; } };

  db.exec(`
    CREATE TABLE IF NOT EXISTS overage (
      id TEXT PRIMARY KEY, client_id TEXT NOT NULL, week_start TEXT NOT NULL,
      po TEXT NOT NULL, sku TEXT NOT NULL,
      supplier TEXT, brand TEXT, dept_code TEXT, product TEXT, supplier_email TEXT,
      planned INTEGER NOT NULL DEFAULT 0, applied INTEGER NOT NULL DEFAULT 0, tolerance INTEGER NOT NULL DEFAULT 0,
      over INTEGER NOT NULL DEFAULT 0, unit_cost REAL, value REAL,
      state TEXT NOT NULL DEFAULT 'open',      -- open | accepted | rejected
      decide_by TEXT NOT NULL,                 -- Sydney wall clock, YYYY-MM-DDTHH:MM
      decided_by TEXT, decided_at TEXT, decided_how TEXT, decided_note TEXT,
      detected_at TEXT NOT NULL, mailed_at TEXT, updated_at TEXT,
      UNIQUE (client_id, week_start, po, sku)
    );
    CREATE INDEX IF NOT EXISTS idx_overage ON overage(client_id, week_start, state);
    CREATE TABLE IF NOT EXISTS overage_mail (
      id TEXT PRIMARY KEY, client_id TEXT NOT NULL, kind TEXT NOT NULL,   -- morning | page | reminder
      to_json TEXT, cc_json TEXT, subject TEXT, line_ids TEXT, sent_by TEXT, sent_at TEXT NOT NULL
    );
  `);

  // ── rules and config ──
  const rule = (client, k, dflt) => { try { const v = RULE(client)[k]; return v == null ? dflt : Number(v); } catch (_) { return dflt; } };
  const level = (client) => rule(client, 'overages', 0);
  const tolerance = (client) => { try { const t = toleranceFor(client); return Number.isFinite(Number(t)) ? Number(t) : 5; } catch (_) { return 5; } };
  const CLOSE_DOW = 5, CLOSE_HOUR = 10;   // Friday 10:00 Sydney
  let RTV = null; const setReturns = (m) => { RTV = m; };   // drop 2: the rejects' return batches

  // The week's Friday 10:00 Sydney closes every line of that week — however late it was reported.
  // A line first seen after that is accepted by default at once and shown for information.
  function decideByFor(ws) { return addDays(ws, 4) + 'T10:00'; }
  // Dec 2026: earlier builds rolled late lines to the next Friday; re-stamp them once.
  try { for (const r of db.prepare(`SELECT id, week_start, decide_by FROM overage`).all()) { const want = decideByFor(r.week_start); if (r.decide_by !== want) db.prepare('UPDATE overage SET decide_by = ? WHERE id = ?').run(want, r.id); } } catch (_) {}
  const isClosed = (row) => sydNowStr() >= row.decide_by;

  // ── the week's plan lines against applied units: the discrepancy report's rule, with the
  //    plan's brand, department, description and supplier contact carried along ──
  function planFor(client, ws) {
    const plClient = hasCol('plans', 'client_id');
    const rows = db.prepare(`SELECT data FROM plans WHERE week_start = ? ${plClient ? 'AND (client_id = ? OR client_id IS NULL)' : ''}`).all(...(plClient ? [ws, client] : [ws]));
    const out = []; for (const r of rows) for (const x of J(r.data, [])) out.push(x); return out;
  }
  function appliedFor(client, ws) {
    const recClient = hasCol('records', 'client_id'); const m = new Map();
    // applied = the client's stock plus what was pulled for return (records_applied), so a rejected line keeps its count once the UIDs are pulled
    for (const r of db.prepare(`SELECT po_number, sku_code, COUNT(*) n FROM records_applied WHERE ${recClient ? 'client_id = ? AND ' : ''}status = 'complete' AND date_local >= ? AND date_local <= ? GROUP BY po_number, sku_code`).all(...(recClient ? [client] : []), ws, addDays(ws, 6)))
      m.set(str(r.po_number) + '|||' + str(r.sku_code), r.n);
    return m;
  }
  function linesFor(client, ws) {
    const tol = tolerance(client); const plan = planFor(client, ws), applied = appliedFor(client, ws); const seen = new Set(); const lines = [];
    for (const p of plan) {
      const po = str(p.po_number), sku = str(p.sku_code); if (!po || !sku) continue; const k = po + '|||' + sku; if (seen.has(k)) continue; seen.add(k);
      const planned = Number(p.target_qty) || 0, app = applied.get(k) || 0; const over = Math.max(0, app - planned - tol); if (over <= 0) continue;
      const cost = (p.cost === null || p.cost === undefined || p.cost === '') ? null : num(p.cost);
      const desc = [str(p.item_description), str(p.item_color), str(p.item_size)].filter(Boolean).join(' · ') || str(p.style) || sku;
      lines.push({ po, sku, supplier: str(p.supplier_name) || '(not stated)', brand: str(p.brand_name) || null, dept_code: (str(p.department_code) || po.slice(0, 4)).toUpperCase(), product: desc, supplier_email: str(p.supplier_contact_email) || null,
        planned, applied: app, tolerance: tol, over, unit_cost: cost, value: cost == null ? null : r2(over * cost) });
    }
    return lines;
  }

  // Detection: upsert the week's lines. An existing row keeps its state and decide_by; a line that
  // fell back under tolerance (a correction) is removed only while still open.
  function sync(client, ws) {
    if (level(client) < 1) return { lines: 0 };
    ws = mondayOf(ws); const lines = linesFor(client, ws); const t = now(); const keep = new Set();
    const ins = db.prepare(`INSERT INTO overage (id, client_id, week_start, po, sku, supplier, brand, dept_code, product, supplier_email, planned, applied, tolerance, over, unit_cost, value, state, decide_by, detected_at, updated_at)
      VALUES (@id,@client_id,@week_start,@po,@sku,@supplier,@brand,@dept_code,@product,@supplier_email,@planned,@applied,@tolerance,@over,@unit_cost,@value,'open',@decide_by,@detected_at,@updated_at)
      ON CONFLICT(client_id, week_start, po, sku) DO UPDATE SET supplier=excluded.supplier, brand=excluded.brand, dept_code=excluded.dept_code, product=excluded.product, supplier_email=excluded.supplier_email,
        planned=excluded.planned, applied=excluded.applied, tolerance=excluded.tolerance, over=excluded.over, unit_cost=excluded.unit_cost, value=excluded.value, updated_at=excluded.updated_at`);
    const tx = db.transaction(() => {
      for (const l of lines) { keep.add(l.po + '|||' + l.sku); ins.run({ id: id('ov'), client_id: client, week_start: ws, ...l, decide_by: decideByFor(ws), detected_at: t, updated_at: t }); }
      for (const r of db.prepare(`SELECT id, po, sku FROM overage WHERE client_id = ? AND week_start = ? AND state = 'open'`).all(client, ws)) if (!keep.has(r.po + '|||' + r.sku)) db.prepare('DELETE FROM overage WHERE id = ?').run(r.id);
    });
    tx();
    return { lines: lines.length };
  }
  // after a UID import: the weeks those records touched
  function afterImport(client, dates) { try { if (level(client) < 1) return; const weeks = new Set((dates || []).map(d => mondayOf(String(d).slice(0, 10))).filter(w => /^\d{4}-\d{2}-\d{2}$/.test(w))); for (const w of weeks) sync(client, w); } catch (e) { L.warn('[overages] afterImport ' + e.message); } }

  // ── history: the five weeks before a week, grouped ──
  const WEEKS_BACK = 5;
  function history(client, ws) {
    const from = addDays(ws, -7 * WEEKS_BACK), to = addDays(ws, -1);
    const rows = db.prepare(`SELECT week_start, supplier, brand, dept_code, po, sku, over, value, state FROM overage WHERE client_id = ? AND week_start >= ? AND week_start <= ?`).all(client, from, to);
    const weeks = Array.from({ length: WEEKS_BACK }, (_, i) => addDays(ws, -7 * (WEEKS_BACK - i)));
    const mk = () => ({ units: weeks.map(() => 0), value: weeks.map(() => 0), weeks_over: 0, rejected: 0, rejected_units: 0, lines: 0 });
    const by = { supplier: {}, brand: {}, dept: {}, sku: {} }; const keyOf = { supplier: r => r.supplier, brand: r => r.brand || '(no brand)', dept: r => r.dept_code, sku: r => r.po.slice(0, 4) + '|' + r.sku };
    for (const r of rows) { const wi = weeks.indexOf(r.week_start); if (wi < 0) continue;
      for (const g of Object.keys(by)) { const k = keyOf[g](r); const h = by[g][k] || (by[g][k] = mk()); h.units[wi] += r.over; h.value[wi] += Number(r.value) || 0; h.lines++; if (r.state === 'rejected') { h.rejected++; h.rejected_units += r.over; } } }
    for (const g of Object.keys(by)) for (const h of Object.values(by[g])) h.weeks_over = h.units.filter(u => u > 0).length;
    return { weeks: weeks.map(w => ({ week_start: w, label: isoWeek(w) })), by, totals: { units: rows.reduce((a, r) => a + r.over, 0), value: r2(rows.reduce((a, r) => a + (Number(r.value) || 0), 0)), lines: rows.length, rejected: rows.filter(r => r.state === 'rejected').length, rejected_units: rows.filter(r => r.state === 'rejected').reduce((a, r) => a + r.over, 0) } };
  }
  // ── year to date: every week of the calendar year up to and including this one ──
  function ytd(client, ws) {
    const from = ws.slice(0, 4) + '-01-01';
    const rows = db.prepare(`SELECT supplier, over, value, state FROM overage WHERE client_id = ? AND week_start >= ? AND week_start <= ?`).all(client, from, ws);
    const bySup = {}; for (const r of rows) bySup[r.supplier] = (bySup[r.supplier] || 0) + (Number(r.value) || 0);
    const value = r2(rows.reduce((a, r) => a + (Number(r.value) || 0), 0)); const top = Object.entries(bySup).sort((a, b) => b[1] - a[1])[0] || null;
    return { from, to: ws, year: ws.slice(0, 4), units: rows.reduce((a, r) => a + r.over, 0), value, lines: rows.length,
      rejected: rows.filter(r => r.state === 'rejected').length, rejected_units: rows.filter(r => r.state === 'rejected').reduce((a, r) => a + r.over, 0),
      top_supplier: top && value ? { name: top[0], share: Math.round(top[1] / value * 100) } : null };
  }
  function deptMap() { const m = {}; try { for (const r of db.prepare('SELECT code, segment, name, admin FROM department_owner WHERE active = 1').all()) m[r.code] = r; } catch (_) {} return m; }

  // ── Pulse: a verdict on every line, deterministic, explained ──
  // The recommendation is written for the client and reasons from the client's side only: the supplier's pattern, the SKU's
  // history, and the fact that stock above plan was not ordered. It never weighs the cost of a return against the goods —
  // the return is the supplier's doing, and whether it is "worth it" is not Pinpoint's call to make for the client.
  // Pulse recommends the return every time; what changes is the reason. Accepting is the client's call, never Pulse's suggestion.
  function verdict(line, H) {
    const s = H.by.supplier[line.supplier] || null; const sk = H.by.sku[line.po.slice(0, 4) + '|' + line.sku] || null;
    const val = Number(line.value) || 0; const weeksOver = s ? s.weeks_over : 0; const over = Number(line.over) || 0;
    if (s && s.rejected && weeksOver >= 2) return { decision: 'reject', why: `${line.supplier} over ${weeksOver} of the last 5 weeks and returned to before${sk && sk.lines ? '; this SKU was over ' + (sk.weeks_over === 1 ? 'once' : sk.weeks_over + ' times') + ' already' : ''}. Return it — the supplier knows the plan.` };
    if (weeksOver >= 3) return { decision: 'reject', why: `${line.supplier} over ${weeksOver} of the last 5 weeks — a pattern, not a slip. A return is what changes it.` };
    if (sk && sk.weeks_over >= 2) return { decision: 'reject', why: `This SKU has been over ${sk.weeks_over} times in 5 weeks. Return it so the supplier corrects the pack.` };
    if (!s || !s.lines) return { decision: 'reject', why: `${over} units above plan from ${line.supplier} (${money(val)} of stock not ordered). Return it — a first return sets the standard early.` };
    return { decision: 'reject', why: `${line.supplier} over ${weeksOver} of 5 weeks, nothing returned yet. ${money(val)} of stock above plan — return it rather than absorb it.` };
  }
  // What a return earns VelOzity at the client's rates — VelOzity admins only, never on a client screen
  function returnEarns(client, lines) {
    const rateOf = (code) => { try { return Number(deps.rateFor ? deps.rateFor(client, code, 0) : 0) || 0; } catch (_) { return 0; } };
    const R = { unit: rateOf('rtv_handling_unit'), min: rateOf('rtv_min_supplier'), storage: rateOf('rtv_storage_carton_day'), label: rateOf('rtv_carton_label') };
    const bySup = {}; for (const l of lines) { const k = l.supplier || '(unknown)'; bySup[k] = (bySup[k] || 0) + (Number(l.over) || 0); }
    const sups = Object.entries(bySup).map(([supplier, units]) => { const handling = r2(units * R.unit); const topped = R.min > handling ? R.min : handling; return { supplier, units, handling: topped, min_applies: R.min > handling }; });
    return { rates: R, suppliers: sups, handling: r2(sups.reduce((a, x) => a + x.handling, 0)), note: R.storage > 0 ? `plus hold storage at ${money(R.storage)} per carton-day from the Saturday of the handover week until collection` : null };
  }

  // ── reading ──
  const row = (oid) => db.prepare('SELECT * FROM overage WHERE id = ?').get(oid);
  function currentWeek(client) {
    // the week with open lines, else the most recent week with any line, else this Monday
    const o = db.prepare(`SELECT week_start FROM overage WHERE client_id = ? AND state = 'open' ORDER BY week_start DESC LIMIT 1`).get(client);
    if (o) return o.week_start; const a = db.prepare(`SELECT week_start FROM overage WHERE client_id = ? ORDER BY week_start DESC LIMIT 1`).get(client); return a ? a.week_start : mondayOf(sydDay());
  }
  function shape(r, H, internal) {
    const v = verdict(r, H); const closed = isClosed(r);
    return { id: r.id, week_start: r.week_start, po: r.po, sku: r.sku, supplier: r.supplier, brand: r.brand, dept_code: r.dept_code, product: r.product,
      planned: r.planned, applied: r.applied, tolerance: r.tolerance, over: r.over, unit_cost: r.unit_cost, value: r.value,
      state: r.state, decide_by: r.decide_by, closed, decided_by: r.decided_by, decided_at: r.decided_at, decided_how: r.decided_how,
      pulse: v, detected_at: r.detected_at, mailed_at: r.mailed_at, ...(internal ? { supplier_email: r.supplier_email } : {}) };
  }
  // How far receiving has got this week, by supplier: planned units from the plan, applied from the UID data (the Week Hub's
  // numbers, grouped by the plan's supplier). The screen reads it as act-now / wait.
  function completion(client, ws) {
    let plan = []; try { const pr = db.prepare('SELECT data FROM plans WHERE week_start = ? AND client_id = ?').get(ws, client); plan = pr ? (JSON.parse(pr.data) || []) : []; } catch (_) {}
    const supOf = {}; const planned = {}; for (const p of plan) { const po = String(p.po_number || '').trim(); const sup = String(p.supplier_name || '').trim() || '(unknown)'; if (po) supOf[po] = sup; planned[sup] = (planned[sup] || 0) + (Number(p.target_qty) || 0); }
    const we = addDays(ws, 6); const applied = {}; try { for (const r of db.prepare(`SELECT po_number po, COUNT(*) n FROM records WHERE client_id = ? AND status = 'complete' AND date_local >= ? AND date_local <= ? GROUP BY po_number`).all(client, ws, we)) { const sup = supOf[String(r.po || '').trim()]; if (sup) applied[sup] = (applied[sup] || 0) + (Number(r.n) || 0); } } catch (_) {}
    let signed = false; try { for (const r of db.prepare('SELECT data FROM flow_week WHERE week_start = ? AND client_id = ?').all(ws, client)) { const d = JSON.parse(r.data) || {}; if (d.receivingComplete) signed = true; } } catch (_) {}
    const out = {}; for (const sup of Object.keys(planned)) { const pl = planned[sup], ap = applied[sup] || 0; const pct = pl ? Math.min(100, Math.round(ap / pl * 100)) : null;
      out[sup] = { planned: pl, applied: ap, pct, state: signed ? (ap >= pl ? 'complete' : 'short') : (pl && ap >= pl ? 'complete' : 'receiving') }; }
    return { receiving_signed_off: signed, by_supplier: out };
  }
  function view(client, ws, internal) {
    ws = ws ? mondayOf(ws) : currentWeek(client); const H = history(client, ws);
    try { if (RTV) RTV.sync(client); } catch (_) {}
    const rows = db.prepare(`SELECT * FROM overage WHERE client_id = ? AND week_start = ? ORDER BY supplier, po, sku`).all(client, ws);
    const rs = RTV ? RTV.stateByLine(client, ws) : {};
    const lines = rows.map(r => ({ ...shape(r, H, internal), ...(rs[r.id] ? { return_state: rs[r.id].state, return_ref: rs[r.id].ref, return_locked: rs[r.id].state !== 'rejected' } : {}) })); const open = lines.filter(l => l.state === 'open');
    const sum = (xs, k) => r2(xs.reduce((a, x) => a + (Number(x[k]) || 0), 0));
    const deadline = lines.length ? lines.map(l => l.decide_by).sort()[0] : addDays(ws, 4) + 'T10:00';
    const dm = deptMap(); const depts = {}; for (const l of lines) depts[l.dept_code] = dm[l.dept_code] ? { code: l.dept_code, name: dm[l.dept_code].name, segment: dm[l.dept_code].segment, admin: dm[l.dept_code].admin } : { code: l.dept_code, name: null, segment: null, admin: null };
    const weeks = db.prepare(`SELECT week_start, COUNT(*) n, SUM(over) units, SUM(CASE WHEN state='open' THEN 1 ELSE 0 END) open FROM overage WHERE client_id = ? GROUP BY week_start ORDER BY week_start DESC LIMIT 12`).all(client).map(w => ({ ...w, label: isoWeek(w.week_start) }));
    const out = { client, week_start: ws, label: isoWeek(ws), level: level(client), tolerance: tolerance(client), decide_by: deadline, closed: lines.length ? lines.every(l => l.closed) : sydNowStr() >= deadline, now_sydney: sydNowStr(),
      lines, departments: depts, history: H, ytd: ytd(client, ws), weeks, completion: completion(client, ws),
      stats: { open: open.length, open_units: sum(open, 'over'), open_value: sum(open, 'value'), lines: lines.length, units: sum(lines, 'over'), value: sum(lines, 'value'),
        accepted: lines.filter(l => l.state === 'accepted').length, rejected: lines.filter(l => l.state === 'rejected').length, rejected_units: sum(lines.filter(l => l.state === 'rejected'), 'over'),
        suppliers: new Set(lines.map(l => l.supplier)).size, brands: new Set(lines.map(l => l.brand || '(no brand)')).size, depts: new Set(lines.map(l => l.dept_code)).size,
        pulse: { reject: open.filter(l => l.pulse.decision === 'reject').length, accept: open.filter(l => l.pulse.decision === 'accept').length } } };
    if (internal) { const m = mailCfgOf(client); out.mail = { to: m.to, cc: m.cc, from: pulseFrom(), set: !!m.to.length }; out.earns = returnEarns(client, open.filter(l => l.pulse.decision === 'reject')); out.earns_all = returnEarns(client, open); out.last_mail = db.prepare(`SELECT kind, sent_at, to_json, subject FROM overage_mail WHERE client_id = ? ORDER BY sent_at DESC LIMIT 1`).get(client) || null; }
    return out;
  }

  // ── deciding ──
  function decide(client, ids, decision, who, how, note) {
    const d = decision === 'reject' ? 'rejected' : decision === 'accept' ? 'accepted' : decision === 'undo' ? 'open' : null; if (!d) return { error: 'decision', message: 'accept, reject or undo' };
    const t = now(); const done = [], closed = [], missing = [], locked = [];
    const tx = db.transaction(() => {
      for (const oid of ids) { const r = row(oid); if (!r || r.client_id !== client) { missing.push(oid); continue; } if (isClosed(r)) { closed.push(oid); continue; } if (r.state === 'rejected' && d !== 'rejected' && RTV && RTV.lineLocked(r)) { locked.push(oid); continue; }
        if (d === 'open') db.prepare(`UPDATE overage SET state = 'open', decided_by = NULL, decided_at = NULL, decided_how = NULL, decided_note = NULL, updated_at = ? WHERE id = ?`).run(t, oid);
        else db.prepare(`UPDATE overage SET state = ?, decided_by = ?, decided_at = ?, decided_how = ?, decided_note = ?, updated_at = ? WHERE id = ?`).run(d, who || null, t, how || 'user', str(note).slice(0, 300) || null, t, oid);
        done.push(oid); }
    });
    tx(); try { if (RTV) RTV.sync(client); } catch (e) { L.warn('[overages] rtv sync ' + e.message); }
    try { if (SPINE) for (const oid of done) { const r = row(oid); SPINE.emit(`overage.${d === 'open' ? 'reopened' : d}`, { type: 'overage', id: oid, week: r && r.week_start || null }, { client, source: how === 'pulse' ? 'pulse' : (how === 'go' ? 'client' : (how === 'client' ? 'client' : 'person')), actor: who || how || null, payload: { po: r && r.po, sku: r && r.sku, supplier: r && r.supplier, over: r && r.over, value: r && r.value, how } }); } } catch (_) {}
    return { ok: true, decided: done, closed, missing, locked, state: d };
  }
  // Pulse's verdicts applied to every open line of the week
  function applyPulse(client, ws, who) {
    const v = view(client, ws, true); const acc = v.lines.filter(l => l.state === 'open' && !l.closed && l.pulse.decision === 'accept').map(l => l.id), rej = v.lines.filter(l => l.state === 'open' && !l.closed && l.pulse.decision === 'reject').map(l => l.id);
    const a = acc.length ? decide(client, acc, 'accept', who, 'pulse', "Pulse's recommendation") : { decided: [] }; const r = rej.length ? decide(client, rej, 'reject', who, 'pulse', "Pulse's recommendation") : { decided: [] };
    return { ok: true, accepted: a.decided.length, rejected: r.decided.length };
  }
  // Friday 10:00: whatever is still open is accepted by default
  function closeDue() {
    const t = now(); const due = db.prepare(`SELECT id, client_id FROM overage WHERE state = 'open' AND decide_by <= ?`).all(sydNowStr()); const by = {};
    for (const r of due) { db.prepare(`UPDATE overage SET state = 'accepted', decided_by = 'pinpoint', decided_at = ?, decided_how = 'default', decided_note = 'no decision by the deadline', updated_at = ? WHERE id = ?`).run(t, t, r.id); try { if (SPINE) SPINE.emit('overage.accepted', { type: 'overage', id: r.id, week: r.week_start || null }, { client: r.client_id, source: 'system', actor: 'pinpoint', payload: { po: r.po, sku: r.sku, supplier: r.supplier, over: r.over, value: r.value, how: 'default' } }); } catch (_) {} by[r.client_id] = (by[r.client_id] || 0) + 1; }
    try { if (RTV) for (const c of Object.keys(by)) RTV.sync(c); } catch (e) { L.warn('[overages] rtv sync ' + e.message); }
    return by;
  }

  // ── mail ──
  function mailCfgOf(client) {
    let cfg = {}; try { cfg = BI.mailCfg(client) || {}; } catch (_) {}
    const to = parseEmailList(cfg.overages_to || ''); const cc = parseEmailList(cfg.overages_cc || cfg.internal_to || '');
    return { to, cc, internal_to: parseEmailList(cfg.internal_to || '') };
  }
  const appBase = () => { try { return BI.appBase(); } catch (_) { return ''; } };
  const PILL = (n) => `<span style="display:inline-block;font-size:10.5px;font-weight:600;padding:2px 7px;border-radius:999px;background:${n === 0 ? '#E8F2CF' : n >= 20 ? '#F3D9E0' : '#FBEBC2'};color:${n >= 20 ? '#990033' : '#1C1C1E'};margin-right:3px;">${n}</span>`;
  function shell(title, body) {
    return `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Inter,sans-serif;background:#F5F5F7;padding:24px;"><div style="max-width:640px;margin:0 auto;background:#fff;border-radius:14px;padding:22px 24px;border:.5px solid rgba(0,0,0,.08);">
      <div style="font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:#6E6E73;font-weight:600;">VelOzity Pinpoint · Overages</div><h2 style="margin:6px 0 12px;font-size:18px;color:#1C1C1E;">${esc(title)}</h2>${body}
      <div style="margin-top:18px;font-size:11px;color:#AEAEB2;">Sent by Pulse. Replies reach your VelOzity team.</div></div></div>`;
  }
  // one supplier (or brand / department) card, the page's shape, as mail
  function cardHtml(name, sub, lines, H, hist) {
    const units = lines.reduce((a, l) => a + l.over, 0), value = lines.reduce((a, l) => a + (Number(l.value) || 0), 0);
    const pills = hist ? `<div style="margin:6px 0 8px;">${hist.units.map(PILL).join('')}<span style="font-size:10.5px;color:#6E6E73;">units over · last 5 weeks</span></div>` : '';
    const rows = lines.map(l => `<tr><td style="padding:6px 8px 6px 0;font-size:12.5px;border-top:1px solid #F0F0F2;"><b>${esc(l.product)}</b><br><span style="color:#6E6E73;">PO ${esc(l.po)} · ${esc(l.sku)} · ${esc(l.brand || 'no brand')} · ${esc(l.dept_code)}</span></td><td style="padding:6px 8px;font-size:12.5px;text-align:right;border-top:1px solid #F0F0F2;white-space:nowrap;">${l.planned} → ${l.applied}</td><td style="padding:6px 8px;font-size:12.5px;text-align:right;color:#990033;font-weight:700;border-top:1px solid #F0F0F2;">+${l.over}</td><td style="padding:6px 0 6px 8px;font-size:12.5px;text-align:right;border-top:1px solid #F0F0F2;">${l.value == null ? '—' : Math.round(l.value).toLocaleString('en-US')}</td></tr>`).join('');
    const pv = lines.map(l => l.pulse.decision); const verdictTxt = pv.every(d => d === 'accept') ? 'Accept' : pv.every(d => d === 'reject') ? 'Reject' : `Reject ${pv.filter(d => d === 'reject').length}, accept ${pv.filter(d => d === 'accept').length}`;
    return `<div style="border:1px solid #E5E5EA;border-radius:14px;padding:14px 16px;margin:10px 0;"><table style="width:100%;border-collapse:collapse;"><tr><td style="font-size:15px;font-weight:700;">${esc(name)}<br><span style="font-size:11.5px;font-weight:400;color:#6E6E73;">${esc(sub)}</span></td><td style="text-align:right;font-size:20px;font-weight:700;color:#990033;">${money(value)}<br><span style="font-size:11.5px;font-weight:400;color:#6E6E73;">${units} units over</span></td></tr></table>${pills}
      <div style="font-size:12.5px;padding:8px 10px;background:#F5F5F7;border-radius:10px;margin:4px 0 8px;"><b>Pulse: ${verdictTxt}</b> · ${esc(lines[0].pulse.why)}</div>
      <table style="width:100%;border-collapse:collapse;"><tr><td style="font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:#6E6E73;padding-bottom:4px;">Line</td><td style="font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:#6E6E73;text-align:right;">Plan → recv</td><td style="font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:#6E6E73;text-align:right;">Over</td><td style="font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:#6E6E73;text-align:right;">USD</td></tr>${rows}</table></div>`;
  }
  const button = () => `<p style="margin:16px 0 6px;"><a href="${esc(appBase() + '/#overages')}" style="display:inline-block;background:#990033;color:#fff;text-decoration:none;font-weight:700;font-size:14px;padding:12px 24px;border-radius:11px;">Accept / Reject</a></p><p style="font-size:11px;color:#6E6E73;">The button opens Overages in Pinpoint; you decide there, signed in.</p>`;
  async function send(client, kind, to, cc, subject, html, text, lineIds, who) {
    const from = pulseFrom(); if (!from) return { error: 'no_sender', message: 'Pulse has no sender address (PULSE_EMAIL_FROM)' };
    if (!to.length) return { skipped: true, reason: 'no recipients', message: 'No "Overages · decide" recipients — Finance → Clients → Mail' };
    const r = await sendViaResend({ from, to, cc: cc.length ? cc : undefined, subject, html, text });
    const t = now(); db.prepare(`INSERT INTO overage_mail (id, client_id, kind, to_json, cc_json, subject, line_ids, sent_by, sent_at) VALUES (?,?,?,?,?,?,?,?,?)`).run(id('om'), client, kind, JSON.stringify(to), JSON.stringify(cc), subject, JSON.stringify(lineIds || []), who || 'pulse', t);
    if (lineIds && lineIds.length) db.prepare(`UPDATE overage SET mailed_at = ? WHERE id IN (${lineIds.map(() => '?').join(',')})`).run(t, ...lineIds);
    try { if (recordOutbound) recordOutbound({ client, title: subject.slice(0, 300), detail: text.slice(0, 3000), to, cc, subject, body: text, source: 'overages' }); } catch (e) { L.warn('[overages] pulse thread ' + e.message); }
    return { ok: true, id: r && r.id, to, cc };
  }
  // 06:00 Tue–Fri: only when lines were reported since the last mail
  async function morning(client, force) {
    if (level(client) < 2) return { skipped: 'level' };
    const ws = currentWeek(client); sync(client, ws); const v = view(client, ws, true);
    const fresh = v.lines.filter(l => l.state === 'open' && !l.closed && !l.mailed_at); const open = v.lines.filter(l => l.state === 'open' && !l.closed);
    if (!fresh.length && !force) return { skipped: 'nothing_new' }; if (!open.length) return { skipped: 'nothing_open' };
    const newest = fresh.length ? fresh : open; const groups = groupBy(newest, 'supplier'); const older = open.filter(l => !newest.includes(l));
    const units = newest.reduce((a, l) => a + l.over, 0), value = newest.reduce((a, l) => a + (Number(l.value) || 0), 0);
    const subject = `${fresh.length ? fresh.length + ' overage' + (fresh.length === 1 ? '' : 's') + ' reported' : open.length + ' overage' + (open.length === 1 ? '' : 's') + ' to decide'} · ${units} units · ${money(value)} over plan · ${v.label}`;
    const head = `<p style="font-size:13px;">${fresh.length ? 'The latest UID upload put <b>' + fresh.length + '</b> PO × SKU line' + (fresh.length === 1 ? '' : 's') + ' above plan.' : '<b>' + open.length + '</b> line' + (open.length === 1 ? ' is' : 's are') + ' still waiting.'} Decide by <b>${esc(fmtD(v.decide_by))} ${esc(v.decide_by.slice(11))} Sydney</b>; anything undecided ships with ${esc(v.label)} as accepted.</p>`;
    const cards = Object.entries(groups).map(([s, ls]) => cardHtml(s, `${ls.length} line${ls.length === 1 ? '' : 's'} · ${[...new Set(ls.map(l => l.brand || 'no brand'))].join(', ')} · ${[...new Set(ls.map(l => deptLabel(v, l.dept_code)))].join(', ')}`, ls, v.history, v.history.by.supplier[s])).join('');
    const olderTxt = older.length ? `<p style="font-size:12.5px;color:#6E6E73;">Still open from earlier this week: ${older.length} line${older.length === 1 ? '' : 's'} · ${older.reduce((a, l) => a + l.over, 0)} units · ${money(older.reduce((a, l) => a + (Number(l.value) || 0), 0))} — ${[...new Set(older.map(l => l.supplier))].join(', ')}.</p>` : '';
    const html = shell(subject, head + cards + olderTxt + button());
    const text = `${subject}\n\n${newest.map(l => `${l.supplier} · PO ${l.po} · ${l.sku} · ${l.product} · ${l.planned} → ${l.applied} (+${l.over}) · ${l.value == null ? '' : money(l.value)}`).join('\n')}\n\nDecide by ${fmtD(v.decide_by)} ${v.decide_by.slice(11)} Sydney: ${appBase()}/#overages`;
    const m = mailCfgOf(client); return send(client, force ? 'reminder' : 'morning', m.to, m.cc, subject, html, text, newest.map(l => l.id), 'pulse');
  }
  // from the page: what is selected (ids) or a whole group, to the list plus anyone typed
  async function fromPage(client, body, who) {
    const ws = str(body.week_start) || currentWeek(client); const v = view(client, ws, true);
    const ids = Array.isArray(body.ids) ? body.ids.map(String) : []; const g = str(body.group || 'supplier'); const key = g === 'brand' ? (l => l.brand || '(no brand)') : g === 'dept' ? (l => l.dept_code) : (l => l.supplier);
    let lines = ids.length ? v.lines.filter(l => ids.includes(l.id)) : v.lines.filter(l => l.state === 'open'); if (str(body.name)) lines = lines.filter(l => key(l) === str(body.name));
    if (!lines.length) return { error: 'nothing', message: 'nothing to send' };
    const groups = groupBy(lines, g === 'brand' ? 'brand' : g === 'dept' ? 'dept_code' : 'supplier');
    const units = lines.reduce((a, l) => a + l.over, 0), value = lines.reduce((a, l) => a + (Number(l.value) || 0), 0); const names = Object.keys(groups);
    const subject = str(body.subject) || `Overages ${v.label} · ${names.length === 1 ? (g === 'dept' ? deptLabel(v, names[0]) : names[0]) : names.length + ' ' + (g === 'brand' ? 'brands' : g === 'dept' ? 'departments' : 'suppliers')} · ${units} units · ${money(value)}${v.closed ? '' : ' · decide by ' + fmtD(v.decide_by) + ' ' + v.decide_by.slice(11)}`;
    const note = str(body.note) ? `<p style="font-size:13px;">${esc(str(body.note)).replace(/\n/g, '<br>')}</p>` : '';
    const cards = names.map(n => { const ls = groups[n]; const hist = g === 'brand' ? v.history.by.brand[n] : g === 'dept' ? v.history.by.dept[n] : v.history.by.supplier[n]; const title = g === 'dept' ? deptLabel(v, n) : (n || '(no brand)');
      const sub = g === 'supplier' ? `${ls.length} line${ls.length === 1 ? '' : 's'} · ${[...new Set(ls.map(l => l.brand || 'no brand'))].join(', ')} · ${[...new Set(ls.map(l => deptLabel(v, l.dept_code)))].join(', ')}` : `${ls.length} line${ls.length === 1 ? '' : 's'} · ${[...new Set(ls.map(l => l.supplier))].join(', ')}`;
      return cardHtml(title, sub, ls, v.history, hist); }).join('');
    const html = shell(subject, note + `<p style="font-size:13px;">${v.closed ? 'Decisions for ' + esc(v.label) + ' closed ' + esc(fmtD(v.decide_by)) + ' 10:00 — for information.' : 'Decide by <b>' + esc(fmtD(v.decide_by)) + ' ' + esc(v.decide_by.slice(11)) + ' Sydney</b>; undecided units ship with ' + esc(v.label) + ' as accepted.'}</p>` + cards + button());
    const text = `${subject}\n${str(body.note) ? '\n' + str(body.note) + '\n' : ''}\n${lines.map(l => `${l.supplier} · PO ${l.po} · ${l.sku} · ${l.product} · ${l.planned} → ${l.applied} (+${l.over}) · ${l.value == null ? '' : money(l.value)}`).join('\n')}\n\n${appBase()}/#overages`;
    const m = mailCfgOf(client); const to = [...new Set([...m.to, ...parseEmailList(str(body.to))])]; const cc = body.no_cc ? [] : [...new Set([...m.cc, ...parseEmailList(str(body.cc))])];
    if (!to.length) return { error: 'no_recipients', message: 'Type at least one address, or set the client list under Finance → Clients → Mail' };
    return send(client, 'page', to, cc, subject, html, text, lines.map(l => l.id), who);
  }
  const groupBy = (xs, k) => { const o = {}; for (const x of xs) { const key = x[k] == null || x[k] === '' ? (k === 'brand' ? '(no brand)' : '—') : x[k]; (o[key] = o[key] || []).push(x); } return o; };
  const deptLabel = (v, code) => { const d = v.departments[code]; return d && d.name ? `${code} · ${d.name}` : code; };

  // ── schedulers: 06:00 Tue–Fri mail; hourly sync and the Friday close ──
  let lastMailDay = null, lastTick = null;
  function clients() { try { return db.prepare(`SELECT DISTINCT client_id FROM client_rule WHERE key = 'overages' AND CAST(value AS INTEGER) >= 1`).all().map(r => r.client_id); } catch (_) { return []; } }
  function start() {
    setInterval(() => { try {
      const k = sydDay() + ':' + sydHour(); if (lastTick !== k) { lastTick = k; for (const c of clients()) { try { sync(c, mondayOf(sydDay())); } catch (e) { L.warn('[overages] sync ' + c + ' ' + e.message); } } const closed = closeDue(); if (Object.keys(closed).length) L.log('[overages] closed by default ' + JSON.stringify(closed)); }
      if (sydHour() === 6 && [2, 3, 4, 5].includes(sydDow()) && lastMailDay !== sydDay()) { lastMailDay = sydDay(); for (const c of clients()) morning(c, false).then(r => { if (r && r.ok) L.log('[overages] 06:00 mail ' + c + ' → ' + r.to.join(', ')); }).catch(e => L.warn('[overages] mail ' + c + ' ' + e.message)); }
    } catch (_) {} }, 5 * 60 * 1000).unref();
    L.log('[overages] 06:00 Tue–Fri mail, Friday 10:00 close (Sydney)');
  }

  // ── Go cards ──
  function cards(client, role) {
    const out = []; const lv = level(client); if (lv < (role === 'client' ? 2 : 1)) return out;
    const ws = currentWeek(client); const v = view(client, ws, role !== 'client'); const open = v.lines.filter(l => l.state === 'open' && !l.closed); if (!open.length) return out;
    if (role === 'client') {
      for (const [s, ls] of Object.entries(groupBy(open, 'supplier'))) { const units = ls.reduce((a, l) => a + l.over, 0), value = ls.reduce((a, l) => a + (Number(l.value) || 0), 0); const ids = ls.map(l => l.id);
        const pv = ls.map(l => l.pulse.decision); const say = pv.every(d => d === 'accept') ? 'Pulse: accept' : pv.every(d => d === 'reject') ? 'Pulse: reject' : `Pulse: reject ${pv.filter(d => d === 'reject').length} of ${ls.length}`;
        out.push({ client, booking_id: null, ref: v.label, mode: 'Overage', id: 'ovg:' + s, kind: 'overage', title: `${s} · ${units} units over plan`, sub: `${ls.length} line${ls.length === 1 ? '' : 's'} · ${[...new Set(ls.map(l => l.brand || 'no brand'))].join(', ')} · decide by ${fmtD(v.decide_by)} ${v.decide_by.slice(11)}`, amount: value || null,
          chips: [{ text: say + ' — ' + ls[0].pulse.why.slice(0, 90), tone: 'grey' }, ...ls.slice(0, 3).map(l => ({ text: `${l.product.slice(0, 40)} +${l.over}`, tone: 'grey' }))], pulse: ls[0].pulse.why,
          yes: { label: 'Accept all', say: `Accept ${units} units over plan from ${s} into ${v.label}`, method: 'POST', path: '/overages/decide', body: { ids, decision: 'accept', how: 'go' } },
          no: { label: 'Reject all', say: `Reject ${units} units from ${s} — return to the supplier`, method: 'POST', path: '/overages/decide', body: { ids, decision: 'reject', how: 'go' } } });
      }
    } else {
      const m = mailCfgOf(client); const units = open.reduce((a, l) => a + l.over, 0), value = open.reduce((a, l) => a + (Number(l.value) || 0), 0);
      out.push({ client, booking_id: null, ref: v.label, mode: 'Overage', id: 'ovg:' + ws, kind: 'overage', title: `${open.length} overage${open.length === 1 ? '' : 's'} awaiting ${client}`, sub: `${units} units · ${money(value)} · decide by ${fmtD(v.decide_by)} ${v.decide_by.slice(11)}`, amount: value || null,
        chips: [{ text: `${v.stats.suppliers} supplier${v.stats.suppliers === 1 ? '' : 's'} · Pulse: reject ${v.stats.pulse.reject}, accept ${v.stats.pulse.accept}`, tone: 'grey' }, { text: v.last_mail ? `last mail ${fmtD(v.last_mail.sent_at)}` : 'no mail sent yet', tone: v.last_mail ? 'grey' : 'warn' }],
        blocked: lv < 2 ? 'internal — turn Overages to 2 for the client to see it' : !m.to.length ? 'no "Overages · decide" recipients — Finance → Clients → Mail' : null,
        yes: { label: 'Remind', say: `Send ${client} this week's overages again`, method: 'POST', path: '/overages/remind', body: {} }, no: { label: 'Later', say: `Leave it for now`, local: true } });
    }
    return out;
  }

  // ── Control Tower / status for the UI ──
  function status(client, internal) {
    const lv = level(client); const shown = lv >= (internal ? 1 : 2); if (!shown) return { level: lv, shown: false };
    const ws = currentWeek(client); const open = db.prepare(`SELECT COUNT(*) n, COALESCE(SUM(over),0) units, COALESCE(SUM(value),0) value, MIN(decide_by) by FROM overage WHERE client_id = ? AND week_start = ? AND state = 'open'`).get(client, ws);
    return { level: lv, shown: true, week_start: ws, label: isoWeek(ws), open: open.n, open_units: open.units, open_value: r2(open.value), decide_by: open.by, closed: open.by ? sydNowStr() >= open.by : false };
  }

  // ── auth ──
  function who(req) {
    let t = null; try { t = tenancyResolve(req.auth && req.auth.orgId, req.auth && req.auth.orgRole); } catch (_) {}
    if (!t || t.denied_reason) return { role: null };
    if (t.org_type === 'internal') { const h = str(req.get && req.get('x-pinpoint-client') || req.query.client).toUpperCase(); return { role: String(req.auth && req.auth.orgRole || '') === 'org:admin_auth' ? 'admin' : 'ops', client: h || null, internal: true, user: req.auth && req.auth.userId }; }
    if (t.org_type === 'client') return { role: 'client', client: t.client_ids[0] || null, internal: false, user: req.auth && req.auth.userId };
    return { role: null };
  }
  function gate(req, res) {
    const w = who(req); if (!w.role) { res.status(403).json({ error: 'forbidden' }); return null; }
    if (!w.client) { res.status(400).json({ error: 'client', message: 'which client? (x-pinpoint-client)' }); return null; }
    const lv = level(w.client); if (lv < (w.internal ? 1 : 2)) { res.status(404).json({ error: 'off', message: 'Overages are not on for ' + w.client }); return null; }
    return w;
  }
  // Who decided: the person's name, then their email — never the Clerk id (req.user is Clerk's full user)
  const signer = (req) => { const u = req.user || {}; const nm = [u.firstName, u.lastName].filter(Boolean).join(' ').trim(); const em = (u.primaryEmailAddress && u.primaryEmailAddress.emailAddress) || (u.emailAddresses && u.emailAddresses[0] && u.emailAddresses[0].emailAddress) || null;
    return nm || em || (req.auth && (req.auth.userName || req.auth.email || req.auth.userId)) || 'user'; };

  function mount(app) {
    const admin = [authenticateRequest, requireRole(['admin']), requireInternalOrg];
    app.get('/overages/status', authenticateRequest, (req, res) => { const w = who(req); if (!w.role || !w.client) return res.json({ level: 0, shown: false }); res.json({ client: w.client, role: w.role, ...status(w.client, w.internal) }); });
    app.get('/overages', authenticateRequest, (req, res) => { const w = gate(req, res); if (!w) return; try { const ws = str(req.query.week) ? mondayOf(str(req.query.week)) : currentWeek(w.client); if (str(req.query.sync) !== '0') sync(w.client, ws); closeDue(); res.json(view(w.client, ws, w.internal)); } catch (e) { L.error('[overages] view', e); res.status(500).json({ error: String(e.message || e) }); } });
    app.post('/overages/sync', ...admin, writeOpLimiter, (req, res) => { const w = who(req); if (!w.client) return res.status(400).json({ error: 'client' }); const ws = str(req.body && req.body.week_start) || sydDay(); res.json({ ok: true, ...sync(w.client, mondayOf(ws)), week_start: mondayOf(ws) }); });
    // decide: a client (level 2) or a VelOzity admin; ops read only
    app.post('/overages/decide', authenticateRequest, writeOpLimiter, (req, res) => { const w = gate(req, res); if (!w) return; if (w.internal && w.role !== 'admin') return res.status(403).json({ error: 'forbidden', message: 'VelOzity ops read; the client or a VelOzity admin decides' });
      const b = req.body || {}; const ids = Array.isArray(b.ids) ? b.ids.map(String) : (b.id ? [String(b.id)] : []); if (!ids.length) return res.status(400).json({ error: 'ids' });
      const r = decide(w.client, ids, str(b.decision), signer(req), ['go', 'user'].includes(str(b.how)) ? str(b.how) : 'user', b.note); if (r.error) return res.status(400).json(r);
      if (!r.decided.length && r.closed.length) return res.status(409).json({ error: 'closed', message: 'Decisions closed Friday 10:00 Sydney — information only now', ...r });
      if (!r.decided.length && r.locked.length) return res.status(409).json({ error: 'in_return', message: 'Already picked for return — the warehouse has it', ...r });
      res.json({ ...r, receipt: `${r.decided.length} line${r.decided.length === 1 ? '' : 's'} ${r.state === 'open' ? 'reopened' : r.state}${r.closed.length ? ' · ' + r.closed.length + ' already closed' : ''}` }); });
    app.post('/overages/pulse/apply', authenticateRequest, writeOpLimiter, (req, res) => { const w = gate(req, res); if (!w) return; if (w.internal && w.role !== 'admin') return res.status(403).json({ error: 'forbidden' }); const r = applyPulse(w.client, str(req.body && req.body.week_start) || null, signer(req)); res.json({ ...r, receipt: `Pulse's recommendation applied: ${r.rejected} rejected, ${r.accepted} accepted` }); });
    app.post('/overages/email', authenticateRequest, writeOpLimiter, async (req, res) => { const w = gate(req, res); if (!w) return; try { const r = await fromPage(w.client, req.body || {}, signer(req)); if (r.error) return res.status(['nothing', 'no_recipients'].includes(r.error) ? 400 : 503).json(r); if (r.skipped) return res.status(409).json(r); res.json(r); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
    app.post('/overages/remind', ...admin, writeOpLimiter, async (req, res) => { const w = who(req); if (!w.client) return res.status(400).json({ error: 'client' }); if (level(w.client) < 2) return res.status(409).json({ error: 'internal', message: 'Overages are internal for ' + w.client + '; the client is not mailed' }); try { res.json(await morning(w.client, true)); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
    app.post('/overages/run', ...admin, writeOpLimiter, async (req, res) => { const out = {}; for (const c of clients()) { try { sync(c, mondayOf(sydDay())); out[c] = await morning(c, !!(req.body && req.body.force)); } catch (e) { out[c] = { error: e.message }; } } res.json({ ok: true, closed: closeDue(), mail: out }); });
    app.get('/overages/mails', authenticateRequest, requireInternalOrg, (req, res) => { const w = who(req); if (!w.client) return res.status(400).json({ error: 'client' }); res.json({ mails: db.prepare(`SELECT * FROM overage_mail WHERE client_id = ? ORDER BY sent_at DESC LIMIT 40`).all(w.client).map(m => ({ ...m, to: J(m.to_json, []), cc: J(m.cc_json, []), line_ids: J(m.line_ids, []) })) }); });
  }

  return { mount, start, sync, afterImport, view, decide, applyPulse, closeDue, morning, cards, status, level, setReturns, _internals: { linesFor, verdict, history, decideByFor, sydNowStr } };
};
