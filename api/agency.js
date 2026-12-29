'use strict';
// agency.js — the agency layer's registry. Agents (Drop 3) are schedules over open clocks that act through Pulse
// tools; what they may do on their own is decided here, per client and per DECISION CATEGORY, in three positions:
//   propose — Pulse drafts with its reasoning; a person approves, edits (with a note) or rejects (with a note)
//   tell    — Pulse acts, then tells what it did and why; undo within the window
//   decide  — Pulse acts; receipt only
// Every action leaves a receipt (what, why, which lesson or signal it used, outcome). Every edit or rejection in
// propose leaves a lesson keyed to the category (+ vendor / lane when relevant) that the next draft reads first.
// Nothing here acts: this is the registry, the switches, the receipts and the lessons. Launch position: propose.
module.exports = function agency(deps) {
  const { db, authenticateRequest, requireRole, requireInternalOrg, curClient, writeOpLimiter, log } = deps; const L = log || console;
  const now = () => new Date().toISOString(); const str = (v) => String(v == null ? '' : v).trim();
  db.exec(`
    CREATE TABLE IF NOT EXISTS pulse_autonomy (
      client_id TEXT NOT NULL, category TEXT NOT NULL, level TEXT NOT NULL DEFAULT 'propose' CHECK(level IN ('propose','tell','decide')),
      undo_minutes INTEGER NOT NULL DEFAULT 120, updated_at TEXT, updated_by TEXT, PRIMARY KEY (client_id, category));
    CREATE TABLE IF NOT EXISTS pulse_receipt (
      id INTEGER PRIMARY KEY AUTOINCREMENT, client_id TEXT NOT NULL, category TEXT NOT NULL, agent TEXT, level TEXT NOT NULL,
      subject_type TEXT, subject_id TEXT, action TEXT NOT NULL, reasoning TEXT, used TEXT,
      status TEXT NOT NULL DEFAULT 'proposed' CHECK(status IN ('proposed','accepted','edited','rejected','done','undone','expired')),
      decided_by TEXT, decided_at TEXT, note TEXT, undo_until TEXT, created_at TEXT NOT NULL);
    CREATE INDEX IF NOT EXISTS idx_receipt_client ON pulse_receipt(client_id, category, created_at);
    CREATE TABLE IF NOT EXISTS pulse_lesson (
      id INTEGER PRIMARY KEY AUTOINCREMENT, client_id TEXT NOT NULL, category TEXT NOT NULL, key TEXT,
      text TEXT NOT NULL, source TEXT NOT NULL DEFAULT 'person', receipt_id INTEGER, active INTEGER NOT NULL DEFAULT 1, created_at TEXT NOT NULL, created_by TEXT);
    CREATE INDEX IF NOT EXISTS idx_lesson_client ON pulse_lesson(client_id, category, key);
  `);

  // The decision categories — what Pulse can be allowed to decide, grouped by agent. time_critical: at "propose"
  // the action would miss its clock, so the page says so; money: never above "propose" without a person's say.
  const CATEGORIES = [
    { id: 'plan.remind', agent: 'Plan', label: 'Remind the client the Final Plan is due', time_critical: false },
    { id: 'plan.lock', agent: 'Plan', label: 'Stamp the Final Plan lock at the deadline', time_critical: true },
    { id: 'vendor.chase', agent: 'Vendor', label: 'Chase vendors for receipts and cargo-ready', time_critical: false },
    { id: 'vendor.escalate', agent: 'Vendor', label: 'Escalate a vendor no-show to the client', time_critical: false },
    { id: 'handover.slot', agent: 'Handover', label: 'Choose the sailing slot (Wed 12:00 SZ)', time_critical: true },
    { id: 'documents.ask', agent: 'Handover', label: 'Send timed document asks and chases', time_critical: false },
    { id: 'booking.partner_link', agent: 'Booking', label: 'Send the Monday costing link to the partner', time_critical: false },
    { id: 'booking.approval_chase', agent: 'Booking', label: 'Chase the client to approve within validity', time_critical: false },
    { id: 'booking.auto_reserve', agent: 'Booking', label: 'Auto-choose the week\'s option when unapproved', time_critical: true },
    { id: 'transit.exception_alert', agent: 'Transit', label: 'Send the critical-exception alert (≤ 1 h)', time_critical: true },
    { id: 'transit.milestone_nudge', agent: 'Transit', label: 'Nudge whoever owes a human milestone', time_critical: false },
    { id: 'transit.delay_note', agent: 'Transit', label: 'Email the client when a delay is registered', time_critical: true },
    { id: 'customs.lodgement_watch', agent: 'Customs', label: 'Chase lodgement before arrival − 48 h', time_critical: false },
    { id: 'customs.fta_report', agent: 'Customs', label: 'Generate and send the daily FTA report', time_critical: true },
    { id: 'delivery.slot', agent: 'Delivery', label: 'Book the delivery slot after clearance', time_critical: false },
    { id: 'delivery.chase', agent: 'Delivery', label: 'Chase a dock booking awaiting approval', time_critical: false },
    { id: 'delivery.pod_chase', agent: 'Delivery', label: 'Chase POD before 17:00 Sydney', time_critical: false },
    { id: 'triage.case', agent: 'Triage', label: 'Open and prioritise a case from mail / Go / voice', time_critical: false },
    { id: 'scorecard.root_cause', agent: 'Scorecard', label: 'Draft the root-cause note for a breach', time_critical: false },
    { id: 'scorecard.issue', agent: 'Scorecard', label: 'Issue the monthly scorecard to the client', time_critical: false, money: true },
    { id: 'money.credit_note', agent: 'Scorecard', label: 'Issue a KPI credit note', time_critical: false, money: true },
    { id: 'money.charge', agent: 'Scorecard', label: 'Put a Part B charge on the VAS invoice', time_critical: false, money: true },
    { id: 'money.invoice_release', agent: 'Finance', label: 'Release a drafted invoice to the client', time_critical: false, money: true },
    { id: 'money.price', agent: 'Booking', label: 'Send a price or re-quote to the client', time_critical: false, money: true },
  ];
  const NEVER = ['Change a KPI result or its evidence', 'Delete anything', 'Send a client a price below the margin floor', 'Name a third-party provider to a client'];

  function levels(client) {
    const rows = new Map(db.prepare('SELECT * FROM pulse_autonomy WHERE client_id = ?').all(client).map(r => [r.category, r]));
    const stats = new Map(db.prepare(`SELECT category, status, COUNT(*) n FROM pulse_receipt WHERE client_id = ? AND created_at >= ? GROUP BY category, status`).all(client, new Date(Date.now() - 30 * 86400000).toISOString()).map(r => [r.category + ':' + r.status, r.n]));
    return CATEGORIES.map(c => { const r = rows.get(c.id); const s = (k) => stats.get(c.id + ':' + k) || 0; const made = s('proposed') + s('accepted') + s('edited') + s('rejected') + s('done') + s('undone');
      const acc = s('accepted') + s('done'); const ready = made >= 10 && acc / made >= 0.9;
      return { ...c, level: r ? r.level : 'propose', undo_minutes: r ? r.undo_minutes : 120, last30: { made, accepted: acc, edited: s('edited'), rejected: s('rejected'), undone: s('undone') }, ready_to_promote: ready && (r ? r.level : 'propose') !== 'decide' && !c.money }; });
  }
  function setLevel(client, category, level, by, undoMinutes) {
    const c = CATEGORIES.find(x => x.id === category); if (!c) return { error: 'category' }; if (!['propose', 'tell', 'decide'].includes(level)) return { error: 'level' };
    if (c.money && level !== 'propose') return { error: 'money', message: 'Anything that moves money stays at propose; a person approves each one.' };
    db.prepare(`INSERT INTO pulse_autonomy (client_id, category, level, undo_minutes, updated_at, updated_by) VALUES (?,?,?,?,?,?) ON CONFLICT(client_id, category) DO UPDATE SET level = excluded.level, undo_minutes = excluded.undo_minutes, updated_at = excluded.updated_at, updated_by = excluded.updated_by`)
      .run(client, category, level, Math.max(0, Math.round(Number(undoMinutes) || 120)), now(), by || null);
    return { ok: true, category, level };
  }
  const levelOf = (client, category) => { const r = db.prepare('SELECT level FROM pulse_autonomy WHERE client_id = ? AND category = ?').get(client, category); return r ? r.level : 'propose'; };
  // receipts
  function receipt(client, o, forceLevel) {   // forceLevel 'propose': a decision that must stay a person's (a human stamp), whatever the switch says
    const lvl = forceLevel || levelOf(client, o.category); const info = db.prepare(`INSERT INTO pulse_receipt (client_id, category, agent, level, subject_type, subject_id, action, reasoning, used, status, undo_until, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?)`)
      .run(client, o.category, o.agent || null, lvl, o.subject_type || null, o.subject_id != null ? String(o.subject_id) : null, str(o.action).slice(0, 600), o.reasoning ? str(o.reasoning).slice(0, 2000) : null, o.used ? JSON.stringify(o.used) : null, lvl === 'propose' ? 'proposed' : 'done', lvl === 'tell' ? new Date(Date.now() + (o.undo_minutes || 120) * 60000).toISOString() : null, now());
    return { id: info.lastInsertRowid, level: lvl };
  }
  let _executor = null; const setExecutor = (fn) => { _executor = fn; };
  let _onReject = null; const setRejectHook = (fn) => { _onReject = fn; };
  async function decideReceipt(client, id, status, by, note) {
    const r = db.prepare('SELECT * FROM pulse_receipt WHERE id = ? AND client_id = ?').get(id, client); if (!r) return { error: 'not_found' };
    if (!['accepted', 'edited', 'rejected', 'undone'].includes(status)) return { error: 'status' };
    if (r.status !== 'proposed' && (status === 'accepted' || status === 'edited' || status === 'rejected')) return { error: 'not_proposed', message: `Receipt is ${r.status}.` };
    db.prepare('UPDATE pulse_receipt SET status = ?, decided_by = ?, decided_at = ?, note = ? WHERE id = ?').run(status, by || null, now(), note ? str(note).slice(0, 1000) : null, id);
    if ((status === 'edited' || status === 'rejected') && note) lesson(client, { category: r.category, key: null, text: note, receipt_id: id, by });
    if (status === 'rejected' && _onReject) { try { _onReject(client, r); } catch (_) {} }
    let executed = null;
    if ((status === 'accepted' || status === 'edited') && _executor) { let ex = null; try { ex = r.used ? (JSON.parse(r.used) || {}).exec : null; } catch (_) {} if (ex) { try { executed = await _executor(client, ex, r); db.prepare(`UPDATE pulse_receipt SET status = 'done' WHERE id = ?`).run(id); } catch (e) { executed = { error: e.message }; db.prepare(`UPDATE pulse_receipt SET note = COALESCE(note, '') || ' · failed: ' || ? WHERE id = ?`).run(e.message, id); } } }
    return { ok: true, id, status: executed && !executed.error ? 'done' : status, executed };
  }
  // the proposals a person still has to answer (the Commitments page card, Go)
  const proposed = (client) => db.prepare(`SELECT * FROM pulse_receipt WHERE client_id = ? AND status = 'proposed' ORDER BY created_at`).all(client).map(r => { try { r.used = r.used ? JSON.parse(r.used) : null; } catch (_) {} return r; });
  // lessons
  function lesson(client, o) { const info = db.prepare('INSERT INTO pulse_lesson (client_id, category, key, text, source, receipt_id, active, created_at, created_by) VALUES (?,?,?,?,?,?,1,?,?)').run(client, o.category, o.key ? str(o.key).slice(0, 120) : null, str(o.text).slice(0, 2000), o.source || 'person', o.receipt_id || null, now(), o.by || null); return { id: info.lastInsertRowid }; }
  const lessonsFor = (client, category, key) => db.prepare(`SELECT * FROM pulse_lesson WHERE client_id = ? AND active = 1 AND (category = ? OR category = '*') ${key ? 'AND (key IS NULL OR key = ?)' : ''} ORDER BY created_at DESC LIMIT 20`).all(...(key ? [client, category, key] : [client, category]));

  // Go: one card per proposal for VelOzity admins — yes approves (and executes), no rejects
  function cards(client, role) { if (role !== 'admin') return []; return proposed(client).map(r => ({ client, booking_id: null, ref: r.category, mode: 'Pulse', id: 'receipt:' + r.id, kind: 'receipt', title: r.action.slice(0, 140), sub: `${r.agent || 'Pulse'} proposes · ${client}`, amount: null, chips: [{ text: (r.reasoning || '').slice(0, 120), tone: 'grey' }], pulse: r.reasoning || '', age_min: Math.round((Date.now() - new Date(r.created_at)) / 60000),
    yes: { label: 'Approve', say: `Approve: ${r.action}`, method: 'POST', path: `/pulse/receipts/${r.id}/decide`, body: { status: 'accepted' } }, no: { label: 'Reject', say: `Reject: ${r.action}`, method: 'POST', path: `/pulse/receipts/${r.id}/decide`, body: { status: 'rejected' } } })); }
  function mount(app) {
    const admin = [authenticateRequest, requireRole(['admin']), requireInternalOrg];
    app.get('/pulse/autonomy', ...admin, (req, res) => res.json({ client: curClient(), categories: levels(curClient()), never: NEVER }));
    app.put('/pulse/autonomy/:category', ...admin, writeOpLimiter, (req, res) => { const b = req.body || {}; const r = setLevel(curClient(), req.params.category, str(b.level), req.auth && req.auth.userId, b.undo_minutes); if (r.error) return res.status(400).json(r); res.json(r); });
    app.post('/pulse/autonomy/all-propose', ...admin, writeOpLimiter, (req, res) => { for (const c of CATEGORIES) setLevel(curClient(), c.id, 'propose', req.auth && req.auth.userId); res.json({ ok: true }); });
    app.get('/pulse/receipts', ...admin, (req, res) => { const q = req.query || {}; const rows = db.prepare(`SELECT * FROM pulse_receipt WHERE client_id = ? ${q.category ? 'AND category = ?' : ''} ${q.status ? 'AND status = ?' : ''} ORDER BY created_at DESC LIMIT 200`).all(...[curClient(), ...(q.category ? [String(q.category)] : []), ...(q.status ? [String(q.status)] : [])]); for (const r of rows) { try { r.used = r.used ? JSON.parse(r.used) : null; } catch (_) {} } res.json({ receipts: rows }); });
    app.post('/pulse/receipts/:id/decide', ...admin, writeOpLimiter, async (req, res) => { const b = req.body || {}; const r = await decideReceipt(curClient(), Number(req.params.id), str(b.status), req.auth && req.auth.userId, b.note); if (r.error) return res.status(400).json(r); res.json(r); });
    app.get('/pulse/proposals', ...admin, (req, res) => res.json({ proposals: proposed(curClient()) }));
    app.get('/pulse/lessons', ...admin, (req, res) => { const q = req.query || {}; res.json({ lessons: lessonsFor(curClient(), q.category ? String(q.category) : '*', q.key ? String(q.key) : null) }); });
    app.post('/pulse/lessons', ...admin, writeOpLimiter, (req, res) => { const b = req.body || {}; if (!str(b.text)) return res.status(400).json({ error: 'text' }); res.json(lesson(curClient(), { category: str(b.category) || '*', key: b.key, text: b.text, by: req.auth && req.auth.userId })); });
    app.delete('/pulse/lessons/:id', ...admin, writeOpLimiter, (req, res) => { db.prepare('UPDATE pulse_lesson SET active = 0 WHERE id = ? AND client_id = ?').run(Number(req.params.id), curClient()); res.json({ ok: true }); });
  }
  return { mount, CATEGORIES, NEVER, levels, setLevel, levelOf, receipt, decideReceipt, lesson, lessonsFor, setExecutor, setRejectHook, proposed, cards };
};
