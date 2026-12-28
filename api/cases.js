'use strict';
// cases.js — the case object. One record for everything that has an owner, a clock and a status somebody is waiting
// on: a support request (P1–P4), a critical exception, a vendor no-show, a document ask, Yennora feedback, an invoice
// dispute, an SOP change notice, the root cause behind a breach. Opened from the page, from Go, from mail (the Triage
// agent) or by an agent. Every transition is an event on the spine; the escalation layer works the open ones.
module.exports = function cases(deps) {
  const { db, spine, BI, CAL, authenticateRequest, requireRole, requireInternalOrg, tenancyResolve, writeOpLimiter, curClient, log } = deps; const L = log || console;
  const crypto = require('crypto'); const str = (v) => String(v == null ? '' : v).trim(); const now = () => new Date().toISOString();
  db.exec(`
    CREATE TABLE IF NOT EXISTS pcase (
      id TEXT PRIMARY KEY, client_id TEXT NOT NULL, ref TEXT NOT NULL, kind TEXT NOT NULL, priority TEXT NOT NULL DEFAULT 'P3',
      title TEXT NOT NULL, body TEXT, requester_name TEXT, requester_email TEXT, requester_org TEXT NOT NULL DEFAULT 'internal', channel TEXT NOT NULL DEFAULT 'pinpoint',
      owner TEXT, status TEXT NOT NULL DEFAULT 'open', opened_at TEXT NOT NULL, first_response_at TEXT, resolved_at TEXT, closed_at TEXT, due_at TEXT,
      subject_type TEXT, subject_id TEXT, week_start TEXT, meta TEXT, created_by TEXT, updated_at TEXT NOT NULL);
    CREATE INDEX IF NOT EXISTS idx_pcase_client ON pcase(client_id, status, kind);
    CREATE INDEX IF NOT EXISTS idx_pcase_week ON pcase(client_id, week_start);
    CREATE TABLE IF NOT EXISTS pcase_note (id INTEGER PRIMARY KEY AUTOINCREMENT, case_id TEXT NOT NULL, at TEXT NOT NULL, by_user TEXT, by_org TEXT, kind TEXT NOT NULL, text TEXT, visible_to_client INTEGER NOT NULL DEFAULT 1);
    CREATE TABLE IF NOT EXISTS pcase_escalation (id INTEGER PRIMARY KEY AUTOINCREMENT, case_id TEXT NOT NULL, step INTEGER NOT NULL, at TEXT NOT NULL, to_json TEXT, channel TEXT, note TEXT, UNIQUE (case_id, step));
  `);
  const KINDS = { support: 'Support request', exception: 'Critical exception', vendor: 'Vendor no-show', document: 'Document outstanding', feedback: 'Yennora discrepancy feedback', dispute: 'Invoice dispute', sop: 'SOP change notice', root_cause: 'Root cause', readiness: 'Readiness' };
  const CLIENT_MAY_OPEN = ['support', 'feedback', 'dispute', 'sop'];
  const PRIORITIES = ['P1', 'P2', 'P3', 'P4'];
  const mondayOf = (ymd) => { const d = new Date(String(ymd).slice(0, 10) + 'T00:00:00Z'); const dow = d.getUTCDay() || 7; d.setUTCDate(d.getUTCDate() - (dow - 1)); return d.toISOString().slice(0, 10); };
  // the clock each kind runs on (A18 for support, A14 for exceptions, B49 / B54 / B43 for the client's own)
  function dueFor(kind, priority, openedAt, meta) {
    const o = openedAt; const Lsz = CAL.local(o, 'sz'), Lsyd = CAL.local(o, 'syd');
    if (kind === 'exception') return new Date(new Date(o).getTime() + 60 * 60000).toISOString();                                    // alert within the hour, 24/7
    if (kind === 'support') {
      if (priority === 'P1' || priority === 'P2') { const sameDay = (Lsz.hour * 60 + Lsz.minute) <= 12 * 60 || (Lsyd.hour * 60 + Lsyd.minute) <= 15 * 60; return CAL.instant(sameDay ? Lsyd.day : CAL.addWorkdays(Lsyd.day, 1, 'syd'), '17:00', 'syd'); }
      if (priority === 'P3') return CAL.instant(CAL.addWorkdays(Lsyd.day, 2, 'syd'), '17:00', 'syd'); return CAL.instant(CAL.addWorkdays(Lsyd.day, 5, 'syd'), '17:00', 'syd');
    }
    if (kind === 'feedback' && meta && meta.delivered_at) return CAL.instant(CAL.addWorkdays(CAL.local(meta.delivered_at, 'syd').day, 5, 'syd'), '17:00', 'syd');
    if (kind === 'dispute' && meta && meta.invoice_date) return CAL.instant(CAL.addDays(String(meta.invoice_date).slice(0, 10), 14), '23:59', 'syd');
    if (kind === 'sop' && meta && meta.effective_date) return CAL.instant(String(meta.effective_date).slice(0, 10), '00:00', 'sz');
    if (kind === 'root_cause') return CAL.instant(CAL.addWorkdays(Lsyd.day, 5, 'syd'), '17:00', 'syd');
    if (kind === 'vendor' || kind === 'readiness' || kind === 'document') return CAL.instant(CAL.addWorkdays(Lsz.day, 1, 'sz'), '17:00', 'sz');
    return null;
  }
  function refFor(client) { const ym = new Date().toISOString().slice(2, 7).replace('-', ''); let code = null; try { const r = db.prepare('SELECT invoice_code FROM client WHERE id = ?').get(client); code = r && r.invoice_code; } catch (_) {} code = (code || client.slice(0, 3)).toUpperCase(); for (let n = 1; n < 10000; n++) { const ref = `C-${code}-${ym}-${String(n).padStart(3, '0')}`; if (!db.prepare('SELECT 1 FROM pcase WHERE ref = ?').get(ref)) return ref; } return `C-${code}-${ym}-${Date.now()}`; }
  function emit(kind, c, extra) { try { if (spine) spine.emit(`case.${kind}`, { type: 'case', id: c.id, week: c.week_start || null }, { client: c.client_id, event_at: extra && extra.at || undefined, source: extra && extra.source || 'person', actor: extra && extra.actor || null, payload: { ref: c.ref, kind: c.kind, priority: c.priority, title: c.title, subject_type: c.subject_type, subject_id: c.subject_id, ...(extra && extra.payload || {}) } }); } catch (_) {} }
  const load = (client, id) => { const c = db.prepare('SELECT * FROM pcase WHERE client_id = ? AND (id = ? OR ref = ?)').get(client, id, id); if (c) { try { c.meta = c.meta ? JSON.parse(c.meta) : {}; } catch (_) { c.meta = {}; } } return c || null; };
  function open(client, b, who) {
    const kind = str(b.kind) || 'support'; if (!KINDS[kind]) return { error: 'kind', kinds: Object.keys(KINDS) };
    const priority = PRIORITIES.includes(str(b.priority)) ? str(b.priority) : (kind === 'exception' ? 'P1' : 'P3'); const title = str(b.title).slice(0, 200); if (!title) return { error: 'title' };
    const openedAt = b.opened_at ? new Date(b.opened_at).toISOString() : now(); const meta = b.meta && typeof b.meta === 'object' ? b.meta : {};
    const subjectType = str(b.subject_type) || null, subjectId = str(b.subject_id) || null; let ws = b.week_start ? mondayOf(b.week_start) : null;
    if (!ws && subjectType === 'consignment' && subjectId) { const c = db.prepare('SELECT week_start FROM consignment WHERE consignment_uid = ?').get(subjectId); ws = c && c.week_start || null; }
    if (!ws) ws = mondayOf(openedAt);
    if (b.dedupe) { const dup = db.prepare(`SELECT id FROM pcase WHERE client_id = ? AND kind = ? AND subject_type IS ? AND subject_id IS ? AND status IN ('open','responded') AND json_extract(meta, '$.dedupe') = ?`).get(client, kind, subjectType, subjectId, String(b.dedupe)); if (dup) return { ok: true, duplicate: true, case: load(client, dup.id) }; meta.dedupe = String(b.dedupe); }
    const id = 'cs_' + crypto.randomBytes(6).toString('hex'); const t = now();
    db.prepare(`INSERT INTO pcase (id, client_id, ref, kind, priority, title, body, requester_name, requester_email, requester_org, channel, owner, status, opened_at, due_at, subject_type, subject_id, week_start, meta, created_by, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,'open',?,?,?,?,?,?,?,?)`)
      .run(id, client, refFor(client), kind, priority, title, b.body ? str(b.body).slice(0, 4000) : null, str(b.requester_name) || null, str(b.requester_email).toLowerCase() || null, str(b.requester_org) || (who && who.org) || 'internal', str(b.channel) || 'pinpoint', str(b.owner) || null, openedAt, dueFor(kind, priority, openedAt, meta), subjectType, subjectId, ws, JSON.stringify(meta), who && who.user || null, t);
    const c = load(client, id); emit('opened', c, { at: openedAt, source: who && who.source || 'person', actor: who && who.user || null, payload: { channel: c.channel, requester_org: c.requester_org } });
    return { ok: true, case: c };
  }
  function note(client, id, kind, text, who, visible) { const c = load(client, id); if (!c) return null; db.prepare('INSERT INTO pcase_note (case_id, at, by_user, by_org, kind, text, visible_to_client) VALUES (?,?,?,?,?,?,?)').run(c.id, now(), who && who.user || null, who && who.org || 'internal', kind, text ? str(text).slice(0, 4000) : null, visible === false ? 0 : 1); return c; }
  function respond(client, id, text, who) { const c = load(client, id); if (!c) return { error: 'not_found' }; const t = now(); if (!c.first_response_at) db.prepare(`UPDATE pcase SET first_response_at = ?, status = CASE WHEN status = 'open' THEN 'responded' ELSE status END, updated_at = ? WHERE id = ?`).run(t, t, c.id); note(client, id, 'response', text, who); const c2 = load(client, id); if (!c.first_response_at) emit('responded', c2, { actor: who && who.user, payload: { minutes: Math.round((new Date(t) - new Date(c.opened_at)) / 60000) } }); return { ok: true, case: c2 }; }
  function resolve(client, id, text, who) { const c = load(client, id); if (!c) return { error: 'not_found' }; const t = now(); db.prepare(`UPDATE pcase SET status = 'resolved', resolved_at = COALESCE(resolved_at, ?), first_response_at = COALESCE(first_response_at, ?), updated_at = ? WHERE id = ?`).run(t, t, t, c.id); note(client, id, 'resolution', text, who); const c2 = load(client, id); emit('resolved', c2, { actor: who && who.user }); return { ok: true, case: c2 }; }
  function reopen(client, id, text, who) { const c = load(client, id); if (!c) return { error: 'not_found' }; db.prepare(`UPDATE pcase SET status = 'open', resolved_at = NULL, closed_at = NULL, updated_at = ? WHERE id = ?`).run(now(), c.id); note(client, id, 'reopen', text, who); const c2 = load(client, id); emit('reopened', c2, { actor: who && who.user }); return { ok: true, case: c2 }; }
  function assign(client, id, owner, priority, who) { const c = load(client, id); if (!c) return { error: 'not_found' }; const p = PRIORITIES.includes(str(priority)) ? str(priority) : c.priority; db.prepare('UPDATE pcase SET owner = ?, priority = ?, due_at = ?, updated_at = ? WHERE id = ?').run(str(owner) || c.owner || null, p, p !== c.priority ? dueFor(c.kind, p, c.opened_at, c.meta) : c.due_at, now(), c.id); if (p !== c.priority) note(client, id, 'priority', `${c.priority} → ${p}`, who, false); return { ok: true, case: load(client, id) }; }
  function escalated(client, id, step, to, channel, noteText) { const c = load(client, id); if (!c) return null; const t = now(); try { db.prepare('INSERT INTO pcase_escalation (case_id, step, at, to_json, channel, note) VALUES (?,?,?,?,?,?)').run(c.id, step, t, JSON.stringify(to || []), channel || null, noteText || null); } catch (_) { return null; } emit('escalated', c, { at: t, source: 'pulse', actor: 'pinpoint', payload: { step, to: (to || []).length, channel } }); return { at: t }; }
  const listFor = (client, q, who) => { const w = ['client_id = ?']; const p = [client]; if (q.status === 'open') w.push("status IN ('open','responded')"); else if (q.status) { w.push('status = ?'); p.push(q.status); } if (q.kind) { w.push('kind = ?'); p.push(q.kind); } if (q.week) { w.push('week_start = ?'); p.push(mondayOf(q.week)); }
    if (who && who.org === 'client') w.push(`(requester_org = 'client' OR kind IN ('feedback','dispute','sop','exception'))`); if (who && who.org === 'partner') w.push(`(requester_org = 'partner' OR kind IN ('vendor','document','exception'))`);
    const rows = db.prepare(`SELECT * FROM pcase WHERE ${w.join(' AND ')} ORDER BY CASE status WHEN 'open' THEN 0 WHEN 'responded' THEN 1 ELSE 2 END, priority, due_at LIMIT 300`).all(...p); for (const r of rows) { try { r.meta = r.meta ? JSON.parse(r.meta) : {}; } catch (_) { r.meta = {}; } if (who && who.org !== 'internal') { delete r.meta.internal; } r.escalations = db.prepare('SELECT step, at, channel FROM pcase_escalation WHERE case_id = ? ORDER BY step').all(r.id); } return rows; };
  function whoOf(req) { let t = null; try { t = tenancyResolve && req.auth && req.auth.orgId ? tenancyResolve(req.auth.orgId, req.auth.orgRole) : null; } catch (_) {} const org = !t ? 'internal' : (t.org_type === 'partner' ? 'partner' : (t.org_type === 'client' ? 'client' : 'internal')); return { user: req.auth && req.auth.userId || null, org, source: org === 'internal' ? 'person' : org }; }
  function mount(app) {
    app.get('/cases', authenticateRequest, (req, res) => { const who = whoOf(req); res.json({ kinds: KINDS, priorities: PRIORITIES, cases: listFor(curClient(), req.query || {}, who) }); });
    app.get('/cases/:id', authenticateRequest, (req, res) => { const who = whoOf(req); const c = load(curClient(), req.params.id); if (!c) return res.status(404).json({ error: 'not_found' }); if (who.org === 'client' && !(c.requester_org === 'client' || ['feedback', 'dispute', 'sop', 'exception'].includes(c.kind))) return res.status(404).json({ error: 'not_found' });
      c.notes = db.prepare(`SELECT * FROM pcase_note WHERE case_id = ? ${who.org === 'internal' ? '' : 'AND visible_to_client = 1'} ORDER BY at`).all(c.id); c.escalations = db.prepare('SELECT * FROM pcase_escalation WHERE case_id = ? ORDER BY step').all(c.id); res.json(c); });
    app.post('/cases', authenticateRequest, writeOpLimiter, (req, res) => { const who = whoOf(req); const b = req.body || {}; if (who.org !== 'internal' && !CLIENT_MAY_OPEN.includes(str(b.kind) || 'support')) return res.status(403).json({ error: 'kind_not_allowed', allowed: CLIENT_MAY_OPEN });
      const r = open(curClient(), { ...b, requester_org: who.org, channel: str(b.channel) || 'pinpoint', requester_email: b.requester_email || (req.auth && req.auth.email) || null }, who); if (r.error) return res.status(400).json(r); res.json(r); });
    const staff = [authenticateRequest, requireRole(['admin', 'supplier', 'api'])];
    app.post('/cases/:id/respond', ...staff, writeOpLimiter, (req, res) => { const r = respond(curClient(), req.params.id, (req.body || {}).text, whoOf(req)); if (r.error) return res.status(404).json(r); res.json(r); });
    app.post('/cases/:id/resolve', ...staff, writeOpLimiter, (req, res) => { const r = resolve(curClient(), req.params.id, (req.body || {}).text, whoOf(req)); if (r.error) return res.status(404).json(r); res.json(r); });
    app.post('/cases/:id/reopen', authenticateRequest, writeOpLimiter, (req, res) => { const r = reopen(curClient(), req.params.id, (req.body || {}).text, whoOf(req)); if (r.error) return res.status(404).json(r); res.json(r); });
    app.post('/cases/:id/assign', ...staff, writeOpLimiter, (req, res) => { const b = req.body || {}; const r = assign(curClient(), req.params.id, b.owner, b.priority, whoOf(req)); if (r.error) return res.status(404).json(r); res.json(r); });
    app.post('/cases/:id/note', authenticateRequest, writeOpLimiter, (req, res) => { const who = whoOf(req); const c = note(curClient(), req.params.id, 'note', (req.body || {}).text, who, who.org === 'internal' ? (req.body || {}).visible_to_client !== false : true); if (!c) return res.status(404).json({ error: 'not_found' }); res.json({ ok: true }); });
  }
  return { mount, KINDS, PRIORITIES, open, respond, resolve, assign, note, escalated, load, listFor, dueFor, whoOf };
};
