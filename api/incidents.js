'use strict';
// incidents.js — the incident log: loss or damage in custody, VAS damage, demurrage / detention, a slot or address
// change inside 24 h, air no-show. Each has a cause and an attribution (velozity · vendor · carrier · partner · client),
// a quantity (cartons, units, containers, changes) and a subject (consignment, PO, week). Nobody else can record these,
// so the record is the evidence: every incident is an event on the spine (incident.<kind>) and feeds A19, A20, A24, B48.
module.exports = function incidents(deps) {
  const { db, spine, authenticateRequest, requireRole, requireInternalOrg, writeOpLimiter, curClient, log } = deps; const L = log || console;
  const str = (v) => String(v == null ? '' : v).trim(); const now = () => new Date().toISOString();
  db.exec(`
    CREATE TABLE IF NOT EXISTS incident (
      id INTEGER PRIMARY KEY AUTOINCREMENT, client_id TEXT NOT NULL, kind TEXT NOT NULL, subject_type TEXT, subject_id TEXT, week_start TEXT,
      at TEXT NOT NULL, quantity REAL, unit TEXT, cause TEXT NOT NULL, attributed TEXT NOT NULL, detail TEXT, cost_usd REAL,
      event_id INTEGER, created_by TEXT, created_at TEXT NOT NULL, voided_at TEXT, voided_by TEXT);
    CREATE INDEX IF NOT EXISTS idx_incident_week ON incident(client_id, week_start, kind);
  `);
  const KINDS = { loss: ['Carton lost', 'cartons'], damage: ['Carton damaged', 'cartons'], vas_damage: ['Damaged during VAS', 'units'], dnd: ['Demurrage / detention', 'containers'], slot_change: ['Slot or address changed inside 24 h', 'changes'], air_noshow: ['Air: goods not tendered', 'shipments'], other: ['Other', 'items'] };
  const WHO = ['velozity', 'vendor', 'carrier', 'partner', 'client', 'terminal', 'authority'];
  const mondayOf = (ymd) => { const d = new Date(String(ymd).slice(0, 10) + 'T00:00:00Z'); const dow = d.getUTCDay() || 7; d.setUTCDate(d.getUTCDate() - (dow - 1)); return d.toISOString().slice(0, 10); };
  function weekOf(client, subjectType, subjectId, at) {
    if (subjectType === 'consignment') { const c = db.prepare('SELECT week_start FROM consignment WHERE consignment_uid = ? AND client_id = ?').get(subjectId, client); if (c && c.week_start) return c.week_start; }
    if (subjectType === 'po') { const r = db.prepare(`SELECT week_start FROM plans WHERE client_id = ? AND data LIKE ? ORDER BY week_start DESC LIMIT 1`).get(client, `%"po_number":"${String(subjectId).replace(/[%_"\\]/g, '')}"%`); if (r) return r.week_start; }
    if (subjectType === 'week') return mondayOf(subjectId);
    return mondayOf(at);
  }
  function create(client, b, by) {
    const kind = str(b.kind); if (!KINDS[kind]) return { error: 'kind', kinds: Object.keys(KINDS) };
    const attributed = str(b.attributed).toLowerCase(); if (!WHO.includes(attributed)) return { error: 'attributed', who: WHO };
    const cause = str(b.cause).slice(0, 300); if (!cause) return { error: 'cause', message: 'Say what caused it.' };
    const at = b.at ? new Date(/^\d{4}-\d{2}-\d{2}$/.test(String(b.at)) ? String(b.at) + 'T12:00:00Z' : String(b.at)) : new Date(); if (isNaN(at)) return { error: 'at' };
    const subjectType = str(b.subject_type) || 'week'; const subjectId = str(b.subject_id) || mondayOf(at.toISOString()); const ws = b.week_start ? mondayOf(b.week_start) : weekOf(client, subjectType, subjectId, at.toISOString());
    const qty = b.quantity == null || b.quantity === '' ? 1 : Number(b.quantity); if (!Number.isFinite(qty) || qty < 0) return { error: 'quantity' };
    const info = db.prepare('INSERT INTO incident (client_id, kind, subject_type, subject_id, week_start, at, quantity, unit, cause, attributed, detail, cost_usd, created_by, created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)')
      .run(client, kind, subjectType, subjectId, ws, at.toISOString(), qty, KINDS[kind][1], cause, attributed, b.detail ? str(b.detail).slice(0, 1000) : null, b.cost_usd != null && b.cost_usd !== '' ? Number(b.cost_usd) : null, by || null, now());
    let eid = null; try { if (spine) eid = spine.emit(`incident.${kind}`, { type: subjectType, id: subjectId, week: ws }, { client, event_at: at.toISOString(), source: 'person', actor: by || null, payload: { incident_id: info.lastInsertRowid, quantity: qty, unit: KINDS[kind][1], cause, attributed } }); } catch (_) {}
    if (eid) db.prepare('UPDATE incident SET event_id = ? WHERE id = ?').run(eid, info.lastInsertRowid);
    return { ok: true, incident: db.prepare('SELECT * FROM incident WHERE id = ?').get(info.lastInsertRowid) };
  }
  function mount(app) {
    const staff = [authenticateRequest, requireRole(['admin', 'supplier', 'api'])];
    app.get('/incidents', ...staff, (req, res) => { const q = req.query || {}; const c = curClient(); const w = ['client_id = ?', 'voided_at IS NULL']; const p = [c]; if (q.week) { w.push('week_start = ?'); p.push(String(q.week).slice(0, 10)); } if (q.kind) { w.push('kind = ?'); p.push(String(q.kind)); }
      res.json({ kinds: Object.entries(KINDS).map(([k, v]) => ({ kind: k, label: v[0], unit: v[1] })), who: WHO, incidents: db.prepare(`SELECT * FROM incident WHERE ${w.join(' AND ')} ORDER BY at DESC LIMIT 500`).all(...p) }); });
    app.post('/incidents', ...staff, writeOpLimiter, (req, res) => { try { const t = deps.tenancyResolve ? deps.tenancyResolve(req.auth && req.auth.orgId, req.auth && req.auth.orgRole) : null; if (t && t.org_type === 'client') return res.status(403).json({ error: 'velozity_or_partner_only' }); } catch (_) {} const r = create(curClient(), req.body || {}, req.auth && req.auth.userId); if (r.error) return res.status(400).json(r); res.json(r); });
    app.post('/incidents/:id/void', authenticateRequest, requireRole(['admin']), requireInternalOrg, writeOpLimiter, (req, res) => { const r = db.prepare('SELECT * FROM incident WHERE id = ? AND client_id = ?').get(Number(req.params.id), curClient()); if (!r) return res.status(404).json({ error: 'not_found' });
      db.prepare('UPDATE incident SET voided_at = ?, voided_by = ? WHERE id = ?').run(now(), req.auth && req.auth.userId, r.id); try { if (spine) spine.emit(`incident.${r.kind}.voided`, { type: r.subject_type, id: r.subject_id, week: r.week_start }, { client: r.client_id, source: 'person', actor: req.auth && req.auth.userId, payload: { incident_id: r.id } }); } catch (_) {} res.json({ ok: true }); });
  }
  return { mount, create, KINDS, WHO };
};
