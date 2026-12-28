// spine.js — the event spine. Everything that happens in Pinpoint that a commitment, an agent or a scorecard
// could care about is recorded here once, as an event: what (kind), to what (subject), when it happened
// (event_at) versus when Pinpoint learned of it (logged_at), from whom (source + actor), for which client.
//
// Writers call emit() beside their existing write; nothing reads the spine to decide behaviour today, so a
// failed emit never fails the caller (it logs and moves on). Kinds are dotted: plan.uploaded, po.received,
// week.vas_complete, consignment.departed, sea_option.approved, document.received, delay.registered …
//
// event_at is an ISO instant (UTC) when the writer knows one, else the logged_at instant. Subjects are
// (type, id): week → plan-week Monday, po → PO number, consignment → consignment_uid, booking → id,
// request → id, document → id, batch → id.
'use strict';

module.exports = function spine({ db, log }) {
  const L = log || console;
  db.exec(`
    CREATE TABLE IF NOT EXISTS event (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      client_id TEXT NOT NULL,
      kind TEXT NOT NULL,
      subject_type TEXT NOT NULL,
      subject_id TEXT NOT NULL,
      event_at TEXT NOT NULL,
      logged_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
      source TEXT NOT NULL DEFAULT 'person',      -- person | partner | client | vendor | t49 | mail | pulse | system
      actor TEXT,
      week_start TEXT,                             -- the plan week the subject belongs to, when known
      payload TEXT,                                -- JSON, small
      dedupe_key TEXT                              -- optional: same key → not inserted twice
    );
    CREATE INDEX IF NOT EXISTS idx_event_client_kind_at ON event(client_id, kind, event_at);
    CREATE INDEX IF NOT EXISTS idx_event_subject ON event(client_id, subject_type, subject_id);
    CREATE INDEX IF NOT EXISTS idx_event_week ON event(client_id, week_start);
    CREATE UNIQUE INDEX IF NOT EXISTS uniq_event_dedupe ON event(client_id, dedupe_key) WHERE dedupe_key IS NOT NULL;
  `);
  const ins = db.prepare(`INSERT OR IGNORE INTO event (client_id, kind, subject_type, subject_id, event_at, logged_at, source, actor, week_start, payload, dedupe_key)
                          VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`);
  const nowIso = () => new Date().toISOString();
  const toIso = (v) => {
    if (!v) return null;
    if (v instanceof Date) return isNaN(v) ? null : v.toISOString();
    const s = String(v).trim(); if (!s) return null;
    if (/^\d{4}-\d{2}-\d{2}$/.test(s)) return s + 'T00:00:00.000Z';
    const d = new Date(s); return isNaN(d) ? null : d.toISOString();
  };

  /** emit(kind, subject, opts) — subject = { type, id, week? }; opts = { client, event_at?, source?, actor?, payload?, dedupe? } */
  function emit(kind, subject, opts) {
    try {
      const o = opts || {}; const client = String(o.client || '').trim();
      if (!client || !kind || !subject || !subject.type || subject.id == null) return null;
      const logged = nowIso(); const at = toIso(o.event_at) || logged;
      const payload = o.payload == null ? null : JSON.stringify(o.payload).slice(0, 4000);
      const r = ins.run(client, String(kind), String(subject.type), String(subject.id), at, logged, String(o.source || 'person'), o.actor ? String(o.actor).slice(0, 120) : null, subject.week ? String(subject.week).slice(0, 10) : null, payload, o.dedupe ? String(o.dedupe).slice(0, 200) : null);
      return r.changes ? r.lastInsertRowid : null;
    } catch (e) { try { L.warn('[spine] emit failed', kind, e.message); } catch (_) {} return null; }
  }

  /** events for a client, optionally by kind prefix / subject / week / window */
  function list(client, q) {
    const w = ['client_id = ?']; const p = [client]; const o = q || {};
    if (o.kind) { if (o.kind.endsWith('.')) { w.push('kind LIKE ?'); p.push(o.kind + '%'); } else { w.push('kind = ?'); p.push(o.kind); } }
    if (o.subject_type) { w.push('subject_type = ?'); p.push(o.subject_type); }
    if (o.subject_id != null) { w.push('subject_id = ?'); p.push(String(o.subject_id)); }
    if (o.week_start) { w.push('week_start = ?'); p.push(o.week_start); }
    if (o.from) { w.push('event_at >= ?'); p.push(toIso(o.from)); }
    if (o.to) { w.push('event_at <= ?'); p.push(toIso(o.to)); }
    const rows = db.prepare(`SELECT * FROM event WHERE ${w.join(' AND ')} ORDER BY event_at, id LIMIT ?`).all(...p, Math.min(+o.limit || 2000, 20000));
    for (const r of rows) { try { r.payload = r.payload ? JSON.parse(r.payload) : null; } catch (_) {} }
    return rows;
  }
  /** first / last event of a kind for a subject */
  function first(client, kind, subjectType, subjectId) {
    const r = db.prepare(`SELECT * FROM event WHERE client_id = ? AND kind = ? AND subject_type = ? AND subject_id = ? ORDER BY event_at, id LIMIT 1`).get(client, kind, subjectType, String(subjectId));
    if (r) { try { r.payload = r.payload ? JSON.parse(r.payload) : null; } catch (_) {} }
    return r || null;
  }
  function last(client, kind, subjectType, subjectId) {
    const r = db.prepare(`SELECT * FROM event WHERE client_id = ? AND kind = ? AND subject_type = ? AND subject_id = ? ORDER BY event_at DESC, id DESC LIMIT 1`).get(client, kind, subjectType, String(subjectId));
    if (r) { try { r.payload = r.payload ? JSON.parse(r.payload) : null; } catch (_) {} }
    return r || null;
  }
  return { emit, list, first, last, toIso };
};
