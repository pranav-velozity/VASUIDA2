/* ── Pinpoint: per-client mail settings ──
   Who an outbound mail is from and who it goes to depends on the client it is about. One
   environment value for the whole system was fine with one client and wrong with two (GRBA's
   first cost request went to ICONIC's forwarder). Every module that mails resolves through
   here; the environment values stay as the fallback so nothing that works today stops.

   Row per client: sender (must be a Resend-verified address), VelOzity's internal inbox for
   that client, the client's own recipients (price ready, summaries, exceptions), the partner
   that collects and moves for them (cost requests, booked-proceed, milestone chases).

   Routes (VelOzity staff only):
     GET  /mail-settings            every client's row (env fallbacks shown as such)
     PUT  /mail-settings/:client    set any of from_addr, internal_to, client_to, partner_to, partner_name
   Internals: resolve(client, kind) → { from, internal_to, client_to, partner_to, partner_name, source } */
'use strict';

module.exports = function ({ express, db, authenticateRequest, requireInternalOrg, auditLog, writeOpLimiter, parseEmailList }) {
  db.exec(`CREATE TABLE IF NOT EXISTS client_mail (
    client_id TEXT PRIMARY KEY, from_addr TEXT, internal_to TEXT, client_to TEXT, partner_to TEXT, partner_name TEXT,
    updated_by TEXT, updated_at TEXT NOT NULL DEFAULT (datetime('now'))
  )`);
  const str = (v) => (v === null || v === undefined) ? '' : String(v).trim();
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
  function resolve(client) {
    const r = row(client) || {}; const out = { client_id: client, source: {} };
    for (const k of ['from', 'internal_to', 'client_to', 'partner_to']) {
      const col = k === 'from' ? 'from_addr' : k;
      if (str(r[col])) { out[k] = str(r[col]); out.source[k] = 'client'; }
      else { const e = envFirst(ENV[k]); out[k] = e.value; out.source[k] = e.key ? 'env:' + e.key : 'unset'; }
    }
    out.partner_name = str(r.partner_name) || null;
    return out;
  }

  const router = express.Router();
  router.get('/', authenticateRequest, requireInternalOrg, auditLog('view_mail_settings'), (req, res) => {
    const q = (sql) => { try { return db.prepare(sql).all().map(x => x.client_id); } catch (_) { return []; } };
    const clients = [...new Set([...q("SELECT DISTINCT client_id FROM client_capability WHERE client_id <> '__meta'"), ...q('SELECT DISTINCT client_id FROM booking'), ...q('SELECT client_id FROM client_mail')])].filter(Boolean).sort();
    res.json({ clients: clients.map(c => ({ ...resolve(c), set: row(c) || null })) });
  });
  router.put('/:client', authenticateRequest, requireInternalOrg, writeOpLimiter, auditLog('set_mail_settings'), (req, res) => {
    const client = str(req.params.client).toUpperCase(); if (!/^[A-Z0-9_-]{2,24}$/.test(client)) return res.status(400).json({ error: 'client' });
    const b = req.body || {}; const vals = {}; const errs = [];
    for (const k of ['from_addr', 'internal_to', 'client_to', 'partner_to']) {
      if (!(k in b)) continue; const v = str(b[k]);
      if (v) { const addrs = k === 'from_addr' ? [v.replace(/^.*<([^>]+)>.*$/, '$1')] : list(v); const bad = addrs.filter(a => !okAddr(a)); if (bad.length) errs.push(`${k}: ${bad.join(', ')} is not an address`); if (k !== 'from_addr' && addrs.length > 10) errs.push(`${k}: at most 10 addresses`); }
      vals[k] = v || null;
    }
    if ('partner_name' in b) vals.partner_name = str(b.partner_name).slice(0, 80) || null;
    if (errs.length) return res.status(400).json({ error: 'invalid', message: errs.join('; ') });
    if (!Object.keys(vals).length) return res.status(400).json({ error: 'nothing to set' });
    const ex = row(client) || {}; const merged = { ...ex, ...vals };
    db.prepare(`INSERT INTO client_mail (client_id, from_addr, internal_to, client_to, partner_to, partner_name, updated_by, updated_at) VALUES (@client_id,@from_addr,@internal_to,@client_to,@partner_to,@partner_name,@updated_by,@updated_at)
      ON CONFLICT(client_id) DO UPDATE SET from_addr=excluded.from_addr, internal_to=excluded.internal_to, client_to=excluded.client_to, partner_to=excluded.partner_to, partner_name=excluded.partner_name, updated_by=excluded.updated_by, updated_at=excluded.updated_at`)
      .run({ client_id: client, from_addr: merged.from_addr || null, internal_to: merged.internal_to || null, client_to: merged.client_to || null, partner_to: merged.partner_to || null, partner_name: merged.partner_name || null, updated_by: (req.auth && req.auth.userId) || null, updated_at: new Date().toISOString() });
    res.json({ ok: true, ...resolve(client), set: row(client) });
  });

  router._internals = { resolve, row };
  return router;
};
