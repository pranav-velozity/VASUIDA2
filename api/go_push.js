// ── Pinpoint Go: push notifications ──
// A phone that has Go on its home screen can be told the moment something lands on its queue. The
// phone subscribes (Web Push, VAPID); every minute the server rebuilds each audience's queue — the admin
// queue across every client, each client's own, each partner's per client — and anything new since the
// last look goes out as one notification per audience ("Price to release · SHB-2612-004 · USD 2,800",
// or "3 new on your queue"). One mechanism for every card kind, nothing hooked into the routes.
//
// Environment: VAPID_PUBLIC_KEY, VAPID_PRIVATE_KEY (npx web-push generate-vapid-keys), VAPID_SUBJECT
// (mailto:…). Without the keys nothing subscribes and nothing is sent; Go hides the offer.
module.exports = function goPush(deps) {
  const { db, authenticateRequest, go, log } = deps; const L = log || console;
  let webpush = null; try { webpush = require('web-push'); } catch (e) { L.warn('[go push] web-push not installed: ' + e.message); }
  const PUB = () => String(process.env.VAPID_PUBLIC_KEY || '').trim(), PRIV = () => String(process.env.VAPID_PRIVATE_KEY || '').trim();
  const enabled = () => !!(webpush && PUB() && PRIV());
  if (enabled()) { try { webpush.setVapidDetails(String(process.env.VAPID_SUBJECT || 'mailto:operations@velozity.au'), PUB(), PRIV()); } catch (e) { L.warn('[go push] vapid: ' + e.message); } }
  db.exec(`
    CREATE TABLE IF NOT EXISTS push_subscription (
      id          INTEGER PRIMARY KEY AUTOINCREMENT,
      endpoint    TEXT NOT NULL UNIQUE,
      keys_json   TEXT NOT NULL,
      user_id     TEXT,
      org_id      TEXT,
      role        TEXT NOT NULL,              -- admin | ops | client | partner
      clients     TEXT NOT NULL,              -- JSON list of client ids this login serves
      ua          TEXT,
      created_at  TEXT NOT NULL,
      last_ok_at  TEXT,
      failures    INTEGER NOT NULL DEFAULT 0
    );
    CREATE TABLE IF NOT EXISTS push_seen (
      audience    TEXT NOT NULL,              -- admin | client:<id> | partner:<id>
      card_id     TEXT NOT NULL,
      first_seen  TEXT NOT NULL,
      PRIMARY KEY (audience, card_id)
    );
    CREATE TABLE IF NOT EXISTS push_log (
      id INTEGER PRIMARY KEY AUTOINCREMENT, at TEXT NOT NULL, audience TEXT NOT NULL, title TEXT, body TEXT, sent INTEGER NOT NULL DEFAULT 0, failed INTEGER NOT NULL DEFAULT 0
    );
  `);
  const now = () => new Date().toISOString();
  const money = (v) => 'USD ' + Number(v || 0).toLocaleString('en-US', { maximumFractionDigits: 0 });

  // ── subscriptions ──
  function mount(app) {
    app.get('/go/push/key', authenticateRequest, (req, res) => res.json({ enabled: enabled(), key: enabled() ? PUB() : null }));
    app.post('/go/push/subscribe', authenticateRequest, (req, res) => {
      if (!enabled()) return res.status(503).json({ error: 'push_off', message: 'Notifications are not set up on the server yet.' });
      const me = go.whoAmI(req); if (!me.role) return res.status(403).json({ error: 'no_access' });
      const sub = (req.body || {}).subscription || {}; const endpoint = String(sub.endpoint || ''); const keys = sub.keys || {};
      if (!/^https:\/\//.test(endpoint) || !keys.p256dh || !keys.auth) return res.status(400).json({ error: 'validation', message: 'A push subscription with endpoint and keys is required.' });
      db.prepare(`INSERT INTO push_subscription (endpoint, keys_json, user_id, org_id, role, clients, ua, created_at, last_ok_at, failures) VALUES (?,?,?,?,?,?,?,?,?,0)
                  ON CONFLICT(endpoint) DO UPDATE SET keys_json = excluded.keys_json, user_id = excluded.user_id, org_id = excluded.org_id, role = excluded.role, clients = excluded.clients, ua = excluded.ua, last_ok_at = excluded.last_ok_at, failures = 0`)
        .run(endpoint, JSON.stringify({ p256dh: keys.p256dh, auth: keys.auth }), req.auth && req.auth.userId || null, req.auth && req.auth.orgId || null, me.role, JSON.stringify(me.clients.map(c => c.id)), String(req.get('user-agent') || '').slice(0, 200), now(), now());
      // this phone has seen the queue as it stands: only what arrives from now on is news
      for (const a of audiencesOf(me)) markSeen(a, cardsFor(a).map(c => c.id));
      res.json({ ok: true });
    });
    app.delete('/go/push/subscribe', authenticateRequest, (req, res) => { const endpoint = String((req.body || {}).endpoint || ''); db.prepare('DELETE FROM push_subscription WHERE endpoint = ? AND (user_id = ? OR user_id IS NULL)').run(endpoint, req.auth && req.auth.userId || null); res.json({ ok: true }); });
    app.post('/go/push/test', authenticateRequest, async (req, res) => {   // "send me one now" — the phone's own subscriptions only
      if (!enabled()) return res.status(503).json({ error: 'push_off' });
      const subs = db.prepare('SELECT * FROM push_subscription WHERE user_id = ?').all(req.auth && req.auth.userId || '-');
      const r = await sendTo(subs, { title: 'Pinpoint Go', body: 'Notifications are on. You will hear the moment something needs you.', url: '/go/', tag: 'test' });
      res.json({ ok: true, ...r });
    });
    app.post('/go/push/tick', authenticateRequest, async (req, res) => { const me = go.whoAmI(req); if (me.role !== 'admin') return res.status(403).json({ error: 'forbidden' }); res.json(await tick()); });
  }

  // ── audiences and their queues ──
  const audiencesOf = (me) => me.role === 'admin' ? ['admin'] : me.role === 'client' ? me.clients.map(c => 'client:' + c.id) : me.role === 'partner' ? me.clients.map(c => 'partner:' + c.id) : [];
  function bookingsClients() { return db.prepare(`SELECT client_id FROM client_capability WHERE capability = 'bookings' AND enabled = 1 AND client_id <> '__meta' ORDER BY client_id`).all().map(r => r.client_id); }
  function cardsFor(audience) {
    try {
      if (audience === 'admin') { const out = []; for (const c of bookingsClients()) out.push(...go.adminCards(c)); return out; }
      const [kind, client] = audience.split(':');
      if (kind === 'client') return go.clientCards(client);
      if (kind === 'partner') return go.partnerCards(client).filter(c => c.next || (c.delivery && c.delivery.book)).map(c => ({ ...c, id: c.id + ':' + (c.next ? c.next.label : 'delivery') }));   // a partner card is news when its next step changes
    } catch (e) { L.warn('[go push] cards ' + audience + ': ' + e.message); }
    return [];
  }
  function markSeen(audience, ids) { const ins = db.prepare('INSERT OR IGNORE INTO push_seen (audience, card_id, first_seen) VALUES (?,?,?)'); const t = now(); db.transaction(() => { for (const id of ids) ins.run(audience, id, t); })(); }
  function subsFor(audience) {
    if (audience === 'admin') return db.prepare(`SELECT * FROM push_subscription WHERE role = 'admin'`).all();
    const [kind, client] = audience.split(':'); return db.prepare(`SELECT * FROM push_subscription WHERE role = ? AND clients LIKE ?`).all(kind, `%"${client}"%`);
  }
  // one line per card, the way the queue says it
  function line(c) {
    if (c.kind === 'price') return `Price to release · ${c.ref} · ${money(c.amount)}`;
    if (c.kind === 'charge') return `Charge to review · ${c.ref} · ${money(c.amount)}`;
    if (c.kind === 'invoice') return `Invoice to issue · ${c.ref} · ${money(c.amount)}`;
    if (c.kind === 'reschedule') return `Delivery change asked · ${c.ref}`;
    if (c.kind === 'mail') return `${c.sub.split(' · ')[0]} · ${c.ref}`;
    if (c.kind === 'accept') return `Price ready · ${c.ref}${c.amount != null ? ' · ' + money(c.amount) : ''}`;
    if (c.kind === 'delivery') return `Delivery ${c.delivery && c.delivery.date ? fmtDay(c.delivery.date) : ''} · ${c.ref} — acknowledge`;
    if (c.kind === 'ack') return `Additional charge · ${c.ref} · ${money(c.amount)}`;
    if (c.kind === 'ops') return `${c.ref} · next: ${c.next ? c.next.label : 'book the delivery'}`;
    return c.title || c.ref;
  }
  const fmtDay = (d) => { try { return new Date(d + 'T00:00:00Z').toLocaleDateString('en-GB', { day: 'numeric', month: 'short', timeZone: 'UTC' }); } catch (_) { return d; } };
  const titleFor = (audience) => audience === 'admin' ? 'Waiting on you' : audience.startsWith('client:') ? 'Your shipments' : 'Your bookings';

  // ── the minute's look ──
  let busy = false;
  async function tick() {
    if (!enabled() || busy) return { skipped: !enabled() ? 'off' : 'busy' };
    busy = true; const out = { audiences: 0, pushed: 0, sent: 0, failed: 0 };
    try {
      const audiences = new Set(['admin']);
      for (const s of db.prepare('SELECT role, clients FROM push_subscription').all()) { if (s.role === 'client' || s.role === 'partner') for (const c of JSON.parse(s.clients || '[]')) audiences.add(s.role + ':' + c); }
      for (const a of audiences) {
        const subs = subsFor(a); if (!subs.length) continue; out.audiences++;
        const cards = cardsFor(a); const ids = cards.map(c => c.id);
        const seen = new Set(db.prepare('SELECT card_id FROM push_seen WHERE audience = ?').all(a).map(r => r.card_id));
        const fresh = cards.filter(c => !seen.has(c.id) && !c.blocked);
        markSeen(a, ids);
        if (ids.length) db.prepare(`DELETE FROM push_seen WHERE audience = ? AND card_id NOT IN (${ids.map(() => '?').join(',')})`).run(a, ...ids); else db.prepare('DELETE FROM push_seen WHERE audience = ?').run(a);
        if (!fresh.length) continue;
        const body = fresh.length === 1 ? line(fresh[0]) : `${fresh.length} new: ${fresh.slice(0, 3).map(line).join(' · ')}${fresh.length > 3 ? ' …' : ''}`;
        const r = await sendTo(subs, { title: titleFor(a), body, url: '/go/', tag: 'queue' }); out.pushed++; out.sent += r.sent; out.failed += r.failed;
        db.prepare('INSERT INTO push_log (at, audience, title, body, sent, failed) VALUES (?,?,?,?,?,?)').run(now(), a, titleFor(a), body.slice(0, 300), r.sent, r.failed);
      }
    } catch (e) { L.warn('[go push] tick: ' + e.message); } finally { busy = false; }
    return out;
  }
  async function sendTo(subs, payload) {
    let sent = 0, failed = 0; const data = JSON.stringify(payload);
    for (const s of subs) {
      try { await webpush.sendNotification({ endpoint: s.endpoint, keys: JSON.parse(s.keys_json) }, data, { TTL: 3600, urgency: 'high' }); sent++; db.prepare('UPDATE push_subscription SET last_ok_at = ?, failures = 0 WHERE id = ?').run(now(), s.id); }
      catch (e) { failed++; const code = e && e.statusCode; if (code === 404 || code === 410) db.prepare('DELETE FROM push_subscription WHERE id = ?').run(s.id);   // the phone unsubscribed or the app was removed
        else { db.prepare('UPDATE push_subscription SET failures = failures + 1 WHERE id = ?').run(s.id); db.prepare('DELETE FROM push_subscription WHERE id = ? AND failures >= 20').run(s.id); } L.warn('[go push] send ' + (code || e.message)); }
    }
    return { sent, failed };
  }
  function start() { if (!enabled()) { L.log('[go push] off (VAPID keys not set)'); return; } setTimeout(tick, 20 * 1000); setInterval(tick, 60 * 1000).unref(); L.log('[go push] on — every minute'); }
  // a one-off notice to every VelOzity admin phone (the escalation layer, the agents' "tell")
  async function notifyAdmins(client, payload) { if (!enabled()) return { sent: 0, disabled: true }; const subs = db.prepare(`SELECT * FROM push_subscription WHERE role = 'admin'`).all(); return sendTo(subs, { title: payload.title, body: payload.body, url: payload.url || '/go/', tag: 'notice:' + (client || '') + ':' + Date.now() }); }
  return { mount, start, tick, enabled, cardsFor, sendTo, notifyAdmins };
};
