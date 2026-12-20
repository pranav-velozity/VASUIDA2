// Pulse usage meter — every model call recorded with its tokens and an estimated cost, so the
// cost work can be measured rather than guessed, and admins can see what Pulse spends.
//
//   record({ feature, model, usage, userId, client, ms })   called after each messages.create
//   wrap(anthropicClient)                                   records calls made outside /pulse/chat
//                                                           (finance insights, reports…) as 'other'
//   GET /pulse/usage?days=30   (VelOzity admins)            → { today, days:[{day, usd, calls, in, out, cache_read…}],
//                                                              by_feature:[…], by_model:[…] }
//
// Prices are USD per million tokens and can be overridden with PULSE_PRICES, e.g.
//   {"claude-sonnet-4-6":{"in":3,"out":15,"cw":3.75,"cr":0.3}}
'use strict';

const DEFAULT_PRICES = {
  'claude-sonnet-4-6': { in: 3, out: 15, cw: 3.75, cr: 0.30 },
  'claude-sonnet-4-5': { in: 3, out: 15, cw: 3.75, cr: 0.30 },
  'claude-haiku-4-5': { in: 1, out: 5, cw: 1.25, cr: 0.10 },
  'claude-opus-4-1': { in: 15, out: 75, cw: 18.75, cr: 1.50 },
};
function prices() {
  let o = {}; try { o = JSON.parse(process.env.PULSE_PRICES || '{}'); } catch (_) {}
  return Object.assign({}, DEFAULT_PRICES, o);
}
function priceFor(model) {
  const p = prices(); if (p[model]) return p[model];
  const k = Object.keys(p).find(x => String(model || '').startsWith(x.replace(/-\d+$/, ''))); if (k) return p[k];
  return /haiku/i.test(model) ? p['claude-haiku-4-5'] : /opus/i.test(model) ? p['claude-opus-4-1'] : p['claude-sonnet-4-6'];
}
function cost(model, u) {
  const p = priceFor(model);
  return ((u.in || 0) * p.in + (u.out || 0) * p.out + (u.cw || 0) * p.cw + (u.cr || 0) * p.cr) / 1e6;
}

module.exports = function install(deps) {
  const { app, db, authenticateRequest, requireRole, requireInternalOrg, log = console, now = () => Date.now() } = deps;
  db.exec(`
    CREATE TABLE IF NOT EXISTS pulse_usage (
      id        INTEGER PRIMARY KEY AUTOINCREMENT,
      at        TEXT NOT NULL,
      day       TEXT NOT NULL,              -- YYYY-MM-DD in Australia/Sydney
      feature   TEXT NOT NULL,              -- chat | insights | meeting | meeting_summary | email | eval | other
      model     TEXT NOT NULL,
      client_id TEXT,
      user_id   TEXT,
      in_tokens INTEGER NOT NULL DEFAULT 0,
      out_tokens INTEGER NOT NULL DEFAULT 0,
      cache_write INTEGER NOT NULL DEFAULT 0,
      cache_read INTEGER NOT NULL DEFAULT 0,
      usd       REAL NOT NULL DEFAULT 0,
      ms        INTEGER
    );
    CREATE INDEX IF NOT EXISTS idx_pulse_usage_day ON pulse_usage(day);
  `);
  try { db.exec('ALTER TABLE pulse_usage ADD COLUMN who TEXT'); } catch (_) {}   // Drop B7: client | partner | velozity | api | system — who was served
  const sydDay = (t) => new Intl.DateTimeFormat('en-CA', { timeZone: 'Australia/Sydney', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date(t));
  const ins = db.prepare(`INSERT INTO pulse_usage (at, day, feature, model, client_id, user_id, in_tokens, out_tokens, cache_write, cache_read, usd, ms, who) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`);

  // who was served: the caller says (meta.who); else an API key is 'api', a job 'system'
  const whoOf = (o) => o.who ? String(o.who).slice(0, 12) : (/^apikey:/.test(String(o.userId || '')) ? 'api' : (!o.userId || /job|cron|system/i.test(String(o.userId))) ? 'system' : null);
  function record(o) {
    try {
      const u = o.usage || {};
      const t = { in: Number(u.input_tokens) || 0, out: Number(u.output_tokens) || 0, cw: Number(u.cache_creation_input_tokens) || 0, cr: Number(u.cache_read_input_tokens) || 0 };
      const usd = cost(o.model, t);
      ins.run(new Date(now()).toISOString(), sydDay(now()), String(o.feature || 'other').slice(0, 40), String(o.model || '').slice(0, 60), o.client ? String(o.client).slice(0, 40) : null, o.userId ? String(o.userId).slice(0, 80) : null, t.in, t.out, t.cw, t.cr, usd, o.ms != null ? Math.round(o.ms) : null, whoOf(o));
      return usd;
    } catch (e) { log.warn('[pulse usage] record failed: ' + (e && e.message)); return 0; }
  }
  // Calls made through the shared client but not by /pulse/chat (which records itself with a
  // feature name) are tagged 'other'. /pulse/chat sets _pulseFeature on the request options.
  function wrap(client) {
    if (!client || !client.messages || client.messages.__metered) return client;
    const orig = client.messages.create.bind(client.messages);
    client.messages.create = async function (params, options) {
      const t0 = now(); const feature = (options && options._pulseFeature) || 'other';
      const meta = (options && options._pulseMeta) || {};
      const opts = options ? Object.assign({}, options) : undefined; if (opts) { delete opts._pulseFeature; delete opts._pulseMeta; }
      const r = await orig(params, opts && Object.keys(opts).length ? opts : undefined);
      if (r && r.usage) record({ feature, model: params && params.model, usage: r.usage, client: meta.client, userId: meta.userId, who: meta.who, ms: now() - t0 });
      return r;
    };
    client.messages.__metered = true;
    return client;
  }

  const gate = [authenticateRequest, requireRole(['admin']), requireInternalOrg];
  app.get('/pulse/usage', ...gate, (req, res) => {
    const days = Math.min(90, Math.max(1, Number(req.query.days) || 30));
    const since = sydDay(now() - (days - 1) * 86400000);
    const sum = 'SUM(usd) usd, COUNT(*) calls, SUM(in_tokens) in_tokens, SUM(out_tokens) out_tokens, SUM(cache_write) cache_write, SUM(cache_read) cache_read';
    const byDay = db.prepare(`SELECT day, ${sum} FROM pulse_usage WHERE day >= ? GROUP BY day ORDER BY day`).all(since);
    const byFeature = db.prepare(`SELECT feature, ${sum} FROM pulse_usage WHERE day >= ? GROUP BY feature ORDER BY usd DESC`).all(since);
    const byModel = db.prepare(`SELECT model, ${sum} FROM pulse_usage WHERE day >= ? GROUP BY model ORDER BY usd DESC`).all(since);
    const today = db.prepare(`SELECT ${sum} FROM pulse_usage WHERE day = ?`).get(sydDay(now())) || {};
    const total = byDay.reduce((s, d) => s + (d.usd || 0), 0);
    const r2 = (v) => Math.round((v || 0) * 10000) / 10000;
    const shape = (r) => ({ ...r, usd: r2(r.usd), cache_hit: (r.in_tokens + r.cache_read + r.cache_write) ? Math.round(100 * (r.cache_read || 0) / ((r.in_tokens || 0) + (r.cache_read || 0) + (r.cache_write || 0))) : 0 });
    res.json({ ok: true, days, since, today: shape({ ...today, usd: today.usd || 0 }), total_usd: r2(total), avg_per_day_usd: r2(total / days), by_day: byDay.map(shape), by_feature: byFeature.map(shape), by_model: byModel.map(shape), prices: prices() });
  });

  // ── Drop B7: usage per client for a month — the cost side (Pulse USD by who was served, voice) and the
  // activity side (Go decisions, API calls, Pulse via API) in one place, for VelOzity admins only. ──
  app.get('/finance/usage', ...gate, (req, res) => {
    const month = /^\d{4}-\d{2}$/.test(String(req.query.month || '')) ? String(req.query.month) : sydDay(now()).slice(0, 7);
    const from = month + '-01', to = month + '-31';
    const r2 = (v) => Math.round((v || 0) * 100) / 100;
    const clients = Object.fromEntries(db.prepare('SELECT id, name FROM client').all().map(c => [c.id, { client: c.id, name: c.name || c.id, pulse_usd: 0, pulse_calls: 0, by_who: {}, by_feature: {}, voice_stt_min: 0, voice_tts_chars: 0, go_decisions: 0, api_calls: 0, pulse_api_calls: 0 }]));
    const row = (c) => clients[c] || (clients[c] = { client: c || '—', name: c || 'Unattributed', pulse_usd: 0, pulse_calls: 0, by_who: {}, by_feature: {}, voice_stt_min: 0, voice_tts_chars: 0, go_decisions: 0, api_calls: 0, pulse_api_calls: 0 });
    for (const u of db.prepare(`SELECT client_id, who, feature, SUM(usd) usd, COUNT(*) calls FROM pulse_usage WHERE day BETWEEN ? AND ? GROUP BY client_id, who, feature`).all(from, to)) {
      const c = row(u.client_id); c.pulse_usd += u.usd || 0; c.pulse_calls += u.calls || 0; const w = u.who || 'velozity'; c.by_who[w] = r2((c.by_who[w] || 0) + (u.usd || 0)); c.by_feature[u.feature] = r2((c.by_feature[u.feature] || 0) + (u.usd || 0));
    }
    try { for (const v of db.prepare(`SELECT client_id, SUM(stt_seconds) s, SUM(tts_chars) ch FROM pulse_voice_log WHERE day BETWEEN ? AND ? GROUP BY client_id`).all(from, to)) { const c = row(v.client_id); c.voice_stt_min = r2((v.s || 0) / 60); c.voice_tts_chars = v.ch || 0; } } catch (_) {}
    try { for (const g of db.prepare(`SELECT client_id, COUNT(*) n FROM go_usage WHERE day BETWEEN ? AND ? GROUP BY client_id`).all(from, to)) row(g.client_id).go_decisions = g.n; } catch (_) {}
    try { for (const a of db.prepare(`SELECT client_id, COUNT(*) n, SUM(CASE WHEN path LIKE '/v1/pulse/ask%' THEN 1 ELSE 0 END) p FROM api_request_log WHERE substr(at, 1, 7) = ? AND path LIKE '/v1/%' GROUP BY client_id`).all(month)) { const c = row(a.client_id); c.api_calls = a.n; c.pulse_api_calls = a.p || 0; } } catch (_) {}
    const list = Object.values(clients).map(c => ({ ...c, pulse_usd: r2(c.pulse_usd) })).filter(c => c.pulse_calls || c.voice_stt_min || c.go_decisions || c.api_calls || c.client !== '—').sort((a, b) => b.pulse_usd - a.pulse_usd || a.client.localeCompare(b.client));
    const months = [...new Set([...db.prepare('SELECT DISTINCT substr(day, 1, 7) m FROM pulse_usage').all().map(x => x.m), sydDay(now()).slice(0, 7)])].sort().reverse().slice(0, 12);
    res.json({ ok: true, month, months, clients: list, total_usd: r2(list.reduce((s, c) => s + c.pulse_usd, 0)) });
  });

  return { record, wrap, cost, priceFor, prices };
};
