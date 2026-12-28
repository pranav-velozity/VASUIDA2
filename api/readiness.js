'use strict';
// readiness.js — vendor readiness for a plan week. For every supplier on the plan, one link listing their POs; the
// supplier gives the expected handover date per PO and confirms. Two chases, then the client is told (B39 evidence).
// Events on the spine: po.vendor_ready (event_at = when they confirmed; payload.handover = the date they gave),
// po.readiness_chased, po.readiness_escalated. A6 reads the confirmed date against the receipt; B39 counts confirmations.
// Nothing mails unless the client's `readiness` rule is on (0 off · 1 links on request · 2 links + chases by Pulse).
module.exports = function readiness(deps) {
  const { db, spine, BI, RULE, pulseFrom, recordOutbound, sendViaResend, parseEmailList, authenticateRequest, requireRole, requireInternalOrg, writeOpLimiter, curClient, log } = deps; const L = log || console;
  const crypto = require('crypto'); const str = (v) => String(v == null ? '' : v).trim(); const now = () => new Date().toISOString();
  const rule = (client, k, dflt) => { try { const v = RULE(client)[k]; return v == null ? dflt : Number(v); } catch (_) { return dflt; } };
  const level = (client) => rule(client, 'readiness', 0);
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  db.exec(`
    CREATE TABLE IF NOT EXISTS vendor_readiness (
      id INTEGER PRIMARY KEY AUTOINCREMENT, client_id TEXT NOT NULL, week_start TEXT NOT NULL, supplier TEXT NOT NULL, po TEXT NOT NULL,
      planned_units INTEGER DEFAULT 0, expected_handover TEXT, confirmed_at TEXT, confirmed_via TEXT, confirmed_by TEXT, note TEXT,
      chases INTEGER NOT NULL DEFAULT 0, last_chase_at TEXT, escalated_at TEXT, created_at TEXT NOT NULL, UNIQUE (client_id, week_start, po));
    CREATE TABLE IF NOT EXISTS vendor_readiness_link (
      token TEXT PRIMARY KEY, client_id TEXT NOT NULL, week_start TEXT NOT NULL, supplier TEXT NOT NULL, email TEXT, expires_at TEXT NOT NULL, created_at TEXT NOT NULL, opened_at TEXT, sent_at TEXT);
    CREATE INDEX IF NOT EXISTS idx_vr_week ON vendor_readiness(client_id, week_start);
  `);
  const planRows = (client, ws) => { const r = db.prepare('SELECT data FROM plans WHERE client_id = ? AND week_start = ?').get(client, ws); try { return r ? JSON.parse(r.data || '[]') : []; } catch (_) { return []; } };
  // rows for the week from the plan: one per PO, supplier from the plan; keeps confirmations already given
  function sync(client, ws) {
    const plan = planRows(client, ws); if (!plan.length) return { rows: 0 };
    const byPo = new Map(); for (const r of plan) { const po = str(r.po_number); if (!po) continue; const cur = byPo.get(po) || { po, supplier: str(r.supplier_name) || '(not stated)', units: 0, email: str(r.supplier_contact_email) || null }; cur.units += Number(r.target_qty) || 0; if (!cur.email && str(r.supplier_contact_email)) cur.email = str(r.supplier_contact_email); byPo.set(po, cur); }
    const ins = db.prepare(`INSERT INTO vendor_readiness (client_id, week_start, supplier, po, planned_units, created_at) VALUES (?,?,?,?,?,?) ON CONFLICT(client_id, week_start, po) DO UPDATE SET supplier = excluded.supplier, planned_units = excluded.planned_units`);
    const tx = db.transaction(() => { for (const r of byPo.values()) ins.run(client, ws, r.supplier, r.po, r.units, now()); }); tx();
    db.prepare(`DELETE FROM vendor_readiness WHERE client_id = ? AND week_start = ? AND po NOT IN (${[...byPo.keys()].map(() => '?').join(',') || "''"})`).run(client, ws, ...byPo.keys());
    return { rows: byPo.size, emails: Object.fromEntries([...byPo.values()].filter(r => r.email).map(r => [r.supplier, r.email])) };
  }
  const rowsFor = (client, ws) => db.prepare('SELECT * FROM vendor_readiness WHERE client_id = ? AND week_start = ? ORDER BY supplier, po').all(client, ws);
  function linkFor(client, ws, supplier, email, days) {
    const have = db.prepare('SELECT * FROM vendor_readiness_link WHERE client_id = ? AND week_start = ? AND supplier = ? AND expires_at > ? ORDER BY created_at DESC LIMIT 1').get(client, ws, supplier, now());
    if (have) return have;
    const token = crypto.randomBytes(24).toString('base64url'); db.prepare('INSERT INTO vendor_readiness_link (token, client_id, week_start, supplier, email, expires_at, created_at) VALUES (?,?,?,?,?,?,?)').run(token, client, ws, supplier, email || null, new Date(Date.now() + (days || 21) * 86400000).toISOString(), now());
    return db.prepare('SELECT * FROM vendor_readiness_link WHERE token = ?').get(token);
  }
  const apiBase = (req) => String(process.env.PUBLIC_API_URL || (req ? `${String(req.get('x-forwarded-proto') || req.protocol).split(',')[0]}://${req.get('host')}` : '')).replace(/\/+$/, '');
  const isoWeek = (ws) => { const d = new Date(ws + 'T00:00:00Z'); const t = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate())); const dn = t.getUTCDay() || 7; t.setUTCDate(t.getUTCDate() + 4 - dn); const y0 = new Date(Date.UTC(t.getUTCFullYear(), 0, 1)); return 'W' + String(Math.ceil(((t - y0) / 86400000 + 1) / 7)).padStart(2, '0'); };
  const fmtDay = (s) => s ? new Date(String(s).slice(0, 10) + 'T00:00:00Z').toLocaleDateString('en-AU', { weekday: 'short', day: 'numeric', month: 'short', timeZone: 'UTC' }) : '';

  // supplier page
  function page(tok, msg) {
    const rows = db.prepare('SELECT * FROM vendor_readiness WHERE client_id = ? AND week_start = ? AND supplier = ? ORDER BY po').all(tok.client_id, tok.week_start, tok.supplier);
    const monday = tok.week_start; const allDone = rows.length && rows.every(r => r.confirmed_at);
    const body = `<div class="card"><h1>${esc(tok.supplier)} — handover for ${isoWeek(monday)}</h1><div class="sub">Plan week starting ${fmtDay(monday)} · goods are due at the VelOzity hub by Monday 12:00 Shenzhen</div>
      ${msg ? `<div class="msg ${msg.ok ? 'ok' : 'err'}">${esc(msg.text)}</div>` : ''}
      <form method="post" action="${esc(apiBase() || '')}/readiness/confirm"><input type="hidden" name="token" value="${esc(tok.token)}">
      <table style="width:100%;border-collapse:collapse;margin-top:10px;font-size:13px"><thead><tr style="color:#6E6E73;font-size:11px;text-align:left"><th style="padding:6px 0">PO</th><th>Units</th><th>Handover date</th><th>Status</th></tr></thead><tbody>
      ${rows.map(r => `<tr style="border-top:.5px solid rgba(0,0,0,.08)"><td style="padding:8px 0;font-weight:600">${esc(r.po)}</td><td>${Number(r.planned_units || 0).toLocaleString('en-AU')}</td><td><input type="date" name="d_${esc(r.po)}" value="${esc((r.expected_handover || '').slice(0, 10))}" style="width:170px;margin:0;padding:7px 9px"></td><td style="font-size:12px;color:${r.confirmed_at ? '#1B7F3B' : '#6E6E73'}">${r.confirmed_at ? 'confirmed ' + fmtDay(r.confirmed_at) : 'not yet'}</td></tr>`).join('')}
      </tbody></table>
      <label>Anything we should know (optional)</label><textarea name="note" placeholder="Partial handover, a PO that will miss the week, a change of carrier…"></textarea>
      <button type="submit">${allDone ? 'Update the dates' : 'Confirm these handover dates'}</button></form></div>`;
    return `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Handover · ${esc(tok.supplier)}</title><style>
      :root{--brand:#990033;--dark:#1C1C1E;--mid:#6E6E73;--light:#AEAEB2;--line:rgba(0,0,0,.1)}*{box-sizing:border-box}body{margin:0;background:#F5F5F7;color:var(--dark);font:14px/1.5 -apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif}
      .wrap{max-width:720px;margin:0 auto;padding:24px 18px 48px}.card{background:#fff;border:.5px solid var(--line);border-radius:14px;padding:20px 22px;box-shadow:0 1px 2px rgba(0,0,0,.04),0 4px 12px rgba(0,0,0,.06)}
      h1{font-size:17px;margin:0 0 2px}.sub{font-size:11px;color:var(--light)}label{display:block;font-size:11px;font-weight:600;color:var(--mid);margin:12px 0 4px}input,textarea{padding:10px 11px;border:.5px solid var(--line);border-radius:9px;font:inherit;color:var(--dark);background:#fff}textarea{width:100%;min-height:64px}
      button{width:100%;margin-top:18px;padding:13px;border:0;border-radius:10px;background:var(--brand);color:#fff;font:600 14px inherit;cursor:pointer}.msg{margin-top:12px;padding:11px 13px;border-radius:9px;font-size:12px}.msg.ok{background:#E8F6EC;color:#1B7F3B}.msg.err{background:#FBEAEA;color:#B33F40}.foot{text-align:center;font-size:10px;color:var(--light);margin-top:18px}
    </style></head><body><div class="wrap">${body}<div class="foot">VelOzity Pinpoint · this link is for ${esc(tok.supplier)} and this week only</div></div></body></html>`;
  }
  function tokenOf(t) { const tok = db.prepare('SELECT * FROM vendor_readiness_link WHERE token = ?').get(str(t)); if (!tok) return { error: 'invalid' }; if (tok.expires_at < now()) return { error: 'expired' }; return { tok }; }
  function confirm(client, ws, po, handover, via, by, note) {
    const r = db.prepare('SELECT * FROM vendor_readiness WHERE client_id = ? AND week_start = ? AND po = ?').get(client, ws, po); if (!r) return null; const t = now();
    db.prepare('UPDATE vendor_readiness SET expected_handover = ?, confirmed_at = ?, confirmed_via = ?, confirmed_by = ?, note = COALESCE(?, note) WHERE id = ?').run(handover || null, t, via, by || null, note || null, r.id);
    try { if (spine) spine.emit('po.vendor_ready', { type: 'po', id: po, week: ws }, { client, event_at: t, source: via === 'link' ? 'vendor' : 'person', actor: by || r.supplier, payload: { supplier: r.supplier, handover: handover || null, note: note || null, first: !r.confirmed_at } }); } catch (_) {}
    return db.prepare('SELECT * FROM vendor_readiness WHERE id = ?').get(r.id);
  }
  // mail: the link to the supplier (ask), a chase, or the escalation to the client
  async function mailLink(client, ws, supplier, email, kind, req) {
    const link = linkFor(client, ws, supplier, email); const url = `${apiBase(req)}/readiness/${link.token}`; const wk = isoWeek(ws);
    const subject = kind === 'chase' ? `Reminder: handover dates for ${wk} — ${supplier}` : `Handover dates for ${wk} — ${supplier}`;
    const html = `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;color:#1C1C1E;font-size:14px;line-height:1.5"><p>Hello ${esc(supplier)},</p><p>${kind === 'chase' ? 'A reminder — we have not yet had your handover dates for' : 'Please confirm when each PO will be handed over to the VelOzity hub for'} plan week <b>${wk}</b> (starting ${fmtDay(ws)}). Goods are due by <b>Monday 12:00 Shenzhen</b>.</p><p><a href="${esc(url)}" style="display:inline-block;padding:11px 16px;border-radius:9px;background:#990033;color:#fff;font-weight:600;text-decoration:none">Confirm handover dates</a></p><p style="font-size:12px;color:#6E6E73">The link is unique to ${esc(supplier)} and this week.</p></div>`;
    const from = (typeof pulseFrom === 'function' ? pulseFrom() : null) || process.env.PULSE_EMAIL_FROM || 'pulseAI@velozity.au'; let cfg = {}; try { cfg = BI.mailCfg(client) || {}; } catch (_) {}
    const cc = parseEmailList(cfg.internal_to || '');
    const r = await sendViaResend({ from, to: [email], cc, subject, html, text: `${subject}\n\n${url}` }); try { if (recordOutbound) recordOutbound({ client, to: [email], subject, kind: 'readiness_' + kind }); } catch (_) {}
    db.prepare('UPDATE vendor_readiness_link SET sent_at = ? WHERE token = ?').run(now(), link.token);
    if (kind === 'chase') { db.prepare('UPDATE vendor_readiness SET chases = chases + 1, last_chase_at = ? WHERE client_id = ? AND week_start = ? AND supplier = ? AND confirmed_at IS NULL').run(now(), client, ws, supplier);
      for (const row of db.prepare('SELECT po FROM vendor_readiness WHERE client_id = ? AND week_start = ? AND supplier = ? AND confirmed_at IS NULL').all(client, ws, supplier)) { try { spine.emit('po.readiness_chased', { type: 'po', id: row.po, week: ws }, { client, source: 'pulse', actor: 'pinpoint', payload: { supplier, email } }); } catch (_) {} } }
    return { ok: true, id: r && r.id, url };
  }
  async function escalate(client, ws, supplier, req) {
    const rows = db.prepare('SELECT * FROM vendor_readiness WHERE client_id = ? AND week_start = ? AND supplier = ? AND confirmed_at IS NULL').all(client, ws, supplier); if (!rows.length) return { skipped: 'nothing open' };
    let cfg = {}; try { cfg = BI.mailCfg(client) || {}; } catch (_) {} const to = parseEmailList(cfg.client_to || ''); const cc = parseEmailList(cfg.internal_to || '');
    const wk = isoWeek(ws); const subject = `${wk}: ${supplier} has not confirmed handover for ${rows.length} PO${rows.length === 1 ? '' : 's'}`;
    const html = `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;color:#1C1C1E;font-size:14px;line-height:1.5"><p>After two reminders, <b>${esc(supplier)}</b> has not confirmed handover dates for plan week ${wk}:</p><ul>${rows.map(r => `<li>${esc(r.po)} · ${Number(r.planned_units || 0).toLocaleString('en-AU')} units</li>`).join('')}</ul><p>Readiness and handover service levels for these POs lapse until the vendor confirms. Could you nudge them from your side?</p></div>`;
    const from = (typeof pulseFrom === 'function' ? pulseFrom() : null) || process.env.PULSE_EMAIL_FROM || 'pulseAI@velozity.au'; const t = now();
    if (to.length) { await sendViaResend({ from, to, cc, subject, html, text: subject }); try { if (recordOutbound) recordOutbound({ client, to, subject, kind: 'readiness_escalation' }); } catch (_) {} }
    db.prepare('UPDATE vendor_readiness SET escalated_at = ? WHERE client_id = ? AND week_start = ? AND supplier = ? AND confirmed_at IS NULL').run(t, client, ws, supplier);
    for (const r of rows) { try { spine.emit('po.readiness_escalated', { type: 'po', id: r.po, week: ws }, { client, event_at: t, source: 'pulse', actor: 'pinpoint', payload: { supplier, to: to.length, chases: r.chases } }); } catch (_) {} }
    return { ok: true, pos: rows.length, mailed: to.length > 0 };
  }
  function summary(client, ws) {
    const rows = rowsFor(client, ws); const by = new Map();
    for (const r of rows) { const s = by.get(r.supplier) || { supplier: r.supplier, pos: 0, confirmed: 0, units: 0, chases: 0, escalated: false, email: null, rows: [] }; s.pos++; if (r.confirmed_at) s.confirmed++; s.units += r.planned_units || 0; s.chases = Math.max(s.chases, r.chases || 0); if (r.escalated_at) s.escalated = true; s.rows.push(r); by.set(r.supplier, s); }
    const links = db.prepare('SELECT supplier, email, sent_at, opened_at FROM vendor_readiness_link WHERE client_id = ? AND week_start = ? AND expires_at > ? ORDER BY created_at').all(client, ws, now());
    for (const l of links) { const s = by.get(l.supplier); if (s) { s.email = l.email || s.email; s.sent_at = l.sent_at || s.sent_at; s.opened_at = l.opened_at || s.opened_at; } }
    return { week_start: ws, level: level(client), suppliers: [...by.values()], pos: rows.length, confirmed: rows.filter(r => r.confirmed_at).length };
  }
  function mount(app) {
    const staff = [authenticateRequest, requireRole(['admin', 'supplier', 'api'])];
    app.get('/readiness', ...staff, (req, res) => { const c = curClient(); const ws = str(req.query.week).slice(0, 10); if (!ws) return res.status(400).json({ error: 'week' }); sync(c, ws); res.json(summary(c, ws)); });
    app.post('/readiness/send', ...staff, writeOpLimiter, async (req, res) => { try { const c = curClient(); const b = req.body || {}; const ws = str(b.week).slice(0, 10); const S = sync(c, ws); const out = [];
      for (const sup of (Array.isArray(b.suppliers) ? b.suppliers : Object.keys(S.emails || {}))) { const email = str(b.emails && b.emails[sup]) || (S.emails || {})[sup]; if (!email) { out.push({ supplier: sup, skipped: 'no email' }); continue; } try { out.push({ supplier: sup, ...(await mailLink(c, ws, sup, email, b.kind === 'chase' ? 'chase' : 'ask', req)) }); } catch (e) { out.push({ supplier: sup, error: e.message }); } }
      res.json({ ok: true, sent: out }); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
    app.post('/readiness/escalate', ...staff, writeOpLimiter, async (req, res) => { try { const b = req.body || {}; res.json(await escalate(curClient(), str(b.week).slice(0, 10), str(b.supplier), req)); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
    app.post('/readiness/confirm-internal', ...staff, writeOpLimiter, (req, res) => { const b = req.body || {}; const r = confirm(curClient(), str(b.week).slice(0, 10), str(b.po), str(b.handover).slice(0, 10) || null, 'internal', (req.auth && req.auth.userId) || null, str(b.note) || null); if (!r) return res.status(404).json({ error: 'not_found' }); res.json({ ok: true, row: r }); });
    app.get('/readiness/link', ...staff, (req, res) => { const c = curClient(); const ws = str(req.query.week).slice(0, 10), sup = str(req.query.supplier); if (!ws || !sup) return res.status(400).json({ error: 'week, supplier' }); const l = linkFor(c, ws, sup, null); res.json({ url: `${apiBase(req)}/readiness/${l.token}` }); });
    // the supplier's page (no login)
    app.get('/readiness/:token', (req, res) => { const r = tokenOf(req.params.token); if (r.error) return res.status(404).send('<p style="font-family:sans-serif;padding:40px">This link is no longer valid. Ask VelOzity for a new one.</p>'); db.prepare('UPDATE vendor_readiness_link SET opened_at = COALESCE(opened_at, ?) WHERE token = ?').run(now(), r.tok.token); res.type('html').send(page(r.tok)); });
    app.post('/readiness/confirm', require('express').urlencoded({ extended: false }), writeOpLimiter, (req, res) => {
      const b = req.body || {}; const r = tokenOf(b.token); if (r.error) return res.status(404).send('<p style="font-family:sans-serif;padding:40px">This link is no longer valid.</p>');
      const tok = r.tok; let n = 0; const note = str(b.note).slice(0, 400) || null;
      for (const row of db.prepare('SELECT po FROM vendor_readiness WHERE client_id = ? AND week_start = ? AND supplier = ?').all(tok.client_id, tok.week_start, tok.supplier)) { const d = str(b['d_' + row.po]).slice(0, 10); if (/^\d{4}-\d{2}-\d{2}$/.test(d)) { confirm(tok.client_id, tok.week_start, row.po, d, 'link', tok.supplier, note); n++; } }
      res.type('html').send(page(tok, n ? { ok: true, text: `Thank you — ${n} PO${n === 1 ? '' : 's'} confirmed.` } : { ok: false, text: 'Enter a handover date for at least one PO.' }));
    });
  }
  return { mount, sync, summary, confirm, mailLink, escalate, level };
};
