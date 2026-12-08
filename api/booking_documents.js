/* ── Pinpoint bookings: the documents a shipment needs, and who has sent them ──
   At confirmation each pickup (supplier) gets a checklist drawn from mode × product type × destination,
   and a link to upload against it — no login, 30 days, reusable until the sailing. VelOzity and the
   client see status on the booking and on the timeline ("documents 3 of 5"), can upload on a
   supplier's behalf, waive a document, or accept one. Files live in R2 (private) and are served
   through short-lived signed links; nothing is stored on the app server.

   Tables
     booking_document  one row per booking × pickup × document
   Routes (mounted under /bookings; supplier pages are token-only and must precede /:id)
     GET  /supplier?token=            the supplier's checklist page (HTML)
     POST /supplier                   multipart upload from that page (token, doc_id, file)
     GET  /:id/documents              status + signed download links (client or VelOzity)
     POST /:id/documents/:docId/upload   multipart, client or VelOzity
     POST /:id/documents/:docId/waive    VelOzity: { reason }
     POST /:id/documents/:docId/accept   VelOzity
     POST /:id/documents/:docId/reset    VelOzity: back to missing
     POST /:id/documents/request         (re)send the supplier links; returns the links
   Internals: ensure(client, b) creates the checklist; summary(client, bookingId) → counts for timelines  */
'use strict';

module.exports = function ({ express, db, authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog, curClient, log, r2, mail, mailCfg, makeToken, appBase, apiBase, pageShell, esc, addrLine, event, load, forClient }) {
  const multer = require('multer');
  const upload = multer({ storage: multer.memoryStorage(), limits: { fileSize: 15 * 1024 * 1024, files: 1 } });
  db.exec(`
    CREATE TABLE IF NOT EXISTS booking_document (
      id TEXT PRIMARY KEY, booking_id TEXT NOT NULL, client_id TEXT NOT NULL, pickup_id TEXT, supplier_name TEXT,
      doc_key TEXT NOT NULL, label TEXT NOT NULL, hint TEXT, required INTEGER NOT NULL DEFAULT 1,
      status TEXT NOT NULL DEFAULT 'missing', file_key TEXT, file_name TEXT, size INTEGER, content_type TEXT,
      uploaded_at TEXT, uploaded_by TEXT, accepted_at TEXT, accepted_by TEXT, waived_at TEXT, waived_by TEXT, waived_reason TEXT,
      created_at TEXT NOT NULL DEFAULT (datetime('now')), updated_at TEXT NOT NULL DEFAULT (datetime('now'))
    );
    CREATE INDEX IF NOT EXISTS ix_booking_document ON booking_document(client_id, booking_id);
    CREATE UNIQUE INDEX IF NOT EXISTS ux_booking_document ON booking_document(booking_id, pickup_id, doc_key);
  `);
  const str = (v) => (v === null || v === undefined) ? '' : String(v).trim();
  const now = () => new Date().toISOString();
  const id = (p) => p + '_' + require('crypto').randomBytes(8).toString('hex');

  // ── which documents, by what is moving ──
  // Base set for any commercial import into Australia; sea adds the quarantine packing declaration and (when
  // timber packaging is possible) a fumigation certificate; product families add theirs. VelOzity can add
  // or waive per booking. Keys are stable so the same document is recognised across bookings.
  const DOCS = {
    commercial_invoice: ['Commercial invoice', 'values, currency, Incoterm, consignee — what customs is assessed on'],
    packing_list: ['Packing list', 'cartons, weights and dimensions per line; matches the invoice'],
    certificate_of_origin: ['Certificate of origin', 'for the free-trade rate (ChAFTA, AANZFTA…); without it full duty applies'],
    packing_declaration: ['Packing declaration', 'Australian quarantine: what the goods are packed in, timber or not'],
    fumigation_certificate: ['Fumigation certificate', 'only if timber packaging / pallets are used'],
    bill_of_lading: ['Bill of lading / air waybill', 'issued by the carrier; the partner supplies it'],
    msds: ['Safety data sheet (SDS)', 'for chemicals, aerosols, batteries, supplements'],
    import_permit: ['Import permit', 'food, supplements and some animal/plant products need one before arrival'],
    conformity: ['Declaration of conformity', 'electrical and electronic goods — Australian safety / EMC'],
    test_report: ['Test report', 'toys, children’s products, cosmetics'],
  };
  const FAMILY = { apparel: ['dress', 'top', 'knit', 'outerwear', 'bottoms', 'swim', 'active'], footwear: ['shoes'], accessories: ['bag', 'accessory'], other: ['other'] };
  function checklistFor(b) {
    const types = new Set((b.lines || []).map(l => str(l.product_type).toLowerCase() || 'other')); const text = (b.lines || []).map(l => `${l.description || ''} ${l.sku_code || ''}`).join(' ').toLowerCase() + ' ' + str(b.notes).toLowerCase();
    const want = [['commercial_invoice', 1], ['packing_list', 1], ['certificate_of_origin', 1]];
    if (b.mode === 'Sea') { want.push(['packing_declaration', 1]); want.push(['fumigation_certificate', /timber|pallet|wood|crate/.test(text) ? 1 : 0]); }
    if (/battery|aerosol|chemical|supplement|vitamin|protein|cosmetic|perfume|fragrance|candle/.test(text)) want.push(['msds', 1]);
    if (/food|supplement|vitamin|protein|seed|plant|leather|fur|wool/.test(text)) want.push(['import_permit', /food|supplement|vitamin|protein|seed|plant/.test(text) ? 1 : 0]);
    if (/electr|charger|cable|lamp|light|appliance|device|headphone|speaker/.test(text)) want.push(['conformity', 1]);
    if (/toy|kids|children|baby|infant|cosmetic/.test(text)) want.push(['test_report', 1]);
    return want.map(([k, req]) => ({ key: k, label: DOCS[k][0], hint: DOCS[k][1], required: req }));
  }
  // create the checklist rows for every pickup (idempotent; keeps what exists)
  function ensure(client, b) {
    const want = checklistFor(b); let made = 0;
    const ins = db.prepare(`INSERT OR IGNORE INTO booking_document (id, booking_id, client_id, pickup_id, supplier_name, doc_key, label, hint, required) VALUES (?,?,?,?,?,?,?,?,?)`);
    for (const p of b.pickups || []) for (const d of want) { const r = ins.run(id('doc'), b.id, client, p.id, (p.address && (p.address.name || p.address.company)) || null, d.key, d.label, d.hint, d.required); made += r.changes; }
    return made;
  }
  function rows(client, bookingId) { return db.prepare('SELECT d.* FROM booking_document d LEFT JOIN booking_pickup p ON p.id = d.pickup_id AND p.client_id = d.client_id WHERE d.client_id = ? AND d.booking_id = ? ORDER BY COALESCE(p.seq, 999), d.pickup_id, d.required DESC, d.created_at, d.id').all(client, bookingId); }
  function summary(client, bookingId) {
    const r = rows(client, bookingId); if (!r.length) return null;
    const req = r.filter(x => x.required); const done = req.filter(x => ['uploaded', 'accepted', 'waived'].includes(x.status)).length;
    return { required: req.length, done, missing: req.length - done, complete: req.length > 0 && done === req.length, optional_uploaded: r.filter(x => !x.required && ['uploaded', 'accepted'].includes(x.status)).length, by_pickup: Object.values(r.reduce((a, x) => { const k = x.pickup_id || '-'; const o = a[k] || (a[k] = { pickup_id: x.pickup_id, supplier_name: x.supplier_name, required: 0, done: 0 }); if (x.required) { o.required++; if (['uploaded', 'accepted', 'waived'].includes(x.status)) o.done++; } return a; }, {})) };
  }

  // ── storage ──
  // R2_FAKE=1 keeps files in memory (test harness only); production needs R2_ENDPOINT + keys + R2_BUCKET_NAME
  const FAKE = process.env.R2_FAKE === '1' ? new Map() : null;
  const r2ok = () => !!FAKE || !!(r2 && r2.client && r2.bucket && process.env.R2_ENDPOINT);
  async function put(key, buf, type) { if (FAKE) { FAKE.set(key, { buf, type }); return; } await r2.client.send(new r2.PutObjectCommand({ Bucket: r2.bucket, Key: key, Body: buf, ContentType: type || 'application/octet-stream' })); }
  async function link(key, name) { if (FAKE) return 'fake://' + key; try { return await r2.getSignedUrl(r2.client, new r2.GetObjectCommand({ Bucket: r2.bucket, Key: key, ResponseContentDisposition: `attachment; filename="${String(name || 'document').replace(/[^\w. -]/g, '_')}"` }), { expiresIn: 900 }); } catch (_) { return null; } }
  const ALLOWED = /^(application\/pdf|image\/(jpeg|png|webp|heic)|application\/vnd\.openxmlformats-officedocument\.(spreadsheetml\.sheet|wordprocessingml\.document)|application\/vnd\.ms-excel|application\/msword)$/;
  async function storeUpload(client, doc, file, by) {
    if (!file || !file.buffer || !file.buffer.length) return { error: 'No file received.' };
    if (!ALLOWED.test(file.mimetype)) return { error: 'PDF, images, Word or Excel only.' };
    if (!r2ok()) return { error: 'Document storage is not configured on the server (R2).' };
    const ext = (file.originalname.match(/\.[a-z0-9]{2,5}$/i) || [''])[0].toLowerCase(); const key = `bookings/${client}/${doc.booking_id}/${doc.pickup_id || 'all'}/${doc.doc_key}_${Date.now()}${ext}`;
    await put(key, file.buffer, file.mimetype);
    db.prepare(`UPDATE booking_document SET status = 'uploaded', file_key = ?, file_name = ?, size = ?, content_type = ?, uploaded_at = ?, uploaded_by = ?, accepted_at = NULL, accepted_by = NULL, waived_at = NULL, waived_by = NULL, waived_reason = NULL, updated_at = ? WHERE id = ?`).run(key, str(file.originalname).slice(0, 200), file.size, file.mimetype, now(), by, now(), doc.id);
    return { ok: true, key };
  }
  async function withLinks(client, list) { return Promise.all(list.map(async d => ({ ...d, file_key: undefined, download_url: d.file_key ? await link(d.file_key, d.file_name) : null }))); }

  // ── the supplier's link ──
  function supplierLinks(client, b, req) { const out = []; for (const p of b.pickups || []) { const t = makeToken(client, b.id, 'supplier_docs:' + p.id, 30); out.push({ pickup_id: p.id, supplier_name: (p.address && (p.address.name || p.address.company)) || 'Pickup', email: p.address && p.address.contact_email || null, url: apiBase(req) + '/bookings/supplier?token=' + t }); } return out; }
  async function requestDocs(client, b, req, who) {
    ensure(client, b); const links = supplierLinks(client, b, req); const cfg = mailCfg(client); const sent = [];
    for (const l of links) {
      const docs = rows(client, b.id).filter(d => d.pickup_id === l.pickup_id && d.required);
      const body = `<p style="font-size:13px;margin:0 0 10px;">${esc(l.supplier_name)}, VelOzity is collecting goods from you for booking <b>${esc(b.ref)}</b> (ready ${esc((b.pickups.find(p => p.id === l.pickup_id) || {}).ready_date || b.goods_ready_date || 'tbc')}). Please upload the shipping documents below before the goods leave — the link needs no login and works until the sailing.</p><ul style="margin:0 0 12px 18px;padding:0;font-size:13px;">${docs.map(d => `<li><b>${esc(d.label)}</b> <span style="color:#6E6E73;">— ${esc(d.hint || '')}</span></li>`).join('')}</ul><p><a href="${esc(l.url)}" style="display:inline-block;background:#1C1C1E;color:#fff;text-decoration:none;padding:10px 16px;border-radius:9px;font-weight:600;font-size:13px;">Upload documents</a></p>`;
      const r = l.email ? await mail(l.email, `Documents needed for ${b.ref} — ${l.supplier_name}`, pageShellMail(`${b.ref} — shipping documents`, body), `Upload documents for ${b.ref}: ${l.url}`, client) : { skipped: true, reason: 'no supplier e-mail on the address' };
      sent.push({ ...l, mail: r.id ? 'sent' : r.skipped ? 'skipped: ' + r.reason : 'failed' });
    }
    if (cfg.internal_to) await mail(cfg.internal_to, `Document links for ${b.ref}`, pageShellMail(`${b.ref} — supplier document links`, `<p style="font-size:13px;">Sent at ${esc(now().slice(0, 16).replace('T', ' '))}. Forward a link if the supplier did not get it.</p><ul style="font-size:12px;">${sent.map(x => `<li><b>${esc(x.supplier_name)}</b> — ${esc(x.mail)}<br><a href="${esc(x.url)}">${esc(x.url)}</a></li>`).join('')}</ul>`), `Document links for ${b.ref}`, client);
    event(client, b.id, who || { user: null, role: 'system' }, b.status, b.status, `document links sent: ${sent.map(x => x.supplier_name + ' ' + x.mail).join('; ')}`);
    return sent;
  }
  const pageShellMail = (title, body) => `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;color:#1C1C1E;max-width:640px;"><div style="font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:#990033;font-weight:700;margin-bottom:8px;">VelOzity Pinpoint · Documents</div><h2 style="font-size:17px;margin:0 0 12px;">${esc(title)}</h2>${body}<p style="font-size:11px;color:#8E8E93;margin-top:18px;">Sent by Pinpoint. Reply to your VelOzity contact, not to this address.</p></div>`;

  const router = express.Router();
  function supplierLookup(t) { const tok = db.prepare('SELECT * FROM booking_token WHERE token = ? AND purpose LIKE ?').get(str(t), 'supplier_docs:%'); if (!tok) return { error: 'invalid' }; if (tok.expires_at < now()) return { error: 'expired' }; const b = load(tok.client_id, tok.booking_id); if (!b) return { error: 'invalid' }; return { tok, b, pickup_id: tok.purpose.split(':')[1] }; }
  function supplierPage(look, note) {
    const { b, pickup_id, tok } = look; const p = b.pickups.find(x => x.id === pickup_id) || b.pickups[0] || {}; const docs = rows(b.client_id, b.id).filter(d => d.pickup_id === p.id);
    const pill = (d) => d.status === 'accepted' ? '<span style="color:#4A6A00;font-weight:600">✓ accepted</span>' : d.status === 'uploaded' ? `<span style="color:#4A6A00;font-weight:600">✓ received</span> <span class="muted">${esc(d.file_name || '')}</span>` : d.status === 'waived' ? '<span class="muted">not needed</span>' : d.required ? '<span style="color:#990033;font-weight:600">needed</span>' : '<span class="muted">if you have it</span>';
    const list = docs.map(d => `<tr><td><b>${esc(d.label)}</b><div class="muted">${esc(d.hint || '')}</div><div style="margin-top:4px">${pill(d)}</div></td><td style="width:260px">${d.status === 'waived' ? '' : `<form method="post" action="${esc(apiBase() + '/bookings/supplier')}" enctype="multipart/form-data"><input type="hidden" name="token" value="${esc(tok.token)}"><input type="hidden" name="doc_id" value="${esc(d.id)}"><input type="file" name="file" accept=".pdf,.jpg,.jpeg,.png,.webp,.xlsx,.docx" required style="margin-top:0"><button type="submit" style="margin-top:6px;padding:8px 14px;font-size:12px">${d.status === 'uploaded' || d.status === 'accepted' ? 'Replace' : 'Upload'}</button></form>`}</td></tr>`).join('');
    const req = docs.filter(d => d.required), done = req.filter(d => ['uploaded', 'accepted', 'waived'].includes(d.status)).length;
    return pageShell(b.ref, `<div class="card"><h1>${esc(b.ref)} — shipping documents</h1><p class="muted">${esc((p.address && p.address.name) || 'Pickup')} · goods ready ${esc(p.ready_date || b.goods_ready_date || 'tbc')} · ${esc(b.mode)}${b.load_type ? ' · ' + esc(b.load_type) : ''} · ${(b.units || 0).toLocaleString()} units</p>
      <p style="font-size:13px"><b>${done} of ${req.length}</b> required documents received${done === req.length && req.length ? ' — thank you, nothing more is needed' : ''}. PDF or photos, up to 15 MB each. This link works until the goods sail; you can come back to it.</p>${note ? `<p style="font-size:13px;color:${note.ok ? '#4A6A00' : '#990033'}">${esc(note.text)}</p>` : ''}</div>
      <div class="card"><table><tbody>${list}</tbody></table></div>`);
  }
  router.get('/supplier', (req, res) => {
    const look = supplierLookup(req.query.token);
    if (look.error) return res.status(look.error === 'expired' ? 410 : 404).send(pageShell('Link', `<div class="card"><h1>${look.error === 'expired' ? 'This link has expired' : 'This link is not valid'}</h1><p class="muted">Ask your VelOzity contact for a fresh one.</p></div>`));
    if (look.b.status === 'cancelled') return res.send(pageShell(look.b.ref, `<div class="card"><h1>${esc(look.b.ref)} — cancelled</h1><p class="muted">No documents are needed.</p></div>`));
    res.send(supplierPage(look, req.query.ok ? { ok: true, text: 'Received, thank you.' } : req.query.err ? { ok: false, text: str(req.query.err) } : null));
  });
  router.post('/supplier', (req, res, next) => upload.single('file')(req, res, (e) => e ? res.redirect(303, apiBase(req) + '/bookings/supplier?token=' + encodeURIComponent(str(req.body && req.body.token)) + '&err=' + encodeURIComponent(e.code === 'LIMIT_FILE_SIZE' ? 'That file is over 15 MB.' : 'Upload failed.')) : next()), async (req, res) => {
    const look = supplierLookup(req.body && req.body.token); if (look.error) return res.status(404).send(pageShell('Link', `<div class="card"><h1>This link is not valid</h1></div>`));
    const doc = db.prepare('SELECT * FROM booking_document WHERE id = ? AND booking_id = ?').get(str(req.body.doc_id), look.b.id); if (!doc || doc.pickup_id !== look.pickup_id) return res.status(404).send(pageShell('Document', `<div class="card"><h1>Not on this checklist</h1></div>`));
    try { const r = await storeUpload(look.b.client_id, doc, req.file, 'supplier'); if (r.error) return res.redirect(303, apiBase(req) + '/bookings/supplier?token=' + encodeURIComponent(look.tok.token) + '&err=' + encodeURIComponent(r.error));
      event(look.b.client_id, look.b.id, { user: null, role: 'supplier' }, look.b.status, look.b.status, `${doc.label} received from ${doc.supplier_name || 'the supplier'}`);
      const sm = summary(look.b.client_id, look.b.id); if (sm && sm.complete) { const cfg = mailCfg(look.b.client_id); if (cfg.internal_to) await mail(cfg.internal_to, `Documents complete for ${look.b.ref}`, pageShellMail(`${look.b.ref} — all required documents in`, `<p style="font-size:13px;">${sm.required} of ${sm.required} required documents received. <a href="${esc(appBase() + '/#bookings/' + look.b.id)}" style="color:#990033;font-weight:600;">Open the booking</a>.</p>`), `Documents complete for ${look.b.ref}`, look.b.client_id); }
      res.redirect(303, apiBase(req) + '/bookings/supplier?token=' + encodeURIComponent(look.tok.token) + '&ok=1');
    } catch (e) { (log || console).error('[documents] supplier upload', e); res.redirect(303, apiBase(req) + '/bookings/supplier?token=' + encodeURIComponent(look.tok.token) + '&err=' + encodeURIComponent('Upload failed — try again or send it to your VelOzity contact.')); }
  });

  // ── in-app ──
  router.get('/:id/documents', authenticateRequest, requireBookings, async (req, res) => {
    const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' });
    const list = await withLinks(client, rows(client, b.id)); res.json({ documents: list, summary: summary(client, b.id), catalogue: Object.entries(DOCS).map(([key, [label, hint]]) => ({ key, label, hint })), storage: r2ok() });
  });
  router.post('/:id/documents/request', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_docs_request'), async (req, res) => {
    try { const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); if (!['confirmed', 'released', 'quoted', 'requested'].includes(b.status)) return res.status(409).json({ error: 'wrong_state' });
      const w = { user: (req.auth && req.auth.userId) || null, role: 'internal' }; const sent = await requestDocs(client, b, req, w); res.json({ sent, summary: summary(client, b.id) }); } catch (e) { res.status(500).json({ error: String(e.message || e) }); }
  });
  router.post('/:id/documents/add', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_docs_add'), (req, res) => {
    const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const x = req.body || {}; const key = str(x.doc_key); const label = DOCS[key] ? DOCS[key][0] : str(x.label); if (!label) return res.status(400).json({ error: 'label' });
    const pids = str(x.pickup_id) ? [str(x.pickup_id)] : b.pickups.map(p => p.id); let made = 0;
    for (const pid of pids) { const p = b.pickups.find(q => q.id === pid); const r = db.prepare(`INSERT OR IGNORE INTO booking_document (id, booking_id, client_id, pickup_id, supplier_name, doc_key, label, hint, required) VALUES (?,?,?,?,?,?,?,?,?)`).run(id('doc'), b.id, client, pid, p && p.address && (p.address.name || p.address.company) || null, key || ('custom_' + label.toLowerCase().replace(/[^a-z0-9]+/g, '_')), label, DOCS[key] ? DOCS[key][1] : str(x.hint) || null, x.required === false || x.required === 0 ? 0 : 1); made += r.changes; }
    res.json({ added: made, summary: summary(client, b.id) });
  });
  router.post('/:id/documents/:docId/upload', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_docs_upload'), (req, res, next) => upload.single('file')(req, res, (e) => e ? res.status(400).json({ error: e.code === 'LIMIT_FILE_SIZE' ? 'That file is over 15 MB.' : 'Upload failed.' }) : next()), async (req, res) => {
    try { const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const doc = db.prepare('SELECT * FROM booking_document WHERE id = ? AND booking_id = ? AND client_id = ?').get(req.params.docId, b.id, client); if (!doc) return res.status(404).json({ error: 'not_found' });
      const r = await storeUpload(client, doc, req.file, req.bookingsInternal ? 'velozity' : 'client'); if (r.error) return res.status(400).json({ error: r.error });
      event(client, b.id, { user: (req.auth && req.auth.userId) || null, role: req.bookingsInternal ? 'internal' : 'client' }, b.status, b.status, `${doc.label} uploaded${doc.supplier_name ? ' for ' + doc.supplier_name : ''}`);
      res.json({ ok: true, summary: summary(client, b.id) }); } catch (e) { (log || console).error('[documents] upload', e); res.status(500).json({ error: String(e.message || e) }); }
  });
  const setStatus = (status) => (req, res) => {
    const client = curClient(); const b = load(client, req.params.id); if (!b) return res.status(404).json({ error: 'not_found' }); const doc = db.prepare('SELECT * FROM booking_document WHERE id = ? AND booking_id = ? AND client_id = ?').get(req.params.docId, b.id, client); if (!doc) return res.status(404).json({ error: 'not_found' });
    const u = (req.auth && req.auth.userId) || null; const t = now();
    if (status === 'waived') db.prepare(`UPDATE booking_document SET status = 'waived', waived_at = ?, waived_by = ?, waived_reason = ?, updated_at = ? WHERE id = ?`).run(t, u, str(req.body && req.body.reason).slice(0, 300) || null, t, doc.id);
    else if (status === 'accepted') { if (doc.status !== 'uploaded' && doc.status !== 'accepted') return res.status(409).json({ error: 'nothing uploaded' }); db.prepare(`UPDATE booking_document SET status = 'accepted', accepted_at = ?, accepted_by = ?, updated_at = ? WHERE id = ?`).run(t, u, t, doc.id); }
    else db.prepare(`UPDATE booking_document SET status = 'missing', waived_at = NULL, waived_by = NULL, waived_reason = NULL, accepted_at = NULL, accepted_by = NULL, updated_at = ? WHERE id = ?`).run(t, doc.id);
    event(client, b.id, { user: u, role: 'internal' }, b.status, b.status, `${doc.label}${doc.supplier_name ? ' (' + doc.supplier_name + ')' : ''} ${status === 'waived' ? 'waived' + (req.body && req.body.reason ? ': ' + str(req.body.reason) : '') : status === 'accepted' ? 'accepted' : 'needed again'}`);
    res.json({ ok: true, summary: summary(client, b.id) });
  };
  router.post('/:id/documents/:docId/waive', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_docs_waive'), setStatus('waived'));
  router.post('/:id/documents/:docId/accept', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_docs_accept'), setStatus('accepted'));
  router.post('/:id/documents/:docId/reset', authenticateRequest, requireBookings, requireInternal, writeOpLimiter, auditLog('booking_docs_reset'), setStatus('missing'));

  router._internals = { ensure, summary, rows, requestDocs, checklistFor, DOCS, supplierLinks };
  return router;
};
