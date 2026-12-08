/* ── Pinpoint bookings: the client's products and purchase orders ──
   A door-to-door client should never type a product twice. The catalogue learns from every
   booking line and every PO upload: what each supplier ships, what it is called, how it packs
   (units per carton, kg and cbm per carton), its HS code and unit value when known. The booking
   form then offers tiles — this supplier's products, open PO lines — and a tap plus a quantity
   makes a line with cartons, kg and cbm already filled from the last time that product moved.

   Tables
     client_product  one row per client × supplier × product (sku, else description)
     client_po       purchase orders uploaded by the client (PO × SKU lines, ready date, supplier)
   Routes (mounted under /bookings, same guards as bookings)
     GET  /products?supplier=&q=              tiles: catalogue, most recently moved first
     PUT  /products/:id                        hs_code, unit_value, value_currency, product_type, brand (client or VelOzity)
     POST /pos/preview  { rows | csv }         parse + match columns, report problems, nothing written
     POST /pos          { rows | csv }         write the POs; learns products
     GET  /pos?open=1                          POs with lines not yet on a confirmed booking
   Internals
     learn(client, line, pickupAddress)        called by writeBooking for every line  */
'use strict';

module.exports = function ({ db, authenticateRequest, requireBookings, requireInternalGuard, writeOpLimiter, auditLog, curClient, log, PRODUCT_TYPES, TYPE_LABEL, r2, locate, who }) {
  const express = require('express');
  db.exec(`
    CREATE TABLE IF NOT EXISTS client_product (
      id TEXT PRIMARY KEY, client_id TEXT NOT NULL, supplier_key TEXT NOT NULL, supplier_name TEXT, address_id TEXT, product_key TEXT NOT NULL,
      sku_code TEXT, description TEXT, product_type TEXT, brand TEXT, style TEXT, hs_code TEXT, unit_value REAL, value_currency TEXT,
      units_per_carton REAL, kg_per_carton REAL, cbm_per_carton REAL, kg_per_unit REAL, cbm_per_unit REAL,
      moves INTEGER NOT NULL DEFAULT 0, units_moved INTEGER NOT NULL DEFAULT 0, first_seen TEXT, last_moved TEXT, last_booking_ref TEXT,
      source TEXT, updated_at TEXT NOT NULL DEFAULT (datetime('now'))
    );
    CREATE UNIQUE INDEX IF NOT EXISTS ux_client_product_k ON client_product(client_id, supplier_key, product_key);
    CREATE TABLE IF NOT EXISTS client_po (
      id TEXT PRIMARY KEY, client_id TEXT NOT NULL, po_number TEXT NOT NULL, product_key TEXT NOT NULL, supplier_name TEXT, supplier_key TEXT, address_id TEXT, cargo_ready_date TEXT,
      sku_code TEXT, description TEXT, product_type TEXT, brand TEXT, units INTEGER, cartons INTEGER, weight_kg REAL, cbm REAL, value REAL, currency TEXT,
      booking_id TEXT, booking_ref TEXT, uploaded_at TEXT NOT NULL DEFAULT (datetime('now')), uploaded_by TEXT
    );
    CREATE INDEX IF NOT EXISTS ix_client_po ON client_po(client_id, po_number);
    CREATE UNIQUE INDEX IF NOT EXISTS ux_client_po_line ON client_po(client_id, po_number, product_key);
  `);

  const str = (v) => (v === null || v === undefined) ? '' : String(v).trim();
  const num = (v) => { if (v === null || v === undefined || v === '') return null; const n = Number(String(v).replace(/[, $]/g, '')); return Number.isFinite(n) ? n : null; };
  const now = () => new Date().toISOString();
  const id = (p) => p + '_' + require('crypto').randomBytes(8).toString('hex');
  const keyOf = (s) => str(s).toLowerCase().replace(/[^a-z0-9]+/g, ' ').trim();
  const supplierKey = (a) => keyOf((a && (a.name || a.company)) || (typeof a === 'string' ? a : '') || '') || 'unknown';
  const supName = (a) => (a && typeof a === 'object' ? str(a.name || a.company) : str(a)) || null;
  const productKey = (l) => str(l.sku_code).toUpperCase() || keyOf(l.description);
  const typeOf = (t, desc) => {
    const v = str(t).toLowerCase(); if (PRODUCT_TYPES.includes(v)) return v;
    const d = (str(desc) + ' ' + v).toLowerCase();
    const rules = [['dress', /dress|gown|frock/], ['top', /\btop\b|tee|t-shirt|shirt|blouse|tank|cami|bodysuit/], ['knit', /knit|cardigan|sweater|jumper|pullover|beanie/], ['outerwear', /jacket|coat|blazer|parka|puffer|vest|gilet/], ['bottoms', /pant|trouser|jean|short|skirt|legging|chino/], ['shoes', /shoe|boot|sneaker|sandal|heel|loafer|slide|trainer/], ['bag', /\bbag\b|tote|backpack|clutch|wallet|purse/], ['accessory', /belt|scarf|hat|cap|sock|glove|jewel|necklace|earring|ring|sunglass|hair/], ['swim', /swim|bikini|boardshort|rashie/], ['active', /active|sport|gym|yoga|legging|track/]];
    for (const [k, re] of rules) if (re.test(d)) return k; return 'other';
  };

  // ── learn: every booking line and every PO line teaches the catalogue ──
  function learn(client, line, pickupAddress, ctx) {
    try {
      const pk = productKey(line); if (!pk) return null;
      const sk = supplierKey(pickupAddress); const units = num(line.units), cartons = num(line.cartons), kg = num(line.weight_kg), cbm = num(line.cbm);
      const ex = db.prepare('SELECT * FROM client_product WHERE client_id = ? AND supplier_key = ? AND product_key = ?').get(client, sk, pk);
      const per = (tot, by) => (tot != null && by > 0) ? Math.round(tot / by * 10000) / 10000 : null;
      const upc = per(units, cartons), kpc = per(kg, cartons), cpc = per(cbm, cartons), kpu = per(kg, units), cpu = per(cbm, units);
      const moved = ctx && ctx.moved; const t = now();
      if (!ex) {
        db.prepare(`INSERT INTO client_product (id, client_id, supplier_key, supplier_name, address_id, product_key, sku_code, description, product_type, brand, style, hs_code, unit_value, value_currency, units_per_carton, kg_per_carton, cbm_per_carton, kg_per_unit, cbm_per_unit, moves, units_moved, first_seen, last_moved, last_booking_ref, source, updated_at)
          VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
          .run(id('cp'), client, sk, supName(pickupAddress), (pickupAddress && pickupAddress.id) || null, pk, str(line.sku_code) || null, str(line.description) || null, typeOf(line.product_type, line.description), str(line.brand) || null, str(line.style) || null, str(line.hs_code) || null, num(line.unit_value), str(line.currency) || null,
            upc, kpc, cpc, kpu, cpu, moved ? 1 : 0, moved ? (units || 0) : 0, t, moved ? t : null, moved ? (ctx.ref || null) : null, (ctx && ctx.source) || 'booking', t);
        return pk;
      }
      // keep what we know unless the new line knows more; packing ratios follow the latest move
      db.prepare(`UPDATE client_product SET description = COALESCE(NULLIF(?, ''), description), product_type = CASE WHEN product_type IS NULL OR product_type = 'other' THEN ? ELSE product_type END, brand = COALESCE(NULLIF(?, ''), brand), style = COALESCE(NULLIF(?, ''), style),
        hs_code = COALESCE(NULLIF(?, ''), hs_code), unit_value = COALESCE(?, unit_value), value_currency = COALESCE(NULLIF(?, ''), value_currency), address_id = COALESCE(?, address_id), supplier_name = COALESCE(NULLIF(?, ''), supplier_name),
        units_per_carton = COALESCE(?, units_per_carton), kg_per_carton = COALESCE(?, kg_per_carton), cbm_per_carton = COALESCE(?, cbm_per_carton), kg_per_unit = COALESCE(?, kg_per_unit), cbm_per_unit = COALESCE(?, cbm_per_unit),
        moves = moves + ?, units_moved = units_moved + ?, last_moved = CASE WHEN ? THEN ? ELSE last_moved END, last_booking_ref = CASE WHEN ? THEN ? ELSE last_booking_ref END, updated_at = ? WHERE id = ?`)
        .run(str(line.description), typeOf(line.product_type, line.description), str(line.brand), str(line.style), str(line.hs_code), num(line.unit_value), str(line.currency), (pickupAddress && pickupAddress.id) || null, str((pickupAddress && (pickupAddress.name || pickupAddress.company)) || ''),
          upc, kpc, cpc, kpu, cpu, moved ? 1 : 0, moved ? (units || 0) : 0, moved ? 1 : 0, t, moved ? 1 : 0, (ctx && ctx.ref) || null, t, ex.id);
      return pk;
    } catch (e) { (log || console).warn('[products] learn', e.message); return null; }
  }

  // ── PO upload: whatever the file calls its columns ──
  const PO_COLUMNS = {
    po_number: ['po_number', 'po number', 'po', 'po no', 'po #', 'purchase order', 'order', 'order number', 'po ref'],
    supplier: ['supplier', 'vendor', 'factory', 'supplier name', 'pickup'],
    cargo_ready: ['cargo_ready_date', 'cargo ready', 'crd', 'ex factory', 'ex-factory', 'ready', 'ready date', 'goods ready'],
    sku_code: ['sku', 'sku_code', 'item', 'item code', 'style', 'style code', 'article'],
    description: ['description', 'sku_description', 'item description', 'name', 'product'],
    product_type: ['type', 'product type', 'category', 'department'],
    brand: ['brand'],
    units: ['units', 'qty', 'quantity', 'pieces', 'pcs'],
    cartons: ['cartons', 'ctn', 'ctns', 'carton qty', 'boxes'],
    weight_kg: ['weight', 'weight_kg', 'kg', 'gross weight', 'gw'],
    cbm: ['cbm', 'volume', 'm3'],
    value: ['value', 'value_amount', 'amount', 'commercial value', 'invoice value', 'fob', 'unit price'],
    currency: ['currency', 'ccy'],
    hs_code: ['hs', 'hs code', 'hs_code', 'tariff', 'hts'],
  };
  const normHeader = (h) => str(h).toLowerCase().replace(/[^a-z0-9]/g, '');
  function mapColumns(headers) {
    const found = {}, norm = headers.map(normHeader);
    for (const [field, names] of Object.entries(PO_COLUMNS)) { const wanted = names.map(normHeader); let i = norm.findIndex(h => wanted.includes(h)); if (i < 0) i = norm.findIndex(h => h && wanted.some(x => x.length > 2 && h.includes(x))); if (i >= 0 && !Object.values(found).includes(headers[i])) found[field] = headers[i]; }
    return found;
  }
  const dateOf = (v) => { const t = str(v); if (!t) return null; if (/^\d{4}-\d{2}-\d{2}/.test(t)) return t.slice(0, 10); const m = t.match(/^(\d{1,2})[\/\-.](\d{1,2})[\/\-.](\d{2,4})$/); if (m) { const y = m[3].length === 2 ? '20' + m[3] : m[3]; return `${y}-${String(m[2]).padStart(2, '0')}-${String(m[1]).padStart(2, '0')}`; } if (/^\d{5}$/.test(t)) { const d = new Date(Date.UTC(1899, 11, 30) + Number(t) * 86400000); return d.toISOString().slice(0, 10); } const d = new Date(t); return isNaN(d) ? null : d.toISOString().slice(0, 10); };
  function splitCsvLine(line) { const out = []; let cur = '', q = false; for (let i = 0; i < line.length; i++) { const c = line[i]; if (c === '"') { if (q && line[i + 1] === '"') { cur += '"'; i++; } else q = !q; } else if (c === ',' && !q) { out.push(cur); cur = ''; } else cur += c; } out.push(cur); return out.map(s => s.trim()); }
  function parseBody(body) {
    if (Array.isArray(body.rows) && body.rows.length) { const headers = [...new Set(body.rows.flatMap(r => Object.keys(r)))]; return { rows: body.rows, headers }; }
    const text = str(body.csv).replace(/^﻿/, ''); if (!text) return { rows: [], headers: [] };
    const lines = text.split(/\r?\n/).filter(l => l.trim() !== ''); const headers = splitCsvLine(lines[0]);
    return { rows: lines.slice(1).map(l => { const cells = splitCsvLine(l), r = {}; headers.forEach((h, i) => { r[h] = cells[i] == null ? '' : cells[i]; }); return r; }), headers };
  }
  function build(client, body) {
    const { rows, headers } = parseBody(body || {}); const col = mapColumns(headers); const problems = [];
    if (!rows.length) problems.push({ level: 'stop', message: 'The file has no rows.' });
    if (!col.po_number) problems.push({ level: 'stop', message: 'No PO number column found. Expected one of: ' + PO_COLUMNS.po_number.join(', ') });
    if (!col.units) problems.push({ level: 'warn', message: 'No units column; quantities will be empty.' });
    if (!col.supplier) problems.push({ level: 'warn', message: 'No supplier column; lines will not be tied to a pickup address until booked.' });
    const addresses = db.prepare(`SELECT id, name, company, city FROM client_address WHERE client_id = ? AND kind IN ('pickup','both') AND COALESCE(active,1) = 1`).all(client);
    const matchAddress = (name) => { const k = keyOf(name); if (!k) return null; return addresses.find(a => keyOf(a.name) === k || keyOf(a.company) === k) || addresses.find(a => keyOf(a.name).includes(k) || k.includes(keyOf(a.name))) || null; };
    const lines = []; const seen = new Set(); let skipped = 0;
    rows.forEach((r, i) => {
      const g = (f) => col[f] ? r[col[f]] : '';
      const po = str(g('po_number')); if (!po) { skipped++; return; }
      const line = { po_number: po, supplier_name: str(g('supplier')) || null, cargo_ready_date: dateOf(g('cargo_ready')), sku_code: str(g('sku_code')) || null, description: str(g('description')) || null, product_type: typeOf(g('product_type'), g('description')), brand: str(g('brand')) || null,
        units: num(g('units')), cartons: num(g('cartons')), weight_kg: num(g('weight_kg')), cbm: num(g('cbm')), value: num(g('value')), currency: str(g('currency')).toUpperCase() || null, hs_code: str(g('hs_code')) || null, row: i + 2 };
      if (!line.sku_code && !line.description) { problems.push({ level: 'warn', message: `Row ${i + 2}: PO ${po} has no SKU or description; skipped.` }); skipped++; return; }
      const a = matchAddress(line.supplier_name); line.address_id = a ? a.id : null; line.address_name = a ? a.name : null; if (line.supplier_name && !a) line.unmatched_supplier = true;
      if (g('cargo_ready') && !line.cargo_ready_date) problems.push({ level: 'warn', message: `Row ${i + 2}: could not read the ready date "${str(g('cargo_ready'))}".` });
      const k = po + '|' + productKey(line); if (seen.has(k)) { problems.push({ level: 'warn', message: `Row ${i + 2}: PO ${po} ${line.sku_code || line.description} appears twice; the last row wins.` }); } seen.add(k);
      lines.push(line);
    });
    const unmatched = [...new Set(lines.filter(l => l.unmatched_supplier).map(l => l.supplier_name))];
    if (unmatched.length) problems.push({ level: 'warn', message: `${unmatched.length} supplier${unmatched.length === 1 ? '' : 's'} not in the address book: ${unmatched.slice(0, 5).join(', ')}${unmatched.length > 5 ? '…' : ''}. Add them to the address book to pick up from them.` });
    const pos = [...new Set(lines.map(l => l.po_number))];
    const prior = pos.length ? db.prepare(`SELECT * FROM client_po WHERE client_id = ? AND po_number IN (${pos.map(() => '?').join(',')})`).all(client, ...pos) : [];
    const existing = [...new Set(prior.map(x => x.po_number))];
    // A re-upload that carries fewer columns (a quantity change, say) keeps what the earlier upload knew
    for (const l of lines) { const same = prior.find(x => x.po_number === l.po_number && x.product_key === productKey(l)) || prior.find(x => x.po_number === l.po_number); if (!same) continue;
      if (!l.supplier_name && same.supplier_name) { l.supplier_name = same.supplier_name; l.unmatched_supplier = !same.address_id; } if (!l.address_id && same.address_id) { l.address_id = same.address_id; l.unmatched_supplier = false; }
      if (!l.cargo_ready_date) l.cargo_ready_date = same.cargo_ready_date; if (!l.description && same.product_key === productKey(l)) l.description = same.description; if (same.product_key === productKey(l)) { if (l.cartons == null) l.cartons = same.cartons; if (l.cbm == null) l.cbm = same.cbm; if (l.weight_kg == null) l.weight_kg = same.weight_kg; if (l.value == null) l.value = same.value; if (!l.brand) l.brand = same.brand; if (l.product_type === 'other' && same.product_type) l.product_type = same.product_type; } }
    return { lines, problems, columns: col, headers, rows: rows.length, skipped, pos: pos.length, replacing: existing, units: lines.reduce((a, l) => a + (l.units || 0), 0) };
  }

  // photos: one per product, in R2 (same bucket as the documents); a 15-minute signed link on read
  try { db.exec('ALTER TABLE client_product ADD COLUMN photo_key TEXT'); } catch (_) {}
  try { db.prepare("UPDATE client_product SET supplier_name = NULL WHERE supplier_name = '[object Object]'").run(); } catch (_) {}
  const r2ok = () => !!(r2 && r2.client && r2.bucket) || process.env.R2_FAKE === '1';
  const FAKE = new Map();
  async function putPhoto(key, buf, type) { if (process.env.R2_FAKE === '1') { FAKE.set(key, { buf, type }); return; } await r2.client.send(new r2.PutObjectCommand({ Bucket: r2.bucket, Key: key, Body: buf, ContentType: type })); }
  async function photoUrl(key) { if (!key) return null; if (process.env.R2_FAKE === '1') return FAKE.has(key) ? '/__fake/' + key : null; try { return await r2.getSignedUrl(r2.client, new r2.GetObjectCommand({ Bucket: r2.bucket, Key: key }), { expiresIn: 900 }); } catch (_) { return null; } }
  const multer = require('multer'); const upload = multer({ storage: multer.memoryStorage(), limits: { fileSize: 6 * 1024 * 1024 }, fileFilter: (q, f, cb) => cb(null, /^image\/(png|jpe?g|webp)$/i.test(f.mimetype)) });

  // ── templates: the exact headers each upload understands, one example row ──
  const TEMPLATES = {
    pos: { name: 'purchase_orders', headers: ['PO number', 'Supplier', 'Goods ready', 'SKU', 'Description', 'Category', 'Brand', 'Units', 'Cartons', 'Weight kg', 'CBM', 'Value', 'Currency', 'HS code'], example: ['GR-1001', 'Dongguan Knit Factory', '2027-02-12', 'KN-001', 'Merino cardigan', 'knit', 'House', '1200', '60', '540', '3.6', '18000', 'USD', '611030'] },
    products: { name: 'products', headers: ['SKU', 'Description', 'Category', 'Brand', 'Supplier', 'Units per carton', 'Carton kg', 'Carton CBM', 'HS code', 'Unit value', 'Currency'], example: ['KN-001', 'Merino cardigan', 'knit', 'House', 'Dongguan Knit Factory', '20', '9', '0.06', '611030', '15', 'USD'] },
    suppliers: { name: 'suppliers', headers: ['Name', 'Company', 'Address line 1', 'Address line 2', 'City', 'State', 'Postcode', 'Country', 'Contact name', 'Contact email', 'Contact phone', 'Hours / notes'], example: ['Dongguan Knit Factory', 'Dongguan Knit Co. Ltd', '12 Industrial Rd', '', 'Dongguan', 'Guangdong', '523000', 'China', 'Mr Li', 'li@dongguanknit.com', '+86 139 0000 0000', 'Mon–Sat 8–6, palletised'] },
  };
  const csvCell = (v) => { const t = String(v == null ? '' : v); return /[",\n]/.test(t) ? '"' + t.replace(/"/g, '""') + '"' : t; };
  const csvOf = (t) => [t.headers, t.example].map(r => r.map(csvCell).join(',')).join('\r\n') + '\r\n';

  // ── products and suppliers, uploaded (same column aliasing as the POs) ──
  const PRODUCT_COLUMNS = { sku_code: PO_COLUMNS.sku_code, description: PO_COLUMNS.description, product_type: PO_COLUMNS.product_type, brand: PO_COLUMNS.brand, supplier: PO_COLUMNS.supplier, units_per_carton: ['units per carton', 'units_per_carton', 'upc', 'pcs per carton', 'pieces per carton', 'carton qty', 'inner'], kg_per_carton: ['carton kg', 'kg per carton', 'kg_per_carton', 'carton weight', 'gross weight'], cbm_per_carton: ['carton cbm', 'cbm per carton', 'cbm_per_carton', 'carton volume', 'cbm'], hs_code: PO_COLUMNS.hs_code, unit_value: ['unit value', 'unit_value', 'unit price', 'value', 'fob'], currency: PO_COLUMNS.currency };
  const SUPPLIER_COLUMNS = { name: ['name', 'supplier', 'supplier name', 'factory', 'vendor'], company: ['company', 'legal name', 'company name'], line1: ['address line 1', 'address', 'line1', 'street', 'address1'], line2: ['address line 2', 'line2', 'address2'], city: ['city', 'town'], state: ['state', 'province', 'region'], postcode: ['postcode', 'zip', 'postal code', 'post code'], country: ['country'], contact_name: ['contact name', 'contact', 'contact person'], contact_email: ['contact email', 'email', 'e-mail'], contact_phone: ['contact phone', 'phone', 'mobile', 'tel'], hours_note: ['hours / notes', 'hours', 'notes', 'note', 'remarks'] };
  function mapWith(cols, headers) { const found = {}, norm = headers.map(normHeader); for (const [field, names] of Object.entries(cols)) { const wanted = names.map(normHeader); let i = norm.findIndex(h => wanted.includes(h)); if (i < 0) i = norm.findIndex(h => h && wanted.some(x => x.length > 2 && h.includes(x))); if (i >= 0) found[field] = headers[i]; } return found; }
  function importProducts(client, body) {
    const { rows, headers } = parseBody(body || {}); const col = mapWith(PRODUCT_COLUMNS, headers); const problems = [];
    if (!rows.length) problems.push({ level: 'stop', message: 'The file has no rows.' });
    if (!col.sku_code && !col.description) problems.push({ level: 'stop', message: 'No SKU or description column found.' });
    const addresses = db.prepare(`SELECT id, name, company FROM client_address WHERE client_id = ? AND kind IN ('pickup','both') AND COALESCE(active,1) = 1`).all(client);
    const get = (r, f) => col[f] ? str(r[col[f]]) : ''; let upserted = 0, unmatched = 0; const out = [];
    if (!problems.some(p => p.level === 'stop')) for (const r of rows) {
      const l = { sku_code: get(r, 'sku_code'), description: get(r, 'description'), product_type: typeOf(get(r, 'product_type'), get(r, 'description')), brand: get(r, 'brand') || null, hs_code: get(r, 'hs_code') || null, unit_value: num(get(r, 'unit_value')), value_currency: get(r, 'currency').toUpperCase() || null, upc: num(get(r, 'units_per_carton')), ckg: num(get(r, 'kg_per_carton')), ccbm: num(get(r, 'cbm_per_carton')) };
      const pk = productKey(l); if (!pk) continue; const supName = get(r, 'supplier'); const a = supName ? addresses.find(x => keyOf(x.name) === keyOf(supName) || keyOf(x.company || '') === keyOf(supName)) : null; if (supName && !a) unmatched++;
      const sk = supplierKey(a ? a : supName || ''); const ex = db.prepare('SELECT id FROM client_product WHERE client_id = ? AND supplier_key = ? AND product_key = ?').get(client, sk, pk);
      if (ex) db.prepare(`UPDATE client_product SET sku_code = COALESCE(?, sku_code), description = COALESCE(?, description), product_type = ?, brand = COALESCE(?, brand), hs_code = COALESCE(?, hs_code), unit_value = COALESCE(?, unit_value), value_currency = COALESCE(?, value_currency), units_per_carton = COALESCE(?, units_per_carton), kg_per_carton = COALESCE(?, kg_per_carton), cbm_per_carton = COALESCE(?, cbm_per_carton), kg_per_unit = COALESCE(?, kg_per_unit), cbm_per_unit = COALESCE(?, cbm_per_unit), supplier_name = COALESCE(?, supplier_name), address_id = COALESCE(?, address_id), source = 'upload', updated_at = ? WHERE id = ?`)
        .run(l.sku_code || null, l.description || null, l.product_type, l.brand, l.hs_code, l.unit_value, l.value_currency, l.upc, l.ckg, l.ccbm, l.upc && l.ckg ? l.ckg / l.upc : null, l.upc && l.ccbm ? l.ccbm / l.upc : null, a ? a.name : supName || null, a ? a.id : null, now(), ex.id);
      else db.prepare(`INSERT INTO client_product (id, client_id, supplier_key, supplier_name, address_id, product_key, sku_code, description, product_type, brand, hs_code, unit_value, value_currency, units_per_carton, kg_per_carton, cbm_per_carton, kg_per_unit, cbm_per_unit, moves, units_moved, first_seen, source, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,0,0,?,'upload',?)`)
        .run(id('cp'), client, sk, a ? a.name : supName || null, a ? a.id : null, pk, l.sku_code || null, l.description || null, l.product_type, l.brand, l.hs_code, l.unit_value, l.value_currency, l.upc, l.ckg, l.ccbm, l.upc && l.ckg ? l.ckg / l.upc : null, l.upc && l.ccbm ? l.ccbm / l.upc : null, now(), now());
      upserted++; out.push({ sku_code: l.sku_code, description: l.description, product_type: l.product_type, supplier: a ? a.name : supName || null, unmatched_supplier: !!(supName && !a) });
    }
    if (unmatched) problems.push({ level: 'warn', message: `${unmatched} line${unmatched === 1 ? '' : 's'} name a supplier not in the address book — kept by name; add the supplier and the next upload ties them.` });
    return { columns: col, headers, rows: rows.length, upserted, problems, lines: out.slice(0, 500) };
  }
  async function importSuppliers(client, body, user) {
    const { rows, headers } = parseBody(body || {}); const col = mapWith(SUPPLIER_COLUMNS, headers); const problems = [];
    if (!rows.length) problems.push({ level: 'stop', message: 'The file has no rows.' }); if (!col.name) problems.push({ level: 'stop', message: 'No supplier name column found.' });
    const get = (r, f) => col[f] ? str(r[col[f]]) : ''; let created = 0, updated = 0; const out = [];
    if (!problems.some(p => p.level === 'stop')) for (const r of rows) {
      const a = { name: get(r, 'name'), company: get(r, 'company') || null, line1: get(r, 'line1') || null, line2: get(r, 'line2') || null, city: get(r, 'city') || null, state: get(r, 'state') || null, postcode: get(r, 'postcode') || null, country: get(r, 'country') || null, contact_name: get(r, 'contact_name') || null, contact_email: get(r, 'contact_email') || null, contact_phone: get(r, 'contact_phone') || null, hours_note: get(r, 'hours_note') || null };
      if (!a.name) continue; const ex = db.prepare(`SELECT id FROM client_address WHERE client_id = ? AND kind IN ('pickup','both') AND lower(name) = lower(?)`).get(client, a.name);
      let loc = null; try { loc = typeof locate === 'function' ? await locate(a) : null; } catch (_) {}
      if (ex) { db.prepare(`UPDATE client_address SET company = COALESCE(?, company), line1 = COALESCE(?, line1), line2 = COALESCE(?, line2), city = COALESCE(?, city), state = COALESCE(?, state), postcode = COALESCE(?, postcode), country = COALESCE(?, country), contact_name = COALESCE(?, contact_name), contact_email = COALESCE(?, contact_email), contact_phone = COALESCE(?, contact_phone), hours_note = COALESCE(?, hours_note), lat = COALESCE(?, lat), lng = COALESCE(?, lng), precision = COALESCE(?, precision), active = 1, updated_at = ? WHERE id = ?`).run(a.company, a.line1, a.line2, a.city, a.state, a.postcode, a.country, a.contact_name, a.contact_email, a.contact_phone, a.hours_note, loc ? loc.lat : null, loc ? loc.lng : null, loc ? loc.precision : null, now(), ex.id); updated++; out.push({ ...a, id: ex.id, status: 'updated' }); }
      else { const aid = id('adr'); db.prepare(`INSERT INTO client_address (id, client_id, kind, name, company, line1, line2, city, state, postcode, country, contact_name, contact_phone, contact_email, hours_note, lat, lng, precision, created_by) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`).run(aid, client, 'pickup', a.name, a.company, a.line1, a.line2, a.city, a.state, a.postcode, a.country, a.contact_name, a.contact_phone, a.contact_email, a.hours_note, loc ? loc.lat : null, loc ? loc.lng : null, loc ? loc.precision : null, user); created++; out.push({ ...a, id: aid, status: 'created' }); }
    }
    const noMail = out.filter(x => !x.contact_email).length; if (noMail) problems.push({ level: 'warn', message: `${noMail} supplier${noMail === 1 ? ' has' : 's have'} no contact e-mail — the document link cannot be sent to them until one is added.` });
    return { columns: col, headers, rows: rows.length, created, updated, problems, lines: out.slice(0, 500) };
  }

  const router = express.Router();
  router.get('/templates/:kind', authenticateRequest, requireBookings, (req, res) => { const t = TEMPLATES[req.params.kind]; if (!t) return res.status(404).json({ error: 'not_found' }); res.setHeader('Content-Type', 'text/csv; charset=utf-8'); res.setHeader('Content-Disposition', `attachment; filename="pinpoint_${t.name}_template.csv"`); res.send('﻿' + csvOf(t)); });
  router.get('/templates', authenticateRequest, requireBookings, (req, res) => res.json({ templates: Object.entries(TEMPLATES).map(([k, t]) => ({ kind: k, name: t.name, headers: t.headers, example: t.example, url: `/bookings/templates/${k}` })) }));
  router.post('/products/import', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_product_import'), (req, res) => { try { const out = importProducts(curClient(), req.body); if (out.problems.some(p => p.level === 'stop')) return res.status(400).json({ error: 'invalid', problems: out.problems }); res.status(201).json({ ok: true, ...out }); } catch (e) { (log || console).error('[products] import', e); res.status(500).json({ error: String(e.message || e) }); } });
  router.post('/addresses/import', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_address_import'), async (req, res) => { try { const out = await importSuppliers(curClient(), req.body, (req.auth && req.auth.userId) || null); if (out.problems.some(p => p.level === 'stop')) return res.status(400).json({ error: 'invalid', problems: out.problems }); res.status(201).json({ ok: true, ...out }); } catch (e) { (log || console).error('[products] supplier import', e); res.status(500).json({ error: String(e.message || e) }); } });
  router.post('/products/:id/photo', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_product_photo'), (req, res, next) => upload.single('file')(req, res, (e) => e ? res.status(400).json({ error: e.code === 'LIMIT_FILE_SIZE' ? 'too_large' : 'upload', message: e.code === 'LIMIT_FILE_SIZE' ? 'Photos up to 6 MB.' : e.message }) : next()), async (req, res) => {
    try { const client = curClient(); const ex = db.prepare('SELECT * FROM client_product WHERE id = ? AND client_id = ?').get(req.params.id, client); if (!ex) return res.status(404).json({ error: 'not_found' }); if (!req.file) return res.status(400).json({ error: 'type', message: 'A PNG, JPG or WebP photo, please.' }); if (!r2ok()) return res.status(503).json({ error: 'storage', message: 'Photo storage is not configured.' });
      const ext = (req.file.originalname.match(/\.[a-z0-9]{2,5}$/i) || ['.jpg'])[0].toLowerCase(); const key = `products/${client}/${ex.id}_${Date.now()}${ext}`; await putPhoto(key, req.file.buffer, req.file.mimetype); db.prepare('UPDATE client_product SET photo_key = ?, updated_at = ? WHERE id = ?').run(key, now(), ex.id);
      res.json({ ok: true, photo_url: await photoUrl(key) }); } catch (e) { (log || console).error('[products] photo', e); res.status(500).json({ error: String(e.message || e) }); }
  });
  router.get('/products', authenticateRequest, requireBookings, (req, res) => {   // photo links are signed, so the reply is assembled async
    const client = curClient(); const q = str(req.query.q).toLowerCase(); const sup = str(req.query.supplier); const addr = str(req.query.address_id);
    let rows = db.prepare('SELECT * FROM client_product WHERE client_id = ? ORDER BY COALESCE(last_moved, first_seen) DESC, moves DESC').all(client);
    if (addr) rows = rows.filter(r => r.address_id === addr); else if (sup) { const k = keyOf(sup); rows = rows.filter(r => r.supplier_key === k || (r.supplier_name && keyOf(r.supplier_name).includes(k))); }
    if (q) rows = rows.filter(r => [r.sku_code, r.description, r.brand, r.style, r.supplier_name].some(v => v && String(v).toLowerCase().includes(q)));
    Promise.all(rows.slice(0, 200).map(async r => ({ ...r, photo_key: undefined, photo_url: await photoUrl(r.photo_key), type_label: TYPE_LABEL[r.product_type] || r.product_type }))).then(products => res.json({ products, total: rows.length, suppliers: [...new Set(rows.map(r => r.supplier_name).filter(Boolean))], categories: PRODUCT_TYPES.map(k => ({ key: k, label: TYPE_LABEL[k] })) })).catch(e => res.status(500).json({ error: String(e.message || e) }));
  });
  router.put('/products/:id', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_product_update'), (req, res) => {
    const client = curClient(); const ex = db.prepare('SELECT * FROM client_product WHERE id = ? AND client_id = ?').get(req.params.id, client); if (!ex) return res.status(404).json({ error: 'not_found' });
    const b = req.body || {}; const t = str(b.product_type).toLowerCase();
    db.prepare(`UPDATE client_product SET hs_code = COALESCE(?, hs_code), unit_value = COALESCE(?, unit_value), value_currency = COALESCE(?, value_currency), product_type = COALESCE(?, product_type), brand = COALESCE(?, brand), description = COALESCE(?, description), units_per_carton = COALESCE(?, units_per_carton), kg_per_carton = COALESCE(?, kg_per_carton), cbm_per_carton = COALESCE(?, cbm_per_carton), updated_at = ? WHERE id = ?`)
      .run('hs_code' in b ? str(b.hs_code) || null : null, 'unit_value' in b ? num(b.unit_value) : null, 'value_currency' in b ? str(b.value_currency).toUpperCase() || null : null, PRODUCT_TYPES.includes(t) ? t : null, 'brand' in b ? str(b.brand) || null : null, 'description' in b ? str(b.description) || null : null, num(b.units_per_carton), num(b.kg_per_carton), num(b.cbm_per_carton), now(), ex.id);
    res.json({ product: db.prepare('SELECT * FROM client_product WHERE id = ?').get(ex.id) });
  });
  router.post('/pos/preview', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_po_preview'), (req, res) => { try { const out = build(curClient(), req.body); res.json({ ...out, lines: out.lines.slice(0, 500) }); } catch (e) { res.status(400).json({ error: String(e.message || e) }); } });
  router.post('/pos', authenticateRequest, requireBookings, writeOpLimiter, auditLog('booking_po_upload'), (req, res) => {
    try {
      const client = curClient(); const out = build(client, req.body); if (out.problems.some(p => p.level === 'stop')) return res.status(400).json({ error: 'invalid', problems: out.problems });
      const who = (req.auth && req.auth.userId) || null; const t = now(); let replaced = 0, created = 0, learned = 0;
      const tx = db.transaction(() => {
        for (const po of [...new Set(out.lines.map(l => l.po_number))]) { const r = db.prepare('DELETE FROM client_po WHERE client_id = ? AND po_number = ? AND booking_id IS NULL').run(client, po); replaced += r.changes; }
        const ins = db.prepare(`INSERT OR REPLACE INTO client_po (id, client_id, po_number, product_key, supplier_name, supplier_key, address_id, cargo_ready_date, sku_code, description, product_type, brand, units, cartons, weight_kg, cbm, value, currency, booking_id, booking_ref, uploaded_at, uploaded_by) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,NULL,NULL,?,?)`);
        for (const l of out.lines) { ins.run(id('po'), client, l.po_number, productKey(l), l.supplier_name, supplierKey(l.supplier_name), l.address_id, l.cargo_ready_date, l.sku_code, l.description, l.product_type, l.brand, l.units, l.cartons, l.weight_kg, l.cbm, l.value, l.currency, t, who); created++;
          if (learn(client, { ...l, unit_value: l.value != null && l.units ? Math.round(l.value / l.units * 100) / 100 : null }, l.address_id ? { id: l.address_id, name: l.address_name } : l.supplier_name, { source: 'po' })) learned++; }
      }); tx();
      res.status(201).json({ ok: true, pos: out.pos, lines: created, replaced_lines: replaced, products_learned: learned, problems: out.problems, units: out.units });
    } catch (e) { (log || console).error('[products] po upload', e); res.status(500).json({ error: String(e.message || e) }); }
  });
  router.get('/pos', authenticateRequest, requireBookings, (req, res) => {
    const client = curClient(); const open = String(req.query.open || '') === '1'; const addr = str(req.query.address_id);
    let rows = db.prepare(`SELECT * FROM client_po WHERE client_id = ? ${open ? 'AND booking_id IS NULL' : ''} ORDER BY COALESCE(cargo_ready_date, uploaded_at), po_number`).all(client);
    if (addr) rows = rows.filter(r => r.address_id === addr);
    const pos = {}; for (const r of rows) { const p = pos[r.po_number] || (pos[r.po_number] = { po_number: r.po_number, supplier_name: r.supplier_name, address_id: r.address_id, cargo_ready_date: r.cargo_ready_date, units: 0, cartons: 0, cbm: 0, lines: [], booking_ref: r.booking_ref }); p.units += r.units || 0; p.cartons += r.cartons || 0; p.cbm += r.cbm || 0; p.lines.push(r); }
    res.json({ pos: Object.values(pos), lines: rows.length });
  });

  // a booking line that names a PO claims those PO lines (so the PO stops showing as open)
  function claim(client, booking, lines) {
    try { const upd = db.prepare('UPDATE client_po SET booking_id = ?, booking_ref = ? WHERE client_id = ? AND po_number = ? AND (booking_id IS NULL OR booking_id = ?) AND product_key = ?');
      for (const l of lines) if (l.po_number) upd.run(booking.id, booking.ref, client, l.po_number, booking.id, productKey(l)); } catch (_) {}
  }
  function release(client, bookingId) { try { db.prepare('UPDATE client_po SET booking_id = NULL, booking_ref = NULL WHERE client_id = ? AND booking_id = ?').run(client, bookingId); } catch (_) {} }

  router._internals = { learn, claim, release, build, typeOf, productKey, supplierKey, PO_COLUMNS, photoUrl };
  return router;
};
