/* ── VelOzity Pinpoint — duty & taxes estimate ──
   Australian import duty and GST estimated from each line's HS code and unit value (the catalogue
   carries both) and the pickup country. An estimate at booking, charged at cost on clearance — never
   a margin line. Rates: the client's own table (Finance → Clients → Duty rates, longest HS prefix wins)
   over a small built-in table of general rates by chapter. Goods from an FTA partner are shown at the
   preferential rate (usually free) with the certificate-of-origin caveat, since that is what the
   broker will claim. GST at 10% on the customs value + duty (+ the freight line once it is priced). */
'use strict';
module.exports = function ({ db, log }) {
  const str = (v) => (v == null ? '' : String(v)).trim();
  const num = (v) => { if (v === '' || v == null) return null; const n = Number(v); return Number.isFinite(n) ? n : null; };
  db.exec(`CREATE TABLE IF NOT EXISTS client_duty_rate (client_id TEXT NOT NULL, hs_prefix TEXT NOT NULL, pct REAL NOT NULL, note TEXT, updated_by TEXT, updated_at TEXT, PRIMARY KEY (client_id, hs_prefix))`);

  const GST_PCT = 10;
  // General (non-preferential) rates by HS chapter — the common chapters for a retail importer; everything
  // else is shown as "rate to confirm" rather than guessed. Checked against the Customs Tariff schedule;
  // VelOzity confirms the actual line at clearance.
  const GENERAL = { '33': 5, '34': 5, '39': 5, '40': 5, '42': 5, '43': 5, '44': 5, '46': 5, '48': 5, '49': 0, '50': 0, '51': 5, '52': 5, '54': 5, '55': 5, '56': 5, '57': 5, '58': 5, '59': 5, '60': 5, '61': 5, '62': 5, '63': 5, '64': 5, '65': 5, '66': 5, '67': 5, '69': 5, '70': 5, '71': 5, '73': 5, '76': 5, '82': 5, '83': 5, '84': 0, '85': 0, '87': 5, '90': 0, '91': 0, '92': 5, '94': 5, '95': 0, '96': 5 };
  // Free-trade partners: ChAFTA, AANZFTA, KAFTA, JAEPA, AUSFTA, CPTPP, A-UKFTA, ANZCERTA, TAFTA, MAFTA, AIFTA, HK-FTA, ECTA.
  const FTA = { CN: 'ChAFTA', VN: 'AANZFTA', TH: 'TAFTA', MY: 'MAFTA', ID: 'IA-CEPA', PH: 'AANZFTA', SG: 'SAFTA', BN: 'AANZFTA', KH: 'AANZFTA', LA: 'AANZFTA', MM: 'AANZFTA', KR: 'KAFTA', JP: 'JAEPA', US: 'AUSFTA', NZ: 'ANZCERTA', CL: 'ACl-FTA', PE: 'PAFTA', MX: 'CPTPP', CA: 'CPTPP', GB: 'A-UKFTA', UK: 'A-UKFTA', HK: 'A-HKFTA', IN: 'ECTA' };
  const CC = { china: 'CN', 'people\'s republic of china': 'CN', prc: 'CN', vietnam: 'VN', 'viet nam': 'VN', thailand: 'TH', malaysia: 'MY', indonesia: 'ID', philippines: 'PH', singapore: 'SG', cambodia: 'KH', laos: 'LA', myanmar: 'MM', 'south korea': 'KR', korea: 'KR', 'republic of korea': 'KR', japan: 'JP', 'united states': 'US', usa: 'US', 'united states of america': 'US', 'new zealand': 'NZ', chile: 'CL', peru: 'PE', mexico: 'MX', canada: 'CA', 'united kingdom': 'GB', uk: 'GB', britain: 'GB', 'great britain': 'GB', england: 'GB', 'hong kong': 'HK', india: 'IN', bangladesh: 'BD', pakistan: 'PK', 'sri lanka': 'LK', turkey: 'TR', türkiye: 'TR', italy: 'IT', portugal: 'PT', spain: 'ES', germany: 'DE', france: 'FR', taiwan: 'TW', australia: 'AU' };
  const iso = (country) => { const c = str(country); if (!c) return null; if (/^[A-Za-z]{2}$/.test(c)) return c.toUpperCase(); return CC[c.toLowerCase()] || null; };
  const hsClean = (h) => str(h).replace(/[^0-9]/g, '');

  function clientRates(client) { try { return db.prepare('SELECT hs_prefix, pct, note FROM client_duty_rate WHERE client_id = ? ORDER BY LENGTH(hs_prefix) DESC').all(client); } catch (_) { return []; } }
  // the rate for one line: client table (longest prefix) → FTA free for a partner origin → general by chapter → unknown
  function rateFor(client, hs, originIso, table) {
    const h = hsClean(hs); if (h.length < 2) return { pct: null, source: 'no_hs' };
    for (const r of table || clientRates(client)) if (h.startsWith(hsClean(r.hs_prefix))) return { pct: r.pct, source: 'client', note: r.note || null, prefix: r.hs_prefix };
    const gen = GENERAL[h.slice(0, 2)];
    if (originIso && FTA[originIso]) return { pct: 0, source: 'fta', agreement: FTA[originIso], general_pct: gen == null ? null : gen };
    if (gen == null) return { pct: null, source: 'unknown' };
    return { pct: gen, source: 'general' };
  }
  const r2 = (n) => Math.round(n * 100) / 100;

  // b: a loaded booking (lines, pickups with address) or the preview body; products: lookup(line, pickup) → catalogue row
  function estimate(client, b, lookup, freightLine) {
    const table = clientRates(client); const lines = []; const missing = [];
    const pk = (l) => (b.pickups || []).find(p => p.id === l.pickup_id) || (b.pickups || [])[0] || null;
    for (const l of b.lines || []) {
      const p = pk(l); const addr = p && (p.address || p); const origin = iso(addr && addr.country); const cat = (lookup && lookup(l, addr)) || {};
      const hs = hsClean(l.hs_code || cat.hs_code); const uv = num(l.unit_value ?? cat.unit_value); const cur = str(l.value_currency || cat.value_currency || 'USD').toUpperCase() || 'USD';
      const units = num(l.units) || 0; const name = l.description || l.sku_code || l.po_number || 'line';
      if (!hs || uv == null || !units) { missing.push({ line: name, needs: [!hs ? 'HS code' : null, uv == null ? 'unit value' : null, !units ? 'units' : null].filter(Boolean) }); continue; }
      const value = r2(units * uv); const rate = rateFor(client, hs, origin, table);
      const duty = rate.pct == null ? null : r2(value * rate.pct / 100);
      lines.push({ line: name, sku_code: l.sku_code || cat.sku_code || null, hs_code: hs, origin: origin || (addr && addr.country) || null, units, unit_value: uv, currency: cur, value, rate_pct: rate.pct, rate_source: rate.source, agreement: rate.agreement || null, general_pct: rate.general_pct ?? null, rate_note: rate.note || null, duty });
    }
    const valued = lines.filter(l => l.duty != null); const unknownRate = lines.filter(l => l.duty == null);
    const value = r2(lines.reduce((a, l) => a + l.value, 0)); const duty = r2(valued.reduce((a, l) => a + l.duty, 0));
    const freight = num(freightLine) || 0; const gstBase = r2(value + duty + freight); const gst = r2(gstBase * GST_PCT / 100);
    const currencies = [...new Set(lines.map(l => l.currency))]; const fta = lines.filter(l => l.rate_source === 'fta');
    const notes = [];
    if (fta.length) notes.push(`${fta.length === lines.length ? 'Duty-free' : fta.length + ' line' + (fta.length === 1 ? '' : 's') + ' duty-free'} under ${[...new Set(fta.map(l => l.agreement))].join(' / ')} with a certificate of origin from the supplier — without it the general rate applies${fta.some(l => l.general_pct) ? ` (${[...new Set(fta.map(l => l.general_pct).filter(Boolean))].join('/')}%)` : ''}.`);
    if (unknownRate.length) notes.push(`${unknownRate.length} line${unknownRate.length === 1 ? '' : 's'} with an HS chapter outside the built-in table — duty shown as 0 until VelOzity sets the rate.`);
    if (missing.length) notes.push(`${missing.length} line${missing.length === 1 ? '' : 's'} without ${[...new Set(missing.flatMap(m => m.needs))].join(' / ')} — add them to the catalogue for a full estimate.`);
    notes.push(freight ? `GST at ${GST_PCT}% on value + duty + freight.` : `GST at ${GST_PCT}% on value + duty; international freight is added to the GST base at clearance.`);
    if (currencies.length > 1) notes.push(`Unit values in ${currencies.join(', ')} — totals assume one currency.`);
    return { lines, missing, totals: { value, duty, gst, total: r2(duty + gst), freight_in_base: freight || null, gst_base: gstBase }, currency: currencies[0] || 'USD', gst_pct: GST_PCT, complete: missing.length === 0 && unknownRate.length === 0 && lines.length > 0, notes, basis: 'Estimate from HS code and unit value — charged at cost on clearance, no margin.' };
  }

  // ── rates per client: read/write (Finance → Clients) ──
  function list(client) { return clientRates(client).map(r => ({ hs_prefix: r.hs_prefix, pct: r.pct, note: r.note || null })); }
  function set(client, rows, by) {
    const errs = []; const ups = [];
    for (const r of rows || []) { const hp = hsClean(r.hs_prefix); const pct = num(r.pct); if (!hp || hp.length < 2 || hp.length > 10) { errs.push(`HS prefix "${str(r.hs_prefix)}": 2–10 digits`); continue; } if (r.pct === null || r.pct === '' || r.remove) { ups.push([hp, null]); continue; } if (pct == null || pct < 0 || pct > 100) { errs.push(`${hp}: rate 0–100%`); continue; } ups.push([hp, pct, str(r.note).slice(0, 120) || null]); }
    if (errs.length) return { error: errs.join('; ') };
    const t = new Date().toISOString(); const put = db.prepare('INSERT INTO client_duty_rate (client_id, hs_prefix, pct, note, updated_by, updated_at) VALUES (?,?,?,?,?,?) ON CONFLICT(client_id, hs_prefix) DO UPDATE SET pct=excluded.pct, note=excluded.note, updated_by=excluded.updated_by, updated_at=excluded.updated_at'); const del = db.prepare('DELETE FROM client_duty_rate WHERE client_id = ? AND hs_prefix = ?');
    db.transaction(() => { for (const u of ups) u[1] === null ? del.run(client, u[0]) : put.run(client, u[0], u[1], u[2], by, t); })();
    return { rates: list(client) };
  }
  return { estimate, rateFor, list, set, iso, GENERAL, FTA, GST_PCT };
};
