/* ── VelOzity Pinpoint — UID labels: ledger, delta issuance, renderer, print queue ──
   Replaces the two standalone label generators (velozityfastgen — 76×36 standard labels;
   portrait3676uid — 36×76 footwear labels). Both minted random UIDs in the browser and kept
   no record, which made "print only what changed" impossible. Here the UID is minted by the
   server into a ledger and everything else is derived from it.

   What this file insists on:

     · a UID is issued once and never again. Format exactly as before — "TIBC" + 9 characters
       from [0-9a-z]. Minted inside a write transaction against a UNIQUE index, and checked
       against every UID the scanners have already seen in `records`, so nothing printed before
       Pinpoint owned the ledger can collide either.

     · issuance is keyed (client, week, PO, SKU) against the ledger — never against the
       previous plan file. Teams re-upload the whole plan with changes; the delta is
       planned − issued. Same file twice prints nothing. A reduction prints nothing and shows
       as over-issued. Extra labels (torn, lost) are new UIDs, requested on the page.

     · a PO that leaves one week's plan and appears in another within MOVE_WINDOW weeks is a
       move, not a repeat: its labels travel with it in the ledger and nothing prints. The
       warehouse chooses on the page — download the same PDF again, or issue new.

     · one PDF per PO per run, named by PO, rendered on demand from the ledger and cached.
       Render's disk is ephemeral; the ledger is what persists. Vector PDFs: DataMatrix and
       Code128 are drawn as rectangles from bwip-js module data, not embedded bitmaps.

     · layouts are the two originals, constant for constant. Standard = the canvas renderer
       (300 dpi, Helvetica regular); footwear = the reportlab renderer (Helvetica-Bold,
       DataMatrix flush to the corners, dark-grey Code128 of the EAN). Nothing was redesigned.

     · footwear is decided by the department code — the first four characters of the PO —
       from a table the team maintains on the page. A code the table has never seen prints as
       standard and is flagged New, so a print is never blocked.

   Mount:
     app.use('/uid-labels', require('./uid_label_routes')({ express, db, authenticateRequest,
       requireRole, requireInternalOrg, auditLog, curClient, sendViaResend, writeOpLimiter, logger }));
     and after a plan is saved: uidLabels.onPlanSaved(clientId, monday, rows, who)

   Email: one digest a day, not one email per run. Every run (plan delta, "check plan now",
   extra labels) lands in the queue at once; the warehouse gets a single email at
   UID_LABEL_DIGEST_HOUR Sydney (default 16) listing everything issued since the last digest,
   and nothing on a day with nothing. UID_LABEL_DIGEST=off restores an email per run.
   A run can still be emailed on its own from the page (Send now).
*/
'use strict';

const crypto = require('crypto');
const PDFDocument = require('pdfkit');
// bwip-js draws the DataMatrix and Code128 modules. The npm package is preferred; if the deploy
// did not install it, the vendored copy of its Node build (one self-contained file, no
// dependencies beyond Node itself) is used instead, so a PDF never depends on the build step.
let bwipjs = null;
try { bwipjs = require('bwip-js'); } catch (e) {
  try { bwipjs = require('./bwip_js_vendor.js'); } catch (e2) { bwipjs = null; }
}

module.exports = function mountUidLabels(deps) {
  const { express, db, authenticateRequest, requireRole, requireInternalOrg, auditLog, curClient,
          sendViaResend, writeOpLimiter, logger } = deps;
  const router = express.Router();
  const log = logger || console;
  const passthru = (req, res, next) => next();
  const limiter = writeOpLimiter || passthru;
  const internalOnly = requireInternalOrg || passthru;

  const MOVE_WINDOW_WEEKS = Number(process.env.UID_LABEL_MOVE_WINDOW_WEEKS || 4);
  const APP_URL = String(process.env.ELEVATE_APP_URL || process.env.APP_URL || 'https://pinpoint.velozity.com.au').replace(/\/+$/, '');
  const PAGE_URL = `${APP_URL}/#uid-labels`;

  // ── Schema ──
  db.exec(`
    CREATE TABLE IF NOT EXISTS uid_label_run (
      id          INTEGER PRIMARY KEY AUTOINCREMENT,
      client_id   TEXT NOT NULL,
      week_start  TEXT NOT NULL,
      kind        TEXT NOT NULL,              -- plan | extra
      trigger_by  TEXT,                       -- who / what caused it
      created_at  TEXT NOT NULL DEFAULT (datetime('now')),
      labels      INTEGER NOT NULL DEFAULT 0,
      summary     TEXT NOT NULL DEFAULT '{}', -- JSON: pos, moved, new_codes, over, note
      emailed_at  TEXT,
      email_error TEXT
    );
    CREATE INDEX IF NOT EXISTS idx_ulr_week ON uid_label_run(client_id, week_start, id);

    CREATE TABLE IF NOT EXISTS uid_label (
      uid         TEXT PRIMARY KEY,           -- TIBC + 9 × [0-9a-z]
      client_id   TEXT NOT NULL,
      week_start  TEXT NOT NULL,
      po_number   TEXT NOT NULL,
      sku_code    TEXT NOT NULL,
      style       TEXT NOT NULL DEFAULT '',
      ean         TEXT NOT NULL DEFAULT '',
      product     TEXT NOT NULL DEFAULT '',
      color       TEXT NOT NULL DEFAULT '',
      size        TEXT NOT NULL DEFAULT '',
      dept_code   TEXT NOT NULL DEFAULT '',
      format      TEXT NOT NULL,              -- standard | footwear
      run_id      INTEGER NOT NULL,
      seq         INTEGER NOT NULL,           -- order within the run, for stable PDFs
      issued_at   TEXT NOT NULL DEFAULT (datetime('now')),
      moved_from  TEXT                        -- week this label was first issued for, if moved
    );
    CREATE INDEX IF NOT EXISTS idx_ul_key ON uid_label(client_id, week_start, po_number, sku_code);
    CREATE INDEX IF NOT EXISTS idx_ul_run ON uid_label(run_id, po_number, seq);
    CREATE INDEX IF NOT EXISTS idx_ul_po  ON uid_label(client_id, po_number, sku_code);

    CREATE TABLE IF NOT EXISTS uid_label_format (
      client_id   TEXT NOT NULL,
      code        TEXT NOT NULL,              -- department code = first 4 chars of the PO
      format      TEXT NOT NULL DEFAULT 'standard',
      is_new      INTEGER NOT NULL DEFAULT 0, -- arrived on an upload, not yet reviewed
      source      TEXT NOT NULL DEFAULT 'manual',
      name        TEXT,
      updated_at  TEXT NOT NULL DEFAULT (datetime('now')),
      updated_by  TEXT,
      PRIMARY KEY (client_id, code)
    );

    CREATE TABLE IF NOT EXISTS uid_label_file (
      run_id      INTEGER NOT NULL,
      po_number   TEXT NOT NULL,
      bytes       BLOB NOT NULL,
      labels      INTEGER NOT NULL,
      created_at  TEXT NOT NULL DEFAULT (datetime('now')),
      PRIMARY KEY (run_id, po_number)
    );

    CREATE TABLE IF NOT EXISTS uid_label_reprint (
      id          INTEGER PRIMARY KEY AUTOINCREMENT,
      run_id      INTEGER NOT NULL,
      po_number   TEXT NOT NULL,
      by_user     TEXT,
      at          TEXT NOT NULL DEFAULT (datetime('now'))
    );
  `);
  // emailed_via: 'run' (its own email) | 'digest' (part of the daily email).
  try { if (!db.prepare('PRAGMA table_info(uid_label_run)').all().some(c => c.name === 'emailed_via')) db.exec('ALTER TABLE uid_label_run ADD COLUMN emailed_via TEXT'); } catch (e) { log.warn('[uid-labels] migration:', e.message); }
  // Spares (Dec 2026): labels issued beside the plan the first time a PO / SKU gets labels, as their own run and PDF.
  // They never count toward the plan quantity, so a re-upload still issues the difference against the plan alone.
  try { if (!db.prepare('PRAGMA table_info(uid_label)').all().some(c => c.name === 'spare')) db.exec('ALTER TABLE uid_label ADD COLUMN spare INTEGER NOT NULL DEFAULT 0'); } catch (e) { log.warn('[uid-labels] migration:', e.message); }
  const spareCount = (client) => { try { const r = db.prepare(`SELECT value FROM client_rule WHERE client_id = ? AND key = 'spare_uid_labels'`).get(client); const n = Math.floor(Number(r && r.value)); return Number.isFinite(n) && n > 0 ? Math.min(n, 50) : 0; } catch (_) { return 0; } };
  const DIGEST_ON = !/^(off|0|false|no)$/i.test(String(process.env.UID_LABEL_DIGEST || 'on'));
  const DIGEST_HOUR = Math.min(23, Math.max(0, Number(process.env.UID_LABEL_DIGEST_HOUR ?? 16)));

  // Seed the format table once per client from the department owners the team already keeps:
  // a name that says "Footwear" is footwear. Everything else starts as standard. The team can
  // flip any of it on the page.
  function seedFormats(client) {
    try {
      const n = db.prepare('SELECT COUNT(*) n FROM uid_label_format WHERE client_id = ?').get(client).n;
      if (n > 0) return;
      let rows = [];
      try { rows = db.prepare('SELECT code, name, segment FROM department_owner WHERE active = 1').all(); } catch (_) { rows = []; }
      const ins = db.prepare(`INSERT OR IGNORE INTO uid_label_format (client_id, code, format, is_new, source, name, updated_by)
                              VALUES (?, ?, ?, 0, 'seed', ?, 'seed')`);
      const tx = db.transaction(() => {
        for (const r of rows) {
          const code = String(r.code || '').trim().toUpperCase();
          if (!/^[A-Z0-9]{4}$/.test(code)) continue;
          const fw = /footwear/i.test(String(r.name || '')) || /^[WM]F/.test(String(r.segment || ''));
          ins.run(client, code, fw ? 'footwear' : 'standard', r.name || null);
        }
      });
      tx();
      if (rows.length) log.log(`[uid-labels] seeded ${rows.length} department code(s) for ${client} from department owners`);
    } catch (e) { log.warn('[uid-labels] seed failed:', e.message); }
  }

  // ── Helpers ──
  const str = (v) => String(v == null ? '' : v).trim();
  const ymdOk = (v) => /^\d{4}-\d{2}-\d{2}$/.test(String(v || ''));
  const toD = (s) => new Date(String(s).slice(0, 10) + 'T00:00:00Z');
  const addDays = (ymd, n) => { const d = toD(ymd); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
  const mondayOf = (ymd) => { const d = toD(ymd); const wd = (d.getUTCDay() + 6) % 7; return addDays(ymd, -wd); };
  const weekDiff = (a, b) => Math.round((toD(b) - toD(a)) / (7 * 86400000));
  const isoWeek = (ymd) => {
    const d = toD(ymd); d.setUTCDate(d.getUTCDate() + 4 - (d.getUTCDay() || 7));
    const y0 = new Date(Date.UTC(d.getUTCFullYear(), 0, 1));
    return 'W' + String(Math.ceil(((d - y0) / 86400000 + 1) / 7)).padStart(2, '0');
  };
  const deptOf = (po) => str(po).toUpperCase().slice(0, 4);
  // Clerk's user object rides on req.user: a name or email reads far better on the page than
  // the user id, which is all req.auth carries.
  const who = (req) => {
    try {
      const u = req && req.user;
      if (u) {
        const name = [u.firstName, u.lastName].filter(Boolean).join(' ').trim();
        const email = (u.primaryEmailAddress && u.primaryEmailAddress.emailAddress)
          || (u.emailAddresses && u.emailAddresses[0] && u.emailAddresses[0].emailAddress) || null;
        if (name || email) return name || email;
      }
    } catch (_) {}
    const a = req && req.auth;
    return (a && (a.email || a.userEmail || a.userId || a.sub)) || 'user';
  };
  const safeName = (s) => str(s).replace(/[^A-Za-z0-9._-]+/g, '-').replace(/^-+|-+$/g, '').slice(0, 80) || 'PO';
  // "Size" formatting from the standard generator: numeric sizes lose their decimals.
  const fmtSize = (v) => { const s = str(v); if (!s) return ''; return /^[0-9]+(\.[0-9]+)?$/.test(s) ? s.split('.')[0] : s; };

  function planRowsFor(ws, client) {
    try {
      const r = db.prepare('SELECT data FROM plans WHERE week_start = ? AND client_id = ?').get(ws, client);
      if (!r) return null;                                  // no plan stored for that week
      const arr = JSON.parse(r.data);
      return Array.isArray(arr) ? arr : [];
    } catch (_) { return null; }
  }

  // ── UID minting ──
  // "TIBC" + 9 chars of [0-9a-z]: the prefix is always upper-case, the body never is. This is
  // the rule both generators shared; the scanners, the APO builder and `records.uid` all read
  // this shape, so it does not change.
  const ALPHABET = '0123456789abcdefghijklmnopqrstuvwxyz';
  const UID_RE = /^TIBC[0-9a-z]{9}$/;
  function randomBody() {
    const buf = crypto.randomBytes(9);
    let s = '';
    for (let i = 0; i < 9; i++) s += ALPHABET[buf[i] % 36];
    return s;
  }
  // Every UID the scanners have already seen. `records.uid` holds either the bare token or the
  // whole DataMatrix payload "STYLE-SKU;TIBC…" — both are read. Loaded once per run, then kept
  // in sync as the run mints.
  function scannedTokens(client) {
    const out = new Set();
    try {
      let hasClient = false;
      try { hasClient = db.prepare('PRAGMA table_info(records)').all().some(c => c.name === 'client_id'); } catch (_) {}
      const rows = hasClient
        ? db.prepare(`SELECT uid FROM records WHERE uid IS NOT NULL AND uid <> '' AND (client_id = ? OR client_id IS NULL)`).all(client)
        : db.prepare(`SELECT uid FROM records WHERE uid IS NOT NULL AND uid <> ''`).all();
      for (const r of rows) {
        const s = str(r.uid);
        const tok = s.includes(';') ? s.split(';').pop().trim() : s;
        if (tok) out.add(tok);
        const m = /TIBC[0-9a-z]{9}/i.exec(s);
        if (m) out.add('TIBC' + m[0].slice(4).toLowerCase());
      }
    } catch (e) { log.warn('[uid-labels] scanned token scan failed:', e.message); }
    return out;
  }
  const existsStmt = () => db.prepare('SELECT 1 FROM uid_label WHERE uid = ?');
  function mintOne(taken, exists) {
    for (let attempt = 0; attempt < 50; attempt++) {
      const uid = 'TIBC' + randomBody();
      if (!UID_RE.test(uid)) continue;
      if (taken.has(uid)) continue;
      if (exists.get(uid)) continue;
      taken.add(uid);
      return uid;
    }
    throw new Error('Could not mint a unique UID after 50 attempts');
  }

  // ── Format table ──
  function formatFor(client, code, touched) {
    const r = db.prepare('SELECT format, is_new FROM uid_label_format WHERE client_id = ? AND code = ?').get(client, code);
    if (r) return r.format === 'footwear' ? 'footwear' : 'standard';
    // Never seen: print as standard, mark New so it is reviewed. Never block a print.
    db.prepare(`INSERT OR IGNORE INTO uid_label_format (client_id, code, format, is_new, source, updated_by)
                VALUES (?, ?, 'standard', 1, 'upload', 'plan upload')`).run(client, code);
    if (touched) touched.add(code);
    return 'standard';
  }

  // ── Reconcile a week's plan against the ledger ──
  // Returns the summary; creates a run only when something was issued or moved.
  function reconcile(client, week, rows, triggerBy) {
    seedFormats(client);
    const ws = mondayOf(week);
    // Planned per (PO, SKU), with the label fields from the plan row. A SKU that appears on
    // several rows of the same PO adds up.
    const planned = new Map();
    for (const r of (rows || [])) {
      const po = str(r.po_number), sku = str(r.sku_code);
      if (!po || !sku) continue;
      const k = po + '\u0000' + sku;
      const cur = planned.get(k) || { po, sku, qty: 0, style: '', ean: '', product: '', color: '', size: '' };
      cur.qty += Math.max(0, Math.floor(Number(r.target_qty) || 0));
      cur.style = cur.style || str(r.style);
      cur.ean = cur.ean || str(r.ean);
      cur.product = cur.product || str(r.item_description);
      cur.color = cur.color || str(r.item_color);
      cur.size = cur.size || fmtSize(r.item_size);
      planned.set(k, cur);
    }

    const issuedStmt = db.prepare(`SELECT COUNT(*) n FROM uid_label WHERE client_id = ? AND week_start = ? AND po_number = ? AND sku_code = ? AND spare = 0`);
    const issuedOf = (po, sku) => issuedStmt.get(client, ws, po, sku).n;

    // Moves: a (PO, SKU) with nothing issued this week but labels in another week within the
    // window, where that week's current plan no longer carries it. Those labels follow the PO.
    const moved = [];
    const lo = addDays(ws, -7 * MOVE_WINDOW_WEEKS), hi = addDays(ws, 7 * MOVE_WINDOW_WEEKS);
    const elsewhere = db.prepare(`SELECT week_start, COUNT(*) n FROM uid_label
                                   WHERE client_id = ? AND po_number = ? AND sku_code = ? AND week_start <> ? AND spare = 0
                                     AND week_start >= ? AND week_start <= ?
                                   GROUP BY week_start ORDER BY week_start DESC`);
    const planCache = new Map();
    const stillPlanned = (otherWs, po, sku) => {
      if (!planCache.has(otherWs)) planCache.set(otherWs, planRowsFor(otherWs, client));
      const p = planCache.get(otherWs);
      if (p == null) return false;                          // no plan stored → it is not planned there
      return p.some(r => str(r.po_number) === po && str(r.sku_code) === sku && (Number(r.target_qty) || 0) > 0);
    };
    const moveStmt = db.prepare(`UPDATE uid_label SET week_start = ?, moved_from = COALESCE(moved_from, week_start)
                                  WHERE client_id = ? AND po_number = ? AND sku_code = ? AND week_start = ?`);

    const toIssue = [];
    const over = [];
    const newCodes = new Set();
    let total = 0;

    const tx = db.transaction(() => {
      for (const p of planned.values()) {
        if (p.qty <= 0) continue;
        let issued = issuedOf(p.po, p.sku);
        if (issued === 0) {
          for (const e of elsewhere.all(client, p.po, p.sku, ws, lo, hi)) {
            if (stillPlanned(e.week_start, p.po, p.sku)) continue;   // shipping again, not a move
            moveStmt.run(ws, client, p.po, p.sku, e.week_start);
            moved.push({ po: p.po, sku: p.sku, from: e.week_start, labels: e.n });
            issued += e.n;
            break;                                                  // one source week per key
          }
        }
        const delta = p.qty - issued;
        if (delta > 0) { toIssue.push(Object.assign({ delta, issued, first: issued === 0 }, p)); total += delta; }   // first: never had labels, here or moved from another week
        else if (delta < 0) over.push({ po: p.po, sku: p.sku, planned: p.qty, issued });
      }
      if (!toIssue.length && !moved.length) return null;

      const runId = db.prepare(`INSERT INTO uid_label_run (client_id, week_start, kind, trigger_by, labels, summary)
                                VALUES (?, ?, 'plan', ?, ?, '{}')`).run(client, ws, triggerBy || 'plan upload', total).lastInsertRowid;
      const ins = db.prepare(`INSERT INTO uid_label (uid, client_id, week_start, po_number, sku_code, style, ean, product, color, size, dept_code, format, run_id, seq)
                              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`);
      const taken = scannedTokens(client), exists = existsStmt();
      let seq = 0;
      const pos = new Map();
      toIssue.sort((a, b) => a.po.localeCompare(b.po) || a.sku.localeCompare(b.sku));
      for (const p of toIssue) {
        const code = deptOf(p.po);
        const format = formatFor(client, code, newCodes);
        for (let i = 0; i < p.delta; i++) {
          ins.run(mintOne(taken, exists), client, ws, p.po, p.sku, p.style, p.ean, p.product, p.color, p.size, code, format, runId, ++seq);
        }
        const cur = pos.get(p.po) || { po: p.po, format, labels: 0, skus: 0 };
        cur.labels += p.delta; cur.skus += 1; pos.set(p.po, cur);
      }
      const summary = {
        pos: [...pos.values()],
        moved, over,
        new_codes: [...newCodes].map(code => ({ code, pos: toIssue.filter(p => deptOf(p.po) === code).map(p => p.po).filter((v, i, a) => a.indexOf(v) === i) })),
      };
      // Spares: n per PO / SKU seeing labels for the first time — their own run, so their own PDF per PO.
      const perKey = spareCount(client); const firsts = perKey ? toIssue.filter(p => p.first) : [];
      let spareRun = null;
      if (firsts.length) {
        const n = firsts.length * perKey;
        spareRun = db.prepare(`INSERT INTO uid_label_run (client_id, week_start, kind, trigger_by, labels, summary)
                               VALUES (?, ?, 'spare', ?, ?, '{}')`).run(client, ws, triggerBy || 'plan upload', n).lastInsertRowid;
        const insS = db.prepare(`INSERT INTO uid_label (uid, client_id, week_start, po_number, sku_code, style, ean, product, color, size, dept_code, format, run_id, seq, spare)
                                 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)`);
        let sq = 0; const spos = new Map();
        for (const p of firsts) {
          const code = deptOf(p.po); const format = formatFor(client, code);
          for (let i = 0; i < perKey; i++) insS.run(mintOne(taken, exists), client, ws, p.po, p.sku, p.style, p.ean, p.product, p.color, p.size, code, format, spareRun, ++sq);
          const cur = spos.get(p.po) || { po: p.po, format, labels: 0, skus: 0 }; cur.labels += perKey; cur.skus += 1; spos.set(p.po, cur);
        }
        db.prepare('UPDATE uid_label_run SET summary = ? WHERE id = ?').run(JSON.stringify({ pos: [...spos.values()], moved: [], over: [], new_codes: [], per_key: perKey, plan_run: runId }), spareRun);
        summary.spares = { run_id: spareRun, labels: n, per_key: perKey, keys: firsts.length };
      }
      db.prepare('UPDATE uid_label_run SET summary = ? WHERE id = ?').run(JSON.stringify(summary), runId);
      return { runId, summary, spareRun };
    });

    const out = tx();
    if (!out) return { ok: true, run_id: null, labels: 0, moved: [], over, note: 'nothing to issue' };
    if (total > 0) prewarm(client, out.runId); if (out.spareRun) prewarm(client, out.spareRun);
    log.log(`[uid-labels] run #${out.runId} ${client} ${ws}: ${total} label(s) across ${out.summary.pos.length} PO(s)${moved.length ? `, ${moved.length} moved` : ''}${newCodes.size ? `, new codes ${[...newCodes].join(',')}` : ''}${out.spareRun ? `, spares run #${out.spareRun} (${out.summary.spares.labels})` : ''}`);
    return { ok: true, run_id: out.runId, spare_run_id: out.spareRun || null, labels: total, ...out.summary };
  }

  // Extras: more labels for a PO/SKU the warehouse needs — always new UIDs.
  function issueExtra(client, week, po, sku, qty, by, reason) {
    const ws = mondayOf(week);
    const sample = db.prepare(`SELECT style, ean, product, color, size, dept_code, format FROM uid_label
                                WHERE client_id = ? AND po_number = ? AND sku_code = ? ORDER BY issued_at DESC LIMIT 1`).get(client, po, sku);
    let fields = sample;
    if (!fields) {
      // Never issued (e.g. PO in the plan with zero planned qty): take the fields from the plan.
      const rows = planRowsFor(ws, client) || [];
      const r = rows.find(x => str(x.po_number) === po && str(x.sku_code) === sku);
      if (!r) throw new Error(`${po} / ${sku} is not in the ${isoWeek(ws)} plan and has never been issued.`);
      const code = deptOf(po);
      fields = { style: str(r.style), ean: str(r.ean), product: str(r.item_description), color: str(r.item_color), size: fmtSize(r.item_size), dept_code: code, format: formatFor(client, code) };
    }
    const tx = db.transaction(() => {
      const runId = db.prepare(`INSERT INTO uid_label_run (client_id, week_start, kind, trigger_by, labels, summary)
                                VALUES (?, ?, 'extra', ?, ?, ?)`)
        .run(client, ws, by || 'user', qty, JSON.stringify({ pos: [{ po, format: fields.format, labels: qty, skus: 1 }], moved: [], over: [], new_codes: [], reason: str(reason) || null, sku })).lastInsertRowid;
      const ins = db.prepare(`INSERT INTO uid_label (uid, client_id, week_start, po_number, sku_code, style, ean, product, color, size, dept_code, format, run_id, seq)
                              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`);
      const taken = scannedTokens(client), exists = existsStmt();
      for (let i = 1; i <= qty; i++) {
        ins.run(mintOne(taken, exists), client, ws, po, sku, fields.style, fields.ean, fields.product, fields.color, fields.size, fields.dept_code, fields.format, runId, i);
      }
      return runId;
    });
    const runId = tx();
    prewarm(client, runId);
    log.log(`[uid-labels] extra run #${runId} ${client} ${ws}: ${qty} label(s) for ${po} / ${sku} by ${by}`);
    return runId;
  }

  // ── Spares top-up: bring every planned line that already has plan labels up to the rule's count ──
  // For lines first issued before the rule went on (or when the rule was raised). Counts spares already
  // minted for the PO / SKU in ANY week, so a moved PO never gets a second set; mints only the difference,
  // so a second click creates nothing. One 'spare' run, same PDFs, zip and email as the upload's spares.
  function spareShortfall(client, ws) {
    const perKey = spareCount(client); const out = { per_key: perKey, lines: [], labels: 0 };
    if (!perKey) return out;
    const plan = planRowsFor(ws, client) || []; const seen = new Map();
    for (const r of plan) { const po = str(r.po_number), sku = str(r.sku_code); if (!po || !sku) continue; const k = po + '\u0000' + sku; if (!seen.has(k)) seen.set(k, { po, sku, style: str(r.style), ean: str(r.ean), product: str(r.item_description), color: str(r.item_color), size: fmtSize(r.item_size) }); }
    const issued = db.prepare(`SELECT COUNT(*) n FROM uid_label WHERE client_id = ? AND week_start = ? AND po_number = ? AND sku_code = ? AND spare = 0`);
    const spares = db.prepare(`SELECT COUNT(*) n FROM uid_label WHERE client_id = ? AND po_number = ? AND sku_code = ? AND spare = 1`);
    for (const p of seen.values()) {
      if (!issued.get(client, ws, p.po, p.sku).n) continue;                         // no plan labels yet: the upload's run spares it
      const have = spares.get(client, p.po, p.sku).n; const need = perKey - have; if (need <= 0) continue;
      out.lines.push({ ...p, have, need }); out.labels += need;
    }
    return out;
  }
  function topUpSpares(client, week, by) {
    const ws = mondayOf(week); const short = spareShortfall(client, ws);
    if (!short.per_key) return { ok: true, run_id: null, labels: 0, lines: 0, reason: 'rule_off' };
    if (!short.lines.length) return { ok: true, run_id: null, labels: 0, lines: 0, reason: 'covered' };
    const tx = db.transaction(() => {
      const runId = db.prepare(`INSERT INTO uid_label_run (client_id, week_start, kind, trigger_by, labels, summary) VALUES (?, ?, 'spare', ?, ?, '{}')`).run(client, ws, by || 'user', short.labels).lastInsertRowid;
      const ins = db.prepare(`INSERT INTO uid_label (uid, client_id, week_start, po_number, sku_code, style, ean, product, color, size, dept_code, format, run_id, seq, spare)
                              VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1)`);
      const taken = scannedTokens(client), exists = existsStmt(); let sq = 0; const spos = new Map();
      for (const p of short.lines) {
        const code = deptOf(p.po); const format = formatFor(client, code);
        for (let i = 0; i < p.need; i++) ins.run(mintOne(taken, exists), client, ws, p.po, p.sku, p.style, p.ean, p.product, p.color, p.size, code, format, runId, ++sq);
        const cur = spos.get(p.po) || { po: p.po, format, labels: 0, skus: 0 }; cur.labels += p.need; cur.skus += 1; spos.set(p.po, cur);
      }
      db.prepare('UPDATE uid_label_run SET summary = ? WHERE id = ?').run(JSON.stringify({ pos: [...spos.values()], moved: [], over: [], new_codes: [], per_key: short.per_key, top_up: true }), runId);
      return runId;
    });
    const runId = tx(); prewarm(client, runId);
    log.log(`[uid-labels] spares top-up run #${runId} ${client} ${ws}: ${short.labels} label(s) across ${short.lines.length} line(s) by ${by}`);
    return { ok: true, run_id: runId, labels: short.labels, lines: short.lines.length, per_key: short.per_key };
  }

  // ════════════════════════════════════════════════════════════════════════════════════════
  // Rendering — two layouts, copied constant for constant from the originals.
  // ════════════════════════════════════════════════════════════════════════════════════════
  const MM = 72 / 25.4;                      // points per millimetre
  const mm = (v) => v * MM;

  function dmModules(payload) {
    if (!bwipjs) throw new Error('bwip-js is not installed — add it to api/package.json');
    const r = bwipjs.raw({ bcid: 'datamatrix', text: payload })[0];
    return { w: r.pixx, h: r.pixy, pixs: r.pixs };
  }
  function c128Bars(text) {
    if (!bwipjs) throw new Error('bwip-js is not installed — add it to api/package.json');
    const r = bwipjs.raw({ bcid: 'code128', text: String(text) })[0];
    // sbs: alternating bar/space module widths starting with a bar.
    const bars = []; let x = 0;
    for (let i = 0; i < r.sbs.length; i++) { const w = r.sbs[i]; if (i % 2 === 0) bars.push([x, w]); x += w; }
    return { modules: x, bars };
  }
  // Draw a DataMatrix as filled squares. `box` is the full square the modules fill (edge to
  // edge, after the quiet zone the caller has already allowed for).
  function drawDM(doc, dm, x, yTop, box) {
    const cell = box / Math.max(dm.w, dm.h);
    doc.save().fillColor('#000');
    for (let r = 0; r < dm.h; r++) for (let c = 0; c < dm.w; c++) {
      if (dm.pixs[r * dm.w + c]) doc.rect(x + c * cell, yTop + r * cell, cell + 0.02, cell + 0.02).fill();
    }
    doc.restore();
  }
  function drawBars(doc, bc, x, yTop, moduleW, height, color) {
    doc.save().fillColor(color || '#000');
    for (const [bx, bw] of bc.bars) doc.rect(x + bx * moduleW, yTop, bw * moduleW + 0.01, height).fill();
    doc.restore();
  }

  // ── Standard 76×36 mm (landscape) — the canvas generator at 300 dpi, in points ──
  // Every constant below is the original's, converted px→pt (300 dpi → 72 pt/in).
  const STD = {
    W: mm(76), H: mm(36), pad: mm(3), dmTarget: mm(16), qz: mm(1), lineStep: mm(3.0), colorOff: mm(3.6),
    headPt: 8.4, bodyPt: 7.2, skuMaxPt: 13.2, skuMinPt: 8.4, bcHeight: mm(9), bcBottomPad: mm(1),
    dpi: 300,
  };
  const px2pt = (px) => px * 72 / 300;
  const stdSkuLines = (sku) => {
    const s = String(sku || ''); const di = s.indexOf('-');
    if (di > 0 && di < s.length - 1) return [s.slice(0, di), s.slice(di + 1)];
    const mid = Math.ceil(s.length / 2); return [s.slice(0, mid), s.slice(mid)];
  };
  function drawStandard(doc, L) {
    const { W, H, pad } = STD;
    doc.font('Helvetica');
    // Left column: product (truncated at 20 chars), colour, size, style, UID — top-aligned.
    doc.fontSize(STD.headPt).text(String(L.product || '').slice(0, 20), pad, pad, { lineBreak: false, baseline: 'top' });
    doc.fontSize(STD.bodyPt);
    const colorY = pad + STD.colorOff, sizeY = colorY + STD.lineStep, styleY = sizeY + STD.lineStep, uidY = styleY + STD.lineStep;
    if (L.color && L.color.toLowerCase() !== 'size') doc.text(L.color, pad, colorY, { lineBreak: false, baseline: 'top' });
    if (L.size) doc.text('Size: ' + L.size, pad, sizeY, { lineBreak: false, baseline: 'top' });
    if (L.style) doc.text(L.style, pad, styleY, { lineBreak: false, baseline: 'top' });
    doc.text(L.uid, pad, uidY, { lineBreak: false, baseline: 'top' });

    // DataMatrix top-right. The original asked bwip-js (browser build) for scales 8 down to 2
    // and kept the first whose canvas fitted inside 16 mm (189 px at 300 dpi), falling back to
    // scale 3. That build draws 2 px per module per unit of scale, so a 24-module symbol lands
    // on 6 px/module (144 px), not 7. Reproduced exactly, then drawn with a 1 mm white border.
    const payload = `${L.style}-${L.sku};${L.uid}`;
    const dm = dmModules(payload);
    const targetPx = Math.round(16 / 25.4 * 300);
    let pxPerModule = 3 * 2;                                    // the original's fallback (scale 3)
    for (const sc of [8, 7, 6, 5, 4, 3, 2]) { if (dm.w * sc * 2 <= targetPx) { pxPerModule = sc * 2; break; } }
    const dmPt = px2pt(dm.w * pxPerModule);
    const dx = W - pad - (dmPt + STD.qz * 2), dy = pad;
    drawDM(doc, dm, dx + STD.qz, dy + STD.qz, dmPt);
    const dmBottom = dy + STD.qz + dmPt, dmDrawnW = dmPt + STD.qz * 2;

    // SKU in two lines under the symbol, right-aligned, sized down until it fits the symbol's width + 4 mm.
    const [l1, l2] = stdSkuLines(L.sku);
    const availW = dmDrawnW + mm(4), side = mm(0.5);
    let pt = STD.skuMaxPt;
    const fits = (p) => { doc.fontSize(p); return Math.max(doc.widthOfString(l1), doc.widthOfString(l2)) <= availW - side; };
    while (pt > STD.skuMinPt && !fits(pt)) pt -= 0.4;
    doc.fontSize(pt);
    const ty = dmBottom + mm(3);
    doc.text(l1, W - pad - doc.widthOfString(l1), ty, { lineBreak: false, baseline: 'top' });
    doc.text(l2, W - pad - doc.widthOfString(l2), ty + pt * 1.1, { lineBreak: false, baseline: 'top' });

    // Code128 of the SKU along the bottom-left. The original tried bar widths of 0.50, 0.45,
    // 0.40 and 0.33 mm (as whole pixels: 6, 5, 5, 4) with 1.5 mm then 1 mm margins and kept
    // the first that fitted the label width.
    const bc = c128Bars(L.sku);
    const barPx = [6, 5, 5, 4], marginPx = [18, 12];
    const fullW = W - pad * 2;
    let chosen = null;
    outer: for (const m of marginPx) for (const b of barPx) {
      const wPt = px2pt(m * 2 + bc.modules * b);
      if (wPt <= fullW) { chosen = { m, b }; break outer; }
    }
    if (!chosen) chosen = { m: 12, b: 4 };
    // JsBarcode's margin surrounds the bars on all four sides, so its canvas is the bar height
    // plus two margins tall; the original placed that canvas 1 mm off the bottom and painted
    // it white first (which is what hides part of a long SKU's second line).
    const bcH = STD.bcHeight, bcW = px2pt(chosen.m * 2 + bc.modules * chosen.b), canvasH = bcH + 2 * px2pt(chosen.m);
    const bcX = pad, bcY = H - canvasH - STD.bcBottomPad;
    doc.save().fillColor('#fff').rect(bcX, bcY, bcW, canvasH).fill().restore();
    drawBars(doc, bc, bcX + px2pt(chosen.m), bcY + px2pt(chosen.m), px2pt(chosen.b), bcH, '#000');
  }

  // ── Footwear 36×76 mm (portrait) — the reportlab generator, in points, y measured from the top ──
  const FW = {
    W: mm(36), H: mm(76), headPt: 8.0, bodyPt: 7.0, bigPt: 16.0,
    sideMargin: mm(3.0), bcSideMargin: mm(0.2), dmSize: mm(20.0), dmQuiet: 2 /* modules, as pystrich */,
    uidGap: mm(4.5), bcTopGap: mm(7.0), bcHeight: mm(5.0), hrGap: mm(2.5), dividerGap: mm(2.5), textTopGap: mm(9.5),
    bottomDmPad: mm(1.0),
    // reportlab Code128 defaults: barWidth 0.0075 in, quiet zones max(0.25 in, 10 × barWidth).
    rlBarW: 0.0075 * 72, rlQuiet: Math.max(0.25 * 72, 10 * 0.0075 * 72),
  };
  const fwSplitSku = (sku) => { const s = str(sku); return s.length > 3 ? [s.slice(0, -3), s.slice(-3)] : ['', s]; };
  // reportlab baselines → pdfkit: pdfkit's `baseline:'alphabetic'` puts the baseline at y.
  function fwText(doc, s, x, baselineY, size, align) {
    doc.font('Helvetica-Bold').fontSize(size);
    const w = doc.widthOfString(s);
    const xx = align === 'right' ? x - w : align === 'center' ? x - w / 2 : x;
    doc.text(s, xx, baselineY, { lineBreak: false, baseline: 'alphabetic' });
  }
  function fwWrap(doc, text, maxW, size, maxLines) {
    doc.font('Helvetica-Bold').fontSize(size);
    const words = str(text).split(/\s+/).filter(Boolean);
    const lines = []; let cur = '';
    for (const w of words) {
      const trial = (cur + ' ' + w).trim();
      if (doc.widthOfString(trial) <= maxW) cur = trial;
      else { if (cur) lines.push(cur); cur = w; if (lines.length >= maxLines) break; }
    }
    if (cur && lines.length < maxLines) lines.push(cur);
    return lines;
  }
  function drawFootwear(doc, L) {
    const { W, H } = FW;
    const ean = L.ean || L.sku;
    const payload = (L.style && L.sku && L.uid) ? `${L.style}-${L.sku};${L.uid}` : '';
    const dm = payload ? dmModules(payload) : null;
    // DataMatrix flush to the top-left and bottom-left corners, stretched to the 20 mm box.
    // pystrich's PNG carried a 2-module quiet zone, so the symbol sits inside the box with
    // that border; the box itself is what is 20 mm.
    const dmBox = FW.dmSize;
    const dmDraw = (yTop) => {
      if (!dm) return;
      const cell = dmBox / (dm.w + FW.dmQuiet * 2);
      doc.save().fillColor('#fff').rect(0, yTop, dmBox, dmBox).fill().restore();
      drawDM(doc, dm, FW.dmQuiet * cell, yTop + FW.dmQuiet * cell, cell * dm.w);
    };
    const topDmY = 0;
    dmDraw(topDmY);
    // SKU beside the top symbol: last three characters big, the rest small above, right-aligned.
    const [small, big] = fwSplitSku(L.sku);
    const skuX = W - FW.sideMargin;
    const centerTop = topDmY + dmBox / 2;
    const bigYTop = centerTop + FW.bigPt * 0.4;          // reportlab: centre − 0.4·pt (y up) → centre + 0.4·pt (y down)
    if (big) fwText(doc, big, skuX, bigYTop, FW.bigPt, 'right');
    else if (L.sku) fwText(doc, L.sku, skuX, bigYTop, FW.bigPt, 'right');
    const smallYTop = bigYTop - mm(5.0);
    if (small) fwText(doc, small, skuX, smallYTop, FW.bodyPt, 'right');

    // UID centred under the symbol.
    const uidY = topDmY + dmBox + FW.uidGap;
    if (L.uid) fwText(doc, L.uid, W / 2, uidY, FW.bodyPt, 'center');

    // Code128 of the EAN (or SKU): reportlab's symbol — quiet zones included — scaled so its
    // total width is 1.2 × 1.3 × (label − 0.4 mm), centred. The quiet zones fall off the label;
    // the bars stay inside it. Dark grey, as the original.
    const bc = c128Bars(ean || '000');
    const rlWidth = bc.modules * FW.rlBarW + 2 * FW.rlQuiet;
    const target = 1.3 * (W - 2 * FW.bcSideMargin);
    const desired = 1.2 * target;
    const sx = desired / rlWidth;
    const bcBottom = uidY + FW.bcTopGap;                   // reportlab: bars drawn upward from bc_y
    const bcTop = bcBottom - FW.bcHeight;
    const x0 = W / 2 - desired / 2 + FW.rlQuiet * sx;
    doc.save().rect(0, 0, W, H).clip();
    drawBars(doc, bc, x0, bcTop, FW.rlBarW * sx, FW.bcHeight, '#737373');
    doc.restore();

    // Human-readable digits, divider, then product / colour / size.
    const hrY = bcBottom + FW.hrGap;
    if (ean) fwText(doc, ean, W / 2, hrY, FW.bodyPt, 'center');
    const dividerY = hrY + FW.dividerGap;
    doc.save().lineWidth(0.4).strokeColor('#000').moveTo(0, dividerY).lineTo(W, dividerY).stroke().restore();
    const maxW = W - 2 * FW.sideMargin;
    const lines = fwWrap(doc, L.product, maxW, FW.bodyPt, 2);
    if (L.color) lines.push(L.color);
    if (L.size) lines.push('Size: ' + L.size);
    // The original put the first baseline 9.5 mm under the divider regardless, so a two-line
    // product name plus colour ran "Size:" under the bottom symbol. The gap is kept whenever
    // the block fits and shrunk only as far as needed when it would not — labels that fitted
    // before are drawn exactly as before.
    const lineH = FW.bodyPt * 1.4;
    const bottomDmTop = H - FW.bottomDmPad - FW.dmSize;
    const lastBaselineMax = bottomDmTop - mm(1.2);            // descenders clear the symbol
    let textY = dividerY + FW.textTopGap;
    const lastBaseline = textY + (lines.length - 1) * lineH;
    if (lines.length && lastBaseline > lastBaselineMax) {
      textY = Math.max(dividerY + FW.bodyPt + mm(1.0), lastBaselineMax - (lines.length - 1) * lineH);
    }
    for (const line of lines) { fwText(doc, line, FW.sideMargin, textY, FW.bodyPt, 'left'); textY += lineH; }

    // Bottom symbol and SKU, mirrored.
    const bottomDmY = H - FW.bottomDmPad - dmBox;
    dmDraw(bottomDmY);
    const centerBottom = bottomDmY + dmBox / 2;
    const bigYBottom = centerBottom + FW.bigPt * 0.4;
    if (big) fwText(doc, big, skuX, bigYBottom, FW.bigPt, 'right');
    else if (L.sku) fwText(doc, L.sku, skuX, bigYBottom, FW.bigPt, 'right');
    if (small) fwText(doc, small, skuX, bigYBottom - mm(5.0), FW.bodyPt, 'right');
  }

  // One PDF, one page per label. Returns a Buffer.
  function renderPdf(labels, format) {
    const fw = format === 'footwear';
    const size = fw ? [FW.W, FW.H] : [STD.W, STD.H];
    return new Promise((resolve, reject) => {
      const doc = new PDFDocument({ size, margin: 0, autoFirstPage: false, compress: true,
        info: { Title: `UID labels (${fw ? 'footwear 36×76' : 'standard 76×36'})`, Author: 'VelOzity Pinpoint' } });
      const chunks = [];
      doc.on('data', (c) => chunks.push(c));
      doc.on('end', () => resolve(Buffer.concat(chunks)));
      doc.on('error', reject);
      // A PO can run to thousands of labels; yielding every 50 pages keeps the API answering
      // other requests while a big file builds.
      (async () => {
        try {
          let n = 0;
          for (const L of labels) {
            doc.addPage({ size, margin: 0 });
            if (fw) drawFootwear(doc, L); else drawStandard(doc, L);
            if (++n % 50 === 0) await new Promise(r => setImmediate(r));
          }
          doc.end();
        } catch (e) { reject(e); }
      })();
    });
  }

  // Render a run's files one PO at a time right after the run is created. Each file is small
  // work; doing them now means the email's "ready to print" is literally true and a whole-run
  // zip never waits on rendering. Never runs two at once; failures are logged, never thrown.
  const prewarmQueue = [];
  let prewarming = false;
  function prewarm(client, runId) {
    prewarmQueue.push({ client, runId });
    if (prewarming) return;
    prewarming = true;
    (async () => {
      while (prewarmQueue.length) {
        const { client: c, runId: id } = prewarmQueue.shift();
        try {
          const pos = db.prepare('SELECT DISTINCT po_number po FROM uid_label WHERE run_id = ? ORDER BY po_number').all(id).map(r => r.po);
          const t0 = Date.now();
          for (const po of pos) { await fileFor(c, id, po); await new Promise(r => setImmediate(r)); }
          log.log(`[uid-labels] run #${id}: ${pos.length} PDF(s) rendered in ${Date.now() - t0} ms`);
        } catch (e) { log.warn(`[uid-labels] prewarm run #${id} failed:`, e.message); }
      }
      prewarming = false;
    })();
  }

  // A ZIP written by hand (STORE, no compression — PDFs are already deflated) so there is no
  // new dependency and the whole thing streams: each file's header and bytes go out as they
  // are ready, the central directory last. Data descriptors carry CRC and sizes after the data.
  const CRC_TABLE = (() => { const t = new Uint32Array(256); for (let n = 0; n < 256; n++) { let c = n; for (let k = 0; k < 8; k++) c = c & 1 ? 0xEDB88320 ^ (c >>> 1) : c >>> 1; t[n] = c >>> 0; } return t; })();
  const crc32 = (buf) => { let c = 0xFFFFFFFF; for (let i = 0; i < buf.length; i++) c = CRC_TABLE[(c ^ buf[i]) & 0xFF] ^ (c >>> 8); return (c ^ 0xFFFFFFFF) >>> 0; };
  const dosTime = (d) => ({ time: ((d.getHours() << 11) | (d.getMinutes() << 5) | (d.getSeconds() >> 1)) & 0xFFFF, date: (((d.getFullYear() - 1980) << 9) | ((d.getMonth() + 1) << 5) | d.getDate()) & 0xFFFF });
  function zipStream(res, files /* async iterable of {name, bytes} */) {
    const entries = []; let offset = 0; const now = dosTime(new Date());
    const w = (b) => { res.write(b); offset += b.length; };
    return (async () => {
      for await (const f of files) {
        const name = Buffer.from(f.name, 'utf8'), crc = crc32(f.bytes), size = f.bytes.length, at = offset;
        const h = Buffer.alloc(30);
        h.writeUInt32LE(0x04034b50, 0); h.writeUInt16LE(20, 4); h.writeUInt16LE(0x0808, 6); h.writeUInt16LE(0, 8);
        h.writeUInt16LE(now.time, 10); h.writeUInt16LE(now.date, 12); h.writeUInt32LE(0, 14); h.writeUInt32LE(0, 18); h.writeUInt32LE(0, 22);
        h.writeUInt16LE(name.length, 26); h.writeUInt16LE(0, 28);
        w(h); w(name); w(f.bytes);
        const dd = Buffer.alloc(16); dd.writeUInt32LE(0x08074b50, 0); dd.writeUInt32LE(crc, 4); dd.writeUInt32LE(size, 8); dd.writeUInt32LE(size, 12); w(dd);
        entries.push({ name, crc, size, at });
      }
      const cdStart = offset;
      for (const e of entries) {
        const c = Buffer.alloc(46);
        c.writeUInt32LE(0x02014b50, 0); c.writeUInt16LE(20, 4); c.writeUInt16LE(20, 6); c.writeUInt16LE(0x0808, 8); c.writeUInt16LE(0, 10);
        c.writeUInt16LE(now.time, 12); c.writeUInt16LE(now.date, 14); c.writeUInt32LE(e.crc, 16); c.writeUInt32LE(e.size, 20); c.writeUInt32LE(e.size, 24);
        c.writeUInt16LE(e.name.length, 28); c.writeUInt16LE(0, 30); c.writeUInt16LE(0, 32); c.writeUInt16LE(0, 34); c.writeUInt16LE(0, 36); c.writeUInt32LE(0, 38); c.writeUInt32LE(e.at, 42);
        w(c); w(e.name);
      }
      const cdSize = offset - cdStart;
      const end = Buffer.alloc(22);
      end.writeUInt32LE(0x06054b50, 0); end.writeUInt16LE(0, 4); end.writeUInt16LE(0, 6); end.writeUInt16LE(entries.length, 8); end.writeUInt16LE(entries.length, 10);
      end.writeUInt32LE(cdSize, 12); end.writeUInt32LE(cdStart, 16); end.writeUInt16LE(0, 20);
      w(end); res.end();
      return entries.length;
    })();
  }

  const labelRow = (r) => ({ uid: r.uid, po: r.po_number, sku: r.sku_code, style: r.style, ean: r.ean, product: r.product, color: r.color, size: r.size, format: r.format });

  // The PDF for one PO within one run — rendered once, cached in the database.
  async function fileFor(client, runId, po) {
    const cached = db.prepare('SELECT bytes, labels FROM uid_label_file WHERE run_id = ? AND po_number = ?').get(runId, po);
    if (cached) return { bytes: cached.bytes, labels: cached.labels };
    const rows = db.prepare(`SELECT * FROM uid_label WHERE run_id = ? AND po_number = ? AND client_id = ? ORDER BY seq`).all(runId, po, client);
    if (!rows.length) return null;
    const formats = [...new Set(rows.map(r => r.format))];
    // A PO has one department code, so one format; defensive all the same.
    const bytes = await renderPdf(rows.map(labelRow), formats[0]);
    db.prepare(`INSERT OR REPLACE INTO uid_label_file (run_id, po_number, bytes, labels) VALUES (?, ?, ?, ?)`).run(runId, po, bytes, rows.length);
    return { bytes, labels: rows.length };
  }

  // ── Email ──
  function recipients() {
    const split = (s) => String(s || '').split(/[,;\s]+/).map(x => x.trim()).filter(Boolean);
    return { to: split(process.env.UID_LABEL_TO), cc: split(process.env.UID_LABEL_CC),
             from: process.env.UID_LABEL_FROM || process.env.ELEVATE_FROM || process.env.WEEKLY_REPORT_FROM
                || process.env.MONTHLY_CLIENT_REPORT_FROM || process.env.EXCEPTION_EMAIL_FROM || null };
  }
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  function emailHtml(run, summary, week) {
    const wk = isoWeek(week);
    const pos = summary.pos || [];
    const fw = pos.filter(p => p.format === 'footwear'), st = pos.filter(p => p.format !== 'footwear');
    const list = (arr) => arr.map(p => `<tr><td style="padding:4px 10px 4px 0;font-family:ui-monospace,Menlo,monospace">${esc(p.po)}</td><td style="padding:4px 10px;text-align:right">${p.labels}</td><td style="padding:4px 0 4px 10px;color:#6E6E73">${p.skus} SKU${p.skus === 1 ? '' : 's'}</td></tr>`).join('');
    const block = (title, arr) => arr.length ? `<h3 style="margin:18px 0 6px;font-size:13px">${title} · ${arr.reduce((a, p) => a + p.labels, 0)} labels</h3><table style="border-collapse:collapse;font-size:13px">${list(arr)}</table>` : '';
    const notes = [];
    if (summary.moved && summary.moved.length) notes.push(`${summary.moved.length} PO line${summary.moved.length === 1 ? '' : 's'} moved from an earlier week — nothing printed for those; choose on the page whether to download again or issue new.`);
    if (summary.new_codes && summary.new_codes.length) notes.push(`New department code${summary.new_codes.length === 1 ? '' : 's'} ${summary.new_codes.map(c => c.code).join(', ')} printed as standard — review on the page.`);
    if (summary.over && summary.over.length) notes.push(`${summary.over.length} PO line${summary.over.length === 1 ? '' : 's'} now plan fewer units than already issued — nothing printed, shown as over-issued.`);
    const kind = run.kind === 'extra' ? `Extra labels requested by ${esc(run.trigger_by || 'the team')}` : run.kind === 'spare' ? `Spare labels — ${(summary.per_key || 5)} per PO / SKU on first issue, keep them apart from the plan labels` : 'Plan upload';
    return `<div style="font-family:-apple-system,Segoe UI,Helvetica,Arial,sans-serif;color:#1C1C1E;max-width:640px">
      <p style="margin:0 0 4px;font-size:12px;letter-spacing:.08em;text-transform:uppercase;color:#6E6E73">Pinpoint · UID labels</p>
      <h2 style="margin:0 0 10px;font-size:20px">${wk} — ${run.labels} label${run.labels === 1 ? '' : 's'} ready to print</h2>
      <p style="margin:0 0 14px;font-size:14px;color:#6E6E73">${kind} · run #${run.id}</p>
      ${block('Footwear · 36×76', fw)}${block('Standard · 76×36', st)}
      ${notes.length ? `<ul style="margin:16px 0;padding-left:18px;font-size:13px">${notes.map(n => `<li>${esc(n)}</li>`).join('')}</ul>` : ''}
      <p style="margin:22px 0 0"><a href="${PAGE_URL}" style="display:inline-block;padding:11px 18px;border-radius:9px;background:#1C1C1E;color:#fff;text-decoration:none;font-weight:600;font-size:14px">Open the print queue →</a></p>
      <p style="margin:14px 0 0;font-size:12px;color:#6E6E73">One PDF per PO. Print at 100% scale, no fit-to-page.</p>
    </div>`;
  }
  async function emailRun(runId) {
    const run = db.prepare('SELECT * FROM uid_label_run WHERE id = ?').get(runId);
    if (!run) return { sent: false, reason: 'no_run' };
    const r = recipients();
    if (!r.to.length || !r.from) {
      db.prepare('UPDATE uid_label_run SET email_error = ? WHERE id = ?').run('UID_LABEL_TO / from address not set', runId);
      return { sent: false, reason: 'no_recipients' };
    }
    const summary = JSON.parse(run.summary || '{}');
    const subject = `UID labels ${isoWeek(run.week_start)} — ${run.labels} ready${run.kind === 'extra' ? ' (extra)' : run.kind === 'spare' ? ' (spares)' : ''}`;
    try {
      const out = await sendViaResend({ from: r.from, to: r.to, cc: r.cc, subject, html: emailHtml(run, summary, run.week_start) });
      db.prepare(`UPDATE uid_label_run SET emailed_at = datetime('now'), email_error = NULL, emailed_via = 'run' WHERE id = ?`).run(runId);
      return { sent: true, id: out && out.id };
    } catch (e) {
      db.prepare('UPDATE uid_label_run SET email_error = ? WHERE id = ?').run(String(e.message || e), runId);
      log.warn('[uid-labels] email failed:', e.message);
      return { sent: false, reason: String(e.message || e) };
    }
  }

  // A new run: emailed on its own only when the digest is off. Otherwise it waits, visible on
  // the page as "in today's digest", and goes out with everything else at DIGEST_HOUR.
  function queueEmail(runId) {
    if (!DIGEST_ON) return emailRun(runId).catch(() => {});
    return Promise.resolve({ sent: false, reason: 'digest' });
  }

  // ── Daily digest ──
  const SYD = 'Australia/Sydney';
  const sydDay = (d) => new Intl.DateTimeFormat('en-CA', { timeZone: SYD, year: 'numeric', month: '2-digit', day: '2-digit' }).format(d || new Date());
  const sydHour = () => Number(new Intl.DateTimeFormat('en-AU', { timeZone: SYD, hour: 'numeric', hour12: false }).format(new Date())) % 24;
  // Runs waiting for a digest: never emailed, created in the last 3 days (older unsent runs
  // predate the digest and would only confuse the first one).
  const pendingStmt = () => db.prepare(`SELECT * FROM uid_label_run WHERE emailed_at IS NULL AND created_at > datetime('now', '-3 days') AND (labels > 0 OR summary LIKE '%"moved":[{%') ORDER BY client_id, week_start, id`);
  function digestHtml(runs) {
    const byWeek = new Map();
    for (const r of runs) {
      const w = byWeek.get(r.week_start) || { week: r.week_start, labels: 0, plan: 0, extra: 0, pos: new Map(), moved: 0, over: 0, new_codes: new Set() };
      const sm = JSON.parse(r.summary || '{}');
      w.labels += r.labels; if (r.kind === 'extra') w.extra++; else if (r.kind === 'spare') w.spare = (w.spare || 0) + 1; else w.plan++;
      for (const p of (sm.pos || [])) { const c = w.pos.get(p.po) || { po: p.po, format: p.format, labels: 0 }; c.labels += p.labels; w.pos.set(p.po, c); }
      w.moved += (sm.moved || []).length; w.over += (sm.over || []).length; for (const c of (sm.new_codes || [])) w.new_codes.add(c.code);
      byWeek.set(r.week_start, w);
    }
    const total = runs.reduce((a, r) => a + r.labels, 0);
    const list = (arr) => arr.map(p => `<tr><td style="padding:3px 10px 3px 0;font-family:ui-monospace,Menlo,monospace">${esc(p.po)}</td><td style="padding:3px 10px;text-align:right">${p.labels}</td><td style="padding:3px 0 3px 10px;color:#6E6E73">${p.format === 'footwear' ? 'footwear 36×76' : 'standard 76×36'}</td></tr>`).join('');
    const weeks = [...byWeek.values()].sort((a, b) => a.week.localeCompare(b.week)).map(w => {
      const notes = [];
      if (w.moved) notes.push(`${w.moved} PO line${w.moved === 1 ? '' : 's'} moved from an earlier week — nothing printed; choose on the page.`);
      if (w.new_codes.size) notes.push(`New department code${w.new_codes.size === 1 ? '' : 's'} ${[...w.new_codes].join(', ')} printed as standard — review on the page.`);
      if (w.over) notes.push(`${w.over} PO line${w.over === 1 ? '' : 's'} plan fewer units than issued — shown as over-issued.`);
      const runsTxt = [w.plan ? `${w.plan} plan run${w.plan === 1 ? '' : 's'}` : null, w.spare ? `${w.spare} spare run${w.spare === 1 ? '' : 's'}` : null, w.extra ? `${w.extra} extra${w.extra === 1 ? '' : 's'}` : null].filter(Boolean).join(' · ');
      return `<h3 style="margin:18px 0 6px;font-size:14px">${isoWeek(w.week)} · ${w.labels} label${w.labels === 1 ? '' : 's'} <span style="font-weight:400;color:#6E6E73">· ${runsTxt}</span></h3>
        ${w.pos.size ? `<table style="border-collapse:collapse;font-size:13px">${list([...w.pos.values()].sort((a, b) => a.po.localeCompare(b.po)))}</table>` : ''}
        ${notes.length ? `<ul style="margin:8px 0 0;padding-left:18px;font-size:12.5px;color:#3A3A3C">${notes.map(n => `<li>${esc(n)}</li>`).join('')}</ul>` : ''}`;
    }).join('');
    return `<div style="font-family:-apple-system,Segoe UI,Helvetica,Arial,sans-serif;color:#1C1C1E;max-width:640px">
      <p style="margin:0 0 4px;font-size:12px;letter-spacing:.08em;text-transform:uppercase;color:#6E6E73">Pinpoint · UID labels · daily digest</p>
      <h2 style="margin:0 0 10px;font-size:20px">${total} label${total === 1 ? '' : 's'} ready to print</h2>
      <p style="margin:0 0 6px;font-size:14px;color:#6E6E73">Everything issued since the last digest, across ${runs.length} run${runs.length === 1 ? '' : 's'}.</p>
      ${weeks}
      <p style="margin:22px 0 0"><a href="${PAGE_URL}" style="display:inline-block;padding:11px 18px;border-radius:9px;background:#1C1C1E;color:#fff;text-decoration:none;font-weight:600;font-size:14px">Open the print queue</a></p>
      <p style="margin:14px 0 0;font-size:12px;color:#6E6E73">One PDF per PO. Print at 100% scale, no fit-to-page.</p>
    </div>`;
  }
  // One email per client that has runs waiting. `onlyClient` limits it (the page's "Send digest now").
  async function sendDigest(onlyClient) {
    const all = pendingStmt().all().filter(r => !onlyClient || r.client_id === onlyClient);
    const byClient = new Map(); for (const r of all) (byClient.get(r.client_id) || byClient.set(r.client_id, []).get(r.client_id)).push(r);
    const out = [];
    for (const [client, runs] of byClient) {
      const r = recipients();
      if (!r.to.length || !r.from) { const e = 'UID_LABEL_TO / from address not set'; db.prepare(`UPDATE uid_label_run SET email_error = ? WHERE id IN (${runs.map(() => '?').join(',')})`).run(e, ...runs.map(x => x.id)); out.push({ client, runs: runs.length, sent: false, reason: e }); continue; }
      const labels = runs.reduce((a, x) => a + x.labels, 0);
      const weeks = [...new Set(runs.map(x => isoWeek(x.week_start)))].join(', ');
      const subject = `UID labels digest — ${labels} ready (${weeks})`;
      try {
        const res = await sendViaResend({ from: r.from, to: r.to, cc: r.cc, subject, html: digestHtml(runs) });
        db.prepare(`UPDATE uid_label_run SET emailed_at = datetime('now'), email_error = NULL, emailed_via = 'digest' WHERE id IN (${runs.map(() => '?').join(',')})`).run(...runs.map(x => x.id));
        out.push({ client, runs: runs.length, labels, sent: true, id: res && res.id });
      } catch (e) {
        db.prepare(`UPDATE uid_label_run SET email_error = ? WHERE id IN (${runs.map(() => '?').join(',')})`).run(String(e.message || e), ...runs.map(x => x.id));
        log.warn('[uid-labels] digest failed:', e.message); out.push({ client, runs: runs.length, sent: false, reason: String(e.message || e) });
      }
    }
    return { ok: true, sent: out };
  }
  // Last digest day (Sydney) from the ledger, so a restart never sends twice.
  function lastDigestDay() {
    const r = db.prepare(`SELECT MAX(emailed_at) t FROM uid_label_run WHERE emailed_via = 'digest'`).get();
    return r && r.t ? sydDay(new Date(r.t.replace(' ', 'T') + 'Z')) : null;
  }
  let digestDayDone = null;
  function digestTick() {
    try {
      if (!DIGEST_ON) return;
      const today = sydDay();
      if (digestDayDone === today || sydHour() < DIGEST_HOUR) return;
      if (lastDigestDay() === today) { digestDayDone = today; return; }
      digestDayDone = today;                       // a day with nothing pending is also done
      if (pendingStmt().all().length) sendDigest().then(o => log.info('[uid-labels] digest:', JSON.stringify(o.sent))).catch(e => log.warn('[uid-labels] digest:', e.message));
    } catch (e) { log.warn('[uid-labels] digest tick:', e.message); }
  }
  if (DIGEST_ON && process.env.NODE_ENV !== 'test') { setInterval(digestTick, 10 * 60 * 1000).unref(); setTimeout(digestTick, 30 * 1000).unref(); }
  function digestStatus(client) {
    const pending = pendingStmt().all().filter(r => r.client_id === client);
    return { on: DIGEST_ON, hour: DIGEST_HOUR, pending_runs: pending.length, pending_labels: pending.reduce((a, r) => a + r.labels, 0), last_sent: (db.prepare(`SELECT MAX(emailed_at) t FROM uid_label_run WHERE emailed_via = 'digest' AND client_id = ?`).get(client) || {}).t || null };
  }

  // ── Hook called by the plan upload ──
  // Non-fatal by contract: the plan is already saved; anything that goes wrong here is logged
  // and shown on the page, never surfaced as an upload failure.
  function onPlanSaved(client, monday, rows, by) {
    try {
      const out = reconcile(client, monday, rows, by || 'plan upload');
      if (out.run_id) queueEmail(out.run_id);
      if (out.spare_run_id) queueEmail(out.spare_run_id);
      return out;
    } catch (e) {
      log.error('[uid-labels] reconcile failed (non-fatal):', e);
      return { ok: false, error: String(e.message || e) };
    }
  }

  // ════ Routes ════
  const guard = [authenticateRequest, internalOnly];

  // Weeks with anything: runs, issued counts, planned counts.
  router.get('/weeks', ...guard, auditLog('view_uid_labels'), (req, res) => {
    try {
      const client = curClient();
      seedFormats(client);
      const weeks = db.prepare(`SELECT week_start, COUNT(*) runs, SUM(labels) labels, MAX(created_at) last_at
                                  FROM uid_label_run WHERE client_id = ? GROUP BY week_start ORDER BY week_start DESC LIMIT 30`).all(client);
      const newCodes = db.prepare(`SELECT COUNT(*) n FROM uid_label_format WHERE client_id = ? AND is_new = 1`).get(client).n;
      res.json({ ok: true, weeks: weeks.map(w => ({ ...w, label: isoWeek(w.week_start) })), new_codes: newCodes, bwip: !!bwipjs });
    } catch (e) { res.status(500).json({ ok: false, error: String(e.message || e) }); }
  });

  // One week in full: every PO with planned vs issued, every run with its files, moves.
  router.get('/week/:ws', ...guard, auditLog('view_uid_labels_week'), (req, res) => {
    try {
      const client = curClient();
      if (!ymdOk(req.params.ws)) return res.status(400).json({ ok: false, error: 'bad week' });
      const ws = mondayOf(req.params.ws);
      const plan = planRowsFor(ws, client) || [];
      const planned = new Map();
      for (const r of plan) {
        const po = str(r.po_number), sku = str(r.sku_code); if (!po || !sku) continue;
        const k = po + '\u0000' + sku;
        planned.set(k, (planned.get(k) || 0) + Math.max(0, Math.floor(Number(r.target_qty) || 0)));
      }
      const issued = db.prepare(`SELECT po_number po, sku_code sku, format, dept_code, SUM(CASE WHEN spare = 0 THEN 1 ELSE 0 END) n, SUM(spare) spares, MIN(moved_from) moved_from, MAX(issued_at) last_at
                                   FROM uid_label WHERE client_id = ? AND week_start = ? GROUP BY po_number, sku_code`).all(client, ws);
      const lines = new Map();
      for (const [k, qty] of planned) { const [po, sku] = k.split('\u0000'); lines.set(k, { po, sku, planned: qty, issued: 0, format: null, dept: deptOf(po), moved_from: null }); }
      for (const i of issued) {
        const k = i.po + '\u0000' + i.sku;
        const cur = lines.get(k) || { po: i.po, sku: i.sku, planned: 0, issued: 0, format: null, dept: i.dept_code, moved_from: null };
        cur.issued = i.n; cur.spares = i.spares || 0; cur.format = i.format; cur.moved_from = i.moved_from || null; cur.dept = i.dept_code || cur.dept;
        lines.set(k, cur);
      }
      const fmtOf = new Map(db.prepare('SELECT code, format, is_new FROM uid_label_format WHERE client_id = ?').all(client).map(r => [r.code, r]));
      const pos = new Map();
      for (const l of lines.values()) {
        const f = fmtOf.get(l.dept);
        l.format = l.format || (f ? f.format : 'standard');
        l.dept_new = !!(f && f.is_new);
        const p = pos.get(l.po) || { po: l.po, dept: l.dept, format: l.format, dept_new: l.dept_new, planned: 0, issued: 0, spares: 0, skus: 0, moved_from: null, lines: [] };
        p.planned += l.planned; p.issued += l.issued; p.spares += (l.spares || 0); p.skus += 1; p.lines.push(l);
        if (l.moved_from) p.moved_from = l.moved_from;
        pos.set(l.po, p);
      }
      const runs = db.prepare(`SELECT * FROM uid_label_run WHERE client_id = ? AND week_start = ? ORDER BY id DESC`).all(client, ws).map(r => {
        const files = db.prepare(`SELECT po_number po, format, COUNT(*) labels, MIN(seq) seq FROM uid_label WHERE run_id = ? GROUP BY po_number ORDER BY po_number`).all(r.id);
        const reprints = db.prepare(`SELECT po_number po, COUNT(*) n, MAX(at) last_at, MAX(by_user) by_user FROM uid_label_reprint WHERE run_id = ? GROUP BY po_number`).all(r.id);
        const rp = new Map(reprints.map(x => [x.po, x]));
        return { id: r.id, kind: r.kind, by: r.trigger_by, at: r.created_at, labels: r.labels, emailed_at: r.emailed_at, email_error: r.email_error, emailed_via: r.emailed_via, digest_pending: DIGEST_ON && !r.emailed_at && !r.email_error,
                 summary: JSON.parse(r.summary || '{}'),
                 files: files.map(f => ({ ...f, reprints: rp.get(f.po) ? rp.get(f.po).n : 0, last_reprint: rp.get(f.po) ? rp.get(f.po).last_at : null })) };
      });
      // Files from other weeks that moved here: the warehouse chooses on these.
      const movedFiles = db.prepare(`SELECT l.run_id, l.po_number po, l.moved_from, COUNT(*) labels, r.week_start run_week
                                       FROM uid_label l JOIN uid_label_run r ON r.id = l.run_id
                                      WHERE l.client_id = ? AND l.week_start = ? AND l.moved_from IS NOT NULL AND r.week_start <> ?
                                      GROUP BY l.run_id, l.po_number`).all(client, ws, ws);
      res.json({ ok: true, week_start: ws, label: isoWeek(ws), has_plan: planRowsFor(ws, client) != null, digest: digestStatus(client),
                 spares_short: (() => { const sh = spareShortfall(client, ws); return { per_key: sh.per_key, labels: sh.labels, lines: sh.lines.length }; })(),
                 pos: [...pos.values()].sort((a, b) => a.po.localeCompare(b.po)), runs, moved_files: movedFiles,
                 totals: { planned: [...lines.values()].reduce((a, l) => a + l.planned, 0), issued: [...lines.values()].reduce((a, l) => a + l.issued, 0), spares: [...lines.values()].reduce((a, l) => a + (l.spares || 0), 0) } });
    } catch (e) { res.status(500).json({ ok: false, error: String(e.message || e) }); }
  });

  // The PDF for one PO in one run. ?reprint=1 records that the sheet was printed again.
  router.get('/file/:runId/:po', ...guard, auditLog('download_uid_labels'), async (req, res) => {
    try {
      const client = curClient();
      const runId = Number(req.params.runId), po = str(req.params.po);
      const run = db.prepare('SELECT * FROM uid_label_run WHERE id = ? AND client_id = ?').get(runId, client);
      if (!run) return res.status(404).json({ ok: false, error: 'No such run.' });
      const f = await fileFor(client, runId, po);
      if (!f) return res.status(404).json({ ok: false, error: 'No labels for that PO in this run.' });
      if (String(req.query.reprint || '') === '1') db.prepare('INSERT INTO uid_label_reprint (run_id, po_number, by_user) VALUES (?, ?, ?)').run(runId, po, who(req));
      const fmt = db.prepare('SELECT format FROM uid_label WHERE run_id = ? AND po_number = ? LIMIT 1').get(runId, po);
      const name = `${safeName(po)}_${isoWeek(run.week_start)}_${fmt && fmt.format === 'footwear' ? '36x76' : '76x36'}_run${runId}${run.kind === 'spare' ? '_SPARES' : ''}.pdf`;
      res.setHeader('Content-Type', 'application/pdf');
      res.setHeader('Content-Disposition', `attachment; filename="${name}"`);
      res.setHeader('X-Labels', String(f.labels));
      res.send(f.bytes);
    } catch (e) { res.status(500).json({ ok: false, error: String(e.message || e) }); }
  });

  // Selected POs of one run as a zip of their PDFs. ?pos=A,B,C limits it; default is every PO.
  router.get('/zip/:runId', ...guard, auditLog('download_uid_labels_zip'), async (req, res) => {
    try {
      const client = curClient();
      const runId = Number(req.params.runId);
      const run = db.prepare('SELECT * FROM uid_label_run WHERE id = ? AND client_id = ?').get(runId, client);
      if (!run) return res.status(404).json({ ok: false, error: 'No such run.' });
      const all = db.prepare('SELECT DISTINCT po_number po FROM uid_label WHERE run_id = ? ORDER BY po_number').all(runId).map(r => r.po);
      const want = str(req.query.pos) ? new Set(str(req.query.pos).split(',').map(x => x.trim()).filter(Boolean)) : null;
      const pos = want ? all.filter(po => want.has(po)) : all;
      if (!pos.length) return res.status(404).json({ ok: false, error: 'No POs selected.' });
      const wk = isoWeek(run.week_start);
      res.setHeader('Content-Type', 'application/zip');
      res.setHeader('Content-Disposition', `attachment; filename="UID_labels_${wk}_run${runId}${run.kind === 'spare' ? '_SPARES' : ''}${want ? `_${pos.length}POs` : ''}.zip"`);
      res.setHeader('X-Files', String(pos.length));
      const fmtOf = new Map(db.prepare('SELECT po_number po, MIN(format) f FROM uid_label WHERE run_id = ? GROUP BY po_number').all(runId).map(r => [r.po, r.f]));
      async function* files() {
        for (const po of pos) {
          const f = await fileFor(client, runId, po);
          if (f) yield { name: `${safeName(po)}_${wk}_${fmtOf.get(po) === 'footwear' ? '36x76' : '76x36'}_run${runId}${run.kind === 'spare' ? '_SPARES' : ''}.pdf`, bytes: f.bytes };
        }
      }
      await zipStream(res, files());
    } catch (e) { if (!res.headersSent) res.status(500).json({ ok: false, error: String(e.message || e) }); else res.end(); }
  });

  // The week's spares: every spare label (upload spares and top-ups together), one _SPARES PDF per PO,
  // as a zip — or one PO's spares as a PDF. The plan pack never includes them.
  router.get('/spares/:ws.zip', ...guard, auditLog('download_uid_spares_zip'), async (req, res) => {
    try {
      const client = curClient();
      if (!ymdOk(req.params.ws)) return res.status(400).json({ ok: false, error: 'bad week' });
      const ws = mondayOf(req.params.ws); const wk = isoWeek(ws);
      const pos = db.prepare('SELECT po_number po, MIN(format) f, COUNT(*) n FROM uid_label WHERE client_id = ? AND week_start = ? AND spare = 1 GROUP BY po_number ORDER BY po_number').all(client, ws);
      if (!pos.length) return res.status(404).json({ ok: false, error: 'No spare labels this week.' });
      res.setHeader('Content-Type', 'application/zip');
      res.setHeader('Content-Disposition', `attachment; filename="UID_labels_${wk}_SPARES.zip"`);
      res.setHeader('X-Files', String(pos.length));
      async function* files() {
        for (const p of pos) {
          const rows = db.prepare('SELECT * FROM uid_label WHERE client_id = ? AND week_start = ? AND po_number = ? AND spare = 1 ORDER BY run_id, seq').all(client, ws, p.po);
          yield { name: `${safeName(p.po)}_${wk}_${p.f === 'footwear' ? '36x76' : '76x36'}_SPARES.pdf`, bytes: await renderPdf(rows.map(labelRow), rows[0].format) };
        }
      }
      await zipStream(res, files());
    } catch (e) { if (!res.headersSent) res.status(500).json({ ok: false, error: String(e.message || e) }); else res.end(); }
  });
  router.get('/spares/:ws/:po.pdf', ...guard, auditLog('download_uid_spares_po'), async (req, res) => {
    try {
      const client = curClient();
      if (!ymdOk(req.params.ws)) return res.status(400).json({ ok: false, error: 'bad week' });
      const ws = mondayOf(req.params.ws), po = str(req.params.po);
      const rows = db.prepare('SELECT * FROM uid_label WHERE client_id = ? AND week_start = ? AND po_number = ? AND spare = 1 ORDER BY run_id, seq').all(client, ws, po);
      if (!rows.length) return res.status(404).json({ ok: false, error: 'No spare labels for that PO.' });
      const bytes = await renderPdf(rows.map(labelRow), rows[0].format);
      res.setHeader('Content-Type', 'application/pdf');
      res.setHeader('Content-Disposition', `attachment; filename="${safeName(po)}_${isoWeek(ws)}_SPARES.pdf"`);
      res.send(bytes);
    } catch (e) { res.status(500).json({ ok: false, error: String(e.message || e) }); }
  });

  // Every label ever issued for a PO in a week, as one PDF (all runs). For a re-print of the
  // whole PO rather than one run's delta.
  router.get('/po/:ws/:po.pdf', ...guard, auditLog('download_uid_labels_po'), async (req, res) => {
    try {
      const client = curClient();
      if (!ymdOk(req.params.ws)) return res.status(400).json({ ok: false, error: 'bad week' });
      const ws = mondayOf(req.params.ws), po = str(req.params.po);
      const rows = db.prepare(`SELECT * FROM uid_label WHERE client_id = ? AND week_start = ? AND po_number = ? AND spare = 0 ORDER BY run_id, seq`).all(client, ws, po);   // the plan pack; spares have their own run file
      if (!rows.length) return res.status(404).json({ ok: false, error: 'Nothing issued for that PO.' });
      const bytes = await renderPdf(rows.map(labelRow), rows[0].format);
      res.setHeader('Content-Type', 'application/pdf');
      res.setHeader('Content-Disposition', `attachment; filename="${safeName(po)}_${isoWeek(ws)}_all.pdf"`);
      res.send(bytes);
    } catch (e) { res.status(500).json({ ok: false, error: String(e.message || e) }); }
  });

  // Extras — new UIDs, never reprints.
  router.post('/extra', ...guard, requireRole(['admin', 'member', 'api']), limiter, auditLog('issue_uid_labels_extra'), async (req, res) => {
    try {
      const client = curClient();
      const b = req.body || {};
      const ws = ymdOk(b.week) ? mondayOf(b.week) : null;
      const po = str(b.po), sku = str(b.sku), qty = Math.floor(Number(b.qty) || 0);
      if (!ws) return res.status(400).json({ ok: false, error: 'week is required' });
      if (!po || !sku) return res.status(400).json({ ok: false, error: 'PO and SKU are required' });
      if (qty < 1 || qty > 5000) return res.status(400).json({ ok: false, error: 'qty must be between 1 and 5000' });
      const runId = issueExtra(client, ws, po, sku, qty, who(req), b.reason);
      queueEmail(runId);
      res.json({ ok: true, run_id: runId, labels: qty });
    } catch (e) { res.status(400).json({ ok: false, error: String(e.message || e) }); }
  });

  // Spares top-up by hand: mints only what each planned line lacks, so it can be clicked twice.
  router.post('/spares/:ws', ...guard, requireRole(['admin', 'member', 'api']), limiter, auditLog('top_up_uid_spares'), async (req, res) => {
    try {
      if (!ymdOk(req.params.ws)) return res.status(400).json({ ok: false, error: 'bad week' });
      const out = topUpSpares(curClient(), req.params.ws, who(req));
      if (out.run_id) queueEmail(out.run_id);
      res.json(out);
    } catch (e) { res.status(400).json({ ok: false, error: String(e.message || e) }); }
  });

  // Re-run the delta for a week by hand (e.g. after fixing a department code, or if an upload's
  // run failed). Same rules as the upload hook: issues only what the ledger lacks.
  router.post('/reconcile/:ws', ...guard, requireRole(['admin', 'member', 'api']), limiter, auditLog('reconcile_uid_labels'), async (req, res) => {
    try {
      const client = curClient();
      if (!ymdOk(req.params.ws)) return res.status(400).json({ ok: false, error: 'bad week' });
      const ws = mondayOf(req.params.ws);
      const rows = planRowsFor(ws, client);
      if (rows == null) return res.status(404).json({ ok: false, error: `No plan stored for ${isoWeek(ws)}.` });
      const out = reconcile(client, ws, rows, `Check plan now · ${who(req)}`);
      if (out.run_id) queueEmail(out.run_id);
      res.json(out);
    } catch (e) { res.status(500).json({ ok: false, error: String(e.message || e) }); }
  });

  // Department codes → format.
  router.get('/formats', ...guard, (req, res) => {
    try {
      const client = curClient();
      seedFormats(client);
      const rows = db.prepare(`SELECT f.code, f.format, f.is_new, f.source, f.name, f.updated_at, f.updated_by,
                                      (SELECT COUNT(*) FROM uid_label l WHERE l.client_id = f.client_id AND l.dept_code = f.code) issued
                                 FROM uid_label_format f WHERE f.client_id = ? ORDER BY f.is_new DESC, f.format DESC, f.code`).all(client);
      let owners = new Map();
      try { owners = new Map(db.prepare('SELECT code, name FROM department_owner').all().map(r => [r.code, r.name])); } catch (_) {}
      res.json({ ok: true, codes: rows.map(r => ({ ...r, name: r.name || owners.get(r.code) || null })) });
    } catch (e) { res.status(500).json({ ok: false, error: String(e.message || e) }); }
  });
  router.post('/formats', ...guard, requireRole(['admin', 'member', 'api']), limiter, auditLog('edit_uid_label_format'), (req, res) => {
    try {
      const client = curClient();
      const b = req.body || {};
      // One code, or a pasted list: "WFDA, WFAT MAEF" → each becomes `format`.
      const codes = [].concat(b.codes || b.code || []).flatMap(s => String(s).split(/[\s,;]+/)).map(s => s.trim().toUpperCase()).filter(Boolean);
      const format = b.format === 'footwear' ? 'footwear' : 'standard';
      const bad = codes.filter(c => !/^[A-Z0-9]{4}$/.test(c));
      if (!codes.length) return res.status(400).json({ ok: false, error: 'a department code is required' });
      if (bad.length) return res.status(400).json({ ok: false, error: `not a 4-character department code: ${bad.join(', ')}` });
      const up = db.prepare(`INSERT INTO uid_label_format (client_id, code, format, is_new, source, updated_at, updated_by)
                             VALUES (?, ?, ?, 0, 'manual', datetime('now'), ?)
                             ON CONFLICT(client_id, code) DO UPDATE SET format = excluded.format, is_new = 0, updated_at = excluded.updated_at, updated_by = excluded.updated_by`);
      const tx = db.transaction(() => { for (const c of codes) up.run(client, c, format, who(req)); });
      tx();
      res.json({ ok: true, codes, format });
    } catch (e) { res.status(500).json({ ok: false, error: String(e.message || e) }); }
  });
  router.delete('/formats/:code', ...guard, requireRole(['admin', 'member', 'api']), limiter, auditLog('remove_uid_label_format'), (req, res) => {
    try {
      const client = curClient();
      const code = str(req.params.code).toUpperCase();
      const n = db.prepare('SELECT COUNT(*) n FROM uid_label WHERE client_id = ? AND dept_code = ?').get(client, code).n;
      if (n) return res.status(409).json({ ok: false, error: `${code} has ${n} labels issued — set it to standard instead of removing it.` });
      db.prepare('DELETE FROM uid_label_format WHERE client_id = ? AND code = ?').run(client, code);
      res.json({ ok: true });
    } catch (e) { res.status(500).json({ ok: false, error: String(e.message || e) }); }
  });

  // The digest: status, and send what is waiting for this client now.
  router.get('/digest', ...guard, (req, res) => { try { res.json({ ok: true, ...digestStatus(curClient()) }); } catch (e) { res.status(500).json({ ok: false, error: String(e.message || e) }); } });
  router.post('/digest/send', ...guard, requireRole(['admin', 'member', 'api']), limiter, auditLog('send_uid_labels_digest'), async (req, res) => {
    try { res.json(await sendDigest(curClient())); } catch (e) { res.status(500).json({ ok: false, error: String(e.message || e) }); }
  });

  // Send (or resend) the notification for a run on its own.
  router.post('/run/:id/email', ...guard, requireRole(['admin', 'member', 'api']), limiter, auditLog('email_uid_labels'), async (req, res) => {
    try {
      const client = curClient();
      const run = db.prepare('SELECT id FROM uid_label_run WHERE id = ? AND client_id = ?').get(Number(req.params.id), client);
      if (!run) return res.status(404).json({ ok: false, error: 'No such run.' });
      res.json(await emailRun(run.id));
    } catch (e) { res.status(500).json({ ok: false, error: String(e.message || e) }); }
  });

  // A sample sheet of each format with made-up data — for checking the printer and scanner
  // before the first real run.
  router.get('/sample/:format.pdf', ...guard, async (req, res) => {
    try {
      const fw = req.params.format === 'footwear';
      const L = fw
        ? { uid: 'TIBC' + randomBody(), po: 'WFDA000123', sku: '2301234567890', style: 'ATMOS-2024', ean: '9312345678901', product: 'Atmos & Here Leather Ankle Boot', color: 'Black', size: '38', format: 'footwear' }
        : { uid: 'TIBC' + randomBody(), po: 'WAAT003171', sku: 'WAAT-1234567', style: 'DAZIE-SS26', ean: '', product: 'Dazie Linen Blend Wrap Midi Dress', color: 'Sage', size: '10', format: 'standard' };
      const bytes = await renderPdf([L, { ...L, uid: 'TIBC' + randomBody() }], fw ? 'footwear' : 'standard');
      res.setHeader('Content-Type', 'application/pdf');
      res.setHeader('Content-Disposition', `inline; filename="sample_${fw ? 'footwear_36x76' : 'standard_76x36'}.pdf"`);
      res.send(bytes);
    } catch (e) { res.status(500).json({ ok: false, error: String(e.message || e) }); }
  });

  return Object.assign(router, { onPlanSaved, reconcile, issueExtra, renderPdf, emailRun, sendDigest, digestTick, _internal: { mintOne, scannedTokens, UID_RE, mondayOf, isoWeek } });
};
