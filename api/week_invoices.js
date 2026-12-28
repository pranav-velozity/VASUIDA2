// ── Week invoices: made for the desk the morning after a week is signed off, approved from the phone ──
// For each client with the rule "Week invoices" on, once a week shows Receiving and VAS signed off in the
// Week Hub, the VAS, SEA and AIR invoices for that week are created as drafts from the same prefill the
// desk uses — once per type, never twice, a type with nothing behind it not at all. They then sit on the
// VelOzity admin queue in Pinpoint Go (every draft, unsent week invoice does, however it was made) until a
// ✓ sends them through the desk's own send route. Nothing here sends by itself.
//
// Runs daily at 06:00 Sydney in-process (so a week signed off on Tuesday is invoiced Wednesday morning),
// looking at the current week and the four before it (a week signed off on Friday is invoiced Saturday morning, not the Monday after). POST /finance/week-invoices/run runs it by hand (admin).
module.exports = function weekInvoices(deps) {
  const { db, internal, RULE, authenticateRequest, requireRole, requireInternalOrg, log } = deps;
  const SPINE = deps.spine || null; const L = log || console;
  const TYPES = ['VAS', 'SEA', 'AIR'];
  const sydDay = (t) => new Intl.DateTimeFormat('en-CA', { timeZone: 'Australia/Sydney', year: 'numeric', month: '2-digit', day: '2-digit' }).format(new Date(t == null ? Date.now() : t));
  const sydHour = () => Number(new Intl.DateTimeFormat('en-GB', { timeZone: 'Australia/Sydney', hour: '2-digit', hour12: false }).format(new Date()));
  const mondayOf = (ymd) => { const d = new Date(ymd + 'T00:00:00Z'); const wd = (d.getUTCDay() + 6) % 7; d.setUTCDate(d.getUTCDate() - wd); return d.toISOString().slice(0, 10); };
  const addDays = (ymd, n) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
  const isoWeek = (ymd) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + 4 - ((d.getUTCDay() + 6) % 7 + 1)); const y = new Date(Date.UTC(d.getUTCFullYear(), 0, 1)); return 'W' + String(Math.ceil(((d - y) / 86400000 + 1) / 7)).padStart(2, '0'); };
  const money = (v) => 'USD ' + Number(v || 0).toLocaleString('en-US', { maximumFractionDigits: 0 });
  const on = (client) => { try { return Number(RULE(client).week_invoices) === 1; } catch (_) { return false; } };

  // signed off = the Week Hub's master ticks, on any facility row for that client and week
  function signedOff(client, weekStart) {
    try { for (const r of db.prepare('SELECT data FROM flow_week WHERE client_id = ? AND week_start = ?').all(client, weekStart)) { let d = {}; try { d = JSON.parse(r.data || '{}') || {}; } catch (_) {} if (d.receivingComplete && d.vasComplete) return true; } } catch (_) {}
    return false;
  }
  const existing = (client, weekStart, type) => db.prepare('SELECT id, status, sent_at, total FROM fin_invoices WHERE client_id = ? AND week_start = ? AND type = ?').get(client, weekStart, type);
  const hasSubstance = (type, pf) => { const real = (pf.lines || []).filter(l => !l.is_misc); if (type === 'VAS') return (pf.units || 0) > 0; if (type === 'SEA') return (pf.containers || []).length > 0; if (type === 'AIR') return real.some(l => /per kg/i.test(String(l.unit_label || '')));   /* an air week has at least one lane; customs and labels alone are not an invoice */ return real.length > 0; };

  // one draft, through the desk's own prefill and create routes, so numbering, lines and totals are the desk's
  async function createDraft(client, weekStart, type) {
    if (existing(client, weekStart, type)) return { skipped: 'exists' };
    const H = { 'content-type': 'application/json', 'x-pinpoint-client': client };
    const pf = await internal.json(`/finance/prefill/${type}/${weekStart}`, { headers: H });
    if (!pf || pf.error) return { error: pf && pf.error || 'prefill_failed' };
    if (!hasSubstance(type, pf)) return { skipped: 'nothing_to_invoice' };
    const lines = (pf.lines || []).filter(l => !(l.is_misc && !String(l.description || '').trim() && !(l.total || 0)));
    const today = sydDay(); const body = { type, week_start: weekStart, lines, invoice_date: today, due_date: addDays(today, type === 'VAS' ? 30 : 7), status: 'draft', notes: pf.notes || null, customs: pf.customs || 0, misc_total: 0 };
    const r = await internal.json('/finance/invoices', { method: 'POST', headers: H, body: JSON.stringify(body) });
    if (!r || r.error) return { error: r && r.error || 'create_failed' };
    L.log(`[week invoices] ${client} ${weekStart} ${type}: draft ${r.ref_number || r.id} ${money(r.total)}`);
    return { created: r.id, ref: r.ref_number, total: r.total };
  }
  // the look: every client with the rule on, the current week and the last four, signed off, every type not yet there
  let busy = false;
  async function run(opts) {
    if (busy) return { skipped: 'busy' }; busy = true; const out = { clients: 0, weeks: 0, created: [], skipped: [], errors: [] };
    try {
      const clients = (opts && opts.client ? [opts.client] : db.prepare(`SELECT client_id FROM client_rule WHERE key = 'week_invoices' AND CAST(value AS INTEGER) = 1`).all().map(r => r.client_id)).filter(on);
      const thisMonday = mondayOf(sydDay()); const weeks = [0, 1, 2, 3, 4].map(n => addDays(thisMonday, -7 * n));
      for (const client of clients) { out.clients++;
        for (const ws of weeks) { if (!signedOff(client, ws)) { out.skipped.push(`${client} ${ws}: not signed off`); continue; } out.weeks++;
          for (const type of TYPES) { try { const r = await createDraft(client, ws, type); if (r.created) { out.created.push({ client, week_start: ws, type, ref: r.ref, total: r.total }); try { if (SPINE) SPINE.emit('invoice.drafted', { type: 'week', id: ws, week: ws }, { client, source: 'system', actor: 'pinpoint', payload: { type, ref: r.ref, total: r.total } }); } catch (_) {} } else if (r.error) out.errors.push(`${client} ${ws} ${type}: ${r.error}`); else out.skipped.push(`${client} ${ws} ${type}: ${r.skipped}`); }
            catch (e) { out.errors.push(`${client} ${ws} ${type}: ${e.message}`); } } } }
    } catch (e) { out.errors.push(String(e.message || e)); } finally { busy = false; }
    return out;
  }
  let lastRunDay = null;
  function start() { setInterval(() => { try { if (sydHour() !== 6) return; const d = sydDay(); if (lastRunDay === d) return; lastRunDay = d; run().then(r => { if (r.created && r.created.length) L.log('[week invoices] created ' + r.created.map(c => `${c.client} ${c.week_start} ${c.type}`).join(', ')); }).catch(e => L.warn('[week invoices] ' + e.message)); } catch (_) {} }, 10 * 60 * 1000).unref(); L.log('[week invoices] daily at 06:00 Sydney'); }

  // ── the cards on the admin queue: every draft, unsent week invoice of the last four weeks ──
  function cards(client) {
    const out = []; const thisMonday = mondayOf(sydDay()); const floor = addDays(thisMonday, -28);
    let bill = null; try { bill = db.prepare('SELECT legal_name, invoice_emails FROM client_billing WHERE client_id = ?').get(client); } catch (_) {}
    const recipients = bill && String(bill.invoice_emails || '').split(/[\s,;]+/).filter(Boolean); const billingOk = !!(bill && bill.legal_name && recipients && recipients.length);
    for (const inv of db.prepare(`SELECT * FROM fin_invoices WHERE client_id = ? AND type IN ('VAS','SEA','AIR') AND status = 'draft' AND sent_at IS NULL AND week_start >= ? ORDER BY week_start DESC, type`).all(client, floor)) {
      if (!signedOff(client, inv.week_start)) continue;   // a draft for a week still open stays on the desk
      const lines = db.prepare('SELECT * FROM fin_invoice_lines WHERE invoice_id = ? ORDER BY sort_order').all(inv.id);
      const real = lines.filter(l => !l.is_misc); const zeroRate = inv.type === 'AIR' && real.some(l => /per kg/i.test(String(l.unit_label || '')) && !(Number(l.rate) > 0));
      const chips = [];
      if (inv.type === 'SEA') { const c = real.filter(l => /^Container /.test(String(l.description || ''))); const by = {}; for (const l of c) { const ul = String(l.unit_label || '').toUpperCase(); const ft = (ul.match(/\d+/) || ['?'])[0]; const k = ft + String.fromCharCode(39) + (/HQ/.test(ul) ? ' HQ' : ''); by[k] = (by[k] || 0) + 1; } chips.push(...Object.entries(by).map(([k, n]) => ({ text: `${n} × ${k}`, tone: 'grey' }))); const net = real.filter(l => /^Safety Net/.test(String(l.description || ''))).length; if (net) chips.push({ text: `safety net ${net}`, tone: 'grey' }); }
      if (inv.type === 'VAS') { const u = real.find(l => /base processing/i.test(String(l.description || ''))); if (u) chips.push({ text: `${Number(u.quantity || 0).toLocaleString('en-US')} units`, tone: 'grey' }); }
      if (inv.type === 'AIR') { const lab = real.find(l => /PO Labels/i.test(String(l.description || ''))); if (lab) chips.push({ text: `${Number(lab.quantity || 0).toLocaleString('en-US')} labels`, tone: 'grey' }); if (zeroRate) chips.push({ text: 'per-kg rates to enter on the desk', tone: 'warn' }); }
      if (!billingOk) chips.push({ text: 'billing name or invoice emails missing — Finance → Clients', tone: 'bad' });
      const blocked = zeroRate ? 'air freight rates not entered' : !billingOk ? 'no billing details for ' + client : null;
      out.push({ client, booking_id: null, ref: `${isoWeek(inv.week_start)} · ${inv.type}`, id: 'winv:' + inv.id, kind: 'winv', inv_type: inv.type, week_start: inv.week_start, title: `${isoWeek(inv.week_start)} · ${client} · ${inv.type}`, sub: `Invoice to send · ${inv.ref_number} · week of ${inv.week_start}`, amount: inv.total, chips, blocked,
        age_min: inv.created_at ? Math.max(0, Math.round((Date.now() - new Date(inv.created_at.replace(' ', 'T') + (inv.created_at.endsWith('Z') ? '' : 'Z')).getTime()) / 60000)) : null,
        yes: { label: 'Send', say: `Send the ${isoWeek(inv.week_start)} ${inv.type} invoice ${inv.ref_number} to ${client}, ${money(inv.total)}`, method: 'POST', path: `/finance/invoice/${inv.id}/send`, body: {} },
        no: { label: 'Later', say: `Leave ${inv.ref_number} on the desk`, local: true } });
    }
    return out;
  }
  function mount(app) {
    app.post('/finance/week-invoices/run', authenticateRequest, requireRole(['admin']), requireInternalOrg, async (req, res) => { try { res.json(await run({ client: String((req.body || {}).client || '').toUpperCase() || null })); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
    app.get('/finance/week-invoices/status', authenticateRequest, requireRole(['admin']), requireInternalOrg, (req, res) => { const client = String(req.query.client || '').toUpperCase(); const thisMonday = mondayOf(sydDay()); const weeks = [0, 1, 2, 3, 4].map(n => addDays(thisMonday, -7 * n)).map(ws => ({ week_start: ws, iso: isoWeek(ws), signed_off: signedOff(client, ws), invoices: TYPES.map(t => { const e = existing(client, ws, t); return { type: t, status: e ? e.status : null, sent: !!(e && e.sent_at), total: e ? e.total : null }; }) })); res.json({ client, on: on(client), weeks, last_run_day: lastRunDay }); });
  }
  return { mount, start, run, cards, signedOff, createDraft };
};
