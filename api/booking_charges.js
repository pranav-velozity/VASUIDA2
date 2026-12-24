/* ── Pinpoint bookings: additional charges after acceptance ──
   A shipment picks up costs nobody priced: a magnetic inspection the airline demands, a customs exam,
   storage, a re-weigh at origin. The partner adds the charge in Pinpoint (Operations, or the desk on
   their behalf) with the reason in their words; Pinpoint applies the client's markup, and the client
   gets it at once — booking page, mail, API and webhook — to ACKNOWLEDGE, not to accept or decline:
   a third-party requirement passed through at cost plus the agreed markup. It lands on the invoice as
   its own line whether or not acknowledged.

   Guardrail: a charge at or under the client's auto-release amount, in a recognised category, goes
   straight out. Above it, or "other", it waits for one click on the desk (status pending_review).
   The partner never sees the markup or the client's figure.

   Re-measure is the special case: new weight / volume recomputes the service charge (and the
   difference is the charge), plus any extra freight cost the partner names, marked up. */
'use strict';

module.exports = function ({ db, log, now, id, num, str, RULE, OPTS, event, mail, mailCfg, shell, facts, esc, appBase, summaryRows, load, ackLink }) {
  const L = log || console;
  db.exec(`CREATE TABLE IF NOT EXISTS booking_charge (
    id TEXT PRIMARY KEY, booking_id TEXT NOT NULL, client_id TEXT NOT NULL, category TEXT NOT NULL, description TEXT,
    cost_amount REAL NOT NULL DEFAULT 0, markup_pct REAL NOT NULL DEFAULT 0, amount REAL NOT NULL, currency TEXT NOT NULL DEFAULT 'USD',
    status TEXT NOT NULL DEFAULT 'sent', added_by TEXT, added_role TEXT, added_name TEXT, detail TEXT,
    created_at TEXT NOT NULL, sent_at TEXT, reviewed_at TEXT, reviewed_by TEXT, acknowledged_at TEXT, acknowledged_by TEXT, voided_at TEXT, void_reason TEXT);
    CREATE INDEX IF NOT EXISTS ix_booking_charge ON booking_charge(client_id, booking_id, created_at);`);
  try { db.exec('ALTER TABLE booking_charge ADD COLUMN invoice_id TEXT'); } catch (_) {}
  try { db.exec('ALTER TABLE booking_charge ADD COLUMN resent_at TEXT'); } catch (_) {}

  // what the partner may name — the wording the client reads is ours, not theirs
  const CATEGORIES = {
    magnetic_inspection: ['Magnetic inspection', 'required by the airline for cargo containing magnets; a fixed fee per shipment at origin', ['Air']],
    dg_inspection:       ['Dangerous goods check and declaration', 'required by the carrier for regulated cargo (batteries, liquids, aerosols)', null],
    customs_exam:        ['Customs examination', 'the goods were selected for inspection by the border authority; the fee is the inspection facility\'s', null],
    remeasure:           ['Re-weigh / re-measure at origin', 'the cargo measured differently from the booking; the price follows the measured figures', null],
    storage:             ['Storage or demurrage', 'the cargo waited beyond the free time at a terminal or depot', null],
    fumigation:          ['Fumigation / treatment', 'required by biosecurity for the packaging or the goods', null],
    redelivery:          ['Re-delivery', 'the delivery could not be completed at the first attempt and was re-booked', null],
    other:               ['Other', '', null],
  };
  const r2 = (v) => Math.round((Number(v) || 0) * 100) / 100;
  const label = (c) => (CATEGORIES[c] || CATEGORIES.other)[0];

  function list(client, bid) { return db.prepare('SELECT * FROM booking_charge WHERE client_id = ? AND booking_id = ? ORDER BY created_at').all(client, bid).map(shape); }
  function shape(c) { return { ...c, label: label(c.category), explain: (CATEGORIES[c.category] || CATEGORIES.other)[1] }; }
  function get(client, cid) { const c = db.prepare('SELECT * FROM booking_charge WHERE client_id = ? AND id = ?').get(client, cid); return c ? shape(c) : null; }
  // the client's view: no cost, no markup, no partner
  function forClient(c) { return { id: c.id, category: c.category, label: c.label, explain: c.explain, reason: c.description || null, amount: c.amount, currency: c.currency || 'USD', status: c.status === 'pending_review' ? 'pending' : c.status, added_at: c.sent_at || c.created_at, acknowledged_at: c.acknowledged_at || null }; }
  const visibleToClient = (c) => ['sent', 'acknowledged'].includes(c.status);

  // the service charge as the rules would compute it for a given weight / volume — for re-measure
  function serviceFor(client, b, kg, cbm, mode) {
    const rule = RULE(client); const R = OPTS.basisD2D({ ...b, weight_kg: kg, cbm }, [{ key: 'door_to_door', amount: 0 }], rule, mode); const svc = (R.lines || []).find(l => l.key === 'service'); return svc ? svc.amount : 0;
  }

  async function add(client, b, body, who) {
    const x = body || {}; const rule = RULE(client);
    if (!['confirmed'].includes(b.status)) return { error: 'wrong_state', message: 'Charges are added to a confirmed booking.' };
    const category = CATEGORIES[str(x.category)] ? str(x.category) : 'other';
    const desc = str(x.description).slice(0, 1000); if (!desc) return { error: 'reason_required', message: 'Say why — the client reads it.' };
    const cost = num(x.cost_amount); if (cost == null || cost < 0) return { error: 'cost_required', message: 'Enter the cost in USD (0 is allowed for a re-measure with no freight difference).' };
    const markup = Math.max(0, Number(rule.surcharge_markup_pct) || 0);
    let amount = r2(cost * (1 + markup / 100)); let detail = null;
    if (category === 'remeasure') {
      const kg = num(x.new_weight_kg), cbm = num(x.new_cbm); if (!(kg > 0) && !(cbm > 0)) return { error: 'measure_required', message: 'A re-measure needs the new weight or volume.' };
      const opt = (b.options || []).find(o => o.accepted) || (b.options || [])[0]; const mode = (opt && opt.mode) || b.mode;
      const was = serviceFor(client, b, b.weight_kg, b.cbm, mode); const nowSvc = serviceFor(client, b, kg > 0 ? kg : b.weight_kg, cbm > 0 ? cbm : b.cbm, mode);
      const delta = Math.max(0, r2(nowSvc - was)); amount = r2(amount + delta);
      detail = JSON.stringify({ was: { weight_kg: b.weight_kg, cbm: b.cbm, service: was }, now: { weight_kg: kg > 0 ? kg : b.weight_kg, cbm: cbm > 0 ? cbm : b.cbm, service: nowSvc }, service_delta: delta, freight_cost: cost });
      db.prepare('UPDATE booking SET weight_kg = COALESCE(?, weight_kg), cbm = COALESCE(?, cbm), updated_at = ? WHERE id = ? AND client_id = ?').run(kg > 0 ? kg : null, cbm > 0 ? cbm : null, now(), b.id, client);
    }
    if (!(amount > 0)) return { error: 'nothing_to_charge', message: 'The charge comes to zero.' };
    const cap = Number(rule.surcharge_auto_release_usd); const auto = (x.send === true && who.role !== 'partner') || (category !== 'other' && Number.isFinite(cap) && amount <= cap);   // send:true — VelOzity's own fee the client already agreed to (the delivery slot change), never the partner
    const cid = id('chg'); const t = now();
    db.prepare(`INSERT INTO booking_charge (id, booking_id, client_id, category, description, cost_amount, markup_pct, amount, currency, status, added_by, added_role, added_name, detail, created_at, sent_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)`)
      .run(cid, b.id, client, category, desc, r2(cost), markup, amount, 'USD', auto ? 'sent' : 'pending_review', who.user || null, who.role || null, who.name || null, detail, t, auto ? t : null);
    event(client, b.id, { user: who.user || null, role: who.role === 'partner' ? 'partner' : 'internal-cost' }, b.status, b.status, `charge entered: ${label(category)} cost USD ${r2(cost)}${who.name ? ' by ' + who.name : ''}${auto ? '' : ' — awaiting review'}`);
    const c = get(client, cid); let notify = null;
    if (auto) notify = await tell(client, b, c);
    return { charge: c, auto, notify };
  }
  // the client is told: page, mail, API/webhook (the system event below is what the webhook reads)
  async function tell(client, b, c, again) {
    const cfg = mailCfg(client); const money = (v) => 'USD ' + Number(v).toLocaleString(undefined, { minimumFractionDigits: 0, maximumFractionDigits: 2 });
    // one click acknowledges, no sign-in: a one-use link for 14 days (the booking page remains the signed-in way)
    let link = appBase() + '/#bookings/' + b.id; try { if (ackLink) link = ackLink(client, b, c) || link; } catch (_) {}
    const html = shell(`${b.ref} — additional charge`, `<p style="font-size:13px;margin:0 0 10px;">An additional charge applies to <b>${esc(b.ref)}</b>. It is a third-party requirement on this shipment, passed through to you; it will appear on the invoice as its own line.</p>
      <div style="border:1px solid #E5E5EA;border-radius:12px;padding:12px 16px;margin:0 0 12px;"><div style="display:flex;justify-content:space-between;gap:12px;font-size:14px;"><b>${esc(c.label)}</b><b>${money(c.amount)}</b></div>${c.explain ? `<div style="font-size:12px;color:#6E6E73;margin-top:2px;">${esc(c.explain)}.</div>` : ''}<div style="font-size:12.5px;margin-top:8px;white-space:pre-wrap;">${esc(c.description || '')}</div></div>`
      + facts(summaryRows(b).filter(x => ['Reference', 'Mode', 'Goods', 'Ports'].includes(x[0])))
      + `<p style="font-size:13px;margin-top:14px;">Please acknowledge it on the booking so your records match ours. There is nothing else to do; the shipment continues.</p><p><a href="${esc(link)}" style="display:inline-block;background:#990033;color:#fff;text-decoration:none;padding:10px 16px;border-radius:9px;font-weight:600;font-size:13px;">Acknowledge</a></p><p style="font-size:11.5px;color:#6E6E73;margin-top:6px;">One click, no sign-in needed. The link works once and for 14 days.</p>`);
    const r = await mail(cfg.client_to, `${again ? 'Reminder: a' : 'A'}dditional charge on ${b.ref} — ${c.label}, ${money(c.amount)}`, html, `Additional charge on ${b.ref}: ${c.label}, ${money(c.amount)}. ${c.description || ''} Acknowledge: ${link}`, client, 'client_to');
    event(client, b.id, { user: null, role: 'system' }, b.status, b.status, `charge ${again ? 'resent' : 'added'}: ${c.label} · USD ${c.amount} · client told: ${r.id ? 'sent' : (r.skipped ? 'skipped (' + r.reason + ')' : 'failed')} · ${c.category} ${c.id}`);
    return r;
  }
  async function review(client, b, cid, body, who) {
    const c = get(client, cid); if (!c || c.booking_id !== b.id) return { error: 'not_found' };
    if (c.status !== 'pending_review') return { error: 'wrong_state', message: 'This charge is not waiting for review.' };
    const x = body || {}; const t = now();
    if (x.decision === 'void') { db.prepare('UPDATE booking_charge SET status = ?, voided_at = ?, void_reason = ?, reviewed_at = ?, reviewed_by = ? WHERE id = ?').run('voided', t, str(x.reason).slice(0, 300) || null, t, who.user || null, cid); event(client, b.id, { ...who, role: 'internal-price' }, b.status, b.status, `charge declined by VelOzity: ${c.label}${str(x.reason) ? ' — ' + str(x.reason) : ''}`); return { charge: get(client, cid) }; }
    // an amount may be corrected at review (the partner's figure was off); the markup stays
    const amt = num(x.amount); if (amt != null && amt > 0 && amt !== c.amount) db.prepare('UPDATE booking_charge SET amount = ? WHERE id = ?').run(r2(amt), cid);
    db.prepare('UPDATE booking_charge SET status = ?, sent_at = ?, reviewed_at = ?, reviewed_by = ? WHERE id = ?').run('sent', t, t, who.user || null, cid);
    const c2 = get(client, cid); const notify = await tell(client, b, c2); return { charge: c2, notify };
  }
  // the same email again, with a fresh link, for a charge the client has not acknowledged
  async function resend(client, b, cid, who) {
    const c = get(client, cid); if (!c || c.booking_id !== b.id) return { error: 'not_found' };
    if (c.status !== 'sent') return { error: 'wrong_state', message: c.status === 'acknowledged' ? 'The client has already acknowledged this charge.' : 'Only a charge that was sent to the client can be re-sent.' };
    const r = await tell(client, b, c, true); db.prepare('UPDATE booking_charge SET resent_at = ? WHERE id = ?').run(now(), cid);
    return { charge: get(client, cid), notify: r };
  }
  function acknowledge(client, b, cid, who) {
    const c = get(client, cid); if (!c || c.booking_id !== b.id || !visibleToClient(c)) return { error: 'not_found' };
    if (c.status === 'acknowledged') return { charge: c };
    db.prepare('UPDATE booking_charge SET status = ?, acknowledged_at = ?, acknowledged_by = ? WHERE id = ?').run('acknowledged', now(), who.user || null, cid);
    event(client, b.id, { user: who.user || null, role: 'client' }, b.status, b.status, `charge acknowledged: ${c.label} · USD ${c.amount} · ${c.category} ${c.id}`);
    return { charge: get(client, cid) };
  }
  function voidCharge(client, b, cid, reason, who) {
    const c = get(client, cid); if (!c || c.booking_id !== b.id) return { error: 'not_found' }; if (c.status === 'voided') return { charge: c };
    if (c.invoice_id) return { error: 'invoiced', message: 'This charge is on an invoice; credit it there.' };
    db.prepare('UPDATE booking_charge SET status = ?, voided_at = ?, void_reason = ? WHERE id = ?').run('voided', now(), str(reason).slice(0, 300) || null, cid);
    event(client, b.id, { ...who, role: 'internal-price' }, b.status, b.status, `charge voided: ${c.label}${str(reason) ? ' — ' + str(reason) : ''}`); return { charge: get(client, cid) };
  }
  // invoice lines for the booking's live charges
  // a charge is spoken for only while its invoice still exists (a deleted draft frees it)
  const invoiceGone = (id) => { try { return !db.prepare('SELECT 1 FROM fin_invoices WHERE id = ?').get(id); } catch (_) { return false; } };
  function invoiceLines(client, bid, gstFree) { return list(client, bid).filter(c => visibleToClient(c) && (!c.invoice_id || invoiceGone(c.invoice_id))).map(c => ({ description: `Additional charge — ${c.label}${c.description ? ' (' + c.description.slice(0, 80) + ')' : ''}`, unit_label: 'charge', rate: c.amount, quantity: 1, total: c.amount, gst_free: gstFree ? 1 : 0, charge_id: c.id })); }

  function markInvoiced(ids, invoiceId) { const u = db.prepare('UPDATE booking_charge SET invoice_id = ? WHERE id = ?'); for (const i of ids) u.run(invoiceId, i); }
  return { CATEGORIES, list, get, forClient, visibleToClient, add, review, acknowledge, resend, voidCharge, invoiceLines, markInvoiced, label };
};
