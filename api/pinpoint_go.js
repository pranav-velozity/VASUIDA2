// ── Pinpoint Go: the phone shell's two reads ──
// The phone shows one thing: the decisions waiting on the signed-in person, as cards, newest first.
// Every card carries the action it offers as a plain HTTP descriptor (method, path, body, which client)
// so the page and Pulse's go_decide tool do exactly the same thing by tapping or by voice — nothing in
// here changes state. Every write goes through the routes the desk already uses, with their own guards.
//
//   GET /go/me      → who this is on the phone: admin (VelOzity, every bookings client), client (one), partner
//   GET /go/queue   → { role, cards:[…], motion:[…] (client only), today }
//
// A card: { id, kind, client, booking_id, ref, title, sub, amount, bar:[{label,value,tone}], chips:[{text,tone}],
//           options:[…] (a price with several), pulse (one sentence), date_line, delivery, stages, docs,
//           yes:{label,say,method,path,body,needs}, no:{label,say,method,path,body,needs} }
// `say` is the sentence Pulse reads back before it acts ("Release SHB-2612-004 to Shelfbot at USD 2,800?").
// `needs` names what a tap must supply first (reason, date+window, text) — the page asks, Pulse asks.
module.exports = function makeGo(deps) {
  const { db, authenticateRequest, tenancyResolve, BI } = deps;
  // the same read tools Pulse has, for the week figures on Glance (a second, stateless instance: nothing is shared)
  let pulseTools = deps.pulseTools || null; if (!pulseTools) { try { pulseTools = require('./pulse_tools')({ port: Number(process.env.PORT) || 4000, log: { log() {}, warn() {}, error() {}, info() {} } }); } catch (e) { console.warn('[go] tools', e.message); } }
  const str = (v) => (v == null ? '' : String(v)).trim();
  const clabel = (c) => { try { return BI.CHARGES.label(c.category); } catch (_) { return c.category; } };
  const money = (v) => 'USD ' + Number(v || 0).toLocaleString('en-US', { maximumFractionDigits: 0 });
  const today = () => new Date().toISOString().slice(0, 10);
  const minutesSince = (iso) => iso ? Math.max(0, Math.round((Date.now() - new Date(iso).getTime()) / 60000)) : null;
  const fmtDay = (d) => { if (!d) return null; const x = new Date(d + 'T00:00:00Z'); return x.toLocaleDateString('en-GB', { day: 'numeric', month: 'short', timeZone: 'UTC' }); };
  const dayDiff = (a, b) => Math.round((new Date(b + 'T00:00:00Z') - new Date(a + 'T00:00:00Z')) / 86400000);
  const addDays = (ymd, n) => { const d = new Date(ymd + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
  const tierLabel = (o, b) => (o.mode || b.mode) === 'Air' ? 'Air' : o.tier === 'sea_economy' ? 'Sea indirect' : o.tier === 'sea_direct' ? 'Sea direct' : (o.label || 'Sea');

  function whoAmI(req) {
    let t = null; try { t = tenancyResolve(req.auth && req.auth.orgId, req.auth && req.auth.orgRole); } catch (_) {}
    if (!t || t.denied_reason) return { role: null, reason: (t && t.denied_reason) || 'no_org' };
    const bookingsOn = (c) => !!db.prepare(`SELECT 1 x FROM client_capability WHERE client_id = ? AND capability = 'bookings' AND enabled = 1`).get(c);
    const partnerOn = (c) => bookingsOn(c) && !!db.prepare(`SELECT 1 x FROM client_capability WHERE client_id = ? AND capability = 'partner_ops' AND enabled = 1`).get(c);
    const names = Object.fromEntries(db.prepare('SELECT id, name FROM client').all().map(r => [r.id, r.name || r.id]));
    if (t.org_type === 'internal') {
      const admin = String(req.auth && req.auth.orgRole || '') === 'org:admin_auth';
      const clients = [...new Set([...db.prepare(`SELECT client_id FROM client_capability WHERE capability = 'bookings' AND enabled = 1 AND client_id <> '__meta'`).all().map(r => r.client_id), ...db.prepare(`SELECT client_id FROM client_rule WHERE key = 'week_invoices' AND CAST(value AS INTEGER) = 1`).all().map(r => r.client_id), ...(() => { try { return db.prepare(`SELECT DISTINCT client_id FROM plans WHERE client_id IS NOT NULL AND client_id <> ''`).all().map(r => r.client_id); } catch (_) { return []; } })()])].sort();   // plan-week clients (ICONIC) and week-invoice clients join the admin's list, so Glance and the Queue cover them
      return { role: admin ? 'admin' : 'ops', org: t.org_name || 'VelOzity', clients: clients.map(c => ({ id: c, name: names[c] || c })) };
    }
    if (t.org_type === 'client') { const c = t.client_ids[0]; const seaOn = (x) => { try { return (deps.sea && deps.sea.level(x) >= 2) || (deps.overages && deps.overages.level(x) >= 2); } catch (_) { return false; } }; return { role: 'client', org: t.org_name || names[c] || c, clients: c && (bookingsOn(c) || seaOn(c)) ? [{ id: c, name: names[c] || c }] : [] }; }
    if (t.org_type === 'partner') return { role: 'partner', org: t.org_name || 'partner', clients: (t.client_ids || []).filter(partnerOn).map(c => ({ id: c, name: names[c] || c })) };
    return { role: null, reason: 'org_type' };
  }

  // ── VelOzity: what the desk would click next ──
  function adminCards(client) {
    const out = []; const rule = BI.RULE(client); const d2d = Number(rule.d2d_pricing) === 1;
    const rows = db.prepare(`SELECT id FROM booking WHERE client_id = ? AND status IN ('quoted','confirmed') ORDER BY updated_at DESC`).all(client).map(r => BI.load(client, r.id)).filter(Boolean);
    for (const b of rows) {
      const base = { client, booking_id: b.id, ref: b.ref, mode: b.mode };
      if (b.status === 'quoted' && b.price_amount != null) {
        const opts = (b.options || []).filter(o => o.price_amount != null && !o.hold); const rec = opts.find(o => o.recommended) || opts[0] || {};
        const lines = rec.price_lines_list || (b.price_lines_list && b.price_lines_list.lines) || []; const d2dLine = lines.find(l => l.key === 'door_to_door'), svc = lines.find(l => l.key === 'service');
        const cost = rec.cost_amount != null ? rec.cost_amount : b.cost_amount; const price = rec.price_amount != null ? rec.price_amount : b.price_amount;
        const bar = d2dLine ? [{ label: 'Cost ' + money(cost).replace('USD ', ''), value: cost, tone: 'grey' }, { label: '+' + Math.round((d2dLine.amount - cost) / Math.max(1, cost) * 100) + '%', value: Math.max(0, d2dLine.amount - cost), tone: 'wine' }, ...(svc ? [{ label: 'Service ' + money(svc.amount).replace('USD ', ''), value: svc.amount, tone: 'amber' }] : [])]
          : (cost != null ? [{ label: 'Cost ' + money(cost).replace('USD ', ''), value: cost, tone: 'grey' }, { label: 'Margin', value: Math.max(0, price - cost), tone: 'wine' }] : []);
        const lands = rec.plan && rec.plan.lands; const chips = [{ text: tierLabel(rec, b), tone: 'grey' }]; if (lands) chips.push({ text: 'Lands ' + fmtDay(lands), tone: 'grey' }); if (b.pulse_note_client) chips.push({ text: 'Pulse ✓', tone: 'good' }); if (opts.length > 1) chips.push({ text: opts.length + ' options', tone: 'grey' });
        const blockers = (() => { try { return BI.releaseBlockers(client, b); } catch (_) { return []; } })();
        out.push({ ...base, id: 'price:' + b.id, kind: 'price', title: b.ref, sub: `Price to release · ${client}`, amount: price, bar, chips, age_min: minutesSince(b.priced_at || b.updated_at),
          blocked: blockers.length ? 'HS code or unit price missing on ' + blockers.length + ' line' + (blockers.length === 1 ? '' : 's') : null,
          yes: { label: 'Release', say: `Release ${b.ref} to ${client} at ${money(price)}`, method: 'POST', path: `/bookings/${b.id}/release`, body: {} },
          no: { label: 'Later', say: `Leave ${b.ref} for the desk`, local: true } });
      }
      if (b.status === 'confirmed') {
        for (const c of (b.charges || []).filter(c => c.status === 'pending_review')) {
          const cap = Number(rule.surcharge_auto_release_usd);
          out.push({ ...base, id: 'charge:' + c.id, kind: 'charge', title: b.ref, sub: `${clabel(c)} · ${c.added_name || 'partner'} · ${client}`, amount: c.amount, age_min: minutesSince(c.created_at),
            bar: [{ label: 'Cost ' + money(c.cost_amount).replace('USD ', ''), value: c.cost_amount, tone: 'grey' }, { label: '+' + (c.markup_pct || 0) + '%', value: Math.max(0, c.amount - c.cost_amount), tone: 'wine' }],
            chips: [c.category === 'other' ? { text: 'Other — always reviewed', tone: 'warn' } : { text: `above ${money(cap)} auto line`, tone: 'warn' }, ...(c.description ? [{ text: String(c.description).slice(0, 60), tone: 'grey' }] : [])],
            yes: { label: 'Send', say: `Send the ${clabel(c)} charge on ${b.ref}, ${money(c.amount)}, to ${client}`, method: 'POST', path: `/bookings/${b.id}/charges/${c.id}/review`, body: { decision: 'send' } },
            no: { label: 'Decline', say: `Decline the ${clabel(c)} charge on ${b.ref}`, method: 'POST', path: `/bookings/${b.id}/charges/${c.id}/review`, body: { decision: 'void' }, needs: 'reason' } });
        }
        if (b.delivery_change_request) {
          out.push({ ...base, id: 'reschedule:' + b.id, kind: 'reschedule', title: b.ref, sub: `Client asks to move the delivery · ${client}`, amount: null, age_min: null,
            chips: [{ text: `was ${fmtDay(b.delivery_scheduled_date)}${b.delivery_window ? ' ' + b.delivery_window : ''}`, tone: 'grey' }, { text: String(b.delivery_change_request).slice(0, 80), tone: 'warn' }],
            yes: { label: 'Re-book', say: `Re-book the delivery on ${b.ref}`, method: 'POST', path: `/bookings/${b.id}/delivery`, body: {}, needs: 'date_window' }, no: null });
        }
        if (d2d) {
          let delivered = null; try { const v = BI.OPS.view(client, b, {}); delivered = v.stages && v.stages[5] && v.stages[5].actual; } catch (_) {}
          const inv = (b.invoices || []).find(i => i.kind === 'invoice');
          if (inv && inv.status === 'draft') {
            // drafted on delivery: ✓ sends it through the desk's own route; blocked until billing details exist
            let billing = null; try { billing = db.prepare('SELECT legal_name, invoice_emails FROM client_billing WHERE client_id = ?').get(client); } catch (_) {}
            const blocked = !(billing && billing.legal_name && billing.invoice_emails) ? 'billing name or invoice emails missing' : null;
            const sent = (b.charges || []).filter(c => ['sent', 'acknowledged'].includes(c.status));
            out.push({ ...base, id: 'invoice:' + b.id, kind: 'invoice', title: b.ref, sub: `Invoice drafted${delivered ? ' · delivered ' + fmtDay(delivered) : ''} · ${inv.ref_number} · ${client}`, amount: Math.round((Number(inv.total) || 0) * 100) / 100, age_min: minutesSince((delivered || inv.invoice_date) + 'T00:00:00Z'), blocked,
              chips: [{ text: 'D2D ' + money(b.price_amount).replace('USD ', ''), tone: 'grey' }, ...sent.map(c => ({ text: `${clabel(c)} ${money(c.amount).replace('USD ', '')}`, tone: 'grey' })), ...(b.goods_value_usd > 0 ? [{ text: `GST on ${money(b.goods_value_usd).replace('USD ', '')}`, tone: 'grey' }] : []), ...(blocked ? [{ text: blocked, tone: 'wine' }] : [])],
              yes: blocked ? null : { label: 'Send', say: `Send invoice ${inv.ref_number} for ${b.ref} to ${client}, ${money(inv.total)}`, method: 'POST', path: `/finance/invoice/${inv.id}/send`, body: {} },
              no: { label: 'Later', say: `Leave the invoice for ${b.ref}`, local: true } });
          } else if (delivered && !inv) {
            const sent = (b.charges || []).filter(c => ['sent', 'acknowledged'].includes(c.status)); const extra = sent.reduce((a, c) => a + (Number(c.amount) || 0), 0);
            out.push({ ...base, id: 'invoice:' + b.id, kind: 'invoice', title: b.ref, sub: `Invoice · delivered ${fmtDay(delivered)} · ${client}`, amount: Math.round(((b.price_amount || 0) + extra) * 100) / 100, age_min: minutesSince(delivered + 'T00:00:00Z'),
              chips: [{ text: 'D2D ' + money(b.price_amount).replace('USD ', ''), tone: 'grey' }, ...sent.map(c => ({ text: `${clabel(c)} ${money(c.amount).replace('USD ', '')}`, tone: 'grey' })), ...(Number(rule.invoice_gst_free) !== 0 ? [{ text: 'GST-free', tone: 'grey' }] : [])],
              yes: { label: 'Issue', say: `Issue the invoice for ${b.ref} to ${client}, ${money((b.price_amount || 0) + extra)}`, method: 'POST', path: `/finance/bookings/${b.id}/invoice`, body: {} },
              no: { label: 'Later', say: `Leave the invoice for ${b.ref}`, local: true } });
          }
        }
      }
    }
    // Week invoices (Dec 2026): every draft, unsent VAS / SEA / AIR invoice of a signed-off week — ✓ sends it
    try { if (deps.weekInvoices) out.push(...deps.weekInvoices.cards(client)); } catch (e) { console.warn('[go] week invoices', e.message); }
    // Sea quotes: a costed week awaiting the client — ✓ sends the reminder
    try { if (deps.sea) out.push(...deps.sea.cards(client, 'admin')); } catch (e) { console.warn('[go] sea', e.message); }
    try { if (deps.overages) out.push(...deps.overages.cards(client, 'admin')); } catch (e) { console.warn('[go] overages', e.message); }
    try { if (deps.rtv) out.push(...deps.rtv.cards(client, 'admin')); } catch (e) { console.warn('[go] rtv', e.message); }
    try { if (deps.agency) out.push(...deps.agency.cards(client, 'admin')); } catch (e) { console.warn('[go] agency', e.message); }
    // Drop A: what the partner wrote to Pulse's mailbox, read into items — approve here, the desk's routes run
    let props = []; try { props = db.prepare(`SELECT * FROM pulse_mail_proposal WHERE client_id = ? AND status = 'pending' ORDER BY created_at DESC`).all(client); } catch (_) {}
    for (const p of props) {
      let it = {}; try { it = JSON.parse(p.payload || '{}'); } catch (_) {}
      const amt = p.kind === 'charge' && String(it.currency || 'USD').toUpperCase() === 'USD' ? Math.round(Number(it.cost_amount) * (1 + (Number(rule.surcharge_markup_pct) || 0) / 100) * 100) / 100 : null;
      out.push({ client, booking_id: p.booking_id, ref: p.booking_ref || '—', id: 'mail:' + p.id, kind: 'mail', mail_kind: p.kind, title: p.booking_ref || 'Unmatched booking', sub: `${p.kind === 'charge' ? 'Charge' : p.kind === 'delivery' ? 'Delivery' : p.kind === 'stage' ? 'Stage' : 'Documents'} from ${String(p.from_addr || '').split('@')[1] || 'partner'} · by email · ${client}`, amount: amt, age_min: minutesSince(p.created_at),
        bar: amt != null ? [{ label: 'Cost ' + money(it.cost_amount).replace('USD ', ''), value: Number(it.cost_amount), tone: 'grey' }, { label: '+' + (Number(rule.surcharge_markup_pct) || 0) + '%', value: Math.max(0, amt - Number(it.cost_amount)), tone: 'wine' }] : [],
        chips: [{ text: p.say.replace(/ → .*$/, '').slice(0, 110), tone: 'grey' }, ...(p.booking_id ? [] : [{ text: 'no booking matched — record from the booking', tone: 'warn' }])],
        blocked: p.booking_id ? null : 'not matched to a booking',
        yes: { label: 'Apply', say: p.say, method: 'POST', path: `/pulse/mail/proposals/${p.id}/apply`, body: {} },
        no: { label: 'Decline', say: `Decline the partner's ${p.kind} on ${p.booking_ref || 'the booking'}`, method: 'POST', path: `/pulse/mail/proposals/${p.id}/decline`, body: {}, needs: 'reason' } });
    }
    return out;
  }

  // ── the client: what only they can say yes to ──
  function clientCards(client) {
    const out = []; const rule = BI.RULE(client); const fee = Number(rule.delivery_change_fee_usd) || 0;
    try { if (deps.sea) out.push(...deps.sea.cards(client, 'client')); } catch (e) { console.warn('[go] sea', e.message); }
    try { if (deps.overages) out.push(...deps.overages.cards(client, 'client')); } catch (e) { console.warn('[go] overages', e.message); }
    const rows = db.prepare(`SELECT id FROM booking WHERE client_id = ? AND status IN ('released','confirmed') ORDER BY updated_at DESC`).all(client).map(r => BI.load(client, r.id)).filter(Boolean);
    for (const b of rows) {
      const base = { client, booking_id: b.id, ref: b.ref, mode: b.mode };
      if (b.status === 'released') {
        const opts = (b.options_client || []); const rec = opts.find(o => o.recommended) || opts[0];
        const options = opts.map(o => ({ id: o.id, label: tierLabel(o, b), price: o.price, lands: o.lands || o.eta || null, recommended: !!o.recommended, days_before_need_by: o.days_before_need_by }));
        const need = b.need_by_date || null; const pulse = b.recommendation && b.recommendation.reason ? String(b.recommendation.reason).split(/(?<=\.)\s/)[0] : null;
        out.push({ ...base, id: 'accept:' + b.id, kind: 'accept', title: b.ref, sub: `Price ready · ${[b.units && b.units.toLocaleString('en-US') + ' units', b.weight_kg && Math.round(b.weight_kg).toLocaleString('en-US') + ' kg'].filter(Boolean).join(' · ')}`,
          amount: rec ? rec.price : b.price_amount, options, need_by: need, pulse, age_min: minutesSince(b.released_at),
          yes: { label: 'Accept', say: rec ? `Accept ${tierLabel(rec, b)} on ${b.ref} at ${money(rec.price)}` : `Accept the price on ${b.ref}`, method: 'POST', path: `/bookings/${b.id}/accept`, body: rec && opts.length > 1 ? { option_id: rec.id } : {}, choose: 'option_id' },
          no: null });
      }
      if (b.status === 'confirmed') {
        if (b.delivery_scheduled_date && !b.delivery_confirmed_at && !b.delivery_change_request) {
          out.push({ ...base, id: 'delivery:' + b.id, kind: 'delivery', title: 'Delivery · ' + b.ref, sub: `${new Date(b.delivery_scheduled_date + 'T00:00:00Z').toLocaleDateString('en-GB', { weekday: 'long', timeZone: 'UTC' })}${b.delivery_window ? ' · ' + b.delivery_window : ''}${b.delivery && b.delivery.name ? ' · ' + b.delivery.name : ''}`,
            delivery: { date: b.delivery_scheduled_date, window: b.delivery_window || null, note: b.delivery_scheduled_note || null, change_fee: fee || null }, amount: null, age_min: minutesSince(b.delivery_scheduled_at),
            yes: { label: 'Acknowledge', say: `Acknowledge the delivery of ${b.ref} on ${fmtDay(b.delivery_scheduled_date)}${b.delivery_window ? ' ' + b.delivery_window : ''}`, method: 'POST', path: `/bookings/${b.id}/delivery/confirm`, body: { ok: true } },
            no: { label: fee ? `Change · ${money(fee)}` : 'Change', say: `Ask VelOzity to move the delivery of ${b.ref}${fee ? ' (' + money(fee) + ' slot fee)' : ''}`, method: 'POST', path: `/bookings/${b.id}/delivery/confirm`, body: { ok: false }, needs: 'change' } });
        }
        for (const c of (b.charges || []).filter(c => c.status === 'sent')) {
          out.push({ ...base, id: 'ack:' + c.id, kind: 'ack', title: b.ref, sub: `Additional charge · ${clabel(c)}`, amount: c.amount, age_min: minutesSince(c.sent_at || c.created_at), chips: c.description ? [{ text: String(c.description).slice(0, 90), tone: 'grey' }] : [],
            yes: { label: 'Acknowledge', say: `Acknowledge the ${clabel(c)} charge on ${b.ref}, ${money(c.amount)}`, method: 'POST', path: `/bookings/${b.id}/charges/${c.id}/acknowledge`, body: {} }, no: null });
        }
      }
    }
    return out;
  }
  // the client's "in motion": one line and a stage track per live booking, from the dashboard builder
  async function clientMotion(client) {
    let d = null; try { d = await BI.dashboardData(client, false); } catch (_) { return []; }
    const t = today();
    return (d && d.items || []).filter(it => it.track).map(it => { const tr = it.track; const late = tr.days_vs_need_by != null && tr.days_vs_need_by > 0 && !tr.stages[5].actual;
      return { booking_id: it.id, ref: it.ref, mode: it.mode, load_type: it.load_type, stages: tr.stages.map(s => ({ key: s.key, label: s.label, state: s.state, overdue: !!s.overdue, date: s.actual || s.planned || null })), current: tr.current,
        headline: tr.stages[5].actual ? 'Delivered ' + fmtDay(tr.stages[5].actual) : tr.expected_delivery ? (tr.stages[5].actual ? '' : (tr.current >= 4 ? 'Deliver ' : 'Lands ') + fmtDay(tr.expected_delivery)) : '—',
        tone: tr.stages[5].actual ? 'good' : late ? 'bad' : tr.stages.some(s => s.overdue) ? 'warn' : 'good', note: tr.outlook, docs: it.documents && it.documents.required ? `documents ${it.documents.required - (it.documents.missing || 0)} of ${it.documents.required}` : null,
        containers: (it.containers || []).map(c => c.reference).filter(Boolean) }; });
  }

  // ── the partner: the next stage on each confirmed booking, the delivery to book, the documents due ──
  function partnerCards(client, who) {
    const out = []; const rule = BI.RULE(client); const d2d = Number(rule.d2d_pricing) === 1; const t = today();
    const STAGE_LABEL = { origin_cleared: 'Origin cleared', departed: 'Departed', arrived: 'Arrived', dest_cleared: 'Customs cleared', fc_receipt: 'Delivered' };
    const CARRIER = new Set(['arrived', 'dest_cleared']);   // tracking writes these once a container is linked
    for (const r of db.prepare(`SELECT id FROM booking WHERE client_id = ? AND status = 'confirmed' ORDER BY COALESCE(goods_ready_date, created_at)`).all(client)) {
      const b = BI.load(client, r.id); if (!b) continue; let v; try { v = BI.OPS.view(client, b, { partner: true }); } catch (_) { continue; }
      const dl = v.stages[5] && v.stages[5].actual; if (dl && dayDiff(dl, t) > 14) continue;
      const stages = v.stages.map(s => ({ key: s.key, label: s.label, state: s.state, date: s.actual || s.planned || null, actual: !!s.actual, manual: s.manual_key, carrier: !!(s.manual_key && CARRIER.has(s.manual_key) && v.consignments.length && v.consignments.some(c => c.tracking && c.tracking.state && c.tracking.state !== 'failed')) }));
      const pickupsOpen = v.pickups.filter(p => !p.collected_at); const linked = v.consignments.length > 0;
      let next = null;
      if (pickupsOpen.length) next = { label: 'Collected', say: `Record ${b.ref} collected at ${pickupsOpen[0].supplier} today`, method: 'POST', path: `/partner/ops/pickups/${b.id}/${pickupsOpen[0].id}/collected`, body: { date: t }, needs: null };
      else if (!linked) next = { label: b.mode === 'Air' ? 'AWB' : 'Container', say: `Put the ${b.mode === 'Air' ? 'AWB' : 'container number'} on ${b.ref}`, method: 'POST', path: `/partner/ops/bookings/${b.id}/link`, body: {}, needs: 'reference' };
      else { const s = stages.find(s => s.manual && !s.actual && !s.carrier); if (s) { const needsDelivery = s.manual === 'fc_receipt' && d2d && !b.delivery_scheduled_date;
          next = needsDelivery ? null : { label: STAGE_LABEL[s.manual], say: `Mark ${b.ref} ${STAGE_LABEL[s.manual].toLowerCase()} today`, method: 'POST', path: `/partner/ops/bookings/${b.id}/milestone`, body: { stage: s.manual, date: t } }; } }
      const delivery = { scheduled: b.delivery_scheduled_date || null, window: b.delivery_window || null, confirmed: !!b.delivery_confirmed_at, change_request: b.delivery_change_request || null,
        book: d2d && !dl && (!b.delivery_scheduled_date || b.delivery_change_request) ? { label: 'Book delivery', say: `Book the delivery of ${b.ref}`, method: 'POST', path: `/partner/ops/bookings/${b.id}/delivery`, body: {}, needs: 'date_window' } : null };
      const docs = (v.documents || []).filter(d => d.status === 'missing').map(d => ({ id: d.id, label: d.label, due: d.due || null, late: !!d.late }));
      out.push({ client, booking_id: b.id, ref: b.ref, mode: b.mode, load_type: b.load_type, lane: [v.booking.origin && v.booking.origin.code, v.booking.dest && v.booking.dest.code].filter(Boolean).join(' → ') || null, id: 'ops:' + b.id, kind: 'ops', title: b.ref,
        stages, next, delivery, docs, docs_total: (v.documents || []).length, charge: { label: 'Add a charge', method: 'POST', path: `/partner/ops/bookings/${b.id}/charges`, body: {}, needs: 'charge', categories: Object.entries(BI.CHARGES.CATEGORIES || {}).map(([k, v]) => ({ key: k, label: v[0] })) },
        late: v.days_vs_need_by != null && v.days_vs_need_by > 0 && !dl ? v.days_vs_need_by : 0 });
    }
    return out;
  }

  // ── Glance: one card per client — what is moving, what is late, how the week stands ──
  // Door-to-door clients: from the dashboard builder (in motion, landing within 7 days, late against the
  // need-by date, next to land). Plan-week clients (ICONIC): this week's receiving and VAS percentages and
  // the transit board's attention count, through the same read tools Pulse uses, as the signed-in person.
  const hasPlans = (client) => { try { return !!db.prepare('SELECT 1 FROM plans WHERE client_id = ? LIMIT 1').get(client); } catch (_) { return false; } };
  const hasBookings = (client) => { try { return !!db.prepare(`SELECT 1 FROM booking WHERE client_id = ? AND status <> 'draft' LIMIT 1`).get(client); } catch (_) { return false; } };
  async function glanceFor(client, me, req) {
    const out = { client, name: (me.clients.find(c => c.id === client) || {}).name || client, needs_you: 0 };
    try { out.needs_you = me.role === 'admin' ? adminCards(client).length : me.role === 'client' ? clientCards(client).length : partnerCards(client).filter(c => c.next || (c.delivery && c.delivery.book)).length; } catch (_) {}
    if (hasBookings(client)) {
      try {
        const d = await BI.dashboardData(client, me.role !== 'client'); const t = today(); const items = (d && d.items || []).filter(it => it.track);
        const live = items.filter(it => !it.track.stages[5].actual); const in7 = live.filter(it => it.track.expected_delivery && dayDiff(t, it.track.expected_delivery) <= 7 && dayDiff(t, it.track.expected_delivery) >= 0);
        const late = live.filter(it => it.track.days_vs_need_by != null && it.track.days_vs_need_by > 0); const next = live.filter(it => it.track.expected_delivery && it.track.expected_delivery >= t).sort((a, b) => a.track.expected_delivery < b.track.expected_delivery ? -1 : 1)[0];
        const open = (d && d.items || []).filter(it => !it.track && ['requested', 'quoted', 'released'].includes(it.status)).length;
        out.d2d = { in_motion: live.length, landing_7d: in7.length, late: late.length, open_requests: open, next: next ? { ref: next.ref, date: next.track.expected_delivery, mode: next.mode } : null, late_refs: late.slice(0, 3).map(it => it.ref) };
      } catch (e) { out.d2d = { error: String(e.message || e) }; }
    }
    if (hasPlans(client) && pulseTools && req) {
      try {
        const weekBlock = async (ws) => { const ctx = { authorization: req.headers['authorization'] || '', apiKey: req.get('x-api-key') || '', readOnly: true, client, role: me.role === 'admin' ? 'Admin' : me.role === 'partner' ? 'Facility' : 'Client', isInternal: me.role === 'admin' || me.role === 'ops', isPartner: me.role === 'partner', noInternalOnly: true, today: today(), userId: req.auth && req.auth.userId || null, timeoutMs: 12000 };
        const [rec, vas, tb] = await Promise.all([pulseTools.runTool('get_receiving', { week: ws }, ctx), pulseTools.runTool('get_vas_progress', { week: ws }, ctx), pulseTools.runTool('get_transit_board', {}, ctx)]);
        const R = rec && rec.result || {}, V = vas && vas.result || {}, T = tb && tb.result || {};
        return { monday: ws, iso: R.iso || V.iso || null, receiving_pct: R.pos ? Math.round((R.received || 0) / R.pos * 100) : null, received: R.received || 0, pos: R.pos || 0, outstanding: R.outstanding || 0,
          vas_pct: V.pct == null ? null : V.pct, applied: V.applied || 0, planned: V.planned || 0,
          transit: { total: T.total || 0, attention: (T.needs_attention || []).length, late: (T.needs_attention || []).filter(m => m.health && m.health.key === 'delayed').length, held: (T.needs_attention || []).filter(m => m.health && m.health.held).length, by_health: T.by_health || {} } };
        };
        const says = (w) => w && (w.pos || w.planned || w.transit.total);
        const ws = pulseTools.mondayOf(today()); let w = await weekBlock(ws);
        if (!says(w)) { const prev = await weekBlock(addDays(ws, -7)); if (says(prev)) w = { ...prev, prior: true }; }   // Monday before the plan is loaded: last week, marked
        out.week = w;
      } catch (e) { out.week = { error: String(e.message || e) }; }
    }
    if (out.week && !out.week.error && !out.week.pos && !out.week.planned && !out.week.transit.total) delete out.week;   // a plan-less week says nothing
    if (out.d2d && !out.d2d.error && !out.d2d.in_motion && !out.d2d.open_requests) delete out.d2d;
    return out;
  }

  function mount(app) {
    app.get('/go/glance', authenticateRequest, async (req, res) => {
      try {
        const me = whoAmI(req); if (!me.role) return res.status(403).json({ error: 'no_access', reason: me.reason });
        const want = str(req.query.client).toUpperCase(); const clients = me.clients.map(c => c.id).filter(c => !want || c === want);
        const cards = []; for (const c of clients) cards.push(await glanceFor(c, me, req));
        cards.sort((a, b) => (b.needs_you - a.needs_you) || ((b.d2d ? b.d2d.late : 0) - (a.d2d ? a.d2d.late : 0)));
        res.json({ role: me.role, today: today(), cards });
      } catch (e) { console.error('[go] glance', e); res.status(500).json({ error: String(e.message || e) }); }
    });
    app.get('/go/me', authenticateRequest, (req, res) => {
      const me = whoAmI(req); if (!me.role) return res.status(403).json({ error: 'no_access', reason: me.reason });
      res.json({ ...me,  today: today(), voice: { stt: !!process.env.OPENAI_API_KEY, tts: !!process.env.ELEVENLABS_API_KEY } });
    });
    app.get('/go/queue', authenticateRequest, async (req, res) => {
      try {
        const me = whoAmI(req); if (!me.role) return res.status(403).json({ error: 'no_access', reason: me.reason });
        const want = str(req.query.client).toUpperCase(); const clients = me.clients.map(c => c.id).filter(c => !want || c === want);
        let cards = []; let motion;
        if (me.role === 'admin') for (const c of clients) cards.push(...adminCards(c));
        else if (me.role === 'ops') { cards = []; for (const c of clients) { try { if (deps.rtv) cards.push(...deps.rtv.cards(c, 'ops')); } catch (e) { console.warn('[go] rtv', e.message); } } }   // VelOzity staff without the admin role: the warehouse's return batches; Pulse answers the rest, the desk decides
        else if (me.role === 'client') { for (const c of clients) cards.push(...clientCards(c)); motion = []; for (const c of clients) motion.push(...await clientMotion(c)); }
        else if (me.role === 'partner') for (const c of clients) cards.push(...partnerCards(c));
        cards.sort((a, b) => (a.age_min == null ? 1e9 : a.age_min) - (b.age_min == null ? 1e9 : b.age_min));
        res.json({ role: me.role, org: me.org, clients: me.clients, today: today(), cards, motion });
      } catch (e) { console.error('[go] queue', e); res.status(500).json({ error: String(e.message || e) }); }
    });
  }
  return { mount, whoAmI, adminCards, clientCards, clientMotion, partnerCards, glanceFor };
};
