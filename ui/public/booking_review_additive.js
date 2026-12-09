/* ── VelOzity Pinpoint — the pricing desk (Quote Review → Bookings) v2 ──
   Two panes. Left, the queue: every client's bookings in pipeline order — awaiting partner cost →
   costed → priced → with the client → confirmed — one compact row each, the same columns in every
   section. Right, the desk for the selected booking: the ask (lines, equipment, pickups, delivery,
   need-by, the lane's verdict), the partner's cost by leg (or the inputs, and a re-send of the cost
   request), the price built in front of you (three client lines from the legs and the duty
   estimate, total · margin · floor live), release with a preview of what the client sees, and the
   history. Confirmed bookings are read-only here, with the way to Operations.

   Internal only: mounted by air_quotes_internal_additive.js as the Bookings tab; the server strips
   cost from clients regardless. Reads /bookings?all=1, /bookings/:id (internal), /bookings/:id/plan,
   /bookings/ports per client (margin floor). Test hook: window._bkReview { load, select, state }. */
(function () {
  if (window._bkReview) return;
  const el = id => document.getElementById(id);
  const esc = s => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const nf = n => n == null ? '—' : Number(n).toLocaleString();
  const money = n => n == null ? '—' : 'USD ' + Number(n).toLocaleString(undefined, { maximumFractionDigits: 0 });
  const dmy = s => { if (!s) return '—'; const d = new Date(String(s).slice(0, 10) + 'T00:00:00Z'); return isNaN(d) ? String(s) : d.toLocaleDateString('en-AU', { day: 'numeric', month: 'short', timeZone: 'UTC' }); };
  const apiBase = () => (document.querySelector('meta[name="api-base"]')?.content || window.apiBase || '').replace(/\/+$/, '');
  async function tok() { if (window.Clerk?.session) { try { return await window.Clerk.session.getToken(); } catch (e) {} } return null; }
  const _clientOf = {};   // every row carries its own client: actions go to that client, whatever the switcher says
  async function req(path, opts, client) {
    const t = await tok(), o = opts || {}; const headers = { 'Content-Type': 'application/json', ...(o.headers || {}) };
    if (t) headers.Authorization = 'Bearer ' + t; const c = client || window.pinpointClient; if (c) headers['x-pinpoint-client'] = c;
    const r = await fetch(apiBase() + path, { ...o, headers }); let j = null; try { j = await r.json(); } catch (_) {}
    if (!r.ok) { const e = new Error((j && (j.message || j.error)) || ('HTTP ' + r.status)); e.status = r.status; throw e; }
    return j;
  }
  const C = { ink: '#1C1C1E', mute: '#6E6E73', dim: '#8E8E93', wine: '#990033', lime: '#C8F902', amber: '#F5BD25', red: '#E24B4A', line: 'rgba(0,0,0,.08)' };
  const LEGS = [['pickup', 'Pickup / milk run'], ['origin', 'Origin port & handling'], ['carriage', 'Main carriage'], ['destination', 'Destination clearing & port'], ['delivery', 'Delivery']];
  const STAGE = (b) => b.status === 'confirmed' ? 'confirmed' : b.status === 'released' ? 'released' : b.status === 'quoted' ? 'priced' : b.cost_amount != null ? 'costed' : 'awaiting';
  const STAGE_LABEL = { awaiting: ['Awaiting partner cost', '#7A5A00', '#FFF3CF'], costed: ['Costed — set the price', '#1C1C1E', '#EEF0F3'], priced: ['Priced — release', '#3E6B12', '#F3FFC2'], released: ['With the client', '#990033', '#F9E6EC'], confirmed: ['Confirmed', '#3E6B12', '#F3FFC2'] };

  function styles() {
    if (el('bkr-css')) return; const s = document.createElement('style'); s.id = 'bkr-css';
    s.textContent = `
      .bkr{display:grid;grid-template-columns:minmax(520px,1fr) minmax(520px,1.15fr);gap:18px;align-items:start;color:${C.ink};font-size:12.5px;} @media(max-width:1180px){.bkr{grid-template-columns:1fr;}}
      .bkr h4{font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:${C.mute};margin:16px 0 6px;display:flex;align-items:center;gap:8px;} .bkr h4:first-child{margin-top:0;} .bkr h4 b{background:${C.ink};color:#fff;border-radius:999px;font-size:9.5px;padding:1px 7px;} .bkr h4 small{font-weight:500;letter-spacing:0;text-transform:none;color:${C.dim};}
      .bkr-q{background:#fff;border:0.5px solid ${C.line};border-radius:12px;overflow:hidden;} .bkr-qh,.bkr-r{display:grid;grid-template-columns:118px minmax(0,1.6fr) 92px 92px 64px 110px;gap:10px;align-items:center;padding:8px 12px;} .bkr-qh{font-size:9px;letter-spacing:.08em;text-transform:uppercase;color:${C.dim};font-weight:600;border-bottom:0.5px solid ${C.line};background:#FAFAF8;} .bkr-r{border-top:0.5px solid rgba(0,0,0,.05);cursor:pointer;} .bkr-r:hover{background:#FAFAF8;} .bkr-r.on{background:#F7F2F4;box-shadow:inset 3px 0 0 ${C.wine};}
      .bkr-r .ref{font-weight:700;} .bkr-r .ref small{display:block;font-weight:500;color:${C.dim};font-size:10.5px;} .bkr-r .d{color:${C.mute};font-size:11.5px;line-height:1.35;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;} .bkr-r .d b{color:${C.ink};font-weight:500;} .bkr-r .n{font-variant-numeric:tabular-nums;font-weight:600;} .bkr-r .n small{display:block;font-weight:500;color:${C.dim};font-size:10px;} .bkr-r .m{font-weight:700;} .bkr-r .m.low{color:${C.red};} .bkr-r .m.ok{color:#3E6B12;}
      .bkr-pill{display:inline-block;font-size:9.5px;font-weight:600;padding:2px 8px;border-radius:999px;white-space:nowrap;} .bkr-none{padding:8px 12px;color:${C.dim};font-size:11.5px;border-top:0.5px solid rgba(0,0,0,.05);}
      .bkr-desk{background:#fff;border:0.5px solid ${C.line};border-radius:14px;padding:18px 20px 22px;position:sticky;top:12px;} .bkr-desk .eyebrow{font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:${C.mute};font-weight:600;} .bkr-desk h2{font-size:20px;font-weight:600;letter-spacing:-.02em;margin:4px 0 2px;} .bkr-desk .sub{font-size:12px;color:${C.mute};}
      .bkr-sec{font-size:10px;letter-spacing:.08em;text-transform:uppercase;color:${C.dim};font-weight:600;margin:18px 0 8px;display:flex;justify-content:space-between;align-items:center;gap:10px;} .bkr-sec a{font-size:11px;font-weight:600;color:${C.wine};text-decoration:none;cursor:pointer;letter-spacing:0;text-transform:none;}
      .bkr-t{width:100%;border-collapse:collapse;font-size:12px;} .bkr-t th{font-size:9px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};text-align:left;padding:4px 6px;border-bottom:0.5px solid ${C.line};font-weight:600;} .bkr-t td{padding:6px;border-bottom:0.5px solid rgba(0,0,0,.05);vertical-align:top;} .bkr-t .r{text-align:right;white-space:nowrap;font-variant-numeric:tabular-nums;} .bkr-t tr.tot td{font-weight:700;border-top:1px solid ${C.ink};}
      .bkr-facts{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:8px;} .bkr-facts div{background:#FAFAF8;border-radius:10px;padding:8px 10px;} .bkr-facts small{display:block;font-size:9px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600;} .bkr-facts b{font-size:12.5px;font-weight:600;}
      .bkr-verdict{font-size:11.5px;padding:7px 10px;border-radius:8px;margin-top:8px;} .bkr-verdict.ok{background:#F3FFC2;color:#3E6B12;} .bkr-verdict.bad{background:#FBE1E0;color:#C0392B;}
      .bkr-legs{display:grid;grid-template-columns:1fr 110px 70px;gap:6px 10px;align-items:center;font-size:12px;} .bkr-legs label{color:${C.mute};} .bkr-legs input{box-sizing:border-box;height:30px;border:0.5px solid rgba(0,0,0,.18);border-radius:7px;padding:0 8px;font:inherit;font-size:12.5px;width:100%;text-align:right;font-variant-numeric:tabular-nums;} .bkr-legs input:focus{outline:none;border-color:${C.wine};} .bkr-legs .h{font-size:9px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600;text-align:right;}
      .bkr-price{display:grid;grid-template-columns:1fr 130px;gap:6px 10px;align-items:center;font-size:12.5px;} .bkr-price label{color:${C.ink};} .bkr-price label small{display:block;color:${C.dim};font-size:10.5px;} .bkr-price input{box-sizing:border-box;height:34px;border:0.5px solid rgba(0,0,0,.18);border-radius:8px;padding:0 10px;font:inherit;font-size:14px;width:100%;text-align:right;font-variant-numeric:tabular-nums;} .bkr-price input:focus{outline:none;border-color:${C.wine};}
      .bkr-sum{display:grid;grid-template-columns:repeat(3,1fr);gap:8px;margin-top:10px;} .bkr-sum div{border-radius:10px;padding:8px 10px;background:#FAFAF8;} .bkr-sum small{display:block;font-size:9px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600;} .bkr-sum b{font-size:16px;letter-spacing:-.01em;} .bkr-sum .low{background:#FBE1E0;color:#C0392B;} .bkr-sum .ok{background:#F3FFC2;color:#3E6B12;}
      .bkr-btn{font:inherit;font-size:12px;font-weight:600;border-radius:999px;padding:7px 14px;cursor:pointer;border:0.5px solid ${C.ink};background:#fff;color:${C.ink};} .bkr-btn.ink{background:${C.ink};color:#fff;} .bkr-btn.wine{background:${C.wine};border-color:${C.wine};color:#fff;} .bkr-btn.ghost{border-color:rgba(0,0,0,.18);color:${C.mute};} .bkr-btn:disabled{opacity:.45;cursor:default;}
      .bkr-acts{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-top:12px;} .bkr-msg{font-size:11.5px;color:${C.mute};} .bkr-msg.err{color:#C0392B;} .bkr-msg.ok{color:#3E6B12;}
      .bkr-prev{border:1px dashed rgba(0,0,0,.18);border-radius:10px;padding:10px 12px;margin-top:10px;font-size:12px;} .bkr-prev .k{font-size:9px;letter-spacing:.08em;text-transform:uppercase;color:${C.dim};font-weight:600;margin-bottom:4px;} .bkr-prev .big{font-size:18px;font-weight:700;} .bkr-prev .ln{display:flex;justify-content:space-between;color:${C.mute};padding:2px 0;}
      .bkr-ev{font-size:11px;color:${C.mute};padding:4px 0;border-bottom:0.5px solid rgba(0,0,0,.05);display:grid;grid-template-columns:78px 1fr;gap:8px;} .bkr-ev b{color:${C.ink};font-weight:500;}
      .bkr-empty{color:${C.dim};font-size:12.5px;padding:40px 10px;text-align:center;}
      .bkr-note{font-size:11px;color:${C.mute};}
    `; document.head.appendChild(s);
  }

  const st = { host: null, list: [], clients: [], floors: {}, floor: 15, sel: null, b: null, plan: null, busy: false, msg: null };
  const floorOf = (b) => st.floors[b.client_id] || st.floor;
  const marginOf = (cost, price) => (cost != null && price > 0) ? Math.round((price - cost) / price * 1000) / 10 : null;

  async function load(host, keep) {
    styles(); st.host = host; if (!host) return; if (!keep) host.innerHTML = '<div class="aqi-none">Loading bookings…</div>';
    try {
      const [l, ref] = await Promise.all([req('/bookings?all=1'), req('/bookings/ports').catch(() => ({}))]);
      for (const b of (l.bookings || [])) _clientOf[b.id] = b.client_id; st.clients = l.clients || []; st.floor = (ref && ref.margin_floor_pct) || 15;
      st.floors = {}; await Promise.all(st.clients.map(async c => { try { st.floors[c] = (await req('/bookings/ports', null, c)).margin_floor_pct || st.floor; } catch (_) {} }));
      if (!l.internal) { host.innerHTML = '<div class="aqi-none">Booking review is for VelOzity staff.</div>'; return; }
      st.list = (l.bookings || []).filter(b => ['requested', 'quoted', 'released', 'confirmed'].includes(b.status));
      if (!st.sel || !st.list.some(b => b.id === st.sel)) { const first = ['awaiting', 'costed', 'priced', 'released'].map(s => st.list.find(b => STAGE(b) === s)).find(Boolean) || st.list[0]; st.sel = first ? first.id : null; }
      render(); if (st.sel) await select(st.sel, true);
    } catch (e) { host.innerHTML = `<div class="aqi-none">${esc(e.message || 'Could not load')}</div>`; }
  }
  async function select(id, silent) {
    st.sel = id; st.b = null; st.plan = null; st.msg = null; if (!silent) render();
    const c = _clientOf[id]; try { const [r, p] = await Promise.all([req('/bookings/' + id, null, c), req('/bookings/' + id + '/plan', null, c).catch(() => null)]); st.b = r.booking; st.b.duty_estimate = r.duty_estimate || null; st.plan = p; } catch (e) { st.b = { error: e.message }; }
    render();
  }

  // ── the queue ──
  function rowHtml(b) {
    const stg = STAGE(b); const [lab, col, bg] = STAGE_LABEL[stg]; const m = marginOf(b.cost_amount, b.price_amount);
    return `<div class="bkr-r ${b.id === st.sel ? 'on' : ''}" data-sel="${esc(b.id)}"><div class="ref">${esc(b.ref)}<small>${esc(b.client_id || '')} · ${b.pickups_n || 0} pickup${(b.pickups_n || 0) === 1 ? '' : 's'}</small></div>
      <div class="d"><b>${esc(b.mode)}${b.load_type ? ' · ' + esc(b.load_type) : ''}${b.equipment && b.equipment.length ? ' · ' + esc(b.equipment.map(e => e.qty + '×' + e.size_ft).join(', ')) : ''}</b> · ${esc([b.origin_port_name || b.origin_port, b.dest_port_name || b.dest_port].filter(Boolean).join(' → ') || 'ports tbc')}<br>ready ${dmy(b.goods_ready_date)}${b.need_by_date ? ' · need by ' + dmy(b.need_by_date) : ''} · ${nf(b.units)} u${b.cbm ? ' · ' + Number(b.cbm).toFixed(1) + ' cbm' : ''}${b.revised_at ? ' · <span style="color:' + C.wine + '">revised</span>' : ''}</div>
      <div class="n">${b.cost_amount != null ? nf(b.cost_amount) : '<span style="color:' + C.dim + ';font-weight:500">—</span>'}<small>cost</small></div><div class="n">${b.price_amount != null ? nf(b.price_amount) : '<span style="color:' + C.dim + ';font-weight:500">—</span>'}<small>price</small></div>
      <div class="m ${m == null ? '' : m < floorOf(b) ? 'low' : 'ok'}">${m == null ? '—' : m + '%'}</div><div><span class="bkr-pill" style="color:${col};background:${bg}">${esc(lab)}</span>${b.status === 'confirmed' && b.documents && b.documents.required ? `<div class="bkr-note" style="margin-top:3px">docs ${b.documents.done}/${b.documents.required}</div>` : b.released_at && stg === 'released' ? `<div class="bkr-note" style="margin-top:3px">released ${dmy(b.released_at)}</div>` : ''}</div></div>`;
  }
  function queueHtml() {
    const by = (s) => st.list.filter(b => STAGE(b) === s); const confirmed = by('confirmed').slice(0, 12);
    const sec = (key, title, rows, empty) => `<h4>${title}${rows.length ? `<b>${rows.length}</b>` : `<small>— ${empty}</small>`}</h4>${rows.length ? `<div class="bkr-q"><div class="bkr-qh"><span>Booking</span><span>Movement</span><span>Cost</span><span>Price</span><span>Margin</span><span>Status</span></div>${rows.map(rowHtml).join('')}</div>` : ''}`;
    return `<div>${sec('awaiting', 'Awaiting partner cost', by('awaiting'), 'nothing waiting on the partner')}${sec('costed', 'Costed — set the price', by('costed'), 'nothing to price')}${sec('priced', 'Priced — release to the client', by('priced'), 'nothing to release')}${sec('released', 'With the client to accept', by('released'), 'nothing with the client')}${sec('confirmed', 'Confirmed — recent', confirmed, 'nothing confirmed yet')}
      <div class="bkr-note" style="margin-top:14px">Margin floor per client (Finance → Clients → Rules): ${st.clients.map(c => `${esc(c)} ${st.floors[c] || st.floor}%`).join(' · ')}. Mail recipients for each client are in Finance → Clients → Mail.</div></div>`;
  }

  // ── the desk ──
  function deskHtml() {
    const b = st.b; if (!st.sel) return `<div class="bkr-desk"><div class="bkr-empty">Pick a booking on the left.</div></div>`;
    if (!b) return `<div class="bkr-desk"><div class="bkr-empty">Loading…</div></div>`; if (b.error) return `<div class="bkr-desk"><div class="bkr-empty">${esc(b.error)}</div></div>`;
    const stg = STAGE(b); const [lab, col, bg] = STAGE_LABEL[stg]; const floor = floorOf(b); const plan = st.plan && st.plan.plan; const util = st.plan && st.plan.utilisation; const de = b.duty_estimate;
    const route = `${esc(b.origin_port_name || b.origin_port || '')} → ${esc(b.dest_port_name || b.dest_port || '')}`;
    // the ask
    const lines = (b.lines || []).map(l => `<tr><td>${esc(l.po_number || '—')}</td><td>${esc(l.sku_code || '')}${l.sku_code ? ' · ' : ''}${esc(l.description || '')}</td><td class="r">${nf(l.units)}</td><td class="r">${l.cartons != null ? nf(l.cartons) : '—'}</td><td class="r">${l.cbm != null ? l.cbm : '—'}</td></tr>`).join('');
    const pick = (b.pickups || []).map(p => `<div>${esc(p.address && (p.address.name || p.address.company) || 'Pickup')}<span style="color:${C.dim}"> · ${esc([p.address && p.address.city, p.address && p.address.country].filter(Boolean).join(', '))} · ready ${dmy(p.ready_date)}${p.picked_up_at ? ' · collected ' + dmy(p.picked_up_at) : ''}</span></div>`).join('');
    const verdict = plan ? (plan.late ? `<div class="bkr-verdict bad">The lane misses the need-by date: lands ${esc((plan.stages || []).slice(-1)[0] && (plan.stages || []).slice(-1)[0].date)}, needed ${esc(plan.need_by)}${plan.alternative && plan.alternative.makes_it ? ` — ${esc(plan.alternative.mode)} would land ${esc(plan.alternative.delivered)}` : plan.ready_by ? ` — goods ready by ${esc(plan.ready_by)} would make it` : ''}.</div>` : `<div class="bkr-verdict ok">Lands ${esc((plan.stages || []).slice(-1)[0] && (plan.stages || []).slice(-1)[0].date)} on the ${esc(plan.transit_source || 'lane')} transit of ${esc(plan.transit_days)} d${plan.need_by ? `, needed ${esc(plan.need_by)}` : ''}${util && util.fill_pct != null ? ` · ${util.fill_pct}% of the container` : ''}.</div>`) : '';
    const ask = `<div class="bkr-sec">The ask</div><div class="bkr-facts"><div><small>Mode</small><b>${esc(b.mode)}${b.load_type ? ' · ' + esc(b.load_type) : ''}</b></div><div><small>Equipment</small><b>${esc((b.equipment || []).map(e => e.qty + '×' + e.size_ft).join(', ') || (b.mode === 'Air' ? 'air' : 'LCL'))}</b></div><div><small>Goods ready</small><b>${dmy(b.goods_ready_date)}</b></div><div><small>Need by</small><b>${dmy(b.need_by_date)}</b></div><div><small>Units</small><b>${nf(b.units)}</b></div><div><small>Cartons</small><b>${nf(b.cartons)}</b></div><div><small>CBM</small><b>${b.cbm != null ? b.cbm : '—'}</b></div><div><small>Kg</small><b>${b.weight_kg != null ? nf(b.weight_kg) : '—'}</b></div></div>
      ${verdict}<table class="bkr-t" style="margin-top:10px"><thead><tr><th>PO</th><th>Line</th><th class="r">Units</th><th class="r">Ctn</th><th class="r">CBM</th></tr></thead><tbody>${lines || '<tr><td colspan="5" style="color:#8E8E93">No lines.</td></tr>'}</tbody></table>
      <div style="font-size:12px;margin-top:8px">${pick}${b.delivery ? `<div>→ ${esc(b.delivery.name)}<span style="color:${C.dim}"> · ${esc([b.delivery.city, b.delivery.state].filter(Boolean).join(' '))}</span></div>` : ''}</div>${b.notes ? `<div class="bkr-note" style="margin-top:6px">Client note: ${esc(b.notes)}</div>` : ''}`;
    // partner cost
    const legs = (b.cost_legs_list || []).filter(l => l.amount != null); const costed = b.cost_amount != null; const editable = stg !== 'confirmed' && stg !== 'released';
    const costBlock = costed && legs.length ? `<table class="bkr-t"><thead><tr><th>Leg</th><th class="r">USD</th><th class="r">Days</th></tr></thead><tbody>${legs.map(l => `<tr><td>${esc(l.label)}${l.note ? `<div class="bkr-note">${esc(l.note)}</div>` : ''}</td><td class="r">${nf(l.amount)}</td><td class="r">${l.days != null ? l.days : ''}</td></tr>`).join('')}<tr class="tot"><td>Partner cost${b.partner_name ? ' · ' + esc(b.partner_name) : ''}${b.partner_transit_days != null ? ` · ${b.partner_transit_days} d port to port` : ''}</td><td class="r">${nf(b.cost_amount)}</td><td></td></tr></tbody></table>`
      : costed ? `<div class="bkr-facts" style="grid-template-columns:1fr 1fr"><div><small>Partner cost</small><b>${money(b.cost_amount)}</b></div><div><small>Entered</small><b>${esc(b.partner_name || 'by VelOzity')}${b.partner_transit_days != null ? ' · ' + b.partner_transit_days + ' d' : ''}</b></div></div>` : '';
    const costForm = editable ? `<form data-cost class="bkr-legs" style="margin-top:${costed ? 10 : 0}px"><span class="h" style="text-align:left">${costed ? 'Replace the cost' : 'No cost yet — enter the partner\'s legs, or the total'}</span><span class="h">USD</span><span class="h">days</span>${LEGS.map(([k, l]) => `<label>${l}</label><input name="leg_${k}_amount" inputmode="decimal" placeholder="0">${k === 'carriage' ? `<input name="leg_${k}_days" inputmode="numeric" placeholder="transit">` : '<span></span>'}`).join('')}<label style="font-weight:600">or one total</label><input name="cost_amount" inputmode="decimal" placeholder="total"><span></span><div style="grid-column:1/-1" class="bkr-acts"><button class="bkr-btn" type="submit">Save cost</button><a class="bkr-note" data-resend style="color:${C.wine};font-weight:600;cursor:pointer">re-send the cost request to the partner</a><span class="bkr-msg" data-cost-msg></span></div></form>` : '';
    const costSec = `<div class="bkr-sec">Partner cost ${costed ? `<small style="letter-spacing:0;text-transform:none;font-weight:500;color:${C.dim}">entered ${b.costed_at ? dmy(b.costed_at) : ''}</small>` : ''}</div>${costBlock}${costForm}`;
    // price
    const PL = b.price_lines_list || null; const lv = (k) => PL ? (PL.find(x => x.key === k) || {}).amount : null;
    const sug = costed ? Math.ceil(b.cost_amount / (1 - floor / 100) / 10) * 10 : null;
    const freightCost = legs.filter(l => ['carriage', 'origin'].includes(l.key)).reduce((a, l) => a + l.amount, 0), allCost = legs.reduce((a, l) => a + l.amount, 0); const share = allCost > 0 ? freightCost / allCost : 0.7;
    const dutyEst = de && de.lines.length ? Math.round(de.totals.total) : null;
    const init = PL ? { freight: lv('freight'), duty: lv('duty'), other: lv('other') } : (sug != null ? { duty: dutyEst || 0, freight: Math.round(sug * share), other: sug - Math.round(sug * share) } : { freight: '', duty: dutyEst == null ? '' : dutyEst, other: '' });
    const total0 = PL ? b.price_amount : (sug != null ? sug + (dutyEst || 0) : (Number(init.freight) || 0) + (Number(init.duty) || 0) + (Number(init.other) || 0));
    const priceForm = stg === 'confirmed' || stg === 'released' ? `<div class="bkr-facts" style="grid-template-columns:repeat(4,1fr)"><div><small>Price</small><b>${money(b.price_amount)}</b></div><div><small>Freight & handling</small><b>${money(lv('freight'))}</b></div><div><small>Duty & taxes</small><b>${money(lv('duty'))}</b></div><div><small>Pickup, clearance & delivery</small><b>${money(lv('other'))}</b></div></div>${stg === 'released' ? `<div class="bkr-note" style="margin-top:8px">Released ${dmy(b.released_at)} — waiting for the client to accept. A revision by the client brings it back to pricing.</div>` : ''}`
      : `<form data-price><div class="bkr-price"><label>Freight &amp; handling<small>${legs.length ? 'origin + main carriage legs, with margin' : 'the containers / the flight'}</small></label><input name="freight" inputmode="decimal" value="${esc(init.freight)}" placeholder="0"><label>Duty &amp; taxes<small>${dutyEst != null ? `estimate ${nf(dutyEst)} from HS + value${de.complete ? '' : ' (partial)'} · at cost, no margin` : 'no HS / unit value in the catalogue yet'}</small></label><input name="duty" inputmode="decimal" value="${esc(init.duty)}" placeholder="0"><label>Pickup, clearance &amp; delivery<small>${legs.length ? 'pickup, destination and delivery legs, with margin' : 'everything else'}</small></label><input name="other" inputmode="decimal" value="${esc(init.other)}" placeholder="0"></div>
        <div class="bkr-sum"><div><small>Price to client</small><b data-total>${money(total0)}</b></div><div data-mbox class=""><small>Margin${costed ? ' · floor ' + floor + '%' : ''}</small><b data-margin>—</b></div><div><small>${costed ? 'Smallest price clearing the floor' : 'Partner cost'}</small><b>${costed ? money(sug + (dutyEst || 0)) : '—'}</b>${costed ? `<div class="bkr-note">duty passes through at cost</div>` : ''}</div></div>
        <div class="bkr-acts"><button class="bkr-btn ink" type="submit" ${costed ? '' : 'title="Enter the partner cost first — the margin needs it"'}>${stg === 'priced' ? 'Update price' : 'Set price'}</button>${stg === 'priced' ? `<button class="bkr-btn wine" type="button" data-release>Release to the client</button>` : ''}<a class="bkr-note" data-fill style="color:${C.wine};font-weight:600;cursor:pointer">${costed ? 'fill from the legs at the floor' : ''}</a><span class="bkr-msg" data-price-msg></span></div>
        ${stg === 'priced' ? `<div class="bkr-prev"><div class="k">What the client sees on release</div><div class="big">${money(b.price_amount)}</div><div class="ln"><span>Freight &amp; handling</span><span>${money(lv('freight'))}</span></div><div class="ln"><span>Duty &amp; taxes · estimate, charged at cost on clearance</span><span>${money(lv('duty'))}</span></div><div class="ln"><span>Pickup, clearance &amp; delivery</span><span>${money(lv('other'))}</span></div>${plan ? `<div class="bkr-note" style="margin-top:6px">Dated plan: ${(plan.stages || []).map(s => esc(s.label) + ' ' + esc(s.date)).join(' · ')}</div>` : ''}<div class="bkr-note">Mailed to the client's recipients with an Accept link; VelOzity copied.</div></div>` : ''}</form>`;
    const priceSec = `<div class="bkr-sec">Price ${PL && stg !== 'confirmed' ? `<small style="letter-spacing:0;text-transform:none;font-weight:500;color:${C.dim}">set ${dmy(b.quoted_at)}</small>` : ''}</div>${priceForm}`;
    // confirmed: the way on
    const conf = stg === 'confirmed' ? `<div class="bkr-sec">Confirmed ${dmy(b.accepted_at)}</div><div class="bkr-facts" style="grid-template-columns:repeat(3,1fr)"><div><small>Margin</small><b>${marginOf(b.cost_amount, b.price_amount) == null ? '—' : marginOf(b.cost_amount, b.price_amount) + '%'}</b></div><div><small>Documents</small><b>${b.documents && b.documents.required ? `${b.documents.done} of ${b.documents.required}` : '—'}</b></div><div><small>In the plan</small><b>${esc(b.week_start || '—')}</b></div></div><div class="bkr-acts"><button class="bkr-btn" data-ops>Operations →</button><button class="bkr-btn ghost" data-open>Open the booking</button></div>` : `<div class="bkr-acts" style="margin-top:14px"><button class="bkr-btn ghost" data-open>Open the booking</button></div>`;
    const hist = `<div class="bkr-sec">History</div>${(b.events || []).slice().reverse().slice(0, 12).map(e => `<div class="bkr-ev"><span>${esc(String(e.at || '').slice(0, 10))}</span><span><b>${esc(e.detail || e.to_status)}</b> <span style="color:${C.dim}">· ${esc(e.by_role || '')}</span></span></div>`).join('')}`;
    return `<div class="bkr-desk"><div style="display:flex;justify-content:space-between;align-items:flex-start;gap:10px"><div><div class="eyebrow">${esc(b.client_id || '')} · <span class="bkr-pill" style="color:${col};background:${bg}">${esc(lab)}</span></div><h2>${esc(b.ref)} <span style="font-weight:500;color:${C.mute};font-size:15px">${route}</span></h2><div class="sub">${esc(b.mode)}${b.load_type ? ' · ' + esc(b.load_type) : ''} · ${nf(b.units)} u${b.cbm ? ' · ' + b.cbm + ' cbm' : ''} · requested ${dmy(b.requested_at || b.created_at)}${b.revised_at ? ` · <span style="color:${C.wine}">revised ${dmy(b.revised_at)}</span>` : ''}</div></div></div>
      ${ask}${costSec}${priceSec}${conf}${hist}</div>`;
  }

  function render() {
    const host = st.host; if (!host) return;
    host.innerHTML = `<div class="bkr">${queueHtml()}${deskHtml()}</div>`; wire(host);
  }
  function wire(host) {
    host.querySelectorAll('[data-sel]').forEach(r => r.onclick = () => select(r.getAttribute('data-sel')));
    const b = st.b; if (!b || b.error) return; const c = _clientOf[b.id]; const floor = floorOf(b);
    const msg = (sel, text, cls) => { const m = host.querySelector(sel); if (m) { m.textContent = text; m.className = 'bkr-msg ' + (cls || ''); } };
    const costF = host.querySelector('form[data-cost]'); if (costF) {
      costF.onsubmit = async (e) => { e.preventDefault(); const fd = Object.fromEntries(new FormData(costF).entries()); const legs = LEGS.map(([k]) => ({ key: k, amount: fd['leg_' + k + '_amount'] === '' ? null : Number(fd['leg_' + k + '_amount']), days: fd['leg_' + k + '_days'] ? Number(fd['leg_' + k + '_days']) : null })).filter(l => l.amount != null); const body = legs.length ? { legs } : { cost_amount: fd.cost_amount }; if (!legs.length && !fd.cost_amount) return msg('[data-cost-msg]', 'Enter the legs or a total.', 'err');
        msg('[data-cost-msg]', 'saving…'); try { await req('/bookings/' + b.id + '/cost', { method: 'POST', body: JSON.stringify(body) }, c); await load(host, true); } catch (err) { msg('[data-cost-msg]', err.message, 'err'); } };
      const rs = costF.querySelector('[data-resend]'); if (rs) rs.onclick = async () => { msg('[data-cost-msg]', 'sending…'); try { const r = await req('/bookings/' + b.id + '/cost-request', { method: 'POST', body: '{}' }, c); const p = r.notify && r.notify.partner; msg('[data-cost-msg]', p && p.skipped ? 'Not sent: ' + p.reason + ' — set the partner address in Finance → Clients.' : 'Cost request sent to the partner.', p && p.skipped ? 'err' : 'ok'); } catch (err) { msg('[data-cost-msg]', err.message, 'err'); } };
    }
    const priceF = host.querySelector('form[data-price]'); if (priceF) {
      const g = (k) => Number(priceF.querySelector(`[name="${k}"]`).value) || 0; const live = () => { const total = g('freight') + g('duty') + g('other'); const m = marginOf(b.cost_amount, total); host.querySelector('[data-total]').textContent = money(total); const mb = host.querySelector('[data-margin]'); mb.textContent = m == null ? '—' : m + '%'; const box = host.querySelector('[data-mbox]'); box.className = m == null ? '' : m < floor ? 'low' : 'ok'; };
      priceF.querySelectorAll('input').forEach(i => i.addEventListener('input', live)); live();
      const fill = priceF.querySelector('[data-fill]'); if (fill) fill.onclick = () => { if (b.cost_amount == null) return; const legs = (b.cost_legs_list || []).filter(l => l.amount > 0); const fc = legs.filter(l => ['carriage', 'origin'].includes(l.key)).reduce((a, l) => a + l.amount, 0), all = legs.reduce((a, l) => a + l.amount, 0); const share = all > 0 ? fc / all : 0.7; const sug = Math.ceil(b.cost_amount / (1 - floor / 100) / 10) * 10; const duty = g('duty'); const freight = Math.round(sug * share); priceF.querySelector('[name="freight"]').value = freight; priceF.querySelector('[name="other"]').value = sug - freight; priceF.querySelector('[name="duty"]').value = duty; live(); };
      priceF.onsubmit = async (e) => { e.preventDefault(); const total = g('freight') + g('duty') + g('other'); if (!total) return msg('[data-price-msg]', 'Enter the three lines.', 'err'); const m = marginOf(b.cost_amount, total); if (m != null && m < floor && !confirm(`Margin ${m}% is below the ${floor}% floor. Set it anyway?`)) return;
        msg('[data-price-msg]', 'saving…'); try { await req('/bookings/' + b.id + '/quote', { method: 'POST', body: JSON.stringify({ price_amount: total, price_note: b.price_note || 'all-in, door to door', price_freight: g('freight'), price_duty: g('duty'), price_other: g('other') }) }, c); await load(host, true); } catch (err) { msg('[data-price-msg]', err.message, 'err'); } };
      const rel = priceF.querySelector('[data-release]'); if (rel) rel.onclick = async () => { if (!confirm(`Release ${money(b.price_amount)} to the client for ${b.ref}? They will be e-mailed to accept.`)) return; msg('[data-price-msg]', 'releasing…'); try { const r = await req('/bookings/' + b.id + '/release', { method: 'POST', body: '{}' }, c); if (r.notify && r.notify.skipped) alert('Released, but the client was not e-mailed: ' + r.notify.reason + '. Set client recipients in Finance → Clients.'); await load(host, true); } catch (err) { msg('[data-price-msg]', err.message, 'err'); } };
    }
    const go = (hash) => { if (c && window.pinpointClient && c !== window.pinpointClient && typeof window.pinpointSwitchClient === 'function') return window.pinpointSwitchClient(c, hash); const close = el('aqi-close'); if (close) close.click(); if (typeof window.show === 'function') window.show(hash); };
    host.querySelectorAll('[data-open]').forEach(x => x.onclick = () => go('#bookings/' + b.id));
    const ops = host.querySelector('[data-ops]'); if (ops) ops.onclick = () => { const close = el('aqi-close'); if (close) close.click(); if (window._ops) window._ops.open(b.id); else go('#map'); };
  }
  window._bkReview = { load, select, state: st };
})();
