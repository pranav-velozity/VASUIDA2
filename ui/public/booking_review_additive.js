/* ── VelOzity Pinpoint — the pricing desk (Quote Review → Bookings) v3: options ──
   Two panes. Left, the queue: every client's bookings in pipeline order — awaiting partner cost →
   costed → priced → with the client → confirmed — one compact row each. Right, the desk for the
   selected booking: the ask; the insight strip (the partner's cost on this lane, what the client
   pays, transit quoted vs achieved, margin achieved, release→accept); the options — one row per
   partner quote with cost, transit, margin (live), price, vs-lane, a Hold box and the Recommend
   pick; the price basis per option (apportioned from the legs, editable, must sum to the price);
   Pulse's two notes (internal, admins only · the client-facing one, editable); release of every
   option not on hold; history. Confirmed bookings are read-only with the way to Operations.

   Internal only: mounted by air_quotes_internal_additive.js as the Bookings tab; the server strips
   cost from clients regardless. Reads /bookings?all=1, /bookings/:id, /bookings/:id/plan,
   /bookings/:id/insights, /bookings/ports per client. Writes /bookings/:id/cost (options), /quote
   (options), /options/:oid (hold, recommend), /notes, /release. Test hook: window._bkReview. */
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
  const LEGS = [['pickup', 'Pickup / milk run'], ['origin', 'Origin port & handling'], ['carriage', 'Main carriage'], ['destination', 'Destination clearing & port'], ['lastmile', 'Last mile']];
  const STAGE = (b) => b.status === 'confirmed' ? 'confirmed' : b.status === 'released' ? 'released' : b.status === 'quoted' ? 'priced' : b.cost_amount != null ? 'costed' : 'awaiting';
  const STAGE_LABEL = { awaiting: ['Awaiting partner cost', '#7A5A00', '#FFF3CF'], costed: ['Costed — set the price', '#1C1C1E', '#EEF0F3'], priced: ['Priced — release', '#3E6B12', '#F3FFC2'], released: ['With the client', '#990033', '#F9E6EC'], confirmed: ['Confirmed', '#3E6B12', '#F3FFC2'] };
  const isAdmin = () => /admin/.test(String(window._pnRoleKey || window.pinpointRole || ''));

  function styles() {
    if (el('bkr-css')) return; const s = document.createElement('style'); s.id = 'bkr-css';
    s.textContent = `
      .bkr{display:grid;grid-template-columns:minmax(480px,1fr) minmax(560px,1.3fr);gap:18px;align-items:start;color:${C.ink};font-size:12.5px;} @media(max-width:1180px){.bkr{grid-template-columns:1fr;}}
      .bkr h4{font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:${C.mute};margin:16px 0 6px;display:flex;align-items:center;gap:8px;} .bkr h4:first-child{margin-top:0;} .bkr h4 b{background:${C.ink};color:#fff;border-radius:999px;font-size:9.5px;padding:1px 7px;} .bkr h4 small{font-weight:500;letter-spacing:0;text-transform:none;color:${C.dim};}
      .bkr-q{background:#fff;border:0.5px solid ${C.line};border-radius:12px;overflow:hidden;} .bkr-qh,.bkr-r{display:grid;grid-template-columns:118px minmax(0,1.6fr) 92px 92px 64px 110px;gap:10px;align-items:center;padding:8px 12px;} .bkr-qh{font-size:9px;letter-spacing:.08em;text-transform:uppercase;color:${C.dim};font-weight:600;border-bottom:0.5px solid ${C.line};background:#FAFAF8;} .bkr-r{border-top:0.5px solid rgba(0,0,0,.05);cursor:pointer;} .bkr-r:hover{background:#FAFAF8;} .bkr-r.on{background:#F7F2F4;box-shadow:inset 3px 0 0 ${C.wine};}
      .bkr-r .ref{font-weight:700;} .bkr-r .ref small{display:block;font-weight:500;color:${C.dim};font-size:10.5px;} .bkr-r .d{color:${C.mute};font-size:11.5px;line-height:1.35;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;} .bkr-r .d b{color:${C.ink};font-weight:500;} .bkr-r .n{font-variant-numeric:tabular-nums;font-weight:600;} .bkr-r .n small{display:block;font-weight:500;color:${C.dim};font-size:10px;} .bkr-r .m{font-weight:700;} .bkr-r .m.low{color:${C.red};} .bkr-r .m.ok{color:#3E6B12;}
      .bkr-pill{display:inline-block;font-size:9.5px;font-weight:600;padding:2px 8px;border-radius:999px;white-space:nowrap;} .bkr-none{padding:8px 12px;color:${C.dim};font-size:11.5px;border-top:0.5px solid rgba(0,0,0,.05);}
      .bkr-desk{background:#fff;border:0.5px solid ${C.line};border-radius:14px;padding:18px 20px 22px;position:sticky;top:12px;} .bkr-desk .eyebrow{font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:${C.mute};font-weight:600;} .bkr-desk h2{font-size:20px;font-weight:600;letter-spacing:-.02em;margin:4px 0 2px;} .bkr-desk .sub{font-size:12px;color:${C.mute};}
      .bkr-sec{font-size:10px;letter-spacing:.08em;text-transform:uppercase;color:${C.dim};font-weight:600;margin:18px 0 8px;display:flex;justify-content:space-between;align-items:center;gap:10px;} .bkr-sec a,.bkr-lnk{font-size:11px;font-weight:600;color:${C.wine};text-decoration:none;cursor:pointer;letter-spacing:0;text-transform:none;}
      .bkr-t{width:100%;border-collapse:collapse;font-size:12px;} .bkr-t th{font-size:9px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};text-align:left;padding:4px 6px;border-bottom:0.5px solid ${C.line};font-weight:600;} .bkr-t td{padding:6px;border-bottom:0.5px solid rgba(0,0,0,.05);vertical-align:top;} .bkr-t .r{text-align:right;white-space:nowrap;font-variant-numeric:tabular-nums;} .bkr-t tr.tot td{font-weight:700;border-top:1px solid ${C.ink};}
      .bkr-facts{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:8px;} .bkr-facts div{background:#FAFAF8;border-radius:10px;padding:8px 10px;} .bkr-facts small{display:block;font-size:9px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600;} .bkr-facts b{font-size:12.5px;font-weight:600;}
      .bkr-verdict{font-size:11.5px;padding:7px 10px;border-radius:8px;margin-top:8px;} .bkr-verdict.ok{background:#F3FFC2;color:#3E6B12;} .bkr-verdict.bad{background:#FBE1E0;color:#C0392B;}
      .bkr-ins{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:8px;} .bkr-ins div{background:#FAFAF8;border-radius:10px;padding:8px 10px;min-width:0;} .bkr-ins small{display:block;font-size:9px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;} .bkr-ins b{font-size:15px;font-weight:700;letter-spacing:-.01em;} .bkr-ins b em{font-style:normal;font-size:10.5px;font-weight:500;color:${C.dim};} .bkr-ins span{display:block;font-size:10.5px;color:${C.mute};line-height:1.3;margin-top:2px;}
      .bkr-opt{width:100%;border-collapse:collapse;font-size:12px;} .bkr-opt th{font-size:9px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};text-align:left;padding:4px 6px;border-bottom:0.5px solid ${C.line};font-weight:600;} .bkr-opt td{padding:8px 6px;border-bottom:0.5px solid rgba(0,0,0,.06);vertical-align:middle;} .bkr-opt .r{text-align:right;white-space:nowrap;font-variant-numeric:tabular-nums;} .bkr-opt tr.rec td{background:#FBFFEA;} .bkr-opt tr.held td{opacity:.55;} .bkr-opt .lbl{font-weight:600;} .bkr-opt .lbl small{display:block;font-weight:500;color:${C.dim};font-size:10.5px;} .bkr-opt input[type=number]{box-sizing:border-box;width:64px;height:28px;border:0.5px solid rgba(0,0,0,.18);border-radius:7px;padding:0 6px;font:inherit;font-size:12px;text-align:right;font-variant-numeric:tabular-nums;} .bkr-opt input:focus{outline:none;border-color:${C.wine};} .bkr-opt .price{font-weight:700;font-size:14px;} .bkr-opt .vs.up{color:${C.red};} .bkr-opt .vs.down{color:#3E6B12;} .bkr-opt .m.low{color:${C.red};font-weight:700;}
      .bkr-basis{background:#FAFAF8;border-radius:10px;padding:8px 10px;margin:6px 0 2px;} .bkr-basis .ln{display:grid;grid-template-columns:1fr 96px;gap:8px;align-items:center;font-size:11.5px;padding:2px 0;color:${C.mute};} .bkr-basis .ln input{box-sizing:border-box;height:26px;border:0.5px solid rgba(0,0,0,.18);border-radius:6px;padding:0 6px;font:inherit;font-size:11.5px;text-align:right;width:96px;} .bkr-basis .ln.tot{font-weight:700;color:${C.ink};border-top:0.5px solid ${C.line};margin-top:4px;padding-top:4px;} .bkr-basis .bad{color:${C.red};}
      .bkr-legs{display:grid;grid-template-columns:1fr 110px 70px;gap:6px 10px;align-items:center;font-size:12px;} .bkr-legs label{color:${C.mute};} .bkr-legs input{box-sizing:border-box;height:30px;border:0.5px solid rgba(0,0,0,.18);border-radius:7px;padding:0 8px;font:inherit;font-size:12.5px;width:100%;text-align:right;font-variant-numeric:tabular-nums;} .bkr-legs input.txt{text-align:left;} .bkr-legs input:focus{outline:none;border-color:${C.wine};} .bkr-legs .h{font-size:9px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600;text-align:right;}
      .bkr-note-box{border-radius:12px;padding:12px 14px;font-size:12.5px;line-height:1.5;} .bkr-note-box.ink{background:${C.ink};color:#fff;} .bkr-note-box .k{font-size:9.5px;letter-spacing:.1em;text-transform:uppercase;font-weight:700;margin-bottom:4px;display:flex;justify-content:space-between;align-items:center;gap:8px;} .bkr-note-box.ink .k{color:${C.lime};} .bkr-note-box.paper{background:#fff;border:0.5px solid ${C.line};} .bkr-note-box.paper .k{color:${C.dim};} .bkr-note-box textarea{width:100%;box-sizing:border-box;font:inherit;font-size:12.5px;line-height:1.5;border:0.5px solid rgba(0,0,0,.18);border-radius:8px;padding:8px 10px;min-height:84px;resize:vertical;} .bkr-notes{display:grid;grid-template-columns:1fr 1fr;gap:10px;} @media(max-width:900px){.bkr-notes{grid-template-columns:1fr;}}
      .bkr-btn{font:inherit;font-size:12px;font-weight:600;border-radius:999px;padding:7px 14px;cursor:pointer;border:0.5px solid ${C.ink};background:#fff;color:${C.ink};} .bkr-btn.ink{background:${C.ink};color:#fff;} .bkr-btn.wine{background:${C.wine};border-color:${C.wine};color:#fff;} .bkr-btn.ghost{border-color:rgba(0,0,0,.18);color:${C.mute};} .bkr-btn.sm{padding:4px 10px;font-size:11px;} .bkr-btn:disabled{opacity:.45;cursor:default;}
      .bkr-acts{display:flex;gap:8px;align-items:center;flex-wrap:wrap;margin-top:12px;} .bkr-msg{font-size:11.5px;color:${C.mute};} .bkr-msg.err{color:#C0392B;} .bkr-msg.ok{color:#3E6B12;}
      .bkr-ev{font-size:11px;color:${C.mute};padding:4px 0;border-bottom:0.5px solid rgba(0,0,0,.05);display:grid;grid-template-columns:78px 1fr;gap:8px;} .bkr-ev b{color:${C.ink};font-weight:500;}
      .bkr-empty{color:${C.dim};font-size:12.5px;padding:40px 10px;text-align:center;} .bkr-note{font-size:11px;color:${C.mute};}
    `; document.head.appendChild(s);
  }

  const st = { host: null, list: [], clients: [], floors: {}, floor: 15, sel: null, b: null, plan: null, ins: null, busy: false, open: {}, addOpt: false };
  const floorOf = (b) => st.floors[b.client_id] || st.floor;
  const marginOf = (cost, price) => (cost != null && price > 0) ? Math.round((price - cost) / price * 1000) / 10 : null;

  async function load(host, keep) {
    styles(); st.host = host; if (!host) return; if (!keep) host.innerHTML = '<div class="aqi-none">Loading bookings…</div>';
    try {
      const [l, ref] = await Promise.all([req('/bookings?all=1'), req('/bookings/ports').catch(() => ({}))]);
      for (const b of (l.bookings || [])) _clientOf[b.id] = b.client_id; st.clients = l.clients || []; st.floor = (ref && ref.margin_floor_pct) || 15;
      st.floors = {}; st.rules = {}; await Promise.all(st.clients.map(async c => { try { const p = await req('/bookings/ports', null, c); st.floors[c] = p.margin_floor_pct || st.floor; st.rules[c] = p.rules || {}; } catch (_) {} }));
      if (!l.internal) { host.innerHTML = '<div class="aqi-none">Booking review is for VelOzity staff.</div>'; return; }
      st.list = (l.bookings || []).filter(b => ['requested', 'quoted', 'released', 'confirmed'].includes(b.status));
      if (!st.sel || !st.list.some(b => b.id === st.sel)) { const first = ['awaiting', 'costed', 'priced', 'released'].map(s => st.list.find(b => STAGE(b) === s)).find(Boolean) || st.list[0]; st.sel = first ? first.id : null; }
      render(); if (st.sel) await select(st.sel, true);
    } catch (e) { host.innerHTML = `<div class="aqi-none">${esc(e.message || 'Could not load')}</div>`; }
  }
  async function select(id, silent) {
    if (st.sel !== id) { st.open = {}; st.addOpt = false; }
    st.sel = id; st.b = null; st.plan = null; st.ins = null; if (!silent) render();
    const c = _clientOf[id]; try { const [r, p, i] = await Promise.all([req('/bookings/' + id, null, c), req('/bookings/' + id + '/plan', null, c).catch(() => null), req('/bookings/' + id + '/insights', null, c).catch(() => null)]); st.b = r.booking; st.b.duty_estimate = r.duty_estimate || null; st.plan = p; st.ins = i && i.insights || null; } catch (e) { st.b = { error: e.message }; }
    render();
  }

  // ── the queue ──
  function rowHtml(b) {
    const stg = STAGE(b); const [lab, col, bg] = STAGE_LABEL[stg]; const m = marginOf(b.cost_amount, b.price_amount);
    return `<div class="bkr-r ${b.id === st.sel ? 'on' : ''}" data-sel="${esc(b.id)}"><div class="ref">${esc(b.ref)}<small>${esc(b.client_id || '')} · ${b.options_n > 1 ? b.options_n + ' options' : (b.pickups_n || 0) + ' pickup' + ((b.pickups_n || 0) === 1 ? '' : 's')}</small></div>
      <div class="d"><b>${esc(b.mode)}${b.load_type ? ' · ' + esc(b.load_type) : ''}${b.equipment && b.equipment.length ? ' · ' + esc(b.equipment.map(e => e.qty + '×' + e.size_ft).join(', ')) : ''}</b> · ${esc([b.origin_port_name || b.origin_port, b.dest_port_name || b.dest_port].filter(Boolean).join(' → ') || 'ports tbc')}<br>ready ${dmy(b.goods_ready_date)}${b.need_by_date ? ' · need by ' + dmy(b.need_by_date) : ''} · ${nf(b.units)} u${b.cbm ? ' · ' + Number(b.cbm).toFixed(1) + ' cbm' : ''}${b.revised_at ? ' · <span style="color:' + C.wine + '">revised</span>' : ''}</div>
      <div class="n">${b.cost_amount != null ? nf(b.cost_amount) : '<span style="color:' + C.dim + ';font-weight:500">—</span>'}<small>cost${b.options_n > 1 ? ' · rec.' : ''}</small></div><div class="n">${b.price_amount != null ? nf(b.price_amount) : '<span style="color:' + C.dim + ';font-weight:500">—</span>'}<small>price${b.options_n > 1 ? ' · rec.' : ''}</small></div>
      <div class="m ${m == null ? '' : m < floorOf(b) ? 'low' : 'ok'}">${m == null ? '—' : m + '%'}</div><div><span class="bkr-pill" style="color:${col};background:${bg}">${esc(lab)}</span>${b.status === 'confirmed' && b.documents && b.documents.required ? `<div class="bkr-note" style="margin-top:3px">docs ${b.documents.done}/${b.documents.required}</div>` : b.released_at && stg === 'released' ? `<div class="bkr-note" style="margin-top:3px">released ${dmy(b.released_at)}</div>` : ''}</div></div>`;
  }
  function queueHtml() {
    const by = (s) => st.list.filter(b => STAGE(b) === s); const confirmed = by('confirmed').slice(0, 12);
    const sec = (key, title, rows, empty) => `<h4>${title}${rows.length ? `<b>${rows.length}</b>` : `<small>— ${empty}</small>`}</h4>${rows.length ? `<div class="bkr-q"><div class="bkr-qh"><span>Booking</span><span>Movement</span><span>Cost</span><span>Price</span><span>Margin</span><span>Status</span></div>${rows.map(rowHtml).join('')}</div>` : ''}`;
    return `<div>${sec('awaiting', 'Awaiting partner cost', by('awaiting'), 'nothing waiting on the partner')}${sec('costed', 'Costed — set the price', by('costed'), 'nothing to price')}${sec('priced', 'Priced — release to the client', by('priced'), 'nothing to release')}${sec('released', 'With the client to accept', by('released'), 'nothing with the client')}${sec('confirmed', 'Confirmed — recent', confirmed, 'nothing confirmed yet')}
      <div class="bkr-note" style="margin-top:14px">Margin floor and target per client (Finance → Clients → Rules): ${st.clients.map(c => `${esc(c)} ${st.floors[c] || st.floor}% / ${(st.rules && st.rules[c] && st.rules[c].margin_pct) || 25}%`).join(' · ')}. Mail recipients for each client are in Finance → Clients → Mail.</div></div>`;
  }

  // ── the desk ──
  const pct = (v) => v == null ? '—' : (v > 0 ? '+' : '') + v + '%';
  function insightsHtml(b) {
    const I = st.ins; if (!I) return '';
    const u = I.unit; const lane = I.lane && I.lane.cost_per_unit != null ? `USD ${nf(I.lane.cost_per_unit)} <em>/ ${esc(u)}</em>` : '—';
    const rec = (b.options || []).find(o => o.recommended); const recIns = rec && (I.options || []).find(o => o.id === rec.id);
    return `<div class="bkr-ins">
      <div><small>Lane cost, last ${I.lane ? I.lane.n : 0} quotes</small><b>${lane}</b><span>${recIns && recIns.vs_lane_pct != null ? `${esc(rec.label)} ${pct(recIns.vs_lane_pct)}` : I.lane && I.lane.n ? 'this quote vs the lane below' : 'no earlier quotes on this lane'}</span></div>
      <div><small>Transit, quoted vs achieved</small><b>${I.transit && I.transit.n ? (I.transit.avg_delta_days > 0 ? '+' : '') + I.transit.avg_delta_days + ' d' : '—'}</b><span>${I.transit && I.transit.n ? `${I.transit.within_3d_pct}% within 3 d · ${I.transit.n} movements` : 'no completed movements on this lane yet'}</span></div>
      <div><small>Client usually pays</small><b>${I.client_pays && I.client_pays.per_unit != null ? `USD ${nf(I.client_pays.per_unit)} <em>/ ${esc(u)}</em>` : I.client_pays && I.client_pays.all_clients_per_unit != null ? `USD ${nf(I.client_pays.all_clients_per_unit)} <em>/ ${esc(u)} · all</em>` : '—'}</b><span>${I.client_pays && I.client_pays.n ? `${I.client_pays.n} accepted on this lane` : I.client_pays && I.client_pays.all_n ? `${I.client_pays.all_n} accepted, all clients` : 'nothing accepted on this lane yet'}</span></div>
      <div><small>Margin achieved, 90 d</small><b>${I.margin && I.margin.achieved_90d_pct != null ? I.margin.achieved_90d_pct + '%' : '—'}</b><span>floor ${I.margin ? I.margin.floor_pct : '—'}% · target ${I.margin && I.margin.rule_pct != null ? I.margin.rule_pct + '%' : '—'}${I.margin && I.margin.n ? ` · ${I.margin.n} bookings` : ''}</span></div>
      <div><small>Released → accepted</small><b>${I.accept && I.accept.rate_pct != null ? I.accept.rate_pct + '%' : '—'}</b><span>${I.accept && I.accept.n ? `${I.accept.n} released, 180 d` : 'nothing released yet'}${I.rfq_turnaround_hours != null ? ` · RFQ ${I.rfq_turnaround_hours} h` : ''}</span></div></div>`;
  }
  function basisHtml(b, o, editable) {
    const L = o.price_lines_list || []; const ex = o.exclusions_list || []; const sum = L.reduce((a, l) => a + (Number(l.amount) || 0), 0);
    if (!L.length && !editable) return `<div class="bkr-note">No basis yet — set a price and the lines are apportioned from the legs.</div>`;
    return `<div class="bkr-basis" data-basis="${esc(o.id)}">${L.map((l, i) => `<div class="ln"><span>${esc(l.label)}</span>${editable ? `<input inputmode="decimal" value="${esc(l.amount)}" data-bl="${i}" aria-label="${esc(l.label)}">` : `<b style="text-align:right;color:${C.ink}">${nf(l.amount)}</b>`}</div>`).join('')}<div class="ln tot"><span>Price</span><b style="text-align:right" data-bsum>${nf(sum)}</b></div>${ex.length ? `<div class="bkr-note" style="margin-top:4px">Not included: ${ex.map(x => esc(x.item) + (x.estimate != null ? ` (est. USD ${nf(x.estimate)})` : '')).join('; ')}.</div>` : ''}${editable ? `<div class="bkr-acts" style="margin-top:6px"><button class="bkr-btn sm" type="button" data-bsave="${esc(o.id)}">Save lines</button><span class="bkr-note">The lines must sum to the price. Margin is spread across them; nothing here names cost or margin.</span></div>` : ''}</div>`;
  }
  function optionsHtml(b, stg, floor) {
    const O = b.options || []; const I = st.ins; const insOf = (id) => I && (I.options || []).find(x => x.id === id);
    const editable = stg !== 'confirmed' && stg !== 'released'; const target = (st.rules && st.rules[b.client_id] && st.rules[b.client_id].margin_pct) || 25;
    if (!O.length) return '';
    const rows = O.map(o => { const ins = insOf(o.id); const p = o.plan || {}; const m = o.margin_pct != null ? o.margin_pct : (o.price_amount != null ? marginOf(o.cost_amount, o.price_amount) : null); const lowM = m != null && m < floor;
      return `<tr class="${o.recommended ? 'rec' : ''} ${o.hold ? 'held' : ''}" data-opt="${esc(o.id)}">
        <td>${editable ? `<input type="checkbox" data-hold ${o.hold ? 'checked' : ''} aria-label="Hold ${esc(o.label)} back from the client">` : o.hold ? '<span class="bkr-note">held</span>' : ''}</td>
        <td class="lbl">${esc(o.label)}${o.carrier ? ` <span style="font-weight:500;color:${C.dim}">· ${esc(o.carrier)}</span>` : ''}${o.recommended ? ` <span class="bkr-pill" style="background:${C.lime};color:${C.ink}">Recommended</span>` : editable ? ` <a class="bkr-lnk" data-rec style="font-size:10.5px">recommend</a>` : ''}${o.accepted ? ` <span class="bkr-pill" style="background:#F3FFC2;color:#3E6B12">Accepted</span>` : ''}<small>${p.etd ? 'ETD ' + dmy(p.etd) : ''}${p.eta ? ' · ETA ' + dmy(p.eta) : ''}${p.lands ? ' · lands ' + dmy(p.lands) : ''}${o.cost_note ? ' · ' + esc(o.cost_note) : ''}</small></td>
        <td>${o.transit_days != null ? o.transit_days + ' d' : '—'}${p.days_before_need_by != null ? `<small style="display:block;color:${p.late ? C.red : C.dim}">${p.late ? Math.abs(p.days_before_need_by) + ' d late' : p.days_before_need_by + ' d early'}</small>` : ''}</td>
        <td class="r">${o.cost_amount != null ? nf(o.cost_amount) : '—'}${ins && ins.cost_per_unit != null ? `<small style="display:block;color:${C.dim}">${nf(ins.cost_per_unit)}/${esc(I.unit)}</small>` : ''}</td>
        <td class="r ${lowM ? 'm low' : 'm'}">${editable && o.cost_amount != null ? `<input type="number" step="0.1" min="0" max="90" value="${m != null ? m : target}" data-margin aria-label="Margin ${esc(o.label)}">%` : m != null ? m + '%' : '—'}</td>
        <td class="r price" data-price style="${o.price_amount == null ? 'color:' + C.dim + ';font-weight:500' : ''}">${o.price_amount != null ? money(o.price_amount) : editable && o.cost_amount != null ? money(Math.round(o.cost_amount / (1 - target / 100))) : '—'}</td>
        <td class="r vs ${ins && ins.vs_lane_pct > 0 ? 'up' : ins && ins.vs_lane_pct < 0 ? 'down' : ''}">${ins && ins.vs_lane_pct != null ? pct(ins.vs_lane_pct) : '—'}</td>
        <td class="r"><a class="bkr-lnk" data-toggle style="font-size:10.5px">${st.open[o.id] ? 'hide' : 'basis'}</a>${editable && O.length > 1 && !o.accepted ? ` <a class="bkr-lnk" data-rm style="font-size:10.5px;color:${C.dim}">×</a>` : ''}</td></tr>
        ${st.open[o.id] ? `<tr data-opt-basis="${esc(o.id)}"><td></td><td colspan="7">${(o.cost_legs_list || []).filter(l => l.amount != null).length ? `<div class="bkr-note" style="margin-bottom:4px">Partner legs: ${o.cost_legs_list.filter(l => l.amount != null).map(l => esc(l.label) + ' ' + nf(l.amount) + (l.days != null ? ' · ' + l.days + ' d' : '')).join(' · ')}</div>` : ''}${basisHtml(b, o, editable && o.price_amount != null)}</td></tr>` : ''}`; }).join('');
    const held = O.filter(o => o.hold).length, priced = O.filter(o => o.price_amount != null).length;
    return `<table class="bkr-opt"><thead><tr><th title="Hold back from the client">Hold</th><th>Option</th><th>Transit</th><th class="r">Cost</th><th class="r">Margin</th><th class="r">Price</th><th class="r">vs lane</th><th></th></tr></thead><tbody>${rows}</tbody></table>
      ${editable ? `<div class="bkr-acts"><button class="bkr-btn ink" type="button" data-setprice>${priced ? 'Update prices' : 'Set prices'}</button>${stg === 'priced' ? `<button class="bkr-btn wine" type="button" data-release>Release ${O.length - held === 1 ? 'to the client' : (O.length - held) + ' options to the client'}</button>` : ''}<span class="bkr-note">Price = cost ÷ (1 − margin); ${target}% is the client's target, ${floor}% the floor.${held ? ` ${held} on hold stays with VelOzity.` : ''}</span><span class="bkr-msg" data-price-msg></span></div>` : stg === 'released' ? `<div class="bkr-note" style="margin-top:8px">Released ${dmy(b.released_at)} — ${O.filter(o => o.released_at && !o.hold).length} option${O.filter(o => o.released_at && !o.hold).length === 1 ? '' : 's'} with the client to accept. A revision by the client brings it back to pricing.</div>` : ''}`;
  }
  function notesHtml(b, stg) {
    if (!(b.options || []).length) return '';
    const editable = stg !== 'confirmed'; const rec = (b.options || []).find(o => o.recommended);
    const internal = isAdmin() ? `<div class="bkr-note-box ink"><div class="k"><span>Pulse · for the pricing desk</span><span style="color:${C.dim};font-weight:500;letter-spacing:0;text-transform:none">admins only${editable ? ` · <a class="bkr-lnk" data-regen="internal" style="color:${C.lime}">again</a>` : ''}</span></div><div data-note-int>${b.pulse_note_internal ? esc(b.pulse_note_internal) : '<span style="color:#AEAEB2">Pulse writes this when the partner\'s cost arrives.</span>'}</div></div>` : '';
    const client = `<div class="bkr-note-box paper"><div class="k"><span>Pulse · note the client will see${rec ? ' · recommends ' + esc(rec.label) : ''}</span><span style="font-weight:500;letter-spacing:0;text-transform:none">${b.recommendation && b.recommendation.edited ? 'edited by VelOzity' : b.pulse_note_client ? 'by Pulse' : ''}${editable ? ` · <a class="bkr-lnk" data-regen="client">again</a>` : ''}</span></div>${editable ? `<textarea data-note-client placeholder="Pulse writes this once the options are priced. Edit it or leave it; it goes to the client with the options, in Pinpoint and in the API.">${esc(b.pulse_note_client || '')}</textarea><div class="bkr-acts" style="margin-top:6px"><button class="bkr-btn sm" type="button" data-note-save>Save note</button><span class="bkr-note">In the client's words: no cost, margin or partner. Clearing it lets Pulse write it again.</span><span class="bkr-msg" data-note-msg></span></div>` : `<div>${esc(b.pulse_note_client || '—')}</div>`}</div>`;
    return `<div class="bkr-sec">Pulse</div><div class="bkr-notes">${internal}${client}</div>`;
  }
  function addOptionHtml(b, stg) {
    if (stg === 'confirmed' || stg === 'released') return '';
    const n = (b.options || []).length;
    const form = `<form data-cost class="bkr-legs" style="margin-top:8px"><span class="h" style="text-align:left">${n ? 'Add an option' : 'No cost yet — enter the partner\'s legs, or a total'}</span><span class="h">USD</span><span class="h">days</span>
      <label>Service / routing</label><input class="txt" name="label" placeholder="${n ? 'e.g. Via Singapore' : 'e.g. Direct sailing'}" style="grid-column:2/4;text-align:left">
      ${LEGS.map(([k, l]) => `<label>${l}</label><input name="leg_${k}_amount" inputmode="decimal" placeholder="0">${k === 'carriage' ? `<input name="leg_${k}_days" inputmode="numeric" placeholder="transit">` : '<span></span>'}`).join('')}<label style="font-weight:600">or one total</label><input name="cost_amount" inputmode="decimal" placeholder="total"><input name="transit_days" inputmode="numeric" placeholder="days">
      <div style="grid-column:1/-1" class="bkr-acts"><button class="bkr-btn" type="submit">${n ? 'Add option' : 'Save cost'}</button>${n ? `<a class="bkr-lnk" data-addopt-cancel>cancel</a>` : ''}<a class="bkr-lnk" data-resend>re-send the cost request to the partner</a><span class="bkr-msg" data-cost-msg></span></div></form>`;
    return n && !st.addOpt ? `<div class="bkr-acts" style="margin-top:8px"><a class="bkr-lnk" data-addopt>+ add an option VelOzity sourced</a><a class="bkr-lnk" data-resend>re-send the cost request to the partner</a><span class="bkr-msg" data-cost-msg></span></div>` : form;
  }
  function deskHtml() {
    const b = st.b; if (!st.sel) return `<div class="bkr-desk"><div class="bkr-empty">Pick a booking on the left.</div></div>`;
    if (!b) return `<div class="bkr-desk"><div class="bkr-empty">Loading…</div></div>`; if (b.error) return `<div class="bkr-desk"><div class="bkr-empty">${esc(b.error)}</div></div>`;
    const stg = STAGE(b); const [lab, col, bg] = STAGE_LABEL[stg]; const floor = floorOf(b); const plan = st.plan && st.plan.plan; const util = st.plan && st.plan.utilisation;
    const route = `${esc(b.origin_port_name || b.origin_port || '')} → ${esc(b.dest_port_name || b.dest_port || '')}`;
    const lines = (b.lines || []).map(l => `<tr><td>${esc(l.po_number || '—')}</td><td>${esc(l.sku_code || '')}${l.sku_code ? ' · ' : ''}${esc(l.description || '')}</td><td class="r">${nf(l.units)}</td><td class="r">${l.cartons != null ? nf(l.cartons) : '—'}</td><td class="r">${l.cbm != null ? l.cbm : '—'}</td></tr>`).join('');
    const pick = (b.pickups || []).map(p => `<div>${esc(p.address && (p.address.name || p.address.company) || 'Pickup')}<span style="color:${C.dim}"> · ${esc([p.address && p.address.city, p.address && p.address.country].filter(Boolean).join(', '))} · ready ${dmy(p.ready_date)}${p.picked_up_at ? ' · collected ' + dmy(p.picked_up_at) : ''}</span></div>`).join('');
    const verdict = plan ? (plan.late ? `<div class="bkr-verdict bad">The lane misses the need-by date: lands ${esc((plan.stages || []).slice(-1)[0] && (plan.stages || []).slice(-1)[0].date)}, needed ${esc(plan.need_by)}${plan.alternative && plan.alternative.makes_it ? ` — ${esc(plan.alternative.mode)} would land ${esc(plan.alternative.delivered)}` : plan.ready_by ? ` — goods ready by ${esc(plan.ready_by)} would make it` : ''}.</div>` : `<div class="bkr-verdict ok">Lands ${esc((plan.stages || []).slice(-1)[0] && (plan.stages || []).slice(-1)[0].date)} on the ${esc(plan.transit_source || 'lane')} transit of ${esc(plan.transit_days)} d${plan.need_by ? `, needed ${esc(plan.need_by)}` : ''}${util && util.fill_pct != null ? ` · ${util.fill_pct}% of the container` : ''}.</div>`) : '';
    const ask = `<div class="bkr-sec">The ask</div><div class="bkr-facts"><div><small>Mode</small><b>${esc(b.mode)}${b.load_type ? ' · ' + esc(b.load_type) : ''}</b></div><div><small>Equipment</small><b>${esc((b.equipment || []).map(e => e.qty + '×' + e.size_ft).join(', ') || (b.mode === 'Air' ? 'air' : 'LCL'))}</b></div><div><small>Goods ready</small><b>${dmy(b.goods_ready_date)}</b></div><div><small>Need by</small><b>${dmy(b.need_by_date)}</b></div><div><small>Units</small><b>${nf(b.units)}</b></div><div><small>Cartons</small><b>${nf(b.cartons)}</b></div><div><small>CBM</small><b>${b.cbm != null ? b.cbm : '—'}</b></div><div><small>Kg</small><b>${b.weight_kg != null ? nf(b.weight_kg) : '—'}</b></div></div>
      ${verdict}<table class="bkr-t" style="margin-top:10px"><thead><tr><th>PO</th><th>Line</th><th class="r">Units</th><th class="r">Ctn</th><th class="r">CBM</th></tr></thead><tbody>${lines || '<tr><td colspan="5" style="color:#8E8E93">No lines.</td></tr>'}</tbody></table>
      <div style="font-size:12px;margin-top:8px">${pick}${b.delivery ? `<div>→ ${esc(b.delivery.name)}<span style="color:${C.dim}"> · ${esc([b.delivery.city, b.delivery.state].filter(Boolean).join(' '))}</span></div>` : ''}</div>${b.notes ? `<div class="bkr-note" style="margin-top:6px">Client note: ${esc(b.notes)}</div>` : ''}`;
    const ins = st.ins ? `<div class="bkr-sec">Pricing intelligence <small style="letter-spacing:0;text-transform:none;font-weight:500;color:${C.dim}">this lane · ${esc(b.mode)}${b.load_type ? ' ' + esc(b.load_type) : ''}</small></div>${insightsHtml(b)}` : '';
    const n = (b.options || []).length;
    const optSec = `<div class="bkr-sec">${n > 1 ? n + ' options' : n ? 'The option' : 'Partner cost'} ${b.costed_at ? `<small style="letter-spacing:0;text-transform:none;font-weight:500;color:${C.dim}">${b.partner_name ? esc(b.partner_name) + ' · ' : ''}in ${dmy(b.costed_at)}</small>` : ''}</div>${optionsHtml(b, stg, floor)}${addOptionHtml(b, stg)}`;
    const conf = stg === 'confirmed' ? `<div class="bkr-sec">Confirmed ${dmy(b.accepted_at)}</div><div class="bkr-facts" style="grid-template-columns:repeat(3,1fr)"><div><small>Margin</small><b>${marginOf(b.cost_amount, b.price_amount) == null ? '—' : marginOf(b.cost_amount, b.price_amount) + '%'}</b></div><div><small>Documents</small><b>${b.documents && b.documents.required ? `${b.documents.done} of ${b.documents.required}` : '—'}</b></div><div><small>In the plan</small><b>${esc(b.week_start || '—')}</b></div></div><div class="bkr-acts"><button class="bkr-btn" data-ops>Operations →</button><button class="bkr-btn ghost" data-open>Open the booking</button></div>` : `<div class="bkr-acts" style="margin-top:14px"><button class="bkr-btn ghost" data-open>Open the booking</button></div>`;
    const hist = `<div class="bkr-sec">History</div>${(b.events || []).slice().reverse().slice(0, 12).map(e => `<div class="bkr-ev"><span>${esc(String(e.at || '').slice(0, 10))}</span><span><b>${esc(e.detail || e.to_status)}</b> <span style="color:${C.dim}">· ${esc(e.by_role || '')}</span></span></div>`).join('')}`;
    return `<div class="bkr-desk"><div style="display:flex;justify-content:space-between;align-items:flex-start;gap:10px"><div><div class="eyebrow">${esc(b.client_id || '')} · <span class="bkr-pill" style="color:${col};background:${bg}">${esc(lab)}</span></div><h2>${esc(b.ref)} <span style="font-weight:500;color:${C.mute};font-size:15px">${route}</span></h2><div class="sub">${esc(b.mode)}${b.load_type ? ' · ' + esc(b.load_type) : ''} · ${nf(b.units)} u${b.cbm ? ' · ' + b.cbm + ' cbm' : ''} · requested ${dmy(b.requested_at || b.created_at)}${b.revised_at ? ` · <span style="color:${C.wine}">revised ${dmy(b.revised_at)}</span>` : ''}</div></div></div>
      ${ask}${ins}${optSec}${notesHtml(b, stg)}${conf}${hist}</div>`;
  }

  function render() {
    const host = st.host; if (!host) return;
    host.innerHTML = `<div class="bkr">${queueHtml()}${deskHtml()}</div>`; wire(host);
  }
  function wire(host) {
    host.querySelectorAll('[data-sel]').forEach(r => r.onclick = () => select(r.getAttribute('data-sel')));
    const b = st.b; if (!b || b.error) return; const c = _clientOf[b.id]; const floor = floorOf(b);
    const msg = (sel, text, cls) => { const m = host.querySelector(sel); if (m) { m.textContent = text; m.className = 'bkr-msg ' + (cls || ''); } };
    const reload = async () => { await load(host, true); };
    // cost: add an option / first cost
    const costF = host.querySelector('form[data-cost]'); if (costF) {
      costF.onsubmit = async (e) => { e.preventDefault(); const fd = Object.fromEntries(new FormData(costF).entries()); const legs = LEGS.map(([k]) => ({ key: k, amount: fd['leg_' + k + '_amount'] === '' ? null : Number(fd['leg_' + k + '_amount']), days: fd['leg_' + k + '_days'] ? Number(fd['leg_' + k + '_days']) : null })).filter(l => l.amount != null);
        if (!legs.length && !fd.cost_amount) return msg('[data-cost-msg]', 'Enter the legs or a total.', 'err');
        const n = (b.options || []).length; const opt = { label: fd.label || '', legs, cost_amount: fd.cost_amount || null, transit_days: fd.transit_days || null };
        const body = n ? opt : (legs.length ? { legs, label: fd.label || undefined, partner_transit_days: fd.transit_days || undefined } : { cost_amount: fd.cost_amount, partner_transit_days: fd.transit_days || undefined, label: fd.label || undefined });
        msg('[data-cost-msg]', 'saving…'); try { await req('/bookings/' + b.id + (n ? '/options' : '/cost'), { method: 'POST', body: JSON.stringify(body) }, c); st.addOpt = false; await reload(); } catch (err) { msg('[data-cost-msg]', err.message, 'err'); } };
    }
    host.querySelectorAll('[data-resend]').forEach(rs => rs.onclick = async () => { msg('[data-cost-msg]', 'sending…'); try { const r = await req('/bookings/' + b.id + '/cost-request', { method: 'POST', body: '{}' }, c); const p = r.notify && r.notify.partner; msg('[data-cost-msg]', p && p.skipped ? 'Not sent: ' + p.reason + ' — set the partner address in Finance → Clients.' : 'Cost request sent to the partner.', p && p.skipped ? 'err' : 'ok'); } catch (err) { msg('[data-cost-msg]', err.message, 'err'); } });
    const ao = host.querySelector('[data-addopt]'); if (ao) ao.onclick = () => { st.addOpt = true; render(); };
    const aoc = host.querySelector('[data-addopt-cancel]'); if (aoc) aoc.onclick = () => { st.addOpt = false; render(); };
    // options table: live margin → price, hold, recommend, basis toggle
    const T = host.querySelector('.bkr-opt'); if (T) {
      const rowOf = (id) => T.querySelector(`tr[data-opt="${id}"]`);
      T.querySelectorAll('tr[data-opt]').forEach(tr => { const id = tr.getAttribute('data-opt'); const o = (b.options || []).find(x => x.id === id); if (!o) return;
        const mi = tr.querySelector('[data-margin]'); if (mi) mi.addEventListener('input', () => { const m = Math.min(95, Math.max(0, Number(mi.value) || 0)); const price = o.cost_amount != null ? Math.round(o.cost_amount / (1 - m / 100)) : null; tr.querySelector('[data-price]').textContent = money(price); mi.parentElement.className = 'r m' + (m < floor ? ' low' : ''); });
        const h = tr.querySelector('[data-hold]'); if (h) h.onchange = async () => { try { await req('/bookings/' + b.id + '/options/' + id, { method: 'PUT', body: JSON.stringify({ hold: h.checked }) }, c); await reload(); } catch (err) { msg('[data-price-msg]', err.message, 'err'); } };
        const rc = tr.querySelector('[data-rec]'); if (rc) rc.onclick = async () => { try { await req('/bookings/' + b.id + '/options/' + id, { method: 'PUT', body: JSON.stringify({ recommended: true }) }, c); await reload(); } catch (err) { msg('[data-price-msg]', err.message, 'err'); } };
        const tg = tr.querySelector('[data-toggle]'); if (tg) tg.onclick = () => { st.open[id] = !st.open[id]; render(); };
        const rm = tr.querySelector('[data-rm]'); if (rm) rm.onclick = async () => { if (!confirm(`Remove ${o.label}?`)) return; try { await req('/bookings/' + b.id + '/options/' + id, { method: 'DELETE' }, c); await reload(); } catch (err) { msg('[data-price-msg]', err.message, 'err'); } };
      });
      host.querySelectorAll('[data-basis]').forEach(bx => { const id = bx.getAttribute('data-basis'); const o = (b.options || []).find(x => x.id === id); if (!o) return; const inputs = [...bx.querySelectorAll('[data-bl]')]; const sumEl = bx.querySelector('[data-bsum]');
        const live = () => { const s = inputs.reduce((a, i) => a + (Number(i.value) || 0), 0); sumEl.textContent = nf(Math.round(s)); sumEl.className = Math.abs(s - o.price_amount) > 0.5 ? 'bad' : ''; }; inputs.forEach(i => i.addEventListener('input', live));
        const sv = bx.querySelector('[data-bsave]'); if (sv) sv.onclick = async () => { const lines = (o.price_lines_list || []).map((l, i) => ({ ...l, amount: Number(inputs[i].value) || 0 })); const s = lines.reduce((a, l) => a + l.amount, 0); if (Math.abs(s - o.price_amount) > 0.5) return msg('[data-price-msg]', `The lines add to ${nf(Math.round(s))}, the price is ${nf(o.price_amount)}.`, 'err');
          try { await req('/bookings/' + b.id + '/quote', { method: 'POST', body: JSON.stringify({ options: [{ id, price_amount: o.price_amount, lines }] }) }, c); await reload(); } catch (err) { msg('[data-price-msg]', err.message, 'err'); } }; });
      const sp = host.querySelector('[data-setprice]'); if (sp) sp.onclick = async () => { const options = (b.options || []).filter(o => !o.accepted && o.cost_amount != null).map(o => { const tr = rowOf(o.id); const mi = tr && tr.querySelector('[data-margin]'); return { id: o.id, margin_pct: mi ? Number(mi.value) : undefined, hold: tr && tr.querySelector('[data-hold]') ? tr.querySelector('[data-hold]').checked : undefined }; });
        if (!options.length) return msg('[data-price-msg]', 'Enter a cost first — the price is built from it.', 'err');
        const low = options.filter(o => o.margin_pct != null && o.margin_pct < floor); if (low.length && !confirm(`${low.length === 1 ? 'One option is' : low.length + ' options are'} below the ${floor}% floor. Set anyway?`)) return;
        msg('[data-price-msg]', 'pricing…'); try { const r = await req('/bookings/' + b.id + '/quote', { method: 'POST', body: JSON.stringify({ options }) }, c); if (r.errors && r.errors.length) msg('[data-price-msg]', r.errors.join(' '), 'err'); await reload(); } catch (err) { msg('[data-price-msg]', err.message, 'err'); } };
      const rel = host.querySelector('[data-release]'); if (rel) rel.onclick = async () => { const go = (b.options || []).filter(o => o.price_amount != null && !o.hold); if (!confirm(`Release ${go.length === 1 ? money(go[0].price_amount) : go.length + ' options (' + go.map(o => o.label + ' ' + money(o.price_amount)).join(', ') + ')'} to the client for ${b.ref}? They will be e-mailed to accept.`)) return; msg('[data-price-msg]', 'releasing…'); try { const r = await req('/bookings/' + b.id + '/release', { method: 'POST', body: '{}' }, c); if (r.notify && r.notify.skipped) alert('Released, but the client was not e-mailed: ' + r.notify.reason + '. Set client recipients in Finance → Clients.'); await reload(); } catch (err) { msg('[data-price-msg]', err.message, 'err'); } };
    }
    // notes
    const ns = host.querySelector('[data-note-save]'); if (ns) ns.onclick = async () => { const ta = host.querySelector('[data-note-client]'); msg('[data-note-msg]', 'saving…'); try { await req('/bookings/' + b.id + '/notes', { method: 'POST', body: JSON.stringify({ client_note: ta.value }) }, c); await reload(); } catch (err) { msg('[data-note-msg]', err.message, 'err'); } };
    host.querySelectorAll('[data-regen]').forEach(a => a.onclick = async () => { const which = a.getAttribute('data-regen'); msg('[data-note-msg]', 'Pulse is writing…'); try { await req('/bookings/' + b.id + '/notes', { method: 'POST', body: JSON.stringify({ regenerate: which }) }, c); await reload(); } catch (err) { msg('[data-note-msg]', err.message, 'err'); } });
    const go = (hash) => { if (c && window.pinpointClient && c !== window.pinpointClient && typeof window.pinpointSwitchClient === 'function') return window.pinpointSwitchClient(c, hash); const close = el('aqi-close'); if (close) close.click(); if (typeof window.show === 'function') window.show(hash); };
    host.querySelectorAll('[data-open]').forEach(x => x.onclick = () => go('#bookings/' + b.id));
    const ops = host.querySelector('[data-ops]'); if (ops) ops.onclick = () => { const close = el('aqi-close'); if (close) close.click(); if (window._ops) window._ops.open(b.id); else go('#map'); };
  }
  window._bkReview = { load, select, state: st };
})();
