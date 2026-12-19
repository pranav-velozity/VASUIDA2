/* ── VelOzity Pinpoint — Operations (bookings clients and the partner) ──
   Three things, for a client with capability bookings:
     1. The menu regrouped: Operations (Pickups · Transit Movements) and Reports & Insights
        (Reports · Performance), each with a sub-tab strip on its pages; the four single items hide.
     2. Transit Movements gets a Bookings board on top: every confirmed booking as a card in the five
        colours — container / MBL or AWB, the six stages, what is still open. A card opens the
        Operations drawer: the container / AWB form (sea → Terminal49 follows departed / arrived) and
        the stage checklist with planned vs actual, each markable with a date and note.
     3. The partner (Kerry): a partner organisation logs in and works the client's pages the Pages
        card allows — Dashboard, Operations (Pickups · the board), Products, Reports & Insights —
        through /partner/ops/*. Never the Bookings page; a booking's detail opens from the board,
        price-free. Nothing with a price reaches it.
   Data: GET /bookings/ops, GET /bookings/:id/ops, POST /bookings/:id/ops/link|milestone (staff);
         the same under /partner/ops for the partner. Test hook: window._ops. */
;(function () {
  'use strict';
  if (window.__PP_OPS__) return; window.__PP_OPS__ = true;
  const el = (id) => document.getElementById(id);
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const nf = (n) => n == null ? '—' : Number(n).toLocaleString();
  const dmy = (s) => { if (!s) return '—'; const d = new Date(String(s).slice(0, 10) + 'T00:00:00Z'); return isNaN(d) ? String(s) : d.toLocaleDateString('en-AU', { day: 'numeric', month: 'short', timeZone: 'UTC' }); };
  const apiBase = () => (document.querySelector('meta[name="api-base"]')?.content || window.apiBase || '').replace(/\/+$/, '');
  async function tok() { if (window.Clerk?.session) { try { return await window.Clerk.session.getToken(); } catch (e) {} } return null; }
  const partner = () => !!window.pinpointPartnerOps;   // a partner organisation on a client with Operations switched on (tenancy sets it); any other partner is untouched
  const base = () => partner() ? '/partner/ops' : '/bookings';
  const P = { list: () => partner() ? '/partner/ops/bookings' : '/bookings/ops', view: (id) => partner() ? `/partner/ops/bookings/${id}` : `/bookings/${id}/ops`, link: (id) => partner() ? `/partner/ops/bookings/${id}/link` : `/bookings/${id}/ops/link`, milestone: (id) => partner() ? `/partner/ops/bookings/${id}/milestone` : `/bookings/${id}/ops/milestone`, delivery: (id) => partner() ? `/partner/ops/bookings/${id}/delivery` : `/bookings/${id}/delivery`, charges: (id) => partner() ? `/partner/ops/bookings/${id}/charges` : `/bookings/${id}/charges` };
  async function req(path, opts) {
    const t = await tok(), o = opts || {}; const headers = { 'Content-Type': 'application/json', ...(o.headers || {}) };
    if (t) headers.Authorization = 'Bearer ' + t; if (window.pinpointClient) headers['x-pinpoint-client'] = window.pinpointClient;
    const r = await fetch(apiBase() + path, { ...o, headers }); let j = null; try { j = await r.json(); } catch (_) {}
    if (!r.ok) { const e = new Error((j && (j.message || j.error)) || ('HTTP ' + r.status)); e.status = r.status; throw e; }
    return j;
  }
  const C = { ink: '#1C1C1E', mute: '#6E6E73', dim: '#8E8E93', line: 'rgba(0,0,0,.08)', wine: '#990033', lime: '#C8F902', amber: '#F5BD25', red: '#E24B4A' };
  const SC = { booked: { col: '#C7C7CC', soft: '#fff', text: '#1C1C1E', label: 'booked' }, on_time: { col: '#C8F902', soft: '#F3FFC2', text: '#3E6B12', label: 'on time' }, at_risk: { col: '#F5BD25', soft: '#FFF3CF', text: '#7A5A00', label: 'at risk · awaiting' }, late: { col: '#E24B4A', soft: '#FBE1E0', text: '#C0392B', label: 'late' }, delivered: { col: '#C8F902', soft: '#F3FFC2', text: '#3E6B12', label: 'delivered' } };
  const caps = () => Array.isArray(window.pinpointCaps) ? window.pinpointCaps : null;
  const grouped = () => { const c = caps(); return !!c && (c.includes('bookings') || partner()); };
  const st = { list: null, err: null, open: null, ops: null, busy: false, timer: null, chip: 'live', isMap: false, focus: null };
  const S = window._ops = { state: st };

  function styles() {
    if (el('ops-css')) return; const s = document.createElement('style'); s.id = 'ops-css';
    s.textContent = `
      .ops-tabs{display:flex;gap:4px;padding:4px;background:#F2F2F4;border-radius:999px;width:max-content;margin:4px 0 14px;position:relative;z-index:1;} .ops-tabs a{font:600 12px Inter,inherit;color:${C.mute};text-decoration:none;padding:6px 14px;border-radius:999px;cursor:pointer;} .ops-tabs a.on{background:#fff;color:${C.ink};box-shadow:0 1px 3px rgba(0,0,0,.08);}
      #ops-board{margin:0 0 18px;} .ops-mapwrap{position:relative;min-height:420px;border-radius:14px;overflow:hidden;background:#141416;margin-bottom:14px;} #ops-map{position:absolute;inset:0;height:100%!important;border-radius:14px;} .ops-mapwrap .legend{top:auto!important;bottom:12px!important;background:rgba(20,20,22,.7);padding:4px 8px;border-radius:999px;} .ops-c.focus{box-shadow:0 0 0 2px ${C.ink};} .ops-eyebrow{font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:${C.mute};font-weight:600;} .ops-h1{font-size:26px;font-weight:600;letter-spacing:-.02em;line-height:1.15;margin:4px 0 14px;} .ops-h1 em{font-style:normal;color:${C.wine};}
      .ops-bar{display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin-bottom:12px;} .ops-chips{display:flex;gap:5px;flex-wrap:wrap;} .ops-chips button{font:inherit;font-size:11px;border:0.5px solid rgba(0,0,0,.14);background:#fff;border-radius:999px;padding:4px 11px;cursor:pointer;} .ops-chips button.on{background:${C.ink};color:#fff;border-color:${C.ink};}
      .ops-sec{margin:22px 0 8px;font-size:10.5px;font-weight:700;letter-spacing:.08em;text-transform:uppercase;color:#6E6E73;display:flex;gap:8px;align-items:baseline;} .ops-sec span{font-weight:500;letter-spacing:0;text-transform:none;}
      .ops-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(330px,1fr));gap:12px;} .t{transition:transform .18s ease,box-shadow .18s ease;} .t:hover{transform:translateY(-3px);box-shadow:0 12px 28px rgba(0,0,0,.09);}
      .ops-c{background:#fff;border:0.5px solid ${C.line};border-left:4px solid #C7C7CC;border-radius:12px;padding:12px 14px;cursor:pointer;text-align:left;font:inherit;color:${C.ink};display:flex;flex-direction:column;gap:8px;} .ops-c .top{display:flex;justify-content:space-between;align-items:baseline;gap:8px;} .ops-c .ref{font-weight:700;font-size:13px;} .ops-c .pill{font-size:9.5px;font-weight:600;padding:2px 7px;border-radius:999px;white-space:nowrap;} .ops-c .route{font-size:12px;color:${C.mute};} .ops-c .route b{color:${C.ink};font-weight:600;} .ops-c .cn{font-size:11.5px;} .ops-c .cn b{font-family:ui-monospace,Menlo,monospace;font-weight:600;} .ops-c .cn .need{color:${C.wine};font-weight:600;}
      .ops-st{display:grid;grid-template-columns:repeat(6,1fr);gap:3px;} .ops-st div{font-size:8.5px;color:${C.dim};text-align:center;line-height:1.2;} .ops-st i{display:block;height:4px;border-radius:2px;background:#E5E5EA;margin-bottom:3px;} .ops-st i.on{background:${C.lime};} .ops-st i.due{background:${C.amber};} .ops-st i.late{background:${C.red};}
      .ops-c .open{font-size:10.5px;color:${C.mute};} .ops-c .open b{color:#7A5A00;font-weight:600;}
      .ops-empty{text-align:center;color:${C.mute};padding:26px 20px;font-size:12.5px;background:#fff;border:0.5px solid ${C.line};border-radius:12px;}
      .ops-ov{position:fixed;inset:0;background:rgba(28,28,30,.45);z-index:9100;display:flex;justify-content:flex-end;} .ops-dr{width:min(640px,100%);height:100%;background:#fff;overflow:auto;padding:22px 26px 40px;box-shadow:-12px 0 40px rgba(0,0,0,.2);animation:ops-in .22s ease;color:${C.ink};} @keyframes ops-in{from{transform:translateX(30px);opacity:0}to{transform:none;opacity:1}}
      .ops-dr h2{font-size:20px;font-weight:600;letter-spacing:-.02em;margin:6px 0 2px;} .ops-dr .sec{font-size:10px;letter-spacing:.08em;text-transform:uppercase;color:${C.dim};font-weight:600;margin:18px 0 8px;display:flex;justify-content:space-between;align-items:center;}
      .ops-btn{font:inherit;font-size:11.5px;font-weight:600;border-radius:999px;padding:6px 12px;cursor:pointer;border:0.5px solid ${C.ink};background:#fff;color:${C.ink};} .ops-btn.wine{background:${C.wine};border-color:${C.wine};color:#fff;} .ops-btn.ghost{border-color:rgba(0,0,0,.18);color:${C.mute};} .ops-btn:disabled{opacity:.5;cursor:default;}
      .ops-f{display:grid;grid-template-columns:1fr 1fr;gap:10px;} .ops-f label{display:block;font-size:9.5px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600;margin-bottom:3px;} .ops-f input{width:100%;box-sizing:border-box;height:34px;border:0.5px solid rgba(0,0,0,.18);border-radius:8px;padding:0 10px;font:inherit;font-size:13px;} .ops-f input:focus{outline:none;border-color:${C.wine};} .ops-f .w{grid-column:1/-1;}
      .ops-cn{background:#FAFAF8;border-radius:10px;padding:10px 12px;font-size:12px;display:flex;justify-content:space-between;gap:10px;align-items:center;margin-bottom:8px;} .ops-cn b{font-family:ui-monospace,Menlo,monospace;} .ops-cn small{display:block;color:${C.mute};font-size:10.5px;margin-top:2px;} .ops-trk{font-size:10px;font-weight:600;padding:2px 7px;border-radius:999px;background:#EEF7D9;color:#3E6B12;white-space:nowrap;} .ops-trk.off{background:#F2F2F4;color:${C.mute};} .ops-trk.bad{background:#FBE1E0;color:#C0392B;}
      .ops-stage{display:grid;grid-template-columns:22px 1fr auto auto;gap:10px;align-items:center;padding:9px 6px;border-bottom:0.5px solid rgba(0,0,0,.06);font-size:12.5px;} .ops-stage .dot{width:14px;height:14px;border-radius:50%;border:1.5px solid ${C.ink};display:flex;align-items:center;justify-content:center;} .ops-stage .dot svg{width:9px;height:9px;stroke:#1C1C1E;fill:none;stroke-width:2.5;stroke-linecap:round;stroke-linejoin:round;} .ops-stage small{display:block;color:${C.mute};font-size:10.5px;} .ops-stage .d{font-weight:600;font-variant-numeric:tabular-nums;white-space:nowrap;} .ops-stage .d small{text-align:right;} .ops-stage .act{display:flex;gap:6px;}
      .ops-pk{display:grid;grid-template-columns:1fr auto auto;gap:10px;align-items:center;padding:8px 6px;border-bottom:0.5px solid rgba(0,0,0,.06);font-size:12px;} .ops-pk small{display:block;color:${C.mute};font-size:10.5px;}
      .ops-msg{font-size:11px;color:${C.mute};margin-top:8px;} .ops-msg.err{color:#C0392B;} .ops-msg.ok{color:#3E6B12;}
      .ops-ev{font-size:11px;color:${C.mute};padding:4px 0;border-bottom:0.5px solid rgba(0,0,0,.05);} .ops-ev b{color:${C.ink};font-weight:500;}
    `; document.head.appendChild(s);
  }

  // ── 1. the menu: Operations · Reports & Insights ──
  const SINGLE = ['nav-receiving', 'nav-map', 'nav-reports', 'nav-performance'];
  const OPS_HASHES = ['#receiving', '#pickups', '#map'], INS_HASHES = ['#reports', '#performance'];
  // what the partner may open: Operations always; the rest as the client's Pages card allows. #bookings only as
  // #bookings/<id> — the bookings module sends the list itself to Operations.
  const partnerHash = (k) => { const c = caps() || []; return OPS_HASHES.includes(k) || k === '#bookings' || (k === '#home' && c.includes('dashboard')) || (k === '#products' && c.includes('bookings')) || (INS_HASHES.includes(k) && (c.includes('reports') || c.includes('dashboard'))); };
  // The groups are a hook on the menu's owner (tenancy_additive pinpointNav): run after every item's own
  // visibility is settled, before ordering. Idempotent: it creates the two group items once, shows them
  // from the client's pages, folds the single items away while grouped, and hands the active state to
  // the group whose page is open. It removes nothing — the partner allow-list is the owner's.
  function nav(I) {
    const bar = el('pn-nav-items'); if (!bar) return; const on = grouped();
    let ops = el('nav-ops'), ins = el('nav-insights');
    const show = (n, v) => { if (n && n.style.display !== (v ? '' : 'none')) n.style.display = v ? '' : 'none'; };
    if (!on) { show(ops, false); show(ins, false); return; }   // ungrouped: the singles keep the visibility the owner gave them
    const mk = (id, label, hash) => { const a = document.createElement('a'); a.className = 'pn-nav-item'; a.id = id; a.href = hash; a.textContent = label; a.onclick = (e) => { e.preventDefault(); window.show(hash); }; a.style.display = 'none'; bar.appendChild(a); return a; };
    if (!ops) ops = mk('nav-ops', 'Operations', '#receiving');
    if (!ins) ins = mk('nav-insights', 'Reports & Insights', '#reports');
    const c = caps() || []; const showOps = partner() || c.includes('bookings'); const showIns = c.includes('reports') || c.includes('dashboard');
    show(ops, showOps); show(ins, showIns);
    SINGLE.forEach(id => show(el(id), false));
    if (partner()) { const k = location.hash.split('/')[0]; if (!partnerHash(k) && !st.redirecting) { st.redirecting = true; try { window.show('#receiving'); } finally { st.redirecting = false; } } }
    const h = location.hash.split('/')[0]; const isOps = OPS_HASHES.includes(h), isIns = INS_HASHES.includes(h);
    if (isOps || isIns) { const want = isOps ? ops : ins; if (!want.classList.contains('active')) { [...bar.querySelectorAll('.pn-nav-item')].forEach(n => n.classList.remove('active')); want.classList.add('active'); } }
  }
  function tabsHtml(kind) {
    if (!grouped()) return ''; const h = location.hash.split('/')[0];
    const T = kind === 'ops' ? [['#receiving', 'Pickups'], ['#map', 'Transit Movements']] : [['#reports', 'Reports'], ['#performance', 'Performance']];
    return `<div class="ops-tabs" data-ops-tabs="${kind}">${T.map(([hash, l]) => `<a data-go="${hash}" class="${h === hash || (hash === '#receiving' && h === '#pickups') ? 'on' : ''}">${l}</a>`).join('')}</div>`;
  }
  // the strip lives beside the page section (a sibling before it), so a page re-rendering its own
  // innerHTML never wipes it; every route hides all strips and shows the one that belongs
  function placeTabs(kind, section) {
    document.querySelectorAll('[data-ops-tabs]').forEach(b => { b.style.display = 'none'; });
    if (!section) return; const html = tabsHtml(kind); if (!html) return;
    let bar = document.querySelector(`[data-ops-tabs="${kind}"]`); const w = document.createElement('div'); w.innerHTML = html; const fresh = w.firstElementChild;
    if (bar) bar.remove(); section.insertAdjacentElement('beforebegin', fresh); bar = fresh; bar.style.display = '';
    bar.querySelectorAll('[data-go]').forEach(a => a.onclick = () => window.show(a.getAttribute('data-go')));
  }
  S.tabsHtml = tabsHtml; S.nav = nav; S.placeTabs = placeTabs;

  // ── 2. the Bookings board on Transit Movements ──
  function stateOf(b) { return SC[b.state] || SC.booked; }
  function cardHtml(b, today) {
    const W = stateOf(b); const cn = b.consignments[0]; const air = b.mode === 'Air';
    const need = !cn ? `<span class="need">${air ? 'AWB needed' : 'container needed'}</span>` : !air && !cn.mbl ? `<b>${esc(cn.reference || '')}</b> · <span class="need">MBL needed</span>` : `<b>${esc(cn.reference || cn.mbl)}</b>${cn.mbl && cn.reference ? ` · ${air ? 'MAWB' : 'MBL'} ${esc(cn.mbl)}` : ''}${cn.tracking ? ` · <span style="color:${cn.tracking === 'tracking' ? '#3E6B12' : C.dim}">${cn.tracking === 'tracking' ? 'tracked' : cn.tracking === 'requested' ? 'tracking requested' : esc(cn.tracking)}</span>` : ''}`;
    const stages = `<div class="ops-st">${b.stages.map((s, i) => `<div><i class="${s.actual ? 'on' : s.overdue ? (b.state === 'late' ? 'late' : 'due') : ''}"></i>${esc(s.label)}<br>${s.actual ? dmy(s.actual) : s.planned ? '<span style="opacity:.7">' + dmy(s.planned) + '</span>' : ''}</div>`).join('')}</div>`;
    const open = b.open.length ? `<div class="open">next: <b>${esc(b.open.map(k => ({ collect: 'collect', container: 'add the container', mbl: 'add the MBL', awb: 'add the AWB', gate: air ? 'at the airport' : 'at the port', cleared: 'cleared', delivered: 'delivered' })[k] || k).join(' · '))}</b></div>` : `<div class="open">${b.state === 'delivered' ? 'delivered' : 'nothing to do right now'}</div>`;
    return `<button class="ops-c t" data-open="${esc(b.id)}" style="border-left-color:${W.col}"><div class="top"><span class="ref">${esc(b.ref)}</span><span class="pill" style="background:${W.soft};color:${W.text};border:0.5px solid ${W.col}">${esc(W.label)}${b.days_vs_need_by != null && b.state === 'late' ? ' · ' + b.days_vs_need_by + ' d' : ''}</span></div>
      <div class="route"><b>${esc(b.origin && (b.origin.name || b.origin.code) || b.suppliers[0] || '')}</b> → <b>${esc(b.dest && (b.dest.name || b.dest.code) || '')}</b> · ${esc(b.mode)}${b.load_type ? ' · ' + esc(b.load_type) : ''}${b.equipment.length ? ' · ' + esc(b.equipment.map(e => e.qty + '×' + e.size_ft).join(', ')) : ''} · ${nf(b.units)} u<br>${esc(b.suppliers.join(' · '))}${b.need_by_date ? ' · needed ' + dmy(b.need_by_date) : ''}</div>
      <div class="cn">${need}</div>${stages}${open}</button>`;
  }
  function boardHtml() {
    const d = st.list; const who = window.pinpointClient || (d && d.client) || '';
    const head = `<div class="ops-eyebrow">Operations · ${esc(who)}${partner() ? ' · partner view' : ''}</div><h1 class="ops-h1">${partner() ? 'Open bookings, <em>and what is on the move</em>' : 'Confirmed bookings, <em>on the move</em>'}</h1>`;
    if (st.err) return head + `<div class="ops-empty">${esc(st.err.message || 'Could not load')}</div>`;
    if (!d) return head + `<div class="ops-empty">Loading…</div>`;
    const CH = [['live', 'Live'], ['todo', 'Something to add'], ['water', 'On the water'], ['late', 'Late'], ['delivered', 'Delivered'], ['all', 'All']];
    const rows = d.bookings.filter(b => st.chip === 'all' || (st.chip === 'live' && b.state !== 'delivered') || (st.chip === 'todo' && b.open.length) || (st.chip === 'water' && b.stages[2].actual && !b.stages[5].actual) || (st.chip === 'late' && b.state === 'late') || (st.chip === 'delivered' && b.state === 'delivered'));
    const bar = `<div class="ops-bar"><div class="ops-chips">${CH.map(([k, l]) => `<button data-chip="${k}" class="${st.chip === k ? 'on' : ''}">${l}</button>`).join('')}</div><span style="font-size:10.5px;color:${C.dim};margin-left:auto">${rows.length} of ${d.bookings.length} · click a booking to add the container, AWB or a milestone</span></div>`;
    const map = d.bookings.length ? `<div class="ops-mapwrap t"><div id="ops-map"></div></div>` : '';
    // the partner also sees what is asked but not yet confirmed — the booking as placed, without the price — so nothing arrives unannounced
    const pend = partner() && Array.isArray(d.pending) && d.pending.length ? `<div class="ops-sec">Not yet confirmed <span>${d.pending.length} · click to see the booking as placed</span></div><div class="ops-grid">${d.pending.map(b => pendingCard(b)).join('')}</div>` : '';
    return head + map + bar + (rows.length ? `<div class="ops-grid">${rows.map(b => cardHtml(b, d.today)).join('')}</div>` : `<div class="ops-empty">${d.bookings.length ? 'Nothing matches.' : 'No confirmed bookings yet — they appear here the moment the client accepts a price.'}</div>`) + pend;
  }
  const PEND = { requested: 'asked', quoted: 'being priced', released: 'with the client' };
  function pendingCard(b) {
    return `<button class="ops-c t" data-detail="${esc(b.id)}" style="border-left-color:#C7C7CC"><div class="top"><span class="ref">${esc(b.ref)}</span><span class="pill" style="background:#fff;color:#1C1C1E;border:0.5px solid #C7C7CC">${esc(PEND[b.status] || b.status)}</span></div>
      <div class="route"><b>${esc(b.origin && (b.origin.name || b.origin.code) || b.suppliers[0] || '')}</b> → <b>${esc(b.dest && (b.dest.name || b.dest.code) || '')}</b> · ${esc(b.mode)}${b.load_type ? ' · ' + esc(b.load_type) : ''}${b.equipment.length ? ' · ' + esc(b.equipment.map(e => e.qty + '×' + e.size_ft).join(', ')) : ''}</div>
      <div class="cn">${esc(b.suppliers.join(', ') || '—')}</div><div class="open">goods ready <b>${dmy(b.goods_ready_date)}</b>${b.need_by ? ` · needed by <b>${dmy(b.need_by)}</b>` : ''} · ${nf(b.units)} units · ${b.lines} line${b.lines === 1 ? '' : 's'}</div></button>`;
  }
  // the same map as the dashboard and the booking page: every confirmed booking's journey, the focused one on top
  const ll = (a) => a && Number.isFinite(a.lat) && Number.isFinite(a.lng) && (a.lat || a.lng) ? [a.lng, a.lat] : null;
  function journeys() { return (st.list.bookings || []).map(b => ({ id: b.id, ref: b.ref, state: b.state === 'delivered' ? 'on_time' : b.state, mode: b.mode, pickups: (b.map_pickups || []).map(p => ({ name: p.name, ll: ll(p), done: !!p.picked_up_at })), delivery: b.map_delivery ? { name: b.map_delivery.name, ll: ll(b.map_delivery) } : null, origin: b.origin, dest: b.dest, progress: b.progress, last_event: b.last_event, caption: b.last_event ? `${b.last_event.label.toLowerCase()} ${dmy(b.last_event.at)}` : b.stages[0] && b.stages[0].planned ? `pickup ${dmy(b.stages[0].planned)}` : '' })); }
  async function paintMap() { const host = el('ops-map'); if (!host || !window.BookingCanvas || !st.list) return; try { await BookingCanvas.drawMany(host, journeys(), { focus: st.focus, height: (host.parentElement && host.parentElement.clientHeight) || 420, onFocus: (id) => { st.focus = id; document.querySelectorAll('#ops-board .ops-c').forEach(c => c.classList.toggle('focus', c.getAttribute('data-open') === id)); paintMap(); const card = document.querySelector(`#ops-board .ops-c[data-open="${id}"]`); if (card) card.scrollIntoView({ block: 'nearest', behavior: 'smooth' }); }, noNote: true }); } catch (e) { console.warn('[ops] map', e.message); } }
  function board() {
    const pg = el('page-map'); if (!pg) return; let host = el('ops-board');
    if (!host) { host = document.createElement('div'); host.id = 'ops-board'; }
    if (pg.firstElementChild !== host) pg.prepend(host);
    host.innerHTML = boardHtml(); wireBoard(host); if (st.list && !st.focus && st.list.bookings.length) st.focus = (st.list.bookings.find(b => b.state === 'late') || st.list.bookings.find(b => b.current > 0 && b.state !== 'delivered') || st.list.bookings[0]).id; paintMap(); if (st.focus) { const c = host.querySelector(`.ops-c[data-open="${st.focus}"]`); if (c) c.classList.add('focus'); }
    // the partner has no Transit Movements of its own — the shared board below needs the client's login
    if (partner()) [...pg.children].forEach(ch => { if (ch !== host) ch.style.display = 'none'; });
  }
  function wireBoard(host) {
    host.querySelectorAll('[data-chip]').forEach(b => b.onclick = () => { st.chip = b.getAttribute('data-chip'); board(); });
    host.querySelectorAll('[data-detail]').forEach(b => b.onclick = () => window.show('#bookings/' + b.getAttribute('data-detail')));
    host.querySelectorAll('[data-open]').forEach(b => b.onclick = () => { st.focus = b.getAttribute('data-open'); host.querySelectorAll('.ops-c').forEach(c => c.classList.toggle('focus', c === b)); paintMap(); open(st.focus); });
  }
  async function loadBoard() {
    st.err = null; try { st.list = await req(P.list()); } catch (e) { st.err = e; }
    board(); clearTimeout(st.timer); if (st.isMap) st.timer = setTimeout(() => { if (st.isMap) loadBoard(); }, 90000);
  }

  // ── the Operations drawer ──
  async function open(id) { st.open = id; st.ops = null; drawer(); try { const r = await req(P.view(id)); st.ops = r.ops; } catch (e) { st.ops = { error: e.message }; } drawer(); }
  function closeDrawer() { const o = el('ops-ov'); if (o) o.remove(); st.open = null; st.ops = null; }
  const CHECK = '<svg viewBox="0 0 24 24"><path d="M5 12l5 5L20 7"/></svg>';
  // ── delivery: the day and window the client is told; required before "delivered" for door-to-door clients ──
  function deliveryHtml(b, o) {
    const d = o.delivery || {}; const canWrite = !!o.can_write || partner() || !!o.internal || true; const delivered = (o.stages || []).some(s => s.key === 'fc_receipt' && s.actual);
    const cur = d.scheduled_date ? `<div class="ops-cn"><div><b>${dmy(d.scheduled_date)}${d.window ? ' · ' + esc(d.window) : ''}</b><small>${esc(d.address || '')}${d.note ? ' · ' + esc(d.note) : ''}</small></div><div style="font-size:11.5px;font-weight:600;color:${d.change_request ? '#B3261E' : d.confirmed_at ? '#3E6B12' : C.mute}">${d.change_request ? 'client asks to change' : d.confirmed_at ? 'client confirmed' : 'client told'}</div></div>${d.change_request ? `<div style="font-size:12px;color:#B3261E;margin:4px 0 6px;white-space:pre-wrap">“${esc(d.change_request)}”</div>` : ''}` : `<div style="font-size:12px;color:${C.mute};margin-bottom:6px">${d.required_before_delivered ? 'Not booked yet — book it before marking delivered; the client is told the day and window.' : 'Not booked yet.'}</div>`;
    const form = !delivered ? `<form class="ops-f" data-deliv><div><label>Delivery day</label><input name="date" type="date" value="${esc(d.scheduled_date || '')}" required></div><div><label>Window</label><input name="window" placeholder="10:00–12:00" value="${esc(d.window || '')}"></div><div style="grid-column:1/-1"><label>Note for the client (dock, contact, vehicle)</label><input name="note" value="${esc(d.note || '')}" placeholder="optional"></div>${d.scheduled_date ? `<div style="grid-column:1/-1"><label>Why it moved (the client reads this)</label><input name="reason" placeholder="required when the day or window changes"></div>` : ''}<div style="grid-column:1/-1;display:flex;gap:8px;align-items:center"><button class="ops-btn" type="submit">${d.scheduled_date ? 'Re-book delivery' : 'Book delivery'}</button><span class="ops-msg" data-deliv-msg></span></div></form>` : '';
    return `<div class="sec">Delivery <span style="font-weight:500;letter-spacing:0;text-transform:none">${delivered ? 'done' : 'booked with the client'}</span></div>${cur}${form}`;
  }
  // ── additional charges: the partner's cost and reason; the client's figure stays with VelOzity ──
  function chargesHtml(b, o) {
    const ch = o.charges || []; const cats = o.charge_categories || {};
    const rows = ch.length ? ch.map(c => `<div class="ops-cn"><div><b>${esc(c.label)}</b>${c.description ? `<small>${esc(c.description.slice(0, 140))}</small>` : ''}</div><div style="text-align:right;font-size:11.5px"><b>${partner() ? 'USD ' + nf(c.cost_amount) : 'USD ' + nf(c.amount) + (c.cost_amount != null ? ' <span style="color:' + C.dim + ';font-weight:500">cost ' + nf(c.cost_amount) + '</span>' : '')}</b><br><span style="color:${/client|acknowledged/.test(c.status) ? '#3E6B12' : /review|VelOzity/.test(c.status) ? '#8A6D00' : C.mute}">${esc(c.status === 'pending_review' ? 'with VelOzity' : c.status)}</span></div></div>`).join('') : `<div style="font-size:12px;color:${C.mute};margin-bottom:6px">None.</div>`;
    const form = b.status === 'confirmed' ? `<form class="ops-f" data-charge><div><label>What</label><select name="category">${Object.entries(cats).map(([k, v]) => `<option value="${esc(k)}">${esc(v)}</option>`).join('')}</select></div><div><label>Your cost (USD)</label><input name="cost_amount" type="number" step="0.01" min="0" required></div><div class="ops-remeasure" style="display:none"><label>New weight (kg)</label><input name="new_weight_kg" type="number" step="0.1" min="0"></div><div class="ops-remeasure" style="display:none"><label>New volume (cbm)</label><input name="new_cbm" type="number" step="0.01" min="0"></div><div style="grid-column:1/-1"><label>Why — paste the carrier's or shipper's advice; the client reads it</label><textarea name="description" rows="2" required style="width:100%;border:0.5px solid rgba(0,0,0,.18);border-radius:8px;padding:6px 8px;font:inherit;font-size:12.5px"></textarea></div><div style="grid-column:1/-1;display:flex;gap:8px;align-items:center"><button class="ops-btn" type="submit">Add the charge</button><span style="font-size:11px;color:${C.mute}">${partner() ? 'VelOzity passes it to the client.' : 'Marked up by the client\'s rule; small recognised charges go straight to the client, others wait for review on the desk.'}</span><span class="ops-msg" data-charge-msg></span></div></form>` : '';
    return `<div class="sec">Additional charges <span style="font-weight:500;letter-spacing:0;text-transform:none">after acceptance</span></div>${rows}${form}`;
  }
  function drawer() {
    let ov = el('ops-ov'); if (!ov) { ov = document.createElement('div'); ov.className = 'ops-ov'; ov.id = 'ops-ov'; document.body.appendChild(ov); ov.onclick = (e) => { if (e.target === ov) closeDrawer(); }; }
    const o = st.ops; const canWrite = partner() || !!(st.list && st.list.internal) || !!window.pinpointIsInternal;
    if (!o) { ov.innerHTML = `<div class="ops-dr"><div style="font-size:12px;color:${C.mute}">Loading…</div></div>`; return; }
    if (o.error) { ov.innerHTML = `<div class="ops-dr"><button class="ops-btn ghost" data-close>Close</button><div class="ops-msg err" style="margin-top:14px">${esc(o.error)}</div></div>`; ov.querySelector('[data-close]').onclick = closeDrawer; return; }
    const b = o.booking; const air = b.mode === 'Air'; const cn = o.consignments[0] || null;
    const refForm = canWrite ? `<form class="ops-f" data-link><div><label>${air ? 'AWB number' : 'Container number'}</label><input name="reference" value="${esc(cn && cn.reference || '')}" placeholder="${air ? '176-12345675' : 'CMAU1234567'}" ${b.load_type === 'LCL' ? '' : 'required'}></div><div><label>${air ? 'MAWB' : 'MBL (bill of lading)'}</label><input name="mbl" value="${esc(cn && cn.mbl || '')}" placeholder="${air ? 'master air waybill' : 'MAEU123456789'}"></div><div><label>${air ? 'Airline' : 'Carrier'}</label><input name="carrier" value="${esc(cn && cn.carrier || '')}" placeholder="${air ? 'Cathay Pacific' : 'Maersk'}"></div><div><label>${air ? 'Flight' : 'Vessel · voyage'}</label><input name="vessel" value="${esc(cn && cn.vessel || '')}" placeholder="${air ? 'CX101 · 14 Jan' : 'MAERSK EDMONTON 452N'}"></div>${air ? '' : `<div><label>Carrier code (SCAC)</label><input name="scac" value="${esc(cn && cn.scac || '')}" placeholder="MAEU · optional" maxlength="4"></div><div><label>Size</label><input name="size_ft" value="${esc(cn && cn.size_ft || (b.equipment[0] && b.equipment[0].size_ft) || '')}" placeholder="40HQ"></div>`}<div class="w" style="display:flex;gap:8px;align-items:center"><button class="ops-btn wine" type="submit">${cn ? 'Update' : 'Save'}${!air && o.tracking_available ? ' and track' : ''}</button><span class="ops-msg" data-link-msg>${air ? 'Air milestones stay with people — the airline is not tracked.' : o.tracking_available ? 'With the MBL or container, Pinpoint follows the carrier: sailed and arrived come in by themselves.' : 'Tracking is not connected yet; sailed and arrived are marked here.'}</span></div></form>` : '';
    const refs = o.consignments.map(c => `<div class="ops-cn"><div><b>${esc(c.reference || '—')}</b>${c.mbl ? ` · ${air ? 'MAWB' : 'MBL'} <b>${esc(c.mbl)}</b>` : ''}<small>${esc([c.carrier, c.vessel, c.size_ft].filter(Boolean).join(' · ') || 'carrier and vessel to add')}</small></div>${air ? '' : `<span class="ops-trk ${c.tracking ? (c.tracking.state === 'tracking' ? '' : c.tracking.state === 'failed' ? 'bad' : 'off') : 'off'}">${c.tracking ? (c.tracking.state === 'tracking' ? 'tracked by the carrier' : c.tracking.state === 'requested' ? 'tracking requested' : c.tracking.state === 'failed' ? 'tracking failed' + (c.tracking.failed ? ' · ' + esc(c.tracking.failed) : '') : esc(c.tracking.state)) : 'not tracked'}</span>`}</div>`).join('');
    const SRC = { pickups: 'from the Pickups page', tracking: 'from the carrier', person: 'marked', implied: 'implied by a later stage' };
    const stages = o.stages.map(s => { const done = !!s.actual; const manual = canWrite && s.manual_key && cn; const tracked = s.source === 'tracking';
      return `<div class="ops-stage"><span class="dot" style="background:${done ? C.lime : s.overdue ? C.amber : '#fff'}">${done ? CHECK : ''}</span><div>${esc(s.label)}<small>${done ? esc(SRC[s.source] || 'recorded') + (s.by && s.source === 'person' ? ' · ' + esc(s.by) : '') + (s.note ? ' · ' + esc(s.note) : '') : s.overdue ? `planned ${dmy(s.planned)} · overdue` : s.planned ? 'planned ' + dmy(s.planned) : ''}</small></div><div class="d">${done ? dmy(s.actual) : s.planned ? `<span style="color:${C.dim};font-weight:500">${dmy(s.planned)}</span>` : ''}</div><div class="act">${s.key === 'pickup' ? (canWrite && !done ? `<button class="ops-btn ghost" data-go-pickups>Pickups</button>` : '') : manual ? (done && !tracked && s.source === 'person' ? `<button class="ops-btn ghost" data-clear="${esc(s.manual_key)}">undo</button>` : !done ? `<button class="ops-btn${s.state === 'next' ? ' wine' : ''}" data-mark="${esc(s.manual_key)}" data-label="${esc(s.label)}">mark</button>` : '') : ''}</div></div>`; }).join('');
    const picks = o.pickups.map(p => `<div class="ops-pk"><div>${esc(p.supplier)}<small>${esc(p.city || '')} · goods ready ${dmy(p.ready_date)}</small></div><div style="font-size:11.5px;color:${p.collected_at ? '#3E6B12' : C.mute};font-weight:600">${p.collected_at ? 'collected ' + dmy(p.collected_at) : 'not yet collected'}</div><div>${!p.collected_at && canWrite ? `<button class="ops-btn ghost" data-go-pickups>mark on Pickups</button>` : ''}</div></div>`).join('');
    ov.innerHTML = `<div class="ops-dr"><div style="display:flex;justify-content:space-between;align-items:center"><span class="ops-eyebrow">Operations · ${esc(b.ref)}</span><div style="display:flex;gap:6px">${!partner() ? `<button class="ops-btn ghost" data-go-booking>Open booking</button>` : `<button class="ops-btn ghost" data-go-booking>Booking details</button>`}<button class="ops-btn ghost" data-close>Close</button></div></div>
      <h2>${esc(b.origin && (b.origin.name || b.origin.code) || '')} → ${esc(b.dest && (b.dest.name || b.dest.code) || '')}</h2><div style="font-size:12px;color:${C.mute}">${esc(b.mode)}${b.load_type ? ' · ' + esc(b.load_type) : ''}${b.equipment.length ? ' · ' + esc(b.equipment.map(e => e.qty + '×' + e.size_ft).join(', ')) : ''} · ${nf(b.units)} u${b.cartons ? ' · ' + nf(b.cartons) + ' ctn' : ''}${b.need_by_date ? ' · needed ' + dmy(b.need_by_date) : ''}${o.expected_delivery ? ' · expected ' + dmy(o.expected_delivery) : ''}${b.delivery ? ' · to ' + esc(b.delivery.name) : ''}</div>
      <div class="sec">${air ? 'AWB' : 'Container & bill'}</div>${refs}${refForm}
      ${o.documents && o.documents.length ? `<div class="sec">Documents <span style="font-weight:500;letter-spacing:0;text-transform:none">${partner() ? 'yours to send' : 'from the partner'}</span></div>${o.documents.map(d => `<div class="ops-cn" data-doc="${esc(d.id)}"><div><b>${esc(d.label)}</b><small>${d.status === 'missing' ? (d.due ? `<span style="color:${d.late ? '#B3261E' : C.mute};font-weight:${d.late ? 600 : 500}">${d.late ? 'was due ' : 'due '}${esc(d.due)}</span>` : 'date to follow') : d.status === 'waived' ? `not applicable${d.waived_reason ? ' · ' + esc(d.waived_reason) : ''}` : `received${d.file_name ? ' · ' + esc(d.file_name) : ''}`}</small></div>${canWrite && d.status === 'missing' ? `<div style="display:flex;gap:6px;align-items:center;flex-wrap:wrap"><label class="ops-btn ghost" style="cursor:pointer;margin:0">Upload<input type="file" data-docup="${esc(d.id)}" accept=".pdf,.png,.jpg,.jpeg,.webp,.docx,.xlsx" style="display:none"></label>${partner() ? `<button class="ops-btn ghost" type="button" data-docna="${esc(d.id)}">Not applicable</button>` : ''}</div>` : ''}</div>`).join('')}` : ''}
      <div class="sec">Stages <span style="font-weight:500;letter-spacing:0;text-transform:none">planned · actual</span></div>${stages}
      ${deliveryHtml(b, o)}
      ${chargesHtml(b, o)}
      <div class="sec">Pickups</div>${picks}
      <div class="sec">Lines</div><div style="font-size:11.5px;color:${C.mute}">${esc(b.lines.map(l => (l.po_number ? l.po_number + ' · ' : '') + (l.description || l.sku_code) + ' · ' + nf(l.units) + ' u').join('  ·  '))}</div></div>`;
    ov.querySelector('[data-close]').onclick = closeDrawer;
    const gb = ov.querySelector('[data-go-booking]'); if (gb) gb.onclick = () => { closeDrawer(); window.show('#bookings/' + b.id); };
    ov.querySelectorAll('[data-go-pickups]').forEach(x => x.onclick = () => { closeDrawer(); window.show('#receiving'); });
    ov.querySelectorAll('[data-docup]').forEach(inp => inp.onchange = async () => { const file = inp.files && inp.files[0]; if (!file) return; const fd = new FormData(); fd.append('file', file); const path = partner() ? `/partner/ops/bookings/${b.id}/documents/${inp.getAttribute('data-docup')}/upload` : `/bookings/${b.id}/documents/${inp.getAttribute('data-docup')}/upload`;
      try { const t = await tok(); const h = {}; if (t) h.Authorization = 'Bearer ' + t; if (window.pinpointClient) h['x-pinpoint-client'] = window.pinpointClient; const r = await fetch(apiBase() + path, { method: 'POST', headers: h, body: fd }); const j = await r.json(); if (!r.ok) throw new Error(j.error || j.message || 'HTTP ' + r.status); if (j.ops) { st.ops = j.ops; drawer(); } else open(b.id); } catch (e) { alert(e.message); } });
    ov.querySelectorAll('[data-docna]').forEach(bt => bt.onclick = async () => { const reason = prompt('Why does it not apply?'); if (reason == null) return; try { const r = await req(`/partner/ops/bookings/${b.id}/documents/${bt.getAttribute('data-docna')}/na`, { method: 'POST', body: JSON.stringify({ reason }) }); st.ops = r.ops; drawer(); } catch (e) { alert(e.message); } });
    const f = ov.querySelector('[data-link]'); if (f) f.onsubmit = async (e) => { e.preventDefault(); if (st.busy) return; st.busy = true; const msg = f.querySelector('[data-link-msg]'); msg.className = 'ops-msg'; msg.textContent = 'saving…'; const body = Object.fromEntries(new FormData(f).entries()); if (cn) body.uid = cn.uid;
      try { const r = await req(P.link(b.id), { method: 'POST', body: JSON.stringify(body) }); st.ops = r.ops; drawer(); const m2 = ov.querySelector('[data-link-msg]'); if (m2) { m2.className = 'ops-msg ' + (r.tracking && !r.tracking.ok ? 'err' : 'ok'); m2.textContent = r.tracking ? (r.tracking.ok ? 'Saved. ' + (r.tracking.note || 'Tracking requested.') : 'Saved, but tracking could not start: ' + (r.tracking.message || r.tracking.error)) : 'Saved.'; } loadBoard(); }
      catch (err) { msg.className = 'ops-msg err'; msg.textContent = err.message; } finally { st.busy = false; } };
    const df = ov.querySelector('[data-deliv]'); if (df) df.onsubmit = async (e) => { e.preventDefault(); const msg = df.querySelector('[data-deliv-msg]'); const body = Object.fromEntries(new FormData(df).entries()); if (df.querySelector('[name="reason"]') && (o.delivery.scheduled_date !== body.date || (o.delivery.window || '') !== (body.window || '').replace(/\s*-\s*/, '–')) && !String(body.reason || '').trim()) { msg.className = 'ops-msg err'; msg.textContent = 'Say why it moved — the client reads it.'; return; }
      msg.className = 'ops-msg'; msg.textContent = 'booking…'; try { const r = await req(P.delivery(b.id), { method: 'POST', body: JSON.stringify(body) }); if (r.ops) st.ops = r.ops; else if (r.booking) { const v = await req(P.view(b.id)); st.ops = v.ops || v; } drawer(); const m2 = ov.querySelector('[data-deliv-msg]'); if (m2) { m2.className = 'ops-msg ok'; m2.textContent = r.unchanged ? 'no change' : 'client told'; } } catch (err) { msg.className = 'ops-msg err'; msg.textContent = err.message; } };
    const cf = ov.querySelector('[data-charge]'); if (cf) { const sel = cf.querySelector('[name="category"]'); const tog = () => cf.querySelectorAll('.ops-remeasure').forEach(x => x.style.display = sel.value === 'remeasure' ? '' : 'none'); sel.onchange = tog; tog();
      cf.onsubmit = async (e) => { e.preventDefault(); const msg = cf.querySelector('[data-charge-msg]'); const body = Object.fromEntries(new FormData(cf).entries()); msg.className = 'ops-msg'; msg.textContent = 'adding…'; try { const r = await req(P.charges(b.id), { method: 'POST', body: JSON.stringify(body) }); const v = await req(P.view(b.id)); st.ops = v.ops || v; drawer(); const m2 = ov.querySelector('[data-charge-msg]'); if (m2) { m2.className = 'ops-msg ok'; m2.textContent = r.charge && r.charge.status ? String(r.charge.status) : (r.auto ? 'sent to the client' : 'with VelOzity for review'); } } catch (err) { msg.className = 'ops-msg err'; msg.textContent = err.message; } }; }
    ov.querySelectorAll('[data-mark]').forEach(x => x.onclick = async () => { const stage = x.getAttribute('data-mark'); const date = prompt(`${x.getAttribute('data-label')} — on which day? (YYYY-MM-DD, blank = today)`, (st.list && st.list.today) || new Date().toISOString().slice(0, 10)); if (date === null) return; const note = prompt('Anything to note? — optional', ''); if (note === null) return;
      try { const r = await req(P.milestone(b.id), { method: 'POST', body: JSON.stringify({ stage, date: date.trim() || undefined, note, uid: cn && cn.uid }) }); st.ops = r.ops; drawer(); loadBoard(); } catch (err) { alert(err.message); } });
    ov.querySelectorAll('[data-clear]').forEach(x => x.onclick = async () => { if (!confirm('Put this stage back to planned?')) return; try { const r = await req(P.milestone(b.id), { method: 'POST', body: JSON.stringify({ stage: x.getAttribute('data-clear'), clear: true, uid: cn && cn.uid }) }); st.ops = r.ops; drawer(); loadBoard(); } catch (err) { alert(err.message); } });
  }
  S.open = open; S.close = closeDrawer; S.board = loadBoard;

  // ── routing: tabs on the pages, the board on Transit Movements, the partner's home ──
  function wrapRouter() {
    if (window.__opsRouted) return; window.__opsRouted = true; const orig = window.show;
    window.show = function (hash) {
      let h = String(hash || location.hash || '').trim(); if (h.startsWith('#/')) h = '#' + h.slice(2);
      if (h === '#ops' || h === '#operations') h = '#receiving'; if (h === '#insights') h = '#reports';
      if (partner() && !partnerHash(h.split('/')[0])) h = '#receiving';
      const r = typeof orig === 'function' ? orig.call(this, h) : undefined;
      st.isMap = (h === '#map'); clearTimeout(st.timer);
      setTimeout(() => { try { if (window.pinpointNav) window.pinpointNav.settle(); else nav(); const k = h.split('/')[0]; if (!OPS_HASHES.includes(k) && !INS_HASHES.includes(k)) document.querySelectorAll('[data-ops-tabs]').forEach(b => { b.style.display = 'none'; }); if (OPS_HASHES.includes(k)) placeTabs('ops', el(k === '#map' ? 'page-map' : 'page-pickups')); if (INS_HASHES.includes(k)) placeTabs('ins', el(k === '#reports' ? 'page-reports' : (el('page-insights') && el('page-insights').style.display !== 'none' ? 'page-insights' : 'page-performance'))); if (k === '#map' && grouped()) { board(); loadBoard(); } } catch (e) { console.warn('[ops]', e.message); } }, 60);
      return r;
    };
  }
  // a strip is only as visible as the page it sits before; other modules route with replaceState, so poll cheaply
  function tendStrips() { document.querySelectorAll('[data-ops-tabs]').forEach(bar => { const sec = bar.nextElementSibling; const shown = sec && sec.style.display !== 'none' && !sec.classList.contains('hidden'); const k = location.hash.split('/')[0]; const belongs = bar.getAttribute('data-ops-tabs') === 'ops' ? OPS_HASHES.includes(k) : INS_HASHES.includes(k); bar.style.display = shown && belongs ? '' : 'none'; }); }
  function boot() { styles(); wrapRouter(); if (window.pinpointNav) window.pinpointNav.onSettle(nav); else nav(); setInterval(tendStrips, 250); if (partner() && !partnerHash(location.hash.split('/')[0])) window.show('#receiving'); }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
  window.addEventListener('tenancy:ready', () => { if (window.pinpointNav) window.pinpointNav.schedule(); else nav(); if (partner() && !partnerHash(location.hash.split('/')[0])) window.show('#receiving'); const k = location.hash.split('/')[0]; if (k === '#map' && grouped()) { board(); loadBoard(); } });
})();
