/* ── VelOzity Pinpoint — Products for bookings clients (the shelf) ──
   One card per product across everything live: photo, SKU, what is booked, on the water, landing this
   week, landed in the last 30 days — the card's edge in the dashboard's five colours by the worst
   booking the product is on. Click a card for its bookings and catalogue details. Category blocks on
   top (same treemap as the dashboard), chips, supplier filter, search. Catalogue uploads open the same
   panel as on Bookings.

   Owns #products when the client has capability bookings; ICONIC's Products page stays untouched.
   Data: GET /bookings/products/overview. Test hook: window._shelf { state, open, render, setFilter }. */
;(function () {
  'use strict';
  if (window.__PP_SHELF__) return; window.__PP_SHELF__ = true;
  const el = (id) => document.getElementById(id);
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const nf = (n) => n == null ? '—' : Number(n).toLocaleString();
  const dmy = (s) => { if (!s) return '—'; const d = new Date(String(s).slice(0, 10) + 'T00:00:00Z'); return isNaN(d) ? String(s) : d.toLocaleDateString('en-AU', { day: 'numeric', month: 'short', timeZone: 'UTC' }); };
  const apiBase = () => (document.querySelector('meta[name="api-base"]')?.content || window.apiBase || '').replace(/\/+$/, '');
  async function tok() { if (window.Clerk?.session) { try { return await window.Clerk.session.getToken(); } catch (e) {} } return null; }
  async function req(path, opts) {
    const t = await tok(), o = opts || {}; const headers = { 'Content-Type': 'application/json', ...(o.headers || {}) };
    if (t) headers.Authorization = 'Bearer ' + t; if (window.pinpointClient) headers['x-pinpoint-client'] = window.pinpointClient;
    const r = await fetch(apiBase() + path, { ...o, headers }); let j = null; try { j = await r.json(); } catch (_) {}
    if (!r.ok) { const e = new Error((j && (j.message || j.error)) || ('HTTP ' + r.status)); e.status = r.status; throw e; }
    return j;
  }
  const C = { ink: '#1C1C1E', mute: '#6E6E73', dim: '#8E8E93', line: 'rgba(0,0,0,.08)', wine: '#990033', lime: '#C8F902', amber: '#F5BD25', red: '#E24B4A' };
  const SC = { not_accepted: { col: '#9A9AA2', soft: '#fff', text: '#4A4A4F', label: 'awaiting acceptance', dash: true }, booked: { col: '#C7C7CC', soft: '#fff', text: '#1C1C1E', label: 'booked' }, on_time: { col: '#C8F902', soft: '#F3FFC2', text: '#3E6B12', label: 'on time' }, at_risk: { col: '#F5BD25', soft: '#FFF3CF', text: '#7A5A00', label: 'at risk · awaiting' }, late: { col: '#E24B4A', soft: '#FBE1E0', text: '#C0392B', label: 'late' }, delivered: { col: '#C8F902', soft: '#F3FFC2', text: '#3E6B12', label: 'delivered' } };
  const st = { data: null, err: null, chip: 'live', category: '', supplier: '', q: '', open: null, isOpen: false, timer: null };
  const S = window._shelf = { state: st };
  const hasCap = () => Array.isArray(window.pinpointCaps) && window.pinpointCaps.includes('bookings');
  const glyph = (t) => (window._bookings && window._bookings.glyph) ? window._bookings.glyph(t) : '';

  function styles() {
    if (el('sh-css')) return; const s = document.createElement('style'); s.id = 'sh-css';
    s.textContent = `
      #page-shelf{padding:0;} .sh{color:${C.ink};padding:4px 0 32px;display:flex;flex-direction:column;gap:14px;} .sh *{box-sizing:border-box;}
      .sh-eyebrow{font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:${C.mute};font-weight:600;} .sh-h1{font-size:26px;font-weight:600;letter-spacing:-.02em;line-height:1.15;margin:4px 0 0;} .sh-h1 em{font-style:normal;color:${C.wine};}
      .sh-head{display:flex;align-items:flex-end;justify-content:space-between;gap:16px;flex-wrap:wrap;}
      .t{transition:transform .18s ease,box-shadow .18s ease;} .t:hover{transform:translateY(-3px);box-shadow:0 12px 28px rgba(0,0,0,.09);}
      .sh-tiles{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:12px;} .sh-tile{background:#fff;border:0.5px solid ${C.line};border-radius:12px;padding:12px 16px;text-align:left;font:inherit;color:${C.ink};cursor:pointer;} .sh-tile .k{font-size:9px;letter-spacing:.08em;text-transform:uppercase;color:${C.dim};font-weight:600;} .sh-tile .v{font-size:20px;font-weight:700;margin-top:2px;line-height:1.1;} .sh-tile .s{font-size:10.5px;color:${C.mute};margin-top:2px;}
      .sh-card{background:#fff;border:0.5px solid ${C.line};border-radius:14px;padding:14px 18px;}
      .sh-cats{display:grid;gap:8px;height:96px;} .sh-cat{position:relative;display:block;border-radius:12px;overflow:hidden;background:#EBEBED;text-decoration:none;color:${C.ink};cursor:pointer;border:none;font:inherit;text-align:left;padding:0;} .sh-cat.on{outline:2px solid ${C.ink};outline-offset:-2px;} .sh-cat .fill{position:absolute;top:0;bottom:0;} .sh-cat .in{position:relative;padding:10px 12px;} .sh-cat .nm{font-size:12px;font-weight:600;} .sh-cat .u{font-size:22px;font-weight:700;letter-spacing:-.02em;line-height:1.1;} .sh-cat .s{font-size:10px;color:#4A4A4F;margin-top:3px;}
      .sh-bar{display:flex;gap:10px;align-items:center;flex-wrap:wrap;margin-bottom:12px;} .sh-chips{display:flex;gap:5px;flex-wrap:wrap;} .sh-chips button{font:inherit;font-size:11px;border:0.5px solid rgba(0,0,0,.14);background:#fff;border-radius:999px;padding:4px 11px;cursor:pointer;} .sh-chips button.on{background:${C.ink};color:#fff;border-color:${C.ink};}
      .sh-bar select,.sh-bar input{font:inherit;font-size:12px;border:0.5px solid rgba(0,0,0,.18);border-radius:999px;padding:5px 10px;background:#fff;} .sh-bar input{width:220px;}
      .sh-grid{display:grid;grid-template-columns:repeat(auto-fill,minmax(210px,1fr));gap:12px;}
      .sh-p{background:#fff;border:0.5px solid ${C.line};border-left:4px solid #C7C7CC;border-radius:12px;padding:0;overflow:hidden;cursor:pointer;text-align:left;font:inherit;color:${C.ink};display:flex;flex-direction:column;} .sh-p.dash{border-left-style:dashed;} .sh-p .ph{height:120px;background:#F2F2F4;display:flex;align-items:center;justify-content:center;overflow:hidden;} .sh-p .ph img{width:100%;height:100%;object-fit:cover;} .sh-p .ph svg{width:34px;height:34px;stroke:#B0B0B6;fill:none;stroke-width:1.5;stroke-linecap:round;stroke-linejoin:round;}
      .sh-p .bd{padding:10px 12px 12px;display:flex;flex-direction:column;gap:6px;flex:1;} .sh-p .nm{font-size:13px;font-weight:600;line-height:1.25;} .sh-p .sku{font-size:10.5px;color:${C.dim};} .sh-p .nums{display:grid;grid-template-columns:repeat(3,1fr);gap:4px;margin-top:auto;padding-top:6px;border-top:0.5px dashed rgba(0,0,0,.12);} .sh-p .nums b{display:block;font-size:14px;font-weight:700;line-height:1.1;} .sh-p .nums small{font-size:9px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600;} .sh-p .st{font-size:10.5px;font-weight:600;} .sh-p .sup{font-size:10.5px;color:${C.mute};white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
      .sh-empty{text-align:center;color:${C.mute};padding:30px 20px;font-size:12.5px;}
      .sh-ov{position:fixed;inset:0;background:rgba(28,28,30,.45);z-index:9000;display:flex;justify-content:flex-end;} .sh-dr{width:min(560px,100%);height:100%;background:#fff;overflow:auto;padding:22px 24px;box-shadow:-12px 0 40px rgba(0,0,0,.2);animation:sh-in .22s ease;} @keyframes sh-in{from{transform:translateX(30px);opacity:0}to{transform:none;opacity:1}}
      .sh-dr h2{font-size:20px;font-weight:600;letter-spacing:-.02em;margin:6px 0 2px;} .sh-dr .ph{height:200px;border-radius:12px;background:#F2F2F4;overflow:hidden;display:flex;align-items:center;justify-content:center;margin:12px 0;} .sh-dr .ph img{width:100%;height:100%;object-fit:cover;} .sh-dr .ph svg{width:48px;height:48px;stroke:#B0B0B6;fill:none;stroke-width:1.5;}
      .sh-dr .kv{display:grid;grid-template-columns:repeat(3,1fr);gap:8px;margin:10px 0;} .sh-dr .kv div{background:#FAFAF8;border-radius:10px;padding:8px 10px;} .sh-dr .kv small{display:block;font-size:9px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600;} .sh-dr .kv b{font-size:14px;}
      .sh-dr .sec{font-size:10px;letter-spacing:.08em;text-transform:uppercase;color:${C.dim};font-weight:600;margin:16px 0 6px;}
      .sh-bk{display:grid;grid-template-columns:12px 1fr auto;gap:10px;align-items:center;padding:9px 6px;border-bottom:0.5px solid rgba(0,0,0,.06);font-size:12px;border-radius:8px;cursor:pointer;} .sh-bk:hover{background:#FAFAF8;} .sh-bk .dot{width:10px;height:10px;border-radius:50%;border:1.5px solid ${C.ink};} .sh-bk b{font-weight:600;} .sh-bk small{display:block;color:${C.mute};font-size:11px;} .sh-bk .r{text-align:right;font-weight:600;} .sh-bk .r small{color:${C.dim};}
      .sh-btn{font:inherit;font-size:11.5px;font-weight:600;border-radius:999px;padding:6px 12px;cursor:pointer;border:0.5px solid ${C.ink};background:#fff;color:${C.ink};} .sh-btn.wine{background:${C.wine};border-color:${C.wine};color:#fff;} .sh-btn.ghost{border-color:rgba(0,0,0,.18);color:${C.mute};}
      @media(max-width:1100px){.sh-tiles{grid-template-columns:repeat(2,1fr);} .sh-cats{height:auto;grid-template-columns:repeat(2,1fr)!important;}}
    `; document.head.appendChild(s);
  }

  // ── route: #products for a bookings client ──
  const PAGES = ['page-dashboard', 'page-intake', 'page-exec', 'page-receiving', 'page-reports', 'page-map', 'page-finance', 'page-d2d', 'page-elevate', 'page-uid-labels', 'page-flow', 'page-performance', 'page-simulator', 'page-products', 'page-bookings', 'page-home', 'page-pickups'];
  function section() { let s = el('page-shelf'); if (!s) { s = document.createElement('section'); s.id = 'page-shelf'; s.className = 'hidden'; s.style.display = 'none'; const main = document.querySelector('main.vo-wrap') || document.querySelector('main') || document.body; main.appendChild(s); } return s; }
  function wrapRouter() {
    if (window.__shRouted) return; window.__shRouted = true; const orig = window.show;
    window.show = function (hash) {
      let h = String(hash || location.hash || '').trim(); if (h.startsWith('#/')) h = '#' + h.slice(2);
      const m = h.match(/^#products(?:\/(.*))?$/);
      if (m && hasCap()) {
        PAGES.forEach(id => { const p = el(id); if (p) { p.classList.add('hidden'); p.style.display = 'none'; } }); if (typeof window.hideReceivingPage === 'function') { try { window.hideReceivingPage(); } catch (_) {} }
        if (window._products && window._products.state) window._products.state.isOpen = false;
        if (location.hash !== '#products') history.replaceState(null, '', '#products');
        const s = section(); s.classList.remove('hidden'); s.style.display = 'block'; document.querySelectorAll('.pn-nav-item').forEach(x => x.classList.remove('active')); const n = el('nav-products'); if (n) n.classList.add('active');
        if (m[1]) { const cm = m[1].match(/^cat:(.+)$/); if (cm) { st.category = decodeURIComponent(cm[1]); st.chip = 'live'; } }
        st.isOpen = true; open().catch(e => console.error('[shelf] open failed', e)); return;
      }
      st.isOpen = false; const s = el('page-shelf'); if (s) { s.classList.add('hidden'); s.style.display = 'none'; } closeDrawer(); clearTimeout(st.timer);
      if (typeof orig === 'function') return orig.apply(this, arguments);
    };
  }
  async function open() {
    styles(); section(); st.err = null; if (!st.data) render();
    try { st.data = await req('/bookings/products/overview'); } catch (e) { st.err = e; }
    render(); clearTimeout(st.timer); if (st.isOpen) st.timer = setTimeout(() => { if (st.isOpen) open(); }, 90000);
  }

  // ── render ──
  function catsHtml(d) {
    const cats = (d.categories || []).filter(c => c.units > 0); if (!cats.length) return '';
    const total = cats.reduce((a, c) => a + c.units, 0); const cols = cats.map(c => `minmax(0,${Math.max(1, Math.round(c.units / total * 100))}fr)`).join(' ');
    return `<div class="sh-cats" style="grid-template-columns:${cols}">${cats.map(c => { const bs = c.by_state || {}; let x = 0; const fills = ['on_time', 'at_risk', 'late', 'booked', 'not_accepted'].map(k => { const u = bs[k] || 0; if (!u) return ''; const w = u / c.units * 100; const h = `<i class="fill" style="left:${x}%;width:${w}%;background:${k === 'booked' ? 'repeating-linear-gradient(135deg,#E3E3E6 0 2px,#EBEBED 2px 4px)' : k === 'not_accepted' ? '#fff' : SC[k].soft}"></i>`; x += w; return h; }).join('');
      const W = SC[c.worst] || SC.booked; const sub = c.worst === 'late' ? `${nf(bs.late)} late` : c.worst === 'at_risk' ? `${nf(bs.at_risk)} at risk` : c.worst === 'not_accepted' ? `${nf(bs.not_accepted)} awaiting acceptance` : bs.on_time ? `${nf(bs.on_time)} on the way` : 'booked';
      return `<button class="sh-cat t ${st.category === c.key ? 'on' : ''}" data-cat="${esc(c.key)}" style="box-shadow:${c.worst === 'late' ? `inset 0 0 0 0.5px rgba(226,75,74,.5), inset 0 3px 0 ${C.red}` : c.worst === 'at_risk' ? `inset 0 0 0 0.5px rgba(245,189,37,.6), inset 0 3px 0 ${C.amber}` : 'none'};${c.worst === 'not_accepted' ? 'background:#fff;border:1px dashed #C7C7CC' : ''}">${fills}<div class="in"><div class="nm">${esc(c.label)}</div><div class="u">${nf(c.units)}</div><div class="s" style="color:${W.text}">${esc(sub)} · ${c.products} product${c.products === 1 ? '' : 's'}</div></div></button>`; }).join('')}</div>`;
  }
  function cardHtml(p) {
    const W = p.worst ? SC[p.worst] : null; const status = !p.live ? (p.landed_30d ? `<span class="st" style="color:${SC.delivered.text}">landed ${nf(p.landed_30d)} in the last 30 days</span>` : `<span class="st" style="color:${C.dim}">in the catalogue · nothing booked</span>`)
      : p.late ? `<span class="st" style="color:${W.text}">${nf(p.late)} late</span>` : p.worst === 'at_risk' ? `<span class="st" style="color:${W.text}">at risk · awaiting update</span>` : p.in_transit ? `<span class="st" style="color:${SC.on_time.text}">${nf(p.in_transit)} on the water${p.landing_week ? ` · ${nf(p.landing_week)} landing this week` : ''}</span>` : p.worst === 'not_accepted' && !p.booked ? `<span class="st" style="color:${W.text}">awaiting acceptance</span>` : `<span class="st" style="color:${p.worst === 'on_time' ? SC.on_time.text : C.mute}">${p.worst === 'on_time' ? 'on time' : 'booked'} · ${p.bookings.filter(b => b.state !== 'delivered')[0] ? esc(p.bookings.filter(b => b.state !== 'delivered')[0].stage) : ''}</span>`;
    return `<button class="sh-p t ${p.worst === 'not_accepted' ? 'dash' : ''}" data-open="${esc(p.key)}" style="border-left-color:${W ? W.col : '#E3E3E6'}"><div class="ph">${p.photo_url ? `<img src="${esc(p.photo_url)}" alt="" loading="lazy">` : glyph(p.product_type)}</div>
      <div class="bd"><div><div class="nm">${esc(p.description || p.sku_code || 'Product')}</div><div class="sku">${esc([p.sku_code, p.type_label].filter(Boolean).join(' · '))}</div></div>${status}<div class="sup">${esc(p.suppliers.join(' · ') || '')}</div>
      <div class="nums"><div><b>${nf(p.booked + p.requested)}</b><small>booked</small></div><div><b>${nf(p.in_transit)}</b><small>on water</small></div><div><b>${nf(p.landed_30d)}</b><small>landed 30d</small></div></div></div></button>`;
  }
  function render() {
    const s = section(); styles(); const d = st.data;
    const head = `<div class="sh-head"><div><div class="sh-eyebrow">Products · ${esc(window.pinpointClient || '')}</div><h1 class="sh-h1">What is coming, <em>product by product</em></h1></div><div style="display:flex;gap:8px"><button class="sh-btn ghost" data-act="catalogue">Catalogue · upload</button><button class="sh-btn wine" style="padding:8px 16px;font-size:12.5px" data-act="new">+ New booking</button></div></div>`;
    let body = '';
    if (st.err) body = `<div class="sh-empty">${esc(st.err.status === 404 ? 'Bookings are not switched on for this client.' : st.err.message || 'Could not load')}</div>`;
    else if (!d) body = `<div class="sh-empty">Loading…</div>`;
    else {
      const T = d.tiles;
      const tiles = `<div class="sh-tiles">
        <button class="sh-tile t" data-chip="live"><div class="k">Products live</div><div class="v">${T.products}</div><div class="s">${nf(T.units_booked)} units booked${T.units_requested ? ` · ${nf(T.units_requested)} awaiting acceptance` : ''}</div></button>
        <button class="sh-tile t" data-chip="water"><div class="k">On the water</div><div class="v">${nf(T.in_transit)}</div><div class="s">units sailed or flown, not yet delivered</div></button>
        <button class="sh-tile t" data-chip="landing"><div class="k">Landing this week</div><div class="v">${nf(T.landing_week)}</div><div class="s">${T.landing_week ? 'units due by Sunday' : 'nothing due this week'}</div></button>
        <button class="sh-tile t" data-chip="late"><div class="k">Running late</div><div class="v" style="color:${T.late ? C.red : C.ink}">${nf(T.late)}</div><div class="s">${T.late ? 'units behind the need-by date' : 'nothing late'}</div></button>
        <button class="sh-tile t" data-chip="landed"><div class="k">Landed · 30 days</div><div class="v">${nf(T.landed_30d)}</div><div class="s">${T.landed_30d ? 'units delivered' : 'none yet'}</div></button></div>`;
      const q = st.q.toLowerCase();
      const rows = d.products.filter(p => st.chip === 'all' || (st.chip === 'live' && p.live > 0) || (st.chip === 'water' && p.in_transit > 0) || (st.chip === 'landing' && p.landing_week > 0) || (st.chip === 'late' && p.late > 0) || (st.chip === 'awaiting' && p.requested > 0) || (st.chip === 'landed' && p.landed_30d > 0) || (st.chip === 'catalogue' && !p.live))
        .filter(p => !st.category || p.product_type === st.category).filter(p => !st.supplier || p.suppliers.includes(st.supplier))
        .filter(p => !q || [p.sku_code, p.description, p.brand, p.hs_code, ...p.suppliers, ...p.bookings.map(b => (b.ref || '') + ' ' + (b.po_number || ''))].some(v => v && String(v).toLowerCase().includes(q)));
      const CH = [['live', 'Live'], ['water', 'On the water'], ['landing', 'Landing this week'], ['late', 'Late'], ['awaiting', 'Awaiting acceptance'], ['landed', 'Landed · 30 d'], ['catalogue', 'Catalogue only'], ['all', 'All']];
      const bar = `<div class="sh-bar"><div class="sh-chips">${CH.map(([k, l]) => `<button data-chip="${k}" class="${st.chip === k ? 'on' : ''}">${l}</button>`).join('')}</div><select data-sup><option value="">every supplier</option>${d.suppliers.map(x => `<option ${st.supplier === x ? 'selected' : ''}>${esc(x)}</option>`).join('')}</select><input data-q placeholder="find a product, SKU, PO or booking" value="${esc(st.q)}">${st.category ? `<button class="sh-btn ghost" data-cat="">× ${esc((d.categories.find(c => c.key === st.category) || {}).label || st.category)}</button>` : ''}<span style="font-size:10.5px;color:${C.dim};margin-left:auto">${rows.length} of ${d.products.length}</span></div>`;
      const grid = rows.length ? `<div class="sh-grid">${rows.map(cardHtml).join('')}</div>` : `<div class="sh-empty">${d.products.length ? 'Nothing matches.' : 'No products yet — they appear here from your bookings, or <a data-act="catalogue" style="color:' + C.wine + ';font-weight:600;cursor:pointer">upload your catalogue</a>.'}</div>`;
      body = tiles + catsHtml(d) + `<div class="sh-card">${bar}${grid}</div>`;
    }
    s.innerHTML = `<div class="sh">${head}${body}</div>`; wire(s); if (st.open) drawer();
  }
  function drawer() {
    closeDrawer(); const p = st.data && st.data.products.find(x => x.key === st.open); if (!p) return;
    const ov = document.createElement('div'); ov.className = 'sh-ov'; ov.id = 'sh-ov';
    const live = p.bookings.filter(b => b.state !== 'delivered'), done = p.bookings.filter(b => b.state === 'delivered');
    const row = (b) => { const W = SC[b.state] || SC.booked; return `<div class="sh-bk" data-go="${esc(b.id)}"><span class="dot" style="background:${W.col}${b.state === 'not_accepted' ? ';border-style:dashed' : ''}"></span><div><b>${esc(b.ref)}</b> <span style="color:${W.text};font-weight:600;font-size:11px">${esc(W.label)}</span><small>${esc(b.stage)}${b.supplier ? ' · ' + esc(b.supplier) : ''}${b.po_number ? ' · PO ' + esc(b.po_number) : ''}${b.containers.length ? ' · ' + esc(b.containers.join(', ')) : ''}</small></div><div class="r">${nf(b.units)} u<small>${b.state === 'delivered' ? '' : b.eta ? 'lands ' + dmy(b.eta) : b.need_by ? 'needed ' + dmy(b.need_by) : ''}</small></div></div>`; };
    const val = p.unit_value != null ? `${esc(p.value_currency || 'USD')} ${nf(p.unit_value)}` : '—';
    ov.innerHTML = `<div class="sh-dr"><div style="display:flex;justify-content:space-between;align-items:center"><span class="sh-eyebrow">${esc(p.type_label)}${p.brand ? ' · ' + esc(p.brand) : ''}</span><button class="sh-btn ghost" data-close>Close</button></div>
      <h2>${esc(p.description || p.sku_code || 'Product')}</h2><div style="font-size:11.5px;color:${C.dim}">${esc([p.sku_code, p.hs_code ? 'HS ' + p.hs_code : null, ...p.suppliers].filter(Boolean).join(' · '))}</div>
      <div class="ph">${p.photo_url ? `<img src="${esc(p.photo_url)}" alt="">` : glyph(p.product_type)}</div>
      <div class="kv"><div><small>Booked</small><b>${nf(p.booked + p.requested)}</b></div><div><small>On the water</small><b>${nf(p.in_transit)}</b></div><div><small>Landed · 30 d</small><b>${nf(p.landed_30d)}</b></div><div><small>Unit value</small><b style="font-size:12px">${val}</b></div><div><small>Per carton</small><b style="font-size:12px">${p.units_per_carton ? nf(p.units_per_carton) + ' u' : '—'}${p.cbm_per_carton ? ' · ' + p.cbm_per_carton + ' cbm' : ''}</b></div><div><small>HS code</small><b style="font-size:12px">${esc(p.hs_code || '—')}</b></div></div>
      ${!p.in_catalogue ? `<div style="font-size:11px;color:#7A5A00;background:#FFF3CF;border-radius:8px;padding:7px 10px">Not in the catalogue yet — <a data-act="catalogue" style="font-weight:600;cursor:pointer;color:${C.wine}">upload it</a> to carry the HS code, unit value and a photo.</div>` : ''}
      <div class="sec">Live bookings · ${live.length}</div>${live.length ? live.map(row).join('') : `<div style="font-size:12px;color:${C.mute}">None right now.</div>`}
      ${done.length ? `<div class="sec">Landed in the last 30 days · ${done.length}</div>${done.map(row).join('')}` : ''}
      <div style="margin-top:18px;display:flex;gap:8px"><button class="sh-btn wine" data-act="new">Book this product</button></div></div>`;
    document.body.appendChild(ov); ov.onclick = (e) => { if (e.target === ov) closeDrawer(true); };
    ov.querySelector('[data-close]').onclick = () => closeDrawer(true);
    ov.querySelectorAll('[data-go]').forEach(r => r.onclick = () => { closeDrawer(true); window.show('#bookings/' + r.getAttribute('data-go')); });
    ov.querySelectorAll('[data-act="new"]').forEach(b => b.onclick = () => { closeDrawer(true); window.show('#bookings/new'); });
    ov.querySelectorAll('[data-act="catalogue"]').forEach(b => b.onclick = () => { closeDrawer(true); if (window._bookings && window._bookings.catalogue) window._bookings.catalogue('products'); });
  }
  function closeDrawer(reset) { const o = el('sh-ov'); if (o) o.remove(); if (reset) st.open = null; }
  function wire(s) {
    s.querySelectorAll('[data-act="new"]').forEach(b => b.onclick = () => window.show('#bookings/new'));
    s.querySelectorAll('[data-act="catalogue"]').forEach(b => b.onclick = () => { if (window._bookings && window._bookings.catalogue) window._bookings.catalogue('products'); else window.show('#bookings'); });
    s.querySelectorAll('[data-chip]').forEach(b => b.onclick = () => { st.chip = b.getAttribute('data-chip'); render(); });
    s.querySelectorAll('[data-cat]').forEach(b => b.onclick = () => { const k = b.getAttribute('data-cat'); st.category = (st.category === k) ? '' : k; render(); });
    const sup = s.querySelector('[data-sup]'); if (sup) sup.onchange = () => { st.supplier = sup.value; render(); };
    const q = s.querySelector('[data-q]'); if (q) q.oninput = () => { st.q = q.value; const at = q.selectionStart; render(); const n = s.querySelector('[data-q]'); n.focus(); try { n.setSelectionRange(at, at); } catch (_) {} };
    s.querySelectorAll('[data-open]').forEach(b => b.onclick = () => { st.open = b.getAttribute('data-open'); drawer(); });
  }

  S.setFilter = (patch) => { if (patch && 'category' in patch) { st.category = patch.category || ''; st.chip = 'live'; } Object.assign(st, patch || {}); render(); };
  S.open = open; S.render = render;
  function boot() { styles(); wrapRouter(); if (/^#products/.test(location.hash) && hasCap()) window.show(location.hash); }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
  window.addEventListener('tenancy:ready', () => { if (/^#products/.test(location.hash) && hasCap() && !st.isOpen) window.show(location.hash); });
})();
