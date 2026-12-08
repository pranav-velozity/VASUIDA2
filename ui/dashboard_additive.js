/* ── VelOzity Pinpoint — Dashboard v1 (door-to-door home) ──
   The home page for a client whose work is bookings rather than a weekly VAS plan (GRBA): what is
   moving right now, read from the bookings and the containers carrying them — never typed twice.
     · tiles: waiting on a price, waiting on you to accept, in transit, behind the need-by date
     · in flight: every live booking as a six-stop track (picked up → at port → sailed → arrived →
       cleared → delivered), planned vs actual, arriving when, and how that sits against need-by
     · the journey of the selected booking on the canvas, and the latest updates
     · exceptions: what is off plan or waiting on somebody, each with who moves it next
   Capability 'dashboard' (nav + landing); data from GET /bookings/dashboard, which already strips
   anything a client must not see. Replaces the pilot's door-to-door hub. */
;(function () {
  'use strict';
  if (window.__PP_DASH__) return; window.__PP_DASH__ = true;
  const el = (id) => document.getElementById(id);
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const nf = (n) => n == null ? '—' : Number(n).toLocaleString();
  const dmy = (s) => { if (!s) return '—'; const d = new Date(String(s).slice(0, 10) + 'T00:00:00Z'); return isNaN(d) ? String(s) : d.toLocaleDateString('en-AU', { day: 'numeric', month: 'short' }); };
  const apiBase = () => (document.querySelector('meta[name="api-base"]')?.content || window.apiBase || '').replace(/\/+$/, '');
  async function tok() { if (window.Clerk?.session) { try { return await window.Clerk.session.getToken(); } catch (e) {} } return null; }
  async function req(path, opts) {
    const t = await tok(), o = opts || {}; const headers = { 'Content-Type': 'application/json', ...(o.headers || {}) };
    if (t) headers.Authorization = 'Bearer ' + t; if (window.pinpointClient) headers['x-pinpoint-client'] = window.pinpointClient;
    const r = await fetch(apiBase() + path, { ...o, headers }); let j = null; try { j = await r.json(); } catch (_) {}
    if (!r.ok) { const e = new Error((j && (j.message || j.error)) || ('HTTP ' + r.status)); e.status = r.status; throw e; }
    return j;
  }
  const C = { ink: '#1C1C1E', mute: '#6E6E73', dim: '#8E8E93', faint: '#AEAEB2', line: 'rgba(0,0,0,.08)', tint: '#F5F5F7', wine: '#990033', lime: '#C8F902', amber: '#F5BD25', red: '#E24B4A', sky: '#1C4FA8' };
  const st = { data: null, sel: null, loading: false, err: null, isOpen: false, timer: null, plans: {} };
  window._dashboard = { state: st };

  function styles() {
    if (el('dh-css')) return; const s = document.createElement('style'); s.id = 'dh-css';
    s.textContent = `
      #page-home{padding:0;} .dh{color:${C.ink};padding:4px 0 28px;} .dh *{box-sizing:border-box;}
      .dh-eyebrow{font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:${C.mute};font-weight:600;} .dh-h1{font-size:24px;font-weight:700;letter-spacing:-.02em;line-height:1.15;margin:4px 0 0;} .dh-h1 em{font-style:normal;color:${C.wine};} .dh-sub{font-size:12.5px;color:${C.mute};margin-top:6px;max-width:760px;}
      .dh-head{display:flex;align-items:flex-end;justify-content:space-between;gap:16px;flex-wrap:wrap;margin-bottom:14px;}
      .dh-btn{font:inherit;font-size:11.5px;font-weight:500;background:${C.ink};color:#fff;border:none;border-radius:8px;padding:0 14px;height:32px;cursor:pointer;display:inline-flex;align-items:center;gap:6px;} .dh-btn.ghost{background:#fff;color:${C.ink};border:0.5px solid rgba(0,0,0,.18);} .dh-btn.wine{background:${C.wine};}
      .dh-tiles{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin-bottom:12px;} .dh-tile{background:#fff;border:0.5px solid ${C.line};border-radius:12px;padding:12px 14px;border-left:3px solid var(--acc,${C.ink});cursor:default;} .dh-tile .k{font-size:9.5px;letter-spacing:.08em;text-transform:uppercase;color:${C.mute};font-weight:600;} .dh-tile .v{font-size:22px;font-weight:700;letter-spacing:-.02em;margin-top:2px;font-variant-numeric:tabular-nums;} .dh-tile .s{font-size:10.5px;color:${C.dim};margin-top:2px;} .dh-tile.beat .v{color:${C.wine};animation:dh-pulse 2.4s ease-in-out infinite;transform-origin:left center;}
      @keyframes dh-pulse{0%,100%{transform:scale(1)}50%{transform:scale(1.05)}} @keyframes dh-ring{0%{transform:scale(.6);opacity:.9}100%{transform:scale(2);opacity:0}}
      .dh-grid{display:grid;grid-template-columns:3fr 2fr;gap:12px;align-items:start;} @media(max-width:1100px){.dh-grid{grid-template-columns:1fr;} .dh-tiles{grid-template-columns:1fr 1fr;}}
      .dh-card{background:#fff;border:0.5px solid ${C.line};border-radius:12px;padding:14px 16px;margin-bottom:12px;} .dh-card .t{font-size:12.5px;font-weight:600;display:flex;align-items:center;justify-content:space-between;gap:8px;margin-bottom:10px;} .dh-card .t small{font-weight:400;color:${C.dim};font-size:10.5px;}
      .dh-row{display:grid;grid-template-columns:92px 150px 1fr 120px;gap:14px;align-items:center;padding:12px 10px;border-radius:10px;cursor:pointer;border:0.5px solid transparent;transition:background .15s,border-color .15s;} .dh-row:hover{background:#FAFAF8;} .dh-row.on{background:#FAFAF8;border-color:${C.ink};}
      .dh-row .when b{display:block;font-size:13px;font-weight:700;} .dh-row .when small{color:${C.mute};font-size:10.5px;} .dh-row .when.late b{color:${C.wine};} .dh-row .when.early b{color:#4A6A00;}
      .dh-row .ref b{display:block;font-size:12.5px;} .dh-row .ref small{display:block;color:${C.mute};font-size:10.5px;line-height:1.35;} .dh-row .ref .pill{display:inline-block;margin-top:3px;font-size:9.5px;font-weight:600;padding:1px 7px;border-radius:999px;background:rgba(153,0,51,.07);color:${C.wine};}
      .dh-trk{position:relative;padding:14px 4px 18px;} .dh-trk .ln{position:absolute;left:6px;right:6px;top:18px;height:2px;background:${C.tint};} .dh-trk .ln i{position:absolute;left:0;top:0;bottom:0;background:${C.lime};} .dh-trk .st{position:absolute;top:13px;width:12px;height:12px;border-radius:50%;background:#fff;border:2px solid #D1D1D6;transform:translateX(-50%);} .dh-trk .st.done{background:${C.lime};border-color:${C.lime};} .dh-trk .st.next{border-color:${C.wine};} .dh-trk .st.next::after{content:'';position:absolute;inset:-5px;border-radius:50%;border:1.5px solid ${C.wine};animation:dh-ring 1.8s ease-out infinite;} .dh-trk .st.overdue{border-color:${C.amber};background:#FFF4D1;}
      .dh-trk .doc{position:absolute;top:11px;width:11px;height:14px;border-radius:2px;background:#fff;border:1.5px solid ${C.amber};transform:translateX(-50%);} .dh-trk .doc::before{content:'';position:absolute;left:2px;right:2px;top:3px;height:1px;background:#8E8E93;box-shadow:0 3px 0 #8E8E93;} .dh-trk .doc.done{border-color:${C.ink};background:${C.lime};} .dh-trk .doc.done::before{background:${C.ink};box-shadow:0 3px 0 ${C.ink};}
      .dh-trk .lb{position:absolute;top:32px;transform:translateX(-50%);font-size:9px;color:${C.dim};white-space:nowrap;letter-spacing:.02em;} .dh-trk .lb.done{color:${C.ink};} .dh-trk .lb.next{color:${C.wine};font-weight:600;}
      .dh-trk .veh{position:absolute;top:6px;transform:translateX(-50%);width:24px;height:24px;border-radius:50%;background:${C.ink};display:flex;align-items:center;justify-content:center;} .dh-trk .veh svg{width:13px;height:13px;stroke:#fff;fill:none;stroke-width:1.8;stroke-linecap:round;stroke-linejoin:round;}
      .dh-row .out{text-align:right;font-size:11px;color:${C.mute};} .dh-row .out b{display:block;font-size:12.5px;color:${C.ink};} .dh-row .out.late b{color:${C.wine};} .dh-row .out.early b{color:#4A6A00;}
      .dh-upd{font-size:11.5px;padding:7px 0;border-bottom:0.5px solid rgba(0,0,0,.04);display:grid;grid-template-columns:48px 1fr;gap:10px;} .dh-upd .d{color:${C.dim};font-size:10.5px;padding-top:1px;} .dh-upd b{font-weight:600;} .dh-upd span.ref{color:${C.mute};}
      .dh-exc{display:grid;grid-template-columns:repeat(auto-fill,minmax(300px,1fr));gap:10px;} .dh-ex{background:#fff;border:0.5px solid ${C.line};border-left:3px solid var(--acc,${C.wine});border-radius:12px;padding:12px 14px;cursor:pointer;} .dh-ex:hover{box-shadow:0 8px 20px rgba(0,0,0,.08);} .dh-ex .k{font-size:9.5px;letter-spacing:.1em;text-transform:uppercase;font-weight:700;color:var(--acc,${C.wine});display:flex;justify-content:space-between;} .dh-ex .k span{color:${C.dim};font-weight:500;letter-spacing:0;text-transform:none;} .dh-ex .h{font-size:13px;font-weight:600;margin-top:4px;} .dh-ex .d{font-size:11px;color:${C.mute};margin-top:2px;} .dh-ex .n{font-size:11px;margin-top:8px;padding-top:8px;border-top:0.5px solid rgba(0,0,0,.05);} .dh-ex .n b{font-size:9.5px;letter-spacing:.08em;text-transform:uppercase;color:${C.dim};margin-right:6px;} .dh-ex .n em{font-style:normal;color:${C.dim};}
      .dh-empty{text-align:center;color:${C.mute};padding:34px 20px;font-size:12.5px;} .dh-empty a{color:${C.wine};font-weight:600;cursor:pointer;}
      .dh-mapcard{padding:0;overflow:hidden;} .dh-mapcard .t{padding:14px 16px 0;} #dh-canvas{margin:0;border-radius:0 0 12px 12px;}
      /* the product layer */
      .dh-flow{display:grid;grid-template-columns:repeat(5,1fr);gap:0;border:0.5px solid ${C.line};border-radius:12px;overflow:hidden;background:#fff;margin-bottom:12px;} .dh-flow > div{padding:12px 14px;border-right:0.5px solid ${C.line};position:relative;} .dh-flow > div:last-child{border-right:none;} .dh-flow .k{font-size:9.5px;letter-spacing:.08em;text-transform:uppercase;color:${C.mute};font-weight:600;display:flex;align-items:center;gap:6px;} .dh-flow .k i{width:7px;height:7px;border-radius:50%;background:var(--acc);display:inline-block;} .dh-flow .v{font-size:20px;font-weight:700;letter-spacing:-.02em;margin-top:3px;font-variant-numeric:tabular-nums;} .dh-flow .s{font-size:10.5px;color:${C.dim};} .dh-flow > div::after{content:'›';position:absolute;right:-5px;top:50%;transform:translateY(-50%);color:${C.faint};font-size:14px;background:#fff;line-height:1;z-index:1;} .dh-flow > div:last-child::after{content:none;}
      .dh-prow{display:grid;grid-template-columns:1fr 90px 110px;gap:10px;align-items:center;padding:7px 0;border-bottom:0.5px solid rgba(0,0,0,.04);font-size:11.5px;} .dh-prow b{display:block;font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;} .dh-prow small{color:${C.dim};font-size:10.5px;} .dh-prow .u{text-align:right;font-variant-numeric:tabular-nums;font-weight:600;} .dh-prow .w{text-align:right;font-size:10.5px;color:${C.mute};} .dh-prow .w b{color:${C.wine};display:inline;}
      .dh-pbar{height:3px;border-radius:2px;background:${C.tint};margin-top:4px;overflow:hidden;} .dh-pbar i{display:block;height:100%;background:${C.lime};} .dh-pbar i.late{background:${C.red};}
      .dh-ok{display:inline-flex;align-items:center;gap:8px;font-size:12px;color:${C.mute};} .dh-ok i{width:8px;height:8px;border-radius:50%;background:${C.lime};border:1.5px solid ${C.ink};}
    `; document.head.appendChild(s);
  }
  const ICON = { ship: '<svg viewBox="0 0 24 24"><path d="M3 17l2 3h14l2-3M4 17l1-5h14l1 5M7 12V8h10v4M12 8V5h3"/></svg>', plane: '<svg viewBox="0 0 24 24"><path d="M3 14l8-2 4-8h2l-2 8 6 2v2l-6-1-2 5h-2l1-5-8 1z"/></svg>', truck: '<svg viewBox="0 0 24 24"><path d="M1 7h12v9H1zM13 10h5l3 3v3h-8zM5 19a2 2 0 1 0 0-.1M17 19a2 2 0 1 0 0-.1"/></svg>' };

  // ── nav + route ──
  const PAGES = ['page-dashboard', 'page-intake', 'page-exec', 'page-receiving', 'page-reports', 'page-map', 'page-finance', 'page-d2d', 'page-elevate', 'page-uid-labels', 'page-flow', 'page-performance', 'page-simulator', 'page-products', 'page-bookings'];
  function injectNav() {
    if (el('nav-home')) { gateNav(); return; } const nav = el('pn-nav-items'); if (!nav) return;
    const a = document.createElement('a'); a.className = 'pn-nav-item'; a.id = 'nav-home'; a.href = '#home'; a.textContent = 'Dashboard'; a.style.display = 'none';
    a.onclick = (e) => { e.preventDefault(); window.show('#home'); }; nav.insertAdjacentElement('afterbegin', a); gateNav();
  }
  function gateNav() { const a = el('nav-home'); if (!a) return; const caps = window.pinpointCaps; const want = Array.isArray(caps) && caps.includes('dashboard') ? '' : 'none'; if (a.style.display !== want) a.style.display = want; }
  function section() { let s = el('page-home'); if (!s) { s = document.createElement('section'); s.id = 'page-home'; s.className = 'hidden'; s.style.display = 'none'; const main = document.querySelector('main.vo-wrap') || document.querySelector('main') || document.body; main.appendChild(s); } return s; }
  function wrapRouter() {
    if (window.__dhRouted) return; window.__dhRouted = true; const orig = window.show;
    window.show = function (hash) {
      let h = String(hash || location.hash || '').trim(); if (h.startsWith('#/')) h = '#' + h.slice(2);
      if (h === '#home') {
        PAGES.forEach(id => { const p = el(id); if (p) { p.classList.add('hidden'); p.style.display = 'none'; } }); if (typeof window.hideReceivingPage === 'function') { try { window.hideReceivingPage(); } catch (_) {} }
        if (location.hash !== h) history.replaceState(null, '', h);
        const s = section(); s.classList.remove('hidden'); s.style.display = 'block'; document.querySelectorAll('.pn-nav-item').forEach(x => x.classList.remove('active')); const n = el('nav-home'); if (n) n.classList.add('active');
        st.isOpen = true; open().catch(e => console.error('[dashboard] open failed', e)); return;
      }
      st.isOpen = false; const s = el('page-home'); if (s) { s.classList.add('hidden'); s.style.display = 'none'; } clearTimeout(st.timer);
      if (typeof orig === 'function') return orig.apply(this, arguments);
    };
  }

  // ── data ──
  async function open() {
    styles(); section(); st.loading = true; st.err = null; render();
    try { st.data = await req('/bookings/dashboard'); if (!st.sel || !st.data.items.some(i => i.id === st.sel)) st.sel = (st.data.items.find(i => i.track && !i.track.stages[5].actual) || st.data.items[0] || {}).id || null; }
    catch (e) { st.err = e; }
    st.loading = false; render(); paintMap();
    clearTimeout(st.timer); if (st.isOpen) st.timer = setTimeout(() => { if (st.isOpen) open(); }, 60000);
  }
  async function paintMap() {
    const host = el('dh-canvas'); if (!host || !window.BookingCanvas || !st.sel) return;
    try {
      const r = st.plans[st.sel] || (st.plans[st.sel] = await req('/bookings/' + st.sel + '/plan')); const it = (st.data.items || []).find(i => i.id === st.sel); if (!it || !host.isConnected) return;
      const b = r.booking || {}; const fresh = r.addresses || {}; const ll = (a) => { const f = a && a.id && fresh[a.id]; const la = f ? f.lat : a && a.lat, ln = f ? f.lng : a && a.lng; return Number.isFinite(la) && Number.isFinite(ln) && (la || ln) ? [ln, la] : null; };
      const model = { mode: it.mode, load_type: it.load_type, plan: r.plan, pickups: (b.pickups || []).map((p, i) => ({ id: null, name: (p.address && p.address.name) || 'Pickup ' + (i + 1), ll: ll(p.address), ready: p.ready_date, done: !!(it.track && it.track.stages[0].actual) })), delivery: b.delivery ? { id: null, name: b.delivery.name, ll: ll(b.delivery) } : null, origin: r.plan && r.plan.origin, dest: r.plan && r.plan.dest };
      BookingCanvas.draw(host, model, { draggable: false, height: 300 });
    } catch (e) { host.innerHTML = ''; }
  }

  // ── render ──
  const STAGE_X = [4, 23, 42, 61, 80, 97];
  function trackHtml(it) {
    const tr = it.track; if (!tr) { const lbl = { requested: 'being priced', quoted: 'being priced', released: 'price ready — accept to go ahead' }[it.status] || it.status; return `<div style="font-size:11px;color:${C.mute};padding:10px 4px">${esc(lbl)}${it.plan && it.plan.late ? ` · <span style="color:${C.wine}">lane misses need-by</span>` : ''}</div>`; }
    const done = tr.stages.filter(s => s.state === 'done').length; const fillTo = done ? STAGE_X[done - 1] : 0; const vehAt = tr.current > 0 && tr.current < 6 ? (STAGE_X[tr.current - 1] + STAGE_X[tr.current]) / 2 : null;
    const veh = tr.current <= 1 || tr.current >= 5 ? ICON.truck : it.mode === 'Air' ? ICON.plane : ICON.ship;
    return `<div class="dh-trk"><div class="ln"><i style="width:${fillTo}%"></i></div>
      ${tr.stages.map((s, i) => `<span class="st ${s.state}${s.overdue ? ' overdue' : ''}" style="left:${STAGE_X[i]}%" title="${esc(s.label)} · planned ${dmy(s.planned)}${s.actual ? ' · actual ' + dmy(s.actual) : s.overdue ? ' · overdue' : ''}"></span><span class="lb ${s.state}" style="left:${STAGE_X[i]}%">${esc(s.label)}</span>`).join('')}
      ${it.documents && it.documents.required ? `<span class="doc${it.documents.complete ? ' done' : ''}" style="left:${(STAGE_X[0] + STAGE_X[1]) / 2}%" title="Documents · ${it.documents.done} of ${it.documents.required} in${it.documents.complete ? '' : ' — needed before it ' + (it.mode === 'Air' ? 'flies' : 'sails')}"></span>` : ''}
      ${vehAt != null && !tr.stages[5].actual ? `<span class="veh" style="left:${vehAt}%">${veh}</span>` : ''}</div>`;
  }
  function render() {
    const s = section(); styles(); const d = st.data;
    const head = `<div class="dh-head"><div><div class="dh-eyebrow">Dashboard</div><div class="dh-h1">What is moving, <em>and when it lands</em></div><div class="dh-sub">Every booking from the day you ask to the day it is delivered — planned against what has actually happened, and what needs a decision.</div></div>
      <div style="display:flex;gap:8px;align-items:center">${d && !d.exceptions.length ? `<span class="dh-ok"><i></i>Everything on plan</span>` : ''}<button class="dh-btn wine" data-act="new">+ New booking</button></div></div>`;
    let body = '';
    if (st.err) body = `<div class="dh-empty">${esc(st.err.status === 404 ? 'Bookings are not switched on for this client. Ask VelOzity.' : st.err.message || 'Could not load')}</div>`;
    else if (!d) body = `<div class="dh-empty">Loading…</div>`;
    else {
      const T = d.tiles; const items = d.items.slice().sort((a, b) => { const ka = a.track ? (a.track.stages[5].actual ? 3 : 1) : a.status === 'released' ? 0 : 2; const kb = b.track ? (b.track.stages[5].actual ? 3 : 1) : b.status === 'released' ? 0 : 2; return ka - kb || String((a.track && a.track.expected_delivery) || a.need_by_date || '').localeCompare(String((b.track && b.track.expected_delivery) || b.need_by_date || '')); });
      const tiles = `<div class="dh-tiles">
        <div class="dh-tile${T.to_accept ? ' beat' : ''}" style="--acc:${C.wine}"><div class="k">To accept</div><div class="v">${T.to_accept}</div><div class="s">price ready, waiting on you</div></div>
        <div class="dh-tile" style="--acc:${C.sky}"><div class="k">Being priced</div><div class="v">${T.awaiting_price}</div><div class="s">with VelOzity</div></div>
        <div class="dh-tile" style="--acc:${C.lime}"><div class="k">In transit</div><div class="v">${T.in_transit}</div><div class="s">${nf(T.units_in_transit)} units · ${T.containers_in_transit} container${T.containers_in_transit === 1 ? '' : 's'}</div></div>
        <div class="dh-tile${T.behind ? ' beat' : ''}" style="--acc:${T.behind ? C.red : C.ink}"><div class="k">Behind need-by</div><div class="v">${T.behind}</div><div class="s">${T.behind ? 'worst ' + T.worst_days + ' days' : 'nothing behind'} · ${T.delivered_30d} delivered in 30 days</div></div></div>`;
      const sel = items.find(i => i.id === st.sel) || items[0];
      const rows = items.length ? items.map(it => { const tr = it.track; const when = tr ? (tr.stages[5].actual || tr.expected_delivery) : null; const cls = tr && tr.days_vs_need_by != null ? (tr.days_vs_need_by > 0 ? 'late' : tr.days_vs_need_by < 0 ? 'early' : '') : '';
        return `<div class="dh-row${sel && sel.id === it.id ? ' on' : ''}" data-sel="${esc(it.id)}">
          <div class="when ${cls}"><b>${when ? dmy(when) : it.need_by_date ? dmy(it.need_by_date) : '—'}</b><small>${tr ? (tr.stages[5].actual ? 'delivered' : 'arriving') : it.need_by_date ? 'needed by' : 'no date'}</small></div>
          <div class="ref"><b>${esc(it.ref)}</b><small>${esc(it.mode)}${it.load_type ? ' · ' + esc(it.load_type) : ''}${it.equipment && it.equipment.length ? ' · ' + it.equipment.map(e => e.qty + '×' + e.size_ft).join(', ') : ''}<br>${esc((it.pickups[0] && (it.pickups[0].city || it.pickups[0].name)) || '?')}${it.pickups.length > 1 ? ' +' + (it.pickups.length - 1) : ''} → ${esc((it.delivery && (it.delivery.city || it.delivery.name)) || '?')}</small>${it.containers && it.containers.length ? `<small>${it.containers.map(c => esc(c.reference || '')).filter(Boolean).join(' · ')}</small>` : ''}${it.status === 'released' ? '<span class="pill">accept</span>' : ''}</div>
          <div>${trackHtml(it)}</div>
          <div class="out ${cls}"><b>${nf(it.units)} u</b>${tr ? esc(tr.outlook) : it.price_amount != null ? 'USD ' + nf(it.price_amount) : esc(it.plan && it.plan.transit_days ? it.plan.transit_days + ' d on the lane' : '')}</div></div>`; }).join('')
        : `<div class="dh-empty">Nothing moving yet. <a data-act="new">Make the first booking</a>.</div>`;
      const upd = d.updates.length ? d.updates.slice(0, 12).map(u => `<div class="dh-upd"><div class="d">${dmy(u.at)}</div><div><b>${esc(u.text)}</b> <span class="ref">${esc(u.ref)}</span></div></div>`).join('') : `<div class="dh-empty" style="padding:14px">No updates yet.</div>`;
      const ACC = { decision: C.wine, pricing: C.sky, needby: C.amber, pickup: C.amber, documents: C.amber, container: C.amber, hold: C.red, late: C.red };
      const OWNER = { client: 'you', velozity: 'VelOzity', partner: 'the carrier' };
      const exc = d.exceptions.length ? `<div class="dh-exc">${d.exceptions.map(x => `<div class="dh-ex" data-sel="${esc(x.booking_id)}" data-go="${esc(x.booking_id)}" style="--acc:${ACC[x.kind] || C.wine}"><div class="k">${esc({ decision: 'Your decision', pricing: 'Pricing', needby: 'Need-by', pickup: 'Pickup', documents: 'Documents', container: 'Container', hold: 'Hold', late: 'Late' }[x.kind] || x.kind)}<span>${esc(x.ref)}</span></div><div class="h">${esc(x.title)}</div><div class="d">${esc(x.detail || '')}</div><div class="n"><b>Next</b>${esc(x.next)} <em>· ${esc(OWNER[x.owner] || x.owner)}</em></div></div>`).join('')}</div>` : '';
      const P = d.products || null; const ST = [['asked', 'Asked', C.sky], ['to_pick_up', 'To pick up', C.amber], ['on_the_way', 'On the way', C.ink], ['landing', 'Landing', C.lime], ['delivered', 'Delivered', '#4A6A00']];
      const flow = P ? `<div class="dh-flow">${ST.map(([k, lbl, acc]) => { const x = P.by_stage[k] || { units: 0, products: 0, bookings: 0 }; return `<div style="--acc:${acc}"><div class="k"><i></i>${lbl}</div><div class="v">${nf(x.units)}</div><div class="s">${x.products} product${x.products === 1 ? '' : 's'} · ${x.bookings} booking${x.bookings === 1 ? '' : 's'}</div></div>`; }).join('')}</div>` : '';
      const mxL = Math.max(1, ...((P && P.landing) || []).map(p => p.units)); const mxT = Math.max(1, ...((P && P.late) || []).map(p => p.units));
      const landing = P && P.landing.length ? P.landing.map(p => `<div class="dh-prow"><div><b>${esc(p.description || p.sku_code)}</b><small>${esc([p.sku_code, p.brand].filter(Boolean).join(' · '))}${p.bookings.length ? ' · ' + esc(p.bookings.join(', ')) : ''}</small><div class="dh-pbar"><i style="width:${(p.units / mxL * 100).toFixed(0)}%"></i></div></div><div class="u">${nf(p.by_stage.landing || p.units)} u</div><div class="w">${p.landing_date ? 'lands ' + dmy(p.landing_date) : ''}</div></div>`).join('') : `<div class="dh-empty" style="padding:14px">Nothing landing in the next 7 days.</div>`;
      const REASON = { origin: 'late leaving origin', departure: 'vessel departed late', transit: 'longer on the water', hold: 'held at the terminal', clearance: 'slow clearance', lastmile: 'delivery behind plan', unconfirmed: 'transit never confirmed', eta_revised: 'carrier revised the arrival' };
      const late = P && P.late.length ? P.late.map(p => `<div class="dh-prow"><div><b>${esc(p.description || p.sku_code)}</b><small>${esc([p.sku_code, p.booking_ref].filter(Boolean).join(' · '))}</small><div class="dh-pbar"><i class="late" style="width:${(p.units / mxT * 100).toFixed(0)}%"></i></div></div><div class="u">${nf(p.units)} u</div><div class="w"><b>${p.days_late}d</b> · ${esc(REASON[p.reason] || 'late')}</div></div>`).join('') : '';
      const prodCards = P ? `<div class="dh-card"><div class="t">Landing next <small>by product · soonest first</small></div>${landing}</div>${late ? `<div class="dh-card"><div class="t">Late, by product <small>against the promise · why</small></div>${late}</div>` : ''}` : '';
      body = `${tiles}${flow}<div class="dh-grid"><div>
          <div class="dh-card"><div class="t">In flight <small>${items.length} booking${items.length === 1 ? '' : 's'} · soonest first · click one to see its journey</small></div>${rows}</div>
          ${exc ? `<div class="dh-card"><div class="t">Needs attention <small>what is off plan or waiting on somebody</small></div>${exc}</div>` : ''}
        </div><div>
          <div class="dh-card dh-mapcard"><div class="t">${sel ? `<span>${esc(sel.ref)} <small>${esc(sel.mode)} · ${esc(sel.track ? sel.track.outlook : 'planned')}</small></span><button class="dh-btn ghost" style="height:26px;font-size:11px" data-go="${esc(sel.id)}">Open</button>` : 'The journey'}</div><div id="dh-canvas"></div></div>
          ${prodCards}
          <div class="dh-card"><div class="t">Latest updates <small>newest first</small></div>${upd}</div>
        </div></div>`;
    }
    s.innerHTML = `<div class="dh">${head}${body}</div>`;
    s.querySelectorAll('[data-act="new"]').forEach(b => b.onclick = () => window.show('#bookings/new'));
    s.querySelectorAll('.dh-row[data-sel]').forEach(r => r.onclick = () => { st.sel = r.getAttribute('data-sel'); render(); paintMap(); });
    s.querySelectorAll('.dh-row[data-sel]').forEach(r => r.ondblclick = () => window.show('#bookings/' + r.getAttribute('data-sel')));
    s.querySelectorAll('[data-go]').forEach(b => b.onclick = (e) => { e.stopPropagation(); window.show('#bookings/' + b.getAttribute('data-go')); });
  }

  // ── boot ──
  function boot() { styles(); injectNav(); wrapRouter(); if (/^#home$/.test(location.hash)) window.show('#home'); }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
  window.addEventListener('tenancy:ready', () => { injectNav(); gateNav(); }); setInterval(() => { injectNav(); }, 2000);
  window._dashboard.open = open; window._dashboard.render = render;
})();
