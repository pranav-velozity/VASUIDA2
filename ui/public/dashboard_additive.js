/* ── VelOzity Pinpoint — Dashboard v3: Command & Control ──
   The client's home page, read from the bookings and the containers carrying them (never typed
   twice). Top to bottom:
     · five tiles — units booked, on the water, landing this week, running late, your decisions
     · the ticker — the latest update, one at a time, departures-board style
     · landing board | map — products on a week line grouped by the container they ride in; every
       booked journey on one map, one focused, the vessel where it is today
     · needs attention — one line per exception, newest first, who moves it; Pulse writes the "what next"
     · bookings as boarding passes · product categories as blocks sized by units, filled by state
     · trends — on time in full, door to door, utilisation, pickup punctuality, with Pulse's read
   One colour language everywhere (data.states): not accepted grey · booked white · on time lime ·
   at risk amber · late red (static). Every tile opens full screen; every tile has Ask (Pulse rail).
   Animations come from real events: bars grow to the last milestone, the vessel sits at day N of M.
   Capability 'dashboard'; data from GET /bookings/dashboard (client-safe). */
;(function () {
  'use strict';
  if (window.__PP_DASH__) return; window.__PP_DASH__ = true;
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
  const C = { ink: '#1C1C1E', mute: '#6E6E73', dim: '#8E8E93', faint: '#AEAEB2', line: 'rgba(0,0,0,.08)', tint: '#F5F5F7', wine: '#990033', lime: '#C8F902', amber: '#F5BD25', red: '#E24B4A', grey: '#8E8E93' };
  // the colour language: the same five everywhere
  const SC = { not_accepted: { col: '#8E8E93', soft: '#EBEBED', text: '#4A4A4F', label: 'not accepted' }, booked: { col: '#C7C7CC', soft: '#fff', text: '#1C1C1E', label: 'booked' }, on_time: { col: '#C8F902', soft: 'rgba(200,249,2,.35)', text: '#3E6B12', label: 'on time' }, at_risk: { col: '#F5BD25', soft: 'rgba(245,189,37,.3)', text: '#7A5A00', label: 'at risk · awaiting' }, late: { col: '#E24B4A', soft: 'rgba(226,75,74,.18)', text: '#C0392B', label: 'late' } };
  const st = { data: null, focus: null, loading: false, err: null, isOpen: false, timer: null, modal: null };
  window._dashboard = { state: st };
  const DAY = 86400000; const dd = (a, b) => Math.round((new Date(String(b).slice(0, 10) + 'T00:00:00Z') - new Date(String(a).slice(0, 10) + 'T00:00:00Z')) / DAY);
  const addD = (d, n) => { const x = new Date(String(d).slice(0, 10) + 'T00:00:00Z'); x.setUTCDate(x.getUTCDate() + n); return x.toISOString().slice(0, 10); };
  const monday = (d) => { const x = new Date(String(d).slice(0, 10) + 'T00:00:00Z'); x.setUTCDate(x.getUTCDate() - ((x.getUTCDay() + 6) % 7)); return x.toISOString().slice(0, 10); };
  const wk = (ws) => { const d = new Date(ws + 'T00:00:00Z'); const x = new Date(d); x.setUTCDate(x.getUTCDate() - ((x.getUTCDay() + 6) % 7) + 3); const f = new Date(Date.UTC(x.getUTCFullYear(), 0, 4)); return 'W' + (1 + Math.round(((x - f) / DAY - 3 + ((f.getUTCDay() + 6) % 7)) / 7)); };

  function styles() {
    if (el('dh-css')) return; const s = document.createElement('style'); s.id = 'dh-css';
    s.textContent = `
      #page-home{padding:0;} .dh{color:${C.ink};padding:4px 0 32px;display:flex;flex-direction:column;gap:14px;} .dh *{box-sizing:border-box;}
      .dh-eyebrow{font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:${C.mute};font-weight:600;} .dh-h1{font-size:26px;font-weight:600;letter-spacing:-.02em;line-height:1.15;margin:4px 0 0;} .dh-h1 em{font-style:normal;color:${C.wine};}
      .dh-head{display:flex;align-items:flex-end;justify-content:space-between;gap:16px;flex-wrap:wrap;}
      .dh-btn{font:inherit;font-size:12.5px;font-weight:600;background:${C.wine};color:#fff;border:none;border-radius:999px;padding:0 16px;height:36px;cursor:pointer;display:inline-flex;align-items:center;gap:6px;}
      .t{transition:transform .18s ease,box-shadow .18s ease;} .t:hover{transform:translateY(-3px);box-shadow:0 12px 28px rgba(0,0,0,.09);}
      .dh-card{background:#fff;border:0.5px solid ${C.line};border-radius:14px;padding:14px 18px;} .dh-card .hd{display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap;} .dh-card .hd b{font-size:13px;} .dh-card .hd b small{font-weight:500;color:${C.dim};} .dh-card .hd .r{display:flex;gap:8px;align-items:center;} .dh-card .hd .r small{font-size:10.5px;color:${C.dim};}
      .xp,.ask{height:26px;border-radius:7px;border:0.5px solid rgba(0,0,0,.14);background:#fff;cursor:pointer;display:inline-flex;align-items:center;justify-content:center;gap:5px;font:600 10.5px Inter,inherit;color:${C.ink};padding:0 8px;} .xp{width:26px;padding:0;} .xp svg{width:12px;height:12px;stroke:${C.ink};fill:none;stroke-width:1.8;stroke-linecap:round;} .ask{border-color:rgba(153,0,51,.3);color:${C.wine};}
      .pm{display:inline-flex;align-items:center;gap:4px;height:16px;padding:0 6px;border-radius:999px;background:rgba(153,0,51,.08);color:${C.wine};font:700 8.5px Inter,inherit;letter-spacing:.08em;text-transform:uppercase;vertical-align:1px;margin-right:6px;white-space:nowrap;flex-shrink:0;} .pm::before{content:'';width:4px;height:4px;border-radius:50%;background:${C.wine};opacity:.9;} .ask .pm{background:transparent;padding:0;margin:0;height:auto;font-size:10.5px;letter-spacing:0;text-transform:none;font-weight:600;} .ask .pm::before{display:none;}
      @keyframes dh-beat{0%,100%{transform:scale(1)}18%{transform:scale(1.35)}36%{transform:scale(1)}} @keyframes dh-beatring{0%{transform:scale(1);opacity:.5}60%,100%{transform:scale(1.9);opacity:0}}
      .dh-tiles{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:12px;} .dh-tile{background:#fff;border:0.5px solid ${C.line};border-radius:12px;padding:12px 16px;cursor:pointer;text-align:left;font:inherit;color:${C.ink};} .dh-tile .k{font-size:9px;letter-spacing:.08em;text-transform:uppercase;color:${C.dim};font-weight:600;} .dh-tile .v{font-size:20px;font-weight:700;margin-top:2px;line-height:1.1;} .dh-tile .s{font-size:10.5px;color:${C.mute};margin-top:2px;}
      .dh-tk{height:40px;border-radius:12px;background:#fff;border:0.5px solid ${C.line};display:grid;grid-template-columns:1fr auto 1fr;align-items:center;padding:0 16px;overflow:hidden;} .dh-tk .lab{font-size:9px;letter-spacing:.12em;text-transform:uppercase;color:${C.dim};font-weight:600;justify-self:start;} .dh-tk .roll{height:40px;overflow:hidden;justify-self:center;max-width:100%;} .dh-tk .roll a{height:40px;display:flex;align-items:center;justify-content:center;gap:10px;font-size:12.5px;white-space:nowrap;color:${C.ink};text-decoration:none;} .dh-tk svg{width:24px;height:24px;stroke:${C.wine};fill:none;stroke-width:1.6;stroke-linecap:round;stroke-linejoin:round;flex-shrink:0;} .dh-tk time{color:${C.dim};font-size:11px;margin-left:4px;font-variant-numeric:tabular-nums;}
      .dh-half{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:14px;align-items:stretch;} @media(max-width:1100px){.dh-half{grid-template-columns:1fr;} .dh-tiles{grid-template-columns:repeat(2,1fr);}}
      /* the board */
      .dh-ruler{display:grid;grid-template-columns:clamp(220px,28%,320px) minmax(0,1fr);margin-top:10px;} .dh-ruler .w{display:grid;grid-template-columns:repeat(var(--weeks,8),minmax(0,1fr));font-size:11px;color:${C.dim};border-bottom:0.5px solid ${C.line};padding-bottom:5px;} .dh-ruler .w b{color:${C.ink};}
      .dh-bd{position:relative;flex:1;} .dh-today{position:absolute;top:0;bottom:0;width:1.5px;background:${C.wine};opacity:.5;}
      .dh-grp{padding:12px 0 3px;font-size:11.5px;color:${C.mute};position:relative;z-index:1;background:#fff;display:flex;flex-direction:column;gap:2px;} .dh-grp b{color:${C.ink};} .dh-grp .l1{color:${C.ink};font-size:12px;} .dh-grp .l2{font-size:11px;}
      .dh-pr{display:grid;grid-template-columns:clamp(220px,28%,320px) minmax(0,1fr);gap:12px;align-items:center;padding:9px 0 7px;font-size:13.5px;cursor:pointer;border-radius:6px;border-top:0.5px solid rgba(0,0,0,.05);} .dh-pr:hover{background:#FAFAF8;} .dh-pr .nm{min-width:0;} .dh-pr .nm b{font-weight:600;} .dh-pr .nm span{color:${C.dim};font-size:12px;} .dh-pr .nm small{display:block;font-size:10.5px;color:${C.mute};font-weight:400;margin-top:2px;line-height:1.35;display:-webkit-box;-webkit-line-clamp:2;-webkit-box-orient:vertical;overflow:hidden;} .dh-pr .nm small b{font-weight:600;color:${C.mute};}
      .dh-bar{position:relative;height:18px;} .dh-bar i{position:absolute;top:0;height:18px;border-radius:9px;} .dh-bar .done{transform-origin:left center;animation:dh-grow 1.4s cubic-bezier(.2,.7,.2,1) both;overflow:hidden;} .dh-bar .done::after{content:'';position:absolute;inset:0;background-image:repeating-linear-gradient(135deg,rgba(255,255,255,.38) 0 5px,transparent 5px 12px);background-size:17px 17px;animation:dh-stripes 1.1s linear infinite;} .dh-bar .tip{position:absolute;top:3px;width:12px;height:12px;border-radius:50%;border:1.5px solid ${C.ink};animation:dh-tip 1.8s ease-out infinite;transform:translateX(-50%);}  .dh-bar .lbl{position:absolute;top:1px;font-size:12px;font-weight:600;white-space:nowrap;background:rgba(255,255,255,.85);border-radius:4px;padding:0 3px;}
      @keyframes dh-grow{from{transform:scaleX(0)}to{transform:scaleX(1)}} @keyframes dh-stripes{to{background-position:17px 0}} @keyframes dh-tip{0%{box-shadow:0 0 0 0 var(--tip,rgba(200,249,2,.7))}100%{box-shadow:0 0 0 10px transparent}}
      /* map */
      .dh-mapwrap{position:relative;min-height:460px;border-radius:14px;overflow:hidden;background:#141416;} #dh-canvas,#dh-canvas-full{position:absolute;inset:0;height:100%!important;border-radius:14px;} .dh-chips{position:absolute;left:14px;right:14px;top:12px;display:flex;gap:6px;flex-wrap:nowrap;overflow-x:auto;z-index:2;scrollbar-width:none;padding-right:170px;-webkit-mask-image:linear-gradient(90deg,#000 calc(100% - 215px),transparent calc(100% - 170px));mask-image:linear-gradient(90deg,#000 calc(100% - 215px),transparent calc(100% - 170px));} .dh-maptools{position:absolute;right:14px;top:12px;display:flex;gap:6px;z-index:3;} .dh-chips::-webkit-scrollbar{display:none;} .dh-chips button{flex-shrink:0;} .dh-maptools .ask,.dh-maptools .xp{background:#1C1C1E;border-color:#3A3A40;color:#F5F5F7;height:28px;} .dh-maptools .xp svg{stroke:#F5F5F7;} .dh-maptools .ask .pm{color:${C.lime};} .dh-mapwrap .legend{top:auto!important;bottom:88px!important;background:rgba(20,20,22,.7);padding:4px 8px;border-radius:999px;} .dh-chips button{height:28px;padding:0 11px;border-radius:999px;border:1px solid #3A3A40;background:rgba(20,20,22,.8);color:#D1D1D6;font:500 11px Inter,inherit;cursor:pointer;} .dh-chips button.on{border-color:${C.lime};background:rgba(200,249,2,.15);color:#F5F5F7;font-weight:600;} .dh-chips .xp,.dh-chips .ask{background:rgba(20,20,22,.8);border-color:#3A3A40;color:#F5F5F7;height:28px;} .dh-chips .xp svg{stroke:#F5F5F7;}
      .dh-focus{position:absolute;left:14px;right:14px;bottom:12px;background:rgba(28,28,30,.92);border:1px solid #2E2E33;border-radius:10px;padding:10px 14px;color:#F5F5F7;display:grid;grid-template-columns:auto 1fr auto;gap:14px;align-items:center;z-index:2;} .dh-focus small{font-size:10.5px;color:#9A9AA2;display:block;} .dh-focus .stg{display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:3px;font-size:9px;color:#9A9AA2;text-align:center;} .dh-focus .stg i{display:block;height:3px;border-radius:2px;background:#3A3A40;margin-bottom:3px;} .dh-focus .stg i.on{background:${C.lime};} .dh-focus a{font-size:11px;font-weight:600;color:#fff;text-decoration:none;border:1px solid #5A5A62;border-radius:999px;padding:5px 10px;white-space:nowrap;}
      /* attention */
      .dh-ex{display:grid;grid-template-columns:110px 100px minmax(260px,1.1fr) minmax(300px,1.3fr) 110px 80px;gap:16px;align-items:center;padding:8px 0;border-top:0.5px solid rgba(0,0,0,.06);font-size:12px;cursor:pointer;} .dh-ex:hover{background:#FAFAF8;} .dh-ex .k{font-size:9.5px;letter-spacing:.06em;text-transform:uppercase;font-weight:700;} .dh-ex .n{color:${C.mute};} .dh-ex .w{text-align:right;color:${C.dim};} .dh-exlist{max-height:150px;overflow-y:auto;margin-top:8px;} .dh-exlist.full{max-height:none;}
      /* passes */
      .dh-passes{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:10px;margin-top:10px;} .dh-pass{display:block;padding:12px 14px;border-radius:12px;background:#FAFAF8;border:0.5px solid ${C.line};text-decoration:none;color:${C.ink};min-width:0;cursor:pointer;} .dh-pass .top{display:flex;justify-content:space-between;align-items:baseline;gap:6px;} .dh-pass .ref{font-size:10.5px;color:${C.mute};} .dh-pass .chip{font-size:9.5px;font-weight:600;padding:2px 7px;border-radius:999px;white-space:nowrap;} .dh-pass .route{display:grid;grid-template-columns:auto 1fr auto;gap:8px;align-items:center;margin-top:6px;} .dh-pass .code{font-size:20px;font-weight:700;letter-spacing:-.02em;line-height:1;} .dh-pass .city{font-size:9.5px;color:${C.dim};} .dh-pass .ln{position:relative;height:22px;} .dh-pass .ln::before{content:'';position:absolute;left:0;right:0;top:11px;border-top:1.5px dashed #C7C7CC;} .dh-pass .veh{position:absolute;top:2px;width:18px;height:18px;border-radius:50%;background:${C.ink};display:flex;align-items:center;justify-content:center;transform:translateX(-50%);} .dh-pass .veh svg{width:11px;height:11px;stroke:#fff;fill:none;stroke-width:2;stroke-linecap:round;stroke-linejoin:round;} .dh-pass .stub{display:flex;justify-content:space-between;font-size:10.5px;color:${C.mute};margin-top:8px;border-top:0.5px dashed rgba(0,0,0,.12);padding-top:7px;gap:8px;} .dh-pass .stub b{color:${C.ink};text-align:right;} .dh-pass .note{font-size:10px;font-weight:600;margin-top:4px;}
      @media(max-width:1100px){.dh-passes{grid-template-columns:repeat(2,minmax(0,1fr));}}
      /* categories */
      .dh-cats{display:grid;gap:8px;margin-top:10px;height:118px;} .dh-cat{position:relative;display:block;border-radius:12px;overflow:hidden;background:#EBEBED;text-decoration:none;color:${C.ink};cursor:pointer;} .dh-cat .fill{position:absolute;top:0;bottom:0;} .dh-cat .in{position:relative;padding:12px 14px;} .dh-cat .nm{font-size:12.5px;font-weight:600;} .dh-cat .u{font-size:26px;font-weight:700;letter-spacing:-.02em;line-height:1.1;} .dh-cat .s{font-size:10.5px;color:#4A4A4F;margin-top:4px;}
      .dh-leg{display:flex;gap:14px;font-size:10px;color:${C.mute};margin-top:8px;flex-wrap:wrap;} .dh-leg i{display:inline-block;width:9px;height:9px;border-radius:2px;margin-right:4px;vertical-align:-1px;}
      /* trends */
      .dh-read{font-size:12px;margin-top:8px;padding:8px 12px;border-radius:9px;background:rgba(153,0,51,.04);} .dh-kpis{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:10px;margin-top:10px;} .dh-kpi{padding:10px 12px;border-radius:10px;background:#FAFAF8;display:grid;grid-template-columns:1fr auto;gap:6px;align-items:end;} .dh-kpi .k{font-size:9.5px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600;} .dh-kpi .v{font-size:20px;font-weight:700;line-height:1.1;} .dh-kpi .s{font-size:10.5px;color:${C.mute};margin-top:2px;} .dh-kpi .d{font-size:10px;font-weight:600;text-align:right;}
      @media(max-width:1100px){.dh-kpis{grid-template-columns:repeat(2,1fr);}}
      /* modal */
      .dh-ov{position:fixed;inset:0;background:#fff;z-index:9000;display:flex;align-items:flex-start;justify-content:center;padding:0;overflow:auto;} .dh-md{background:#fff;border-radius:0;box-shadow:none;padding:20px 28px 28px;width:100%;min-height:100vh;display:flex;flex-direction:column;gap:14px;color:${C.ink};} .dh-md .hd{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap;} .dh-md h2{margin:2px 0 0;font-size:22px;font-weight:600;letter-spacing:-.02em;} .dh-md h2 small{color:${C.dim};font-weight:500;} .dh-x{width:32px;height:32px;border-radius:8px;border:0.5px solid rgba(0,0,0,.14);background:#fff;cursor:pointer;display:inline-flex;align-items:center;justify-content:center;} .dh-x svg{width:14px;height:14px;stroke:${C.ink};fill:none;stroke-width:2;stroke-linecap:round;}
      .dh-empty{text-align:center;color:${C.mute};padding:30px 20px;font-size:12.5px;} .dh-empty a{color:${C.wine};font-weight:600;cursor:pointer;}
      .dh-ok{font-size:12.5px;color:#3E6B12;background:rgba(200,249,2,.18);border-radius:8px;padding:10px 12px;margin-top:8px;}
    `; document.head.appendChild(s);
  }
  const SVG = (d) => `<svg viewBox="0 0 24 24" aria-hidden="true">${d}</svg>`;
  const ICON = { ship: '<path d="M3 17h18l-2 4H5zM5 17V9h10l4 5M7 9V5h5v4"/>', plane: '<path d="M3 14l8-2 4-8h2l-2 8 6 2v2l-6-1-2 5h-2l1-5-8 1z"/>', truck: '<path d="M1 7h12v9H1zM13 10h5l3 3v3h-8z"/>', doc: '<path d="M6 3h9l4 4v14H6zM15 3v4h4M9 13h6M9 17h6"/>', tag: '<path d="M12 3v12M8 11l4 4 4-4M4 21h16"/>', alert: '<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>', pin: '<path d="M12 21s7-6 7-11a7 7 0 0 0-14 0c0 5 7 11 7 11z"/><circle cx="12" cy="10" r="2.5"/>', dot: '<circle cx="12" cy="12" r="3"/>', clock: '<circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/>' };
  const XP = (key) => `<button class="xp" data-modal="${key}" aria-label="Open full screen"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M15 3h6v6M9 21H3v-15M21 3l-7 7M3 21l7-7"/></svg></button>`;
  const ASK = (q) => `<button class="ask" data-ask="${esc(q)}" aria-label="Ask Pulse AI about this">Ask <span class="pm">Pulse AI</span></button>`;
  const PM = (title) => `<span class="pm" title="${esc(title || 'Written by Pulse AI')}">Pulse AI</span>`;

  // ── nav + route ──
  const PAGES = ['page-dashboard', 'page-intake', 'page-exec', 'page-receiving', 'page-reports', 'page-map', 'page-finance', 'page-d2d', 'page-elevate', 'page-uid-labels', 'page-flow', 'page-performance', 'page-simulator', 'page-products', 'page-bookings', 'page-pickups', 'page-shelf', 'page-insights'];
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
      st.isOpen = false; closeModal(false); const s = el('page-home'); if (s) { s.classList.add('hidden'); s.style.display = 'none'; } clearTimeout(st.timer);
      if (typeof orig === 'function') return orig.apply(this, arguments);
    };
  }

  // ── data ──
  const partnerView = () => !!window.pinpointPartnerOps;   // a partner organisation on a client with Operations on: reads through /partner/ops, never books
  async function open() {
    styles(); section(); st.loading = true; st.err = null; if (!st.data) render();
    try { st.data = await req(partnerView() ? '/partner/ops/dashboard' : '/bookings/dashboard'); if (!st.focus || !st.data.items.some(i => i.id === st.focus)) st.focus = (st.data.items.find(i => i.state === 'late') || st.data.items.find(i => i.track && i.track.current > 0 && !i.track.stages[5].actual) || st.data.items.find(i => i.track) || st.data.items[0] || {}).id || null; }
    catch (e) { st.err = e; }
    st.loading = false; render(); paintMap();
    clearTimeout(st.timer); if (st.isOpen) st.timer = setTimeout(() => { if (st.isOpen) open(); }, 60000);
  }
  const stateOf = (it) => SC[it.state] || SC.booked;
  const ll = (a) => a && Number.isFinite(a.lat) && Number.isFinite(a.lng) && (a.lat || a.lng) ? [a.lng, a.lat] : null;
  function journeys() {
    return (st.data.items || []).map(it => ({ id: it.id, ref: it.ref, state: it.state, mode: it.mode, pickups: (it.pickups || []).map(p => ({ name: p.name, ll: ll(p), done: !!p.picked_up_at })), delivery: it.delivery ? { name: it.delivery.name, ll: ll(it.delivery) } : null, origin: it.origin, dest: it.dest, progress: it.progress, last_event: it.last_event,
      caption: it.state === 'not_accepted' ? ({ requested: 'being priced', quoted: 'being priced', released: partnerView() ? 'with the client' : 'price ready — accept' }[it.status] || it.status) : it.last_event ? `${it.last_event.label.toLowerCase()} ${dmy(it.last_event.at)}` : it.track ? `pickup ${dmy(it.track.stages[0].planned)}` : '' }));
  }
  async function paintMap(host) {
    host = host || el('dh-canvas'); if (!host || !window.BookingCanvas || !window.BookingCanvas.drawMany || !st.data) return;
    try { await BookingCanvas.drawMany(host, journeys(), { focus: st.focus, height: (host.parentElement && host.parentElement.clientHeight) || 460, onFocus: (id) => { st.focus = id; render(); paintMap(); }, noNote: true }); } catch (e) { console.warn('[dashboard] map', e.message); }
  }

  // ── pieces ──
  function tilesHtml(T, d) {
    const late = T.late_units ? `${T.late_bookings} booking${T.late_bookings === 1 ? '' : 's'} late${T.at_risk_bookings ? ` · ${T.at_risk_bookings} at risk` : ''}` : T.at_risk_bookings ? `${T.at_risk_bookings} at risk` : 'nothing late';
    const dec = d.exceptions.filter(x => x.owner === 'client')[0];
    const lands = d.items.filter(i => i.track && i.track.stages[2].actual && !i.track.stages[5].actual).map(i => i.track.expected_delivery).filter(Boolean).sort()[0];
    return `<div class="dh-tiles">
      <button class="dh-tile t" data-modal="bookings"><div class="k">Units booked</div><div class="v">${nf(T.units_booked)}</div><div class="s">${T.products} product${T.products === 1 ? '' : 's'} · ${T.bookings} booking${T.bookings === 1 ? '' : 's'}</div></button>
      <button class="dh-tile t" data-modal="map"><div class="k">On the water</div><div class="v">${nf(T.on_water)}</div><div class="s">${T.on_water_containers} container${T.on_water_containers === 1 ? '' : 's'}${lands ? ' · lands ' + dmy(lands) : ''}</div></button>
      <button class="dh-tile t" data-modal="board"><div class="k">Landing this week</div><div class="v" style="color:${T.landing_week ? '#3E6B12' : C.ink}">${nf(T.landing_week)}</div><div class="s">${T.landing_week ? 'units by ' + dmy(addD(monday(d.today), 6)) : 'nothing due this week'}</div></button>
      <button class="dh-tile t" data-modal="attention"><div class="k">Running late</div><div class="v" style="color:${T.late_units ? C.wine : C.ink}">${nf(T.late_units)}</div><div class="s">${late}</div></button>
      <button class="dh-tile t" data-modal="attention"><div class="k">${partnerView() ? 'With the client' : 'Your decisions'}</div><div class="v" style="color:${T.decisions ? C.wine : C.ink}">${T.decisions}</div><div class="s">${dec ? esc(dec.title.toLowerCase()) + ' · ' + esc(dec.ref) : 'nothing waiting on you'}</div></button>
    </div>`;
  }
  function tickerHtml(d) {
    const u = (d.ticker || []).slice(0, 6); if (!u.length) return '';
    const items = [...u, u[0]].map(x => `<a href="#bookings/${esc(x.booking_id)}" data-go="${esc(x.booking_id)}">${SVG(ICON[x.icon] || ICON.dot)}<span>${esc(x.text)}</span> · ${esc(x.ref)}<time>${esc(String(x.at).slice(0, 16).replace('T', ' '))}</time></a>`).join('');
    const n = u.length; const steps = Array.from({ length: n + 1 }, (_, i) => `${Math.round(i / n * 100)}%{transform:translateY(-${i * 40}px)}`).join('');
    return `<div class="dh-tk t" role="status" aria-label="Latest updates"><span class="lab">Latest</span><div class="roll"><div style="animation:dh-flip ${n * 4}s steps(1,end) infinite">${items}</div></div><span></span></div><style>@keyframes dh-flip{${steps}}</style>`;
  }
  // the board: a week axis, products grouped by the container (or booking) they ride in
  function boardHtml(d, full) {
    const items = d.items.slice().sort((a, b) => (a.track ? 0 : 1) - (b.track ? 0 : 1) || String((a.track && a.track.expected_delivery) || a.need_by_date || '').localeCompare(String((b.track && b.track.expected_delivery) || b.need_by_date || '')));
    if (!items.length) return `<div class="dh-empty">Nothing booked yet. <a data-act="new">Make the first booking</a>.</div>`;
    const t = d.today; const starts = items.map(i => i.track ? i.track.stages[0].planned : i.goods_ready_date).filter(Boolean).sort();
    const ends = items.map(i => i.track ? ((i.predicted && i.predicted.date) || i.track.expected_delivery) : i.need_by_date).filter(Boolean).sort();
    let a0 = monday(starts[0] && starts[0] < addD(t, -7) ? starts[0] : addD(t, -7)); if (dd(a0, t) > 42) a0 = monday(addD(t, -42));
    const weeks = Math.max(full ? 10 : 8, Math.min(full ? 16 : 12, ends.length ? Math.ceil(dd(a0, ends[ends.length - 1]) / 7) + 1 : 8)); const span = weeks * 7;
    const X = (date) => Math.max(0, Math.min(100, dd(a0, date) / span * 100));
    const ruler = `<div class="dh-ruler"><div></div><div class="w" style="--weeks:${weeks}">${Array.from({ length: weeks }, (_, i) => { const w = addD(a0, i * 7); const now = w === monday(t); return `<span>${now ? '<b>' : ''}${wk(w)}${full || now ? ' · ' + dmy(w) : ''}${now ? '</b>' : ''}</span>`; }).join('')}</div></div>`;
    const rows = items.map(it => {
      const S = stateOf(it); const tr = it.track; const cons = it.containers || [];
      // product first; under it, small and muted, the booking · route · status. The container lives on Operations, not here.
      const route = `${esc((it.origin && (it.origin.name || it.origin.code)) || '')} → ${esc((it.dest && (it.dest.name || it.dest.code)) || '')}`;
      const sub = tr ? `<b>${esc(it.ref)}</b> · ${route} · <span style="color:${S.text};font-weight:600">${esc(boardStatus(it))}</span>${it.last_event ? ` · ${esc(it.last_event.label.toLowerCase())} ${dmy(it.last_event.at)}` : ''}${it.documents && it.documents.required && !it.documents.complete ? ` · <span style="color:#B08400;font-weight:600">documents ${it.documents.done} of ${it.documents.required}</span>` : ''}`
        : `<b>${esc(it.ref)}</b> · ${route} · <span style="color:${it.status === 'released' ? C.wine : C.mute};font-weight:600">${esc(it.status === 'released' ? (partnerView() ? 'with the client to accept' : 'price ready — accept to go ahead') : 'being priced')}</span>`;
      const start = tr ? tr.stages[0].planned : it.goods_ready_date, end = tr ? ((it.predicted && it.predicted.date) || tr.expected_delivery) : it.need_by_date;
      const x0 = start ? X(start) : 0, x1 = end ? X(end) : x0 + 10; const lastAt = it.last_event ? it.last_event.at : null; const xd = lastAt ? X(lastAt) : x0;
      const merged = []; for (const l of (it.lines && it.lines.length ? it.lines : [{ description: 'Goods', units: it.units }])) { const k = String(l.sku_code || l.description || l.po_number || 'Goods').toLowerCase(); const m = merged.find(x => x.k === k); if (m) { m.units = (m.units || 0) + (l.units || 0); m.n++; } else merged.push({ ...l, k, n: 1 }); }
      const lines = merged.slice(0, full ? 50 : 4);
      return lines.map(l => {
        let bar;
        if (!tr) bar = `<i style="left:${x0}%;width:${Math.max(4, x1 - x0)}%;border:1.5px dashed #C7C7CC;background:transparent"></i><span class="lbl" style="${x1 > 78 ? 'right:0' : 'left:' + (x1 + 1) + '%'};color:${C.mute}">${it.need_by_date ? 'needed ' + dmy(it.need_by_date) : ''}</span>`;
        else if (it.state === 'booked') bar = `<i style="left:${x0}%;width:${Math.max(4, x1 - x0)}%;border:1.5px solid ${it.documents && it.documents.required && !it.documents.complete ? C.amber : '#C7C7CC'};background:transparent"></i><span class="lbl" style="${x1 > 78 ? 'right:0' : 'left:' + (x1 + 1) + '%'}">${it.predicted && it.predicted.pulse ? PM('Predicted by Pulse from the lane history') : ''}${dmy(end)}<span style="font-weight:500;color:${C.mute}">${it.predicted ? ' ± ' + it.predicted.band : ''}</span></span>`;
        else { const late = it.state === 'late'; bar = `<i style="left:${x0}%;width:${Math.max(4, x1 - x0)}%;background:${S.soft}"></i><i class="done" style="left:${x0}%;width:${Math.max(2, xd - x0)}%;background:${S.col}"></i>${late || tr.stages[5].actual ? '' : `<span class="tip" style="left:${xd}%;background:${S.col};--tip:${S.col}B3"></span>`}<span class="lbl" style="${x1 > 74 ? 'right:0' : 'left:' + (x1 + 1) + '%'};color:${late ? S.text : C.ink}">${it.predicted && it.predicted.pulse ? PM('Predicted by Pulse from the lane history') : ''}${dmy(end)}<span style="font-weight:500;color:${C.mute}">${it.predicted && !tr.stages[5].actual ? ' ± ' + it.predicted.band : ''}${late && it.need_by_date ? ' · needed ' + dmy(it.need_by_date) : ''}</span></span>`; if (it.need_by_date && late) bar += `<i style="left:${X(it.need_by_date)}%;width:1.5px;height:12px;top:2px;border-radius:0;background:${C.wine}"></i>`; }
        return `<div class="dh-pr" data-focus="${esc(it.id)}" data-open="${esc(it.id)}"><span class="nm"><b>${esc(l.description || l.sku_code || l.po_number || 'Goods')}</b> <span>${nf(l.units)}${l.n > 1 ? ` · ${l.n} lines` : ''}</span><small>${sub}</small></span><div class="dh-bar">${bar}</div></div>`; }).join('');
    }).join('');
    return `${ruler}<div class="dh-bd"><div class="dh-today" style="left:calc(clamp(220px,28%,320px) + (100% - clamp(220px,28%,320px)) * ${(X(t) / 100).toFixed(3)})"></div>${rows}</div>`;
  }
  function boardStatus(it) { const tr = it.track; if (!tr) return ''; if (tr.stages[5].actual) return tr.outlook; const cur = tr.current; const stage = cur > 0 ? tr.stages[cur - 1].label.toLowerCase() : 'to pick up ' + dmy(tr.stages[0].planned); const vs = tr.days_vs_need_by; return `${stage}${it.state === 'late' ? ` · ${vs} d late` : it.state === 'at_risk' ? ' · awaiting' : it.state === 'on_time' ? (vs != null && vs < 0 ? ` · ${-vs} d early` : ' · on the day') : ''}`; }
  function mapHtml(d, full) {
    const f = d.items.find(i => i.id === st.focus);
    const chips = d.items.slice(0, 4).map(i => `<button data-focus="${esc(i.id)}" class="${i.id === st.focus ? 'on' : ''}">${esc(i.id === st.focus ? i.ref : i.ref.split('-').pop())} · ${esc((i.origin && (i.origin.name || i.origin.code)) || i.mode)}</button>`).join('') + (d.items.length > 4 ? `<span style="font-size:11px;color:#9A9AA2;align-self:center">+${d.items.length - 4} more on the board</span>` : '');
    const focus = f ? `<div class="dh-focus"><div><b style="font-size:12.5px">${esc(f.ref)}</b><small>${esc((f.containers || []).map(c => c.reference).filter(Boolean).join(' · ') || (f.state === 'not_accepted' ? 'not yet accepted' : 'container to be advised'))} · ${nf(f.units)} u</small></div>
      ${f.track ? `<div class="stg">${f.track.stages.map(s => `<div><i class="${s.actual ? 'on' : ''}"></i>${s.actual ? esc(s.label) : dmy(s.planned)}</div>`).join('')}</div>` : `<div style="font-size:11px;color:#9A9AA2">${esc(f.status === 'released' ? 'price ready — accept to go ahead' : 'being priced' + (f.plan && f.plan.transit_days ? ' · ' + f.plan.transit_days + ' d on the lane' : ''))}</div>`}
      <a href="#bookings/${esc(f.id)}" data-go="${esc(f.id)}">Open →</a></div>` : '';
    if (full) return `<div class="dh-mapwrap" style="min-height:calc(100vh - 120px)"><div id="dh-canvas-full"></div><div class="dh-chips">${d.items.map(i => `<button data-focus="${esc(i.id)}" class="${i.id === st.focus ? 'on' : ''}">${esc(i.ref)} · ${esc((i.origin && (i.origin.name || i.origin.code)) || i.mode)}</button>`).join('')}</div>${focus}</div>`;
    return `<div class="dh-mapwrap t"><div id="dh-canvas"></div><div class="dh-chips">${chips}</div><div class="dh-maptools">${ASK(f ? `Where is ${f.ref} right now and when does it land?` : 'What is on the water right now?')}${XP('map')}</div>${focus}</div>`;
  }
  const KIND = { decision: ['Your decision', C.wine], pricing: ['Pricing', '#2F6FED'], needby: ['Need-by', '#B08400'], pickup: ['Pickup', '#B08400'], documents: ['Documents', '#B08400'], container: ['Container', '#B08400'], hold: ['Hold', '#C0392B'], late: ['Late', '#C0392B'] };
  const OWNER = { client: 'you', velozity: 'VelOzity', partner: 'VelOzity' };
  function attentionHtml(d, full) {
    if (!d.exceptions.length) return `<div class="dh-ok">Everything on plan — nothing waiting on anyone.</div>`;
    return `<div class="dh-exlist${full ? ' full' : ''}">${d.exceptions.map(x => { const [k, col] = KIND[x.kind] || [x.kind, C.wine]; return `<div class="dh-ex" data-go="${esc(x.booking_id)}"><span class="k" style="color:${col}">${esc(k)}</span><b>${esc(x.ref)}</b><span>${esc(x.title)}${x.detail ? ` <span style="color:${C.dim}">· ${esc(x.detail)}</span>` : ''}</span><span class="n">${x.pulse ? PM() : ''}${esc(x.next || '')}</span><span style="font-weight:600">${esc(OWNER[x.owner] || x.owner)}</span><span class="w">${esc(dmy(x.at || d.today))}</span></div>`; }).join('')}</div>`;
  }
  const code3 = (p) => { const c = (p && p.code) || ''; return c.length === 5 ? c.slice(2) : c || '—'; };
  function passHtml(it) {
    const S = stateOf(it); const tr = it.track; const pr = it.progress || { leg: 'before', frac: 0 }; const pos = !tr ? 0 : pr.leg === 'depart' ? 20 + pr.frac * 60 : ['arrive', 'cleared'].includes(pr.leg) ? 88 : pr.leg === 'done' ? 100 : pr.leg === 'gate' ? 14 : 4;
    const icon = !tr ? ICON.clock : pr.leg === 'depart' ? (it.mode === 'Air' ? ICON.plane : ICON.ship) : ICON.truck;
    const chip = !tr ? (it.status === 'released' ? (partnerView() ? 'with the client' : 'price ready') : 'being priced') : it.state === 'late' ? `${tr.days_vs_need_by} d late` : it.state === 'at_risk' ? 'at risk · awaiting' : it.state === 'booked' ? 'booked · ' + dmy(tr.stages[0].planned) : tr.stages[5].actual ? 'delivered' : `${tr.stages[Math.max(0, tr.current - 1)].label.toLowerCase()}${pr.leg === 'depart' ? ` · day ${pr.day} of ${pr.of}` : ''}`;
    const border = it.state === 'late' ? `1px solid ${C.red}` : it.state === 'at_risk' ? `1px solid ${C.amber}` : it.state === 'not_accepted' ? '1.5px dashed #9A9AA2' : `0.5px solid ${C.line}`;
    const chipStyle = it.state === 'late' ? `color:#fff;background:${C.red}` : it.state === 'booked' ? `color:${C.ink};background:#fff;border:1px solid #C7C7CC` : `color:${S.text};background:${S.soft}`;
    const note = it.documents && it.documents.required && !it.documents.complete ? `<div class="note" style="color:#B08400">${it.documents.missing} of ${it.documents.required} documents awaited</div>` : it.status === 'released' ? `<div class="note" style="color:${C.wine}">${partnerView() ? 'with the client — nothing moves until they accept' : 'price ready — nothing moves until you accept'}</div>` : '';
    const prod = (it.lines || []).slice(0, 2).map(l => `${l.description || l.sku_code} ${nf(l.units)}`).join(' · ') || nf(it.units) + ' u';
    return `<a class="dh-pass t" href="#bookings/${esc(it.id)}" data-go="${esc(it.id)}" style="border:${border}"><div class="top"><span class="ref">${esc(it.ref)}</span><span class="chip" style="${chipStyle}">${esc(chip)}</span></div>
      <div class="route"><div><div class="code">${esc(code3(it.origin))}</div><div class="city">${esc((it.origin && it.origin.name) || '')}</div></div><div class="ln"><span class="veh" style="left:${pos}%">${SVG(icon)}</span></div><div style="text-align:right"><div class="code">${esc(code3(it.dest))}</div><div class="city">${esc((it.dest && it.dest.name) || '')}</div></div></div>
      <div class="stub"><span>${esc(it.mode)}${it.load_type ? ' · ' + esc(it.load_type) : ''}${it.equipment && it.equipment.length ? ' · ' + esc(it.equipment.map(e => e.qty + '×' + e.size_ft).join(', ')) : ''}</span><b>${esc(prod)}</b></div>${note}</a>`;
  }
  function catsHtml(d, full) {
    const cats = d.categories || []; if (!cats.length) return `<div class="dh-empty">No products yet.</div>`;
    const BC = window.BookingCanvas; const cols = BC.catCols(cats).map(w => w + 'fr').join(' '); const ORDER = BC.CAT_ORDER;
    const blocks = cats.map(c => { const W = SC[c.worst] || SC.booked; const fills = BC.catFills(c, 'div');
      const sub = ORDER.filter(s => c.by_state[s]).map(s => `${nf(c.by_state[s])} ${SC[s].label}`).join(' · ');
      return `<a class="dh-cat t" href="#products" data-cat="${esc(c.key)}" style="${BC.catEdge(c.worst)}">${fills}<div class="in"><div class="nm">${esc(c.label)}</div><div class="u">${nf(c.units)}</div><div class="s" style="color:${W.text}">${esc(sub)}</div>${full ? `<div style="font-size:11px;margin-top:8px;color:${C.ink}">${c.lines.map(l => `${esc(l.description || l.sku_code)} ${nf(l.units)} <span style="color:${C.dim}">${esc(l.booking)}</span>`).join('<br>')}</div>` : ''}</div></a>`; }).join('');
    return `<div class="dh-cats" style="grid-template-columns:${cols};${full ? 'height:auto;min-height:118px' : ''}">${blocks}</div><div class="dh-leg"><span><i style="background:${C.lime}"></i>on time</span><span><i style="background:${C.amber}"></i>at risk · awaiting</span><span><i style="background:${C.red}"></i>late</span><span><i style="background:repeating-linear-gradient(135deg,#E3E3E6 0 2px,#EBEBED 2px 4px)"></i>booked, not moving</span><span><i style="border:1px dashed #9A9AA2"></i>not accepted</span></div>`;
  }
  function spark(pts, col) { const xs = pts.map((v, i) => [i, v]).filter(p => p[1] != null); if (xs.length < 2) return `<svg width="72" height="22" aria-hidden="true"><line x1="2" y1="11" x2="70" y2="11" stroke="#E3E3E6" stroke-dasharray="2 3"/></svg>`; const vs = xs.map(p => p[1]); const lo = Math.min(...vs), hi = Math.max(...vs); const y = (v) => hi === lo ? 11 : 20 - (v - lo) / (hi - lo) * 18; const n = pts.length - 1; return `<svg width="72" height="22" viewBox="0 0 72 22" aria-hidden="true"><polyline points="${xs.map(p => `${2 + p[0] / n * 68},${y(p[1])}`).join(' ')}" fill="none" stroke="${col}" stroke-width="1.8" stroke-linejoin="round" stroke-linecap="round"/></svg>`; }
  function trendsHtml(d, full) {
    const tr = d.trends || []; const read = d.trends_read;
    const kpis = tr.map(k => { const good = k.delta == null ? null : (k.good_when === 'up' ? k.delta >= 0 : k.delta <= 0); const col = k.now == null ? '#C7C7CC' : good === false ? C.red : '#3E6B12';
      return `<div class="dh-kpi"><div><div class="k">${esc(k.label)}</div><div class="v">${k.now == null ? '<span style="color:' + C.dim + '">—</span>' : esc(k.now) + (k.unit === 'd' ? ' d' : k.unit)}</div><div class="s">${k.now == null ? 'no history yet' : esc(k.sub)}</div></div><div style="text-align:right">${spark(k.points, col)}<div class="d" style="color:${k.delta == null ? C.dim : good ? '#3E6B12' : C.red}">${k.delta == null ? (k.now == null ? '' : 'first 4 weeks') : (k.delta > 0 ? '▲ ' : k.delta < 0 ? '▼ ' : '= ') + Math.abs(k.delta) + (k.unit === '%' ? ' pts' : ' d')}</div></div></div>`; }).join('');
    const table = full ? `<div style="overflow-x:auto;margin-top:14px"><table style="width:100%;border-collapse:collapse;font-size:11.5px"><thead><tr><th style="text-align:left;padding:6px 8px;color:${C.dim};font-size:9.5px;text-transform:uppercase;letter-spacing:.05em">Week</th>${tr.map(k => `<th style="text-align:right;padding:6px 8px;color:${C.dim};font-size:9.5px;text-transform:uppercase;letter-spacing:.05em">${esc(k.label)}</th>`).join('')}</tr></thead><tbody>${(tr[0] ? tr[0].weeks : []).map((w, i) => `<tr><td style="padding:6px 8px;border-top:0.5px solid rgba(0,0,0,.05)">${wk(w)} · ${dmy(w)}</td>${tr.map(k => `<td style="padding:6px 8px;border-top:0.5px solid rgba(0,0,0,.05);text-align:right">${k.points[i] == null ? '—' : esc(k.points[i]) + (k.unit === 'd' ? ' d' : k.unit)}</td>`).join('')}</tr>`).join('')}</tbody></table></div>` : '';
    return `${read ? `<div class="dh-read">${read.pulse ? PM() : ''}${esc(read.text)}</div>` : tr.every(k => k.now == null) ? `<div class="dh-read" style="background:#FAFAF8;color:${C.mute}">Trends fill in as deliveries, pickups and sailings are recorded — the first four weeks set the baseline.</div>` : ''}<div class="dh-kpis">${kpis}</div>${table}`;
  }
  const card = (key, title, sub, body, q) => `<div class="dh-card t" data-card="${key}"><div class="hd"><b>${title}${sub ? ` <small>· ${sub}</small>` : ''}</b><span class="r">${ASK(q)}${XP(key)}</span></div>${body}</div>`;

  // ── render ──
  function render() {
    const s = section(); styles(); const d = st.data;
    const head = `<div class="dh-head"><div><div class="dh-eyebrow">Dashboard · ${esc(window.pinpointClient || '')}</div><h1 class="dh-h1">Command <em>&amp; Control</em></h1></div><button class="dh-btn" data-act="new">+ New booking</button></div>`;
    let body = '';
    if (st.err) body = `<div class="dh-empty">${esc(st.err.status === 404 ? 'Bookings are not switched on for this client. Ask VelOzity.' : st.err.message || 'Could not load')}</div>`;
    else if (!d) body = `<div class="dh-empty">Loading…</div>`;
    else {
      const T = d.tiles2 || {}; const live = d.items.length;
      const sorted = d.items.slice().sort((a, b) => String((a.track && a.track.expected_delivery) || a.need_by_date || '9').localeCompare(String((b.track && b.track.expected_delivery) || b.need_by_date || '9')));
      body = tilesHtml(T, d) + tickerHtml(d)
        + `<div class="dh-half">${card('board', 'Landing board', `pickup → delivery · colours as the map · ${PM('Predicted by Pulse AI from the lane history')} = predicted`, boardHtml(d, false), 'What lands next week, and is any of it at risk?')}${mapHtml(d)}</div>`
        + card('attention', `Needs attention <small>· ${d.exceptions.length}</small>`, 'newest first · who moves it', attentionHtml(d, false), 'What needs my decision today?')
        + card('bookings', `Bookings <small>· ${live} live</small>`, 'soonest landing first · click a pass to open it', live ? `<div class="dh-passes">${sorted.map(passHtml).join('')}</div>` : `<div class="dh-empty">No bookings yet. <a data-act="new">Make the first one</a>.</div>`, 'Which bookings are moving and which are waiting on me?')
        + card('categories', 'Product categories', 'block size = units booked · fill = where they are · click for the products', catsHtml(d, false), 'Which product categories are at risk and why?')
        + card('trends', 'Trends', 'last 4 weeks · vs the 4 before', trendsHtml(d, false), 'How are we running against last month?');
    }
    s.innerHTML = `<div class="dh">${head}${body}</div>${st.modal ? modalHtml(d) : ''}`;
    wire(s); if (partnerView()) s.querySelectorAll('[data-act="new"]').forEach(n => n.remove());
  }
  function wire(s) {
    s.querySelectorAll('[data-act="new"]').forEach(b => b.onclick = () => window.show('#bookings/new'));
    s.querySelectorAll('[data-go]').forEach(b => b.onclick = (e) => { e.preventDefault(); e.stopPropagation(); closeModal(false); window.show('#bookings/' + b.getAttribute('data-go')); });
    s.querySelectorAll('.dh-pr[data-focus]').forEach(r => { r.onclick = () => { st.focus = r.getAttribute('data-focus'); render(); paintMap(); }; r.ondblclick = () => { closeModal(false); window.show('#bookings/' + r.getAttribute('data-open')); }; });
    s.querySelectorAll('.dh-chips [data-focus]').forEach(b => b.onclick = () => { st.focus = b.getAttribute('data-focus'); render(); paintMap(); });   // render() re-wires; the modal's own canvas is painted by wire()
    s.querySelectorAll('[data-cat]').forEach(a => a.onclick = (e) => { e.preventDefault(); const cat = a.getAttribute('data-cat'); closeModal(false); window.show('#products'); setTimeout(() => { try { const P = (window._shelf && window._shelf.state && window._shelf.state.isOpen) ? window._shelf : window._products; if (P && typeof P.setFilter === 'function') P.setFilter({ category: cat }); } catch (_) {} }, 250); });
    s.querySelectorAll('[data-modal]').forEach(b => b.onclick = (e) => { e.stopPropagation(); openModal(b.getAttribute('data-modal')); });
    s.querySelectorAll('[data-ask]').forEach(b => b.onclick = (e) => { e.stopPropagation(); const q = b.getAttribute('data-ask'); if (window._pulseRail && typeof window._pulseRail.ask === 'function') window._pulseRail.ask(q); });
    s.querySelectorAll('[data-close]').forEach(b => b.onclick = () => closeModal(true));
    const ov = s.querySelector('.dh-ov'); if (ov) { ov.onclick = (e) => { if (e.target === ov) closeModal(true); }; const mc = s.querySelector('#dh-canvas-full'); if (mc) paintMap(mc); }
  }
  // ── modal: the same tile, full screen ──
  const TITLES = { board: ['Landing board', 'every product, every container'], map: ['The map', 'every booked journey'], attention: ['Needs attention', 'everything open, newest first'], bookings: ['Bookings', 'every live booking'], categories: ['Product categories', 'the products in each'], trends: ['Trends', 'eight weeks, week by week'] };
  function openModal(key) { st.modal = key; render(); document.addEventListener('keydown', escClose); }
  function closeModal(repaint) { if (!st.modal) return; st.modal = null; document.removeEventListener('keydown', escClose); if (repaint !== false) { render(); paintMap(); } }
  function escClose(e) { if (e.key === 'Escape') closeModal(true); }
  function modalHtml(d) {
    const k = st.modal; const [title, sub] = TITLES[k] || [k, '']; let body = '';
    if (!d) body = ''; else if (k === 'board') body = boardHtml(d, true); else if (k === 'map') body = mapHtml(d, true); else if (k === 'attention') body = attentionHtml(d, true); else if (k === 'bookings') body = `<div class="dh-passes" style="grid-template-columns:repeat(4,minmax(0,1fr))">${d.items.map(passHtml).join('')}</div>`; else if (k === 'categories') body = catsHtml(d, true); else if (k === 'trends') body = trendsHtml(d, true);
    return `<div class="dh-ov"><div class="dh-md" role="dialog" aria-label="${esc(title)}"${k === 'map' ? ' style="padding:14px 16px 16px"' : ''}><div class="hd"><div><div class="dh-eyebrow">Dashboard · ${esc(window.pinpointClient || '')}</div><h2>${esc(title)} <small>· ${esc(sub)}</small></h2></div><div style="display:flex;gap:8px;align-items:center">${ASK('Tell me about ' + title.toLowerCase())}<button class="dh-x" data-close aria-label="Close"><svg viewBox="0 0 24 24" aria-hidden="true"><path d="M6 6l12 12M18 6L6 18"/></svg></button></div></div>${body}<div style="font-size:11px;color:${C.dim}">Esc closes · click a row to open its booking</div></div></div>`;
  }

  // ── boot ──
  function boot() { styles(); injectNav(); wrapRouter(); if (/^#home$/.test(location.hash)) window.show('#home'); }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
  window.addEventListener('tenancy:ready', () => { injectNav(); gateNav(); }); setInterval(() => { injectNav(); }, 2000);
  window._dashboard.render = render; window._dashboard.openModal = openModal; window._dashboard.closeModal = closeModal;
})();
