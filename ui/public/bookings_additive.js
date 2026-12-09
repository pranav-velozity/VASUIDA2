/* ── VelOzity Pinpoint — Bookings v2 ──
   v2: the booking canvas — the route drawn on the dark basemap with animated legs and beats, a dated
       strip, the containers filled to what the goods make them — live while the form is typed, and on
       the booking page. Pins drag to correct a weak geocode and save to the address book.
   A plain booking form a client can fill in without help, and the list of what they have asked for.
   One booking → several pickups → (later) several containers. The address book saves the places
   they ship from and to, so the second booking is three clicks.

   Client sees: status, price (once set), pickups, lines, the plan week, what was collected.
   Internal sees the same plus the forwarder's cost, the price box, Confirm and Cancel.
   Nothing here names a partner or shows a cost to a client — the server strips both before
   the browser ever gets them, this module just does not ask.

   Additive: nav item "Bookings" after Products, gated on the 'bookings' capability the tenancy
   module publishes (window.pinpointCaps); owns #bookings; wraps window.show like the other pages.

   Test hook: window._bookings { state, open, render, startNew } */
(function () {
  'use strict';
  const el = id => document.getElementById(id);
  const esc = s => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const nf = n => n == null ? '—' : Number(n).toLocaleString();
  const apiBase = () => (document.querySelector('meta[name="api-base"]')?.content || window.apiBase || '').replace(/\/+$/, '');
  async function tok() { if (window.Clerk?.session) { try { return await window.Clerk.session.getToken(); } catch (e) {} } return null; }
  async function req(path, opts) {
    const t = await tok(), o = opts || {}; const headers = { 'Content-Type': 'application/json', ...(o.headers || {}) };
    if (t) headers.Authorization = 'Bearer ' + t; if (window.pinpointClient) headers['x-pinpoint-client'] = window.pinpointClient;
    const r = await fetch(apiBase() + path, { ...o, headers }); const txt = await r.text(); let d = null; try { d = txt ? JSON.parse(txt) : null; } catch (e) { d = txt; }
    if (!r.ok) { const e = new Error((d && (d.message || d.error)) || ('HTTP ' + r.status)); e.status = r.status; e.body = d; throw e; }
    return d;
  }
  const dmy = (iso) => { if (!iso) return '—'; const d = new Date(String(iso).slice(0, 10) + 'T00:00:00Z'); return isNaN(d) ? String(iso).slice(0, 10) : d.toLocaleDateString('en-AU', { day: 'numeric', month: 'short', timeZone: 'UTC' }); };
  const wk = (ws) => { const d = new Date(ws + 'T00:00:00Z'); if (isNaN(d)) return ws; const x = new Date(d); x.setUTCDate(x.getUTCDate() - ((x.getUTCDay() + 6) % 7) + 3); const f = new Date(Date.UTC(x.getUTCFullYear(), 0, 4)); return 'W' + (1 + Math.round(((x - f) / 86400000 - 3 + ((f.getUTCDay() + 6) % 7)) / 7)); };
  const C = { ink: '#1C1C1E', mute: '#6E6E73', dim: '#8E8E93', faint: '#AEAEB2', line: 'rgba(0,0,0,.08)', tint: '#F5F5F7', wine: '#990033', lime: '#C8F902', amber: '#F5BD25', red: '#E24B4A', sky: '#2F6FED' };
  const STATUS = { draft: ['Draft', C.mute, C.tint], requested: ['Requested', C.wine, 'rgba(153,0,51,.07)'], quoted: ['Priced', '#1C4FA8', '#E6EEFF'], released: ['Price ready', '#1C4FA8', '#E6EEFF'], confirmed: ['Confirmed', '#4A6A00', '#F3FBD6'], cancelled: ['Cancelled', C.dim, C.tint] };
  const STEPS = ['draft', 'requested', 'quoted', 'released', 'confirmed'];
  const addrLine = (a) => a ? [a.name, a.company && a.company !== a.name ? a.company : null, a.line1, [a.city, a.state, a.postcode].filter(Boolean).join(' '), a.country].filter(Boolean).join(', ') : '';
  const I = (d) => `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round">${d}</svg>`;
  const ICON = { ship: I('<path d="M3 17l2 3h14l2-3"/><path d="M4 17l1-5h14l1 5"/><path d="M7 12V8h10v4"/><path d="M12 8V5h3"/><path d="M2 20c2 1 4 1 6 0s4-1 6 0 4 1 6 0"/>'), plane: I('<path d="M3 14l8-2 4-8h2l-2 8 6 2v2l-6-1-2 5h-2l1-5-8 1z"/>'), pin: I('<path d="M12 21s7-6.5 7-12a7 7 0 0 0-14 0c0 5.5 7 12 7 12z"/><circle cx="12" cy="9" r="2.5"/>'), box: I('<path d="M3 8l9-5 9 5v8l-9 5-9-5z"/><path d="M3 8l9 5 9-5M12 13v8"/>'), plus: I('<path d="M12 5v14M5 12h14"/>'), x: I('<path d="M6 6l12 12M18 6L6 18"/>') };

  const S = window._bookings = { state: { list: null, ref: null, open: null, form: null, addresses: [], loading: false, err: null, internal: false, enabled: null, filter: '', isOpen: false } };
  const st = S.state;

  function styles() {
    if (el('bk-css')) return; const s = document.createElement('style'); s.id = 'bk-css';
    s.textContent = `
      #page-bookings{padding:0;} .bk{color:${C.ink};padding:4px 0 28px;} .bk *{box-sizing:border-box;}
      .bk-eyebrow{font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:${C.mute};font-weight:600;} .bk-h1{font-size:24px;font-weight:700;letter-spacing:-.02em;line-height:1.15;margin:4px 0 0;} .bk-h1 em{font-style:normal;color:${C.wine};} .bk-sub{font-size:12.5px;color:${C.mute};margin-top:6px;max-width:760px;}
      .bk-head{display:flex;align-items:flex-end;justify-content:space-between;gap:16px;flex-wrap:wrap;margin-bottom:16px;}
      .bk-btn{font:inherit;font-size:11.5px;font-weight:500;background:${C.ink};color:#fff;border:none;border-radius:8px;padding:0 14px;height:32px;cursor:pointer;display:inline-flex;align-items:center;gap:6px;} .bk-btn.ghost{background:#fff;color:${C.ink};border:0.5px solid rgba(0,0,0,.18);} .bk-btn.wine{background:${C.wine};} .bk-btn.sm{height:26px;font-size:11px;padding:0 10px;} .bk-btn:disabled{opacity:.5;cursor:default;} .bk-btn svg{width:13px;height:13px;}
      .bk-card{background:#fff;border:0.5px solid ${C.line};border-radius:12px;padding:14px 16px;margin-bottom:12px;} .bk-card .t{font-size:12.5px;font-weight:600;display:flex;align-items:center;justify-content:space-between;gap:8px;margin-bottom:10px;} .bk-card .t small{font-weight:400;color:${C.dim};font-size:10.5px;}
      .bk-pill{display:inline-block;font-size:10px;font-weight:600;padding:2px 8px;border-radius:999px;white-space:nowrap;}
      .bk-row{display:grid;grid-template-columns:110px 1.3fr 1fr 1fr 110px 110px;gap:12px;align-items:center;padding:12px 16px;background:#fff;border:0.5px solid ${C.line};border-radius:12px;margin-bottom:8px;cursor:pointer;transition:box-shadow .15s;} .bk-row:hover{box-shadow:0 8px 20px rgba(0,0,0,.08);}
      .bk-row .ref{font-weight:700;font-size:13px;} .bk-row .ref small{display:block;font-weight:400;color:${C.dim};font-size:10.5px;} .bk-row .d{font-size:11px;color:${C.mute};overflow:hidden;text-overflow:ellipsis;white-space:nowrap;} .bk-row .d b{color:${C.ink};font-weight:500;}
      .bk-steps{display:flex;gap:4px;align-items:center;} .bk-steps i{height:5px;flex:1;border-radius:3px;background:${C.tint};} .bk-steps i.on{background:${C.lime};} .bk-steps i.now{background:${C.wine};}
      .bk-f{display:block;} .bk-f span{display:block;font-size:10px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600;margin-bottom:4px;} .bk-f input,.bk-f select,.bk-f textarea{font:inherit;font-size:12.5px;color:${C.ink};background:#fff;border:0.5px solid rgba(0,0,0,.18);border-radius:8px;padding:7px 9px;width:100%;height:34px;} .bk-f textarea{height:auto;min-height:64px;}
      .bk-f input:focus,.bk-f select:focus,.bk-f textarea:focus{outline:none;border-color:${C.wine};box-shadow:0 0 0 3px rgba(153,0,51,.08);}
      .bk-g{display:grid;gap:10px;} .g2{grid-template-columns:1fr 1fr;} .g3{grid-template-columns:1fr 1fr 1fr;} .g4{grid-template-columns:repeat(4,1fr);} @media(max-width:900px){.g2,.g3,.g4{grid-template-columns:1fr 1fr;}}
      .bk-seg{display:inline-flex;background:${C.tint};border:0.5px solid rgba(0,0,0,.06);border-radius:10px;padding:3px;} .bk-seg button{font:inherit;font-size:12px;font-weight:500;border:0;background:transparent;color:${C.mute};padding:7px 14px;border-radius:8px;cursor:pointer;display:inline-flex;align-items:center;gap:6px;} .bk-seg button.on{background:#fff;color:${C.wine};box-shadow:0 1px 3px rgba(0,0,0,.12);} .bk-seg svg{width:15px;height:15px;}
      .bk-pick{border:0.5px solid ${C.line};border-radius:10px;padding:12px;margin-bottom:8px;background:#FCFCFB;position:relative;} .bk-pick .n{position:absolute;top:10px;left:12px;width:20px;height:20px;border-radius:50%;background:${C.ink};color:#fff;font-size:10.5px;font-weight:700;display:flex;align-items:center;justify-content:center;} .bk-pick .rm{position:absolute;top:8px;right:8px;width:24px;height:24px;border:0;background:transparent;cursor:pointer;color:${C.dim};} .bk-pick .rm svg{width:14px;height:14px;}
      .bk-addr{font-size:12px;} .bk-addr b{display:block;font-size:12.5px;}
      .bk-tbl{width:100%;border-collapse:collapse;font-size:12px;} .bk-tbl th{font-size:9.5px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600;text-align:left;padding:6px 6px;border-bottom:0.5px solid ${C.line};} .bk-tbl td{padding:4px 4px;border-bottom:0.5px solid rgba(0,0,0,.04);vertical-align:middle;} .bk-tbl input,.bk-tbl select{font:inherit;font-size:12px;border:0.5px solid rgba(0,0,0,.14);border-radius:6px;padding:5px 7px;width:100%;height:30px;background:#fff;} .bk-tbl td.r input{text-align:right;} .bk-tbl .rm{border:0;background:transparent;cursor:pointer;color:${C.dim};width:24px;height:24px;} .bk-tbl .rm svg{width:13px;height:13px;}
      .bk-tot{font-size:11.5px;color:${C.mute};margin-top:8px;display:flex;gap:16px;flex-wrap:wrap;} .bk-tot b{color:${C.ink};}
      .bk-note{background:rgba(153,0,51,.04);border:0.5px solid rgba(153,0,51,.14);border-left:3px solid ${C.wine};border-radius:10px;padding:9px 13px;font-size:11.5px;color:${C.ink};margin-bottom:12px;} .bk-note b{color:${C.wine};font-weight:600;} .bk-note.bad{background:#FCEBEB;border-color:rgba(226,75,74,.3);color:#8A1A1A;} .bk-note.ok{background:#F3FBD6;border-color:rgba(120,160,0,.3);color:#3E6B12;}
      .bk-empty{text-align:center;color:${C.mute};padding:40px 20px;font-size:12.5px;}
      /* the page: a third for the ask, two thirds for the journey, which stays put while the ask scrolls */
      .bk-split{display:grid;grid-template-columns:minmax(320px,1fr) 2fr;gap:12px;align-items:stretch;} .bk-split > .l{min-width:0;} .bk-split > .r{min-width:0;} .bk-split > .r > .bk-pin{position:sticky;top:10px;} @media(max-width:1100px){.bk-split{grid-template-columns:1fr;} .bk-split > .r > .bk-pin{position:static;}}
      .bk-split .bk-fact{grid-template-columns:1fr 1fr;} .bk-split .bk-pick .bk-g{grid-template-columns:1fr !important;padding-left:28px;}
      /* product tiles: what this supplier has shipped before, and open POs — a tap makes a line */
      .bk-tiles{border:0.5px solid ${C.line};border-radius:10px;padding:10px 12px;margin-bottom:12px;background:#FAFAF8;} .bk-tiles .th{display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap;margin-bottom:8px;} .bk-tiles .th b{font-size:11.5px;} .bk-tiles .th small{color:${C.dim};font-size:10.5px;} .bk-tiles input.q{font:inherit;font-size:11.5px;border:0.5px solid rgba(0,0,0,.18);border-radius:999px;padding:4px 10px;width:200px;background:#fff;}
      .bk-tiles .tabs{display:flex;gap:4px;margin-bottom:8px;} .bk-tiles .tabs button{font:inherit;font-size:11px;border:0.5px solid rgba(0,0,0,.14);background:#fff;border-radius:999px;padding:3px 10px;cursor:pointer;} .bk-tiles .tabs button.on{background:${C.ink};color:#fff;border-color:${C.ink};}
      .bk-tile-row{display:flex;flex-wrap:wrap;gap:6px;} .bk-tile{display:inline-flex;flex-direction:column;gap:1px;min-width:130px;max-width:220px;background:#fff;border:0.5px solid rgba(0,0,0,.14);border-radius:9px;padding:6px 10px;cursor:pointer;text-align:left;font:inherit;} .bk-tile:hover{border-color:${C.ink};} .bk-tile.on{border-color:${C.lime};background:#F8FFDA;} .bk-tile b{font-size:11.5px;font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;} .bk-tile small{font-size:10px;color:${C.dim};white-space:nowrap;overflow:hidden;text-overflow:ellipsis;} .bk-tile.po{border-style:dashed;} .bk-tile.po b{color:${C.wine};}
      .bk-tiles .sec{font-size:9.5px;letter-spacing:.08em;text-transform:uppercase;color:${C.dim};font-weight:600;margin:8px 0 5px;}
      /* the product shelf */
      .bk-shelf{display:grid;grid-template-columns:repeat(auto-fill,minmax(150px,1fr));gap:8px;} .bk-sh{position:relative;display:flex;flex-direction:column;background:#fff;border:0.5px solid rgba(0,0,0,.12);border-radius:10px;overflow:hidden;cursor:pointer;text-align:left;font:inherit;padding:0;transition:transform .15s,box-shadow .15s;} .bk-sh:hover{transform:translateY(-2px);box-shadow:0 8px 20px rgba(0,0,0,.08);border-color:${C.ink};} .bk-sh.on{border-color:${C.lime};box-shadow:inset 0 0 0 1.5px ${C.lime};}
      .bk-sh .ph{height:84px;background:#F2F2F0;display:flex;align-items:center;justify-content:center;color:${C.faint};overflow:hidden;} .bk-sh .ph img{width:100%;height:100%;object-fit:cover;} .bk-sh .ph svg{width:26px;height:26px;stroke:${C.faint};fill:none;stroke-width:1.5;stroke-linecap:round;stroke-linejoin:round;}
      .bk-sh .bd{padding:7px 9px 8px;display:flex;flex-direction:column;gap:2px;} .bk-sh b{font-size:11.5px;font-weight:600;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;} .bk-sh small{font-size:10px;color:${C.dim};white-space:nowrap;overflow:hidden;text-overflow:ellipsis;} .bk-sh .n{position:absolute;top:6px;right:6px;min-width:22px;height:22px;border-radius:999px;background:${C.ink};color:#fff;font-size:10.5px;font-weight:700;display:flex;align-items:center;justify-content:center;padding:0 6px;}
      .bk-sh.po .ph{background:rgba(153,0,51,.06);} .bk-sh.po .ph svg{stroke:${C.wine};} .bk-sh.po b{color:${C.wine};}
      .bk-chips{display:flex;gap:5px;flex-wrap:wrap;margin:0 0 8px;} .bk-chips button{font:inherit;font-size:11px;border:0.5px solid rgba(0,0,0,.14);background:#fff;border-radius:999px;padding:3px 10px;cursor:pointer;} .bk-chips button.on{background:${C.ink};color:#fff;border-color:${C.ink};}
      /* the catalogue panel */
      .bk-ctabs{display:flex;gap:4px;margin:8px 0 12px;} .bk-ctabs button{font:inherit;font-size:12px;font-weight:600;border:0.5px solid rgba(0,0,0,.14);background:#fff;border-radius:999px;padding:5px 12px;cursor:pointer;} .bk-ctabs button.on{background:${C.wine};color:#fff;border-color:${C.wine};}
      .bk-ctbl{width:100%;border-collapse:collapse;font-size:12px;} .bk-ctbl th{font-size:9.5px;text-transform:uppercase;letter-spacing:.05em;color:${C.dim};text-align:left;padding:6px 8px;border-bottom:0.5px solid ${C.line};} .bk-ctbl td{padding:6px 8px;border-bottom:0.5px solid rgba(0,0,0,.05);vertical-align:middle;} .bk-ctbl .ph{width:34px;height:34px;border-radius:6px;background:#F2F2F0;object-fit:cover;display:block;} .bk-ctbl span.ph svg{width:18px;height:18px;fill:none;stroke:${C.faint};stroke-width:1.5;stroke-linecap:round;stroke-linejoin:round;}
      .bk-drop{border:1.5px dashed rgba(0,0,0,.18);border-radius:10px;padding:14px;text-align:center;font-size:12px;color:${C.mute};background:#FAFAF8;} .bk-drop b{color:${C.wine};cursor:pointer;} .bk-drop input{display:none;}
      .bk-lines-pick{display:flex;flex-direction:column;gap:6px;max-height:300px;overflow:auto;border:0.5px solid ${C.line};border-radius:10px;padding:8px 10px;} .bk-lines-pick label{display:flex;gap:8px;align-items:center;font-size:12px;cursor:pointer;} .bk-lines-pick label span{color:${C.mute};font-size:11px;}
      .bk-ov{position:fixed;inset:0;background:rgba(20,8,12,.42);backdrop-filter:blur(1.5px);z-index:9700;display:flex;align-items:center;justify-content:center;padding:20px;} .bk-modal{background:#fff;border-radius:16px;width:min(680px,100%);max-height:92vh;overflow:auto;box-shadow:0 30px 80px rgba(0,0,0,.3);padding:20px 22px;position:relative;} .bk-modal h3{margin:0 0 10px;font-size:16px;font-weight:700;} .bk-modal .x{position:absolute;top:12px;right:12px;width:28px;height:28px;border-radius:8px;border:0.5px solid ${C.line};background:#fff;cursor:pointer;}
      .bk-alist{max-height:260px;overflow:auto;border:0.5px solid ${C.line};border-radius:10px;} .bk-aitem{padding:9px 12px;border-bottom:0.5px solid rgba(0,0,0,.04);cursor:pointer;font-size:12px;display:flex;justify-content:space-between;gap:8px;align-items:center;} .bk-aitem:hover{background:#FAFAF8;} .bk-aitem b{display:block;font-size:12.5px;} .bk-aitem .k{font-size:9.5px;color:${C.dim};text-transform:uppercase;letter-spacing:.06em;}
      .bk-fact{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;} .bk-fact div{background:${C.tint};border-radius:10px;padding:9px 12px;} .bk-fact .k{font-size:9.5px;letter-spacing:.08em;text-transform:uppercase;color:${C.mute};font-weight:600;} .bk-fact .v{font-size:14px;font-weight:600;margin-top:2px;} .bk-fact .v small{font-weight:400;color:${C.mute};font-size:11px;}
      .bk-ev{font-size:11px;color:${C.mute};padding:4px 0;border-bottom:0.5px solid rgba(0,0,0,.04);display:flex;gap:10px;} .bk-ev b{color:${C.ink};font-weight:500;}
      .bk-duty .bk-dt{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:10px;margin:4px 0 10px;} .bk-duty .bk-dt>div{background:#FAFAF8;border-radius:10px;padding:8px 10px;} .bk-duty .k{font-size:9px;letter-spacing:.08em;text-transform:uppercase;color:#8E8E93;font-weight:600;} .bk-duty .v{font-size:16px;font-weight:700;letter-spacing:-.01em;} .bk-duty small{display:block;font-size:10px;color:#8E8E93;} .bk-dtab{width:100%;border-collapse:collapse;font-size:11.5px;} .bk-dtab th{font-size:9px;letter-spacing:.06em;text-transform:uppercase;color:#8E8E93;text-align:left;padding:4px 6px;border-bottom:0.5px solid rgba(0,0,0,.1);} .bk-dtab td{padding:6px;border-bottom:0.5px solid rgba(0,0,0,.05);vertical-align:top;} .bk-dtab .n{text-align:right;white-space:nowrap;} .bk-dtab tr.miss td{color:#B08400;} .bk-dnotes{font-size:10.5px;color:#6E6E73;margin-top:8px;line-height:1.5;}
      .bk-price{background:#E6EEFF;border-radius:12px;padding:14px 16px;} .bk-price .v{font-size:24px;font-weight:700;letter-spacing:-.02em;} .bk-price .k{font-size:10px;letter-spacing:.08em;text-transform:uppercase;color:#1C4FA8;font-weight:600;}
      .bk-doc{display:grid;grid-template-columns:18px 1fr auto;gap:8px 10px;align-items:center;padding:7px 0;border-top:0.5px solid ${C.line};font-size:12px;} .bk-doc:first-of-type{border-top:0;} .bk-doc .ic{width:14px;height:16px;border:1.5px solid #8E8E93;border-radius:2px;position:relative;} .bk-doc .ic::before{content:'';position:absolute;left:3px;right:3px;top:4px;height:1.5px;background:#8E8E93;box-shadow:0 3px 0 #8E8E93;} .bk-doc.in .ic{border-color:${C.ink};background:${C.lime};} .bk-doc.in .ic::before{background:${C.ink};box-shadow:0 3px 0 ${C.ink};} .bk-doc.waived .ic{opacity:.4;} .bk-doc .nm{font-weight:600;color:${C.ink};} .bk-doc .nm small{font-weight:400;color:${C.dim};font-size:10.5px;margin-left:6px;} .bk-doc .st{color:${C.mute};font-size:11px;} .bk-doc .ac{display:flex;gap:6px;align-items:center;flex-wrap:wrap;justify-content:flex-end;} .bk-doc .ac a{color:${C.wine};font-weight:600;cursor:pointer;font-size:11px;} .bk-doc .ac label{font-size:11px;font-weight:600;color:${C.ink};border:0.5px solid ${C.ink};border-radius:999px;padding:2px 10px;cursor:pointer;background:#fff;} .bk-doc .ac label input{display:none;} .bk-doc .ac .x{font-size:11px;color:${C.dim};cursor:pointer;}
      .bk-docsup{font-size:11.5px;font-weight:600;color:${C.ink};margin:10px 0 2px;display:flex;justify-content:space-between;align-items:center;} .bk-docsup small{font-weight:500;color:${C.mute};} .bk-docbar{height:4px;border-radius:2px;background:#EBEBED;overflow:hidden;margin:6px 0 2px;} .bk-docbar i{display:block;height:100%;background:${C.lime};}
      .bk-int{background:#FAFAF8;border:0.5px solid ${C.line};border-left:3px solid ${C.wine};border-radius:12px;padding:12px 14px;} .bk-int .k{font-size:10px;letter-spacing:.08em;text-transform:uppercase;color:${C.wine};font-weight:600;margin-bottom:8px;display:flex;align-items:center;gap:8px;} .bk-int .k small{font-weight:500;letter-spacing:0;text-transform:none;color:${C.dim};font-size:10.5px;}
      .bk-def{font-size:11.5px;color:${C.mute};margin:-6px 0 14px;padding:8px 12px;border-left:3px solid ${C.wine};background:rgba(153,0,51,.03);border-radius:0 8px 8px 0;max-width:900px;} .bk-def b{color:${C.ink};font-weight:600;}
    `; document.head.appendChild(s);
  }

  // ── nav + route (capability gated) ──
  function injectNav() {
    if (el('nav-bookings')) { gateNav(); return; } const after = el('nav-products') || el('nav-map'); if (!after) return;
    const a = document.createElement('a'); a.className = 'pn-nav-item'; a.id = 'nav-bookings'; a.href = '#bookings'; a.textContent = 'Bookings'; a.style.display = 'none';
    a.onclick = (e) => { e.preventDefault(); window.show('#bookings'); }; after.insertAdjacentElement('afterend', a); gateNav();
  }
  function gateNav() {
    const a = el('nav-bookings'); if (!a) return; const caps = window.pinpointCaps; const role = window._pnRoleKey || document.body.getAttribute('data-pn-role') || '';
    const want = Array.isArray(caps) && caps.includes('bookings') && role !== 'org:supplier_auth' && !window.pinpointPartnerOps ? '' : 'none';
    if (a.style.display !== want) a.style.display = want;
    // Door-to-door clients collect rather than receive: the Receiving tab is where the forwarder records pickups.
    const rc = el('nav-receiving'); if (rc) { const pick = Array.isArray(caps) && caps.includes('pickup_receiving'); const txt = pick ? 'Pickups' : (rc.dataset.bkLabel || rc.textContent); if (!rc.dataset.bkLabel) rc.dataset.bkLabel = rc.textContent; if (rc.textContent !== txt) rc.textContent = txt; }
  }
  function section() { let s = el('page-bookings'); if (!s) { s = document.createElement('section'); s.id = 'page-bookings'; s.className = 'hidden'; s.style.display = 'none'; const main = document.querySelector('main.vo-wrap') || document.querySelector('main'); if (main) main.appendChild(s); } return s; }
  const PAGES = ['page-dashboard', 'page-intake', 'page-exec', 'page-receiving', 'page-reports', 'page-map', 'page-finance', 'page-d2d', 'page-elevate', 'page-uid-labels', 'page-flow', 'page-performance', 'page-simulator', 'page-products', 'page-pickups', 'page-shelf', 'page-insights'];
  function wrapRouter() {
    if (window.__bkRouted) return; window.__bkRouted = true; const orig = window.show;
    window.show = function (hash) {
      let h = String(hash || location.hash || '').trim(); if (h.startsWith('#/')) h = '#' + h.slice(2);
      if (/^#bookings/.test(h)) {
        PAGES.forEach(id => { const p = el(id); if (p) { p.classList.add('hidden'); p.style.display = 'none'; } }); if (typeof window.hideReceivingPage === 'function') { try { window.hideReceivingPage(); } catch (_) {} }
        if (location.hash !== h) history.replaceState(null, '', h);
        const s = section(); s.classList.remove('hidden'); s.style.display = 'block'; document.querySelectorAll('.pn-nav-item').forEach(x => x.classList.remove('active')); const n = el('nav-bookings'); if (n) n.classList.add('active');
        const m = h.match(/^#bookings\/(new|bk_[a-z0-9]+)/); st.isOpen = true; open(m ? m[1] : null).catch(e => console.error('[bookings] open failed', e)); return;
      }
      st.isOpen = false; const s = el('page-bookings'); if (s) { s.classList.add('hidden'); s.style.display = 'none'; } closeModal();
      if (typeof orig === 'function') return orig.apply(this, arguments);
    };
  }

  // ── data ──
  async function open(what) {
    styles(); section(); st.loading = true; st.err = null; render();
    try {
      if (!st.ref) st.ref = await req('/bookings/ports');
      const l = await req('/bookings'); st.list = l.bookings; st.internal = !!l.internal; st.enabled = true;
      if (what === 'new') { await loadAddresses(); st.form = blankForm(); st.open = null; }
      else if (what) { const r = await req('/bookings/' + what); st.open = r.booking; st.open.submit_errors = r.submit_errors; st.open.duty_estimate = r.duty_estimate || null; st.form = null; try { st.open.receiving = (await req('/bookings/' + what + '/receiving')).rows; } catch (_) {} try { st.open.docs = ['confirmed'].includes(st.open.status) || (st.open.documents && st.open.documents.required) ? await req('/bookings/' + what + '/documents') : null; } catch (_) { st.open.docs = null; } }
      else { st.open = null; st.form = null; }
    } catch (e) { st.err = e; if (e.status === 404) st.enabled = false; }
    st.loading = false; render();
  }
  S.open = open;
  async function loadAddresses() { try { st.addresses = (await req('/bookings/addresses')).addresses || []; } catch (_) { st.addresses = []; } }
  const blankForm = () => ({ mode: 'Sea', load_type: 'FCL', equipment: [{ size_ft: '40HQ', qty: 1 }], pickups: [{ id: 'p1', address: null, address_id: null, ready_date: '', ready_note: '', cartons: '', weight_kg: '', cbm: '' }], delivery: null, delivery_address_id: null, delivery_date: '', need_by_date: '', origin_port: '', dest_port: '', notes: '', lines: [blankLine('p1')], err: null, saving: false });
  const blankLine = (pid) => ({ id: 'l' + Math.random().toString(36).slice(2, 8), pickup_id: pid, po_number: '', sku_code: '', description: '', product_type: 'other', brand: '', units: '', cartons: '', weight_kg: '', cbm: '' });
  S.startNew = () => window.show('#bookings/new');
  function formFromBooking(b) { return { ...blankForm(), id: b.id, mode: b.mode, load_type: b.load_type || 'FCL', equipment: b.equipment && b.equipment.length ? b.equipment : [{ size_ft: '40HQ', qty: 1 }], pickups: b.pickups.map(p => ({ id: p.id, address: p.address, address_id: p.address_id, ready_date: p.ready_date || '', ready_note: p.ready_note || '', cartons: p.cartons ?? '', weight_kg: p.weight_kg ?? '', cbm: p.cbm ?? '' })), delivery: b.delivery, delivery_address_id: b.delivery_address_id, delivery_date: b.delivery_date || '', need_by_date: b.need_by_date || '', origin_port: b.origin_port || '', dest_port: b.dest_port || '', notes: b.notes || '', lines: b.lines.map(l => ({ id: l.id, pickup_id: l.pickup_id || (b.pickups[0] || {}).id, po_number: l.po_number || '', sku_code: l.sku_code || '', description: l.description || '', product_type: l.product_type || 'other', brand: l.brand || '', units: l.units ?? '', cartons: l.cartons ?? '', weight_kg: l.weight_kg ?? '', cbm: l.cbm ?? '' })) }; }

  // ── the canvas: the same picture on the form (live) and the booking page ──
  const portLL = (code) => (st.ref && st.ref.port_ll && st.ref.port_ll[String(code || '').toUpperCase()]) || null;
  const addrLL = (a, fresh) => { const f = fresh && a && a.id && fresh[a.id]; const src = f && f.lat != null ? f : a; return src && src.lat != null && src.lng != null ? [Number(src.lng), Number(src.lat)] : null; };
  const addrPrec = (a, fresh) => { const f = fresh && a && a.id && fresh[a.id]; return (f && f.precision) || (a && a.precision) || null; };
  function canvasModel(b, plan, fresh, today) {
    const book = Object.fromEntries((st.addresses || []).map(a => [a.id, a])); const look = (a) => a && a.id && book[a.id] ? { ...a, ...book[a.id] } : a;
    const pr = plan || {};
    return { mode: b.mode, load_type: b.load_type, today, plan: pr,
      pickups: (b.pickups || []).map((p, i) => { const a = look(p.address); return { id: p.address_id || (a && a.id) || null, name: a ? a.name : 'Pickup ' + (i + 1), ll: addrLL(a, fresh), precision: addrPrec(a, fresh), ready: p.ready_date, done: !!p.picked_up_at }; }),
      delivery: b.delivery ? (() => { const a = look(b.delivery); return { id: b.delivery_address_id || a.id || null, name: a.name, ll: addrLL(a, fresh), precision: addrPrec(a, fresh) }; })() : null,
      origin: pr.origin && pr.origin.ll ? pr.origin : (b.origin_port ? { code: b.origin_port, name: b.origin_port_name || b.origin_port, ll: portLL(b.origin_port) } : null),
      dest: pr.dest && pr.dest.ll ? pr.dest : (b.dest_port ? { code: b.dest_port, name: b.dest_port_name || b.dest_port, ll: portLL(b.dest_port) } : null) };
  }
  async function moveAddress(id, ll) {
    try { const r = await req('/bookings/addresses/' + id, { method: 'PUT', body: JSON.stringify({ lat: ll.lat, lng: ll.lng }) }); const i = st.addresses.findIndex(a => a.id === id); if (i >= 0) st.addresses[i] = r.address; else st.addresses.push(r.address); if (st.open) await paintDetailCanvas(st.open); else if (st.form) paintPreview(true); }
    catch (e) { alert('Could not save the new spot: ' + e.message); }
  }
  let _prevT = null, _prevKey = '';
  function paintPreview(force) {
    const host = el('bk-canvas'), stripEl = el('bk-strip'), boxEl = el('bk-boxes'); if (!host || !st.form || !window.BookingCanvas) return;
    clearTimeout(_prevT); _prevT = setTimeout(async () => {
      const f = readForm(); const body = payload(f, false); const key = JSON.stringify(body); if (!force && key === _prevKey) return; _prevKey = key;
      let plan = null, util = null, duty = null; try { const r = await req('/bookings/preview', { method: 'POST', body: key }); plan = r.plan; util = r.utilisation; duty = r.duty_estimate || null; } catch (_) {}
      const b = { mode: f.mode, load_type: f.load_type, pickups: f.pickups.map(p => ({ address: p.address, address_id: p.address_id, ready_date: p.ready_date })), delivery: f.delivery, delivery_address_id: f.delivery_address_id, origin_port: f.origin_port, dest_port: f.dest_port };
      if (host.isConnected) BookingCanvas.draw(host, canvasModel(b, plan, null, null), { onMove: moveAddress, height: Math.max(340, Math.min(520, Math.round(host.clientWidth * 0.48))) });
      if (stripEl) { stripEl.innerHTML = BookingCanvas.strip(plan, null, { switchable: true }); const sw = stripEl.querySelector('[data-act="switch-mode"]'); if (sw) sw.onclick = () => switchMode(sw.getAttribute('data-mode'), sw.getAttribute('data-o'), sw.getAttribute('data-d')); } if (boxEl) boxEl.innerHTML = BookingCanvas.boxes(util); const dEl = el('bk-duty'); if (dEl) dEl.innerHTML = dutyCard(duty, null);
    }, force ? 0 : 350);
  }
  async function paintDetailCanvas(b) {
    const host = el('bk-canvas'), stripEl = el('bk-strip'), boxEl = el('bk-boxes'); if (!host || !window.BookingCanvas) return;
    let r = null; try { r = await req('/bookings/' + b.id + '/plan'); } catch (_) {}
    if (!st.addresses.length) await loadAddresses();
    if (host.isConnected) BookingCanvas.draw(host, canvasModel(b, r && r.plan, r && r.addresses, null), { onMove: moveAddress, height: Math.max(340, Math.min(520, Math.round(host.clientWidth * 0.48))) });
    if (stripEl) stripEl.innerHTML = BookingCanvas.strip(r && r.plan, null, { documents: b.documents }); if (boxEl) boxEl.innerHTML = BookingCanvas.boxes(r && r.utilisation);
  }
  // the strip's "Switch to air": same ask, the other mode, the sister ports
  function switchMode(mode, o, d) { const f = readForm(); f.mode = mode; f.load_type = mode === 'Sea' ? 'FCL' : null; f.equipment = mode === 'Sea' ? (f.equipment.length ? f.equipment : [{ size_ft: '40HQ', qty: 1 }]) : []; f.origin_port = o || ''; f.dest_port = d || ''; render(); }
  // split: part of this booking (or all of it, for a second delivery) becomes its own draft
  function splitModal(b) {
    closeModal(); const other = b.mode === 'Air' ? 'Sea' : 'Air'; let mode = other;
    const ov = document.createElement('div'); ov.className = 'bk-ov'; ov.id = 'bk-ov';
    const paint = () => { ov.innerHTML = `<div class="bk-modal"><button class="x" data-x>${ICON.x}</button><h3>Split ${esc(b.ref)}</h3>
      <div style="font-size:12px;color:${C.mute};margin-bottom:12px">One booking is one mode and one delivery. Tick the lines that go separately — they move to a new draft you can finish and submit. Tick nothing to copy every line (a second delivery of the same goods).</div>
      <div style="display:flex;gap:10px;align-items:center;margin-bottom:12px"><span style="font-size:10px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600">Goes by</span><div class="bk-seg">${[['Sea', ICON.ship], ['Air', ICON.plane]].map(([m, ic]) => `<button data-m="${m}" class="${mode === m ? 'on' : ''}">${ic}${m}</button>`).join('')}</div>${mode !== b.mode ? `<span style="font-size:11px;color:${C.mute}">ports switch to the ${mode === 'Air' ? 'airports' : 'seaports'} for the same places</span>` : ''}</div>
      <div class="bk-lines-pick">${b.lines.map(l => `<label><input type="checkbox" data-line="${esc(l.id)}"> <b>${esc(l.description || l.sku_code || l.po_number || 'line')}</b><span>${esc([l.po_number, l.sku_code].filter(Boolean).join(' · '))} · ${nf(l.units)} u${l.cbm ? ' · ' + Number(l.cbm).toFixed(2) + ' cbm' : ''}</span></label>`).join('') || '<div class="bk-empty">No lines yet — the whole booking is copied.</div>'}</div>
      <div style="display:flex;gap:8px;align-items:center;margin-top:14px"><button class="bk-btn wine" data-go>Create the draft</button><button class="bk-btn ghost" data-x>Keep as is</button><span id="bk-split-err" style="font-size:11.5px;color:${C.red}"></span></div></div>`;
      ov.querySelectorAll('[data-x]').forEach(x => x.onclick = closeModal); ov.querySelectorAll('[data-m]').forEach(x => x.onclick = () => { const keep = [...ov.querySelectorAll('[data-line]:checked')].map(c => c.getAttribute('data-line')); mode = x.getAttribute('data-m'); paint(); keep.forEach(id => { const c = ov.querySelector(`[data-line="${id}"]`); if (c) c.checked = true; }); });
      ov.querySelector('[data-go]').onclick = async () => { const ids = [...ov.querySelectorAll('[data-line]:checked')].map(c => c.getAttribute('data-line')); try { const r = await req('/bookings/' + b.id + '/split', { method: 'POST', body: JSON.stringify({ mode, line_ids: ids }) }); closeModal(); window.show('#bookings/' + r.booking.id); } catch (e) { el('bk-split-err').textContent = e.message || 'Could not split'; } }; };
    paint(); document.body.appendChild(ov);
  }
  // ── purchase orders: upload a spreadsheet, see what it understood, then write it ──
  function ordersModal() {
    closeModal(); const ov = document.createElement('div'); ov.className = 'bk-ov'; ov.id = 'bk-ov'; let state = { stage: 'pick', rows: null, name: '', preview: null, err: '', busy: false, open: null, result: null };
    const fmt = (n) => n == null ? '—' : Number(n).toLocaleString();
    const paint = () => { ov.innerHTML = `<div class="bk-modal" style="max-width:760px"><button class="x" data-x>${ICON.x}</button><h3>Purchase orders</h3>
      <div style="font-size:12px;color:${C.mute};margin-bottom:12px">Upload the POs you expect to ship — any spreadsheet with a PO number, supplier, SKU or description, quantity and ready date; column names do not have to match. Each PO then appears as a tile on the booking form, and its lines are tracked through the transit.</div>
      ${state.stage === 'pick' ? `<div style="display:flex;gap:10px;align-items:center;flex-wrap:wrap"><label class="bk-btn ink" style="cursor:pointer">Choose a file<input type="file" accept=".xlsx,.xls,.csv" data-file style="display:none"></label><span style="font-size:11px;color:${C.dim}">.xlsx or .csv · first sheet · one row per PO × SKU</span></div>
        ${state.open ? `<div style="margin-top:16px"><div style="font-size:10px;letter-spacing:.08em;text-transform:uppercase;color:${C.dim};font-weight:600;margin-bottom:6px">Open purchase orders · ${state.open.pos.length}</div>${state.open.pos.length ? `<table class="bk-tbl"><thead><tr><th>PO</th><th>Supplier</th><th>Ready</th><th class="r">Units</th><th class="r">Lines</th></tr></thead><tbody>${state.open.pos.slice(0, 40).map(p => `<tr><td><b>${esc(p.po_number)}</b></td><td>${esc(p.supplier_name || '—')}${p.address_id ? '' : ' <span style="color:' + C.amber + '" title="not in the address book">•</span>'}</td><td>${dmy(p.cargo_ready_date)}</td><td class="r">${fmt(p.units)}</td><td class="r">${p.lines.length}</td></tr>`).join('')}</tbody></table>` : `<div class="bk-empty" style="padding:14px">None open — everything uploaded is on a booking.</div>`}</div>` : ''}`
      : state.stage === 'preview' ? `<div style="font-size:12px"><b>${esc(state.name)}</b> · ${fmt(state.preview.rows)} rows → <b>${fmt(state.preview.lines.length)}</b> lines on <b>${state.preview.pos}</b> PO${state.preview.pos === 1 ? '' : 's'} · ${fmt(state.preview.units)} units${state.preview.replacing.length ? ` · replaces ${state.preview.replacing.length} PO${state.preview.replacing.length === 1 ? '' : 's'} already uploaded (${esc(state.preview.replacing.slice(0, 4).join(', '))}${state.preview.replacing.length > 4 ? '…' : ''})` : ''}</div>
        <div style="font-size:11px;color:${C.dim};margin:6px 0 10px">columns read: ${Object.entries(state.preview.columns).map(([k, v]) => `<span style="white-space:nowrap">${esc(k.replace('_', ' '))} ← <b>${esc(v)}</b></span>`).join(' · ')}</div>
        ${state.preview.problems.length ? `<div class="bk-note${state.preview.problems.some(p => p.level === 'stop') ? ' bad' : ''}" style="margin-bottom:10px">${state.preview.problems.map(p => `<div>${esc(p.message)}</div>`).join('')}</div>` : ''}
        <div style="max-height:300px;overflow:auto"><table class="bk-tbl"><thead><tr><th>PO</th><th>Supplier</th><th>Ready</th><th>SKU</th><th>Description</th><th class="r">Units</th><th class="r">Ctns</th><th class="r">cbm</th></tr></thead><tbody>${state.preview.lines.slice(0, 200).map(l => `<tr><td><b>${esc(l.po_number)}</b></td><td>${esc(l.supplier_name || '—')}${l.unmatched_supplier ? ' <span style="color:' + C.amber + '" title="not in the address book">•</span>' : ''}</td><td>${dmy(l.cargo_ready_date)}</td><td>${esc(l.sku_code || '')}</td><td>${esc(l.description || '')}</td><td class="r">${fmt(l.units)}</td><td class="r">${fmt(l.cartons)}</td><td class="r">${l.cbm != null ? Number(l.cbm).toFixed(2) : '—'}</td></tr>`).join('')}</tbody></table></div>
        <div style="display:flex;gap:8px;align-items:center;margin-top:12px"><button class="bk-btn wine" data-go ${state.preview.problems.some(p => p.level === 'stop') || state.busy ? 'disabled' : ''}>${state.busy ? 'Uploading…' : 'Upload these'}</button><button class="bk-btn ghost" data-back>Choose another file</button><span style="font-size:11.5px;color:${C.red}">${esc(state.err)}</span></div>`
      : `<div class="bk-note" style="margin-bottom:10px"><b>Uploaded.</b> ${fmt(state.result.lines)} lines on ${state.result.pos} PO${state.result.pos === 1 ? '' : 's'} · ${fmt(state.result.units)} units · ${state.result.products_learned} product${state.result.products_learned === 1 ? '' : 's'} learned.</div>${state.result.problems.length ? `<div style="font-size:11px;color:${C.mute}">${state.result.problems.map(p => `<div>${esc(p.message)}</div>`).join('')}</div>` : ''}<div style="margin-top:12px;display:flex;gap:8px"><button class="bk-btn ink" data-new>Start a booking from them</button><button class="bk-btn ghost" data-x>Close</button></div>`}
      ${state.err && state.stage === 'pick' ? `<div style="font-size:11.5px;color:${C.red};margin-top:10px">${esc(state.err)}</div>` : ''}</div>`;
      ov.querySelectorAll('[data-x]').forEach(x => x.onclick = closeModal); ov.onclick = (e) => { if (e.target === ov) closeModal(); };
      const fi = ov.querySelector('[data-file]'); if (fi) fi.onchange = async () => { const file = fi.files && fi.files[0]; if (!file) return; state.name = file.name; state.err = '';
        try { const rows = await readSheet(file); if (!rows.length) throw new Error('No rows found in the first sheet.'); state.rows = rows; state.preview = await req('/bookings/pos/preview', { method: 'POST', body: JSON.stringify({ rows }) }); state.stage = 'preview'; } catch (e) { state.err = e.message || 'Could not read the file'; } paint(); };
      const back = ov.querySelector('[data-back]'); if (back) back.onclick = () => { state.stage = 'pick'; state.err = ''; paint(); };
      const go = ov.querySelector('[data-go]'); if (go) go.onclick = async () => { state.busy = true; paint(); try { state.result = await req('/bookings/pos', { method: 'POST', body: JSON.stringify({ rows: state.rows }) }); state.stage = 'done'; cat.all = null; } catch (e) { state.err = e.message || 'Upload failed'; state.busy = false; } paint(); };
      const nw = ov.querySelector('[data-new]'); if (nw) nw.onclick = () => { closeModal(); window.show('#bookings/new'); };
    };
    paint(); document.body.appendChild(ov); req('/bookings/pos?open=1').then(o => { state.open = o; if (state.stage === 'pick') paint(); }).catch(() => {});
  }
  // ── the catalogue: products, suppliers, purchase orders, templates — one front door ──
  const CAT_TABS = [['products', 'Products'], ['suppliers', 'Suppliers'], ['pos', 'Purchase orders'], ['templates', 'Templates']];
  async function cataloguePanel(tab) {
    closeModal(); const ov = document.createElement('div'); ov.className = 'bk-ov'; ov.id = 'bk-ov'; const S = { tab: tab || 'products', q: '', products: null, suppliers: null, pos: null, templates: null, msg: '', err: '', busy: false, result: null };
    const dl = (kind) => `<a href="${apiBase()}/bookings/templates/${kind}" data-dl="${kind}" style="font-size:11.5px;font-weight:600;color:${C.wine}">Download template</a>`;
    const drop = (kind, what) => `<div class="bk-drop" data-drop="${kind}">Drop a .csv or .xlsx here, or <label><b>choose a file</b><input type="file" accept=".csv,.xlsx,.xls" data-file="${kind}"></label> — ${what}. Any column order; headers are matched by name. ${dl(kind)}</div>`;
    const paint = () => {
      const q = S.q.toLowerCase(); let body = '';
      if (S.tab === 'products') { const rows = (S.products || []).filter(p => !q || [p.sku_code, p.description, p.brand, p.supplier_name, p.type_label].some(v => v && String(v).toLowerCase().includes(q)));
        body = `${drop('products', 'SKU, description, category, brand, supplier, units per carton, carton kg, carton cbm, HS code, unit value')}<div style="display:flex;justify-content:space-between;align-items:center;margin:12px 0 6px"><input class="q" placeholder="find a product" value="${esc(S.q)}" data-q style="font:inherit;font-size:12px;border:0.5px solid rgba(0,0,0,.18);border-radius:999px;padding:5px 10px;width:240px"><small style="color:${C.dim}">${rows.length} of ${(S.products || []).length} · a photo makes the shelf visual</small></div>
          <div style="max-height:52vh;overflow:auto"><table class="bk-ctbl"><thead><tr><th></th><th>SKU</th><th>Description</th><th>Category</th><th>Supplier</th><th class="r">Per carton</th><th>HS</th><th></th></tr></thead><tbody>${rows.map(p => `<tr><td>${p.photo_url ? `<img class="ph" src="${esc(p.photo_url)}" alt="">` : `<span class="ph" style="display:flex;align-items:center;justify-content:center;color:${C.faint}">${glyph(p.product_type)}</span>`}</td><td><b>${esc(p.sku_code || '—')}</b></td><td>${esc(p.description || '')}</td><td>${esc(p.type_label || '')}</td><td>${esc(p.supplier_name || '')}</td><td class="r">${p.units_per_carton ? nf(Math.round(p.units_per_carton)) + ' u' : '—'}${p.kg_per_carton ? ' · ' + Math.round(p.kg_per_carton * 10) / 10 + ' kg' : ''}${p.cbm_per_carton ? ' · ' + Math.round(p.cbm_per_carton * 1000) / 1000 + ' cbm' : ''}</td><td>${esc(p.hs_code || '')}</td><td style="text-align:right;white-space:nowrap"><label style="font-size:11px;font-weight:600;color:${C.ink};border:0.5px solid ${C.ink};border-radius:999px;padding:3px 9px;cursor:pointer">${p.photo_url ? 'Replace photo' : 'Add photo'}<input type="file" accept="image/*" data-photo="${esc(p.id)}" style="display:none"></label></td></tr>`).join('') || `<tr><td colspan="8" style="color:${C.dim};text-align:center;padding:18px">No products yet — upload a file, or make a booking: every line teaches the catalogue.</td></tr>`}</tbody></table></div>`; }
      else if (S.tab === 'suppliers') { const rows = (S.suppliers || []).filter(a => !q || [a.name, a.company, a.city, a.country, a.contact_email].some(v => v && String(v).toLowerCase().includes(q)));
        body = `${drop('suppliers', 'name, address, city, country, contact name, e-mail, phone')}<div style="display:flex;justify-content:space-between;align-items:center;margin:12px 0 6px"><input class="q" placeholder="find a supplier" value="${esc(S.q)}" data-q style="font:inherit;font-size:12px;border:0.5px solid rgba(0,0,0,.18);border-radius:999px;padding:5px 10px;width:240px"><span style="display:flex;gap:10px;align-items:center"><small style="color:${C.dim}">${rows.length} pickup address${rows.length === 1 ? '' : 'es'} · the e-mail is where the document link goes</small><button class="bk-btn ghost sm" data-act="addresses-from-cat">Address book</button></span></div>
          <div style="max-height:52vh;overflow:auto"><table class="bk-ctbl"><thead><tr><th>Supplier</th><th>Where</th><th>Contact</th><th>E-mail</th><th>Products</th></tr></thead><tbody>${rows.map(a => `<tr><td><b>${esc(a.name)}</b>${a.company ? `<br><small style="color:${C.dim}">${esc(a.company)}</small>` : ''}</td><td>${esc([a.line1, a.city, a.country].filter(Boolean).join(', '))}${a.precision === 'city' || a.precision === 'area' ? ` <small style="color:#B08400">· city-level pin</small>` : ''}</td><td>${esc([a.contact_name, a.contact_phone].filter(Boolean).join(' · '))}</td><td>${a.contact_email ? esc(a.contact_email) : `<span style="color:#B08400;font-weight:600">none — add one for document links</span>`}</td><td>${nf((S.products || []).filter(p => p.address_id === a.id).length)}</td></tr>`).join('') || `<tr><td colspan="5" style="color:${C.dim};text-align:center;padding:18px">No suppliers yet — upload a file or add them in the address book.</td></tr>`}</tbody></table></div>`; }
      else if (S.tab === 'pos') { const rows = (S.pos || []).filter(p => !q || p.po_number.toLowerCase().includes(q) || (p.supplier_name || '').toLowerCase().includes(q));
        body = `${drop('pos', 'PO number, supplier, goods-ready date, SKU, description, units, cartons, kg, cbm, value')}<div style="display:flex;justify-content:space-between;align-items:center;margin:12px 0 6px"><input class="q" placeholder="find a PO" value="${esc(S.q)}" data-q style="font:inherit;font-size:12px;border:0.5px solid rgba(0,0,0,.18);border-radius:999px;padding:5px 10px;width:240px"><small style="color:${C.dim}">${rows.filter(p => !p.booking_ref).length} open · ${rows.filter(p => p.booking_ref).length} booked</small></div>
          <div style="max-height:52vh;overflow:auto"><table class="bk-ctbl"><thead><tr><th>PO</th><th>Supplier</th><th>Ready</th><th class="r">Units</th><th>Lines</th><th>Booking</th></tr></thead><tbody>${rows.map(p => `<tr><td><b>${esc(p.po_number)}</b></td><td>${esc(p.supplier_name || '')}</td><td>${dmy(p.cargo_ready_date)}</td><td class="r">${nf(p.units)}</td><td>${p.lines.length}</td><td>${p.booking_ref ? esc(p.booking_ref) : `<span style="color:${C.dim}">open</span>`}</td></tr>`).join('') || `<tr><td colspan="6" style="color:${C.dim};text-align:center;padding:18px">No purchase orders yet.</td></tr>`}</tbody></table></div>`; }
      else { body = `<div style="font-size:12.5px;color:${C.mute};margin-bottom:12px">Three files cover everything the bookings flow needs. Each template has the headers Pinpoint reads and one example row; any column order works, extra columns are ignored.</div><div style="display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px">${(S.templates || []).map(t => `<div style="border:0.5px solid ${C.line};border-radius:12px;padding:14px 16px;background:#FAFAF8"><b style="font-size:13px;text-transform:capitalize">${esc(t.name.replace(/_/g, ' '))}</b><div style="font-size:11px;color:${C.mute};margin:6px 0 10px;line-height:1.5">${t.headers.map(esc).join(' · ')}</div>${dl(t.kind)}</div>`).join('')}</div>`; }
      ov.innerHTML = `<div class="bk-modal" style="max-width:980px"><button class="x" data-x>${ICON.x}</button><h3>Catalogue <small style="font-weight:400;color:${C.dim};font-size:11px;margin-left:8px">products, suppliers and purchase orders — what a booking is made of</small></h3>
        <div class="bk-ctabs">${CAT_TABS.map(([k, l]) => `<button type="button" data-ctab="${k}" class="${S.tab === k ? 'on' : ''}">${l}</button>`).join('')}</div>
        ${S.err ? `<div class="bk-note" style="margin-bottom:10px;color:${C.red}">${esc(S.err)}</div>` : ''}${S.msg ? `<div class="bk-note ok" style="margin-bottom:10px">${esc(S.msg)}</div>` : ''}${S.busy ? `<div style="font-size:12px;color:${C.mute};margin-bottom:10px">Working…</div>` : ''}
        ${body}</div>`;
      ov.querySelector('[data-x]').onclick = closeModal; ov.onclick = (e) => { if (e.target === ov) closeModal(); };
      ov.querySelectorAll('[data-ctab]').forEach(b => b.onclick = () => { S.tab = b.getAttribute('data-ctab'); S.q = ''; S.msg = ''; S.err = ''; paint(); });
      const qi = ov.querySelector('[data-q]'); if (qi) qi.oninput = () => { S.q = qi.value; const at = qi.selectionStart; paint(); const n = ov.querySelector('[data-q]'); n.focus(); try { n.setSelectionRange(at, at); } catch (_) {} };
      ov.querySelectorAll('[data-dl]').forEach(a => a.onclick = async (e) => { e.preventDefault(); try { const t = await tok(); const h = {}; if (t) h.Authorization = 'Bearer ' + t; if (window.pinpointClient) h['x-pinpoint-client'] = window.pinpointClient; const r = await fetch(a.href, { headers: h }); if (!r.ok) throw new Error('HTTP ' + r.status); const blob = await r.blob(); const u = URL.createObjectURL(blob); const l = document.createElement('a'); l.href = u; l.download = `pinpoint_${a.getAttribute('data-dl')}_template.csv`; document.body.appendChild(l); l.click(); l.remove(); setTimeout(() => URL.revokeObjectURL(u), 2000); } catch (err) { S.err = 'Could not download: ' + err.message; paint(); } });
      const upload = async (kind, file) => { S.busy = true; S.err = ''; S.msg = ''; paint(); try { const rows = await readSheet(file); if (!rows.length) throw new Error('No rows found in the first sheet.'); const path = kind === 'products' ? '/bookings/products/import' : kind === 'suppliers' ? '/bookings/addresses/import' : '/bookings/pos'; const r = await req(path, { method: 'POST', body: JSON.stringify({ rows }) });
          S.msg = kind === 'products' ? `${r.upserted} product${r.upserted === 1 ? '' : 's'} added or updated.` : kind === 'suppliers' ? `${r.created} supplier${r.created === 1 ? '' : 's'} added, ${r.updated} updated.` : `${r.pos} purchase order${r.pos === 1 ? '' : 's'}, ${r.lines} lines loaded.`; const warns = (r.problems || []).filter(p => p.level === 'warn').map(p => p.message); if (warns.length) S.msg += ' ' + warns.join(' ');
          cat.all = null; await load(); } catch (e) { S.err = e.message || String(e); } S.busy = false; paint(); };
      ov.querySelectorAll('[data-file]').forEach(i => i.onchange = () => { const f = i.files && i.files[0]; if (f) upload(i.getAttribute('data-file'), f); });
      ov.querySelectorAll('[data-drop]').forEach(d => { d.ondragover = (e) => { e.preventDefault(); d.style.borderColor = C.wine; }; d.ondragleave = () => { d.style.borderColor = ''; }; d.ondrop = (e) => { e.preventDefault(); d.style.borderColor = ''; const f = e.dataTransfer.files && e.dataTransfer.files[0]; if (f) upload(d.getAttribute('data-drop'), f); }; });
      ov.querySelectorAll('[data-photo]').forEach(i => i.onchange = async () => { const f = i.files && i.files[0]; if (!f) return; S.busy = true; paint(); try { const fd = new FormData(); fd.append('file', f, f.name); const t = await tok(); const h = {}; if (t) h.Authorization = 'Bearer ' + t; if (window.pinpointClient) h['x-pinpoint-client'] = window.pinpointClient; const r = await fetch(apiBase() + '/bookings/products/' + i.getAttribute('data-photo') + '/photo', { method: 'POST', headers: h, body: fd }); const j = await r.json().catch(() => ({})); if (!r.ok) throw new Error(j.message || j.error || 'HTTP ' + r.status); cat.all = null; await load(); S.msg = 'Photo saved.'; } catch (e) { S.err = e.message; } S.busy = false; paint(); });
      const ab = ov.querySelector('[data-act="addresses-from-cat"]'); if (ab) ab.onclick = () => { closeModal(); addressBook(); };
    };
    const load = async () => { const [p, a, o, t] = await Promise.all([req('/bookings/products').catch(() => ({ products: [] })), req('/bookings/addresses?kind=pickup').catch(() => ({ addresses: [] })), req('/bookings/pos').catch(() => ({ pos: [] })), req('/bookings/templates').catch(() => ({ templates: [] }))]); S.products = p.products || []; S.suppliers = a.addresses || []; S.pos = o.pos || []; S.templates = t.templates || []; };
    document.body.appendChild(ov); S.busy = true; paint(); try { await load(); } catch (e) { S.err = e.message; } S.busy = false; paint();
  }
  // read the first sheet of an .xlsx/.csv into row objects keyed by header (SheetJS is on the page; csv falls back to a split)
  function readSheet(file) {
    return new Promise((resolve, reject) => { const rd = new FileReader();
      rd.onerror = () => reject(new Error('Could not read the file'));
      rd.onload = () => { try {
        if (window.XLSX) { const wb = window.XLSX.read(rd.result, { type: 'array' }); const ws = wb.Sheets[wb.SheetNames[0]]; const rows = window.XLSX.utils.sheet_to_json(ws, { defval: '', raw: false }); return resolve(rows.map(r => { const o = {}; for (const [k, v] of Object.entries(r)) o[String(k).trim()] = v == null ? '' : String(v).trim(); return o; })); }
        if (/\.csv$/i.test(file.name)) { const text = new TextDecoder().decode(rd.result); const lines = text.replace(/^﻿/, '').split(/\r?\n/).filter(l => l.trim()); const split = (l) => l.split(',').map(x => x.trim().replace(/^"|"$/g, '')); const h = split(lines[0]); return resolve(lines.slice(1).map(l => { const c = split(l), o = {}; h.forEach((k, i) => o[k] = c[i] == null ? '' : c[i]); return o; })); }
        reject(new Error('Spreadsheet reader not available — save as .csv and try again.'));
      } catch (e) { reject(e); } };
      rd.readAsArrayBuffer(file); });
  }
  S.paintPreview = paintPreview; S.paintDetailCanvas = paintDetailCanvas; S.splitModal = splitModal; S.ordersModal = ordersModal;

  // ── paint ──
  function render() {
    const s = section();
    const head = `<div class="bk-head"><div><div class="bk-eyebrow">Bookings</div><div class="bk-h1">Ask once, <em>we move it</em></div><div class="bk-sub">Where to collect, where to deliver, what is in it and when it is ready. VelOzity prices and confirms; from then on it is a plan the whole of Pinpoint tracks.</div></div>
      <div style="display:flex;gap:8px;align-items:center;">${st.form || st.open ? `<button class="bk-btn ghost" data-act="list">All bookings</button>` : ''}<button class="bk-btn ghost" data-act="catalogue">Catalogue</button><button class="bk-btn ghost" data-act="addresses">Address book</button><button class="bk-btn ghost" data-act="orders" title="Upload purchase orders so bookings can start from them">Purchase orders</button><button class="bk-btn wine" data-act="new">${ICON.plus}New booking</button></div></div>
      <div class="bk-def"><b>One booking is one movement:</b> one mode (sea or air), one delivery address, one or more pickups, one or more containers. Goods going by both sea and air, or to two delivery addresses, are two bookings.</div>`;
    let body = '';
    if (st.enabled === false) body = `<div class="bk-empty">Bookings are not switched on for this client. Ask VelOzity.</div>`;
    else if (st.err) body = `<div class="bk-note bad">${esc(st.err.message || 'Could not load')}</div>`;
    else if (st.loading && !st.list) body = `<div class="bk-empty">Loading…</div>`;
    else if (st.form) body = formHtml(st.form);
    else if (st.open) body = detailHtml(st.open);
    else body = listHtml(st.list || []);
    s.innerHTML = `<div class="bk">${head}${body}</div>`; bind();
    if (st.form) paintPreview(true); else if (st.open) paintDetailCanvas(st.open);
  }
  S.render = render;

  function listHtml(list) {
    const groups = [['released', 'Price ready — accept to go ahead'], ['requested', 'Waiting on VelOzity'], ['quoted', 'Priced — not yet released'], ['draft', 'Drafts'], ['confirmed', 'Confirmed — in the plan'], ['cancelled', 'Cancelled']];
    const row = (b) => { const stp = STATUS[b.status] || STATUS.draft; const idx = STEPS.indexOf(b.status);
      return `<div class="bk-row" data-open="${esc(b.id)}"><div class="ref">${esc(b.ref)}<small>${esc(b.mode)}${b.load_type ? ' · ' + esc(b.load_type) : ''}${b.equipment && b.equipment.length ? ' · ' + esc(b.equipment.map(e => e.qty + '×' + e.size_ft).join(', ')) : ''}</small></div>
        <div class="d">${b.pickups_n} pickup${b.pickups_n === 1 ? '' : 's'} · ready <b>${dmy(b.goods_ready_date)}</b>${b.week_start ? ' · ' + esc(wk(b.week_start)) : ''}<br>${esc(b.delivery ? [b.delivery.name, b.delivery.city].filter(Boolean).join(', ') : 'delivery tbc')}${b.need_by_date ? ' by <b>' + dmy(b.need_by_date) + '</b>' : ''}</div>
        <div class="d">${nf(b.lines_n)} line${b.lines_n === 1 ? '' : 's'} · <b>${nf(b.units)}</b> units<br>${b.cartons ? nf(b.cartons) + ' ctn · ' : ''}${b.weight_kg ? nf(b.weight_kg) + ' kg · ' : ''}${b.cbm ? Number(b.cbm).toFixed(1) + ' cbm' : ''}</div>
        <div class="d">${b.price_amount != null ? `<b>USD ${nf(b.price_amount)}</b><br>${esc(b.price_note || 'price set')}` : b.status === 'requested' ? (b.revised_at ? 'changed · re-pricing' : 'pricing in progress') : ''}${st.internal && b.cost_amount != null ? `<br><span style="color:${C.wine}">cost ${nf(b.cost_amount)}</span>` : ''}</div>
        <div class="bk-steps">${STEPS.map((x, i) => `<i class="${b.status === 'cancelled' ? '' : i < idx ? 'on' : i === idx ? 'now' : ''}"></i>`).join('')}</div>
        <div style="text-align:right"><span class="bk-pill" style="color:${stp[1]};background:${stp[2]}">${stp[0]}</span>${b.documents && b.documents.required && b.status === 'confirmed' ? `<div style="font-size:10px;margin-top:4px;color:${b.documents.complete ? C.ink : C.mute}" title="supplier documents">docs ${b.documents.done}/${b.documents.required}</div>` : ''}</div></div>`; };
    if (!list.length) return `<div class="bk-empty">No bookings yet. <a data-act="new" style="color:${C.wine};font-weight:600;cursor:pointer">Make the first one</a> — it takes two minutes.</div>`;
    return groups.map(([k, l]) => { const rows = list.filter(b => b.status === k); return rows.length ? `<div class="bk-eyebrow" style="margin:14px 0 8px">${l} · ${rows.length}</div>${rows.map(row).join('')}` : ''; }).join('');
  }

  // ── the form ──
  function formHtml(f) {
    const ports = (st.ref && st.ref.ports && st.ref.ports[f.mode]) || []; const types = (st.ref && st.ref.product_types) || []; const equip = (st.ref && st.ref.equipment) || ['20GP', '40GP', '40HQ'];
    const addrBox = (a, pickKey, label) => a ? `<div class="bk-addr"><b>${esc(a.name)}</b>${esc(addrLine({ ...a, name: '' }).replace(/^, /, ''))}${a.contact_name ? `<div style="color:${C.mute}">${esc([a.contact_name, a.contact_phone].filter(Boolean).join(' · '))}</div>` : ''}</div><div style="margin-top:6px;display:flex;gap:6px"><button class="bk-btn ghost sm" data-pick="${pickKey}">Change</button></div>` : `<button class="bk-btn ghost" data-pick="${pickKey}">${ICON.pin}Choose ${label}</button>`;
    const sum = (k) => f.lines.reduce((a, l) => a + (Number(l[k]) || 0), 0);
    return `${f.err ? `<div class="bk-note bad">${esc(f.err)}</div>` : ''}
      <div class="bk-split"><div class="l">
      <div class="bk-card"><div class="t">How it moves</div>
        <div style="display:flex;gap:12px;align-items:center;flex-wrap:wrap">
          <div class="bk-seg">${[['Sea', ICON.ship], ['Air', ICON.plane]].map(([m, ic]) => `<button data-mode="${m}" class="${f.mode === m ? 'on' : ''}">${ic}${m}</button>`).join('')}</div>
          ${f.mode === 'Sea' ? `<div class="bk-seg">${[['FCL', 'Full container'], ['LCL', 'Shared container']].map(([m, l]) => `<button data-load="${m}" class="${f.load_type === m ? 'on' : ''}">${l}</button>`).join('')}</div>` : ''}
          ${f.mode === 'Sea' && f.load_type === 'FCL' ? `<div style="display:flex;gap:6px;align-items:center;flex-wrap:wrap">${f.equipment.map((e, i) => `<span style="display:inline-flex;gap:4px;align-items:center"><input type="number" min="1" value="${esc(e.qty)}" data-eq="${i}" data-k="qty" style="width:52px;height:34px;border:0.5px solid rgba(0,0,0,.18);border-radius:8px;padding:0 8px;font:inherit;font-size:12.5px"> ×
            <select data-eq="${i}" data-k="size_ft" style="height:34px;border:0.5px solid rgba(0,0,0,.18);border-radius:8px;font:inherit;font-size:12.5px;background:#fff">${equip.map(x => `<option ${e.size_ft === x ? 'selected' : ''}>${x}</option>`).join('')}</select>${f.equipment.length > 1 ? `<button class="bk-btn ghost sm" data-eqrm="${i}">${ICON.x}</button>` : ''}</span>`).join('')}<button class="bk-btn ghost sm" data-act="eqadd">${ICON.plus}size</button></div>` : ''}
        </div>
        <div class="bk-g g2" style="margin-top:12px">
          <label class="bk-f"><span>${f.mode === 'Air' ? 'From airport' : 'Port of loading'} <i style="font-style:normal;color:${C.faint}">optional</i></span><input list="bk-ports" data-f="origin_port" value="${esc(f.origin_port)}" placeholder="${f.mode === 'Air' ? 'SZX' : 'CNYTN'}" style="text-transform:uppercase"></label>
          <label class="bk-f"><span>${f.mode === 'Air' ? 'To airport' : 'Port of discharge'} <i style="font-style:normal;color:${C.faint}">optional</i></span><input list="bk-ports" data-f="dest_port" value="${esc(f.dest_port)}" placeholder="${f.mode === 'Air' ? 'SYD' : 'AUSYD'}" style="text-transform:uppercase"></label>
          <label class="bk-f"><span>Needed at destination by</span><input type="date" data-f="need_by_date" value="${esc(f.need_by_date)}"></label>
          <label class="bk-f"><span>Deliver to site by <i style="font-style:normal;color:${C.faint}">optional</i></span><input type="date" data-f="delivery_date" value="${esc(f.delivery_date)}"></label>
        </div><datalist id="bk-ports">${ports.map(([c, n]) => `<option value="${esc(c)}">${esc(n)}</option>`).join('')}</datalist>
      </div>
      <div class="bk-card"><div class="t">Pickups <small>where we collect, and the day the goods are ready</small></div>
        ${f.pickups.map((p, i) => `<div class="bk-pick"><span class="n">${i + 1}</span>${f.pickups.length > 1 ? `<button class="rm" data-prm="${i}" title="Remove">${ICON.x}</button>` : ''}
          <div class="bk-g" style="grid-template-columns:1.6fr 1fr 1fr;padding-left:28px"><div>${addrBox(p.address, 'p' + i, 'pickup address')}</div>
            <label class="bk-f"><span>Goods ready on</span><input type="date" data-pf="${i}" data-k="ready_date" value="${esc(p.ready_date)}"></label>
            <label class="bk-f"><span>Note for the driver <i style="font-style:normal;color:${C.faint}">optional</i></span><input data-pf="${i}" data-k="ready_note" value="${esc(p.ready_note)}" placeholder="dock 3, after 10am"></label></div></div>`).join('')}
        <button class="bk-btn ghost sm" data-act="padd">${ICON.plus}Another pickup</button>
      </div>
      <div class="bk-card"><div class="t">Deliver to</div><div style="display:grid;grid-template-columns:1fr auto;gap:12px;align-items:start"><div>${addrBox(f.delivery, 'd', 'delivery address')}</div></div></div>
      <div class="bk-card"><label class="bk-f"><span>Anything else</span><textarea data-f="notes" placeholder="fragile, stackable, palletised, documents to collect…">${esc(f.notes)}</textarea></label></div>
      </div><div class="r"><div class="bk-pin"><div class="bk-card"><div class="t">How it shapes up <small>live — the route, the dates we expect, and how full the containers are</small></div><div id="bk-canvas"></div><div id="bk-strip"></div><div id="bk-boxes"></div></div><div id="bk-duty"></div></div></div></div>
      <div class="bk-card"><div class="t">What is in it <small>one line per PO × SKU (or just a description) — units drive the plan; cartons, kg and cbm size the freight</small></div>
        ${tilesHtml(f)}
        <table class="bk-tbl"><thead><tr><th style="width:90px">PO</th><th style="width:110px">SKU</th><th>Description</th><th style="width:120px">Type</th><th style="width:100px">Brand</th><th style="width:78px" class="r">Units</th><th style="width:70px" class="r">Cartons</th><th style="width:70px" class="r">kg</th><th style="width:70px" class="r">cbm</th>${f.pickups.length > 1 ? '<th style="width:70px">From</th>' : ''}<th style="width:28px"></th></tr></thead><tbody>
          ${f.lines.map((l, i) => `<tr><td><input data-lf="${i}" data-k="po_number" value="${esc(l.po_number)}"></td><td><input data-lf="${i}" data-k="sku_code" value="${esc(l.sku_code)}"></td><td><input data-lf="${i}" data-k="description" value="${esc(l.description)}" placeholder="what it is"></td>
            <td><select data-lf="${i}" data-k="product_type">${types.map(t => `<option value="${t.key}" ${l.product_type === t.key ? 'selected' : ''}>${esc(t.label)}</option>`).join('')}</select></td><td><input data-lf="${i}" data-k="brand" value="${esc(l.brand)}"></td>
            <td class="r"><input type="number" min="0" data-lf="${i}" data-k="units" value="${esc(l.units)}"></td><td class="r"><input type="number" min="0" data-lf="${i}" data-k="cartons" value="${esc(l.cartons)}"></td><td class="r"><input type="number" min="0" step="0.1" data-lf="${i}" data-k="weight_kg" value="${esc(l.weight_kg)}"></td><td class="r"><input type="number" min="0" step="0.01" data-lf="${i}" data-k="cbm" value="${esc(l.cbm)}"></td>
            ${f.pickups.length > 1 ? `<td><select data-lf="${i}" data-k="pickup_id">${f.pickups.map((p, j) => `<option value="${p.id}" ${l.pickup_id === p.id ? 'selected' : ''}>#${j + 1}</option>`).join('')}</select></td>` : ''}<td><button class="rm" data-lrm="${i}">${ICON.x}</button></td></tr>`).join('')}
        </tbody></table>
        <div style="display:flex;justify-content:space-between;align-items:center;margin-top:8px;flex-wrap:wrap;gap:8px"><div style="display:flex;gap:6px"><button class="bk-btn ghost sm" data-act="ladd">${ICON.plus}Line</button><button class="bk-btn ghost sm" data-act="lpaste" title="Paste rows from a spreadsheet: PO, SKU, description, units, cartons, kg, cbm">Paste from spreadsheet</button></div>
          <div class="bk-tot"><span><b>${nf(sum('units'))}</b> units</span><span><b>${nf(sum('cartons'))}</b> cartons</span><span><b>${nf(Math.round(sum('weight_kg')))}</b> kg</span><span><b>${sum('cbm').toFixed(2)}</b> cbm</span></div></div>
      </div>
      <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap"><button class="bk-btn wine" data-act="submit" ${f.saving ? 'disabled' : ''}>${f.saving ? 'Sending…' : 'Submit booking'}</button><button class="bk-btn ghost" data-act="draft" ${f.saving ? 'disabled' : ''}>Save as draft</button><button class="bk-btn ghost" data-act="list">Cancel</button><span style="font-size:11px;color:${C.dim}">Submitting sends this to VelOzity. Your price appears here within ${promiseHrs()} hours; nothing moves until you have it.</span></div>`;
  }
  // ── product tiles ──
  // The catalogue is per pickup address: what that supplier has shipped before (packing known) and
  // its open PO lines. A tap on a product adds a line with the ratios; a tap on a PO adds its lines
  // with the quantities. Units typed afterwards fill cartons, kg and cbm from the last move.
  const cat = { all: null, loading: false, q: '', chip: 'all' };
  async function loadCatalog() {
    if (cat.all || cat.loading) return cat.all; cat.loading = true;
    try { const [p, o] = await Promise.all([req('/bookings/products'), req('/bookings/pos?open=1')]); cat.all = { products: p.products || [], pos: o.pos || [], categories: p.categories || [] }; } catch (_) { cat.all = { products: [], pos: [], categories: [] }; }
    cat.loading = false; return cat.all;
  }
  const GLYPH = { dress: '<path d="M8 3l4 3 4-3 2 6-3 2 2 10H7l2-10-3-2z"/>', top: '<path d="M8 4l4 2 4-2 4 4-3 2v11H7V10L4 8z"/>', knit: '<path d="M7 4l5 2 5-2 3 5-3 2v10H7V11L4 9z"/><path d="M9 14h6M9 17h6"/>', outerwear: '<path d="M7 4l5 1 5-1 4 5-3 2v11H6V11L3 9z"/><path d="M12 5v16"/>', bottoms: '<path d="M7 3h10l1 18h-5l-1-9-1 9H6z"/>', shoes: '<path d="M3 16l6-1 3-6 4 2 5 3v3H3z"/>', bag: '<rect x="4" y="8" width="16" height="12" rx="2"/><path d="M8 8V6a4 4 0 0 1 8 0v2"/>', accessory: '<circle cx="12" cy="12" r="7"/><circle cx="12" cy="12" r="2"/>', swim: '<path d="M4 15c2-2 4-2 6 0s4 2 6 0 4-2 6 0"/><path d="M8 5l4 5 4-5"/>', active: '<path d="M6 18l4-9 4 4 4-9"/>', other: '<rect x="4" y="4" width="16" height="16" rx="3"/><path d="M8 12h8"/>' };
  const glyph = (t) => `<svg viewBox="0 0 24 24" aria-hidden="true">${GLYPH[t] || GLYPH.other}</svg>`;
  S.glyph = glyph; S.catalogue = (tab) => cataloguePanel(tab || 'products');
  const lineKey = (l) => (l.sku_code || '').toUpperCase() || (l.description || '').toLowerCase();
  function tilesHtml(f) {
    const c = cat.all;
    if (!c) { loadCatalog().then(() => { if (st.form) render(); }); return `<div class="bk-tiles"><div class="th"><b>Your products</b><small>loading the catalogue…</small></div></div>`; }
    const q = cat.q.toLowerCase(); const onLines = f.lines.reduce((m, l) => { const k = lineKey(l); if (k) m[k] = (m[k] || 0) + (Number(l.units) || 0); return m; }, {}); const has = new Set(f.lines.map(lineKey).filter(Boolean));
    const prods = c.products.filter(p => (cat.chip === 'all' || p.product_type === cat.chip) && (!q || [p.sku_code, p.description, p.brand, p.supplier_name].some(v => v && String(v).toLowerCase().includes(q))));
    const pos = cat.chip === 'all' ? c.pos.filter(p => !q || p.po_number.toLowerCase().includes(q) || (p.supplier_name || '').toLowerCase().includes(q) || p.lines.some(l => [l.sku_code, l.description].some(v => v && String(v).toLowerCase().includes(q)))) : [];
    const counts = c.products.reduce((m, p) => { m[p.product_type] = (m[p.product_type] || 0) + 1; return m; }, {});
    const chips = `<div class="bk-chips"><button type="button" data-chip="all" class="${cat.chip === 'all' ? 'on' : ''}">All · ${c.products.length}</button>${c.categories.filter(x => counts[x.key]).map(x => `<button type="button" data-chip="${esc(x.key)}" class="${cat.chip === x.key ? 'on' : ''}">${esc(x.label)} · ${counts[x.key]}</button>`).join('')}</div>`;
    const poTiles = pos.map(p => { const all = p.lines.every(l => has.has(lineKey(l))); return `<button type="button" class="bk-sh po${all ? ' on' : ''}" data-po="${esc(p.po_number)}" title="adds every line of this PO with its quantities${p.supplier_name ? ' · pickup at ' + esc(p.supplier_name) : ''}"><div class="ph">${glyph('other').replace('<rect x="4" y="4" width="16" height="16" rx="3"/><path d="M8 12h8"/>', '<path d="M6 3h9l4 4v14H6zM15 3v4h4M9 12h6M9 16h6"/>')}</div><div class="bd"><b>PO ${esc(p.po_number)}</b><small>${nf(p.units)} u · ${p.lines.length} line${p.lines.length === 1 ? '' : 's'}${p.cargo_ready_date ? ' · ready ' + dmy(p.cargo_ready_date) : ''}</small><small>${esc(p.supplier_name || '')}</small></div>${all ? '<span class="n">✓</span>' : ''}</button>`; }).join('');
    const prodTiles = prods.map(p => { const u = onLines[lineKey(p)]; const on = has.has(lineKey(p)); return `<button type="button" class="bk-sh${on ? ' on' : ''}" data-prod="${esc(p.id)}" title="${esc(p.type_label || '')}${p.units_per_carton ? ' · ' + p.units_per_carton + ' per carton' : ''}${p.last_moved ? ' · last moved ' + dmy(p.last_moved) : ''} · tap to add${on ? ', again to add the last quantity' : ''}"><div class="ph">${p.photo_url ? `<img src="${esc(p.photo_url)}" alt="">` : glyph(p.product_type)}</div><div class="bd"><b>${esc(p.description || p.sku_code)}</b><small>${esc([p.sku_code, p.brand].filter(Boolean).join(' · ') || p.type_label || '')}</small><small>${esc(p.supplier_name || '')}${p.units_moved ? ' · last ' + nf(Math.round(p.units_moved / Math.max(1, p.moves))) + ' u' : ''}</small></div>${u ? `<span class="n">${nf(u)}</span>` : ''}</button>`; }).join('');
    return `<div class="bk-tiles"><div class="th"><b>Your products <small>tap to add a line; a product from another supplier adds that pickup too · cartons, kg and cbm fill from the last move</small></b><span style="display:flex;gap:8px;align-items:center"><input class="q" placeholder="find a product, PO or supplier" value="${esc(cat.q)}" data-cq><button type="button" class="bk-btn ghost sm" data-act="catalogue">Catalogue</button></span></div>${chips}
      ${pos.length ? `<div class="sec">Open purchase orders</div><div class="bk-shelf">${poTiles}</div>` : ''}
      ${prods.length ? `<div class="sec">${cat.chip === 'all' ? 'Products' : esc((c.categories.find(x => x.key === cat.chip) || {}).label || 'Products')}</div><div class="bk-shelf">${prodTiles}</div>` : (c.products.length ? `<div style="font-size:11px;color:${C.dim}">No match.</div>` : `<div style="font-size:11px;color:${C.dim}">No products yet — <span data-act="catalogue" style="color:${C.wine};font-weight:600;cursor:pointer">upload products, suppliers or purchase orders</span>, or just type the lines: the first booking teaches the catalogue.</div>`)}</div>`;
  }
  // the pickup for a product: its supplier's address if it is on the booking, else add that supplier as a pickup
  function pickupFor(f, p) {
    let pk = p.address_id ? f.pickups.find(x => x.address_id === p.address_id) : null; if (pk) return pk;
    if (p.address_id) { const a = st.addresses.find(x => x.id === p.address_id); if (a) { const empty = f.pickups.find(x => !x.address_id); if (empty) { empty.address_id = a.id; empty.address = a; return empty; } pk = { id: 'p' + Math.random().toString(36).slice(2, 7), address: a, address_id: a.id, ready_date: '', ready_note: '', cartons: '', weight_kg: '', cbm: '' }; f.pickups.push(pk); return pk; } }
    return f.pickups[0];
  }
  const ratioOf = (p) => ({ upc: p.units_per_carton || null, kpc: p.kg_per_carton || null, cpc: p.cbm_per_carton || null, kpu: p.kg_per_unit || null, cpu: p.cbm_per_unit || null });
  function lineFromProduct(p, pid, units, po) { const l = blankLine(pid); Object.assign(l, { po_number: po || '', sku_code: p.sku_code || '', description: p.description || '', product_type: p.product_type || 'other', brand: p.brand || '', units: units || '', _ratio: ratioOf(p) }); fillFromRatio(l); return l; }
  function fillFromRatio(l) {
    const r = l._ratio; if (!r) return; const u = Number(l.units) || 0; if (!u) return;
    if (!l.cartons && r.upc) l.cartons = String(Math.ceil(u / r.upc)); const c = Number(l.cartons) || 0;
    if (!l.weight_kg) { const kg = r.kpu ? r.kpu * u : r.kpc && c ? r.kpc * c : null; if (kg) l.weight_kg = String(Math.round(kg * 10) / 10); }
    if (!l.cbm) { const cbm = r.cpu ? r.cpu * u : r.cpc && c ? r.cpc * c : null; if (cbm) l.cbm = String(Math.round(cbm * 100) / 100); }
  }
  function readForm() {
    const f = st.form; const s = section(); const v = (sel) => { const n = s.querySelector(sel); return n ? n.value : ''; };
    f.origin_port = v('[data-f="origin_port"]').toUpperCase(); f.dest_port = v('[data-f="dest_port"]').toUpperCase(); f.need_by_date = v('[data-f="need_by_date"]'); f.delivery_date = v('[data-f="delivery_date"]'); f.notes = v('[data-f="notes"]');
    s.querySelectorAll('[data-eq]').forEach(n => { f.equipment[Number(n.getAttribute('data-eq'))][n.getAttribute('data-k')] = n.value; });
    s.querySelectorAll('[data-pf]').forEach(n => { f.pickups[Number(n.getAttribute('data-pf'))][n.getAttribute('data-k')] = n.value; });
    s.querySelectorAll('[data-lf]').forEach(n => { f.lines[Number(n.getAttribute('data-lf'))][n.getAttribute('data-k')] = n.value; });
    return f;
  }
  const payload = (f, submit) => ({ mode: f.mode, load_type: f.load_type, equipment: f.equipment, origin_port: f.origin_port, dest_port: f.dest_port, need_by_date: f.need_by_date || null, delivery_date: f.delivery_date || null, delivery_address_id: f.delivery_address_id || null, delivery: f.delivery, notes: f.notes,
    pickups: f.pickups.map(p => ({ id: p.id, address_id: p.address_id, address: p.address, ready_date: p.ready_date || null, ready_note: p.ready_note, cartons: p.cartons, weight_kg: p.weight_kg, cbm: p.cbm })), lines: f.lines.map(l => ({ ...l })), submit: !!submit });
  async function save(submit) {
    const f = readForm(); f.err = null; f.saving = true; render();
    try {
      let r; if (f.id) { r = await req('/bookings/' + f.id, { method: 'PUT', body: JSON.stringify(payload(f, false)) }); if (submit) r = await req('/bookings/' + f.id + '/submit', { method: 'POST', body: '{}' }); }
      else r = await req('/bookings', { method: 'POST', body: JSON.stringify(payload(f, submit)) });
      st.form = null; window.show('#bookings/' + r.booking.id);
    } catch (e) { f.saving = false; f.err = e.message || 'Could not save'; render(); }
  }

  // ── detail ──
  // ── documents: the checklist per supplier, with where each one stands ──
  // Clients see the list and can upload for their suppliers; VelOzity can also accept, waive, add a
  // document and resend the supplier links. Wording never names a partner.
  const DOC_STATE = { missing: ['not in yet', ''], uploaded: ['received', 'in'], accepted: ['checked', 'in'], waived: ['not needed', 'waived'] };
  function documentsHtml(b) {
    const D = b.docs; if (!D || !D.documents || !D.documents.length) return '';
    const S = D.summary || {}; const byP = {}; for (const d of D.documents) (byP[d.pickup_id || '-'] = byP[d.pickup_id || '-'] || []).push(d);
    const pct = S.required ? Math.round(100 * (S.done || 0) / S.required) : 0;
    const groups = Object.entries(byP).map(([pid, docs]) => { const p = b.pickups.find(q => q.id === pid); const name = (p && p.address && p.address.name) || docs[0].supplier_name || 'Supplier'; const req = docs.filter(d => d.required), done = req.filter(d => d.status !== 'missing').length;
      const link = st.internal && D.links && D.links[pid];
      return `<div class="bk-docsup"><span>${esc(name)}<small style="margin-left:8px">${done} of ${req.length} required</small></span>${st.internal ? `<small>${p && p.address && p.address.contact_email ? esc(p.address.contact_email) : '<span style="color:' + C.amber + '">no supplier e-mail on the address</span>'}</small>` : ''}</div>
        ${docs.map(d => { const [lbl, cls] = DOC_STATE[d.status] || DOC_STATE.missing; const when = (d.uploaded_at || d.accepted_at || d.waived_at || '').slice(0, 10); const who = d.status === 'uploaded' || d.status === 'accepted' ? ({ supplier: 'by the supplier', client: st.internal ? 'by the client' : 'by you', velozity: 'by VelOzity' }[d.uploaded_by] || '') : '';
          return `<div class="bk-doc ${cls}" data-doc="${esc(d.id)}"><span class="ic"></span><div><div class="nm">${esc(d.label)}${d.required ? '' : '<small>if applicable</small>'}${d.hint && d.status === 'missing' ? `<small>${d.required ? '' : '· '}${esc(d.hint)}</small>` : ''}</div><div class="st">${lbl}${d.file_name ? ` · <a href="${esc(d.download_url || '#')}" target="_blank" rel="noopener" style="color:${C.wine};font-weight:600">${esc(d.file_name)}</a>` : ''}${when ? ' · ' + when : ''}${who ? ' ' + who : ''}${d.waived_reason ? ' · ' + esc(d.waived_reason) : ''}</div></div>
            <div class="ac">${['missing', 'uploaded'].includes(d.status) || st.internal ? `<label>${d.status === 'missing' ? 'Upload' : 'Replace'}<input type="file" data-upload="${esc(d.id)}" accept=".pdf,.png,.jpg,.jpeg,.docx,.xlsx"></label>` : ''}${st.internal && d.status === 'uploaded' ? `<a data-dact="accept" data-doc="${esc(d.id)}">Mark checked</a>` : ''}${st.internal && d.status === 'missing' ? `<span class="x" data-dact="waive" data-doc="${esc(d.id)}">not needed</span>` : ''}${st.internal && d.status === 'waived' ? `<span class="x" data-dact="reset" data-doc="${esc(d.id)}">needed after all</span>` : ''}</div></div>`; }).join('')}`; }).join('');
    return `<div class="bk-card"><div class="t">Documents <small>${S.complete ? 'all required documents are in' : `${S.done || 0} of ${S.required || 0} required in — they must be in before the goods ${b.mode === 'Air' ? 'fly' : 'sail'}`}</small>${st.internal ? `<span style="display:flex;gap:6px"><button class="bk-btn ghost sm" data-act="docs-add">Add a document</button><button class="bk-btn ghost sm" data-act="docs-resend">Resend supplier links</button></span>` : ''}</div>
      <div class="bk-docbar"><i style="width:${pct}%"></i></div>${groups}
      ${!st.internal ? `<div style="font-size:11px;color:${C.dim};margin-top:10px">Your suppliers were sent a link to upload these directly. You can upload on their behalf here; VelOzity checks each one.</div>` : ''}</div>`;
  }
  const promiseHrs = () => (st.ref && st.ref.rules && st.ref.rules.pricing_hours) || 24;
  // Duty & taxes — the estimate from HS code + unit value (catalogue) and the pickup country; an estimate, at cost on clearance
  const money = (n, cur) => (cur || 'USD') + ' ' + Number(n || 0).toLocaleString(undefined, { maximumFractionDigits: 0 });
  function dutyCard(d, b) {
    if (!d || (!d.lines.length && !d.missing.length)) return '';
    const cur = d.currency || 'USD'; const T = d.totals; const quoted = b && b.price_lines_list && (b.price_lines_list.find(x => x.key === 'duty') || {}).amount;
    const src = (l) => l.rate_source === 'fta' ? `free · ${esc(l.agreement)}` : l.rate_source === 'client' ? `${l.rate_pct}% · set by VelOzity` : l.rate_source === 'general' ? `${l.rate_pct}% general` : 'rate to confirm';
    const rows = d.lines.map(l => `<tr><td>${esc(l.line)}<small>HS ${esc(l.hs_code)}${l.origin ? ' · ' + esc(l.origin) : ''}</small></td><td class="n">${nf(l.units)} × ${l.unit_value}</td><td class="n">${nf(Math.round(l.value))}</td><td class="n">${l.duty == null ? '—' : nf(Math.round(l.duty))}<small>${src(l)}</small></td></tr>`).join('')
      + d.missing.map(m => `<tr class="miss"><td>${esc(m.line)}<small>needs ${esc(m.needs.join(' + '))}</small></td><td></td><td class="n">—</td><td class="n">—</td></tr>`).join('');
    return `<div class="bk-card bk-duty" style="margin-top:12px"><div class="t">Duty &amp; taxes <small>${d.complete ? 'estimate from HS code and unit value — charged at cost on clearance' : 'partial estimate — fill the catalogue for the rest'}</small></div>
      <div class="bk-dt"><div><div class="k">Estimate</div><div class="v">${money(T.total, cur)}</div><small>duty ${money(T.duty, cur)} + GST ${money(T.gst, cur)}</small></div><div><div class="k">Customs value</div><div class="v">${money(T.value, cur)}</div><small>${d.lines.length} line${d.lines.length === 1 ? '' : 's'} valued</small></div>${quoted != null ? `<div><div class="k">In the price</div><div class="v">${money(quoted, 'USD')}</div><small>what VelOzity allowed for</small></div>` : ''}</div>
      <table class="bk-dtab"><thead><tr><th>Line</th><th class="n">Units × value</th><th class="n">Value</th><th class="n">Duty</th></tr></thead><tbody>${rows}</tbody></table>
      <div class="bk-dnotes">${d.notes.map(n => `<div>· ${esc(n)}</div>`).join('')}</div></div>`;
  }
  function detailHtml(b) {
    const stp = STATUS[b.status] || STATUS.draft; const idx = STEPS.indexOf(b.status);
    const rec = b.receiving || []; const recBy = Object.fromEntries(rec.map(r => [String(r.po_number), r]));
    const facts = [['Mode', b.mode + (b.load_type ? ' · ' + b.load_type : '') + (b.equipment && b.equipment.length ? ' · ' + b.equipment.map(e => e.qty + '×' + e.size_ft).join(', ') : '')], ['Goods ready', dmy(b.goods_ready_date) + (b.week_start ? ` <small>${wk(b.week_start)}</small>` : '')], ['Needed by', dmy(b.need_by_date)], ['Ports', [b.origin_port_name || b.origin_port, b.dest_port_name || b.dest_port].filter(Boolean).join(' → ') || '—'], ['Goods', `${nf(b.units)} <small>units · ${nf(b.lines.length)} lines</small>`], ['Freight', `${b.cartons ? nf(b.cartons) + ' ctn' : ''} ${b.weight_kg ? '· ' + nf(b.weight_kg) + ' kg' : ''} ${b.cbm ? '· ' + Number(b.cbm).toFixed(2) + ' cbm' : ''}`.trim() || '—']];
    const price = b.price_amount != null ? `<div class="bk-price"><div class="k">Price${b.status === 'quoted' ? ' <span style="font-weight:500;letter-spacing:0;text-transform:none;color:' + C.dim + '">· not yet released to the client</span>' : ''}</div><div class="v">USD ${nf(b.price_amount)}</div><div style="font-size:11.5px;color:#1C4FA8;margin-top:2px">${esc(b.price_note || 'all-in, door to door')}</div>
        ${b.price_lines_list ? `<div style="display:grid;grid-template-columns:auto auto;gap:2px 16px;margin-top:8px;font-size:11.5px;justify-content:start">${b.price_lines_list.map(l => `<span style="color:${C.mute}">${esc(l.label)}${l.note ? ` <span style="font-size:10px;color:${C.dim}">· ${esc(l.note)}</span>` : ''}</span><b style="text-align:right;font-variant-numeric:tabular-nums">USD ${nf(l.amount)}</b>`).join('')}</div>` : ''}
        ${b.status === 'released' ? `<div style="margin-top:12px;display:flex;gap:10px;align-items:center;flex-wrap:wrap"><button class="bk-btn wine" data-act="accept">Accept and go ahead</button><span style="font-size:11.5px;color:${C.mute}">Accepting confirms the booking: pickups are arranged and the plan is written. Nothing moves until you do.</span></div>` : ''}</div>` : b.status === 'requested' ? `<div class="bk-note" style="margin:0">${b.revised_at ? `<b>Changed after submission</b> — the price is being refreshed for the new details; it will be here within ${promiseHrs()} hours.` : `<b>Pricing in progress</b> — your price will be here within ${promiseHrs()} hours of booking.`}</div>` : '';
    // VelOzity works a booking on Quote Review (cost, price, release, confirm); the booking page shows staff where it stands and a way there
    const internal = st.internal ? `<div class="bk-int" style="display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap"><div><div class="k">VelOzity <small>internal · clients never see this line</small></div><div style="font-size:12px;margin-top:4px">${b.cost_amount != null ? `Partner cost USD ${nf(b.cost_amount)}` : 'No partner cost yet'}${b.price_amount != null ? ` · price USD ${nf(b.price_amount)}` : ''}${b.cost_amount != null && b.price_amount != null ? ` · margin ${Math.round((b.price_amount - b.cost_amount) / Math.max(1, b.price_amount) * 1000) / 10}%` : ''}${b.status === 'released' ? ` · released ${esc(String(b.released_at || '').slice(0, 10))}, waiting for the client` : ''}</div></div><span style="display:flex;gap:6px">${b.status === 'confirmed' ? `<button class="bk-btn ghost sm" data-act="ops">Operations →</button>` : ''}<button class="bk-btn ghost sm" data-act="review">Open in Quote Review →</button></span></div>` : '';
    return `<div class="bk-split"><div class="l"><div class="bk-card"><div class="t"><span style="font-size:16px">${esc(b.ref)} <span class="bk-pill" style="color:${stp[1]};background:${stp[2]};margin-left:8px;vertical-align:middle">${stp[0]}</span></span><span style="display:flex;gap:6px">${['draft', 'requested', 'quoted', 'released'].includes(b.status) ? `<button class="bk-btn ghost sm" data-act="edit">Edit</button>` : ''}${b.status === 'draft' ? `<button class="bk-btn wine sm" data-act="submit-open">Submit</button>` : ''}${b.status !== 'cancelled' ? `<button class="bk-btn ghost sm" data-act="split" title="Send part of this by the other mode, or to a second address, as its own booking">Split</button>` : ''}${b.status !== 'cancelled' && (st.internal || b.status !== 'confirmed') ? `<button class="bk-btn ghost sm" data-act="cancel">Cancel booking</button>` : ''}</span></div>
        <div class="bk-steps" style="margin:0 0 12px">${STEPS.map((x, i) => `<i class="${b.status === 'cancelled' ? '' : i < idx ? 'on' : i === idx ? 'now' : ''}"></i>`).join('')}</div>
        ${b.submit_errors && b.submit_errors.length && b.status === 'draft' ? `<div class="bk-note">Before it can be submitted: ${esc(b.submit_errors.join(', '))}.</div>` : ''}
        ${b.status === 'confirmed' ? `<div class="bk-note ok">In the plan for ${esc(wk(b.week_start))} (${dmy(b.week_start)}). Pickups show on the Pickups page as they happen; the lines are on the Products page; containers appear on Transit Movements once booked.</div>` : ''}
        <div class="bk-fact">${facts.map(([k, v]) => `<div><div class="k">${k}</div><div class="v">${v}</div></div>`).join('')}</div>
        ${price ? `<div style="margin-top:12px">${price}</div>` : ''}</div>
      <div class="bk-card"><div class="t">Pickups</div>${b.pickups.map((p, i) => `<div class="bk-pick"><span class="n">${i + 1}</span><div style="padding-left:28px" class="bk-addr"><b>${esc(p.address && p.address.name)}</b>${esc(addrLine({ ...(p.address || {}), name: '' }).replace(/^, /, ''))}<div style="color:${C.mute};margin-top:3px">ready <span style="color:${C.ink};font-weight:600">${dmy(p.ready_date)}</span>${p.ready_note ? ' · ' + esc(p.ready_note) : ''}${p.address && p.address.contact_name ? ' · ' + esc([p.address.contact_name, p.address.contact_phone].filter(Boolean).join(' ')) : ''}</div>
          ${(() => { const r = b.lines.filter(l => (l.pickup_id || (b.pickups[0] || {}).id) === p.id).map(l => recBy[l.po_number || b.ref]).filter(Boolean); return r.length ? `<div style="margin-top:4px;font-size:11px;color:#3E6B12">collected: ${r.map(x => nf(x.cartons_received) + ' ctn ' + (x.received_at_local || x.received_at_utc || '').slice(0, 16)).join(' · ')}</div>` : b.status === 'confirmed' ? `<div style="margin-top:4px;font-size:11px;color:${C.dim}">not collected yet</div>` : ''; })()}</div></div>`).join('')}</div>
        <div class="bk-card"><div class="t">Deliver to</div><div class="bk-addr"><b>${esc(b.delivery && b.delivery.name || '—')}</b>${esc(addrLine({ ...(b.delivery || {}), name: '' }).replace(/^, /, ''))}${b.delivery_date ? `<div style="color:${C.mute};margin-top:3px">by ${dmy(b.delivery_date)}</div>` : ''}</div>${b.notes ? `<div style="margin-top:10px;font-size:12px;color:${C.mute}"><b style="color:${C.ink}">Notes</b><br>${esc(b.notes)}</div>` : ''}</div>
      </div><div class="r"><div class="bk-pin"><div class="bk-card"><div class="t">The journey <small>pins drag to correct a weak address; dates are estimates until a container is booked</small></div><div id="bk-canvas"></div><div id="bk-strip"></div><div id="bk-boxes"></div></div><div id="bk-duty">${dutyCard(b.duty_estimate, b)}</div></div></div></div>
      ${documentsHtml(b)}
      ${internal ? `<div style="margin-bottom:12px">${internal}</div>` : ''}
      <div class="bk-card"><div class="t">Lines <small>${nf(b.lines.length)}${b.split_from ? ` · split from ${esc(b.split_from)}` : ''}</small></div><div style="overflow-x:auto"><table class="bk-tbl"><thead><tr><th>PO</th><th>SKU</th><th>Description</th><th>Type</th><th>Brand</th><th class="r">Units</th><th class="r">Cartons</th><th class="r">kg</th><th class="r">cbm</th><th>From</th></tr></thead><tbody>
        ${b.lines.map(l => `<tr><td>${esc(l.po_number || '—')}</td><td>${esc(l.sku_code || '—')}</td><td>${esc(l.description || '—')}</td><td>${esc((st.ref && st.ref.product_types.find(t => t.key === l.product_type) || {}).label || l.product_type)}</td><td>${esc(l.brand || '')}</td><td class="r">${nf(l.units)}</td><td class="r">${l.cartons != null ? nf(l.cartons) : ''}</td><td class="r">${l.weight_kg != null ? nf(l.weight_kg) : ''}</td><td class="r">${l.cbm != null ? Number(l.cbm).toFixed(2) : ''}</td><td>#${b.pickups.findIndex(p => p.id === (l.pickup_id || (b.pickups[0] || {}).id)) + 1}</td></tr>`).join('')}</tbody></table></div></div>
      <div class="bk-card"><div class="t">History</div>${(b.events || []).map(e => `<div class="bk-ev"><span>${esc(String(e.at).slice(0, 16).replace('T', ' '))}</span><b>${esc(e.to_status || '')}</b><span>${esc(e.detail || '')}</span></div>`).join('') || '<div class="bk-empty">—</div>'}</div>`;
  }

  // ── address picker / book ──
  function closeModal() { const o = el('bk-ov'); if (o) o.remove(); }
  async function pickAddress(forKey) {
    await loadAddresses(); const kind = forKey === 'd' ? 'delivery' : 'pickup';
    const list = st.addresses.filter(a => a.kind === kind || a.kind === 'both');
    const o = document.createElement('div'); o.id = 'bk-ov'; o.className = 'bk-ov'; let editing = null;
    const paint = () => { o.innerHTML = `<div class="bk-modal"><button class="x" data-x>✕</button><h3>${editing ? (editing.id ? 'Edit address' : 'New ' + kind + ' address') : 'Choose a ' + kind + ' address'}</h3>
      ${editing ? addrFormHtml(editing, kind) : `<div class="bk-alist">${list.map(a => `<div class="bk-aitem" data-a="${esc(a.id)}"><div><b>${esc(a.name)}</b>${esc(addrLine({ ...a, name: '' }).replace(/^, /, ''))}</div><span class="k">${esc(a.kind)}</span></div>`).join('') || `<div class="bk-empty">No saved ${kind} addresses yet.</div>`}</div>
        <div style="margin-top:12px;display:flex;gap:8px"><button class="bk-btn" data-new>${ICON.plus}New address</button></div>`}</div>`;
      o.querySelector('[data-x]').onclick = closeModal; o.onclick = (e) => { if (e.target === o) closeModal(); };
      o.querySelectorAll('[data-a]').forEach(n => n.onclick = () => { const a = st.addresses.find(x => x.id === n.getAttribute('data-a')); assign(forKey, a); closeModal(); render(); });
      const nw = o.querySelector('[data-new]'); if (nw) nw.onclick = () => { editing = { kind }; paint(); };
      const sv = o.querySelector('[data-asave]'); if (sv) sv.onclick = async () => { const body = {}; o.querySelectorAll('[data-af]').forEach(i => body[i.getAttribute('data-af')] = i.value); body.kind = kind; if (!body.name) { alert('A name is needed — the factory or site name.'); return; }
        try { const r = await req('/bookings/addresses', { method: 'POST', body: JSON.stringify(body) }); st.addresses.push(r.address); assign(forKey, r.address); closeModal(); render(); } catch (e) { alert(e.message); } };
      const bk = o.querySelector('[data-aback]'); if (bk) bk.onclick = () => { editing = null; paint(); }; };
    paint(); document.body.appendChild(o);
  }
  function assign(forKey, a) { const f = readForm(); if (forKey === 'd') { f.delivery = a; f.delivery_address_id = a.id; } else { const p = f.pickups[Number(forKey.slice(1))]; p.address = a; p.address_id = a.id; } }
  const addrFormHtml = (a, kind) => `<div class="bk-g g2"><label class="bk-f" style="grid-column:1/-1"><span>Name (factory / site)</span><input data-af="name" value="${esc(a.name || '')}"></label><label class="bk-f"><span>Company</span><input data-af="company" value="${esc(a.company || '')}"></label><label class="bk-f"><span>Country</span><input data-af="country" value="${esc(a.country || (kind === 'delivery' ? 'Australia' : 'China'))}"></label>
    <label class="bk-f" style="grid-column:1/-1"><span>Address line 1</span><input data-af="line1" value="${esc(a.line1 || '')}"></label><label class="bk-f" style="grid-column:1/-1"><span>Address line 2</span><input data-af="line2" value="${esc(a.line2 || '')}"></label>
    <label class="bk-f"><span>City</span><input data-af="city" value="${esc(a.city || '')}"></label><label class="bk-f"><span>State / province</span><input data-af="state" value="${esc(a.state || '')}"></label><label class="bk-f"><span>Postcode</span><input data-af="postcode" value="${esc(a.postcode || '')}"></label><label class="bk-f"><span>Hours / access note</span><input data-af="hours_note" value="${esc(a.hours_note || '')}" placeholder="Mon–Fri 9–5, loading dock at rear"></label>
    <label class="bk-f"><span>Contact name</span><input data-af="contact_name" value="${esc(a.contact_name || '')}"></label><label class="bk-f"><span>Contact phone</span><input data-af="contact_phone" value="${esc(a.contact_phone || '')}"></label><label class="bk-f" style="grid-column:1/-1"><span>Contact email</span><input data-af="contact_email" value="${esc(a.contact_email || '')}"></label></div>
    <div style="margin-top:12px;display:flex;gap:8px"><button class="bk-btn" data-asave>Save address</button><button class="bk-btn ghost" data-aback>Back</button></div>`;
  async function addressBook() {
    await loadAddresses(); const o = document.createElement('div'); o.id = 'bk-ov'; o.className = 'bk-ov'; let editing = null;
    const paint = () => { o.innerHTML = `<div class="bk-modal"><button class="x" data-x>✕</button><h3>Address book</h3>${editing ? addrFormHtml(editing, editing.kind || 'pickup') + `<div style="margin-top:8px"><label class="bk-f"><span>Used for</span><select data-af="kind"><option value="pickup" ${editing.kind === 'pickup' ? 'selected' : ''}>Pickups</option><option value="delivery" ${editing.kind === 'delivery' ? 'selected' : ''}>Deliveries</option><option value="both" ${editing.kind === 'both' ? 'selected' : ''}>Both</option></select></label></div>` :
      `<div class="bk-alist">${st.addresses.map(a => `<div class="bk-aitem"><div><b>${esc(a.name)}</b>${esc(addrLine({ ...a, name: '' }).replace(/^, /, ''))}</div><span style="display:flex;gap:6px;align-items:center"><span class="k">${esc(a.kind)}</span><button class="bk-btn ghost sm" data-ae="${esc(a.id)}">Edit</button><button class="bk-btn ghost sm" data-ad="${esc(a.id)}">Remove</button></span></div>`).join('') || '<div class="bk-empty">Nothing saved yet.</div>'}</div><div style="margin-top:12px"><button class="bk-btn" data-new>${ICON.plus}New address</button></div>`}</div>`;
      o.querySelector('[data-x]').onclick = closeModal; o.onclick = (e) => { if (e.target === o) closeModal(); };
      const nw = o.querySelector('[data-new]'); if (nw) nw.onclick = () => { editing = { kind: 'pickup' }; paint(); };
      o.querySelectorAll('[data-ae]').forEach(b => b.onclick = () => { editing = { ...st.addresses.find(x => x.id === b.getAttribute('data-ae')) }; paint(); });
      o.querySelectorAll('[data-ad]').forEach(b => b.onclick = async () => { if (!confirm('Remove this address from the book? Existing bookings keep it.')) return; await req('/bookings/addresses/' + b.getAttribute('data-ad'), { method: 'DELETE' }); await loadAddresses(); paint(); });
      const sv = o.querySelector('[data-asave]'); if (sv) sv.onclick = async () => { const body = {}; o.querySelectorAll('[data-af]').forEach(i => body[i.getAttribute('data-af')] = i.value); if (!body.name) { alert('A name is needed.'); return; }
        try { if (editing.id) await req('/bookings/addresses/' + editing.id, { method: 'PUT', body: JSON.stringify(body) }); else await req('/bookings/addresses', { method: 'POST', body: JSON.stringify(body) }); await loadAddresses(); editing = null; paint(); } catch (e) { alert(e.message); } };
      const bk = o.querySelector('[data-aback]'); if (bk) bk.onclick = () => { editing = null; paint(); }; };
    paint(); document.body.appendChild(o);
  }

  // ── wiring ──
  function bind() {
    const s = section(); const on = (sel, fn) => s.querySelectorAll(sel).forEach(n => n.onclick = fn);
    on('[data-act="new"]', () => window.show('#bookings/new')); on('[data-act="list"]', () => window.show('#bookings')); on('[data-act="addresses"]', addressBook); on('[data-act="catalogue"]', () => { if (st.form) readForm(); cataloguePanel('products'); }); on('[data-act="orders"]', () => { if (st.form) readForm(); ordersModal(); });
    on('[data-open]', (e) => window.show('#bookings/' + e.currentTarget.getAttribute('data-open')));
    if (st.form) {
      const f = st.form;
      on('[data-mode]', (e) => { readForm(); f.mode = e.currentTarget.getAttribute('data-mode'); f.origin_port = ''; f.dest_port = ''; render(); });
      on('[data-load]', (e) => { readForm(); f.load_type = e.currentTarget.getAttribute('data-load'); render(); });
      on('[data-act="eqadd"]', () => { readForm(); f.equipment.push({ size_ft: '20GP', qty: 1 }); render(); }); on('[data-eqrm]', (e) => { readForm(); f.equipment.splice(Number(e.currentTarget.getAttribute('data-eqrm')), 1); render(); });
      on('[data-act="padd"]', () => { readForm(); f.pickups.push({ id: 'p' + Math.random().toString(36).slice(2, 7), address: null, address_id: null, ready_date: '', ready_note: '', cartons: '', weight_kg: '', cbm: '' }); render(); });
      on('[data-prm]', (e) => { readForm(); const i = Number(e.currentTarget.getAttribute('data-prm')); const gone = f.pickups[i].id; f.pickups.splice(i, 1); f.lines.forEach(l => { if (l.pickup_id === gone) l.pickup_id = f.pickups[0].id; }); render(); });
      on('[data-pick]', (e) => { readForm(); pickAddress(e.currentTarget.getAttribute('data-pick')); });
      on('[data-chip]', (e) => { readForm(); cat.chip = e.currentTarget.getAttribute('data-chip'); render(); });
      const cq = s.querySelector('[data-cq]'); if (cq) { cq.addEventListener('input', () => { readForm(); cat.q = cq.value; const panel = s.querySelector('.bk-tiles'); if (panel) { const tmp = document.createElement('div'); tmp.innerHTML = tilesHtml(f); panel.replaceWith(tmp.firstElementChild); bindTiles(); const q2 = s.querySelector('[data-cq]'); if (q2) { q2.focus(); q2.setSelectionRange(q2.value.length, q2.value.length); } } }); }
      const bindTiles = () => {
        on('[data-prod]', (e) => { readForm(); const c = cat.all; const p = c && c.products.find(x => x.id === e.currentTarget.getAttribute('data-prod')); if (!p) return; const pk = pickupFor(f, p);
          if (f.lines.length === 1 && !f.lines[0].description && !f.lines[0].sku_code && !f.lines[0].units) f.lines.length = 0;
          const lastU = p.units_moved && p.moves ? String(Math.round(p.units_moved / p.moves)) : ''; const ex = f.lines.find(l => lineKey(l) === lineKey(p) && l.pickup_id === pk.id);
          if (ex && !ex.units && lastU) { ex.units = lastU; fillFromRatio(ex); render(); return; }
          f.lines.push(lineFromProduct(p, pk.id, ex ? lastU : '', '')); render(); const last = s.querySelectorAll('[data-lf][data-k="units"]'); const n = last[last.length - 1]; if (n && !n.value) n.focus(); });
        on('[data-po]', (e) => { readForm(); const c = cat.all; const po = c && c.pos.find(x => x.po_number === e.currentTarget.getAttribute('data-po')); if (!po) return; const pk = pickupFor(f, { address_id: po.address_id });
          if (f.lines.length === 1 && !f.lines[0].description && !f.lines[0].sku_code && !f.lines[0].units) f.lines.length = 0;
          for (const l of po.lines) { const prod = c.products.find(p => (p.sku_code && p.sku_code === l.sku_code) || (!l.sku_code && p.description === l.description)) || {}; const nl = lineFromProduct({ ...prod, sku_code: l.sku_code || prod.sku_code, description: l.description || prod.description, product_type: l.product_type || prod.product_type, brand: l.brand || prod.brand }, pk.id, l.units || '', po.po_number); if (l.cartons) nl.cartons = String(l.cartons); if (l.weight_kg) nl.weight_kg = String(l.weight_kg); if (l.cbm) nl.cbm = String(l.cbm); fillFromRatio(nl); f.lines.push(nl); }
          if (!pk.ready_date && po.cargo_ready_date) pk.ready_date = po.cargo_ready_date; render(); });
      }; bindTiles();
      s.querySelectorAll('[data-lf][data-k="units"]').forEach(n => n.addEventListener('change', () => { readForm(); const l = f.lines[Number(n.getAttribute('data-lf'))]; if (l && l._ratio) { const before = JSON.stringify([l.cartons, l.weight_kg, l.cbm]); fillFromRatio(l); if (JSON.stringify([l.cartons, l.weight_kg, l.cbm]) !== before) setTimeout(render, 0); } }));
      on('[data-act="ladd"]', () => { readForm(); f.lines.push(blankLine(f.pickups[0].id)); render(); }); on('[data-lrm]', (e) => { readForm(); f.lines.splice(Number(e.currentTarget.getAttribute('data-lrm')), 1); if (!f.lines.length) f.lines.push(blankLine(f.pickups[0].id)); render(); });
      on('[data-act="lpaste"]', () => { readForm(); const txt = prompt('Paste rows (tab or comma separated): PO, SKU, description, units, cartons, kg, cbm'); if (!txt) return; const rows = txt.split(/\r?\n/).map(r => r.split(/\t|,/).map(x => x.trim())).filter(r => r.some(Boolean)); if (f.lines.length === 1 && !f.lines[0].po_number && !f.lines[0].sku_code && !f.lines[0].description) f.lines = []; for (const r of rows) f.lines.push({ ...blankLine(f.pickups[0].id), po_number: r[0] || '', sku_code: r[1] || '', description: r[2] || '', units: r[3] || '', cartons: r[4] || '', weight_kg: r[5] || '', cbm: r[6] || '' }); render(); });
      on('[data-act="submit"]', () => save(true)); on('[data-act="draft"]', () => save(false));
      s.querySelectorAll('[data-f],[data-pf],[data-lf],[data-eq]').forEach(n => { n.addEventListener('input', () => paintPreview(false)); n.addEventListener('change', () => paintPreview(false)); });
    }
    if (st.open) {
      const b = st.open;
      on('[data-act="edit"]', async () => { await loadAddresses(); st.form = formFromBooking(b); st.open = null; render(); });
      on('[data-act="split"]', () => splitModal(b));
      on('[data-act="review"]', () => { if (typeof window.openAirQuoteReview === 'function') window.openAirQuoteReview('bookings'); });
      on('[data-act="ops"]', () => { if (window._ops && st.open) window._ops.open(st.open.id); });
      // documents
      s.querySelectorAll('[data-upload]').forEach(inp => inp.addEventListener('change', async () => { const f = inp.files && inp.files[0]; if (!f) return; const row = inp.closest('.bk-doc'); if (row) row.style.opacity = '.5';
        try { const fd = new FormData(); fd.append('file', f, f.name); const t = await tok(); const h = {}; if (t) h.Authorization = 'Bearer ' + t; if (window.pinpointClient) h['x-pinpoint-client'] = window.pinpointClient;
          const r = await fetch(apiBase() + '/bookings/' + b.id + '/documents/' + inp.getAttribute('data-upload') + '/upload', { method: 'POST', headers: h, body: fd }); const d = await r.json().catch(() => ({})); if (!r.ok) throw new Error(d.error === 'type' ? 'That file type is not accepted — PDF, image, Word or Excel.' : d.error === 'too_large' ? 'That file is over 15 MB.' : (d.message || d.error || 'HTTP ' + r.status));
          open(b.id); } catch (e) { if (row) row.style.opacity = ''; alert(e.message); } }));
      on('[data-dact]', async (e) => { const a = e.currentTarget.getAttribute('data-dact'), id = e.currentTarget.getAttribute('data-doc'); let body = {}; if (a === 'waive') { const reason = prompt('Not needed for this shipment — why? (shown on the booking)'); if (reason === null) return; body = { reason }; }
        try { await req('/bookings/' + b.id + '/documents/' + id + '/' + a, { method: 'POST', body: JSON.stringify(body) }); open(b.id); } catch (e) { alert(e.message); } });
      on('[data-act="docs-add"]', async () => { const cat = (b.docs && b.docs.catalogue) || []; const pick = prompt('Which document? ' + cat.map((c, i) => (i + 1) + ' ' + c.label).join(' · ') + ' — type the number, or a name for something else'); if (!pick) return; const n = Number(pick); const body = n >= 1 && n <= cat.length ? { doc_key: cat[n - 1].key } : { label: pick.trim() };
        try { await req('/bookings/' + b.id + '/documents/add', { method: 'POST', body: JSON.stringify(body) }); open(b.id); } catch (e) { alert(e.message); } });
      on('[data-act="docs-resend"]', async () => { try { const r = await req('/bookings/' + b.id + '/documents/request', { method: 'POST', body: '{}' }); const sent = (r.sent || []); alert(sent.map(x => (x.supplier_name || 'pickup') + ': ' + (x.mail === 'sent' ? 'sent to ' + x.email : x.mail)).join('\n') || 'Nothing to send.'); open(b.id); } catch (e) { alert(e.message); } });
      on('[data-act="submit-open"]', async () => { try { await req('/bookings/' + b.id + '/submit', { method: 'POST', body: '{}' }); open(b.id); } catch (e) { alert(e.message); } });
      on('[data-act="cancel"]', async () => { const reason = prompt('Cancel ' + b.ref + '? Add a reason (optional):'); if (reason === null) return; try { await req('/bookings/' + b.id + '/cancel', { method: 'POST', body: JSON.stringify({ reason }) }); open(b.id); } catch (e) { alert(e.message); } });
      on('[data-act="accept"]', async () => { if (!confirm('Accept USD ' + nf(b.price_amount) + ' for ' + b.ref + ' and go ahead?')) return; try { await req('/bookings/' + b.id + '/accept', { method: 'POST', body: '{}' }); open(b.id); } catch (e) { alert(e.message); } });
    }
  }

  // ── boot ──
  const boot = () => { styles(); injectNav(); section(); wrapRouter(); if (/^#bookings/.test(String(location.hash || ''))) setTimeout(() => { try { window.show(location.hash); } catch (_) {} }, 120); };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
  window.addEventListener('tenancy:ready', gateNav); setInterval(gateNav, 2000);
  new MutationObserver(() => { try { injectNav(); } catch (_) {} }).observe(document.documentElement, { childList: true, subtree: true });
})();
