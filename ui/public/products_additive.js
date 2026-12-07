/* ── VelOzity Pinpoint — Products v3 ──
   v6: how-late dots are one per product type per day (count badge), clipped to the axis; a product
       from a booking shows its booking reference; Journey board stages read "Picked up" / "Delivered"
       for door-to-door clients.
   v3: landing runway — the calendar is about product, not a scale: one column per landing day,
       the product types landing that day as clickable icon chips sized by units and coloured by
       status, the promised units as a tick; chips arrive with a stagger, today sweeps, late chips
       breathe. Category strip spread across the page; KPI tiles as a sticky footer with count-ups;
       the Week Hub palette (green #C8F902 · amber #F5BD25 · red #E24B4A); brands card gone
       (the product list below already says it).
   v2: three views on one dataset — Dashboard (landing calendar, brands, delay spread, suppliers),
       Journey (every movement on the board by stage, with what it carries) and List (brand →
       product → size, with a product-type icon per style). A category strip on top filters all
       three. A movement opens a journey modal: six milestones, promise vs now, what else is on it,
       a jump to Transit Movements and a pin for Pulse. Download gives the same figures as xlsx.
       Image hook: a plan row with image_url shows the picture on its product row; nothing is fetched.
   v1: what is landing, and when, at SKU grain.

   Every planned PO x SKU line (brand, department, description, colour, size, style from the plan
   upload) is judged against the FC date first promised for the movement carrying it (its baseline)
   — delayed, on time, delivered (on time or late), not booked — read from GET /products/status.
   Nothing here is estimated; no cost, no margin, no partner names.

   Additive: injects a nav item after Transit Movements, owns #products, and wraps window.show the
   same way the other pages do. Light theme, Pinpoint's palette (ink, wine, lime, amber, red).

   Test hook: window._products { state, open, render, setFilter, setView, openJourney } */
(function () {
  'use strict';
  const el = id => document.getElementById(id);
  const esc = s => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const nf = n => n == null ? '—' : Number(n).toLocaleString();
  const pct = n => n == null ? '—' : (Math.round(Number(n) * 10) / 10) + '%';
  const apiBase = () => (document.querySelector('meta[name="api-base"]')?.content || window.apiBase || '').replace(/\/+$/, '');
  async function tok() { if (window.Clerk?.session) { try { return await window.Clerk.session.getToken(); } catch (e) {} } return null; }
  async function headers() { const t = await tok(); const h = { 'Content-Type': 'application/json' }; if (t) h.Authorization = 'Bearer ' + t; if (window.pinpointClient) h['x-pinpoint-client'] = window.pinpointClient; return h; }
  async function req(path, opts) {
    const o = opts || {}; const r = await fetch(apiBase() + path, { ...o, headers: { ...(await headers()), ...(o.headers || {}) } });
    const txt = await r.text(); let d = null; try { d = txt ? JSON.parse(txt) : null; } catch (e) { d = txt; }
    if (!r.ok) { const e = new Error((d && (d.message || d.error)) || ('HTTP ' + r.status)); e.status = r.status; throw e; }
    return d;
  }
  const ymd = (d) => d.toISOString().slice(0, 10);
  const mondayOf = (s) => { const d = new Date(String(s) + 'T00:00:00Z'); if (isNaN(d)) return null; d.setUTCDate(d.getUTCDate() - ((d.getUTCDay() + 6) % 7)); return ymd(d); };
  const addDays = (s, n) => { const d = new Date(s + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return ymd(d); };
  const dayDiff = (a, b) => Math.round((new Date(b + 'T00:00:00Z') - new Date(a + 'T00:00:00Z')) / 86400000);
  const wk = (ws) => { const d = new Date(ws + 'T00:00:00Z'); if (isNaN(d)) return ws; const x = new Date(d); x.setUTCDate(x.getUTCDate() - ((x.getUTCDay() + 6) % 7) + 3); const f = new Date(Date.UTC(x.getUTCFullYear(), 0, 4)); return 'W' + (1 + Math.round(((x - f) / 86400000 - 3 + ((f.getUTCDay() + 6) % 7)) / 7)); };
  const dmy = (iso) => { if (!iso) return '—'; const d = new Date(String(iso).slice(0, 10) + 'T00:00:00Z'); return isNaN(d) ? String(iso).slice(0, 10) : d.toLocaleDateString('en-AU', { day: 'numeric', month: 'short', timeZone: 'UTC' }); };
  const dow = (iso) => new Date(iso + 'T00:00:00Z').toLocaleDateString('en-AU', { weekday: 'short', timeZone: 'UTC' });

  // Pinpoint's palette — ink and wine, the Week Hub's lime, and the amber / red of its insight tiles.
  const C = { ink: '#1C1C1E', mute: '#6E6E73', dim: '#8E8E93', faint: '#AEAEB2', line: 'rgba(0,0,0,.08)', tint: '#F5F5F7', wine: '#990033', lime: '#C8F902', amber: '#F5BD25', red: '#E24B4A', sky: '#2F6FED' };
  const STATUS = {
    delayed: { label: 'Delayed', fg: '#B3122F', bg: '#FCEBEB', bar: C.red },
    on_time: { label: 'On time', fg: '#4A6A00', bg: '#F3FBD6', bar: C.lime },
    delivered: { label: 'Delivered', fg: C.ink, bg: '#E8E8E6', bar: '#3A3A3C' },
    delivered_late: { label: 'Delivered late', fg: '#8A5A00', bg: '#FFF4D6', bar: C.amber },
    not_booked: { label: 'Not booked', fg: C.mute, bg: C.tint, bar: '#D9D9D6' },
    untracked: { label: 'Untracked', fg: C.dim, bg: C.tint, bar: '#EBEBED' },
  };
  const statusOf = (i) => i.status === 'delivered' && i.delivered_late ? 'delivered_late' : i.status;
  const isLate = (i) => i.status === 'delayed' || (i.status === 'delivered' && i.delivered_late);
  const CAT = { dress: 'Dresses', top: 'Tops', knit: 'Knitwear', outerwear: 'Outerwear', bottoms: 'Bottoms', shoes: 'Shoes', bag: 'Bags', accessory: 'Accessories', swim: 'Swim', active: 'Active', other: 'Other' };
  const CAT_ORDER = ['dress', 'top', 'knit', 'outerwear', 'bottoms', 'shoes', 'bag', 'accessory', 'swim', 'active', 'other'];
  const I = (d) => `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round">${d}</svg>`;
  const ICON = {
    dress: I('<path d="M9 3l3 3 3-3"/><path d="M9 3v4l-2 3 1 2h8l1-2-2-3V3"/><path d="M8 12l-3 9h14l-3-9"/>'),
    top: I('<path d="M8 4L4 7l2 4 2-1v10h8V10l2 1 2-4-4-3"/><path d="M8 4a4 2 0 0 0 8 0"/>'),
    knit: I('<path d="M8 4L3 8l2 3 2-1v10h10V10l2 1 2-3-5-4"/><path d="M9 4a3 2 0 0 0 6 0"/><path d="M9 14h6M9 17h6"/>'),
    outerwear: I('<path d="M9 3L3 7l2 4 2-1v11h4V9l1-2 1 2v12h4V10l2 1 2-4-6-4"/><path d="M12 7l-3-4M12 7l3-4"/>'),
    bottoms: I('<path d="M6 3h12l1 18h-5l-2-10-2 10H5z"/><path d="M6 7h12"/>'),
    shoes: I('<path d="M3 17c0-2 3-3 5-4l2-5 3 2c3 2 7 3 8 5v2H3z"/><path d="M3 17h18"/><path d="M10 8l1-3"/>'),
    bag: I('<rect x="4" y="9" width="16" height="12" rx="2"/><path d="M8 9V7a4 4 0 0 1 8 0v2"/><path d="M4 13h16"/>'),
    accessory: I('<circle cx="12" cy="13" r="5"/><path d="M8 5l4 3 4-3"/><path d="M12 8v0"/>'),
    swim: I('<path d="M5 4l2 6a5 5 0 0 0 10 0l2-6"/><path d="M4 18c2-2 4-2 6 0s4 2 6 0 4-2 4 0"/>'),
    active: I('<path d="M6 3h4l2 4 2-4h4l-2 6v12h-8V9z"/><path d="M8 21l-2-6M16 21l2-6"/>'),
    other: I('<rect x="4" y="4" width="16" height="16" rx="3"/><path d="M8 12h8M12 8v8"/>'),
    ship: I('<path d="M3 17l2 3h14l2-3"/><path d="M4 17l1-5h14l1 5"/><path d="M7 12V8h10v4"/><path d="M12 8V5h3"/><path d="M2 20c2 1 4 1 6 0s4-1 6 0 4 1 6 0"/>'),
    plane: I('<path d="M3 14l8-2 4-8h2l-2 8 6 2v2l-6-1-2 5h-2l1-5-8 1z"/>'),
    box: I('<path d="M3 8l9-5 9 5v8l-9 5-9-5z"/><path d="M3 8l9 5 9-5M12 13v8"/>'),
  };
  const STAGES = [['packing_list_ready', 'Packing list'], ['origin_cleared', 'Origin cleared'], ['departed', 'Departed'], ['arrived', 'Arrived'], ['dest_cleared', 'Dest. cleared'], ['fc_receipt', 'FC receipt']];
  const STAGE_LABEL = Object.fromEntries(STAGES);
  // Door-to-door clients: collected at the factory, delivered to their DC (capability pickup_receiving).
  function applyPickupLabels() { const on = Array.isArray(window.pinpointCaps) && window.pinpointCaps.includes('pickup_receiving'); STAGES[0][1] = on ? 'Picked up' : 'Packing list'; STAGES[5][1] = on ? 'Delivered' : 'FC receipt'; STAGE_LABEL.packing_list_ready = STAGES[0][1]; STAGE_LABEL.fc_receipt = STAGES[5][1]; }

  const S = window._products = { state: { data: null, loading: false, err: null, from: null, to: null, view: 'dashboard', category: '', status: '', q: '', supplier: '', brand: '', day: '', bucket: '', open: {}, modal: null, isOpen: false } };
  const st = S.state;
  try { const v = localStorage.getItem('products_view'); if (['dashboard', 'journey', 'list'].includes(v)) st.view = v; } catch (_) {}
  const defaults = () => { const to = mondayOf(ymd(new Date())); return { from: addDays(to, -21), to }; };

  function styles() {
    if (el('prd-css')) return;
    const s = document.createElement('style'); s.id = 'prd-css';
    s.textContent = `
      #page-products{padding:0;}
      .prd{color:${C.ink};padding:4px 0 28px;} .prd *{box-sizing:border-box;}
      .prd-eyebrow{font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:${C.mute};font-weight:600;}
      .prd-h1{font-size:24px;font-weight:700;letter-spacing:-.02em;line-height:1.15;margin:4px 0 0;} .prd-h1 em{font-style:normal;color:${C.wine};}
      .prd-sub{font-size:12.5px;color:${C.mute};margin-top:6px;max-width:760px;}
      .prd-head{display:flex;align-items:flex-end;justify-content:space-between;gap:16px;flex-wrap:wrap;margin-bottom:14px;}
      .prd-ctl{display:flex;align-items:center;gap:8px;flex-wrap:wrap;}
      .prd-ctl label{font-size:10.5px;color:${C.mute};display:flex;align-items:center;gap:5px;}
      .prd-ctl input,.prd-ctl select{font:inherit;font-size:11.5px;color:${C.ink};background:#fff;border:0.5px solid rgba(0,0,0,.18);border-radius:8px;padding:6px 9px;height:30px;}
      .prd-ctl input[type=search]{min-width:200px;flex:1 1 240px;font-size:11.5px;} .prd-ctl input[type=search]::placeholder{font-size:11.5px;color:${C.faint};}
      .prd-btn{font:inherit;font-size:11.5px;font-weight:500;background:${C.ink};color:#fff;border:none;border-radius:8px;padding:0 14px;height:30px;cursor:pointer;display:inline-flex;align-items:center;gap:6px;}
      .prd-btn.ghost{background:#fff;color:${C.ink};border:0.5px solid rgba(0,0,0,.18);} .prd-btn.wine{background:${C.wine};} .prd-btn svg{width:13px;height:13px;}
      .prd-btn:disabled{opacity:.5;cursor:default;}
      /* category strip */
      .prd-cats{display:flex;gap:8px;overflow-x:auto;padding:2px 2px 8px;margin:0 -2px 12px;scrollbar-width:thin;}
      .prd-cat{flex:1 1 0;min-width:96px;background:#fff;border:0.5px solid ${C.line};border-radius:12px;padding:10px 12px 9px;cursor:pointer;position:relative;transition:transform .15s,box-shadow .15s,border-color .15s;}
      .prd-cat:hover{transform:translateY(-1px);box-shadow:0 6px 16px rgba(0,0,0,.08);} .prd-cat.on{background:${C.ink};border-color:${C.ink};color:#fff;}
      .prd-cat svg{width:22px;height:22px;color:${C.wine};display:block;} .prd-cat.on svg{color:#fff;}
      .prd-cat .l{font-size:11px;font-weight:600;margin-top:7px;} .prd-cat .u{font-size:10px;color:${C.dim};margin-top:1px;font-variant-numeric:tabular-nums;} .prd-cat.on .u{color:rgba(255,255,255,.7);}
      .prd-cat .beat{position:absolute;top:9px;right:9px;width:8px;height:8px;border-radius:50%;background:${C.red};} .prd-cat .beat::after{content:'';position:absolute;inset:-4px;border-radius:50%;border:2px solid ${C.red};opacity:0;animation:prd-ring 1.8s ease-out infinite;}
      @keyframes prd-ring{0%{transform:scale(.5);opacity:.8}100%{transform:scale(1.6);opacity:0}}
      @keyframes prd-pulse{0%,100%{transform:scale(1)}50%{transform:scale(1.06)}}
      @keyframes prd-drift{0%{transform:translateX(0)}50%{transform:translateX(4px)}100%{transform:translateX(0)}}
      @media(prefers-reduced-motion:reduce){.prd *{animation:none!important}}
      /* tiles */
      .prd-foot{position:sticky;bottom:0;z-index:6;margin:14px -4px 0;padding:8px 4px 10px;background:rgba(245,245,247,.88);backdrop-filter:blur(10px);-webkit-backdrop-filter:blur(10px);border-top:0.5px solid ${C.line};}
      .prd-tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));gap:8px;}
      .prd-tile{background:#fff;border:0.5px solid ${C.line};border-radius:12px;padding:9px 12px 8px;position:relative;overflow:hidden;}
      .prd-tile::before{content:'';position:absolute;left:0;top:0;bottom:0;width:3px;background:var(--acc,${C.faint});}
      .prd-tile .k{font-size:9.5px;letter-spacing:.08em;text-transform:uppercase;color:${C.mute};font-weight:600;} .prd-tile .v{font-size:20px;font-weight:700;letter-spacing:-.02em;margin-top:2px;line-height:1.1;display:inline-block;font-variant-numeric:tabular-nums;} .prd-tile .s{font-size:10px;color:${C.dim};margin-top:1px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;}
      .prd-tile.beat .v{animation:prd-pulse 2.4s ease-in-out infinite;transform-origin:left center;color:${C.wine};}
      .prd-bar{display:flex;height:6px;border-radius:3px;overflow:hidden;background:${C.tint};} .prd-bar i{display:block;height:100%;}
      /* chips + view switch */
      .prd-row{display:flex;align-items:center;gap:8px;flex-wrap:wrap;margin:0 0 14px;} .prd-row input[type=search]{flex:1 1 220px;min-width:180px;height:30px;font:inherit;font-size:11.5px;color:${C.ink};background:#fff;border:0.5px solid rgba(0,0,0,.18);border-radius:8px;padding:0 10px;} .prd-row input[type=search]::placeholder{font-size:11.5px;color:${C.faint};} .prd-row select{font:inherit;font-size:11.5px;height:30px;border:0.5px solid rgba(0,0,0,.18);border-radius:8px;background:#fff;color:${C.ink};padding:0 8px;}
      .prd-chip{font-size:11px;font-weight:500;padding:5px 11px;border-radius:999px;border:0.5px solid rgba(0,0,0,.14);background:#fff;color:${C.mute};cursor:pointer;display:inline-flex;gap:6px;align-items:center;font-family:inherit;}
      .prd-chip b{font-weight:600;color:${C.ink};} .prd-chip.on{background:${C.ink};color:#fff;border-color:${C.ink};} .prd-chip.on b{color:#fff;}
      .prd-chip .dot{width:7px;height:7px;border-radius:50%;background:var(--c);}
      .prd-seg{display:inline-flex;background:${C.tint};border:0.5px solid rgba(0,0,0,.06);border-radius:9px;padding:3px;margin-left:auto;}
      .prd-seg button{font:inherit;font-size:11px;font-weight:500;border:0;background:transparent;color:${C.mute};padding:5px 12px;border-radius:7px;cursor:pointer;} .prd-seg button.on{background:#fff;color:${C.wine};box-shadow:0 1px 3px rgba(0,0,0,.12);}
      .prd-active{font-size:11px;color:${C.mute};display:flex;gap:6px;align-items:center;flex-wrap:wrap;margin:-6px 0 12px;} .prd-active span{background:#fff;border:0.5px solid ${C.line};border-radius:999px;padding:3px 9px;display:inline-flex;gap:6px;align-items:center;} .prd-active a{color:${C.wine};cursor:pointer;font-weight:600;}
      /* dashboard */
      .prd-grid2{display:grid;grid-template-columns:1fr 1fr;gap:12px;margin-bottom:12px;}
      .prd-card{background:#fff;border:0.5px solid ${C.line};border-radius:12px;padding:14px 16px;min-width:0;}
      .prd-card .t{font-size:12.5px;font-weight:600;display:flex;align-items:center;justify-content:space-between;gap:8px;} .prd-card .t small{font-weight:400;color:${C.dim};font-size:10.5px;}
      .prd-leg{display:flex;gap:12px;font-size:10px;color:${C.mute};margin-top:8px;flex-wrap:wrap;} .prd-leg i{display:inline-block;width:9px;height:9px;border-radius:2px;margin-right:4px;vertical-align:-1px;}
      /* landing runway */
      .prd-run{display:flex;gap:6px;overflow-x:auto;padding:10px 2px 8px;margin:6px -2px 0;scrollbar-width:thin;align-items:stretch;}
      .prd-day{flex:1 0 118px;min-width:118px;border-radius:12px;background:#FAFAF8;border:0.5px solid rgba(0,0,0,.05);padding:8px 8px 6px;display:flex;flex-direction:column;gap:6px;position:relative;cursor:pointer;transition:border-color .15s,background .15s;}
      .prd-day.empty{flex:0 0 30px;min-width:30px;background:transparent;border:0;border-left:1px dashed rgba(0,0,0,.12);border-radius:0;cursor:default;align-items:center;justify-content:center;} .prd-day.empty .dh{writing-mode:vertical-rl;transform:rotate(180deg);font-size:9.5px;color:${C.faint};white-space:nowrap;}
      .prd-day.wkend:not(.empty){background:#F4F4F2;} .prd-day:not(.empty):hover{border-color:rgba(0,0,0,.18);} .prd-day.on{border-color:${C.ink};background:#fff;}
      .prd-day.today{border-color:${C.wine};background:linear-gradient(120deg,#fff 0%,#FFF3F6 40%,#fff 60%);background-size:260% 100%;animation:prd-sweep 3.2s linear infinite;}
      @keyframes prd-sweep{0%{background-position:120% 0}100%{background-position:-140% 0}}
      .prd-day .dh{font-size:10px;color:${C.mute};display:flex;justify-content:space-between;align-items:baseline;} .prd-day .dh b{color:${C.ink};font-size:11.5px;} .prd-day.today .dh b{color:${C.wine};}
      .prd-day .dh .u{font-variant-numeric:tabular-nums;font-weight:600;color:${C.ink};}
      .prd-day .pcs{display:flex;flex-wrap:wrap;gap:5px;align-content:flex-start;flex:1;}
      .prd-pc{display:inline-flex;align-items:center;gap:5px;border-radius:999px;padding:3px 9px 3px 6px;font-size:10px;font-weight:600;color:${C.ink};background:#fff;border:1px solid ${C.ink};cursor:pointer;white-space:nowrap;opacity:0;transform:translateY(6px);animation:prd-in .45s cubic-bezier(.2,.8,.2,1) forwards;animation-delay:var(--d,0ms);transition:transform .15s,box-shadow .15s;position:relative;}
      .prd-pc:hover{transform:translateY(-1px) scale(1.04);box-shadow:0 4px 12px rgba(0,0,0,.14);} .prd-pc.on{outline:2px solid ${C.ink};outline-offset:1px;}
      .prd-pc svg{width:13px;height:13px;flex:none;color:${C.ink};} .prd-pc .st{width:6px;height:6px;border-radius:50%;background:var(--c);flex:none;} .prd-pc.big{font-size:11px;padding:5px 10px 5px 6px;} .prd-pc.big svg{width:16px;height:16px;} .prd-pc.huge{font-size:12px;padding:7px 12px 7px 8px;} .prd-pc.huge svg{width:19px;height:19px;}
      .prd-pc.late::after{content:'';position:absolute;inset:-3px;border-radius:999px;border:1.5px solid ${C.red};animation:prd-breathe 2.2s ease-in-out infinite;pointer-events:none;}
      @keyframes prd-in{to{opacity:1;transform:translateY(0)}} @keyframes prd-breathe{0%,100%{opacity:0;transform:scale(1)}50%{opacity:.7;transform:scale(1.06)}}
      .prd-day .tot{height:4px;border-radius:2px;background:${C.tint};position:relative;overflow:visible;} .prd-day .tot i{position:absolute;left:0;top:0;bottom:0;border-radius:2px;background:var(--c,${C.ink});} .prd-day .tot em{position:absolute;top:-3px;width:2px;height:10px;background:${C.ink};opacity:.55;}
      .prd-day .pf{font-size:9.5px;color:${C.dim};display:flex;justify-content:space-between;} .prd-day .pf b{color:${C.wine};font-weight:600;}
      .prd-today-dot{width:8px;height:8px;border-radius:50%;background:${C.wine};position:absolute;top:-4px;left:50%;margin-left:-4px;} .prd-today-dot::after{content:'';position:absolute;inset:-5px;border-radius:50%;border:2px solid ${C.wine};animation:prd-ring 1.8s ease-out infinite;}
      .prd-hbar{display:grid;grid-template-columns:minmax(90px,140px) 1fr 60px;gap:10px;align-items:center;font-size:11.5px;padding:6px 0;border-bottom:0.5px solid rgba(0,0,0,.04);cursor:pointer;} .prd-hbar:hover .n{color:${C.wine};} .prd-hbar .n{font-weight:500;white-space:nowrap;overflow:hidden;text-overflow:ellipsis;} .prd-hbar .u{text-align:right;font-variant-numeric:tabular-nums;color:${C.mute};} .prd-hbar.on .n{color:${C.wine};font-weight:600;}
      .prd-buck{display:grid;grid-template-columns:repeat(4,1fr);gap:8px;margin-top:10px;} .prd-buck div{border:0.5px solid ${C.line};border-radius:10px;padding:10px 10px 12px;cursor:pointer;text-align:center;position:relative;overflow:hidden;} .prd-buck div:hover{border-color:${C.wine};} .prd-buck div.on{background:${C.ink};color:#fff;border-color:${C.ink};}
      .prd-buck div .fill{position:absolute;left:0;right:0;bottom:0;height:var(--h,0%);background:linear-gradient(180deg,rgba(226,75,74,.10),rgba(226,75,74,.28));transform-origin:bottom;animation:prd-rise .9s cubic-bezier(.2,.8,.2,1) both;pointer-events:none;} .prd-buck div.on .fill{background:linear-gradient(180deg,rgba(255,255,255,.06),rgba(255,255,255,.18));}
      .prd-buck div.worst::after{content:'';position:absolute;inset:0;border-radius:10px;border:1.5px solid ${C.red};animation:prd-breathe 2.4s ease-in-out infinite;pointer-events:none;} .prd-buck div > *{position:relative;}
      @keyframes prd-rise{from{transform:scaleY(0)}to{transform:scaleY(1)}}
      .prd-axis{position:relative;height:var(--h,96px);margin:14px 4px 0;border-bottom:1px solid ${C.line};overflow:hidden;} .prd-axis .dot .n{position:absolute;top:-6px;right:-6px;min-width:16px;height:16px;border-radius:8px;background:${C.ink};color:#fff;font-size:9.5px;font-weight:700;display:flex;align-items:center;justify-content:center;padding:0 4px;font-style:normal;} .prd-axis .tk{position:absolute;bottom:-16px;font-size:9.5px;color:${C.dim};transform:translateX(-50%);} .prd-axis .tk i{position:absolute;left:50%;bottom:16px;width:1px;height:6px;background:${C.line};}
      .prd-axis .dot{position:absolute;bottom:var(--y,8px);width:var(--s);height:var(--s);border-radius:50%;background:var(--c);border:1.5px solid #fff;box-shadow:0 1px 4px rgba(0,0,0,.18);transform:translateX(-50%);left:var(--x);cursor:pointer;animation:prd-slide 1.1s cubic-bezier(.2,.8,.2,1) both;animation-delay:var(--d,0ms);display:flex;align-items:center;justify-content:center;color:${C.ink};} .prd-axis .dot svg{width:55%;height:55%;} .prd-axis .dot:hover{z-index:2;transform:translateX(-50%) scale(1.15);}
      @keyframes prd-slide{from{left:0;opacity:0}to{left:var(--x);opacity:1}}
      .prd-axis .zero{position:absolute;left:0;bottom:0;top:0;width:1px;background:${C.ink};opacity:.5;} .prd-axis .lab{position:absolute;top:0;left:4px;font-size:9.5px;color:${C.dim};}
      .prd-buck b{display:block;font-size:18px;font-weight:700;letter-spacing:-.02em;} .prd-buck small{font-size:10px;color:${C.dim};} .prd-buck div.on small{color:rgba(255,255,255,.7);} .prd-buck em{font-style:normal;font-size:10px;display:block;color:${C.mute};margin-top:2px;} .prd-buck div.on em{color:#fff;}
      /* journey board */
      .prd-board{display:grid;grid-template-columns:repeat(8,minmax(150px,1fr));gap:8px;overflow-x:auto;padding-bottom:6px;margin-bottom:12px;}
      .prd-col{background:${C.tint};border-radius:12px;padding:10px;min-height:160px;display:flex;flex-direction:column;gap:8px;} .prd-col .h{font-size:10px;letter-spacing:.08em;text-transform:uppercase;color:${C.mute};font-weight:600;display:flex;justify-content:space-between;align-items:center;} .prd-col .h b{font-size:12px;color:${C.ink};letter-spacing:0;text-transform:none;}
      .prd-col .h small{display:block;font-weight:400;color:${C.dim};letter-spacing:0;text-transform:none;}
      .prd-mv{background:#fff;border:0.5px solid ${C.line};border-radius:10px;padding:9px 10px;cursor:pointer;position:relative;transition:transform .15s,box-shadow .15s;} .prd-mv:hover{transform:translateY(-1px);box-shadow:0 6px 16px rgba(0,0,0,.08);}
      .prd-mv .r{font-size:11.5px;font-weight:600;display:flex;align-items:center;gap:6px;} .prd-mv .r svg{width:14px;height:14px;color:${C.mute};flex:none;} .prd-mv.moving .r svg{animation:prd-drift 2.4s ease-in-out infinite;}
      .prd-mv .m{font-size:10.5px;color:${C.mute};margin-top:3px;} .prd-mv .f{font-size:10.5px;margin-top:5px;display:flex;justify-content:space-between;align-items:center;} .prd-mv .f b{font-variant-numeric:tabular-nums;}
      .prd-pill{display:inline-block;font-size:10px;font-weight:600;padding:2px 8px;border-radius:999px;white-space:nowrap;}
      .prd-mv .risk{position:absolute;top:8px;right:8px;width:7px;height:7px;border-radius:50%;background:${C.red};} .prd-mv .risk::after{content:'';position:absolute;inset:-4px;border-radius:50%;border:2px solid ${C.red};animation:prd-ring 1.8s ease-out infinite;}
      .prd-mv .risk.amber{background:${C.amber};} .prd-mv .risk.amber::after{border-color:${C.amber};}
      .prd-stub{background:#fff;border:0.5px dashed rgba(0,0,0,.14);border-radius:10px;padding:9px 10px;font-size:11px;color:${C.mute};cursor:pointer;} .prd-stub b{display:block;color:${C.ink};font-size:12px;}
      /* product grid (a chosen category) */
      .prd-pgrid{display:grid;grid-template-columns:repeat(auto-fill,minmax(380px,1fr));gap:10px;margin-bottom:12px;}
      .prd-pcard{background:#fff;border:0.5px solid ${C.line};border-left:3px solid var(--acc,${C.faint});border-radius:12px;padding:12px 14px;display:grid;grid-template-columns:44px 1fr auto;gap:12px;align-items:start;cursor:pointer;opacity:0;transform:translateY(8px);animation:prd-in .5s cubic-bezier(.2,.8,.2,1) forwards;animation-delay:var(--d,0ms);transition:box-shadow .15s;}
      .prd-pcard:hover{box-shadow:0 8px 20px rgba(0,0,0,.08);} .prd-pcard.open{grid-column:1 / -1;}
      .prd-pcard .ic{width:44px;height:44px;border-radius:11px;background:${C.tint};display:flex;align-items:center;justify-content:center;overflow:hidden;} .prd-pcard .ic svg{width:22px;height:22px;color:${C.ink};} .prd-pcard .ic img{width:100%;height:100%;object-fit:cover;}
      .prd-pcard .nm{font-size:12.5px;font-weight:600;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;} .prd-pcard .d{font-size:10.5px;color:${C.mute};margin-top:2px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;}
      .prd-pcard .rt{text-align:right;white-space:nowrap;flex:none;} .prd-pcard .bd{min-width:0;} .prd-pcard .rt .mv{display:block;font-size:10.5px;color:${C.sky};margin-top:2px;} .prd-pcard .sz{grid-column:1 / -1;margin:4px -14px -12px;border-top:0.5px solid ${C.line};} .prd-pcard .sz .prd-tbl-wrap{padding-left:0;}
      /* list */
      .prd-group{background:#fff;border:0.5px solid ${C.line};border-radius:12px;margin-bottom:10px;overflow:hidden;}
      .prd-brand{display:grid;grid-template-columns:18px 260px 1fr 90px 90px 90px;gap:12px;align-items:center;padding:11px 16px;cursor:pointer;border-bottom:0.5px solid rgba(0,0,0,.04);} .prd-brand:hover{background:#FAFAF8;}
      .prd-brand .nm{font-size:12.5px;font-weight:600;} .prd-brand .nm small{font-weight:400;color:${C.dim};margin-left:6px;}
      .num{font-size:11.5px;text-align:right;font-variant-numeric:tabular-nums;} .num small{display:block;font-size:9.5px;color:${C.dim};text-transform:uppercase;letter-spacing:.06em;} .num.bad{color:${C.wine};font-weight:600;} .num.good{color:#4A6A00;}
      .prd-caret{width:14px;height:14px;transition:transform .15s;color:${C.dim};} .open > .prd-caret,.prd-brand.open .prd-caret,.prd-prod.open .prd-caret{transform:rotate(90deg);}
      .prd-prod{display:grid;grid-template-columns:18px 34px minmax(160px,1.6fr) minmax(90px,1fr) 70px 90px 110px 110px;gap:10px;align-items:center;padding:8px 16px 8px 30px;cursor:pointer;border-bottom:0.5px solid rgba(0,0,0,.04);background:#FCFCFB;} .prd-prod:hover{background:#F7F7F5;}
      .prd-prod .ic{width:34px;height:34px;border-radius:9px;background:${C.tint};display:flex;align-items:center;justify-content:center;overflow:hidden;} .prd-prod .ic svg{width:18px;height:18px;color:${C.wine};} .prd-prod .ic img{width:100%;height:100%;object-fit:cover;}
      .prd-prod .nm{font-size:12px;font-weight:500;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;} .prd-prod .d{font-size:10.5px;color:${C.mute};overflow:hidden;text-overflow:ellipsis;white-space:nowrap;}
      .prd-prod .mv{font-size:11px;color:${C.sky};cursor:pointer;} .prd-prod .mv:hover{text-decoration:underline;}
      .prd-tbl{width:100%;border-collapse:collapse;font-size:11.5px;} .prd-tbl th{font-size:9.5px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600;text-align:left;padding:6px 10px;border-bottom:0.5px solid ${C.line};background:#FAFAF8;white-space:nowrap;}
      .prd-tbl td{padding:6px 10px;border-bottom:0.5px solid rgba(0,0,0,.04);} .prd-tbl td.r,.prd-tbl th.r{text-align:right;font-variant-numeric:tabular-nums;} .prd-tbl td.sku{font-weight:600;cursor:pointer;} .prd-tbl td.sku:hover{color:${C.wine};}
      .prd-tbl-wrap{overflow-x:auto;padding-left:30px;background:#fff;} .prd-late{font-size:10px;color:${C.wine};margin-left:4px;}
      .prd-note{background:#FFF4D6;border:0.5px solid rgba(199,122,0,.25);border-radius:10px;padding:9px 13px;font-size:11.5px;color:#7A4B00;margin-bottom:12px;}
      .prd-empty{text-align:center;color:${C.mute};padding:40px 20px;font-size:12.5px;}
      /* journey modal */
      .prd-ov{position:fixed;inset:0;background:rgba(20,8,12,.42);backdrop-filter:blur(1.5px);z-index:9700;display:flex;align-items:center;justify-content:center;padding:20px;}
      .prd-modal{background:#fff;border-radius:16px;width:min(920px,100%);max-height:92vh;overflow:auto;box-shadow:0 30px 80px rgba(0,0,0,.3);padding:20px 22px;position:relative;}
      .prd-modal .x{position:absolute;top:12px;right:12px;width:28px;height:28px;border-radius:8px;border:0.5px solid ${C.line};background:#fff;cursor:pointer;font-size:14px;}
      .prd-modal h3{margin:0;font-size:18px;font-weight:700;letter-spacing:-.02em;display:flex;align-items:center;gap:8px;} .prd-modal h3 svg{width:18px;height:18px;color:${C.wine};} .prd-modal .meta{font-size:11.5px;color:${C.mute};margin-top:4px;}
      .prd-steps{display:grid;grid-template-columns:repeat(6,1fr);gap:0;margin:18px 0 6px;position:relative;} .prd-steps::before{content:'';position:absolute;left:8%;right:8%;top:11px;height:2px;background:${C.tint};}
      .prd-step{text-align:center;position:relative;font-size:10.5px;} .prd-step .dot{width:24px;height:24px;border-radius:50%;margin:0 auto 6px;border:2px solid ${C.faint};background:#fff;display:flex;align-items:center;justify-content:center;position:relative;} .prd-step .dot svg{width:12px;height:12px;}
      .prd-step.done .dot{background:${C.lime};border-color:${C.lime};color:#1C1C1E;} .prd-step.late .dot{background:${C.red};border-color:${C.red};color:#fff;} .prd-step.amended .dot{background:${C.amber};border-color:${C.amber};} .prd-step.next .dot{border-color:${C.wine};} .prd-step.next .dot::after{content:'';position:absolute;inset:-5px;border-radius:50%;border:2px solid ${C.wine};animation:prd-ring 1.8s ease-out infinite;}
      .prd-step .l{font-weight:600;} .prd-step .p{color:${C.mute};} .prd-step .a{color:${C.ink};} .prd-step.late .a{color:${C.wine};font-weight:600;}
      .prd-promise{display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin:14px 0;} .prd-promise div{background:${C.tint};border-radius:10px;padding:10px 12px;} .prd-promise .k{font-size:10px;text-transform:uppercase;letter-spacing:.08em;color:${C.mute};font-weight:600;} .prd-promise .v{font-size:16px;font-weight:700;margin-top:3px;} .prd-promise .v.bad{color:${C.wine};}
      .prd-modal .acts{display:flex;gap:8px;margin-top:14px;flex-wrap:wrap;}
      @media(max-width:1100px){.prd-grid,.prd-grid2{grid-template-columns:1fr;} .prd-prod{grid-template-columns:18px 34px 1fr 90px 90px;} .prd-prod > :nth-child(4),.prd-prod > :nth-child(5),.prd-prod > :nth-child(8){display:none;} .prd-brand{grid-template-columns:18px 1fr 80px 70px;} .prd-brand > :nth-child(3),.prd-brand > :nth-child(5){display:none;}}
    `;
    document.head.appendChild(s);
  }

  // ── nav + route ──
  function injectNav() {
    if (el('nav-products')) return;
    const nav = el('pn-nav-items'); const after = el('nav-map'); if (!nav || !after) return;
    const a = document.createElement('a'); a.className = 'pn-nav-item'; a.id = 'nav-products'; a.href = '#products'; a.textContent = 'Products';
    a.onclick = (e) => { e.preventDefault(); window.show('#products'); };
    after.insertAdjacentElement('afterend', a); gateNav();
  }
  // Same audience as the API route: client and internal organisations. Suppliers see no Products item.
  function gateNav() {
    const a = el('nav-products'); if (!a) return;
    const role = window._pnRoleKey || document.body.getAttribute('data-pn-role') || '';
    const map = el('nav-map'); const mapHidden = map && map.style.display === 'none';
    const want = (role === 'org:supplier_auth' || mapHidden) ? 'none' : '';
    if (a.style.display !== want) a.style.display = want;   // only touch the DOM on a change: the observer below would otherwise loop
  }
  function section() {
    let s = el('page-products');
    if (!s) { s = document.createElement('section'); s.id = 'page-products'; s.className = 'hidden'; s.style.display = 'none'; const main = document.querySelector('main.vo-wrap') || document.querySelector('main'); if (main) main.appendChild(s); }
    return s;
  }
  const PAGES = ['page-dashboard', 'page-intake', 'page-exec', 'page-receiving', 'page-reports', 'page-map', 'page-finance', 'page-d2d', 'page-elevate', 'page-uid-labels', 'page-flow', 'page-performance', 'page-simulator'];
  function wrapRouter() {
    if (window.__prdRouted) return; window.__prdRouted = true;
    const orig = window.show;
    window.show = function (hash) {
      let h = String(hash || location.hash || '').trim(); if (h.startsWith('#/')) h = '#' + h.slice(2);
      if (h === '#products') {
        PAGES.forEach(id => { const p = el(id); if (p) { p.classList.add('hidden'); p.style.display = 'none'; } });
        if (typeof window.hideReceivingPage === 'function') { try { window.hideReceivingPage(); } catch (_) {} }
        if (location.hash !== '#products') history.replaceState(null, '', '#products');
        const s = section(); s.classList.remove('hidden'); s.style.display = 'block';
        document.querySelectorAll('.pn-nav-item').forEach(x => x.classList.remove('active')); const n = el('nav-products'); if (n) n.classList.add('active');
        st.isOpen = true; open().catch(e => console.error('[products] open failed', e));
        return;
      }
      st.isOpen = false; const s = el('page-products'); if (s) { s.classList.add('hidden'); s.style.display = 'none'; }
      closeModal();
      if (typeof orig === 'function') return orig.apply(this, arguments);
    };
  }

  // ── data ──
  async function open(force) {
    styles(); section();
    if (!st.from || !st.to) Object.assign(st, defaults());
    if (!st.data || force) {
      st.loading = true; st.err = null; render();
      try { st.data = await req('/products/status?' + new URLSearchParams({ from: st.from, to: st.to })); }
      catch (e) { st.err = e; st.data = null; }
      st.loading = false;
    }
    render();
  }
  S.open = open;
  S.setFilter = (patch) => { Object.assign(st, patch || {}); render(); };
  S.setView = (v) => { st.view = v; try { localStorage.setItem('products_view', v); } catch (_) {} render(); };
  async function download() {
    const b = el('prd-dl'); if (b) { b.disabled = true; b.textContent = 'Building…'; }
    try {
      const p = new URLSearchParams({ from: st.from, to: st.to }); if (st.category) p.set('category', st.category); if (st.brand) p.set('brand', st.brand); if (st.supplier) p.set('supplier', st.supplier); if (st.status) p.set('status', st.status); if (st.q) p.set('q', st.q);
      const r = await fetch(apiBase() + '/products/status.xlsx?' + p, { headers: await headers() }); if (!r.ok) throw new Error('HTTP ' + r.status);
      const blob = await r.blob(); const a = document.createElement('a'); a.href = URL.createObjectURL(blob); a.download = `Products_${st.from}_to_${st.to}.xlsx`; document.body.appendChild(a); a.click(); setTimeout(() => { URL.revokeObjectURL(a.href); a.remove(); }, 1500);
    } catch (e) { alert('Could not build the workbook: ' + (e.message || e)); }
    finally { if (b) { b.disabled = false; b.innerHTML = DL_LABEL; } }
  }
  const MAIL_LABEL = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="5" width="18" height="14" rx="2"/><path d="M3 7l9 6 9-6"/></svg>Email';
  const filterParams = () => { const f = { from: st.from, to: st.to }; if (st.category) f.category = st.category; if (st.brand) f.brand = st.brand; if (st.supplier) f.supplier = st.supplier; if (st.status) f.status = st.status; if (st.q) f.q = st.q; return f; };
  // E-mail this view: addresses typed in, an optional note, the workbook attached. Sent by the server from the Pulse sender.
  function emailView() {
    closeModal(); const f = filterParams(); const what = [st.category ? (CAT[st.category] || st.category) : null, st.brand, st.supplier, st.status ? (STATUS[st.status] || {}).label : null].filter(Boolean).join(' · ');
    const o = document.createElement('div'); o.id = 'prd-ov'; o.className = 'prd-ov';
    o.innerHTML = `<div class="prd-modal" style="width:min(560px,100%)"><button class="x" data-x>✕</button><h3>${MAIL_LABEL.replace('Email', '')}E-mail this view</h3>
      <div class="meta">Plan weeks ${esc(st.from)} to ${esc(st.to)}${what ? ' · ' + esc(what) : ''} · the tiles, what is behind the promise, the next 7 days, and the workbook attached.</div>
      <label style="display:block;margin-top:14px;font-size:10px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600">To <span style="text-transform:none;letter-spacing:0;font-weight:400">(comma-separated, up to 10)</span></label>
      <textarea id="prd-mail-to" rows="2" style="width:100%;font:inherit;font-size:12.5px;border:0.5px solid rgba(0,0,0,.18);border-radius:8px;padding:8px 10px;margin-top:4px" placeholder="name@client.com, buyer@client.com"></textarea>
      <label style="display:block;margin-top:10px;font-size:10px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600">Subject</label>
      <input id="prd-mail-subject" style="width:100%;font:inherit;font-size:12.5px;border:0.5px solid rgba(0,0,0,.18);border-radius:8px;padding:8px 10px;margin-top:4px" value="Products — what is landing, ${esc(st.from)} to ${esc(st.to)}${what ? ' — ' + esc(what) : ''}">
      <label style="display:block;margin-top:10px;font-size:10px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600">Note <span style="text-transform:none;letter-spacing:0;font-weight:400">(optional, goes at the top)</span></label>
      <textarea id="prd-mail-note" rows="3" style="width:100%;font:inherit;font-size:12.5px;border:0.5px solid rgba(0,0,0,.18);border-radius:8px;padding:8px 10px;margin-top:4px" placeholder="Two products slipped a week on the Yantian sailing; the rest is on plan."></textarea>
      <div class="acts"><button class="prd-btn wine" data-send>Send</button><button class="prd-btn ghost" data-x>Cancel</button><span id="prd-mail-msg" style="font-size:11.5px;color:${C.mute};align-self:center"></span></div></div>`;
    document.body.appendChild(o); o.onclick = (e) => { if (e.target === o || e.target.closest('[data-x]')) closeModal(); }; setTimeout(() => el('prd-mail-to').focus(), 30);
    o.querySelector('[data-send]').onclick = async () => { const to = el('prd-mail-to').value, note = el('prd-mail-note').value, subject = el('prd-mail-subject').value, msg = el('prd-mail-msg'), btn = o.querySelector('[data-send]');
      if (!to.trim()) { msg.textContent = 'Enter at least one address.'; return; } btn.disabled = true; msg.textContent = 'Sending…';
      try { const r = await req('/products/status/email', { method: 'POST', body: JSON.stringify({ to, note, subject, filters: f }) }); msg.textContent = 'Sent to ' + r.to.join(', '); btn.textContent = 'Sent'; setTimeout(closeModal, 1400); }
      catch (e) { btn.disabled = false; msg.textContent = e.message || 'Could not send'; } };
  }
  S.emailView = emailView;
  const DL_LABEL = '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M12 3v12M6 11l6 6 6-6"/><path d="M4 21h16"/></svg>Excel';

  // ── filters apply client-side on the loaded range, so a chip or a search never re-fetches ──
  const bucketOf = (d) => d == null || d <= 0 ? '' : d <= 3 ? '1-3' : d <= 7 ? '4-7' : d <= 14 ? '8-14' : '15+';
  function filtered(ignore) {
    const d = st.data; if (!d) return []; const ig = ignore || {};
    const q = st.q.trim().toLowerCase();
    return (d.items || []).filter(i => {
      if (!ig.status && st.status && (st.status === 'delayed' ? !isLate(i) : st.status === 'delivered' ? i.status !== 'delivered' : i.status !== st.status)) return false;
      if (!ig.category && st.category && i.category !== st.category) return false;
      if (!ig.supplier && st.supplier && i.supplier !== st.supplier) return false;
      if (!ig.brand && st.brand && i.brand !== st.brand) return false;
      if (!ig.day && st.day && (i.actual_fc || i.current_fc) !== st.day) return false;
      if (!ig.bucket && st.bucket && bucketOf(i.days_late) !== st.bucket) return false;
      if (q && ![i.sku, i.po, i.description, i.brand, i.department, i.colour, i.size, i.style, i.supplier, i.ticket, i.movement && i.movement.reference].some(v => String(v || '').toLowerCase().includes(q))) return false;
      return true;
    });
  }
  const sum = (arr, f) => arr.reduce((a, i) => a + (f(i) || 0), 0);
  const by = (arr, f) => { const m = new Map(); for (const i of arr) { const k = f(i); if (!m.has(k)) m.set(k, []); m.get(k).push(i); } return [...m]; };
  function tally(rows) {
    const t = { units: sum(rows, i => i.planned_units), lines: rows.length, applied: sum(rows, i => i.applied_units) }; const u = (s) => sum(rows.filter(i => statusOf(i) === s), i => i.planned_units);
    t.delayed = u('delayed') + u('delivered_late'); t.on_time = u('on_time') + u('delivered'); t.not_booked = u('not_booked') + u('untracked'); t.delivered = u('delivered') + u('delivered_late');
    const judged = t.delayed + t.on_time; t.on_time_pct = judged ? Math.round(t.on_time / judged * 1000) / 10 : null;
    const late = rows.filter(i => i.days_late > 0).map(i => i.days_late); t.worst = late.length ? Math.max(...late) : 0;
    return t;
  }
  const bar = (t) => { const tot = Math.max(1, t.units); const seg = (n, c) => n ? `<i style="width:${(n / tot * 100).toFixed(1)}%;background:${c}"></i>` : ''; return `<div class="prd-bar">${seg(t.on_time, C.lime)}${seg(t.delayed, C.red)}${seg(t.not_booked, '#D9D9D6')}</div>`; };
  // The status of a product (one style, many sizes): delayed if any size is, else delivered if all are, else on time / not booked.
  function productStatus(rows) { const s = rows.map(statusOf); if (s.includes('delayed')) return 'delayed'; if (s.includes('delivered_late')) return 'delivered_late'; if (s.every(x => x === 'delivered')) return 'delivered'; if (s.includes('on_time')) return 'on_time'; if (s.includes('not_booked')) return 'not_booked'; return s[0] || 'untracked'; }

  // ── paint ──
  function render() {
    applyPickupLabels(); const s = section(); const d = st.data;
    const chips = [['', 'All', null], ['delayed', 'Delayed', C.red], ['on_time', 'On time', C.lime], ['delivered', 'Delivered', '#3A3A3C'], ['not_booked', 'Not booked', '#D9D9D6']];
    const base = filtered({ status: true }); const counts = {}; for (const [k] of chips) counts[k] = base.filter(i => !k || (k === 'delayed' ? isLate(i) : i.status === k)).length;
    const opt = (list, cur, all) => `<option value="">${esc(all)}</option>` + (list || []).map(v => `<option value="${esc(v)}"${v === cur ? ' selected' : ''}>${esc(v)}</option>`).join('');
    const rows = filtered(); const T = d ? tally(rows) : null;
    const tiles = !T ? '' : `<div class="prd-foot"><div class="prd-tiles">
        <div class="prd-tile" style="--acc:${C.ink}"><div class="k">Planned units</div><div class="v">${nf(T.units)}</div><div class="s">${nf(T.lines)} PO × SKU lines · ${d.weeks.length} week${d.weeks.length === 1 ? '' : 's'}</div></div>
        <div class="prd-tile" style="--acc:${T.on_time_pct == null ? C.faint : T.on_time_pct >= 90 ? C.lime : T.on_time_pct >= 75 ? C.amber : C.red}"><div class="k">On time</div><div class="v">${pct(T.on_time_pct)}</div><div class="s">of judged units, against the planned FC date</div></div>
        <div class="prd-tile${T.delayed ? ' beat' : ''}" style="--acc:${C.red}"><div class="k">Delayed</div><div class="v">${nf(T.delayed)}</div><div class="s">${nf(rows.filter(isLate).length)} lines · ${nf(sum(rows.filter(i => statusOf(i) === 'delivered_late'), i => i.planned_units))} already landed late</div></div>
        <div class="prd-tile" style="--acc:${T.worst ? C.amber : C.faint}"><div class="k">Days late</div><div class="v">${(() => { const l = rows.filter(i => i.days_late > 0).map(i => i.days_late).sort((a, b) => a - b); return l.length ? nf(l[Math.floor(l.length / 2)]) : '—'; })()}</div><div class="s">median · worst ${T.worst ? nf(T.worst) + ' days' : '—'}</div></div>
        <div class="prd-tile" style="--acc:#3A3A3C"><div class="k">Delivered</div><div class="v">${nf(T.delivered)}</div><div class="s">${nf(rows.filter(i => i.status === 'delivered').length)} line${rows.filter(i => i.status === 'delivered').length === 1 ? '' : 's'} received at the FC</div></div>
        <div class="prd-tile" style="--acc:#D9D9D6"><div class="k">Not booked</div><div class="v">${nf(sum(rows.filter(i => i.status === 'not_booked'), i => i.planned_units))}</div><div class="s">${nf(rows.filter(i => i.status === 'not_booked').length)} line${rows.filter(i => i.status === 'not_booked').length === 1 ? '' : 's'} with no movement yet</div></div>
      </div></div>`;
    const notes = [];
    if (d && d.summary.untracked.lines) { const n = d.weeks.filter(w => w < d.cutover_week).length; notes.push(`${nf(d.summary.untracked.units)} units in ${n} week${n === 1 ? '' : 's'} before ${wk(d.cutover_week)} have no movement model and are shown as untracked.`); }
    if (d && d.weeks_no_plan.length && d.weeks_no_plan.length < d.weeks.length) notes.push(`No plan uploaded for ${d.weeks_no_plan.map(wk).join(', ')}.`);
    const active = []; if (st.category) active.push(['category', CAT[st.category] || st.category]); if (st.brand) active.push(['brand', st.brand]); if (st.supplier) active.push(['supplier', st.supplier]); if (st.day) active.push(['day', 'landing ' + dmy(st.day)]); if (st.bucket) active.push(['bucket', st.bucket + ' days late']);

    s.innerHTML = `<div class="prd">
      <div class="prd-head">
        <div><div class="prd-eyebrow">Products</div><div class="prd-h1">What is landing, <em>and when</em></div>
          <div class="prd-sub">Every planned PO × SKU judged against the FC receipt date first promised for the movement carrying it. Click a product type, a brand, a day or a movement to drill in.</div></div>
        <div class="prd-ctl">
          <label>From <input type="date" id="prd-from" value="${esc(st.from || '')}"></label>
          <label>To <input type="date" id="prd-to" value="${esc(st.to || '')}"></label>
          <button class="prd-btn" id="prd-go">Show</button>
          ${d ? `<button class="prd-btn ghost" id="prd-dl" title="Download these figures as a workbook">${DL_LABEL}</button><button class="prd-btn ghost" id="prd-mail" title="E-mail this view, workbook attached">${MAIL_LABEL}</button>` : ''}
        </div>
      </div>
      ${st.err ? `<div class="prd-note" style="background:#FBE9EE;border-color:rgba(153,0,51,.25);color:${C.wine}">${esc(st.err.message || 'Could not load')}</div>` : ''}
      ${st.loading ? `<div class="prd-empty">Loading…</div>` : ''}
      ${d ? `${catsHtml()}${notes.map(n => `<div class="prd-note">${esc(n)}</div>`).join('')}
      <div class="prd-row">
        ${chips.map(([k, l, c]) => `<button class="prd-chip${st.status === k ? ' on' : ''}" data-status="${k}">${c ? `<span class="dot" style="--c:${c}"></span>` : ''}${l} <b>${nf(counts[k])}</b></button>`).join('')}
        <select id="prd-brand">${opt(d.options.brands, st.brand, 'All brands')}</select>
        <select id="prd-supplier">${opt(d.options.suppliers, st.supplier, 'All suppliers')}</select>
        <input type="search" id="prd-q" placeholder="SKU, PO, description, container…" value="${esc(st.q)}">
        <div class="prd-seg">${[['dashboard', 'Dashboard'], ['journey', 'Journey'], ['list', 'List']].map(([v, l]) => `<button data-view="${v}" class="${st.view === v ? 'on' : ''}">${l}</button>`).join('')}</div>
      </div>
      ${active.length ? `<div class="prd-active">Showing ${active.map(([k, l]) => `<span>${esc(l)} <a data-clear="${k}" title="Clear">✕</a></span>`).join('')}<a data-clear="all">clear all</a></div>` : ''}
      <div id="prd-body">${bodyHtml(rows)}</div>${tiles}` : ''}
    </div>`;
    countUp(s);

    const go = () => { const f = el('prd-from').value, t = el('prd-to').value; if (!f || !t) return; st.from = mondayOf(f); st.to = mondayOf(t); if (st.to < st.from) { const x = st.from; st.from = st.to; st.to = x; } st.day = ''; open(true); };
    el('prd-go').onclick = go; const dl = el('prd-dl'); if (dl) dl.onclick = download; const ml = el('prd-mail'); if (ml) ml.onclick = emailView;
    s.querySelectorAll('[data-status]').forEach(b => b.onclick = () => { st.status = b.getAttribute('data-status'); if (st.status !== 'delayed') st.bucket = ''; render(); });
    s.querySelectorAll('[data-view]').forEach(b => b.onclick = () => S.setView(b.getAttribute('data-view')));
    s.querySelectorAll('[data-clear]').forEach(a => a.onclick = () => { const k = a.getAttribute('data-clear'); if (k === 'all') Object.assign(st, { category: '', brand: '', supplier: '', day: '', bucket: '', status: '', q: '' }); else st[k] = ''; render(); });
    const bind = (id, key) => { const x = el(id); if (x) x.onchange = () => { st[key] = x.value; render(); }; };
    bind('prd-brand', 'brand'); bind('prd-supplier', 'supplier');
    const q = el('prd-q'); if (q) { let t; q.oninput = () => { clearTimeout(t); t = setTimeout(() => { st.q = q.value; const b = el('prd-body'); if (b) { b.innerHTML = bodyHtml(filtered()); bindBody(); } }, 160); }; }
    bindBody();
  }

  // ── category strip ──
  function catsHtml() {
    const rows = filtered({ category: true }); const groups = new Map(by(rows, i => i.category)); const all = tally(rows);
    const tile = (k, label, icon, t, on) => `<div class="prd-cat${on ? ' on' : ''}" data-cat="${esc(k)}" title="${esc(label)} — ${nf(t.units)} units${t.delayed ? ', ' + nf(t.delayed) + ' delayed' : ''}">${t.delayed ? '<span class="beat"></span>' : ''}${icon}<div class="l">${esc(label)}</div><div class="u">${nf(t.units)} u${t.delayed ? ` · <b style="color:${on ? '#fff' : C.wine}">${nf(t.delayed)}</b> late` : ''}</div></div>`;
    return `<div class="prd-cats">${tile('', 'Everything', ICON.box, all, !st.category)}${CAT_ORDER.filter(c => groups.has(c)).map(c => tile(c, CAT[c], ICON[c], tally(groups.get(c)), st.category === c)).join('')}</div>`;
  }

  function bodyHtml(rows) {
    if (!rows.length) return `<div class="prd-empty">${st.data && !st.data.total_lines ? 'No plan lines in this range.' : 'Nothing matches these filters.'}</div>`;
    return st.view === 'dashboard' ? dashHtml(rows) : st.view === 'journey' ? boardHtml(rows) : listHtml(rows);
  }

  // Numbers in the footer count up to their value on the first paint of a range; after that they just change.
  let _counted = '';
  function countUp(root) {
    const key = st.from + '|' + st.to; const first = _counted !== key; _counted = key;
    if (!first || (window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches)) return;
    root.querySelectorAll('.prd-tile .v').forEach(v => { const txt = v.textContent; const n = Number(txt.replace(/[^0-9.]/g, '')); if (!Number.isFinite(n) || !/^[\d,]+(\.\d+)?%?$/.test(txt)) return; const pctv = txt.endsWith('%'); const t0 = performance.now(); const dur = 700;
      const step = (t) => { const k = Math.min(1, (t - t0) / dur), e = 1 - Math.pow(1 - k, 3); v.textContent = (pctv ? (Math.round(n * e * 10) / 10) + '%' : Math.round(n * e).toLocaleString()); if (k < 1) requestAnimationFrame(step); else v.textContent = txt; }; requestAnimationFrame(step); });
  }

  // ── landing runway: one column per landing day, the product types landing that day as chips ──
  function runwayHtml(rows) {
    const today = st.data.today; const land = rows.filter(i => i.actual_fc || i.current_fc);
    const days = new Map(); const prom = new Map();
    for (const i of land) { const k = i.actual_fc || i.current_fc; if (!days.has(k)) days.set(k, []); days.get(k).push(i); if (i.planned_fc) prom.set(i.planned_fc, (prom.get(i.planned_fc) || 0) + i.planned_units); }
    const keys = [...new Set([...days.keys(), ...prom.keys()])].sort(); if (!keys.length) return '<div class="prd-empty">Nothing with an FC date yet.</div>';
    let d0 = keys[0], d1 = keys[keys.length - 1]; if (dayDiff(d0, d1) > 42) d0 = addDays(d1, -42); if (today > d0 && today < d1 && !days.has(today)) days.set(today, []);
    const n = dayDiff(d0, d1) + 1; const maxU = Math.max(1, ...[...days.values()].map(r => sum(r, i => i.planned_units)), ...prom.values()); let idx = 0, out = '';
    const worst = (r) => r.some(i => statusOf(i) === 'delayed') ? 'delayed' : r.some(i => statusOf(i) === 'delivered_late') ? 'delivered_late' : r.every(i => statusOf(i) === 'delivered') ? 'delivered' : 'on_time';
    for (let k = 0; k < n; k++) {
      const day = addDays(d0, k), r = days.get(day) || [], p = prom.get(day) || 0, isToday = day === today, wkend = [0, 6].includes(new Date(day + 'T00:00:00Z').getUTCDay());
      if (!r.length && !p && !isToday) { let j = k; while (j + 1 < n) { const nd = addDays(d0, j + 1); if (days.has(nd) || prom.has(nd) || nd === today) break; j++; } const span = j - k + 1; out += `<div class="prd-day empty"><div class="dh">${span === 1 ? dmy(day) : dmy(day) + ' – ' + dmy(addDays(d0, j)) + ' · ' + span + ' quiet days'}</div></div>`; k = j; continue; }
      const u = sum(r, i => i.planned_units); const cats = by(r, i => i.category).sort((a, b) => sum(b[1], i => i.planned_units) - sum(a[1], i => i.planned_units));
      const chips = cats.map(([c, cr]) => { const cu = sum(cr, i => i.planned_units), w = worst(cr), late = w === 'delayed' || w === 'delivered_late', size = cu >= maxU * 0.5 ? 'huge' : cu >= maxU * 0.2 ? 'big' : ''; const lateD = Math.max(0, ...cr.map(i => i.days_late || 0));
        return `<span class="prd-pc ${size}${late ? ' late' : ''}${st.category === c && st.day === day ? ' on' : ''}" style="--c:${STATUS[w].bar};--d:${(idx++ % 14) * 40}ms" data-day="${day}" data-cat="${c}" title="${esc(CAT[c])} · ${nf(cu)} units · ${new Set(cr.map(i => i.product_key)).size} products · ${STATUS[w].label}${lateD ? ' +' + lateD + 'd' : ''}">${ICON[c] || ICON.other}${nf(cu)}</span>`; }).join('');
      const tw = worst(r); out += `<div class="prd-day${isToday ? ' today' : ''}${wkend ? ' wkend' : ''}${st.day === day ? ' on' : ''}" data-day="${day}" title="${dmy(day)} · ${nf(u)} units land · ${r.length} lines">${isToday ? '<span class="prd-today-dot"></span>' : ''}
        <div class="dh"><span><b>${dmy(day)}</b> ${dow(day)}</span><span class="u">${u ? nf(u) : ''}</span></div>
        <div class="pcs">${chips || (isToday ? `<span style="font-size:10px;color:${C.wine};font-weight:600">today — nothing lands</span>` : `<span style="font-size:10px;color:${C.dim}">promised ${nf(p)} u · slipped</span>`)}</div>
        <div class="tot" style="--c:${r.length ? STATUS[tw].bar : C.faint}"><i style="width:${(u / maxU * 100).toFixed(1)}%"></i>${p ? `<em style="left:${(p / maxU * 100).toFixed(1)}%" title="promised ${nf(p)} units"></em>` : ''}</div>
        <div class="pf"><span>${r.length ? new Set(r.map(i => i.product_key)).size + ' products' : ''}</span><span>${p ? 'promised ' + nf(p) : ''}${r.some(i => i.days_late > 0) ? ` · <b>+${Math.max(...r.map(i => i.days_late || 0))}d</b>` : ''}</span></div>
      </div>`;
    }
    return `<div class="prd-run">${out}</div>
      <div class="prd-leg"><span><i style="background:${C.lime}"></i>on time</span><span><i style="background:${C.red}"></i>delayed</span><span><i style="background:#3A3A3C"></i>delivered</span><span><i style="background:${C.amber}"></i>delivered late</span><span><i style="background:#1C1C1E;opacity:.55;width:2px;height:10px;vertical-align:-1px"></i>promised</span><span style="margin-left:auto">chip = a product type landing that day, sized by units · click it, or the day</span></div>`;
  }

  // Every late product as a dot on a days-late axis, sized by units; dots slide out from zero to where they sit.
  // Every late product type, per day late, as one dot sized by units with a count badge — so eighty
  // products that slipped on the same sailing read as one mark, not a tower. Dots on the same day
  // stack by type (at most one per type, eleven types), and the axis clips anything beyond it.
  function lateAxisHtml(late) {
    if (!late.length) return `<div style="margin-top:12px;font-size:11.5px;color:${C.dim}">Nothing is behind the promise in this view.</div>`;
    const prods = by(late, i => i.product_key).map(([k, r]) => ({ key: k, p: r[0], units: sum(r, i => i.planned_units), days: Math.max(...r.map(i => i.days_late || 0)) }));
    const groups = by(prods, x => x.days + '|' + x.p.category).map(([k, g]) => ({ days: g[0].days, cat: g[0].p.category, n: g.length, units: sum(g, x => x.units), delivered: g.every(x => x.p.status === 'delivered'), top: g.slice().sort((a, b) => b.units - a.units)[0].p })).sort((a, b) => b.units - a.units);
    const maxD = Math.max(15, ...groups.map(x => x.days)), maxU = Math.max(1, ...groups.map(x => x.units));
    const ticks = [1, 3, 7, 14, maxD].filter((v, i, a) => a.indexOf(v) === i && v <= maxD);
    const lanes = {}; const placed = groups.map(x => { const lane = lanes[x.days] || 0; lanes[x.days] = lane + 1; return { ...x, lane }; }); const tallest = Math.max(1, ...Object.values(lanes));
    return `<div class="prd-axis" style="--h:${Math.min(220, 44 + tallest * 34)}px"><span class="zero"></span><span class="lab">${nf(prods.length)} late product${prods.length === 1 ? '' : 's'} · days behind the promise → · a dot is one product type on one day, sized by units</span>
      ${ticks.map(v => `<span class="tk" style="left:${(v / maxD * 100).toFixed(1)}%"><i></i>${v}${v === maxD ? 'd' : ''}</span>`).join('')}
      ${placed.map((x, i) => `<span class="dot" style="--x:${(x.days / maxD * 100).toFixed(1)}%;--y:${8 + x.lane * 34}px;--s:${(22 + 12 * Math.sqrt(x.units / maxU)).toFixed(0)}px;--c:${x.delivered ? STATUS.delivered_late.bar : STATUS.delayed.bar};--d:${(i % 12) * 60}ms" data-cat="${esc(x.cat)}" data-bucket="${bucketOf(x.days)}" title="${esc(CAT[x.cat] || x.cat)} · ${x.n} product${x.n === 1 ? '' : 's'} · ${nf(x.units)} units · ${x.days} day${x.days === 1 ? '' : 's'} late${x.n === 1 ? ' · ' + esc(x.top.description) : ''}">${ICON[x.cat] || ICON.other}${x.n > 1 ? `<b class="n">${x.n}</b>` : ''}</span>`).join('')}
    </div>`;
  }

  // ── dashboard ──
  function dashHtml(rows) {
    const today = st.data.today;
    const late = rows.filter(i => i.days_late > 0); const buckets = ['1-3', '4-7', '8-14', '15+'].map(b => { const r = late.filter(i => bucketOf(i.days_late) === b); return { b, units: sum(r, i => i.planned_units), lines: r.length }; });
    const sups = by(rows, i => i.supplier).map(([s, r]) => [s, tally(r)]).filter(x => x[1].delayed).sort((a, b) => b[1].delayed - a[1].delayed).slice(0, 8); const smax = Math.max(1, ...sups.map(x => x[1].units));
    const hb = (name, t, on, attr) => `<div class="prd-hbar${on ? ' on' : ''}" ${attr}><div class="n" title="${esc(name)}">${esc(name)}</div><div style="display:flex;height:10px;border-radius:3px;overflow:hidden;background:${C.tint};width:${(t.units / smax * 100).toFixed(1)}%;min-width:4px"><i style="width:${(t.on_time / Math.max(1, t.units) * 100).toFixed(1)}%;background:${C.lime}"></i><i style="width:${(t.delayed / Math.max(1, t.units) * 100).toFixed(1)}%;background:${C.red}"></i><i style="flex:1;background:#D9D9D6"></i></div><div class="u">${nf(t.units)}${t.delayed ? ` <b style="color:${C.wine}">·${nf(t.delayed)}</b>` : ''}</div></div>`;
    const soon = rows.filter(i => !i.actual_fc && i.current_fc && i.current_fc >= today && dayDiff(today, i.current_fc) <= 7); const soonT = tally(soon);
    return `<div class="prd-card" style="margin-bottom:12px"><div class="t">Landing runway <small>what lands, by product type, on the day it now lands</small></div>${runwayHtml(rows)}</div>
    <div class="prd-grid2">
      <div class="prd-card"><div class="t">How late <small>${nf(sum(late, i => i.planned_units))} units behind the promise</small></div>
        <div class="prd-buck">${(() => { const mx = Math.max(1, ...buckets.map(x => x.units)); return buckets.map(x => `<div data-bucket="${x.b}" class="${st.bucket === x.b ? 'on' : ''}${x.units && x.units === mx ? ' worst' : ''}"><span class="fill" style="--h:${(x.units / mx * 100).toFixed(0)}%"></span><small>${x.b} days</small><b class="cu" data-n="${x.units}">${nf(x.units)}</b><em>${nf(x.lines)} line${x.lines === 1 ? '' : 's'}</em></div>`).join(''); })()}</div>
        ${lateAxisHtml(late)}
        <div style="margin-top:14px;font-size:11.5px;color:${C.mute}">Next 7 days: <b style="color:${C.ink}">${nf(soonT.units)}</b> units land${soonT.delayed ? `, <b style="color:${C.wine}">${nf(soonT.delayed)}</b> of them late` : ''}.</div></div>
      <div class="prd-card"><div class="t">Suppliers with late product <small>units · late</small></div><div style="margin-top:6px">${sups.map(([s, t]) => hb(s, t, st.supplier === s, `data-supplier="${esc(s)}"`)).join('') || `<div class="prd-empty">Nothing late in this view.</div>`}</div></div>
    </div>
    ${st.category ? productGridHtml(rows) : listHtml(rows, true)}`;
  }

  // A chosen product type is shown as its products — cards, worst first — rather than as brands.
  function productGridHtml(rows) {
    const prods = by(rows, i => i.product_key).map(([k, r]) => ({ k, r, p: r[0], t: tally(r), s: productStatus(r), late: Math.max(0, ...r.map(i => i.days_late || 0)) })).sort((a, b) => b.t.delayed - a.t.delayed || b.late - a.late || b.t.units - a.t.units);
    const brands = new Set(prods.map(x => x.p.brand));
    return `<div class="prd-card" style="padding:14px 16px 4px;margin-bottom:12px"><div class="t">${esc(CAT[st.category] || st.category)} <small>${nf(prods.length)} product${prods.length === 1 ? '' : 's'} across ${brands.size} brand${brands.size === 1 ? '' : 's'} · worst first · click a card for its sizes</small></div></div>
      <div class="prd-pgrid">${prods.map((x, i) => { const sc = STATUS[x.s], mv = x.r.find(j => j.movement); const colours = [...new Set(x.r.map(j => j.colour).filter(Boolean))];
        return `<div class="prd-pcard${st.open['p:' + x.k] ? ' open' : ''}" data-pg="${esc(x.k)}" style="--d:${(i % 16) * 35}ms;--acc:${sc.bar}">
          <div class="ic">${x.p.image_url ? `<img src="${esc(x.p.image_url)}" alt="" loading="lazy">` : (ICON[x.p.category] || ICON.other)}</div>
          <div class="bd"><div class="nm" title="${esc(x.p.description)}">${esc(x.p.description || x.k)}</div><div class="d">${esc([x.p.brand, colours.join(' / '), x.p.style].filter(Boolean).join(' · '))}</div>
            <div class="d">${esc(x.p.supplier)} · ${x.r.length} size${x.r.length === 1 ? '' : 's'} · ${nf(x.t.units)} u${x.t.applied ? ' · ' + nf(x.t.applied) + ' applied' : ''}</div></div>
          <div class="rt"><span class="prd-pill" style="color:${sc.fg};background:${sc.bg}">${sc.label}</span>${x.late ? `<span class="prd-late">+${x.late}d</span>` : ''}<div class="d">${x.p.actual_fc ? 'received ' + dmy(x.p.actual_fc) : x.p.current_fc ? 'lands ' + dmy(x.p.current_fc) : '—'}</div>${mv ? `<span class="mv" data-mv="${esc(mv.movement.consignment_uid)}">${esc(mv.movement.reference || mv.movement.mode)}</span>` : ''}</div>
          ${st.open['p:' + x.k] ? `<div class="sz">${sizesHtml(x.r)}</div>` : ''}
        </div>`; }).join('')}</div>`;
  }

  // ── journey board ──
  function boardHtml(rows) {
    const mvs = new Map(); for (const i of rows) if (i.movement) { const k = i.movement.consignment_uid; if (!mvs.has(k)) mvs.set(k, { mv: i.movement, rows: [] }); mvs.get(k).rows.push(i); }
    const full = Object.fromEntries((st.data.movements || []).map(m => [m.consignment_uid, m]));
    const cols = [['not_booked', 'Not booked', 'no movement yet'], ['planned', 'Booked', 'nothing confirmed yet'], ...STAGES.map(([k, l]) => [k, l, ''])];
    const nb = rows.filter(i => i.status === 'not_booked'), nbT = tally(nb);
    const card = (g) => { const m = full[g.mv.consignment_uid] || g.mv, t = tally(g.rows), late = isLate(g.rows[0]) ? g.rows[0].days_late : 0, risk = m.confidence === 'at risk' ? 'red' : m.confidence === 'slipping' ? 'amber' : '';
      return `<div class="prd-mv${m.stage === 'departed' ? ' moving' : ''}" data-mv="${esc(g.mv.consignment_uid)}">${risk ? `<span class="risk ${risk === 'amber' ? 'amber' : ''}"></span>` : ''}<div class="r">${g.mv.mode === 'Air' ? ICON.plane : ICON.ship}${esc(g.mv.reference || g.mv.mode)}</div><div class="m">${nf(t.units)} u · ${g.rows.length} line${g.rows.length === 1 ? '' : 's'} · ${new Set(g.rows.map(i => i.product_key)).size} product${new Set(g.rows.map(i => i.product_key)).size === 1 ? '' : 's'}</div>
        <div class="f"><span>FC <b>${dmy(m.actual_fc || m.current_fc)}</b></span>${late ? `<span class="prd-pill" style="color:${STATUS.delayed.fg};background:${STATUS.delayed.bg}">+${late}d</span>` : m.confidence ? `<span class="prd-pill" style="color:${C.mute};background:${C.tint}">${esc(m.confidence)}</span>` : ''}</div></div>`; };
    return `<div class="prd-board">${cols.map(([k, l, sub]) => { const here = k === 'not_booked' ? [] : [...mvs.values()].filter(g => ((full[g.mv.consignment_uid] || g.mv).stage) === k); const t = k === 'not_booked' ? nbT : tally(here.flatMap(g => g.rows));
      return `<div class="prd-col"><div class="h"><span>${esc(l)}<small>${k === 'not_booked' ? nf(nb.length) + ' lines' : nf(here.length) + ' movement' + (here.length === 1 ? '' : 's')}${sub ? ' · ' + sub : ''}</small></span><b>${nf(t.units)}</b></div>
        ${k === 'not_booked' ? (nb.length ? by(nb, i => i.supplier).sort((a, b) => sum(b[1], i => i.planned_units) - sum(a[1], i => i.planned_units)).slice(0, 8).map(([s, r]) => `<div class="prd-stub" data-supplier="${esc(s)}"><b>${esc(s)}</b>${nf(sum(r, i => i.planned_units))} u · ${r.length} line${r.length === 1 ? '' : 's'}</div>`).join('') : '') : here.sort((a, b) => (b.rows[0].days_late || 0) - (a.rows[0].days_late || 0) || tally(b.rows).units - tally(a.rows).units).map(card).join('')}
      </div>`; }).join('')}</div>`;
  }

  // ── list: brand → product → sizes ──
  function listHtml(rows, compact) {
    const order = (a, b) => (tally(b[1]).delayed - tally(a[1]).delayed) || (tally(b[1]).units - tally(a[1]).units);
    const brands = by(rows, i => i.brand).sort(order); const shown = compact ? brands.slice(0, 6) : brands;
    const out = shown.map(([brand, brows]) => {
      const bk = 'b:' + brand, t = tally(brows); const openB = compact ? !!st.open[bk] : st.open[bk] !== false;
      const prods = openB ? by(brows, i => i.product_key).sort(order).map(([pk, prows]) => {
        const k = bk + '|p:' + pk, p = prows[0], pt = tally(prows), ps = productStatus(prows), sc = STATUS[ps], late = Math.max(0, ...prows.map(i => i.days_late || 0)); const mv = prows.find(i => i.movement); const colours = [...new Set(prows.map(i => i.colour).filter(Boolean))];
        return `<div class="prd-prod${st.open[k] ? ' open' : ''}" data-g="${esc(k)}" data-pin="${esc(p.description || pk)}">
            <svg class="prd-caret" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><polyline points="9 6 15 12 9 18"/></svg>
            <div class="ic">${p.image_url ? `<img src="${esc(p.image_url)}" alt="" loading="lazy">` : (ICON[p.category] || ICON.other)}</div>
            <div><div class="nm" title="${esc(p.description)}">${esc(p.description || pk)}</div><div class="d">${esc([colours.join(' / '), p.style, prows.length + (prows.length === 1 ? ' size' : ' sizes')].filter(Boolean).join(' · '))}</div></div>
            <div class="d" title="${esc(p.supplier)}">${esc(p.supplier)}<br>${esc(wk(p.week_start))} · ${esc(p.freight)}${p.booking_ref ? ' · <span style="color:' + C.sky + '">' + esc(p.booking_ref) + '</span>' : ''}</div>
            <div class="num"><small>units</small>${nf(pt.units)}</div>
            <div class="num"><small>applied</small>${nf(pt.applied)}</div>
            <div><span class="prd-pill" style="color:${sc.fg};background:${sc.bg}">${sc.label}</span>${late ? `<span class="prd-late">+${late}d</span>` : ''}<div class="d">${p.actual_fc ? 'received ' + dmy(p.actual_fc) : p.current_fc ? 'lands ' + dmy(p.current_fc) + (p.planned_fc && p.planned_fc !== p.current_fc ? ', promised ' + dmy(p.planned_fc) : '') : '—'}</div></div>
            <div>${mv ? `<span class="mv" data-mv="${esc(mv.movement.consignment_uid)}">${esc(mv.movement.reference || mv.movement.mode)}</span><div class="d">${esc(mv.movement.stage === 'planned' ? 'booked' : STAGE_LABEL[mv.movement.stage] || mv.movement.stage)}${mv.movement.confidence ? ' · ' + esc(mv.movement.confidence) : ''}</div>` : `<span class="d">—</span>`}</div>
          </div>${st.open[k] ? sizesHtml(prows) : ''}`; }).join('') : '';
      return `<div class="prd-group"><div class="prd-brand${openB ? ' open' : ''}" data-g="${esc(bk)}" data-pin="${esc(brand)}">
          <svg class="prd-caret" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><polyline points="9 6 15 12 9 18"/></svg>
          <div class="nm">${esc(brand)}<small>${new Set(brows.map(i => i.product_key)).size} product${new Set(brows.map(i => i.product_key)).size === 1 ? '' : 's'} · ${brows.length} line${brows.length === 1 ? '' : 's'}</small></div><div>${bar(t)}</div>
          <div class="num"><small>units</small>${nf(t.units)}</div><div class="num ${t.delayed ? 'bad' : ''}"><small>delayed</small>${nf(t.delayed)}</div><div class="num ${t.on_time_pct != null && t.on_time_pct >= 90 ? 'good' : ''}"><small>on time</small>${pct(t.on_time_pct)}</div>
        </div>${prods}</div>`;
    }).join('');
    return (compact ? `<div class="prd-card" style="padding:14px 16px 4px;margin-bottom:12px"><div class="t">Products <small>${nf(brands.length)} brand${brands.length === 1 ? '' : 's'} · click to open; the List view shows every one</small></div></div>` : '') + out + (compact && brands.length > shown.length ? `<div class="prd-empty" style="padding:10px"><a data-view="list" style="color:${C.wine};cursor:pointer;font-weight:600">${nf(brands.length - shown.length)} more brands in the List view →</a></div>` : '');
  }
  function sizesHtml(rows) {
    const sorted = rows.slice().sort((a, b) => (b.days_late || 0) - (a.days_late || 0) || String(a.size).localeCompare(String(b.size), undefined, { numeric: true }));
    return `<div class="prd-tbl-wrap"><table class="prd-tbl"><thead><tr><th>SKU</th><th>Size</th><th>Colour</th><th>PO</th><th>Week</th><th class="r">Planned</th><th class="r">Applied</th><th>Planned FC</th><th>Current FC</th><th>Status</th><th>Movement</th></tr></thead><tbody>
      ${sorted.map(i => { const k = statusOf(i), sc = STATUS[k] || STATUS.not_booked;
        return `<tr><td class="sku" data-pin="SKU ${esc(i.sku)}" data-ids="${esc(i.sku)}" title="Pin to Pulse">${esc(i.sku)}</td><td>${esc(i.size || '—')}</td><td>${esc(i.colour || '—')}</td><td>${esc(i.po)}</td><td>${esc(wk(i.week_start))}</td>
          <td class="r">${nf(i.planned_units)}</td><td class="r">${nf(i.applied_units)}</td>
          <td>${dmy(i.planned_fc)}${i.planned_basis === 'rule' ? '<div class="d" style="font-size:10px;color:#8E8E93">rule, not yet quoted</div>' : ''}</td>
          <td>${dmy(i.actual_fc || i.current_fc)}${i.actual_fc ? '<div style="font-size:10px;color:#8E8E93">received</div>' : ''}</td>
          <td><span class="prd-pill" style="color:${sc.fg};background:${sc.bg}">${sc.label}</span>${i.days_late > 0 ? `<span class="prd-late">+${i.days_late}d</span>` : ''}</td>
          <td>${i.movement ? `<span class="mv" style="color:${C.sky};cursor:pointer" data-mv="${esc(i.movement.consignment_uid)}">${esc(i.movement.reference || i.movement.mode)}</span>` : '<span style="color:#8E8E93">—</span>'}</td></tr>`; }).join('')}
    </tbody></table></div>`;
  }

  function pin(label, ids) { if (window._pulseRail && typeof window._pulseRail.setPin === 'function') window._pulseRail.setPin({ page: 'products', label, ids: ids || [] }); }
  function bindBody() {
    const s = section(); const rerender = () => { const b = el('prd-body'); if (b) { b.innerHTML = bodyHtml(filtered()); bindBody(); } };
    s.querySelectorAll('[data-cat]').forEach(c => c.onclick = () => { const k = c.getAttribute('data-cat'); st.category = st.category === k ? '' : k; render(); });
    s.querySelectorAll('[data-g]').forEach(g => g.onclick = (e) => { if (e.target.closest('[data-mv],[data-pin].sku')) return; const k = g.getAttribute('data-g'); st.open[k] = k.startsWith('b:') && !k.includes('|p:') && st.view === 'list' ? (st.open[k] === false) : !st.open[k]; rerender(); if (st.open[k] !== false && st.open[k]) pin(g.getAttribute('data-pin')); });
    s.querySelectorAll('td.sku[data-pin]').forEach(td => td.onclick = (e) => { e.stopPropagation(); pin(td.getAttribute('data-pin'), [td.getAttribute('data-ids')]); });
    s.querySelectorAll('[data-mv]').forEach(m => m.onclick = (e) => { e.stopPropagation(); openJourney(m.getAttribute('data-mv')); });
    s.querySelectorAll('[data-brand]').forEach(b => b.onclick = () => { const k = b.getAttribute('data-brand'); st.brand = st.brand === k ? '' : k; render(); });
    s.querySelectorAll('[data-supplier]').forEach(b => b.onclick = () => { const k = b.getAttribute('data-supplier'); st.supplier = st.supplier === k ? '' : k; render(); });
    s.querySelectorAll('[data-bucket]').forEach(b => b.onclick = () => { const k = b.getAttribute('data-bucket'); st.bucket = st.bucket === k ? '' : k; st.status = st.bucket ? 'delayed' : st.status; render(); });
    s.querySelectorAll('.prd-pc[data-day]').forEach(c => c.onclick = (e) => { e.stopPropagation(); const day = c.getAttribute('data-day'), cat = c.getAttribute('data-cat'); const same = st.day === day && st.category === cat; st.day = same ? '' : day; st.category = same ? '' : cat; render(); });
    s.querySelectorAll('.prd-day[data-day]').forEach(r => r.onclick = () => { const k = r.getAttribute('data-day'); st.day = st.day === k ? '' : k; render(); });
    s.querySelectorAll('#prd-body [data-view]').forEach(a => a.onclick = () => S.setView(a.getAttribute('data-view')));
    s.querySelectorAll('.prd-pcard[data-pg]').forEach(c => c.onclick = (e) => { if (e.target.closest('[data-mv],td.sku')) return; const k = 'p:' + c.getAttribute('data-pg'); st.open[k] = !st.open[k]; rerender(); if (st.open[k]) pin(c.querySelector('.nm').textContent); });
    s.querySelectorAll('.prd-axis .dot[data-cat]').forEach(d => d.onclick = () => { st.category = d.getAttribute('data-cat'); st.bucket = d.getAttribute('data-bucket'); st.status = 'delayed'; render(); });
    // bucket figures count up as their fills rise
    if (!(window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches)) s.querySelectorAll('.prd-buck .cu[data-n]').forEach(b => { const n = Number(b.getAttribute('data-n')); if (!n) return; const t0 = performance.now(); const step = (t) => { const k = Math.min(1, (t - t0) / 800), e = 1 - Math.pow(1 - k, 3); b.textContent = Math.round(n * e).toLocaleString(); if (k < 1) requestAnimationFrame(step); }; requestAnimationFrame(step); });
  }
  S.render = render;

  // ── journey modal ──
  function closeModal() { const o = el('prd-ov'); if (o) o.remove(); st.modal = null; }
  function openJourney(uid) {
    const d = st.data; if (!d) return; const m = (d.movements || []).find(x => x.consignment_uid === uid) || (d.items.find(i => i.movement && i.movement.consignment_uid === uid) || {}).movement; if (!m) return;
    const on = d.items.filter(i => i.movement && i.movement.consignment_uid === uid); const t = tally(on); st.modal = uid;
    const ms = Object.fromEntries((m.milestones || []).map(x => [x.stage, x])); const idx = STAGES.findIndex(([k]) => k === m.stage); const nextIdx = m.stage === 'planned' ? 0 : idx + 1;
    const steps = STAGES.map(([k, l], i) => { const x = ms[k] || {}; const done = !!x.actual_at && x.state !== 'assumed'; const late = done && x.planned_at && x.actual_at > x.planned_at; const cls = done ? (late ? 'late' : x.state === 'amended' ? 'amended' : 'done') : i === nextIdx ? 'next' : '';
      return `<div class="prd-step ${cls}"><div class="dot">${done ? '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="3" stroke-linecap="round" stroke-linejoin="round"><polyline points="5 13 10 18 19 7"/></svg>' : ''}</div><div class="l">${l}</div><div class="p">${x.planned_at ? 'plan ' + dmy(x.planned_at) : '—'}</div>${done ? `<div class="a">${late ? 'was ' : ''}${dmy(x.actual_at)}${late ? ' +' + dayDiff(x.planned_at, x.actual_at) + 'd' : ''}</div>` : ''}</div>`; }).join('');
    const drift = m.planned_fc && (m.actual_fc || m.current_fc) ? dayDiff(m.planned_fc, m.actual_fc || m.current_fc) : null;
    const prods = by(on, i => i.product_key).sort((a, b) => sum(b[1], i => i.planned_units) - sum(a[1], i => i.planned_units));
    const o = document.createElement('div'); o.id = 'prd-ov'; o.className = 'prd-ov';
    o.innerHTML = `<div class="prd-modal" role="dialog" aria-label="Movement journey"><button class="x" data-x>✕</button>
      <h3>${m.mode === 'Air' ? ICON.plane : ICON.ship}${esc(m.reference || m.mode)}</h3>
      <div class="meta">${esc([m.mode + (m.size_ft ? ' ' + m.size_ft + "'" : ''), m.carrier, m.vessel].filter(Boolean).join(' · '))}${m.confidence ? ` · <b>${esc(m.confidence)}</b>` : ''}${m.transit_confirmed === false ? ' · transit not yet quoted' : ''}</div>
      <div class="prd-steps">${steps}</div>
      <div class="prd-promise">
        <div><div class="k">Promised FC</div><div class="v">${dmy(m.planned_fc)}</div><div class="p" style="font-size:10.5px;color:${C.mute}">${m.planned_basis === 'baseline' ? 'first carrier quote' : 'rule-planned'}</div></div>
        <div><div class="k">${m.actual_fc ? 'Received' : 'Now expected'}</div><div class="v ${drift > 0 ? 'bad' : ''}">${dmy(m.actual_fc || m.current_fc)}</div><div style="font-size:10.5px;color:${C.mute}">${drift == null ? '' : drift > 0 ? `${drift} day${drift === 1 ? '' : 's'} later than promised` : drift < 0 ? `${-drift} day${drift === -1 ? '' : 's'} early` : 'on the promise'}</div></div>
        <div><div class="k">On board</div><div class="v">${nf(t.units)} u</div><div style="font-size:10.5px;color:${C.mute}">${prods.length} product${prods.length === 1 ? '' : 's'} · ${on.length} lines · ${new Set(on.map(i => i.po)).size} PO${new Set(on.map(i => i.po)).size === 1 ? '' : 's'}</div></div>
      </div>
      <div class="t" style="font-size:12.5px;font-weight:600;margin-top:4px">What is on it</div>
      <div style="max-height:260px;overflow:auto;margin-top:6px">${prods.map(([pk, r]) => { const p = r[0]; return `<div class="prd-prod" style="grid-template-columns:34px 1.6fr 1fr 70px 70px;padding-left:0;cursor:default"><div class="ic">${p.image_url ? `<img src="${esc(p.image_url)}" alt="">` : (ICON[p.category] || ICON.other)}</div><div><div class="nm">${esc(p.description || pk)}</div><div class="d">${esc([p.brand, p.style, r.length + (r.length === 1 ? ' size' : ' sizes')].filter(Boolean).join(' · '))}</div></div><div class="d">${esc(p.supplier)}<br>PO ${esc([...new Set(r.map(i => i.po))].join(', '))}${p.booking_ref ? ' · ' + esc(p.booking_ref) : ''}</div><div class="num"><small>units</small>${nf(sum(r, i => i.planned_units))}</div><div class="num"><small>applied</small>${nf(sum(r, i => i.applied_units))}</div></div>`; }).join('')}</div>
      <div class="acts">
        ${typeof window.__openMovementPanel === 'function' ? `<button class="prd-btn" data-open>Open in Transit Movements</button>` : ''}
        <button class="prd-btn ghost" data-ask>Ask Pulse about it</button>
        <button class="prd-btn ghost" data-filter>Show only these products</button>
      </div></div>`;
    document.body.appendChild(o);
    o.onclick = (e) => { if (e.target === o || e.target.closest('[data-x]')) closeModal(); };
    const ob = o.querySelector('[data-open]'); if (ob) ob.onclick = async () => { closeModal(); let ok = false; try { ok = await window.__openMovementPanel(uid); } catch (_) {} if (!ok) alert('Not on the Transit Movements board — delivered weeks drop off it.'); };
    o.querySelector('[data-ask]').onclick = () => { closeModal(); if (window._pulseRail) { window._pulseRail.setPin({ page: 'transit', label: m.reference || m.mode, ids: [uid], week: wk(on[0] ? on[0].week_start : st.to) }); if (typeof window._pulseRail.fire === 'function') window._pulseRail.fire(`Where is ${m.reference || 'this movement'} right now, what products are on it, and if it is late, why?`); } };
    o.querySelector('[data-filter]').onclick = () => { closeModal(); st.q = m.reference || ''; S.setView('list'); };
    document.addEventListener('keydown', function esc_(e) { if (e.key === 'Escape') { closeModal(); document.removeEventListener('keydown', esc_); } });
  }
  S.openJourney = openJourney; S.closeModal = closeModal;

  // ── boot ──
  const boot = () => { styles(); injectNav(); section(); wrapRouter(); if (String(location.hash || '') === '#products') setTimeout(() => { try { window.show('#products'); } catch (_) {} }, 120); };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
  new MutationObserver(() => { try { injectNav(); gateNav(); } catch (_) {} }).observe(document.documentElement, { childList: true, subtree: true, attributes: true, attributeFilter: ['style', 'data-pn-role'] });
})();
