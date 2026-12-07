/* ── VelOzity Pinpoint — Products v1 ──
   What is landing, and when, at SKU grain. Every PO x SKU line of the weekly plan carries the
   product attributes the client uploads (brand, department, description, colour, size, style);
   the consignment carrying its lane says when it lands. The page judges each line against the FC
   date first promised for that movement (its baseline) — delayed, on time, delivered (on time or
   late), not booked — and rolls that up brand → department → SKU.

   Client-agnostic: reads GET /products/status under the caller's own client. Nothing here is
   estimated; a line with no movement says "not booked", a week before the consignment cut-over
   says "untracked". No cost, no margin, no partner names.

   Additive: injects a nav item after Transit Movements, owns #products, and wraps window.show
   the same way the other pages do. Light theme, Pinpoint's own palette.

   Test hook: window._products { state, open, render, setFilter } */
(function () {
  'use strict';
  const el = id => document.getElementById(id);
  const esc = s => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const nf = n => n == null ? '—' : Number(n).toLocaleString();
  const pct = n => n == null ? '—' : (Math.round(Number(n) * 10) / 10) + '%';
  const apiBase = () => (document.querySelector('meta[name="api-base"]')?.content || window.apiBase || '').replace(/\/+$/, '');
  async function tok() { if (window.Clerk?.session) { try { return await window.Clerk.session.getToken(); } catch (e) {} } return null; }
  async function req(path, opts) {
    const t = await tok(), o = opts || {};
    const headers = { 'Content-Type': 'application/json', ...(o.headers || {}) };
    if (t) headers.Authorization = 'Bearer ' + t;
    if (window.pinpointClient) headers['x-pinpoint-client'] = window.pinpointClient;
    const r = await fetch(apiBase() + path, { ...o, headers });
    const txt = await r.text(); let d = null;
    try { d = txt ? JSON.parse(txt) : null; } catch (e) { d = txt; }
    if (!r.ok) { const e = new Error((d && (d.message || d.error)) || ('HTTP ' + r.status)); e.status = r.status; throw e; }
    return d;
  }
  const ymd = (d) => d.toISOString().slice(0, 10);
  const mondayOf = (s) => { const d = new Date(String(s) + 'T00:00:00Z'); if (isNaN(d)) return null; d.setUTCDate(d.getUTCDate() - ((d.getUTCDay() + 6) % 7)); return ymd(d); };
  const addDays = (s, n) => { const d = new Date(s + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return ymd(d); };
  const wk = (ws) => { const d = new Date(ws + 'T00:00:00Z'); if (isNaN(d)) return ws; const x = new Date(d); x.setUTCDate(x.getUTCDate() - ((x.getUTCDay() + 6) % 7) + 3); const f = new Date(Date.UTC(x.getUTCFullYear(), 0, 4)); return 'W' + (1 + Math.round(((x - f) / 86400000 - 3 + ((f.getUTCDay() + 6) % 7)) / 7)); };
  const dmy = (iso) => { if (!iso) return '—'; const d = new Date(String(iso).slice(0, 10) + 'T00:00:00Z'); return isNaN(d) ? String(iso).slice(0, 10) : d.toLocaleDateString('en-AU', { day: 'numeric', month: 'short', timeZone: 'UTC' }); };

  const C = { card: '#fff', line: 'rgba(0,0,0,.08)', text: '#1C1C1E', mute: '#6E6E73', dim: '#8E8E93', faint: '#AEAEB2', wine: '#990033', mint: '#2E7D4F', sky: '#2F6FED', amber: '#C77A00', good: '#4A6A00', goodBg: '#EEF6D6', warnBg: '#FFF4D6', badBg: '#FBE9EE', tint: '#F2F2F0' };
  const STATUS = {
    delayed: { label: 'Delayed', fg: '#990033', bg: '#FBE9EE' },
    on_time: { label: 'On time', fg: '#2E7D4F', bg: '#EEF6D6' },
    delivered: { label: 'Delivered', fg: '#1C1C1E', bg: '#E8E8E6' },
    delivered_late: { label: 'Delivered late', fg: '#C77A00', bg: '#FFF4D6' },
    not_booked: { label: 'Not booked', fg: '#6E6E73', bg: '#F2F2F0' },
    untracked: { label: 'Untracked', fg: '#8E8E93', bg: '#F2F2F0' },
  };
  const statusOf = (i) => i.status === 'delivered' && i.delivered_late ? 'delivered_late' : i.status;

  const S = window._products = { state: { data: null, loading: false, err: null, from: null, to: null, status: '', q: '', supplier: '', brand: '', department: '', open: {}, isOpen: false } };
  const st = S.state;
  const defaults = () => { const to = mondayOf(ymd(new Date())); return { from: addDays(to, -21), to }; };

  function styles() {
    if (el('prd-css')) return;
    const s = document.createElement('style'); s.id = 'prd-css';
    s.textContent = `
      #page-products{padding:0;}
      .prd{color:${C.text};padding:4px 0 28px;} .prd *{box-sizing:border-box;}
      .prd-eyebrow{font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:${C.mute};font-weight:600;}
      .prd-h1{font-size:24px;font-weight:700;letter-spacing:-.02em;line-height:1.15;margin:4px 0 0;} .prd-h1 em{font-style:normal;color:${C.wine};}
      .prd-sub{font-size:12.5px;color:${C.mute};margin-top:6px;max-width:760px;}
      .prd-head{display:flex;align-items:flex-end;justify-content:space-between;gap:16px;flex-wrap:wrap;margin-bottom:14px;}
      .prd-ctl{display:flex;align-items:center;gap:8px;flex-wrap:wrap;}
      .prd-ctl label{font-size:10.5px;color:${C.mute};display:flex;align-items:center;gap:5px;}
      .prd-ctl input,.prd-ctl select{font:inherit;font-size:11.5px;color:${C.text};background:#fff;border:0.5px solid rgba(0,0,0,.18);border-radius:8px;padding:6px 9px;height:30px;}
      .prd-ctl input[type=search]{min-width:200px;}
      .prd-btn{font:inherit;font-size:11.5px;font-weight:500;background:${C.text};color:#fff;border:none;border-radius:8px;padding:0 14px;height:30px;cursor:pointer;}
      .prd-btn.ghost{background:#fff;color:${C.text};border:0.5px solid rgba(0,0,0,.18);}
      .prd-chips{display:flex;gap:6px;flex-wrap:wrap;margin:12px 0 14px;}
      .prd-chip{font-size:11px;font-weight:500;padding:5px 11px;border-radius:999px;border:0.5px solid rgba(0,0,0,.14);background:#fff;color:${C.mute};cursor:pointer;display:inline-flex;gap:6px;align-items:center;}
      .prd-chip b{font-weight:600;color:${C.text};} .prd-chip.on{background:${C.text};color:#fff;border-color:${C.text};} .prd-chip.on b{color:#fff;}
      .prd-tiles{display:grid;grid-template-columns:repeat(auto-fit,minmax(150px,1fr));gap:10px;margin-bottom:18px;}
      .prd-tile{background:${C.card};border:0.5px solid ${C.line};border-radius:12px;padding:12px 14px;}
      .prd-tile .k{font-size:10px;letter-spacing:.08em;text-transform:uppercase;color:${C.mute};font-weight:600;} .prd-tile .v{font-size:22px;font-weight:700;letter-spacing:-.02em;margin-top:4px;line-height:1.1;} .prd-tile .s{font-size:10.5px;color:${C.dim};margin-top:3px;}
      .prd-tile.bad .v{color:${C.wine};} .prd-tile.warn .v{color:${C.amber};} .prd-tile.good .v{color:${C.mint};}
      .prd-bar{display:flex;height:6px;border-radius:3px;overflow:hidden;background:${C.tint};margin-top:8px;} .prd-bar i{display:block;height:100%;}
      .prd-group{background:${C.card};border:0.5px solid ${C.line};border-radius:12px;margin-bottom:10px;overflow:hidden;}
      .prd-grow{display:grid;grid-template-columns:18px minmax(160px,1.4fr) 1fr 90px 90px 90px;gap:12px;align-items:center;padding:11px 16px;cursor:pointer;border-bottom:0.5px solid rgba(0,0,0,.04);}
      .prd-grow:hover{background:#FAFAF8;} .prd-grow .nm{font-size:12.5px;font-weight:600;} .prd-grow .nm small{font-weight:400;color:${C.dim};margin-left:6px;}
      .prd-grow .num{font-size:11.5px;text-align:right;font-variant-numeric:tabular-nums;} .prd-grow .num small{display:block;font-size:9.5px;color:${C.dim};text-transform:uppercase;letter-spacing:.06em;}
      .prd-grow .num.bad{color:${C.wine};font-weight:600;} .prd-grow .num.good{color:${C.mint};}
      .prd-caret{width:14px;height:14px;transition:transform .15s;color:${C.dim};} .prd-grow.open .prd-caret{transform:rotate(90deg);}
      .prd-dept .prd-grow{padding-left:34px;background:#FCFCFB;} .prd-dept .prd-grow .nm{font-weight:500;}
      .prd-tbl{width:100%;border-collapse:collapse;font-size:11.5px;} .prd-tbl th{font-size:9.5px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600;text-align:left;padding:7px 10px;border-bottom:0.5px solid ${C.line};background:#FAFAF8;white-space:nowrap;}
      .prd-tbl td{padding:7px 10px;border-bottom:0.5px solid rgba(0,0,0,.04);vertical-align:top;} .prd-tbl tr:last-child td{border-bottom:none;} .prd-tbl td.r,.prd-tbl th.r{text-align:right;font-variant-numeric:tabular-nums;}
      .prd-tbl td.sku{font-weight:600;white-space:nowrap;cursor:pointer;} .prd-tbl td.sku:hover{color:${C.wine};} .prd-tbl .d{color:${C.mute};font-size:10.5px;}
      .prd-pill{display:inline-block;font-size:10px;font-weight:600;padding:2px 8px;border-radius:999px;white-space:nowrap;}
      .prd-late{font-size:10px;color:${C.wine};margin-left:4px;}
      .prd-note{background:${C.warnBg};border:0.5px solid rgba(199,122,0,.25);border-radius:10px;padding:9px 13px;font-size:11.5px;color:#7A4B00;margin-bottom:12px;}
      .prd-empty{text-align:center;color:${C.mute};padding:40px 20px;font-size:12.5px;}
      .prd-tbl-wrap{overflow-x:auto;}
      body.pr-on #page-products .prd-tiles{grid-template-columns:repeat(auto-fit,minmax(130px,1fr));}
      @media(max-width:900px){.prd-grow{grid-template-columns:18px 1fr 70px 70px;} .prd-grow .num:nth-child(5),.prd-grow .num:nth-child(6),.prd-grow .bars{display:none;}}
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
      if (typeof orig === 'function') return orig.apply(this, arguments);
    };
  }

  // ── data ──
  async function open(force) {
    styles(); const s = section();
    if (!st.from || !st.to) Object.assign(st, defaults());
    if (!st.data || force) {
      st.loading = true; st.err = null; render();
      try {
        const p = new URLSearchParams({ from: st.from, to: st.to });
        st.data = await req('/products/status?' + p.toString());
      } catch (e) { st.err = e; st.data = null; }
      st.loading = false;
    }
    render();
  }
  S.open = open;
  S.setFilter = (patch) => { Object.assign(st, patch || {}); render(); };

  // ── filters apply client-side on the loaded range, so a chip or a search never re-fetches ──
  function filtered() {
    const d = st.data; if (!d) return [];
    const q = st.q.trim().toLowerCase();
    return (d.items || []).filter(i => {
      if (st.status && (st.status === 'delayed' ? !(i.status === 'delayed' || (i.status === 'delivered' && i.delivered_late)) : st.status === 'delivered' ? i.status !== 'delivered' : i.status !== st.status)) return false;
      if (st.supplier && i.supplier !== st.supplier) return false;
      if (st.brand && i.brand !== st.brand) return false;
      if (st.department && i.department !== st.department) return false;
      if (q && ![i.sku, i.po, i.description, i.brand, i.department, i.colour, i.size, i.style, i.supplier, i.ticket, i.movement && i.movement.reference].some(v => String(v || '').toLowerCase().includes(q))) return false;
      return true;
    });
  }
  const sum = (arr, f) => arr.reduce((a, i) => a + (f(i) || 0), 0);
  function tally(rows) {
    const t = { units: sum(rows, i => i.planned_units), lines: rows.length }; const u = (s) => sum(rows.filter(i => statusOf(i) === s), i => i.planned_units);
    t.delayed = u('delayed') + u('delivered_late'); t.on_time = u('on_time') + u('delivered'); t.not_booked = u('not_booked') + u('untracked');
    const judged = t.delayed + t.on_time; t.on_time_pct = judged ? Math.round(t.on_time / judged * 1000) / 10 : null;
    return t;
  }
  const bar = (t) => { const tot = Math.max(1, t.units); const seg = (n, c) => n ? `<i style="width:${(n / tot * 100).toFixed(1)}%;background:${c}"></i>` : ''; return `<div class="prd-bar">${seg(t.on_time, C.mint)}${seg(t.delayed, C.wine)}${seg(t.not_booked, '#D9D9D6')}</div>`; };

  // ── paint ──
  function render() {
    const s = section(); const d = st.data;
    const chips = [['', 'All'], ['delayed', 'Delayed'], ['on_time', 'On time'], ['delivered', 'Delivered'], ['not_booked', 'Not booked']];
    const counts = {}; if (d) for (const [k] of chips) counts[k] = (d.items || []).filter(i => !k || (k === 'delayed' ? (i.status === 'delayed' || (i.status === 'delivered' && i.delivered_late)) : i.status === k)).length;
    const opt = (list, cur, all) => `<option value="">${esc(all)}</option>` + (list || []).map(v => `<option value="${esc(v)}"${v === cur ? ' selected' : ''}>${esc(v)}</option>`).join('');
    const sm = d ? d.summary : null;
    const tiles = !sm ? '' : (() => {
      const dl = sm.delayed.units + sm.delivered_late.units;
      return `<div class="prd-tiles">
        <div class="prd-tile"><div class="k">Planned units</div><div class="v">${nf(d.total_units)}</div><div class="s">${nf(d.total_lines)} PO × SKU lines · ${d.weeks.length} week${d.weeks.length === 1 ? '' : 's'}</div></div>
        <div class="prd-tile ${sm.on_time_units_pct == null ? '' : sm.on_time_units_pct >= 90 ? 'good' : sm.on_time_units_pct >= 75 ? 'warn' : 'bad'}"><div class="k">On time</div><div class="v">${pct(sm.on_time_units_pct)}</div><div class="s">of judged units, against the planned FC date</div></div>
        <div class="prd-tile ${dl ? 'bad' : ''}"><div class="k">Delayed</div><div class="v">${nf(dl)}</div><div class="s">${nf(sm.delayed.lines + sm.delivered_late.lines)} lines · ${nf(sm.delivered_late.units)} already landed late</div></div>
        <div class="prd-tile ${sm.days_late_max ? 'warn' : ''}"><div class="k">Days late</div><div class="v">${sm.days_late_median == null ? '—' : nf(sm.days_late_median)}</div><div class="s">median · worst ${sm.days_late_max == null ? '—' : nf(sm.days_late_max) + ' days'}</div></div>
        <div class="prd-tile"><div class="k">Delivered</div><div class="v">${nf(sm.delivered.units)}</div><div class="s">${nf(sm.delivered.lines)} line${sm.delivered.lines === 1 ? '' : 's'} received at the FC</div></div>
        <div class="prd-tile"><div class="k">Not booked</div><div class="v">${nf(sm.not_booked.units)}</div><div class="s">${nf(sm.not_booked.lines)} line${sm.not_booked.lines === 1 ? '' : 's'} with no movement yet</div></div>
      </div>`;
    })();
    const notes = [];
    if (d && d.summary.untracked.lines) notes.push(`${nf(d.summary.untracked.units)} units in ${d.weeks.filter(w => w < d.cutover_week).length} week${d.weeks.filter(w => w < d.cutover_week).length === 1 ? '' : 's'} before ${wk(d.cutover_week)} have no movement model and are shown as untracked.`);
    if (d && d.weeks_no_plan.length && d.weeks_no_plan.length < d.weeks.length) notes.push(`No plan uploaded for ${d.weeks_no_plan.map(wk).join(', ')}.`);

    s.innerHTML = `<div class="prd">
      <div class="prd-head">
        <div><div class="prd-eyebrow">Products</div><div class="prd-h1">What is landing, <em>and when</em></div>
          <div class="prd-sub">Every planned PO × SKU judged against the FC receipt date first promised for the movement carrying it. Brand → department → SKU.</div></div>
        <div class="prd-ctl">
          <label>From <input type="date" id="prd-from" value="${esc(st.from || '')}"></label>
          <label>To <input type="date" id="prd-to" value="${esc(st.to || '')}"></label>
          <button class="prd-btn" id="prd-go">Show</button>
        </div>
      </div>
      ${st.err ? `<div class="prd-note" style="background:${C.badBg};border-color:rgba(153,0,51,.25);color:${C.wine}">${esc(st.err.message || 'Could not load')}</div>` : ''}
      ${st.loading ? `<div class="prd-empty">Loading…</div>` : ''}
      ${d ? `${tiles}${notes.map(n => `<div class="prd-note">${esc(n)}</div>`).join('')}
      <div class="prd-ctl">
        <div class="prd-chips" style="margin:0">${chips.map(([k, l]) => `<button class="prd-chip${st.status === k ? ' on' : ''}" data-status="${k}">${l} <b>${nf(counts[k])}</b></button>`).join('')}</div>
        <select id="prd-brand">${opt(d.options.brands, st.brand, 'All brands')}</select>
        <select id="prd-dept">${opt(d.options.departments, st.department, 'All departments')}</select>
        <select id="prd-supplier">${opt(d.options.suppliers, st.supplier, 'All suppliers')}</select>
        <input type="search" id="prd-q" placeholder="SKU, PO, description, container…" value="${esc(st.q)}">
      </div>
      <div style="height:14px"></div>
      <div id="prd-groups">${groupsHtml(filtered())}</div>` : ''}
    </div>`;

    const go = () => { const f = el('prd-from').value, t = el('prd-to').value; if (!f || !t) return; st.from = mondayOf(f); st.to = mondayOf(t); if (st.to < st.from) { const x = st.from; st.from = st.to; st.to = x; } open(true); };
    el('prd-go').onclick = go;
    s.querySelectorAll('[data-status]').forEach(b => b.onclick = () => { st.status = b.getAttribute('data-status'); render(); });
    const bind = (id, key) => { const x = el(id); if (x) x.onchange = () => { st[key] = x.value; render(); }; };
    bind('prd-brand', 'brand'); bind('prd-dept', 'department'); bind('prd-supplier', 'supplier');
    const q = el('prd-q'); if (q) { let t; q.oninput = () => { clearTimeout(t); t = setTimeout(() => { st.q = q.value; const g = el('prd-groups'); if (g) { g.innerHTML = groupsHtml(filtered()); bindGroups(); } }, 160); }; }
    bindGroups();
  }

  function groupsHtml(rows) {
    if (!rows.length) return `<div class="prd-empty">${st.data && !st.data.total_lines ? 'No plan lines in this range.' : 'Nothing matches these filters.'}</div>`;
    const by = (arr, f) => { const m = new Map(); for (const i of arr) { const k = f(i); if (!m.has(k)) m.set(k, []); m.get(k).push(i); } return [...m]; };
    const order = (a, b) => (tally(b[1]).delayed - tally(a[1]).delayed) || (tally(b[1]).units - tally(a[1]).units);
    const row = (key, name, sub, t, depth) => `<div class="prd-grow${st.open[key] ? ' open' : ''}" data-g="${esc(key)}">
        <svg class="prd-caret" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round"><polyline points="9 6 15 12 9 18"/></svg>
        <div class="nm">${esc(name)}<small>${esc(sub)}</small></div>
        <div class="bars">${bar(t)}</div>
        <div class="num"><small>units</small>${nf(t.units)}</div>
        <div class="num ${t.delayed ? 'bad' : ''}"><small>delayed</small>${nf(t.delayed)}</div>
        <div class="num ${t.on_time_pct != null && t.on_time_pct >= 90 ? 'good' : ''}"><small>on time</small>${pct(t.on_time_pct)}</div>
      </div>`;
    return by(rows, i => i.brand).sort(order).map(([brand, brows]) => {
      const bk = 'b:' + brand, t = tally(brows);
      let inner = '';
      if (st.open[bk]) inner = by(brows, i => i.department).sort(order).map(([dept, drows]) => {
        const dk = bk + '|d:' + dept, dt = tally(drows);
        return `<div class="prd-dept">${row(dk, dept, drows.length + (drows.length === 1 ? ' line' : ' lines'), dt, 1)}${st.open[dk] ? tableHtml(drows) : ''}</div>`;
      }).join('');
      return `<div class="prd-group">${row(bk, brand, brows.length + (brows.length === 1 ? ' line' : ' lines'), t, 0)}${inner}</div>`;
    }).join('');
  }
  function tableHtml(rows) {
    const sorted = rows.slice().sort((a, b) => (b.days_late || 0) - (a.days_late || 0) || (a.week_start < b.week_start ? -1 : 1) || a.sku.localeCompare(b.sku));
    return `<div class="prd-tbl-wrap"><table class="prd-tbl"><thead><tr><th>SKU</th><th>Product</th><th>PO</th><th>Week</th><th>Supplier</th><th>Mode</th><th class="r">Planned</th><th class="r">Applied</th><th>Planned FC</th><th>Current FC</th><th>Status</th><th>Movement</th></tr></thead><tbody>
      ${sorted.map(i => { const k = statusOf(i), sc = STATUS[k] || STATUS.not_booked; const attrs = [i.colour, i.size, i.style].filter(Boolean).join(' · ');
        return `<tr><td class="sku" data-pin="${esc(i.sku)}" title="Pin to Pulse">${esc(i.sku)}</td>
          <td>${esc(i.description || '—')}${attrs ? `<div class="d">${esc(attrs)}</div>` : ''}</td>
          <td>${esc(i.po)}</td><td>${esc(wk(i.week_start))}</td><td>${esc(i.supplier)}</td><td>${esc(i.freight)}</td>
          <td class="r">${nf(i.planned_units)}</td><td class="r">${nf(i.applied_units)}</td>
          <td>${dmy(i.planned_fc)}${i.planned_basis === 'rule' ? '<div class="d">rule, not yet quoted</div>' : ''}</td>
          <td>${dmy(i.actual_fc || i.current_fc)}${i.actual_fc ? '<div class="d">received</div>' : ''}</td>
          <td><span class="prd-pill" style="color:${sc.fg};background:${sc.bg}">${sc.label}</span>${i.days_late > 0 ? `<span class="prd-late">+${i.days_late}d</span>` : ''}</td>
          <td>${i.movement ? esc(i.movement.reference || i.movement.mode) + (i.movement.confidence ? `<div class="d">${esc(i.movement.confidence)}</div>` : '') : '<span class="d">—</span>'}</td></tr>`; }).join('')}
    </tbody></table></div>`;
  }
  function bindGroups() {
    const s = section();
    s.querySelectorAll('[data-g]').forEach(g => g.onclick = () => { const k = g.getAttribute('data-g'); st.open[k] = !st.open[k]; const box = el('prd-groups'); if (box) { box.innerHTML = groupsHtml(filtered()); bindGroups(); }
      if (st.open[k] && window._pulseRail && typeof window._pulseRail.setPin === 'function') { const name = k.includes('|d:') ? k.split('|d:')[1] + ' (' + k.slice(2).split('|d:')[0] + ')' : k.slice(2); window._pulseRail.setPin({ page: 'products', label: name, ids: [] }); } });
    s.querySelectorAll('[data-pin]').forEach(td => td.onclick = (e) => { e.stopPropagation(); const sku = td.getAttribute('data-pin'); if (window._pulseRail && typeof window._pulseRail.setPin === 'function') window._pulseRail.setPin({ page: 'products', label: 'SKU ' + sku, ids: [sku] }); });
  }
  S.render = render;

  // ── boot ──
  const boot = () => { styles(); injectNav(); section(); wrapRouter(); if (String(location.hash || '') === '#products') setTimeout(() => { try { window.show('#products'); } catch (_) {} }, 120); };
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
  new MutationObserver(() => { try { injectNav(); gateNav(); } catch (_) {} }).observe(document.documentElement, { childList: true, subtree: true, attributes: true, attributeFilter: ['style', 'data-pn-role'] });
})();
