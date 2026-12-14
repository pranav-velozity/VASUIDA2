/* ── VelOzity Pinpoint — Performance for bookings clients (Reports & Insights → Performance) ──
   Twelve months of what was measured, read from the bookings' own stages: on time in full by month
   with every miss and why, the supplier scorecard (grade A–D, trend), the lanes against their
   promise, container fill and pickup punctuality. Same five colours, Ask Pulse AI on every band,
   the window switchable (6 · 12 · 24 months), the matching workbook one click away.
   Owns #performance when the client has capability bookings; the ICONIC Performance page is
   untouched. Data: GET /bookings/performance?months=N. Test hook: window._insights. */
;(function () {
  'use strict';
  if (window.__PP_INSIGHTS__) return; window.__PP_INSIGHTS__ = true;
  const el = (id) => document.getElementById(id);
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const nf = (n) => n == null ? '—' : Number(n).toLocaleString();
  const pc = (n) => n == null ? '—' : n + '%';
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
  const GRADE = { A: ['#3E6B12', '#F3FFC2'], B: ['#1C1C1E', '#EEF0F3'], C: ['#7A5A00', '#FFF3CF'], D: ['#C0392B', '#FBE1E0'] };
  const WHY = { supplier: ['Supplier', '#7A5A00', '#FFF3CF'], carrier: ['Carrier', '#1C1C1E', '#EEF0F3'], clearance: ['Clearance', '#C0392B', '#FBE1E0'], delivery: ['Delivery', '#3E6B12', '#F3FFC2'], plan: ['Plan', '#6E6E73', '#F2F2F4'] };
  const st = { data: null, err: null, months: 12, isOpen: false, timer: null };
  const S = window._insights = { state: st };
  const hasCap = () => Array.isArray(window.pinpointCaps) && window.pinpointCaps.includes('bookings');
  const ASK = (q) => `<button class="in-ask" data-ask="${esc(q)}">Ask <span class="pm">Pulse AI</span></button>`;

  function styles() {
    if (el('in-css')) return; const s = document.createElement('style'); s.id = 'in-css';
    s.textContent = `
      #page-insights{padding:0;} .in{color:${C.ink};padding:4px 0 32px;display:flex;flex-direction:column;gap:14px;} .in *{box-sizing:border-box;}
      .in-eyebrow{font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:${C.mute};font-weight:600;} .in-h1{font-size:26px;font-weight:600;letter-spacing:-.02em;line-height:1.15;margin:4px 0 0;} .in-h1 em{font-style:normal;color:${C.wine};}
      .in-head{display:flex;align-items:flex-end;justify-content:space-between;gap:16px;flex-wrap:wrap;} .in-win{display:flex;gap:4px;padding:4px;background:#F2F2F4;border-radius:999px;} .in-win button{font:600 11.5px Inter,inherit;border:none;background:transparent;color:${C.mute};padding:5px 12px;border-radius:999px;cursor:pointer;} .in-win button.on{background:#fff;color:${C.ink};box-shadow:0 1px 3px rgba(0,0,0,.08);}
      .t{transition:transform .18s ease,box-shadow .18s ease;} .t:hover{transform:translateY(-3px);box-shadow:0 12px 28px rgba(0,0,0,.09);}
      .in-tiles{display:grid;grid-template-columns:repeat(6,minmax(0,1fr));gap:12px;} .in-tile{background:#fff;border:0.5px solid ${C.line};border-radius:12px;padding:12px 16px;} .in-tile .k{font-size:9px;letter-spacing:.08em;text-transform:uppercase;color:${C.dim};font-weight:600;} .in-tile .v{font-size:22px;font-weight:700;margin-top:2px;line-height:1.1;letter-spacing:-.01em;} .in-tile .s{font-size:10.5px;color:${C.mute};margin-top:2px;}
      .in-card{background:#fff;border:0.5px solid ${C.line};border-radius:14px;padding:14px 18px 16px;} .in-card .hd{display:flex;justify-content:space-between;align-items:center;gap:10px;margin-bottom:10px;} .in-card .hd b{font-size:14px;font-weight:600;} .in-card .hd small{color:${C.mute};font-size:11px;margin-left:6px;}
      .in-ask{height:26px;border-radius:7px;border:0.5px solid rgba(153,0,51,.3);background:#fff;cursor:pointer;display:inline-flex;align-items:center;gap:4px;font:600 10.5px Inter,inherit;color:${C.wine};padding:0 8px;} .in-ask .pm{font-weight:700;}
      .in-two{display:grid;grid-template-columns:1fr 1fr;gap:14px;} @media(max-width:1100px){.in-two{grid-template-columns:1fr;} .in-tiles{grid-template-columns:repeat(3,1fr);}}
      .in-chart{width:100%;height:170px;display:block;max-width:100%;} .in-chart text{font-family:Inter,system-ui,sans-serif;font-size:9.5px;fill:${C.dim};} .in-chart .v{fill:${C.ink};font-weight:600;font-size:10px;}
      .in-t{width:100%;border-collapse:collapse;font-size:12px;} .in-t th{font-size:9px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};text-align:left;padding:5px 6px;border-bottom:0.5px solid ${C.line};font-weight:600;} .in-t td{padding:7px 6px;border-bottom:0.5px solid rgba(0,0,0,.05);vertical-align:top;} .in-t .r{text-align:right;white-space:nowrap;font-variant-numeric:tabular-nums;} .in-t tr[data-go]{cursor:pointer;} .in-t tr[data-go]:hover{background:#FAFAF8;} .in-t small{display:block;color:${C.mute};font-size:10.5px;}
      .in-pill{display:inline-block;font-size:9.5px;font-weight:700;padding:2px 8px;border-radius:999px;white-space:nowrap;} .in-g{display:inline-flex;width:22px;height:22px;border-radius:50%;align-items:center;justify-content:center;font-weight:700;font-size:11px;} .in-tr{font-size:11px;font-weight:600;} .in-tr.up{color:#3E6B12;} .in-tr.down{color:#C0392B;} .in-tr.flat{color:${C.dim};}
      .in-bar{height:6px;border-radius:3px;background:#EEF0F3;position:relative;min-width:90px;} .in-bar i{position:absolute;left:0;top:0;bottom:0;border-radius:3px;}
      .in-empty{text-align:center;color:${C.mute};padding:26px 20px;font-size:12.5px;} .in-note{font-size:10.5px;color:${C.dim};margin-top:8px;}
      .in-why{display:flex;gap:8px;flex-wrap:wrap;margin-top:10px;} .in-why span{font-size:11px;padding:4px 10px;border-radius:999px;font-weight:600;}
    `; document.head.appendChild(s);
  }

  // ── routing: #performance for a bookings client ──
  const PAGES = ['page-dashboard', 'page-intake', 'page-exec', 'page-receiving', 'page-reports', 'page-map', 'page-finance', 'page-d2d', 'page-elevate', 'page-uid-labels', 'page-flow', 'page-performance', 'page-simulator', 'page-products', 'page-bookings', 'page-home', 'page-pickups', 'page-shelf'];
  function section() { let s = el('page-insights'); if (!s) { s = document.createElement('section'); s.id = 'page-insights'; s.className = 'hidden'; s.style.display = 'none'; const main = document.querySelector('main.vo-wrap') || document.querySelector('main') || document.body; main.appendChild(s); } return s; }
  function wrapRouter() {
    if (window.__inRouted) return; window.__inRouted = true; const orig = window.show;
    window.show = function (hash) {
      let h = String(hash || location.hash || '').trim(); if (h.startsWith('#/')) h = '#' + h.slice(2);
      if (h === '#performance' && hasCap()) {
        PAGES.forEach(id => { const p = el(id); if (p) { p.classList.add('hidden'); p.style.display = 'none'; } }); if (typeof window.hideReceivingPage === 'function') { try { window.hideReceivingPage(); } catch (_) {} }
        if (location.hash !== '#performance') history.replaceState(null, '', '#performance');
        const s = section(); s.classList.remove('hidden'); s.style.display = 'block'; document.querySelectorAll('.pn-nav-item').forEach(x => x.classList.remove('active')); const n = el('nav-insights') || el('nav-performance'); if (n) n.classList.add('active');
        st.isOpen = true; open().catch(e => console.error('[insights] open failed', e)); setTimeout(() => { try { if (window._ops && window._ops.placeTabs) window._ops.placeTabs('ins', s); if (window._ops && window._ops.nav) window._ops.nav(); } catch (_) {} }, 30); return;
      }
      st.isOpen = false; const s = el('page-insights'); if (s) { s.classList.add('hidden'); s.style.display = 'none'; } clearTimeout(st.timer);
      if (typeof orig === 'function') return orig.apply(this, arguments);
    };
  }
  async function open() {
    styles(); section(); st.err = null; if (!st.data) render();
    try { st.data = await req((window.pinpointPartnerOps ? '/partner/ops/performance' : '/bookings/performance') + '?months=' + st.months); } catch (e) { st.err = e; }
    render();
  }

  // ── charts: inline SVG, nothing to load ──
  let _W = 600;   // chart width, measured from the card before drawing so text never stretches
  function bars(series, key, opts) {
    const o = opts || {}; const W = _W, H = 170, padL = 30, padB = 22, padT = 16; const n = series.length; const bw = (W - padL - 8) / n; const max = o.max != null ? o.max : Math.max(1, ...series.map(s => s[key] || 0));
    const y = (v) => padT + (H - padT - padB) * (1 - v / max); const ticks = o.pct ? [0, 50, 100] : [0, max / 2, max];
    return `<svg class="in-chart" viewBox="0 0 ${W} ${H}" width="${W}" height="${H}">${ticks.map(v => `<line x1="${padL}" x2="${W - 8}" y1="${y(v)}" y2="${y(v)}" stroke="rgba(0,0,0,.06)"/><text x="${padL - 4}" y="${y(v) + 3}" text-anchor="end">${o.pct ? v + '%' : Math.round(v)}</text>`).join('')}
      ${series.map((s, i) => { const v = s[key]; const x = padL + i * bw + bw * .18; const w = bw * .64; const col = v == null ? null : o.color ? o.color(v, s) : C.lime; return `${v == null ? `<rect x="${x}" y="${y(0) - 2}" width="${w}" height="2" fill="#E5E5EA"/>` : `<rect x="${x}" y="${y(v)}" width="${w}" height="${Math.max(2, y(0) - y(v))}" rx="3" fill="${col}"/><text class="v" x="${x + w / 2}" y="${y(v) - 4}" text-anchor="middle">${o.fmt ? o.fmt(v, s) : v}</text>`}<text x="${x + w / 2}" y="${H - 6}" text-anchor="middle">${esc(s.label)}</text>`; }).join('')}</svg>`;
  }
  function line(series, key, opts) {
    const o = opts || {}; const W = _W, H = 170, padL = 30, padB = 22, padT = 16, padR = 26; const n = series.length; const dx = (W - padL - padR) / Math.max(1, n - 1); const vals = series.map(s => s[key]).filter(v => v != null); if (!vals.length) return `<div class="in-empty">No history yet.</div>`;
    const max = o.max || Math.max(1, ...vals) * 1.15; const y = (v) => padT + (H - padT - padB) * (1 - v / max); const pts = series.map((s, i) => s[key] == null ? null : [padL + i * dx, y(s[key])]);
    let d = ''; pts.forEach((p, i) => { if (!p) return; d += (d && pts[i - 1] ? ' L' : ' M') + p[0].toFixed(1) + ',' + p[1].toFixed(1); });
    return `<svg class="in-chart" viewBox="0 0 ${W} ${H}" width="${W}" height="${H}">${[0, max / 2, max].map(v => `<line x1="${padL}" x2="${W - 8}" y1="${y(v)}" y2="${y(v)}" stroke="rgba(0,0,0,.06)"/><text x="${padL - 4}" y="${y(v) + 3}" text-anchor="end">${Math.round(v)}${o.unit || ''}</text>`).join('')}${o.ref != null ? `<line x1="${padL}" x2="${W - 8}" y1="${y(o.ref)}" y2="${y(o.ref)}" stroke="${C.wine}" stroke-dasharray="4 4" opacity=".6"/><text x="${W - 10}" y="${y(o.ref) - 4}" text-anchor="end" fill="${C.wine}">${esc(o.refLabel || '')}</text>` : ''}
      <path d="${d.trim()}" fill="none" stroke="${C.ink}" stroke-width="1.8" stroke-linejoin="round"/>${pts.map((p, i) => p ? `<circle cx="${p[0]}" cy="${p[1]}" r="3.2" fill="#fff" stroke="${C.ink}" stroke-width="1.5"/><text class="v" x="${p[0]}" y="${p[1] - 8}" text-anchor="middle">${series[i][key]}${o.unit || ''}</text>` : '').join('')}${series.map((s, i) => `<text x="${padL + i * dx}" y="${H - 6}" text-anchor="middle">${esc(s.label)}</text>`).join('')}</svg>`;
  }

  // ── render ──
  function render() {
    const s = section(); styles(); const d = st.data;
    const head = `<div class="in-head"><div><div class="in-eyebrow">Performance · ${esc(window.pinpointClient || '')}</div><h1 class="in-h1">What was measured, <em>month by month</em></h1></div><div style="display:flex;gap:10px;align-items:center"><div class="in-win">${[6, 12, 24].map(m => `<button data-months="${m}" class="${st.months === m ? 'on' : ''}">${m} months</button>`).join('')}</div><button class="in-ask" style="height:30px" data-dl>Download the workbook</button></div></div>`;
    let body = '';
    if (st.err) body = `<div class="in-empty">${esc(st.err.status === 404 ? 'Bookings are not switched on for this client.' : st.err.message || 'Could not load')}</div>`;
    else if (!d) body = `<div class="in-empty">Loading…</div>`;
    else {
      const T = d.summary; const ser = d.series;
      const tiles = `<div class="in-tiles">
        <div class="in-tile t"><div class="k">On time, in full</div><div class="v" style="color:${T.otif_pct == null ? C.ink : T.otif_pct >= 90 ? '#3E6B12' : T.otif_pct >= 70 ? '#7A5A00' : C.wine}">${pc(T.otif_pct)}</div><div class="s">${T.delivered_bookings ? `${nf(T.delivered_units)} units · ${T.delivered_bookings} bookings delivered` : 'nothing delivered in the window yet'}</div></div>
        <div class="in-tile t"><div class="k">Misses</div><div class="v" style="color:${T.misses ? C.wine : C.ink}">${T.misses}</div><div class="s">${T.misses ? T.miss_reasons.map(r => `${r.n} ${WHY[r.kind][0].toLowerCase()}`).join(' · ') : 'none'}</div></div>
        <div class="in-tile t"><div class="k">Door to door</div><div class="v">${T.d2d_median == null ? '—' : T.d2d_median + ' d'}</div><div class="s">median, pickup → delivered</div></div>
        <div class="in-tile t"><div class="k">Container fill</div><div class="v">${pc(T.fill_avg)}</div><div class="s">of what sailed, FCL</div></div>
        <div class="in-tile t"><div class="k">Pickups on the day</div><div class="v">${pc(T.pickup_on_day_pct)}</div><div class="s">${T.pickups ? `${T.pickups} collections · ${T.suppliers} suppliers` : 'no collections yet'}</div></div>
        <div class="in-tile t"><div class="k">Lanes</div><div class="v">${T.lanes}</div><div class="s">${T.from.slice(0, 7)} → ${T.to.slice(0, 7)}</div></div></div>`;
      const otif = `<div class="in-card t" data-chart="otif"><div class="hd"><span><b>On time, in full</b><small>units delivered by the need-by date, by month</small></span>${ASK('How did on-time-in-full move over the last ' + st.months + ' months, and what drove the misses?')}</div>${ser.some(x => x.otif_pct != null) ? bars(ser, 'otif_pct', { pct: true, max: 100, color: (v) => v >= 90 ? C.lime : v >= 70 ? C.amber : C.red, fmt: (v, x) => v + '%' }) : `<div class="in-empty">No deliveries in the window yet — the first month fills in when a booking is delivered.</div>`}</div>`;
      const d2d = `<div class="in-card t" data-chart="d2d"><div class="hd"><span><b>Door to door</b><small>median days, pickup → delivered</small></span>${ASK('Is door-to-door time getting faster or slower, and on which lanes?')}</div>${line(ser, 'd2d_median', { unit: ' d' })}</div>`;
      const fill = `<div class="in-card t" data-chart="fill"><div class="hd"><span><b>Container fill</b><small>average of what sailed, FCL</small></span>${ASK('Where are we sailing containers half empty?')}</div>${ser.some(x => x.fill_avg != null) ? bars(ser, 'fill_avg', { pct: true, max: 100, color: (v) => v >= 80 ? C.lime : v >= 60 ? C.amber : C.red, fmt: (v) => v + '%' }) : `<div class="in-empty">Nothing has sailed in the window yet.</div>`}</div>`;
      const pk = `<div class="in-card t" data-chart="pk"><div class="hd"><span><b>Pickups on the day</b><small>collected on the goods-ready day, by month</small></span>${ASK('Which suppliers are slipping on their goods-ready dates?')}</div>${ser.some(x => x.pickup_on_day_pct != null) ? bars(ser, 'pickup_on_day_pct', { pct: true, max: 100, color: (v) => v >= 90 ? C.lime : v >= 70 ? C.amber : C.red, fmt: (v, x) => v + '%' }) : `<div class="in-empty">No collections recorded in the window yet.</div>`}</div>`;
      const why = T.misses ? `<div class="in-why">${T.miss_reasons.map(r => `<span style="color:${WHY[r.kind][1]};background:${WHY[r.kind][2]}">${WHY[r.kind][0]} · ${r.n} booking${r.n === 1 ? '' : 's'} · ${nf(r.units)} u</span>`).join('')}</div>` : '';
      const misses = `<div class="in-card t"><div class="hd"><span><b>Misses</b><small>delivered after the need-by date — and why, read from the stages</small></span>${ASK('List the late deliveries and what caused each one.')}</div>${d.misses.length ? `<table class="in-t"><thead><tr><th>Booking</th><th>Products</th><th>Delivered</th><th>Needed</th><th class="r">Late</th><th>Why</th><th class="r">Units</th></tr></thead><tbody>${d.misses.map(m => `<tr data-go="${esc(m.id)}"><td><b>${esc(m.ref)}</b><small>${esc(m.mode)} · ${esc(m.lane.split('|')[0].replace('>', ' → '))}</small></td><td>${esc(m.products.join(' · ') || 'Goods')}<small>${esc(m.suppliers.join(' · '))}</small></td><td>${dmy(m.delivered)}</td><td>${dmy(m.need_by)}</td><td class="r" style="color:${C.wine};font-weight:700">${m.late_days} d</td><td><span class="in-pill" style="color:${WHY[m.why.kind][1]};background:${WHY[m.why.kind][2]}">${WHY[m.why.kind][0]}</span><small>${esc(m.why.text)}</small></td><td class="r">${nf(m.units)}</td></tr>`).join('')}</tbody></table>${why}` : `<div class="in-empty">${T.delivered_bookings ? 'Every delivery in the window made its need-by date.' : 'Nothing delivered in the window yet.'}</div>`}</div>`;
      const sup = `<div class="in-card t"><div class="hd"><span><b>Supplier scorecard</b><small>collected on the goods-ready day · grade A ≥ 90% · B ≥ 70% · C ≥ 50% · trend: last 3 months vs the 3 before</small></span>${ASK('Rank my suppliers by pickup punctuality and tell me who is getting worse.')}</div>${d.suppliers.length ? `<table class="in-t"><thead><tr><th></th><th>Supplier</th><th class="r">Pickups</th><th>On the day</th><th class="r">Avg slip</th><th class="r">Worst</th><th class="r">Documents in</th><th>Trend</th><th class="r">Units</th></tr></thead><tbody>${d.suppliers.map(x => `<tr><td><span class="in-g" style="color:${GRADE[x.grade][0]};background:${GRADE[x.grade][1]}">${x.grade}</span></td><td><b>${esc(x.supplier)}</b><small>${esc([x.city, x.country].filter(Boolean).join(', '))} · ${x.bookings} booking${x.bookings === 1 ? '' : 's'}</small></td><td class="r">${x.pickups}</td><td><div style="display:flex;align-items:center;gap:8px"><div class="in-bar"><i style="width:${x.on_the_day_pct}%;background:${x.on_the_day_pct >= 90 ? C.lime : x.on_the_day_pct >= 70 ? C.amber : C.red}"></i></div><b>${x.on_the_day_pct}%</b></div></td><td class="r">${x.avg_slip_days} d</td><td class="r">${x.worst_slip_days} d</td><td class="r">${pc(x.documents_complete_pct)}</td><td>${x.trend ? `<span class="in-tr ${x.trend}">${x.trend === 'up' ? '▲ better' : x.trend === 'down' ? '▼ worse' : '— steady'}</span><small>${x.recent_pct}% vs ${x.before_pct}%</small>` : `<span class="in-tr flat">—</span>`}</td><td class="r">${nf(x.units)}</td></tr>`).join('')}</tbody></table>` : `<div class="in-empty">No collections recorded in the window yet — grades appear once pickups are marked.</div>`}</div>`;
      const lanes = `<div class="in-card t"><div class="hd"><span><b>Lanes</b><small>door to door against the lane's promise (transit + the plan's rhythm)</small></span>${ASK('Which lanes are running slower than promised?')}</div>${d.lanes.length ? `<table class="in-t"><thead><tr><th>Lane</th><th class="r">Bookings</th><th class="r">Delivered</th><th>On time</th><th class="r">Door to door</th><th class="r">Promise</th><th class="r">vs promise</th><th class="r">Fill</th><th class="r">Units</th></tr></thead><tbody>${d.lanes.map(l => `<tr><td><b>${esc(l.origin || l.origin_code)}</b> → <b>${esc(l.dest || l.dest_code)}</b><small>${esc(l.mode)} · ${esc(l.origin_code || '')} → ${esc(l.dest_code || '')}${l.transit_days != null ? ' · ' + l.transit_days + ' d port to port' : ''}</small></td><td class="r">${l.bookings}</td><td class="r">${l.delivered}</td><td>${l.on_time_pct == null ? '<span style="color:' + C.dim + '">—</span>' : `<div style="display:flex;align-items:center;gap:8px"><div class="in-bar"><i style="width:${l.on_time_pct}%;background:${l.on_time_pct >= 90 ? C.lime : l.on_time_pct >= 70 ? C.amber : C.red}"></i></div><b>${l.on_time_pct}%</b></div>`}</td><td class="r">${l.d2d_median == null ? '—' : l.d2d_median + ' d'}</td><td class="r">${l.promise_days == null ? '—' : l.promise_days + ' d'}</td><td class="r" style="font-weight:700;color:${l.vs_promise == null ? C.dim : l.vs_promise > 1 ? C.wine : '#3E6B12'}">${l.vs_promise == null ? '—' : (l.vs_promise > 0 ? '+' : '') + l.vs_promise + ' d'}</td><td class="r">${pc(l.fill_avg)}</td><td class="r">${nf(l.units)}</td></tr>`).join('')}</tbody></table>` : `<div class="in-empty">No confirmed bookings in the window.</div>`}</div>`;
      body = tiles + otif + `<div class="in-two">${d2d}${fill}</div>` + pk + misses + sup + lanes + `<div class="in-note">Measured from the bookings' own stages — pickups from the Pickups page, sailed and arrived from the carrier where tracked, clearance and delivery as marked on Operations. Nothing here is estimated.</div>`;
    }
    s.innerHTML = `<div class="in">${head}${body}</div>`; wire(s);
    // second pass: redraw each chart at its card's real width (the first pass used a guess)
    requestAnimationFrame(() => { s.querySelectorAll('.in-card').forEach(card => { const svg = card.querySelector('svg.in-chart'); if (!svg) return; const w = Math.max(320, card.clientWidth - 36); if (Math.abs(w - Number(svg.getAttribute('width'))) < 2) return; _W = w; const key = card.getAttribute('data-chart'); const d = st.data; if (!d) return; const ser = d.series; const html = key === 'otif' ? bars(ser, 'otif_pct', { pct: true, max: 100, color: (v) => v >= 90 ? C.lime : v >= 70 ? C.amber : C.red, fmt: (v) => v + '%' }) : key === 'd2d' ? line(ser, 'd2d_median', { unit: ' d' }) : key === 'fill' ? bars(ser, 'fill_avg', { pct: true, max: 100, color: (v) => v >= 80 ? C.lime : v >= 60 ? C.amber : C.red, fmt: (v) => v + '%' }) : key === 'pk' ? bars(ser, 'pickup_on_day_pct', { pct: true, max: 100, color: (v) => v >= 90 ? C.lime : v >= 70 ? C.amber : C.red, fmt: (v) => v + '%' }) : null; if (html) svg.outerHTML = html; }); _W = 600; });
  }
  function wire(s) {
    s.querySelectorAll('[data-months]').forEach(b => b.onclick = () => { st.months = Number(b.getAttribute('data-months')); st.data = null; open(); });
    s.querySelectorAll('[data-ask]').forEach(b => b.onclick = (e) => { e.stopPropagation(); const q = b.getAttribute('data-ask'); if (window._pulseRail && typeof window._pulseRail.ask === 'function') window._pulseRail.ask(q); });
    s.querySelectorAll('tr[data-go]').forEach(r => r.onclick = () => window.show('#bookings/' + r.getAttribute('data-go')));
    const dl = s.querySelector('[data-dl]'); if (dl) dl.onclick = () => { if (window._reportsBookings && st.data) { window._reportsBookings.state.from = st.data.summary.from; window._reportsBookings.state.to = st.data.summary.to; window._reportsBookings.download('bookings', s); } else window.show('#reports'); };
  }
  function boot() { styles(); wrapRouter(); if (location.hash === '#performance' && hasCap()) window.show('#performance'); }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
  window.addEventListener('tenancy:ready', () => { if (location.hash === '#performance' && hasCap() && !st.isOpen) window.show('#performance'); });
  S.open = open; S.render = render;
})();
