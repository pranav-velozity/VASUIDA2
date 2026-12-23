/* ── VelOzity Pinpoint — booking canvas v1 ──
   The booking, drawn: pickups, the port of loading, the sea (or air) leg, the port of discharge,
   the delivery — on the same dark basemap Transit Movements uses, with the routes animated and
   a beat travelling each leg; a dated strip beneath (pickup → at the port → sails → arrives →
   cleared → delivered, estimated from the lane rules until a container is booked); and the
   containers drawn with how full the goods make them.

   Shared: the booking form uses it as a live preview while the client types, the booking page
   as the picture of what was asked. Pins can be dragged to correct a weak geocode (Chinese
   factory addresses especially); the owner of the page decides what to do with the new spot.

   No Google tiles. Google is used server-side to find coordinates; the map is ours.
   Libraries: d3 + topojson + world-atlas from jsdelivr, loaded once, same as Transit Movements.

   API: window.BookingCanvas.draw(host, model, opts) → { destroy }
        model = { mode:'Sea'|'Air', pickups:[{id,name,ll:[lon,lat],ready,done,precision}], delivery:{id,name,ll,precision},
                  origin:{code,name,ll}, dest:{code,name,ll}, plan:{stages:[{key,label,date,late,need_by}]}, today:'YYYY-MM-DD' }
        opts  = { onMove(addressId, {lat,lng}), draggable:true, height:340 }
        window.BookingCanvas.strip(plan, today) → HTML
        window.BookingCanvas.boxes(utilisation) → HTML */
(function () {
  'use strict';
  const esc = s => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const nf = n => n == null ? '—' : Number(n).toLocaleString();
  const dmy = (iso) => { if (!iso) return '—'; const d = new Date(String(iso).slice(0, 10) + 'T00:00:00Z'); return isNaN(d) ? String(iso).slice(0, 10) : d.toLocaleDateString('en-AU', { day: 'numeric', month: 'short', timeZone: 'UTC' }); };
  const C = { ink: '#1C1C1E', mute: '#6E6E73', dim: '#8E8E93', wine: '#990033', lime: '#C8F902', amber: '#F5BD25', red: '#E24B4A', land: '#232323', landLine: '#2E2E2E', sea: '#141414', road: '#8A8A8A', label: '#9C9C9C' };

  function styles() {
    if (document.getElementById('bkc-css')) return; const s = document.createElement('style'); s.id = 'bkc-css';
    s.textContent = `
      .bkc{position:relative;background:${C.sea};border-radius:14px;overflow:hidden;min-height:260px;}
      .bkc canvas{position:absolute;inset:0;} .bkc svg{position:absolute;inset:0;overflow:visible;}
      .bkc .note{position:absolute;left:12px;bottom:10px;font-size:10.5px;color:${C.label};pointer-events:none;} .bkc .ttl{position:absolute;left:12px;top:10px;font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:${C.label};font-weight:600;pointer-events:none;}
      .bkc .legend{position:absolute;right:12px;top:10px;display:flex;gap:10px;font-size:10px;color:${C.label};pointer-events:none;} .bkc .legend i{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:4px;vertical-align:-1px;}
      .bkc .loading{position:absolute;inset:0;display:flex;align-items:center;justify-content:center;font-size:12px;color:${C.label};}
      .bkc .pin{cursor:grab;} .bkc .pin.dragging{cursor:grabbing;}
      @keyframes bkc-flow{to{stroke-dashoffset:-24}} @keyframes bkc-ring{0%{r:6;opacity:.9}100%{r:22;opacity:0}} @keyframes bkc-pulse{0%,100%{transform:scale(1)}50%{transform:scale(1.25)}}
      .bkc .flow{animation:bkc-flow 1.6s linear infinite;} .bkc .ring{animation:bkc-ring 2.2s ease-out infinite;} .bkc .ring.b{animation-delay:1.1s;}
      @media(prefers-reduced-motion:reduce){.bkc *{animation:none!important}}
      /* dated strip */
      .bkc-strip{display:grid;grid-template-columns:repeat(6,1fr);position:relative;margin:14px 0 4px;} .bkc-strip.docs{grid-template-columns:repeat(7,1fr);} .bkc-st.doc .d{border-radius:4px;width:16px;height:16px;border-color:${C.amber};background:#fff;} .bkc-st.doc.done .d{background:${C.lime};border-color:${C.lime};} .bkc-st.doc .d::before{content:'';position:absolute;left:4px;right:4px;top:4px;height:1.5px;background:#8E8E93;box-shadow:0 3px 0 #8E8E93;} .bkc-st.doc .t{color:#8E8E93;} .bkc-strip::before{content:'';position:absolute;left:8%;right:8%;top:9px;height:2px;background:#EBEBED;}
      .bkc-st{text-align:center;position:relative;font-size:10.5px;} .bkc-st .d{width:18px;height:18px;border-radius:50%;margin:0 auto 6px;border:2px solid #D1D1D6;background:#fff;position:relative;} .bkc-st.done .d{background:${C.lime};border-color:${C.lime};} .bkc-st.now .d{border-color:${C.wine};background:#fff;} .bkc-st.now .d::after{content:'';position:absolute;inset:-5px;border-radius:50%;border:2px solid ${C.wine};animation:bkc-ring2 1.8s ease-out infinite;} @keyframes bkc-ring2{0%{transform:scale(.6);opacity:.9}100%{transform:scale(1.5);opacity:0}}
      .bkc-st.late .d{border-color:${C.red};background:${C.red};} .bkc-st .l{font-weight:600;color:${C.ink};} .bkc-st .t{color:${C.mute};} .bkc-st.late .t{color:${C.red};font-weight:600;} .bkc-st .n{color:${C.dim};font-size:10px;}
      .bkc-est{font-size:10.5px;color:${C.dim};margin-top:6px;}
      .bkc-verdict{margin-top:8px;font-size:12px;color:${C.ink};border-left:3px solid ${C.wine};background:rgba(153,0,51,.04);border-radius:0 8px 8px 0;padding:7px 11px;display:flex;align-items:center;gap:10px;flex-wrap:wrap;} .bkc-verdict b{color:${C.wine};font-weight:600;} .bkc-verdict.ok{border-color:${C.lime};background:rgba(200,249,2,.12);} .bkc-verdict.ok b{color:${C.ink};} .bkc-verdict button{font:inherit;font-size:11px;font-weight:600;border:0.5px solid ${C.ink};background:#fff;color:${C.ink};border-radius:999px;padding:3px 10px;cursor:pointer;}
      /* boxes */
      .bkc-boxes{display:flex;gap:14px;flex-wrap:wrap;align-items:flex-end;margin-top:8px;} .bkc-box{text-align:center;font-size:10.5px;color:${C.mute};} .bkc-box svg{display:block;margin:0 auto 4px;} .bkc-box b{color:${C.ink};display:block;font-size:12px;}
      .bkc-fill{transform-origin:bottom;animation:bkc-rise 1s cubic-bezier(.2,.8,.2,1) both;} @keyframes bkc-rise{from{transform:scaleY(0)}to{transform:scaleY(1)}}
      .bkc-sum{font-size:11.5px;color:${C.mute};margin-top:8px;} .bkc-sum b{color:${C.ink};} .bkc-sum .warn{color:${C.red};font-weight:600;} .bkc-sum .tip{color:#1C4FA8;font-weight:600;}
    `; document.head.appendChild(s);
  }

  // ── libraries, once ──
  let _libs = null, _land = null;
  function loadScript(src) { return new Promise((res, rej) => { const s = document.createElement('script'); s.src = src; s.onload = res; s.onerror = rej; setTimeout(() => rej(new Error('timed out loading ' + src)), 15000); document.head.appendChild(s); }); }
  // Where the libraries come from. Overridable (window.BOOKING_CANVAS_LIBS) so an offline harness can serve them itself.
  const LIBS = Object.assign({ d3: 'https://cdn.jsdelivr.net/npm/d3@7/dist/d3.min.js', topojson: 'https://cdn.jsdelivr.net/npm/topojson@3/dist/topojson.min.js', atlas: 'https://cdn.jsdelivr.net/npm/world-atlas@2/countries-110m.json' }, window.BOOKING_CANVAS_LIBS || {});
  async function libs() {
    if (!_libs) _libs = (async () => {
      if (!window.d3) await loadScript(LIBS.d3);
      if (!window.topojson) await loadScript(LIBS.topojson);
      const topo = await fetch(LIBS.atlas).then(r => r.json());
      _land = topojson.feature(topo, topo.objects.countries);
    })().catch(e => { _libs = null; throw e; });
    return _libs;
  }

  // Sea routes the way ships go on these lanes (the Transit Movements corridor); anything else, a great circle.
  function seaRoute(o, d) {
    const pts = [o]; const toEastAus = d[0] > 140 && d[1] < -20, fromChina = o[0] > 100 && o[0] < 125 && o[1] > 15;
    if (fromChina && toEastAus) { if (o[1] > 15) pts.push([121, 20.8], [125, 17]); pts.push([128, 10], [134, 3], [146, -1.5], [153.5, -5], [154.5, -12], [155, -22]); if (d[1] < -30) pts.push([153.8, -30]); if (d[1] < -36) pts.push([151.5, -36.8], [149.5, -38.6]); pts.push(d); return pts; }
    if (fromChina && d[0] > 110 && d[0] < 140 && d[1] < -20) { if (o[1] > 12) pts.push([113, 15], [110, 8]); pts.push([106.5, -2.5], [115.6, -8.9], [114, -20]); pts.push(d); return pts; }
    if (window.d3) { const f = d3.geoInterpolate(o, d); for (let i = 1; i < 24; i++) pts.push(f(i / 24)); }
    pts.push(d); return pts;
  }
  function airRoute(o, d) { const pts = []; if (window.d3) { const f = d3.geoInterpolate(o, d); for (let i = 0; i <= 24; i++) pts.push(f(i / 24)); } else pts.push(o, d); return pts; }

  // ── the map ──
  async function draw(host, model, opts) {
    styles(); opts = opts || {}; host.classList.add('bkc'); host.style.height = (opts.height || 340) + 'px';
    host.innerHTML = `<div class="loading">Drawing the route…</div>`;
    try { await libs(); } catch (e) { host.innerHTML = `<div class="loading">Map unavailable — the dates below say the same thing.</div>`; return { destroy() {} }; }
    if (!host.isConnected) return { destroy() {} };
    const w = host.clientWidth, h = host.clientHeight; if (!w || !h) return { destroy() {} };
    const pts = []; const push = (ll) => { if (ll && Number.isFinite(ll[0]) && Number.isFinite(ll[1])) pts.push(ll); };
    model.pickups.forEach(p => push(p.ll)); push(model.origin && model.origin.ll); push(model.dest && model.dest.ll); push(model.delivery && model.delivery.ll);
    const fit = pts.length >= 2 ? pts : pts.length === 1 ? [[pts[0][0] - 12, pts[0][1] + 10], [pts[0][0] + 12, pts[0][1] - 10]] : [[96, 31], [158, -41]];
    // A route across the Pacific (Long Beach → Sydney) straddles the antimeridian; a map centred on
    // Greenwich would tear it and draw the ship the long way round. Centre the projection on the
    // route instead, so the seam sits on the far side of the world from everything drawn.
    let rot = 0; const lons = fit.map(p => p[0]);
    if (Math.max(...lons) - Math.min(...lons) > 180) { const sh = lons.map(l => l < 0 ? l + 360 : l); rot = -(sh.reduce((a, b) => a + b, 0) / sh.length); }
    const proj = d3.geoMercator().rotate([rot, 0]).fitExtent([[48, 44], [w - 48, h - 64]], { type: 'MultiPoint', coordinates: fit });
    const dpr = window.devicePixelRatio || 1; const cv = document.createElement('canvas'); cv.width = w * dpr; cv.height = h * dpr; cv.style.cssText = `width:${w}px;height:${h}px`;
    const ctx = cv.getContext('2d'); ctx.scale(dpr, dpr); ctx.fillStyle = C.sea; ctx.fillRect(0, 0, w, h);
    const gp = d3.geoPath(proj, ctx); ctx.beginPath(); gp(_land); ctx.fillStyle = C.land; ctx.fill(); ctx.strokeStyle = C.landLine; ctx.lineWidth = 1; ctx.stroke();
    ctx.beginPath(); gp(d3.geoGraticule().step([10, 10])()); ctx.strokeStyle = 'rgba(255,255,255,.035)'; ctx.lineWidth = .5; ctx.stroke();

    const NS = 'http://www.w3.org/2000/svg'; const svg = document.createElementNS(NS, 'svg'); svg.setAttribute('width', w); svg.setAttribute('height', h);
    const el = (tag, attrs, parent) => { const n = document.createElementNS(NS, tag); for (const [k, v] of Object.entries(attrs || {})) if (v != null) n.setAttribute(k, v); (parent || svg).appendChild(n); return n; };
    const P = (ll) => proj(ll); const pathD = (ll) => 'M' + ll.map(q => { const p = P(q); return p[0].toFixed(1) + ',' + p[1].toFixed(1); }).join(' L');
    const today = model.today || new Date().toISOString().slice(0, 10); const st = (model.plan && model.plan.stages) || []; const date = (k) => (st.find(x => x.key === k) || {}).date;
    const legState = (fromKey, toKey) => { const a = date(fromKey), b = date(toKey); if (!a || !b) return 'future'; return today >= b ? 'done' : today >= a ? 'active' : 'future'; };
    const air = model.mode === 'Air';

    // legs: pickups → origin (road), origin → dest (sea/air), dest → delivery (road)
    const legs = [];
    const o = model.origin && model.origin.ll, d = model.dest && model.dest.ll;
    for (const p of model.pickups) if (p.ll && o) legs.push({ kind: 'road', ll: [p.ll, o], state: p.done ? 'done' : legState('pickup', 'gate') });
    if (o && d) legs.push({ kind: air ? 'air' : 'sea', ll: air ? airRoute(o, d) : seaRoute(o, d), state: legState('depart', 'arrive') });
    if (d && model.delivery && model.delivery.ll) legs.push({ kind: 'road', ll: [d, model.delivery.ll], state: legState('cleared', 'delivered') });
    for (const [i, leg] of legs.entries()) {
      const dd = pathD(leg.ll); const main = leg.kind === 'road';
      el('path', { d: dd, fill: 'none', stroke: 'rgba(0,0,0,.35)', 'stroke-width': main ? 4 : 6, 'stroke-linejoin': 'round', 'stroke-linecap': 'round' });
      const base = el('path', { d: dd, fill: 'none', stroke: leg.state === 'done' ? C.lime : main ? C.road : C.wine, 'stroke-width': main ? 1.5 : 2.2, 'stroke-linejoin': 'round', 'stroke-linecap': 'round', 'stroke-dasharray': leg.state === 'done' ? null : (main ? '3 5' : air ? '5 7' : '8 8'), class: leg.state === 'done' ? '' : 'flow', opacity: leg.state === 'future' ? .75 : 1 });
      if (leg.state !== 'done') { // the beat: a dot travelling the leg; the active leg carries a brighter, faster one
        // the motion path is given inline rather than by reference: Chromium draws a stray copy of an mpath-referenced path
        const len = base.getTotalLength ? base.getTotalLength() : 300; const dur = Math.max(2.2, Math.min(9, len / (leg.state === 'active' ? 70 : 40)));
        for (const k of [0, 1]) { const dot = el('circle', { r: leg.state === 'active' ? 4 : 3, fill: leg.state === 'active' ? C.lime : '#fff', opacity: k ? .55 : .95 }); el('animateMotion', { dur: dur + 's', repeatCount: 'indefinite', begin: (k * dur / 2) + 's', path: dd }, dot); }
      }
      if (leg.kind !== 'road') { const mid = leg.ll[Math.floor(leg.ll.length / 2)]; const pm = P(mid); const g = el('g', { transform: `translate(${pm[0].toFixed(1)},${pm[1].toFixed(1)})` }); el('circle', { r: 11, fill: C.ink, stroke: C.wine, 'stroke-width': 1.5 }, g);
        const ic = el('g', { transform: 'translate(-7,-7) scale(.58)', fill: 'none', stroke: '#fff', 'stroke-width': 1.8, 'stroke-linecap': 'round', 'stroke-linejoin': 'round' }, g);
        el('path', { d: air ? 'M3 14l8-2 4-8h2l-2 8 6 2v2l-6-1-2 5h-2l1-5-8 1z' : 'M3 17l2 3h14l2-3M4 17l1-5h14l1 5M7 12V8h10v4M12 8V5h3' }, ic); }
    }
    // labels: factories, ports and the DC sit within a few pixels of each other at this scale, so each
    // label takes the first free row below the last one placed near it rather than printing on top of it
    const placed = []; const row = (x, y, hgt) => { let yy = y; for (let guard = 0; guard < 12; guard++) { const hit = placed.find(b => Math.abs(b.x - x) < 170 && yy < b.y + b.h && yy + hgt > b.y); if (!hit) break; yy = hit.y + hit.h + 2; } placed.push({ x, y: yy, h: hgt }); return yy; };
    // ports
    for (const [port, kind] of [[model.origin, 'origin'], [model.dest, 'dest']]) { if (!port || !port.ll) continue; const p = P(port.ll); el('circle', { cx: p[0], cy: p[1], r: 4, fill: '#fff' }); el('circle', { cx: p[0], cy: p[1], r: 7, fill: 'none', stroke: 'rgba(255,255,255,.35)' });
      const right = p[0] < w * 0.6; const ly = row(p[0] + (right ? 11 : -11), p[1] - 6, 13); const t = el('text', { x: p[0] + (right ? 11 : -11), y: ly + 10, fill: C.label, 'font-size': 11, 'text-anchor': right ? 'start' : 'end', 'font-family': 'Inter, sans-serif' }); t.textContent = (port.code ? port.code + ' · ' : '') + (port.name || ''); }
    // pins: pickups (lime, pulsing while not collected), delivery (wine)
    const pins = [...model.pickups.map(p => ({ ...p, kind: 'pickup' })), ...(model.delivery ? [{ ...model.delivery, kind: 'delivery' }] : [])];
    for (const pin of pins) {
      if (!pin.ll) continue; const p = P(pin.ll); const col = pin.kind === 'pickup' ? C.lime : C.wine; const live = pin.kind === 'pickup' ? !pin.done : legState('cleared', 'delivered') !== 'done';
      const g = el('g', { class: 'pin' + (opts.draggable !== false && pin.id ? '' : ' fixed'), transform: `translate(${p[0].toFixed(1)},${p[1].toFixed(1)})`, 'data-id': pin.id || '', 'data-kind': pin.kind });
      if (live) { el('circle', { class: 'ring', r: 6, fill: 'none', stroke: col, 'stroke-width': 1.5 }, g); el('circle', { class: 'ring b', r: 6, fill: 'none', stroke: col, 'stroke-width': 1.5 }, g); }
      el('circle', { r: 6.5, fill: col, stroke: C.ink, 'stroke-width': 2 }, g);
      if (pin.kind === 'pickup') { const n = model.pickups.indexOf(pin) + 1; const tx = el('text', { y: 3.5, fill: C.ink, 'font-size': 8.5, 'font-weight': 700, 'text-anchor': 'middle', 'font-family': 'Inter, sans-serif' }, g); tx.textContent = n; }
      const right = p[0] < w * 0.6; const ly = row(p[0] + (right ? 12 : -12), p[1] - 13, 26) - p[1];
      const t = el('text', { x: right ? 12 : -12, y: ly + 9, fill: '#fff', 'font-size': 11.5, 'font-weight': 600, 'text-anchor': right ? 'start' : 'end', 'font-family': 'Inter, sans-serif' }, g); t.textContent = pin.name || (pin.kind === 'pickup' ? 'Pickup' : 'Delivery');
      const sub = el('text', { x: right ? 12 : -12, y: ly + 22, fill: C.label, 'font-size': 10, 'text-anchor': right ? 'start' : 'end', 'font-family': 'Inter, sans-serif' }, g); sub.textContent = pin.kind === 'pickup' ? (pin.done ? 'collected' : 'ready ' + dmy(pin.ready)) + (pin.precision === 'city' || pin.precision === 'area' ? ' · drag to the exact spot' : '') : (pin.precision === 'city' ? 'city-level · drag to correct' : 'deliver here');
      // drag to correct the spot: the owner of the page gets the new lon/lat and decides what to do
      if (opts.draggable !== false && pin.id && typeof opts.onMove === 'function') {
        let drag = null; const rect = () => host.getBoundingClientRect();
        g.addEventListener('pointerdown', (e) => { drag = { x: e.clientX, y: e.clientY, moved: false }; g.classList.add('dragging'); g.setPointerCapture(e.pointerId); e.preventDefault(); });
        g.addEventListener('pointermove', (e) => { if (!drag) return; const r = rect(); const x = e.clientX - r.left, y = e.clientY - r.top; if (Math.hypot(e.clientX - drag.x, e.clientY - drag.y) > 3) drag.moved = true; g.setAttribute('transform', `translate(${x.toFixed(1)},${y.toFixed(1)})`); });
        g.addEventListener('pointerup', (e) => { if (!drag) return; const was = drag; drag = null; g.classList.remove('dragging'); try { g.releasePointerCapture(e.pointerId); } catch (_) {} if (!was.moved) return; const r = rect(); const ll = proj.invert([e.clientX - r.left, e.clientY - r.top]); if (ll) opts.onMove(pin.id, { lat: Math.round(ll[1] * 1e5) / 1e5, lng: Math.round(ll[0] * 1e5) / 1e5 }); });
      }
    }
    host.innerHTML = ''; host.appendChild(cv); host.appendChild(svg);
    const ttl = document.createElement('div'); ttl.className = 'ttl'; ttl.textContent = air ? 'Air · door to door' : (model.load_type === 'LCL' ? 'Sea · shared container' : 'Sea · door to door'); host.appendChild(ttl);
    const lg = document.createElement('div'); lg.className = 'legend'; lg.innerHTML = `<span><i style="background:${C.lime}"></i>pickup</span><span><i style="background:#fff"></i>port</span><span><i style="background:${C.wine}"></i>delivery</span>`; host.appendChild(lg);
    const note = document.createElement('div'); note.className = 'note'; const missing = [!model.pickups.some(p => p.ll) ? 'pickup' : null, !o ? (air ? 'origin airport' : 'port of loading') : null, !d ? (air ? 'destination airport' : 'port of discharge') : null, !(model.delivery && model.delivery.ll) ? 'delivery' : null].filter(Boolean);
    note.textContent = missing.length ? 'Add ' + missing.join(', ') + ' to complete the route.' : (model.plan && model.plan.estimated ? 'Dates estimated from the lane until a container is booked. Positions are approximate.' : 'Positions are approximate.'); host.appendChild(note);
    return { destroy() { host.innerHTML = ''; } };
  }

  // ── the dated strip ──
  // What the need-by date means for this plan, in one line: in time, or late and what would make it
  // (the other mode when it lands in time, otherwise the goods-ready date that would). opts.switchable
  // adds a button the form can act on; the detail page says "ask VelOzity" instead.
  function verdict(plan, opts) {
    if (!plan || !plan.need_by || !plan.stages || !plan.stages.length) return '';
    const lastSt = plan.stages[plan.stages.length - 1]; const landed = lastSt.date; const alt = plan.alternative;
    if (lastSt.actual) return `<div class="bkc-verdict ${plan.late ? 'late' : 'ok'}">Delivered <b>${dmy(lastSt.actual)}</b> — ${plan.late ? 'after' : 'in time for'} ${dmy(plan.need_by)}.</div>`;
    if (!plan.late) return `<div class="bkc-verdict ok">Lands <b>${dmy(landed)}</b> — in time for ${dmy(plan.need_by)}.</div>`;
    const by = alt && alt.makes_it ? `<b>${esc(alt.mode)}</b> (${esc(alt.origin_port)} → ${esc(alt.dest_port)}, ${alt.transit_days} d) would land <b>${dmy(alt.delivered)}</b>${opts && opts.switchable ? ` <button type="button" data-act="switch-mode" data-mode="${esc(alt.mode)}" data-o="${esc(alt.origin_port)}" data-d="${esc(alt.dest_port)}">Switch to ${esc(alt.mode.toLowerCase())}</button>` : ' — ask VelOzity to switch'}`
      : `goods ready by <b>${dmy(plan.ready_by)}</b> would make it${alt ? `; ${esc(alt.mode.toLowerCase())} would land ${dmy(alt.delivered)}, also late` : ''}`;
    return `<div class="bkc-verdict"><span>Lands <b>${dmy(landed)}</b>, needed by <b>${dmy(plan.need_by)}</b>.</span><span>${by}.</span></div>`;
  }
  function strip(plan, today, opts) {
    styles(); if (!plan || !plan.stages || !plan.stages.length) return `<div class="bkc-est">${esc((plan && plan.note) || 'No dates yet — add a goods-ready date.')}</div>`;
    today = today || new Date().toISOString().slice(0, 10); const st = plan.stages;
    // Stages carry what Transit Movements marked: done = an actual date, now = the first stage without one. Only a plan
    // with nothing marked yet falls back to the calendar (a planned date before today reads as done).
    const marked = st.some(s => s.state); let nowIdx = st.findIndex(s => s.date > today); if (nowIdx === -1) nowIdx = st.length;
    const cls = (s, i) => marked ? (s.state === 'done' ? 'done' : s.state === 'next' ? 'now' : '') : (i < nowIdx - 1 ? 'done' : i === nowIdx - 1 || (i === 0 && nowIdx === 0) ? 'now' : '');
    const docs = opts && opts.documents && opts.documents.required ? opts.documents : null;
    const beats = st.map((s, i) => `<div class="bkc-st ${cls(s, i)}${s.late ? ' late' : ''}"><div class="d"></div><div class="l">${esc(s.label)}</div><div class="t">${dmy(s.date)}</div>${s.need_by ? `<div class="n">${s.late ? 'needed by ' + dmy(s.need_by) : 'in time for ' + dmy(s.need_by)}</div>` : s.actual && s.planned && s.planned !== s.actual ? `<div class="n">planned ${dmy(s.planned)}</div>` : s.note ? `<div class="n">${esc(s.note)}</div>` : ''}</div>`);
    // the documents beat sits between picked up and the port: the paperwork must be in before the goods sail
    if (docs) beats.splice(1, 0, `<div class="bkc-st doc${docs.complete ? ' done' : ''}" data-beat="documents"><div class="d"></div><div class="l">Documents</div><div class="t">${docs.done} of ${docs.required}</div><div class="n">${docs.complete ? 'all in' : 'before it sails'}</div></div>`);
    return `<div class="bkc-strip${docs ? ' docs' : ''}">${beats.join('')}</div>
      <div class="bkc-est">${plan.estimated ? `Estimated · ${plan.transit_days} days ${esc(plan.origin && plan.origin.code ? (plan.origin.code + ' → ' + (plan.dest.code || '?')) : 'port to port')} (${esc(plan.transit_source)})` : marked ? `Dates after the last marked stage re-plan from it · ${plan.transit_days} days ${esc(plan.origin && plan.origin.code ? (plan.origin.code + ' → ' + (plan.dest.code || '?')) : 'port to port')}` : ''}</div>${verdict(plan, opts)}`;
  }

  // ── the containers, drawn ──
  function boxes(u) {
    styles(); if (!u) return '';
    if (u.mode === 'Air') return `<div class="bkc-sum">Air: <b>${nf(u.actual_kg)} kg</b> actual · <b>${nf(u.volumetric_kg)} kg</b> volumetric (cbm × 167) → chargeable <b>${nf(u.chargeable_kg)} kg</b> on ${u.basis}.</div>`;
    if (u.mode === 'LCL') return `<div class="bkc-sum">Shared container: <b>${(u.cbm || 0).toFixed(2)} cbm</b> · <b>${nf(u.kg)} kg</b> → chargeable <b>${(u.chargeable_cbm || 0).toFixed(2)} cbm</b> on ${u.basis} (1 t = 1 cbm).</div>`;
    const box = (b, i) => { const W = b.size_ft.startsWith('20') ? 84 : b.size_ft.startsWith('45') ? 150 : 136, H = b.size_ft.includes('HQ') ? 58 : 52, dpt = 14; const fillH = Math.round(H * Math.min(1, b.fill_pct / 100)); const col = b.fill_pct > 100 ? C.red : b.fill_pct >= 85 ? C.lime : b.fill_pct >= 50 ? C.amber : '#D1D1D6';
      return `<div class="bkc-box"><svg width="${W + dpt + 4}" height="${H + dpt + 4}" viewBox="0 0 ${W + dpt + 4} ${H + dpt + 4}">
        <polygon points="${dpt + 2},2 ${W + dpt + 2},2 ${W + 2},${dpt + 2} 2,${dpt + 2}" fill="#E8E8E6" stroke="#C7C7CC" stroke-width="1"/>
        <polygon points="${W + dpt + 2},2 ${W + dpt + 2},${H + 2} ${W + 2},${H + dpt + 2} ${W + 2},${dpt + 2}" fill="#D9D9D6" stroke="#C7C7CC" stroke-width="1"/>
        <rect x="2" y="${dpt + 2}" width="${W}" height="${H}" fill="#F5F5F7" stroke="#C7C7CC" stroke-width="1"/>
        <rect class="bkc-fill" x="3" y="${dpt + 2 + (H - fillH)}" width="${W - 2}" height="${fillH}" fill="${col}" opacity=".85" style="animation-delay:${i * 120}ms"/>
        ${[1, 2, 3].map(k => `<line x1="${2 + W * k / 4}" x2="${2 + W * k / 4}" y1="${dpt + 2}" y2="${dpt + 2 + H}" stroke="rgba(0,0,0,.06)"/>`).join('')}
        <text x="${2 + W / 2}" y="${dpt + 2 + H / 2 + 4}" text-anchor="middle" font-size="12" font-weight="700" fill="${C.ink}" font-family="Inter, sans-serif">${b.fill_pct}%</text></svg>
        <b>${esc(b.size_ft)}′</b>${b.cbm} / ${b.cap.cbm} cbm · ${nf(b.kg)} kg${b.kg_pct > 100 ? ` <span style="color:${C.red};font-weight:600">overweight</span>` : ''}</div>`; };
    return `<div class="bkc-boxes">${(u.boxes || []).map(box).join('')}</div><div class="bkc-sum"><b>${(u.cbm || 0).toFixed(1)} cbm</b> of ${u.capacity_cbm} · <b>${nf(u.kg)} kg</b> of ${nf(u.capacity_kg)} · ${u.fill_pct == null ? '' : `<b>${u.fill_pct}%</b> full`}${u.over_cbm ? ` · <span class="warn">over by ${u.over_cbm} cbm</span>` : ''}${u.over_kg ? ` · <span class="warn">over by ${nf(u.over_kg)} kg</span>` : ''}${u.suggestion ? ` · <span class="tip">${esc(u.suggestion)}</span>` : ''}</div>`;
  }

  // ── every booked journey on one map (Command & Control) ──
  // journeys = [{ id, ref, state, mode, pickups:[{name,ll,done}], delivery:{name,ll}, origin:{code,name,ll}, dest:{code,name,ll},
  //               progress:{leg,frac,day,of}, last_event:{label,at} }]; opts = { focus:id, onFocus(id), height }
  // state → colour: not_accepted grey dashed · booked white outline · on_time lime · at_risk amber · late red (static).
  const STATE_COL = { not_accepted: '#8E8E93', booked: '#F5F5F7', on_time: C.lime, at_risk: C.amber, late: C.red };
  async function drawMany(host, journeys, opts) {
    styles(); opts = opts || {}; host.classList.add('bkc'); host.style.height = (opts.height || 460) + 'px';
    if (!host.querySelector('canvas')) host.innerHTML = `<div class="loading">Drawing the journeys…</div>`;
    try { await libs(); } catch (e) { host.innerHTML = `<div class="loading">Map unavailable.</div>`; return { destroy() {} }; }
    if (!host.isConnected) return { destroy() {} };
    const w = host.clientWidth, h = host.clientHeight; if (!w || !h) return { destroy() {} };
    const pts = []; const push = (ll) => { if (ll && Number.isFinite(ll[0]) && Number.isFinite(ll[1])) pts.push(ll); };
    for (const j of journeys) { (j.pickups || []).forEach(p => push(p.ll)); push(j.origin && j.origin.ll); push(j.dest && j.dest.ll); push(j.delivery && j.delivery.ll);
      // the sea/air route itself bulges beyond its end points (great circle) — fit to the whole curve so nothing is cut off
      const o = j.origin && j.origin.ll, d = j.dest && j.dest.ll; if (o && d) (j.mode === 'Air' ? airRoute(o, d) : seaRoute(o, d)).forEach(push); }
    const fit = pts.length >= 2 ? pts : [[96, 31], [158, -41]];
    let rot = 0; const lons = fit.map(p => p[0]); if (Math.max(...lons) - Math.min(...lons) > 180) { const sh = lons.map(l => l < 0 ? l + 360 : l); rot = -(sh.reduce((a, b) => a + b, 0) / sh.length); }
    const proj = d3.geoMercator().rotate([rot, 0]).fitExtent([[70, 84], [w - 70, h - 64]], { type: 'MultiPoint', coordinates: fit });
    const dpr = window.devicePixelRatio || 1; const cv = document.createElement('canvas'); cv.width = w * dpr; cv.height = h * dpr; cv.style.cssText = `width:${w}px;height:${h}px`;
    const ctx = cv.getContext('2d'); ctx.scale(dpr, dpr); ctx.fillStyle = C.sea; ctx.fillRect(0, 0, w, h);
    const gp = d3.geoPath(proj, ctx); ctx.beginPath(); gp(_land); ctx.fillStyle = C.land; ctx.fill(); ctx.strokeStyle = C.landLine; ctx.lineWidth = 1; ctx.stroke();
    ctx.beginPath(); gp(d3.geoGraticule().step([10, 10])()); ctx.strokeStyle = 'rgba(255,255,255,.035)'; ctx.lineWidth = .5; ctx.stroke();
    const NS = 'http://www.w3.org/2000/svg'; const svg = document.createElementNS(NS, 'svg'); svg.setAttribute('width', w); svg.setAttribute('height', h);
    const el = (tag, attrs, parent) => { const n = document.createElementNS(NS, tag); for (const [k, v] of Object.entries(attrs || {})) if (v != null) n.setAttribute(k, v); (parent || svg).appendChild(n); return n; };
    const P = (ll) => proj(ll); const pathD = (ll) => 'M' + ll.map(q => { const p = P(q); return p[0].toFixed(1) + ',' + p[1].toFixed(1); }).join(' L');
    const focus = opts.focus || null; const ordered = journeys.slice().sort((a, b) => (a.id === focus) - (b.id === focus));   // focused drawn last, on top
    const placed = []; const row = (x, y, hgt) => { let yy = y; for (let g = 0; g < 12; g++) { const hit = placed.find(b => Math.abs(b.x - x) < 170 && yy < b.y + b.h && yy + hgt > b.y); if (!hit) break; yy = hit.y + hit.h + 2; } placed.push({ x, y: yy, h: hgt }); return yy; };
    const seenPort = new Set(), seenDc = new Set();
    for (const j of ordered) {
      const on = !focus || j.id === focus; const col = STATE_COL[j.state] || '#fff'; const air = j.mode === 'Air'; const dim = 1;   /* every journey fully lit — a command board, not a picker; focus only draws on top and thicker */
      const g = el('g', { class: 'journey', 'data-id': j.id || '', style: 'cursor:pointer' }); const o = j.origin && j.origin.ll, d = j.dest && j.dest.ll;
      const legs = []; for (const p of (j.pickups || [])) if (p.ll && o) legs.push({ kind: 'road', ll: [p.ll, o] }); if (o && d) legs.push({ kind: air ? 'air' : 'sea', ll: air ? airRoute(o, d) : seaRoute(o, d) }); if (d && j.delivery && j.delivery.ll) legs.push({ kind: 'road', ll: [d, j.delivery.ll] });
      let seaPath = null; const pr0 = j.progress || { leg: 'before', frac: 0 }; const moving = j.state !== 'not_accepted' && pr0.leg !== 'done';   // a booked journey animates its future legs too, like the booking page
      // which leg the goods are on today: before the port = the road in; depart = the sea/air leg; after arrival = the road out
      const activeKind = pr0.leg === 'depart' ? 'main' : ['arrive', 'cleared'].includes(pr0.leg) ? 'out' : 'in';
      legs.forEach((leg, li) => { const dd = pathD(leg.ll); el('path', { d: dd, fill: 'none', stroke: 'rgba(0,0,0,.35)', 'stroke-width': leg.kind === 'road' ? 4 : 7, 'stroke-linecap': 'round' }, g);
        const kind = leg.kind === 'road' ? (li === legs.length - 1 && legs.length > 1 ? 'out' : 'in') : 'main'; const active = moving && kind === activeKind;
        const done = moving && ((activeKind === 'main' && kind === 'in') || (activeKind === 'out' && kind !== 'out'));
        const base = el('path', { d: dd, fill: 'none', stroke: col, opacity: dim, 'stroke-width': leg.kind === 'road' ? 1.3 : (on ? 2.4 : 1.6), 'stroke-linecap': 'round', 'stroke-linejoin': 'round', 'stroke-dasharray': j.state === 'not_accepted' ? '3 6' : done ? null : j.state === 'booked' ? '6 6' : (leg.kind === 'road' ? '3 5' : air ? '5 7' : '8 8'), class: done || !moving ? '' : 'flow' }, g); if (leg.kind !== 'road') seaPath = base;
        // the beat: dots travelling the leg, as on the booking page — every moving journey beats; the focused one is brighter and larger, the rest softer so the map stays readable
        if (moving && !done && j.state !== 'late') { /* late never moves: red is the one colour that stays still */ const len = base.getTotalLength ? base.getTotalLength() : 300; const dur = Math.max(2.2, Math.min(9, len / (active ? 70 : 40)));
          for (const k of [0, 1]) { const dot = el('circle', { r: (active ? 4 : 3) * (on ? 1 : .85), fill: active ? col : '#fff', opacity: (k ? .55 : .95) * (on ? 1 : .8) }, g); el('animateMotion', { dur: dur + 's', repeatCount: 'indefinite', begin: (k * dur / 2) + 's', path: dd }, dot); } }
      });
      // where the goods are: on the sea leg at progress.frac, else at the port or the pickup
      const pr = j.progress || { leg: 'before', frac: 0 }; let at = null;
      if (seaPath && pr.leg === 'depart') { const L = seaPath.getTotalLength ? seaPath.getTotalLength() : 0; const q = L ? seaPath.getPointAtLength(L * Math.max(0, Math.min(1, pr.frac))) : null; if (q) at = [q.x, q.y]; }
      else if (['gate', 'arrive', 'cleared'].includes(pr.leg)) { const port = pr.leg === 'gate' ? o : d; if (port) at = P(port); }
      if (at && on && j.state !== 'not_accepted' && j.state !== 'booked') { const mg = el('g', { transform: `translate(${at[0].toFixed(1)},${at[1].toFixed(1)})` }, g); el('circle', { r: 10, fill: C.ink, stroke: col, 'stroke-width': 2 }, mg); if (j.state !== 'late') { el('circle', { class: 'ring', r: 10, fill: 'none', stroke: col, 'stroke-width': 1.5 }, mg); }
        const ic = el('g', { transform: 'translate(-6.5,-6.5) scale(.54)', fill: 'none', stroke: '#fff', 'stroke-width': 2, 'stroke-linecap': 'round', 'stroke-linejoin': 'round' }, mg); el('path', { d: pr.leg === 'depart' ? (air ? 'M3 14l8-2 4-8h2l-2 8 6 2v2l-6-1-2 5h-2l1-5-8 1z' : 'M3 17l2 3h14l2-3M4 17l1-5h14l1 5M7 12V8h10v4M12 8V5h3') : 'M1 7h12v9H1zM13 10h5l3 3v3h-8z' }, ic);
        if (j.id === focus && pr.leg === 'depart') { const t = el('text', { x: 0, y: 24, fill: col, 'font-size': 10, 'font-weight': 600, 'text-anchor': 'middle', 'font-family': 'Inter, sans-serif' }, mg); t.textContent = `day ${pr.day} of ${pr.of}`; } }
      // pickups
      for (const p of (j.pickups || [])) { if (!p.ll) continue; const q = P(p.ll); const pg = el('g', { transform: `translate(${q[0].toFixed(1)},${q[1].toFixed(1)})`, opacity: dim }, g);
        if (j.state === 'booked') el('circle', { r: 5, fill: C.ink, stroke: '#F5F5F7', 'stroke-width': 1.5 }, pg); else el('circle', { r: 5, fill: col, stroke: C.ink, 'stroke-width': 1.5 }, pg);
        if (on) { const right = q[0] < w * .6; const ly = row(q[0] + (right ? 10 : -10), q[1] - 12, 24) - q[1]; const t = el('text', { x: right ? 10 : -10, y: ly + 9, fill: '#fff', 'font-size': 11, 'font-weight': 600, 'text-anchor': right ? 'start' : 'end', 'font-family': 'Inter, sans-serif' }, pg); t.textContent = (j.ref ? j.ref + ' · ' : '') + (p.name || 'Pickup');
          const sub = el('text', { x: right ? 10 : -10, y: ly + 21, fill: col === '#F5F5F7' ? C.label : col, 'font-size': 9.5, 'text-anchor': right ? 'start' : 'end', 'font-family': 'Inter, sans-serif' }, pg); sub.textContent = j.caption || ''; } }
      // ports (once each) and the DC (once)
      for (const port of [j.origin, j.dest]) { if (!port || !port.ll) continue; const key = port.code || port.name; if (seenPort.has(key)) continue; seenPort.add(key); const q = P(port.ll); el('circle', { cx: q[0], cy: q[1], r: 3.5, fill: '#fff', opacity: .9 }); const right = q[0] < w * .6; const ly = row(q[0] + (right ? 9 : -9), q[1] - 5, 12); const t = el('text', { x: q[0] + (right ? 9 : -9), y: ly + 9, fill: C.label, 'font-size': 10, 'text-anchor': right ? 'start' : 'end', 'font-family': 'Inter, sans-serif' }); t.textContent = port.code || port.name; }
      if (j.delivery && j.delivery.ll) { const key = j.delivery.ll.join(','); if (!seenDc.has(key)) { seenDc.add(key); const q = P(j.delivery.ll); const dg = el('g', { transform: `translate(${q[0].toFixed(1)},${q[1].toFixed(1)})` }); el('circle', { r: 6.5, fill: C.wine, stroke: '#fff', 'stroke-width': 1.5 }, dg); const right = q[0] < w * .6; const ly = row(q[0] + (right ? 11 : -11), q[1] - 6, 14) - q[1]; const t = el('text', { x: right ? 11 : -11, y: ly + 10, fill: '#fff', 'font-size': 11, 'font-weight': 600, 'text-anchor': right ? 'start' : 'end', 'font-family': 'Inter, sans-serif' }, dg); t.textContent = j.delivery.name || 'Delivery'; } }
      if (typeof opts.onFocus === 'function') g.addEventListener('click', () => opts.onFocus(j.id));
    }
    host.innerHTML = ''; host.appendChild(cv); host.appendChild(svg);
    const lg = document.createElement('div'); lg.className = 'legend'; lg.innerHTML = `<span><i style="background:${STATE_COL.not_accepted}"></i>not accepted</span><span><i style="background:${C.ink};border:1.5px solid #F5F5F7;box-sizing:border-box"></i>booked</span><span><i style="background:${C.lime}"></i>on time</span><span><i style="background:${C.amber}"></i>at risk · awaiting</span><span><i style="background:${C.red}"></i>late</span>`; host.appendChild(lg);
    if (!opts.noNote) { const note = document.createElement('div'); note.className = 'note'; note.textContent = 'Click a journey to focus it. Positions are approximate; dates estimated from the lane until a container is booked.'; host.appendChild(note); }
    return { destroy() { host.innerHTML = ''; } };
  }

  // ── product-category blocks: one palette and one sizing rule for the dashboard and the Products page ──
  // column widths by units booked, but no block wider than 45% of the row nor narrower than 12%
  function catCols(cats) { const n = cats.length; if (!n) return []; const total = cats.reduce((a, c) => a + (c.units || 0), 0) || 1; let w = cats.map(c => (c.units || 0) / total * 100); const MAX = n > 1 ? 45 : 100, MIN = Math.min(12, 100 / n);
    for (let k = 0; k < 6; k++) { let over = 0, under = 0, free = 0; w = w.map(x => { if (x > MAX) { over += x - MAX; return MAX; } if (x < MIN) { under += MIN - x; return MIN; } free += x; return x; }); const delta = over - under; if (!delta || !free) break; w = w.map(x => (x > MIN && x < MAX) ? x + delta * (x / free) : x); }
    return w.map(x => Math.round(x * 10) / 10); }
  // fills left to right: late · at risk · on time · booked (hatched) · not accepted (white)
  const CAT_ORDER = ['late', 'at_risk', 'on_time', 'booked', 'not_accepted']; const CAT_FILL = { late: C.red, at_risk: C.amber, on_time: C.lime, booked: 'repeating-linear-gradient(135deg,#E3E3E6 0 6px,#EBEBED 6px 12px)', not_accepted: 'transparent' };
  function catFills(c, tag) { let x = 0; const t = tag || 'div'; return CAT_ORDER.map(s => { const u = (c.by_state || {})[s] || 0; if (!u) return ''; const w = u / (c.units || 1) * 100; const h = `<${t} class="fill" style="left:${x}%;width:${w}%;background:${CAT_FILL[s]}${s === 'late' ? ';opacity:.85' : ''}"></${t}>`; x += w; return h; }).join(''); }
  const catEdge = (worst) => `box-shadow:${worst === 'late' ? `inset 0 0 0 0.5px rgba(226,75,74,.5), inset 0 3px 0 ${C.red}` : worst === 'at_risk' ? `inset 0 0 0 0.5px rgba(245,189,37,.6), inset 0 3px 0 ${C.amber}` : 'none'};${worst === 'not_accepted' ? 'background:#fff;border:1px dashed #C7C7CC' : ''}`;
  const catLegend = `<span><i style="background:${C.lime}"></i>on time</span><span><i style="background:${C.amber}"></i>at risk · awaiting</span><span><i style="background:${C.red}"></i>late</span><span><i style="background:repeating-linear-gradient(135deg,#E3E3E6 0 2px,#EBEBED 2px 4px)"></i>booked, not moving</span><span><i style="border:1px dashed #9A9AA2"></i>not accepted</span>`;
  window.BookingCanvas = { draw, drawMany, strip, verdict, boxes, seaRoute, airRoute, styles, STATE_COL, catCols, catFills, catEdge, catLegend, CAT_ORDER };
})();
