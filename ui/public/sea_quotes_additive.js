/* ── VelOzity Pinpoint — Freight quotes · Sea v1 ──
   The client chooses the sailing; the plan, the containers and the invoice follow it. Drop 1 is the
   VelOzity view: what the client will see (sailings on a shared date axis, the carrier's last ten
   arrivals, transit both ways, 20' / 40' HQ prices, Plan A / B) plus what they never see (cost,
   margin, the partner's status, the markup override). Everything is read from /sea/*; nothing here
   is computed from cost. Behind the client rule `sea_quotes` (0 off · 1 internal · 2 on): the nav
   item shows only when /sea/status says so for the selected client.

   Also: a "Sea carriers" card on Finance → Rates — the five-carrier panel and the monthly rates
   (the partner fills these through their link; the desk can enter or correct them here).

   Additive: hosts itself inside the Air Quotes modal (Sea tab) and Quote Review (Sea tab); #freight-quotes opens the modal on Sea. */
(function () {
  if (window.__seaLoaded) return; window.__seaLoaded = true;
  const el = id => document.getElementById(id);
  const esc = s => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const nf = n => n == null ? '—' : Number(n).toLocaleString('en-US', { maximumFractionDigits: 0 });
  const apiBase = () => (document.querySelector('meta[name="api-base"]')?.content || window.apiBase || '').replace(/\/+$/, '');
  async function tok() { if (window.Clerk?.session) { try { return await window.Clerk.session.getToken(); } catch (e) {} } return null; }
  async function req(path, opts) {
    const t = await tok(), o = opts || {}; const headers = { 'Content-Type': 'application/json', ...(o.headers || {}) };
    if (t) headers.Authorization = 'Bearer ' + t; if (window.pinpointClient) headers['x-pinpoint-client'] = window.pinpointClient;
    const r = await fetch(apiBase() + path, { ...o, headers }); const txt = await r.text(); let d = null; try { d = txt ? JSON.parse(txt) : null; } catch (e) { d = txt; }
    if (!r.ok) { const e = new Error((d && (d.message || d.error)) || ('HTTP ' + r.status)); e.status = r.status; throw e; } return d;
  }
  const C = { ink: '#1C1C1E', mute: '#6E6E73', faint: '#AEAEB2', line: 'rgba(0,0,0,.08)', rose: '#990033', lime: '#C7EA46', amber: '#F5BD25', stone: '#B5AEA4', ground: '#F5F5F7' };
  const D = (ymd) => ymd ? new Date(ymd + 'T00:00:00Z') : null;
  const fmt = (ymd, wd) => { const d = D(ymd); if (!d || isNaN(d)) return '—'; return d.toLocaleDateString('en-AU', wd ? { weekday: 'short', day: 'numeric', month: 'short', timeZone: 'UTC' } : { day: 'numeric', month: 'short', timeZone: 'UTC' }).replace(',', ''); };
  const addDays = (ymd, n) => { const d = D(ymd); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
  const dayDiff = (a, b) => Math.round((D(b) - D(a)) / 86400000);
  const isAdmin = () => /admin/.test(String(window._pnRoleKey || document.body.getAttribute('data-pn-role') || ''));

  let _status = null, _data = null, _open = false, _client = null; const INT = () => !!(_data && _data.config && 'markup_pct' in _data.config);
  function styles() {
    if (el('sea-css')) return; const s = document.createElement('style'); s.id = 'sea-css'; s.textContent = `
      .sea-root{padding:0 0 40px;font-family:inherit;color:${C.ink}}
      .sea-wrap{display:flex;flex-direction:column;gap:16px}
      .sea-head{display:flex;justify-content:space-between;align-items:flex-end;gap:16px;flex-wrap:wrap}
      .sea-crumb{font-size:10.5px;font-weight:600;letter-spacing:.12em;text-transform:uppercase;color:${C.mute}}
      .sea-h1{margin:2px 0;font-size:24px;font-weight:700;letter-spacing:-.02em}
      .sea-sub{font-size:12.5px;color:${C.mute}}
      .sea-tabs{display:flex;gap:4px;background:#fff;border:.5px solid ${C.line};border-radius:11px;padding:3px}
      .sea-tab{padding:8px 16px;border-radius:8px;font-size:13px;font-weight:600;cursor:pointer;border:none;background:transparent;color:${C.ink};font-family:inherit}
      .sea-tab.on{background:${C.ink};color:#fff}
      .sea-tab .b{background:${C.rose};color:#fff;font-size:10px;padding:1px 6px;border-radius:999px;margin-left:5px}
      .sea-tiles{display:grid;grid-template-columns:repeat(4,1fr);gap:12px}
      .sea-tile{background:#fff;border:.5px solid ${C.line};border-radius:12px;padding:9px 14px;display:flex;align-items:baseline;gap:8px;flex-wrap:wrap}
      .sea-tile .k{font-size:10px;font-weight:600;letter-spacing:.1em;text-transform:uppercase;color:${C.mute};flex-basis:100%}
      .sea-tile .v{font-size:16px;font-weight:700}.sea-tile .n{font-size:11px;color:${C.mute}}
      .sea-card{background:#fff;border:1.5px solid ${C.ink};border-radius:16px;padding:18px 20px;display:flex;flex-direction:column;gap:14px}
      .sea-card.soft{border:.5px solid ${C.line}}
      .sea-k{font-size:10px;font-weight:600;letter-spacing:.12em;text-transform:uppercase;color:${C.rose}}
      .sea-title{font-size:19px;font-weight:700;margin-top:2px;letter-spacing:-.01em}
      .sea-chip{background:${C.amber};font-size:11.5px;font-weight:700;padding:4px 11px;border-radius:999px;white-space:nowrap}
      .sea-strip{display:flex;gap:20px;align-items:center;padding:9px 12px;background:${C.ground};border-radius:10px;font-size:12.5px;flex-wrap:wrap}
      .sea-strip .k{font-size:10px;font-weight:600;letter-spacing:.1em;text-transform:uppercase;color:${C.mute}}
      .sea-strip input{width:44px;padding:5px 0;border:.5px solid #d6d2c4;border-radius:7px;background:#fff;text-align:center;font-weight:600;margin-left:5px;font-family:inherit;font-size:12.5px}
      .sea-tog{display:inline-flex;align-items:center;gap:7px;cursor:pointer}
      .sea-tog .t{width:28px;height:16px;border-radius:999px;background:#D2D2D7;position:relative;display:inline-block}.sea-tog .t::after{content:'';position:absolute;top:2px;left:2px;width:12px;height:12px;border-radius:50%;background:#fff;transition:left .15s}
      .sea-tog.on .t{background:${C.rose}}.sea-tog.on .t::after{left:14px}
      .sea-info{display:grid;grid-template-columns:repeat(3,1fr);gap:10px}
      .sea-info>div{background:${C.ground};border-radius:10px;padding:9px 12px}.sea-info .k{font-size:10px;font-weight:600;letter-spacing:.1em;text-transform:uppercase;color:${C.mute}}.sea-info .v{font-size:13px;font-weight:600;margin-top:2px}.sea-info .n{font-size:11px;color:${C.mute}}
      .sea-body{display:grid;grid-template-columns:1fr 280px;gap:18px;align-items:stretch}
      .sea-left{display:flex;flex-direction:column;gap:12px;min-width:0}
      .sea-cols{display:grid;grid-template-columns:160px 1fr 92px 64px 72px 80px 80px;gap:14px;align-items:center}
      .sea-hd{padding:0 14px;font-size:10px;font-weight:600;letter-spacing:.1em;text-transform:uppercase;color:${C.mute}}
      .sea-row{padding:12px 14px;border-radius:12px}.sea-row.pick{background:${C.ground}}.sea-row.off{opacity:.45}
      .sea-row .nm{font-size:14px;font-weight:700}.sea-row .nm span{font-weight:400;color:${C.mute}}
      .sea-dots{display:flex;gap:3px;margin:5px 0 3px}.sea-dots i{width:7px;height:7px;border-radius:50%;display:inline-block}
      .sea-perf{font-size:11px}.sea-note{font-size:11px;color:${C.mute}}
      .sea-bar{position:relative;height:44px}.sea-bar .g{position:absolute;top:0;bottom:0;border-left:1px dashed #e5e5ea}.sea-bar .g.h{border-left:2px solid ${C.amber}}
      .sea-bar .tr{position:absolute;top:18px;height:8px;border-radius:4px;background:#e5e5ea}.sea-bar .sea{position:absolute;top:18px;height:8px;border-radius:4px;background:${C.stone}}
      .sea-bar .fc{position:absolute;width:10px;height:10px;top:17px;border-radius:50%;background:${C.ink};transform:translateX(-5px)}
      .sea-bar .l{position:absolute;font-size:11px;color:${C.mute};transform:translateX(-50%);white-space:nowrap}.sea-bar .l.b{font-weight:600;color:${C.ink}}
      .sea-r{text-align:right;font-size:13.5px}.sea-r small{display:block;font-size:11px;color:${C.rose}}.sea-r.w{font-size:14px;font-weight:700}.sea-r.w small{font-weight:400}
      .sea-ab{display:flex;gap:5px;justify-content:flex-end}.sea-ab button{width:32px;height:32px;border-radius:9px;border:.5px solid #d6d2c4;background:#fff;font-weight:700;font-size:12.5px;cursor:pointer;font-family:inherit;color:${C.ink}}
      .sea-ab button.on{background:${C.rose};color:#fff;border-color:${C.rose}}.sea-ab button:disabled{cursor:default;opacity:.5}
      .sea-leg{display:flex;align-items:center;gap:9px;font-size:11.5px;color:${C.mute};padding:0 14px;flex-wrap:wrap}
      .sea-rail{background:${C.ground};border-radius:14px;padding:16px;display:flex;flex-direction:column;gap:11px}
      .sea-rail .h{display:flex;align-items:center;gap:8px;font-size:11.5px;font-weight:700;letter-spacing:.08em;text-transform:uppercase}
      .sea-rail .k{font-size:10.5px;font-weight:600;letter-spacing:.08em;text-transform:uppercase;color:${C.mute}}.sea-rail p{margin:0;font-size:13px;line-height:1.5}
      .sea-rail .ask{margin-top:auto;background:#fff;border:.5px solid ${C.line};border-radius:10px;padding:9px 11px;font-size:12.5px;color:${C.mute}}
      .sea-foot{display:flex;justify-content:space-between;align-items:center;border-top:.5px solid ${C.line};padding-top:14px;gap:12px;flex-wrap:wrap;font-size:13px}
      .sea-btn{border:none;border-radius:10px;padding:10px 18px;font-size:13px;font-weight:700;cursor:pointer;font-family:inherit;background:${C.ink};color:#fff}.sea-btn.rose{background:${C.rose}}.sea-btn.ghost{background:#fff;color:${C.ink};border:.5px solid #d6d2c4;font-weight:600}.sea-btn:disabled{opacity:.5;cursor:default}
      .sea-hist{display:grid;grid-template-columns:64px 1fr 1fr 1.1fr 110px 1.3fr;gap:12px;padding:9px 0;border-top:.5px solid #f0f0f2;font-size:13px;align-items:center}
      .sea-hist.hd{border:none;font-size:10px;font-weight:600;letter-spacing:.1em;text-transform:uppercase;color:${C.mute};padding:8px 0 4px}
      @keyframes seaSonar{0%{r:5;stroke-opacity:.85;stroke-width:2}100%{r:26;stroke-opacity:0;stroke-width:.5}}@keyframes seaOrb{0%,100%{opacity:1;r:4}50%{opacity:.55;r:3}}
      .sea-ring{fill:none;stroke:${C.rose};stroke-width:1.2;animation:seaSonar 3s ease-out infinite}.sea-orb{fill:${C.rose};animation:seaOrb 2.4s ease-in-out infinite}
      .sea-root.sea-narrow .sea-body{grid-template-columns:1fr}
      .sea-root.sea-narrow .sea-cols{grid-template-columns:140px 1fr 76px 54px 60px 70px 66px;gap:10px}
      .sea-root.sea-narrow .sea-tiles{grid-template-columns:repeat(2,1fr)}
      .sea-root.sea-narrow .sea-info{grid-template-columns:1fr 1fr}
      .sea-root.sea-narrow .sea-hd .l.t{display:none}
      .sea-empty{background:#fff;border:.5px solid ${C.line};border-radius:14px;padding:28px;text-align:center;color:${C.mute};font-size:13px}
      /* Finance → Rates card */
      .sea-fin table{width:100%;border-collapse:collapse}.sea-fin th{text-align:left;padding:6px 8px;border-bottom:.5px solid ${C.line};font-size:9px;text-transform:uppercase;letter-spacing:.05em;color:${C.faint}}
      .sea-fin td{padding:6px 8px;border-bottom:.5px solid rgba(0,0,0,.05);font-size:12px}.sea-fin input{border:.5px solid ${C.line};border-radius:7px;padding:5px 7px;font-size:12px;font-family:inherit;width:100%}
    `; document.head.appendChild(s);
  }

  // ── page ──
  let _host = null;
  function section() {
    let s = el('sea-root'); if (!s) { s = document.createElement('div'); s.id = 'sea-root'; s.className = 'sea-root'; try { new ResizeObserver(() => { const w = s.getBoundingClientRect().width; if (w) s.classList.toggle('sea-narrow', w < 1180); }).observe(s); } catch (_) {} }
    return s;
  }
  // Host the sea page inside any container (the Air Quotes modal's Sea tab, Quote Review's Sea tab).
  function mountInto(host, opts) { if (!host) return; const s = section(); if (s.parentNode !== host) host.appendChild(s); _host = host; _open = true; open(!!(opts && opts.force)).catch(e => console.error('[sea] open failed', e)); }
  function wrapRouter() {
    if (window.__seaRouted) return; window.__seaRouted = true; const orig = window.show;
    window.show = function (hash) {
      let h = String(hash || location.hash || '').trim(); if (h.startsWith('#/')) h = '#' + h.slice(2);
      if (h === '#freight-quotes') { // the old page link (Go cards, mails): the Air Quotes modal on Sea, on the Week Hub
        const go = () => { if (window._aq && window._aq.open) window._aq.open('sea'); else setTimeout(go, 400); };
        if (typeof orig === 'function') orig.call(this, '#week-hub'); setTimeout(go, 300); return;
      }
      if (typeof orig === 'function') return orig.apply(this, arguments);
    };
  }
  async function open(force) {
    styles(); const s = section();
    if (!_data || force) { if (!_data) s.innerHTML = `<div class="sea-empty">Loading sailings…</div>`; try { _data = await req('/sea/decisions?limit=16'); } catch (e) { s.innerHTML = `<div class="sea-empty">${esc(e.status === 404 ? 'Sea quotes are not on for ' + (window.pinpointClient || 'this client') + ' yet.' : e.message)}</div>`; return; } }
    paint();
  }
  const S = { pickA: null, pickB: null, hover: null };
  function paint() {
    const s = section(); const d = _data; if (!d) return;
    const live = d.decisions.filter(x => x.state !== 'approved'); const cur = live.length ? live[live.length - 1] : null; const hist = d.decisions.filter(x => x.state === 'approved');
    const st = d.stats || {}; const client = d.client;
    s.innerHTML = `<div class="sea-wrap">
      <div class="sea-head"><div><div class="sea-sub">${INT() ? `What ${esc(client)} sees, plus cost, margin and where the partner is. Rose never reaches the client.` : `Every Monday Pinpoint opens the week ${esc((d.config && d.config.horizon_weeks) || 4)} weeks out. Pick a sailing; the plan, the containers and the invoice follow it.`}</div></div>${live.length ? `<span class="sea-chip">${live.length} to decide</span>` : ''}</div>
      <div class="sea-tiles">
        <div class="sea-tile"><div class="k">Per 40' HQ</div><div class="v">${st.per_40 != null ? 'USD ' + nf(st.per_40) : '—'}</div><div class="n">approved · last 12</div></div>
        <div class="sea-tile"><div class="k">Per 20'</div><div class="v">${st.per_20 != null ? 'USD ' + nf(st.per_20) : '—'}</div><div class="n">approved · last 12</div></div>
        <div class="sea-tile"><div class="k">Transit · port to port</div><div class="v">${st.transit != null ? st.transit + ' days' : '—'}</div><div class="n">approved sailings</div></div>
        <div class="sea-tile"><div class="k">Decided in time</div><div class="v">${st.decided_n ? st.decided_in_time + ' of ' + st.decided_n : '—'}</div><div class="n">${INT() ? 'approved by the client, not auto' : 'weeks you chose before Friday'}</div></div></div>
      <div id="sea-cur"></div>
      <div class="sea-card soft" id="sea-hist"></div></div>`;
    paintCurrent(cur, live); paintHist(hist);
  }
  function paintCurrent(cur, live) {
    const host = el('sea-cur'); if (!cur) { host.innerHTML = `<div class="sea-empty">No week open. The next is opened on Monday for ${esc(_data.config && _data.config.horizon_weeks || 4)} weeks out${INT() && isAdmin() ? ', or <a href="#" id="sea-open-now" style="color:#990033;font-weight:600">open the next week now</a>' : ''}.</div>`; const a = el('sea-open-now'); if (a) a.onclick = async (e) => { e.preventDefault(); try { await req('/sea/run', { method: 'POST', body: JSON.stringify({ client: _data.client }) }); await open(true); } catch (x) { alert(x.message); } }; return; }
    const d = cur; const admin = INT() ? isAdmin() : false; const canAct = INT() ? admin : true; const rows = d.sailings; const bookable = rows.filter(r => r.bookable); const P = d.pulse || {};
    if (!S.pickA && d.state !== 'approved') { S.pickA = P.plan_a || null; S.pickB = P.plan_b || null; } if (d.state === 'approved') { S.pickA = d.plan_a; S.pickB = d.plan_b; }
    // axis: anchor → max at_fc (+2), weekly ticks
    const dates = rows.flatMap(r => [r.cutoff, r.etd, r.eta, r.at_fc]).filter(Boolean); const D0 = d.anchor_date; const Dn = dates.length ? addDays(dates.sort().pop(), 2) : addDays(D0, 35); const span = Math.max(14, dayDiff(D0, Dn));
    const px = (ymd) => Math.max(0, Math.min(100, dayDiff(D0, ymd) / span * 100));
    const ticks = []; for (let i = 0; i <= span; i += 7) ticks.push(i);
    const axis = ticks.map(i => `<div class="l${i === 0 ? ' b' : ' t'}" style="left:${px(addDays(D0, i))}%;top:0;transform:translateX(${i === 0 ? '-4px' : '-50%'})">${i === 0 ? `<span style="display:inline-block;width:8px;height:8px;background:${C.amber};border-radius:2px;margin-right:5px;vertical-align:-1px"></span>${d.anchor_kind === 'week' ? 'Handover' : 'Goods ready'} ${esc(fmt(D0, true))}` : esc(fmt(addDays(D0, i)))}</div>`).join('');
    const grid = ticks.map(i => `<div class="g${i === 0 ? ' h' : ''}" style="left:${px(addDays(D0, i))}%"></div>`).join('');
    const dots = (p) => p && p.n ? `<div class="sea-dots">${p.dots.map(t => `<i style="background:${t === 'on_time' ? C.lime : t === 'late' ? C.amber : C.rose}"></i>`).join('')}</div><div class="sea-perf" style="color:${p.on_time >= Math.ceil(p.n * .8) ? C.ink : p.on_time >= Math.ceil(p.n * .5) ? '#8a6d00' : C.rose}">${p.on_time} of ${p.n} on time${p.avg_late != null && p.avg_late >= 1 ? ' · avg ' + p.avg_late + ' d late' : ''}${p.rolled ? ' · rolled ' + p.rolled : ''}</div>` : `<div class="sea-perf" style="color:${C.faint};margin-top:5px">no history on this lane</div>`;
    const row = (r) => { const picked = S.pickA === r.id; const off = !r.bookable; const sea = r.etd && r.eta;
      return `<div class="sea-cols sea-row${picked ? ' pick' : ''}${off ? ' off' : ''}" data-sail="${esc(r.id)}">
        <div><div class="nm">${esc(r.name)}${r.service ? ` <span>· ${esc(r.service)}</span>` : ''}</div>${dots(r.performance)}${r.reason && off ? `<div class="sea-note">${esc(r.reason)}</div>` : r.note ? `<div class="sea-note">${esc(r.note)}</div>` : ''}</div>
        <div class="sea-bar">${grid}${r.cutoff && r.at_fc ? `<div class="tr" style="left:${px(r.cutoff)}%;right:${100 - px(r.at_fc)}%"></div>` : ''}${sea ? `<div class="sea" style="left:${px(r.etd)}%;right:${100 - px(r.eta)}%"></div><div class="l" style="left:${px(r.etd)}%;top:0">${esc(fmt(r.etd))}</div><div class="l" style="left:${(px(r.etd) + px(r.eta)) / 2}%;top:0">${r.transit_days} d at sea</div>` : `<div class="l" style="left:4%;top:16px;transform:none;color:${C.faint}">${esc(r.reason || 'awaiting the partner')}</div>`}${r.at_fc ? `<div class="fc" style="left:${px(r.at_fc)}%"></div><div class="l b" style="left:${px(r.at_fc)}%;top:30px">FC ${esc(fmt(r.at_fc))}</div>` : ''}</div>
        <div class="sea-r" style="white-space:nowrap">${r.transit_days != null ? `<div style="font-weight:600">${r.transit_days} d <span style="font-weight:400;color:${C.mute};font-size:10.5px">port–port</span></div><div style="font-size:11px;color:${C.mute}">${r.door_to_door != null ? r.door_to_door + ' d door–door' : ''}</div>` : '—'}</div>
        <div class="sea-r">${nf(r.price_20)}${r.cost_20 != null ? `<small>${nf(r.cost_20)}</small>` : ''}</div>
        <div class="sea-r">${nf(r.price_40)}${r.cost_40 != null ? `<small>${nf(r.cost_40)}</small>` : ''}</div>
        <div class="sea-r w">${nf(r.total)}${r.margin != null ? `<small>margin ${nf(r.margin)}</small>` : ''}</div>
        <div class="sea-ab">${off ? `<span class="sea-note" style="text-align:right">not bookable</span>` : `<button data-a="${esc(r.id)}" class="${S.pickA === r.id ? 'on' : ''}" ${d.state === 'approved' ? 'disabled' : ''}>A</button><button data-b="${esc(r.id)}" class="${S.pickB === r.id ? 'on' : ''}" ${d.state === 'approved' ? 'disabled' : ''}>B</button>`}</div></div>`; };
    const A = rows.find(r => r.id === S.pickA), B = rows.find(r => r.id === S.pickB); const hov = rows.find(r => r.id === S.hover);
    const PA = rows.find(r => r.id === P.plan_a), PB = rows.find(r => r.id === P.plan_b);
    const railA = PA ? `<div><div class="k">Plan A · ${esc(PA.name)}</div><p>${esc(P.why_a || '')}</p></div>` : `<p style="color:${C.mute}">${esc(P.why_a || 'No bookable sailing yet.')}</p>`;
    const railB = PB && P.why_b ? `<div><div class="k">Plan B · ${esc(PB.name)}</div><p>${esc(P.why_b)}</p></div>` : '';
    const onTxt = hov && P.on && P.on[hov.carrier_id]; const railH = hov && hov.id !== P.plan_a && hov.id !== P.plan_b ? `<div style="border-top:.5px solid ${C.line};padding-top:10px"><div class="k">On ${esc(hov.name)}</div><p>${esc(onTxt || hov.reason || 'not bookable this week')}</p><div class="sea-note">follows the sailing you point at</div></div>` : '';
    const total = A ? A.total : null;
    el('sea-cur').innerHTML = `<div class="sea-card">
      <div style="display:flex;justify-content:space-between;align-items:flex-start;gap:14px;flex-wrap:wrap"><div><div class="sea-k">${d.state === 'approved' ? 'Approved' : d.costed ? (INT() ? 'Awaiting ' + esc(d.client) : 'To decide') : (INT() ? 'Awaiting the partner' : 'Being priced')}</div><div class="sea-title">${esc(d.label)} · ${d.anchor_kind === 'week' ? 'ex-factory' : 'goods ready'} ${esc(fmt(d.anchor_date, true))}${d.sailings[0] && d.sailings[0].scac ? '' : ''}</div></div>
        <div style="text-align:right"><span class="sea-chip">${d.state === 'approved' ? 'Approved' : 'Decide by ' + esc(fmt(d.decide_by, true))}</span><div class="sea-note" style="margin-top:5px">${d.state === 'approved' ? (d.approved_how === 'auto' ? 'booked by Pinpoint' + (d.reopen_until ? ' · <a href="#" id="sea-reopen" style="color:#990033;font-weight:600">change it</a> until Mon noon' : '') : esc(d.approved_by || '')) : (_data.config && _data.config.auto_choose !== false ? 'else booked as the last approval' : 'else the week waits')}</div></div></div>
      ${INT() ? `<div class="sea-info">
        <div><div class="k">Partner</div><div class="v">${d.partner_costed_at ? `${esc(d.partner_by || 'partner')} · costed ${esc(fmt(d.partner_costed_at.slice(0, 10), true))}` : d.partner_sent_at ? `link sent ${esc(fmt(d.partner_sent_at.slice(0, 10), true))}` : 'link not sent'}</div><div class="n">${bookable.length} of ${rows.length} bookable${d.partner_note ? ' · ' + esc(d.partner_note) : ''}${admin ? ` · <a href="#" id="sea-resend" style="color:${C.rose};font-weight:600">${d.partner_sent_at ? 'send again' : 'send the link'}</a>` : ''}</div></div>
        <div><div class="k">Markup</div><div class="v">${d.markup_pct}%${d.markup_pct !== (_data.config && _data.config.markup_pct) ? ' · this week' : ' · rate card'}</div><div class="n">${admin && d.state !== 'approved' ? `<a href="#" id="sea-markup" style="color:${C.rose};font-weight:600">override for this week</a>` : 'Finance → Clients → Rules'}</div></div>
        <div><div class="k">${esc(d.client)}</div><div class="v">${d.state === 'approved' ? `approved ${esc(fmt(String(d.approved_at).slice(0, 10), true))} · ${esc(d.approved_how)}` : _status && _status.level >= 2 ? 'alerts Tue · Thu · Fri' : 'sees nothing (internal)'}</div><div class="n">${d.state === 'approved' ? 'by ' + esc(d.approved_by || '—') : (d.alerts && d.alerts.length ? d.alerts.length + ' alert' + (d.alerts.length === 1 ? '' : 's') + ' sent · last ' + esc(fmt(String(d.alerts[d.alerts.length - 1].at).slice(0, 10), true)) : 'not yet alerted')}</div></div></div>` : ''}
      <div class="sea-body"><div class="sea-left">
        <div class="sea-strip"><span class="k">Containers</span><span>20' <input id="sea-c20" type="number" min="0" max="50" value="${d.containers_20}" ${canAct && d.state !== 'approved' ? '' : 'disabled'}></span><span>40' HQ <input id="sea-c40" type="number" min="0" max="50" value="${d.containers_40}" ${canAct && d.state !== 'approved' ? '' : 'disabled'}></span>
          <span class="sea-tog${d.same_sailing ? ' on' : ''}" id="sea-same"><span class="t"></span>same sailing for all containers</span><span style="margin-left:auto;color:${C.mute}">${d.anchor_kind === 'week' ? 'handover' : 'goods ready'} ${esc(fmt(d.anchor_date, true))} · cut-offs from ${esc(fmt(d.cutoff_from, true))}</span></div>
        <div class="sea-cols sea-hd"><div>Carrier</div><div style="position:relative;height:14px">${axis}</div><div style="text-align:right">Transit</div><div style="text-align:right">20'</div><div style="text-align:right">40' HQ</div><div style="text-align:right">Week · USD</div><div style="text-align:right">Plan</div></div>
        <div style="display:flex;flex-direction:column;gap:3px">${rows.map(row).join('')}</div>
        <div class="sea-leg"><i style="display:inline-block;width:20px;height:8px;border-radius:4px;background:${C.stone}"></i>at sea <i style="display:inline-block;width:3px;height:12px;background:${C.amber};margin-left:8px"></i>${d.anchor_kind === 'week' ? 'handover' : 'goods ready'} <i style="display:inline-block;width:20px;height:8px;border-radius:4px;background:#e5e5ea;margin-left:8px"></i>cut-off → at the FC <i style="display:inline-block;width:9px;height:9px;border-radius:50%;background:${C.ink};margin-left:8px"></i>at the FC <span style="margin-left:10px"><i style="display:inline-block;width:7px;height:7px;border-radius:50%;background:${C.lime}"></i> on time <i style="display:inline-block;width:7px;height:7px;border-radius:50%;background:${C.amber}"></i> 1–2 d late <i style="display:inline-block;width:7px;height:7px;border-radius:50%;background:${C.rose}"></i> 3 d+ · last 10 arrivals, against the first quote</span></div>
      </div>
      <div class="sea-rail"><div class="h"><svg viewBox="0 0 28 28" width="18" height="18" overflow="visible"><circle class="sea-ring" cx="14" cy="14" r="4"/><circle class="sea-ring" style="animation-delay:1s" cx="14" cy="14" r="4"/><circle class="sea-ring" style="animation-delay:2s" cx="14" cy="14" r="4"/><circle class="sea-orb" cx="14" cy="14" r="3"/></svg>Pulse</div>${railA}${railB}${railH}<div class="ask" id="sea-ask" style="cursor:text">Ask Pulse about this week…</div></div></div>
      <div class="sea-foot"><div>${A ? `Plan A <b>${esc(A.name)}</b>${B ? ` · Plan B <b>${esc(B.name)}</b>` : ''} · ${d.containers_20} × 20' + ${d.containers_40} × 40' HQ${A.at_fc ? ` · at ${INT() ? 'the' : 'your'} FC <b>${esc(fmt(A.at_fc, true))}</b>` : ''}` : 'Pick a Plan A once the week is priced.'}</div>
        <div style="display:flex;gap:10px;align-items:center">${d.state === 'approved' ? `<span style="font-size:18px;font-weight:700">USD ${nf(d.approved_total)}</span>` : `<span style="font-size:18px;font-weight:700">${total != null ? 'USD ' + nf(total) : ''}</span>${canAct ? `<button class="sea-btn rose" id="sea-approve" ${A ? '' : 'disabled'}>${INT() ? 'Approve for ' + esc(d.client) : 'Approve'}</button>` : ''}`}</div></div></div>`;
    // wiring
    el('sea-cur').querySelectorAll('[data-a]').forEach(b => b.onclick = () => { S.pickA = b.dataset.a; if (S.pickB === S.pickA) S.pickB = null; paintCurrent(cur, live); });
    el('sea-cur').querySelectorAll('[data-b]').forEach(b => b.onclick = () => { S.pickB = S.pickB === b.dataset.b ? null : b.dataset.b; if (S.pickB === S.pickA) S.pickA = null; paintCurrent(cur, live); });
    el('sea-cur').querySelectorAll('[data-sail]').forEach(r => { r.onmouseenter = () => { if (S.hover !== r.dataset.sail) { S.hover = r.dataset.sail; paintRailOnly(cur, live); } }; });
    const save = async (patch) => { try { const v = await req('/sea/decisions/' + d.id, { method: 'PUT', body: JSON.stringify(patch) }); Object.assign(d, v); paintCurrent(cur, live); } catch (e) { alert(e.message); } };
    const ask = el('sea-ask'); if (ask) ask.onclick = () => { const q = prompt('Ask Pulse about ' + d.label, 'Which sailing should we pick for ' + d.label + '?'); if (!q) return; if (window._pulseRail && typeof window._pulseRail.fire === 'function') return window._pulseRail.fire(q); const i = el('pulse-input-display'); if (i) { i.value = q; if (typeof window.pulseSend === 'function') window.pulseSend(); } };
    const ro = el('sea-reopen'); if (ro) ro.onclick = async (e) => { e.preventDefault(); if (!confirm('Undo the booking Pinpoint made for ' + d.label + ' and choose yourself?')) return; try { await req('/sea/decisions/' + d.id + '/reopen', { method: 'POST', body: '{}' }); S.pickA = S.pickB = null; await open(true); } catch (x) { alert(x.message); } };
    if (canAct) { el('sea-c20').onchange = (e) => save({ containers_20: Number(e.target.value) }); el('sea-c40').onchange = (e) => save({ containers_40: Number(e.target.value) }); el('sea-same').onclick = () => save({ same_sailing: !d.same_sailing });
      const rs = el('sea-resend'); if (rs) rs.onclick = async (e) => { e.preventDefault(); rs.textContent = 'sending…'; try { const r = await req('/sea/decisions/' + d.id + '/partner-link', { method: 'POST', body: '{}' }); if (r.error || r.skipped) alert('Not sent: ' + (r.reason || r.error)); await open(true); } catch (x) { alert(x.message); } };
      const mk = el('sea-markup'); if (mk) mk.onclick = (e) => { e.preventDefault(); const v = prompt('Markup for ' + d.label + ' only (%)', d.markup_pct); if (v == null) return; save({ markup_pct: Number(v) }); };
      const ap = el('sea-approve'); if (ap) ap.onclick = async () => { if (!confirm(`Approve ${d.label}: Plan A ${A.name}${B ? ', Plan B ' + B.name : ''}${total != null ? ', USD ' + nf(total) : ''}${INT() ? ', on ' + d.client + "'s behalf" : ''}?`)) return; try { await req('/sea/decisions/' + d.id + '/approve', { method: 'POST', body: JSON.stringify({ plan_a: S.pickA, plan_b: S.pickB }) }); S.pickA = S.pickB = null; await open(true); } catch (x) { alert(x.message); } }; }
  }
  function paintRailOnly(cur, live) { paintCurrent(cur, live); }
  function paintHist(hist) {
    const h = el('sea-hist'); if (!h) return;
    h.innerHTML = `<div style="display:flex;justify-content:space-between"><div class="sea-crumb">Approved</div></div>
      <div class="sea-hist hd"><div>Week</div><div>Plan A</div><div>Plan B</div><div>Containers</div><div style="text-align:right">USD${INT() ? ' · <span style="color:' + C.rose + '">margin</span>' : ''}</div><div>Approved</div></div>
      ${hist.length ? hist.map(d => { const a = d.sailings.find(s => s.is_a) || {}, b = d.sailings.find(s => s.is_b); return `<div class="sea-hist"><div><b>${esc(d.label)}</b></div><div>${esc(a.name || '—')}</div><div style="color:${C.mute}">${b ? 'B · ' + esc(b.name) : '—'}</div><div>${d.containers_20 ? d.containers_20 + " × 20'" : ''}${d.containers_20 && d.containers_40 ? ' · ' : ''}${d.containers_40 ? d.containers_40 + " × 40' HQ" : ''}</div><div style="text-align:right">${nf(d.approved_total)}${a.margin != null ? ` <span style="color:${C.rose};font-size:11.5px">· ${nf(a.margin)}</span>` : ''}</div><div style="color:${C.mute}">${esc(d.approved_how === 'auto' ? 'auto' : d.approved_by || '—')} · ${esc(fmt(String(d.approved_at || '').slice(0, 10), true))}</div></div>`; }).join('') : `<div class="sea-note" style="padding:10px 0">Nothing approved yet.</div>`}`;
  }

  // ── Finance → Rates: the panel and the monthly rates ──
  function finCard() {
    const host = el('fin-tab-rates'); if (!host || el('sea-fin') || !host.querySelector('table')) return;
    const card = document.createElement('div'); card.id = 'sea-fin'; card.className = 'sea-fin'; card.style.cssText = 'margin-top:18px;'; host.appendChild(card); finPaint();
  }
  async function finPaint() {
    const card = el('sea-fin'); if (!card) return; styles();
    let d, r; try { d = await req('/sea/carriers'); r = await req('/sea/rates'); } catch (e) { card.innerHTML = ''; return; }
    const lv = d.config.level; const months = r.months; const rate = (cid, m) => r.rates.find(x => x.carrier_id === cid && x.month === m) || {};
    const mName = (ym) => new Date(ym + '-01T00:00:00Z').toLocaleDateString('en-AU', { month: 'short', year: '2-digit', timeZone: 'UTC' });
    const list = d.carriers.filter(c => c.active); const slots = [...list]; while (slots.length < 5) slots.push({});
    card.innerHTML = `<div style="font-size:11px;font-weight:700;color:${C.ink};text-transform:uppercase;letter-spacing:.06em;">Sea carriers <span style="font-size:9px;font-weight:500;color:${lv ? C.rose : C.faint};margin-left:6px">${lv === 2 ? 'on' : lv === 1 ? 'internal' : 'off — Finance → Clients → Rules → Sea quotes'}</span></div>
      <div style="font-size:10px;color:${C.faint};margin-bottom:8px;">The panel the client chooses from (up to five) and each line's published container rate by month, ocean freight only. The partner fills the rates through the Monday link; correct them here if needed. Markup, lead and anchor are rules under Clients.</div>
      <table><thead><tr><th>#</th><th>Carrier</th><th>SCAC</th><th>Service</th>${months.map(m => `<th colspan="2" style="text-align:center">${esc(mName(m))}<div style="font-weight:400">20' · 40' HQ</div></th>`).join('')}<th></th></tr></thead><tbody>
      ${slots.map((c, i) => `<tr data-cid="${esc(c.id || '')}"><td style="color:${C.faint}">${i + 1}</td><td><input data-k="name" value="${esc(c.name || '')}" placeholder="carrier"></td><td><input data-k="scac" value="${esc(c.scac || '')}" placeholder="MAEU" style="width:64px"></td><td><input data-k="service" value="${esc(c.service || '')}" placeholder="service"></td>
        ${months.map(m => { const x = c.id ? rate(c.id, m) : {}; return `<td><input data-rate="cost_20" data-m="${m}" type="number" min="0" step="1" value="${x.cost_20 != null ? esc(x.cost_20) : ''}" style="width:68px" ${c.id ? '' : 'disabled'}></td><td><input data-rate="cost_40" data-m="${m}" type="number" min="0" step="1" value="${x.cost_40 != null ? esc(x.cost_40) : ''}" style="width:68px" ${c.id ? '' : 'disabled'}></td>`; }).join('')}
        <td style="text-align:right;white-space:nowrap"><button data-save style="background:${C.rose};color:#fff;border:none;border-radius:7px;padding:5px 11px;font-size:11px;font-weight:600;cursor:pointer;font-family:inherit">Save</button>${c.id ? ` <button data-retire style="background:#fff;color:${C.mute};border:.5px solid ${C.line};border-radius:7px;padding:5px 9px;font-size:11px;cursor:pointer;font-family:inherit" title="Retire from the panel">×</button>` : ''}</td></tr>`).join('')}</tbody></table>`;
    card.querySelectorAll('tr[data-cid]').forEach(tr => {
      const cid = tr.dataset.cid; const seq = [...tr.parentNode.children].indexOf(tr) + 1;
      tr.querySelector('[data-save]').onclick = async () => { const body = { id: cid || undefined, seq, name: tr.querySelector('[data-k=name]').value, scac: tr.querySelector('[data-k=scac]').value, service: tr.querySelector('[data-k=service]').value };
        try { const res = await req('/sea/carriers', { method: 'PUT', body: JSON.stringify(body) }); const id = cid || res.ids[0];
          const rates = [...tr.querySelectorAll('[data-rate]')].reduce((acc, i) => { const m = i.dataset.m; acc[m] = acc[m] || { carrier_id: id, month: m }; acc[m][i.dataset.rate] = i.value === '' ? null : Number(i.value); return acc; }, {});
          const list = Object.values(rates).filter(x => x.cost_20 != null || x.cost_40 != null); if (list.length) await req('/sea/rates', { method: 'PUT', body: JSON.stringify(list) }); finPaint(); } catch (e) { alert(e.message); } };
      const rt = tr.querySelector('[data-retire]'); if (rt) rt.onclick = async () => { if (!confirm('Retire ' + tr.querySelector('[data-k=name]').value + ' from the panel? Its history stays.')) return; try { await req('/sea/carriers', { method: 'PUT', body: JSON.stringify({ id: cid, name: tr.querySelector('[data-k=name]').value, active: false }) }); finPaint(); } catch (e) { alert(e.message); } };
    });
  }

  // ── status, nav, boot ──
  async function status() {
    if (window.pinpointIsPartner || window.pinpointPartnerOps) { _status = null; return; }
    try { _status = await req('/sea/status'); } catch (e) { _status = null; }
    if (_open && _client !== (window.pinpointClient || null)) { _data = null; S.pickA = S.pickB = null; open(true); }
    _client = window.pinpointClient || null;
  }
  // The approved and awaiting weeks for Quote Review's Sea tab (VelOzity): one compact block above the cost capture.
  async function reviewBlock(host) {
    if (!host || !window.pinpointIsInternal) return; styles();
    let d; try { d = await req('/sea/decisions?limit=16'); } catch (e) { host.innerHTML = ''; return; }
    const live = d.decisions.filter(x => x.state !== 'approved'), hist = d.decisions.filter(x => x.state === 'approved');
    const row = (x) => { const a = x.sailings.find(s => s.is_a) || x.sailings.find(s => s.id === (x.pulse || {}).plan_a) || {}, b = x.sailings.find(s => s.is_b) || x.sailings.find(s => s.id === (x.pulse || {}).plan_b); return `<div class="sea-hist"><div><b>${esc(x.label)}</b></div><div>${esc(a.name || '—')}${x.state !== 'approved' && a.name ? ' <span style="color:' + C.mute + ';font-size:11px">Pulse</span>' : ''}</div><div style="color:${C.mute}">${b ? 'B · ' + esc(b.name) : '—'}</div><div>${x.containers_20 ? x.containers_20 + " × 20'" : ''}${x.containers_20 && x.containers_40 ? ' · ' : ''}${x.containers_40 ? x.containers_40 + " × 40' HQ" : ''}</div><div style="text-align:right">${nf(x.state === 'approved' ? x.approved_total : a.total)}${a.margin != null ? ` <span style="color:${C.rose};font-size:11.5px">· ${nf(a.margin)}</span>` : ''}</div><div style="color:${C.mute}">${x.state === 'approved' ? esc(x.approved_how === 'auto' ? 'auto' : x.approved_by || '—') + ' · ' + esc(fmt(String(x.approved_at || '').slice(0, 10), true)) : (x.costed ? 'awaiting ' + esc(x.client) + ' · by ' + esc(fmt(x.decide_by, true)) : 'awaiting the partner')}</div></div>`; };
    host.innerHTML = `<div class="sea-card soft" style="margin-bottom:14px"><div style="display:flex;justify-content:space-between;align-items:center"><div class="sea-crumb">Sea sailings · ${esc(d.client)} · chosen on Freight quotes</div><a href="#" id="sea-rv-open" style="font-size:12px;color:${C.rose};font-weight:600">open the sailings →</a></div>
      <div class="sea-hist hd"><div>Week</div><div>Plan A</div><div>Plan B</div><div>Containers</div><div style="text-align:right">USD · <span style="color:${C.rose}">margin</span></div><div>Status</div></div>
      ${[...live, ...hist].length ? [...live, ...hist].map(row).join('') : `<div class="sea-note" style="padding:10px 0">No week opened yet — Sea quotes level ≥ 1 and a carrier panel open the first one on Monday.</div>`}</div>`;
    const a = el('sea-rv-open'); if (a) a.onclick = (e) => { e.preventDefault(); const c = el('aqi-close'); if (c) c.click(); window.show('#freight-quotes'); };
  }
  window._seaQuotes = { mountInto, reviewBlock, shown: () => !!(_status && _status.shown), status, refresh: () => { _data = null; S.pickA = S.pickB = null; if (_open) open(true); } };
  function boot() {
    styles(); wrapRouter();
    let last = null; setInterval(() => { const k = (window.pinpointClient || '') + '|' + (window.Clerk?.session ? 1 : 0); if (k !== last) { last = k; status(); } }, 1500);
    new MutationObserver(() => { if (window.pinpointIsInternal && el('fin-tab-rates') && el('fin-tab-rates').querySelector('table') && !el('sea-fin')) finCard(); }).observe(document.body, { childList: true, subtree: true });
    if (String(location.hash || '') === '#freight-quotes') setTimeout(() => { try { window.show('#freight-quotes'); } catch (_) {} }, 1500);
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
})();
