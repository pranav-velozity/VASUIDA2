/* ── VelOzity Pinpoint — Overages v1 (drop 1) ──
   Operations ▾ → Overages: units a supplier delivered above plan + tolerance, by PO × SKU, from the
   UID upload. The client accepts them into the week or rejects them for return; VelOzity sees the
   same page plus the mail status. Cards by supplier / brand / department, a list for "highest
   first"; tick lines or whole cards, Accept / Reject one, selected, or all of a card; Pulse's verdict
   on every line and one tap to apply them all; Email sends what is on screen from Pulse's mailbox.
   After Friday 10:00 Sydney the buttons go and the page is information only.
   Also: the Control Tower row while anything is open, and the Insights → Overages tab.
   Behind the client rule `overages` (0 off · 1 internal · 2 on): the nav item shows only when
   /overages/status says so. Additive: nothing here touches cost, margin or the RTV invoice. */
(function () {
  if (window.__ovgLoaded) return; window.__ovgLoaded = true;
  const el = id => document.getElementById(id);
  const esc = s => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const nf = n => n == null ? '—' : Number(n).toLocaleString('en-US', { maximumFractionDigits: 0 });
  const usd = n => n == null ? '—' : 'USD ' + nf(n);
  const apiBase = () => (document.querySelector('meta[name="api-base"]')?.content || window.apiBase || '').replace(/\/+$/, '');
  async function tok() { if (window.Clerk?.session) { try { return await window.Clerk.session.getToken(); } catch (e) {} } return null; }
  async function req(path, opts) {
    const t = await tok(), o = opts || {}; const headers = { 'Content-Type': 'application/json', ...(o.headers || {}) };
    if (t) headers.Authorization = 'Bearer ' + t; if (window.pinpointClient) headers['x-pinpoint-client'] = window.pinpointClient;
    const r = await fetch(apiBase() + path, { ...o, headers }); const txt = await r.text(); let d = null; try { d = txt ? JSON.parse(txt) : null; } catch (e) { d = txt; }
    if (!r.ok) { const e = new Error((d && (d.message || d.error)) || ('HTTP ' + r.status)); e.status = r.status; e.body = d; throw e; } return d;
  }
  const C = { ink: '#1C1C1E', mute: '#6E6E73', faint: '#AEAEB2', line: 'rgba(0,0,0,.08)', rose: '#990033', amber: '#F5BD25', lime: '#C7EA46', ground: '#F5F5F7', mint: '#E8F2CF', sand: '#FBEBC2', blush: '#F3D9E0' };
  const fmtD = (s) => { const d = new Date(String(s || '').slice(0, 10) + 'T00:00:00Z'); return isNaN(d) ? '—' : d.toLocaleDateString('en-AU', { weekday: 'short', day: 'numeric', month: 'short', timeZone: 'UTC' }).replace(',', ''); };
  const fmtDT = (s) => fmtD(s) + (s && s.length > 11 ? ' ' + s.slice(11, 16) : '');
  const isAdmin = () => /admin/.test(String(window._pnRoleKey || document.body.getAttribute('data-pn-role') || ''));
  const pill = (n) => `<span class="ovg-pill" style="background:${n === 0 ? C.mint : n >= 20 ? C.blush : C.sand};color:${n >= 20 ? C.rose : C.ink}">${nf(n)}</span>`;

  let _status = null, _data = null, _week = null; const S = { view: 'sup', filter: 'open', sel: new Set(), busy: false, byPulse: false, tab: 'decide', ret: null, pick: {}, open: null, ripple: false, first: true };
  const INT = () => !!(_data && _data.mail);

  function styles() {
    if (el('ovg-css')) return; const s = document.createElement('style'); s.id = 'ovg-css'; s.textContent = `
      .ovg-root{padding:20px 28px 40px;color:${C.ink};font-family:inherit;display:flex;flex-direction:column;gap:16px;max-width:1480px;margin:0 auto}
      .ovg-head{display:flex;justify-content:space-between;align-items:flex-end;gap:16px;flex-wrap:wrap}
      .ovg-crumb{font-size:10.5px;font-weight:600;letter-spacing:.12em;text-transform:uppercase;color:${C.mute}}
      .ovg-h1{margin:2px 0;font-size:24px;font-weight:700;letter-spacing:-.02em}.ovg-sub{font-size:12.5px;color:${C.mute}}
      .ovg-chip{display:inline-block;background:${C.amber};font-size:11.5px;font-weight:700;padding:5px 12px;border-radius:999px;white-space:nowrap}.ovg-chip.closed{background:${C.ink};color:#fff}
      .ovg-tiles{display:grid;grid-template-columns:repeat(4,1fr);gap:12px}
      .ovg-tile{background:#fff;border:.5px solid ${C.line};border-radius:12px;padding:9px 14px}
      .ovg-tile .k{font-size:10px;font-weight:600;letter-spacing:.1em;text-transform:uppercase;color:${C.mute}}.ovg-tile .v{font-size:16px;font-weight:700;margin-top:2px}.ovg-tile .n{font-size:11px;color:${C.mute}}
      .ovg-card{background:#fff;border:1.5px solid ${C.ink};border-radius:16px;padding:18px 20px;display:flex;flex-direction:column;gap:14px}.ovg-card.soft{border:.5px solid ${C.line}}
      .ovg-bar{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap}
      .ovg-tabs{display:flex;gap:3px;background:${C.ground};border-radius:10px;padding:3px}
      .ovg-tab{padding:7px 13px;border-radius:8px;font-size:12.5px;font-weight:600;cursor:pointer;border:none;background:transparent;color:${C.ink};font-family:inherit;white-space:nowrap}.ovg-tab.on{background:${C.rose};color:#fff}
      .ovg-filters{display:flex;gap:4px;font-size:12px;color:${C.mute};align-items:center}.ovg-filters span{padding:5px 11px;border-radius:999px;cursor:pointer}.ovg-filters span.on{background:${C.ink};color:#fff;font-weight:600}
      .ovg-ghost{white-space:nowrap;background:#fff;color:${C.ink};border:.5px solid #d6d2c4;border-radius:8px;padding:6px 11px;font-size:12px;font-weight:600;font-family:inherit;cursor:pointer;display:inline-flex;align-items:center;gap:6px}.ovg-ghost:hover{background:${C.ground}}.ovg-ghost.sm{padding:4px 8px;font-size:11px}.ovg-ghost:disabled{opacity:.45;cursor:default}
      .ovg-rose{background:${C.rose};color:#fff;border:none;border-radius:10px;padding:10px 18px;font-size:13px;font-weight:700;font-family:inherit;cursor:pointer}.ovg-rose:disabled{opacity:.45;cursor:default}
      .ovg-chk{width:16px;height:16px;accent-color:${C.rose};margin:0;flex:none}
      .ovg-grid{display:grid;grid-template-columns:1fr 290px;gap:18px;align-items:stretch}.ovg-root.narrow .ovg-grid{grid-template-columns:1fr}
      .ovg-cards{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px}.ovg-root.narrow .ovg-cards{grid-template-columns:1fr}
      .ovg-g{border:.5px solid ${C.line};border-left:4px solid #E5E5EA;border-radius:14px;padding:14px 14px 8px;display:flex;flex-direction:column;gap:9px;background:#fff}.ovg-g.v-acc{border-left-color:${C.lime}}.ovg-g.v-rej{border-left-color:${C.rose}}.ovg-g.v-mix{border-left-color:${C.amber}}.ovg-g.done{background:${C.ground}}.ovg-g.sel{box-shadow:inset 0 0 0 1.5px ${C.rose}}
      .ovg-g .top{display:flex;justify-content:space-between;align-items:flex-start;gap:10px}.ovg-g .nm{font-size:14px;font-weight:700;color:${C.rose}}.ovg-g .sb{font-size:11px;color:${C.mute}}
      .ovg-g .val{font-size:19px;font-weight:700;color:${C.ink};letter-spacing:-.01em;text-align:right;white-space:nowrap}.ovg-g .un{font-size:11px;color:${C.mute};text-align:right;white-space:nowrap}
      .ovg-pill{display:inline-block;font-size:10px;font-weight:600;padding:2px 7px;border-radius:999px;margin-right:3px}
      .ovg-verdict{display:flex;gap:7px;align-items:flex-start;font-size:12px;line-height:1.4;padding:7px 9px;background:${C.ground};border-radius:9px}.ovg-g.done .ovg-verdict{background:#fff}
      .ovg-line{display:grid;grid-template-columns:16px 1fr auto;gap:9px;align-items:center;padding:7px 8px;border-radius:9px}.ovg-line.sel{background:#FBF5F7}
      .ovg-line .p{font-size:12px;font-weight:600}.ovg-line .p span{font-weight:400;color:${C.mute}}.ovg-line .m{font-size:11px;color:${C.mute};margin-top:1px}
      .ovg-line .acts{display:flex;gap:4px;align-items:center}
      .ovg-state{font-size:10.5px;font-weight:700;padding:4px 9px;border-radius:999px;white-space:nowrap}.ovg-state.acc{background:${C.mint}}.ovg-state.rej{background:${C.rose};color:#fff}.ovg-state.def{background:${C.ground};border:.5px solid ${C.line}}
      .ovg-foot{display:flex;gap:5px;justify-content:flex-end;border-top:.5px solid #F0F0F2;padding-top:7px}
      .ovg-list{display:flex;flex-direction:column;gap:3px}.ovg-row{display:grid;grid-template-columns:24px 1fr 100px 56px 70px 84px 160px;gap:12px;align-items:center;padding:9px 10px;border-radius:10px}.ovg-row.h{font-size:10px;font-weight:600;letter-spacing:.1em;text-transform:uppercase;color:${C.mute};padding:0 10px}.ovg-row.sel{background:#FBF5F7}
      .ovg-row .r{text-align:right;font-size:12.5px}
      .ovg-rail{background:${C.ground};border-radius:14px;padding:16px;display:flex;flex-direction:column;gap:11px;min-height:380px}.ovg-root.narrow .ovg-rail{min-height:0}
      .ovg-rail .ph{display:flex;align-items:center;gap:8px;font-size:11.5px;font-weight:700;letter-spacing:.08em;text-transform:uppercase}
      .ovg-rail .pk{font-size:10.5px;font-weight:600;letter-spacing:.08em;text-transform:uppercase;color:${C.mute}}.ovg-rail .pt{font-size:12.5px;line-height:1.5}
      .ovg-bottom{display:flex;justify-content:space-between;align-items:center;border-top:.5px solid ${C.line};padding-top:14px;gap:14px;flex-wrap:wrap;font-size:13px}
      .ovg-note{font-size:11px;color:${C.mute}}
      .ovg-modal{position:fixed;inset:0;z-index:9999;background:rgba(0,0,0,.45);display:flex;align-items:flex-start;justify-content:center;padding:40px 16px;overflow:auto}
      .ovg-mbox{background:#fff;border-radius:16px;width:100%;max-width:640px;padding:22px 24px;display:flex;flex-direction:column;gap:10px;border:1.5px solid ${C.ink}}
      .ovg-f{display:flex;gap:12px;align-items:flex-start;padding:8px 0;border-bottom:.5px solid #F0F0F2;font-size:13px}.ovg-f .k{width:70px;color:${C.mute};font-size:12px;padding-top:7px;flex:none}.ovg-f input,.ovg-f textarea{flex:1;border:.5px solid ${C.line};border-radius:8px;padding:7px 10px;font-size:13px;font-family:inherit}
      .ovg-ins{display:flex;flex-direction:column;gap:10px}.ovg-ins table{width:100%;border-collapse:collapse;font-size:12.5px}.ovg-ins th{font-size:10px;font-weight:600;letter-spacing:.1em;text-transform:uppercase;color:${C.mute};text-align:left;padding:6px 4px}.ovg-ins td{padding:7px 4px;border-top:.5px solid #F0F0F2}.ovg-ins td.r,.ovg-ins th.r{text-align:right}
      .ovg-seg{display:flex;gap:4px;background:#fff;border:.5px solid ${C.line};border-radius:11px;padding:3px}.ovg-seg button{padding:8px 16px;border-radius:8px;font-size:13px;font-weight:600;cursor:pointer;border:none;background:transparent;color:${C.ink};font-family:inherit}.ovg-seg button.on{background:${C.ink};color:#fff}.ovg-seg .b{background:${C.rose};color:#fff;font-size:10px;padding:1px 6px;border-radius:999px;margin-left:5px}
      .ovg-stages{display:flex;gap:8px;align-items:flex-start;padding:12px 14px;background:${C.ground};border-radius:12px;flex-wrap:wrap}.ovg-st{flex:1;min-width:120px}.ovg-st .d{width:10px;height:10px;border-radius:50%;display:inline-block;margin-right:6px;vertical-align:-1px}.ovg-st .n{font-size:12px;font-weight:700}.ovg-st .w{font-size:11px;color:${C.mute};margin-top:2px}
      .ovg-pl{display:grid;grid-template-columns:1fr 70px 90px;gap:10px;align-items:center;padding:8px 10px;border-radius:10px;background:${C.ground};font-size:12.5px}.ovg-pl input{width:60px;padding:5px;border:.5px solid #d6d2c4;border-radius:7px;text-align:center;font-family:inherit;font-size:12.5px;background:#fff}
      .ovg-in{border:.5px solid ${C.line};border-radius:8px;padding:6px 9px;font-size:12.5px;font-family:inherit}
      .ovg-hist{display:grid;grid-template-columns:110px 1.3fr 1fr 70px 1fr 1fr 90px;gap:12px;padding:8px 0;border-top:.5px solid #F0F0F2;font-size:12.5px;align-items:center}.ovg-hist.h{font-size:10px;font-weight:600;letter-spacing:.1em;text-transform:uppercase;color:${C.mute};border-top:none}
      @keyframes ovgRise{from{opacity:0;transform:translateY(8px)}to{opacity:1;transform:none}}@keyframes ovgPop{0%{transform:scale(.6);opacity:0}70%{transform:scale(1.08)}100%{transform:scale(1);opacity:1}}@keyframes ovgGlow{0%{box-shadow:0 0 0 0 rgba(153,0,51,.35)}100%{box-shadow:0 0 0 14px rgba(153,0,51,0)}}
      .ovg-g{transition:transform .2s ease,box-shadow .2s ease,border-color .3s ease}.ovg-g:hover{transform:translateY(-2px);box-shadow:0 8px 24px rgba(0,0,0,.07)}.ovg-g.done{border-left-color:#E5E5EA!important}
      .ovg-rise{animation:ovgRise .35s ease both}.ovg-tile.ovg-rise{animation-delay:calc(var(--i)*60ms)}.ovg-g.ovg-rise{animation-delay:calc(var(--i)*55ms)}
      .ovg-state{animation:ovgPop .28s ease both}.ovg-rose.ovg-glow{animation:ovgGlow .6s ease-out 1}
      .ovg-gi{width:30px;height:30px;border-radius:9px;flex:none;display:inline-flex;align-items:center;justify-content:center;position:relative;box-shadow:0 4px 10px rgba(0,0,0,.22),inset 0 1px 0 rgba(255,255,255,.45),inset 0 -2px 4px rgba(0,0,0,.22);color:#fff}.ovg-gi::before{content:'';position:absolute;inset:1px;border-radius:8px;background:linear-gradient(180deg,rgba(255,255,255,.35),rgba(255,255,255,0) 55%);pointer-events:none}.ovg-gi svg{position:relative}
      .ovg-gi.rose{background:linear-gradient(145deg,#FF7FA6,#B8003F)}.ovg-gi.amber{background:linear-gradient(145deg,#FFD27A,#D98A00)}.ovg-gi.mint{background:linear-gradient(145deg,#8FEBC2,#17885A)}.ovg-gi.ink{background:linear-gradient(145deg,#6B6B75,#1C1C1E)}.ovg-gi.lime{background:linear-gradient(145deg,#E3F79A,#8DB31A)}.ovg-gi.sm{width:24px;height:24px;border-radius:7px}
      .ovg-tile{display:flex;gap:12px;align-items:center}.ovg-tile>div{min-width:0}
      .ovg-ib{display:inline-flex;align-items:center;gap:0;height:34px;border-radius:999px;border:.5px solid #d6d2c4;background:#fff;color:${C.ink};cursor:pointer;padding:0 8px;font-family:inherit;font-size:12px;font-weight:600;transition:gap .18s ease,padding .18s ease,transform .15s ease}.ovg-ib svg{flex:none}.ovg-ib span{max-width:0;overflow:hidden;white-space:nowrap;transition:max-width .22s ease}.ovg-ib:hover{gap:7px;padding:0 13px 0 9px;transform:translateY(-1px)}.ovg-ib:hover span{max-width:120px}
      .ovg-ib.acc{background:${C.lime};border-color:${C.lime}}.ovg-ib.rej{background:${C.rose};border-color:${C.rose};color:#fff}
      .ovg-lines{display:grid;grid-template-rows:0fr;transition:grid-template-rows .25s ease}.ovg-lines>div{min-height:0;overflow:hidden}.ovg-g.open .ovg-lines{grid-template-rows:1fr}
      .ovg-tog{display:inline-flex;align-items:center;gap:5px;font-size:11px;color:${C.mute};cursor:pointer;border:none;background:transparent;font-family:inherit;padding:0}.ovg-tog svg{transition:transform .2s ease}.ovg-g.open .ovg-tog svg{transform:rotate(90deg)}
      .ovg-head .ovg-h1{animation:ovgRise .3s ease both}
      @media (prefers-reduced-motion:reduce){.ovg-rise,.ovg-state,.ovg-glow,.ovg-head .ovg-h1{animation:none}.ovg-g,.ovg-lines,.ovg-ib,.ovg-tog svg{transition:none}.ovg-g:hover{transform:none}}
      .ovg-empty{padding:36px;text-align:center;color:${C.mute};font-size:13px;background:#fff;border:.5px solid ${C.line};border-radius:14px}
      .pn-ct-ovg{display:flex;align-items:center;gap:10px;padding:9px 12px;background:#FBF5F7;border:.5px solid rgba(0,0,0,.06);border-left:3px solid ${C.rose};border-radius:0 8px 8px 0;cursor:pointer;margin-bottom:6px}
      .pn-ct-ovg .t{font-size:12px;font-weight:500;color:${C.ink}}.pn-ct-ovg .s{font-size:10px;color:${C.faint};margin-top:1px}.pn-ct-ovg .go{margin-left:auto;font-size:11px;font-weight:600;color:${C.rose};white-space:nowrap}`;
    document.head.appendChild(s);
  }
  const orb = () => `<svg viewBox="0 0 28 28" width="18" height="18" overflow="visible" aria-hidden="true"><circle class="pulse-ring pulse-ring-1" cx="14" cy="14" r="4"/><circle class="pulse-ring pulse-ring-2" cx="14" cy="14" r="4"/><circle class="pulse-ring pulse-ring-3" cx="14" cy="14" r="4"/><circle class="pulse-orb" cx="14" cy="14" r="3"/></svg>`;

  const ICO = { box: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M3 7l9-4 9 4v10l-9 4-9-4z"/><path d="M12 11v10M3 7l9 4 9-4"/></svg>', tag: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M20 12l-8 8-9-9V3h8z"/><circle cx="7.5" cy="7.5" r="1.5"/></svg>', grid: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><rect x="3" y="3" width="7" height="7" rx="1.5"/><rect x="14" y="3" width="7" height="7" rx="1.5"/><rect x="3" y="14" width="7" height="7" rx="1.5"/><rect x="14" y="14" width="7" height="7" rx="1.5"/></svg>', check: '<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"><path d="M5 12l5 5L20 7"/></svg>', x: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round"><path d="M6 6l12 12M18 6L6 18"/></svg>', mail: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><rect x="3" y="5" width="18" height="14" rx="2"/><path d="M3 7l9 6 9-6"/></svg>', coins: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><ellipse cx="12" cy="6" rx="8" ry="3"/><path d="M4 6v6c0 1.7 3.6 3 8 3s8-1.3 8-3V6"/><path d="M4 12v6c0 1.7 3.6 3 8 3s8-1.3 8-3v-6"/></svg>', clock: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 3"/></svg>', back: '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M9 14L4 9l5-5"/><path d="M4 9h11a5 5 0 0 1 0 10h-3"/></svg>', chev: '<svg width="11" height="11" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round" stroke-linejoin="round"><path d="M9 5l7 7-7 7"/></svg>' };
  const gi = (name, tone, sm) => `<span class="ovg-gi ${tone} ${sm ? 'sm' : ''}" aria-hidden="true">${ICO[name]}</span>`;

  // ── status: the nav item and the Control Tower row ──
  async function status() {
    try { _status = await req('/overages/status'); } catch (e) { _status = null; }
    const n = el('nav-overages'); if (n) n.style.display = _status && _status.shown ? '' : 'none';
    ctRow();
  }
  function ctRow() {
    const host = el('flow-actions'); if (!host) return; const old = host.querySelector('.pn-ct-ovg'); if (old) old.remove();
    if (!_status || !_status.shown || !_status.open) return;
    const box = host.querySelector(':scope > div') || host; const d = document.createElement('div'); d.className = 'pn-ct-ovg';
    d.innerHTML = `<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="${C.rose}" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M3 7l9-4 9 4v10l-9 4-9-4z"/><path d="M12 11v10M3 7l9 4 9-4"/></svg><div><div class="t">${_status.open} overage${_status.open === 1 ? '' : 's'} to decide · ${usd(_status.open_value)} over plan</div><div class="s">${nf(_status.open_units)} units · ${_status.closed ? 'closed ' : 'by '}${esc(fmtDT(_status.decide_by))}${_status.closed ? '' : ' Sydney'}</div></div><span class="go">Open →</span>`;
    d.onclick = () => window.show('#overages'); box.insertBefore(d, box.firstChild);
  }

  // ── data ──
  async function load(force) {
    if (_data && !force) return _data;
    _data = await req('/overages' + (_week ? '?week=' + _week : '')); _week = _data.week_start; if (_data.mail) { try { await loadReturns(); } catch (_) {} } return _data;
  }
  const lines = () => (_data && _data.lines) || [];
  const open = () => lines().filter(l => l.state === 'open' && !l.closed);
  const deptLabel = (code) => { const d = _data && _data.departments && _data.departments[code]; return d && d.name ? `${code} · ${d.name}` : code || '—'; };
  const keyOf = () => S.view === 'brand' ? (l => l.brand || '(no brand)') : S.view === 'dept' ? (l => l.dept_code) : (l => l.supplier);
  const histOf = (name) => { const H = _data.history.by; return S.view === 'brand' ? H.brand[name] : S.view === 'dept' ? H.dept[name] : H.supplier[name]; };
  function visible() { const L = lines(); return S.filter === 'open' ? L.filter(l => l.state === 'open') : S.filter === 'decided' ? L.filter(l => l.state !== 'open') : L; }
  function groups() { const k = keyOf(); const o = new Map(); for (const l of visible()) { const n = k(l); if (!o.has(n)) o.set(n, []); o.get(n).push(l); } return [...o.entries()].map(([name, rows]) => ({ name, rows })).sort((a, b) => b.rows.reduce((x, r) => x + (r.value || 0), 0) - a.rows.reduce((x, r) => x + (r.value || 0), 0)); }
  const sum = (xs, k) => xs.reduce((a, x) => a + (Number(x[k]) || 0), 0);
  function verdictOf(rows) { const o = rows.filter(r => r.state === 'open'); const src = o.length ? o : rows; const rej = src.filter(r => r.pulse.decision === 'reject'), acc = src.filter(r => r.pulse.decision === 'accept');
    const head = !rej.length ? 'Accept' : !acc.length ? 'Reject' : `Reject ${rej.length}, accept ${acc.length}`; return { head, why: (rej[0] || acc[0]).pulse.why }; }

  // collapsed by default when there are more than two cards; a card stays open once touched
  function openSet() { if (!S.open) { S.open = new Set(); const G = groups(); if (G.length <= 2) G.forEach(g => S.open.add(g.name)); } return S.open; }
  const allOpen = () => { const G = groups(); return G.length > 0 && G.every(g => openSet().has(g.name)); };
  // ── paint ──
  function paint() {
    const root = el('ovg-root'); if (!root || !_data) return; const d = _data; const closed = d.closed; const O = open(); const st = d.stats;
    const toggles = [['sup', 'By supplier'], ['brand', 'By brand'], ['dept', 'By department'], ['top', 'Highest first']].map(([v, l]) => `<button type="button" class="ovg-tab ${S.view === v ? 'on' : ''}" data-view="${v}">${l}</button>`).join('');
    const filters = [['open', 'Open', st.open], ['decided', 'Decided', st.lines - st.open], ['all', 'All', st.lines]].map(([v, l, n]) => `<span class="${S.filter === v ? 'on' : ''}" data-filter="${v}">${l} ${n}</span>`).join('');
    const mon = (() => { const t = new Date(); const dd = new Date(Date.UTC(t.getUTCFullYear(), t.getUTCMonth(), t.getUTCDate())); dd.setUTCDate(dd.getUTCDate() - ((dd.getUTCDay() + 6) % 7)); return dd.toISOString().slice(0, 10); })();
    const wk12 = Array.from({ length: 12 }, (_, i) => { const x = new Date(mon + 'T00:00:00Z'); x.setUTCDate(x.getUTCDate() - 7 * i); return x.toISOString().slice(0, 10); });
    const known = Object.fromEntries((d.weeks || []).map(w => [w.week_start, w])); const allWeeks = [...new Set([...wk12, ...Object.keys(known), d.week_start])].sort().reverse();
    const isoW = (ymd) => { const x = new Date(ymd + 'T00:00:00Z'); x.setUTCDate(x.getUTCDate() + 4 - ((x.getUTCDay() + 6) % 7 + 1)); const y = new Date(Date.UTC(x.getUTCFullYear(), 0, 1)); return 'W' + String(Math.ceil(((x - y) / 86400000 + 1) / 7)).padStart(2, '0'); };
    const weeks = allWeeks.map(w => { const k = known[w]; return `<option value="${w}" ${w === d.week_start ? 'selected' : ''}>${isoW(w)} · ${fmtD(w)} · ${k ? (k.open ? k.open + ' open' : k.n + ' decided') : 'none'}</option>`; }).join('');
    const wi = allWeeks.indexOf(d.week_start); const prevW = allWeeks[wi + 1] || null, nextW = wi > 0 ? allWeeks[wi - 1] : null;
    const selRows = lines().filter(l => S.sel.has(l.id)); const selOpen = selRows.filter(l => l.state === 'open' && !l.closed);
    const top5 = Object.entries(d.history.by.supplier).sort((a, b) => sum(b[1].value.map(v => ({ v })), 'v') - sum(a[1].value.map(v => ({ v })), 'v'))[0];
    const hv = d.history.totals.value; const topShare = top5 && hv ? Math.round(top5[1].value.reduce((a, v) => a + v, 0) / hv * 100) : null;
    const Y = d.ytd || { value: 0, units: 0, lines: 0, rejected: 0, rejected_units: 0, year: d.week_start.slice(0, 4), top_supplier: null };
    const nRet = INT() && S.ret ? S.ret.batches.length : 0; const seg = INT() ? `<div class="ovg-seg"><button type="button" class="${S.tab === 'decide' ? 'on' : ''}" data-tab="decide">Decisions</button><button type="button" class="${S.tab === 'returns' ? 'on' : ''}" data-tab="returns">Returns${nRet ? '<span class="b">' + nRet + '</span>' : ''}</button></div>` : '';
    if (INT() && S.tab === 'returns') return paintReturns(root, d, seg);
    root.innerHTML = `
      <div class="ovg-head"><div><div class="ovg-crumb">Pinpoint · ${esc(d.client)} · Operations</div><h1 class="ovg-h1">Overages</h1><div class="ovg-sub">Units received above plan this week, by PO and SKU. Accept them into the week or reject them for return to the supplier.</div></div>
        <div style="text-align:right;display:flex;flex-direction:column;align-items:flex-end;gap:6px">${seg}<div style="display:flex;align-items:center;gap:4px"><button type="button" class="ovg-ghost sm" id="ovg-wprev" ${prevW ? '' : 'disabled'} aria-label="Previous week" data-w="${prevW || ''}">‹</button><select id="ovg-week" class="ovg-ghost" style="padding:5px 9px" aria-label="Week">${weeks}</select><button type="button" class="ovg-ghost sm" id="ovg-wnext" ${nextW ? '' : 'disabled'} aria-label="Next week" data-w="${nextW || ''}">›</button></div><span class="ovg-chip ${closed ? 'closed' : ''}">${closed ? 'Closed ' + esc(fmtDT(d.decide_by)) : 'Decide by ' + esc(fmtDT(d.decide_by)) + ' Sydney'}</span><div class="ovg-note">${closed ? `${st.accepted} accepted · ${st.rejected} rejected · ${nf(st.rejected_units)} units going back` : 'undecided ships as accepted at the deadline · lines reported after it are accepted at once'}</div></div></div>
      <div class="ovg-tiles">
        <div class="ovg-tile ovg-rise" style="--i:0">${gi('box', 'rose')}<div><div class="k">${closed ? 'Decided' : 'To decide'}</div><div class="v">${closed ? st.lines : st.open} <span style="font-weight:400;color:${C.mute}">· ${nf(closed ? st.units : st.open_units)} units</span></div><div class="n">${st.suppliers} supplier${st.suppliers === 1 ? '' : 's'} · ${st.brands} brand${st.brands === 1 ? '' : 's'} · ${st.depts} department${st.depts === 1 ? '' : 's'} · ${esc(d.label)}</div></div></div>
        <div class="ovg-tile ovg-rise" style="--i:1">${gi('coins', 'amber')}<div><div class="k">Over plan this week</div><div class="v" style="color:${C.rose}">${usd(st.value)}</div><div class="n">units over × unit cost from your plan</div></div></div>
        <div class="ovg-tile ovg-rise" style="--i:2">${gi('clock', 'ink')}<div><div class="k">Year to date</div><div class="v">${usd(Y.value)}</div><div class="n">${nf(Y.units)} units over plan since 1 Jan ${esc(Y.year)}${Y.top_supplier ? ' · ' + Y.top_supplier.share + '% from ' + esc(Y.top_supplier.name) : ''}</div></div></div>
        <div class="ovg-tile ovg-rise" style="--i:3">${gi('back', 'mint')}<div><div class="k">Returned to suppliers</div><div class="v">${nf(Y.rejected_units)} units</div><div class="n">year to date · ${Y.rejected} of ${Y.lines} line${Y.lines === 1 ? '' : 's'} rejected</div></div></div></div>
      <div class="ovg-card ${closed ? 'soft' : ''}">
        <div class="ovg-bar"><div class="ovg-tabs">${toggles}</div><div class="ovg-filters">${filters}</div>
          <div style="display:flex;gap:8px;align-items:center;margin-left:auto">${S.view !== 'top' ? `<button type="button" class="ovg-ghost sm" id="ovg-expall">${allOpen() ? 'Collapse all' : 'Expand all'}</button>` : ''}<label style="display:flex;align-items:center;gap:7px;font-size:12px;color:${C.mute};cursor:pointer"><input type="checkbox" class="ovg-chk" id="ovg-all" ${visible().length && visible().every(l => S.sel.has(l.id)) ? 'checked' : ''}>Select all</label><button type="button" class="ovg-ghost" id="ovg-email"><svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2"><rect x="3" y="5" width="18" height="14" rx="2"/><path d="M3 7l9 6 9-6"/></svg>Email</button></div></div>
        ${lines().length ? `<div class="ovg-grid"><div>${S.view === 'top' ? list(closed) : cards(closed)}</div>${rail(closed)}</div>` : `<div class="ovg-empty">Nothing above plan + ${d.tolerance} in ${esc(d.label)}.</div>`}
        ${!closed && lines().length ? `<div class="ovg-bottom"><div><b>${selRows.length}</b> selected · <b>${nf(sum(selRows, 'over'))}</b> units · <b>${usd(sum(selRows, 'value'))}</b></div>
          <div style="display:flex;gap:10px;align-items:center"><span class="ovg-note">${st.open === st.lines ? 'nothing decided yet' : (st.lines - st.open) + ' of ' + st.lines + ' decided' + (S.byPulse ? " · Pulse's recommendation" : '') + ' · the rest ship as accepted ' + esc(fmtDT(d.decide_by))}</span><button type="button" class="ovg-ghost" id="ovg-acc-sel" ${selOpen.length ? '' : 'disabled'} style="padding:9px 16px;font-size:13px">Accept selected</button><button type="button" class="ovg-rose" id="ovg-rej-sel" ${selOpen.length ? '' : 'disabled'}>Reject selected</button></div></div>` : ''}
      </div>${INT() ? mailStrip() : ''}`;
    wire();
  }
  function lineHtml(l, closed, tag) {
    const sel = S.sel.has(l.id); const acts = l.state === 'open' && !closed && !l.closed ? `<button type="button" class="ovg-ghost sm" data-act="accept" data-id="${l.id}">Accept</button><button type="button" class="ovg-ghost sm" data-act="reject" data-id="${l.id}">Reject</button>` : stateChip(l, closed);
    return `<div class="ovg-line ${sel ? 'sel' : ''}"><input type="checkbox" class="ovg-chk" data-sel="${l.id}" ${sel ? 'checked' : ''}><div style="min-width:0"><div class="p">${esc(l.product)} <span>· PO ${esc(l.po)} · ${esc(l.sku)}</span></div><div class="m">${esc(tag)} · ${nf(l.planned)} → <b style="color:${C.ink}">${nf(l.applied)}</b> · <b style="color:${C.rose}">+${nf(l.over)}</b> · <b style="color:${C.ink}">${usd(l.value)}</b>${l.unit_cost == null ? ' · no unit cost on the plan' : ''}</div></div><div class="acts">${acts}</div></div>`;
  }
  // the person behind a decision — a name or email; an opaque id from an earlier build stays in the tooltip only
  const who = (l) => { const w = String(l.decided_by || ''); return w && !/^user_/.test(w) && w !== 'pinpoint' && w !== 'user' ? ' · ' + esc(w.includes('@') ? w.split('@')[0] : w) : ''; };
  function stateChip(l, closed) {
    const undo = !closed && !l.closed ? `<button type="button" class="ovg-ghost sm" data-act="undo" data-id="${l.id}" aria-label="Undo" title="Undo">↺</button>` : '';
    if (l.state === 'accepted') return `<span class="ovg-state ${l.decided_how === 'default' ? 'def' : 'acc'}" title="${esc(l.decided_by || '')} · ${esc(l.decided_how || '')}">Accepted${l.decided_how === 'default' ? ' · no decision by 10:00' : l.decided_how === 'pulse' ? ' · Pulse' : who(l)}</span>${undo}`;
    if (l.state === 'rejected') { const rs = l.return_state && l.return_state !== 'rejected' ? ({ picked: 'picked', packed: 'packed', told: 'packed · supplier told', collected: 'collected' })[l.return_state] || l.return_state : 'to return'; return `<span class="ovg-state rej" title="${esc(l.decided_by || '')} · ${esc(l.decided_how || '')}${l.return_ref ? ' · ' + esc(l.return_ref) : ''}">Rejected · ${rs}</span>${l.return_locked ? '' : undo}`; }
    return `<span class="ovg-state def">Open</span>`;
  }
  function cards(closed) {
    const G = groups(); if (!G.length) return `<div class="ovg-empty">Nothing ${S.filter === 'open' ? 'open' : 'decided'} in ${esc(_data.label)}.</div>`;
    return `<div class="ovg-cards">${G.map((g, gi_) => { const rows = g.rows; const h = histOf(g.name); const v = verdictOf(rows); const allSel = rows.every(r => S.sel.has(r.id)); const done = rows.every(r => r.state !== 'open');
      const sups = [...new Set(rows.map(r => r.supplier))], brands = [...new Set(rows.map(r => r.brand || 'no brand'))], depts = [...new Set(rows.map(r => deptLabel(r.dept_code)))];
      const title = S.view === 'dept' ? deptLabel(g.name) : g.name; const owner = S.view === 'dept' && _data.departments[g.name] && _data.departments[g.name].admin ? ' · ' + _data.departments[g.name].admin : '';
      const sub = S.view === 'sup' ? `${rows.length} line${rows.length === 1 ? '' : 's'} · ${brands.join(', ')} · ${depts.join(', ')}` : `${rows.length} line${rows.length === 1 ? '' : 's'} · ${sups.join(', ')}${owner}`;
      const tag = (l) => S.view === 'sup' ? `${l.brand || 'no brand'} · ${deptLabel(l.dept_code)}` : S.view === 'brand' ? `${l.supplier} · ${deptLabel(l.dept_code)}` : `${l.supplier} · ${l.brand || 'no brand'}`;
      const openRows = rows.filter(r => r.state === 'open' && !r.closed);
      const vcls = v.head === 'Accept' ? 'v-acc' : v.head === 'Reject' ? 'v-rej' : 'v-mix'; const isOpen = openSet().has(g.name); const gicon = S.view === 'brand' ? 'tag' : S.view === 'dept' ? 'grid' : 'box';
      return `<div class="ovg-g ${vcls} ${done ? 'done' : ''} ${allSel ? 'sel' : ''} ${isOpen ? 'open' : ''} ${S.ripple ? 'ovg-rise' : ''}" style="--i:${gi_}" data-group="${esc(g.name)}"><div class="top"><div style="display:flex;gap:9px;align-items:flex-start"><input type="checkbox" class="ovg-chk" style="margin-top:7px" data-gsel="${esc(g.name)}" ${allSel ? 'checked' : ''}>${gi(gicon, done ? 'ink' : vcls === 'v-acc' ? 'lime' : vcls === 'v-rej' ? 'rose' : 'amber')}<div><div class="nm">${esc(title)}</div><div class="sb">${esc(sub)}</div></div></div><div><div class="val">${usd(sum(rows, 'value'))}</div><div class="un">${nf(sum(rows, 'over'))} units over</div></div></div>
        <div style="display:flex;align-items:center;flex-wrap:wrap">${h ? `<div>${h.units.map(pill).join('')}<span style="font-size:10px;color:${C.mute}">units over · last 5 wks${h.rejected ? ' · ' + h.rejected + ' rejected' : ''}</span></div>` : `<div><span style="font-size:10px;color:${C.mute}">no overage in the last 5 weeks</span></div>`}${S.view === 'sup' && _data.completion ? donut(_data.completion.by_supplier[g.name]) : ''}</div>
        <div class="ovg-lines"><div><div style="display:flex;flex-direction:column;gap:2px;padding-top:2px">${rows.map(l => lineHtml(l, closed, tag(l))).join('')}</div></div></div>
        <div class="ovg-verdict"><svg viewBox="0 0 28 28" width="11" height="11" style="flex:none;margin-top:3px" aria-hidden="true"><circle cx="14" cy="14" r="5" fill="${vcls === 'v-acc' ? C.lime : vcls === 'v-rej' ? C.rose : C.amber}"/></svg><span><b>${closed ? 'Pulse said ' + v.head.toLowerCase() : v.head}</b> · ${esc(v.why)}</span></div>
        <div class="ovg-foot" style="justify-content:space-between;align-items:center"><button type="button" class="ovg-tog" data-tog="${esc(g.name)}" aria-expanded="${isOpen}">${ICO.chev}${rows.length} line${rows.length === 1 ? '' : 's'}${isOpen ? '' : ' · ' + rows.map(r => r.sku).slice(0, 3).join(', ') + (rows.length > 3 ? ' …' : '')}</button><div style="display:flex;gap:6px">${openRows.length && !closed ? `<button type="button" class="ovg-ib acc" data-gact="accept" data-group="${esc(g.name)}" title="Accept all" aria-label="Accept all in ${esc(title)}">${ICO.check}<span>Accept all</span></button><button type="button" class="ovg-ib rej" data-gact="reject" data-group="${esc(g.name)}" title="Reject all" aria-label="Reject all in ${esc(title)}">${ICO.x}<span>Reject all</span></button>` : ''}<button type="button" class="ovg-ib" data-gmail="${esc(g.name)}" title="Email this card" aria-label="Email ${esc(title)}">${ICO.mail}<span>Email</span></button></div></div></div>`; }).join('')}</div>`;
  }
  function list(closed) {
    const rows = visible().slice().sort((a, b) => (b.value || 0) - (a.value || 0) || b.over - a.over); if (!rows.length) return `<div class="ovg-empty">Nothing ${S.filter === 'open' ? 'open' : 'decided'} in ${esc(_data.label)}.</div>`;
    return `<div class="ovg-list"><div class="ovg-row h"><div></div><div>Product · PO · SKU · supplier · brand · department</div><div class="r">Plan → received</div><div class="r">Over</div><div class="r">Unit USD</div><div class="r">Value</div><div class="r">Decision</div></div>
      ${rows.map(l => { const sel = S.sel.has(l.id); const acts = l.state === 'open' && !closed && !l.closed ? `<button type="button" class="ovg-ghost sm" data-act="accept" data-id="${l.id}">Accept</button><button type="button" class="ovg-ghost sm" data-act="reject" data-id="${l.id}">Reject</button>` : stateChip(l, closed);
        return `<div class="ovg-row ${sel ? 'sel' : ''}"><input type="checkbox" class="ovg-chk" data-sel="${l.id}" ${sel ? 'checked' : ''}><div><div style="font-size:12.5px;font-weight:600">${esc(l.product)}</div><div style="font-size:11px;color:${C.mute}">PO ${esc(l.po)} · ${esc(l.sku)} · ${esc(l.supplier)} · ${esc(l.brand || 'no brand')} · ${esc(deptLabel(l.dept_code))}</div></div><div class="r">${nf(l.planned)} → <b>${nf(l.applied)}</b></div><div class="r" style="font-weight:700;color:${C.rose}">+${nf(l.over)}</div><div class="r" style="color:${C.mute}">${l.unit_cost == null ? '—' : Number(l.unit_cost).toFixed(2)}</div><div class="r" style="font-weight:600">${usd(l.value)}</div><div class="acts" style="justify-content:flex-end">${acts}</div></div>`; }).join('')}</div>`;
  }
  // Drop: how far receiving has got for this supplier this week — a 28px ring, applied of planned, and one word of state
  function donut(c) {
    if (!c || c.pct == null) return '';
    const r = 11, circ = 2 * Math.PI * r, dash = circ * Math.min(100, c.pct) / 100; const col = c.state === 'complete' ? C.lime : c.state === 'short' ? C.amber : C.rose;
    const word = c.state === 'complete' ? 'receiving complete' : c.state === 'short' ? 'signed off short of plan' : 'still receiving';
    return `<span style="display:inline-flex;align-items:center;gap:7px;margin-left:12px" title="${esc(nf(c.applied))} of ${esc(nf(c.planned))} planned units applied this week"><svg viewBox="0 0 28 28" width="26" height="26" aria-hidden="true" style="flex:none;transform:rotate(-90deg)"><circle cx="14" cy="14" r="${r}" fill="none" stroke="${C.line}" stroke-width="4"/><circle cx="14" cy="14" r="${r}" fill="none" stroke="${col}" stroke-width="4" stroke-linecap="round" stroke-dasharray="${dash.toFixed(2)} ${circ.toFixed(2)}"/></svg><span style="font-size:11px;color:${C.mute};line-height:1.2"><b style="color:${C.ink};font-size:12px">${c.pct}%</b> applied · ${esc(nf(c.applied))} of ${esc(nf(c.planned))}<br>${word}</span></span>`;
  }
  function rail(closed) {
    const d = _data; const O = open(); const L = lines();
    let body = '';
    if (!closed && O.length) {
      const by = new Map(); for (const l of O) { const k = l.pulse.decision + '|' + l.supplier; if (!by.has(k)) by.set(k, []); by.get(k).push(l); }
      let items = [...by.entries()].sort((a, b) => (a[0] < b[0] ? 1 : -1)).slice(0, 5).map(([k, ls]) => { const [dec, sup] = k.split('|'); const pos = [...new Set(ls.map(l => l.po))];
        return `<div><div class="pk">${dec === 'reject' ? 'Reject' : 'Accept'} · ${esc(sup)}${pos.length === 1 ? ', PO ' + esc(pos[0]) : ''}</div><div class="pt">${nf(sum(ls, 'over'))} units, ${usd(sum(ls, 'value'))}. ${esc(ls[0].pulse.why)}</div></div>`; }).join('');
      const nr = O.filter(l => l.pulse.decision === 'reject').length, na = O.length - nr;
      const comp = d.completion && d.completion.by_supplier || {}; const sups = [...new Set(O.map(l => l.supplier))]; const still = sups.filter(sp => comp[sp] && comp[sp].state === 'receiving');
      const timing = !sups.length ? '' : d.completion && d.completion.receiving_signed_off ? `<div class="pt" style="margin-top:2px"><b style="color:${C.ink}">Decide now.</b> Receiving is signed off — nothing more will report, and the pick list can start.</div>`
        : still.length ? `<div class="pt" style="margin-top:2px"><b style="color:${C.ink}">No rush.</b> ${still.map(sp => `${esc(sp)} is ${comp[sp].pct}% applied`).join('; ')} — more lines may still report. The recommendation stands; deciding by ${esc(fmtDT(d.decide_by))} costs nothing.</div>`
        : `<div class="pt" style="margin-top:2px"><b style="color:${C.ink}">Decide now.</b> ${sups.map(sp => comp[sp] ? `${esc(sp)} is fully applied` : esc(sp)).join('; ')} — the picture is complete.</div>`;
      items = timing + items;
      body = items + `<div style="border-top:.5px solid ${C.line};padding-top:11px;display:flex;flex-direction:column;gap:7px"><button type="button" class="ovg-rose" id="ovg-pulse" style="width:100%">Accept Pulse's recommendation</button><div class="ovg-note">${S.byPulse ? `Applied · undo any line` : `Sets every open line as above: ${nr} rejected, ${na} accepted. You can undo any line until ${esc(fmtDT(d.decide_by))}.`}</div></div>${d.earns && d.mail ? `<div class="ovg-note" style="margin-top:8px;padding-top:8px;border-top:.5px dashed ${C.line}"><b style="color:${C.ink}">VelOzity only</b> · ${d.earns.rates && !d.earns.rates.unit && !d.earns.rates.min ? `RTV rates are not set for this client — Finance → Rates (<i>RTV handling — pick, pack, report</i> and <i>minimum per supplier return</i>) — so the returns show as earning nothing.` : `the returns as recommended earn <b style="color:${C.ink}">${usd(d.earns.handling)}</b> handling${d.earns.suppliers.some(x => x.min_applies) ? ' (minimum per supplier applies)' : ''}${d.earns.note ? ', ' + esc(d.earns.note) : ''}.`}</div>` : ''}`;
    } else {
      const kept = L.filter(l => l.state === 'accepted'), back = L.filter(l => l.state === 'rejected'); const dflt = kept.filter(l => l.decided_how === 'default');
      const H = d.history; const top = Object.entries(H.by.supplier).sort((a, b) => b[1].value.reduce((x, y) => x + y, 0) - a[1].value.reduce((x, y) => x + y, 0))[0];
      body = `<div><div class="pk">What ${esc(d.label)} cost</div><div class="pt">${usd(d.stats.value)} of stock above plan. ${kept.length ? 'You kept ' + usd(sum(kept, 'value')) + ' of it' : 'Nothing kept yet'}${back.length ? '; ' + usd(sum(back, 'value')) + ' goes back to ' + [...new Set(back.map(l => l.supplier))].join(', ') : ''}.</div></div>
        ${top && H.totals.value ? `<div><div class="pk">Pattern</div><div class="pt">${esc(top[0])} is ${Math.round(top[1].value.reduce((x, y) => x + y, 0) / H.totals.value * 100)}% of your overage value in five weeks${top[1].rejected ? ' and the supplier you have rejected most' : ''}. Over ${top[1].weeks_over} of 5 weeks.</div></div>` : `<div><div class="pk">Pattern</div><div class="pt">No overages in the five weeks before this one.</div></div>`}
        ${dflt.length ? `<div><div class="pk">Missed</div><div class="pt">${dflt.length} line${dflt.length === 1 ? '' : 's'} accepted by default at ${esc(fmtDT(d.decide_by))} — ${[...new Set(dflt.map(l => l.supplier))].join(', ')}.</div></div>` : ''}
        ${back.length ? `<div style="border-top:.5px solid ${C.line};padding-top:11px"><div class="pk">Return</div><div class="pt">${nf(sum(back, 'over'))} units to pick and pack for ${[...new Set(back.map(l => l.supplier))].join(', ')}. Hold cards and the pick list follow on Go.</div></div>` : ''}`;
    }
    return `<div class="ovg-rail"><div class="ph">${orb()}Pulse</div>${body}<div style="margin-top:auto;background:#fff;border:.5px solid ${C.line};border-radius:10px;padding:9px 11px;font-size:12.5px;color:${C.mute};cursor:pointer" id="ovg-ask">Ask Pulse about this week…</div></div>`;
  }
  function mailStrip() {
    const m = _data.mail; const lm = _data.last_mail;
    return `<div class="ovg-card soft" style="padding:12px 18px;flex-direction:row;align-items:center;gap:22px;flex-wrap:wrap;font-size:12px;color:${C.mute}"><span style="font-size:10px;font-weight:600;letter-spacing:.1em;text-transform:uppercase">VelOzity only</span>
      <span><b style="color:${C.ink}">Client list</b> ${m.to.length ? esc(m.to.join(', ')) : `<span style="color:${C.rose};font-weight:600">not set — Finance → Clients → Mail</span>`}</span><span><b style="color:${C.ink}">06:00 mail cc</b> ${esc(m.cc.join(', ') || '—')}</span><span><b style="color:${C.ink}">From</b> ${esc(m.from || '—')}</span>
      <span><b style="color:${C.ink}">Last mail</b> ${lm ? esc(fmtDT(lm.sent_at.slice(0, 16).replace('T', 'T'))) + ' · ' + esc(lm.kind) : 'none yet'}</span>${_data.level < 2 ? `<span style="color:${C.rose};font-weight:600">internal (rule = 1): the client sees nothing, no mail goes</span>` : ''}${isAdmin() && _data.level >= 2 && open().length ? `<button type="button" class="ovg-ghost sm" id="ovg-remind" style="margin-left:auto">Send reminder</button>` : ''}</div>`;
  }

  // ── actions ──
  async function act(fn) { if (S.busy) return; S.busy = true; try { await fn(); await load(true); } catch (e) { alert(e.message || 'failed'); } finally { S.busy = false; paint(); status(); } }
  const decide = (ids, decision) => act(async () => { if (!ids.length) return; await req('/overages/decide', { method: 'POST', body: JSON.stringify({ ids, decision }) }); if (decision !== 'undo') ids.forEach(i => S.sel.delete(i)); S.byPulse = false; });
  function wire() {
    const root = el('ovg-root'); if (!root) return;
    root.querySelectorAll('[data-tab]').forEach(b => b.onclick = () => { S.tab = b.dataset.tab; if (S.tab === 'returns') loadReturns().then(paint); else paint(); });
    root.querySelectorAll('[data-view]').forEach(b => b.onclick = () => { S.view = b.dataset.view; S.open = null; paint(); });
    root.querySelectorAll('[data-filter]').forEach(b => b.onclick = () => { S.filter = b.dataset.filter; paint(); });
    root.querySelectorAll('[data-sel]').forEach(c => c.onchange = () => { c.checked ? S.sel.add(c.dataset.sel) : S.sel.delete(c.dataset.sel); const g = c.closest('.ovg-g'); if (g) openSet().add(g.dataset.group); paint(); });
    root.querySelectorAll('[data-tog]').forEach(b => b.onclick = () => { const o = openSet(); o.has(b.dataset.tog) ? o.delete(b.dataset.tog) : o.add(b.dataset.tog); paint(); });
    const ea = el('ovg-expall'); if (ea) ea.onclick = () => { const o = openSet(); if (allOpen()) o.clear(); else groups().forEach(g => o.add(g.name)); paint(); };
    root.querySelectorAll('[data-gsel]').forEach(c => c.onchange = () => { const rows = groups().find(g => g.name === c.dataset.gsel); if (!rows) return; rows.rows.forEach(r => c.checked ? S.sel.add(r.id) : S.sel.delete(r.id)); paint(); });
    const all = el('ovg-all'); if (all) all.onchange = () => { visible().forEach(l => all.checked ? S.sel.add(l.id) : S.sel.delete(l.id)); paint(); };
    root.querySelectorAll('[data-act]').forEach(b => b.onclick = () => { const g = b.closest('.ovg-g'); if (g) openSet().add(g.dataset.group); decide([b.dataset.id], b.dataset.act); });
    root.querySelectorAll('[data-gact]').forEach(b => b.onclick = () => { const g = groups().find(x => x.name === b.dataset.group); if (g) decide(g.rows.filter(r => r.state === 'open').map(r => r.id), b.dataset.gact); });
    root.querySelectorAll('[data-gmail]').forEach(b => b.onclick = () => emailModal({ name: b.dataset.gmail }));
    const as = el('ovg-acc-sel'), rs = el('ovg-rej-sel'); if (as) as.onclick = () => decide(lines().filter(l => S.sel.has(l.id) && l.state === 'open').map(l => l.id), 'accept'); if (rs) rs.onclick = () => decide(lines().filter(l => S.sel.has(l.id) && l.state === 'open').map(l => l.id), 'reject');
    const pb = el('ovg-pulse'); if (pb) pb.onclick = () => { if (!confirm("Apply Pulse's recommendation to every open line? You can undo any line afterwards.")) return; pb.classList.add('ovg-glow'); act(async () => { await req('/overages/pulse/apply', { method: 'POST', body: JSON.stringify({ week_start: _data.week_start }) }); S.sel.clear(); S.byPulse = true; S.ripple = true; setTimeout(() => { S.ripple = false; }, 1200); }); };
    const em = el('ovg-email'); if (em) em.onclick = () => emailModal({});
    const rm = el('ovg-remind'); if (rm) rm.onclick = () => act(async () => { const r = await req('/overages/remind', { method: 'POST', body: '{}' }); if (r && r.skipped) alert('Not sent: ' + (r.message || r.reason || r.skipped)); });
    const wk = el('ovg-week'); if (wk) wk.onchange = () => { _week = wk.value; S.sel.clear(); S.open = null; act(async () => {}); };
    for (const id of ['ovg-wprev', 'ovg-wnext']) { const b = el(id); if (b) b.onclick = () => { if (!b.dataset.w) return; _week = b.dataset.w; S.sel.clear(); S.open = null; act(async () => {}); }; }
    const ask = el('ovg-ask'); if (ask) ask.onclick = () => { try { if (window._pulseRail && window._pulseRail.enable) { window._pulseRail.enable(); } const i = document.querySelector('.pulse-input-wrap'); if (i) { i.value = `What should I do with this week's overages?`; i.focus(); } } catch (_) {} };
    try { root.classList.toggle('narrow', root.getBoundingClientRect().width < 1120); } catch (_) {}
  }
  function emailModal(opts) {
    const d = _data; const selIds = lines().filter(l => S.sel.has(l.id)).map(l => l.id); const name = opts.name || null; const g = S.view === 'top' ? 'supplier' : S.view;
    const what = name ? (g === 'dept' ? deptLabel(name) : name) : selIds.length ? `${selIds.length} selected line${selIds.length === 1 ? '' : 's'}` : `everything ${S.filter === 'open' ? 'open' : 'shown'} · by ${g === 'sup' ? 'supplier' : g === 'dept' ? 'department' : 'brand'}`;
    const m = d.mail || { to: [], cc: [] };
    const box = document.createElement('div'); box.className = 'ovg-modal'; box.innerHTML = `<div class="ovg-mbox"><div style="font-size:16px;font-weight:700">Email · ${esc(what)}</div>
      <div class="ovg-f"><span class="k">From</span><span style="padding-top:7px">Pulse · ${esc((d.mail && d.mail.from) || 'pulseAI@velozity.au')}</span></div>
      <div class="ovg-f"><span class="k">To</span><div style="flex:1">${d.mail ? (m.to.length ? `<div style="font-size:12px;color:${C.mute};padding:4px 0 6px">${esc(m.to.join(', '))}</div>` : `<div style="font-size:12px;color:${C.mute};padding:4px 0 6px">No standing list yet — type the addresses, or set the client's list under Finance → Clients → Mail.</div>`) : `<div style="font-size:12px;color:${C.mute};padding:4px 0 6px">Your team's overage recipients</div>`}<input id="ovg-m-to" placeholder="${d.mail && m.to.length ? 'add more, comma separated' : 'name@theiconic.com.au, name@theiconic.com.au'}" style="width:100%;box-sizing:border-box"></div></div>
      <div class="ovg-f"><span class="k">Includes</span><div style="flex:1;font-size:12.5px;padding-top:7px">The card${name ? '' : 's'} as shown — pills, lines with brand and department, totals, Pulse's verdict — and one Accept / Reject button that opens this page.</div></div>
      <div class="ovg-f" style="border-bottom:none"><span class="k">Note</span><textarea id="ovg-m-note" rows="3" placeholder="optional line from you, above the card"></textarea></div>
      <div style="display:flex;justify-content:flex-end;gap:10px"><button type="button" class="ovg-ghost" id="ovg-m-x">Cancel</button><button type="button" class="ovg-rose" id="ovg-m-send">Send</button></div><div class="ovg-note" id="ovg-m-msg"></div></div>`;
    document.body.appendChild(box); const close = () => box.remove(); box.onclick = (e) => { if (e.target === box) close(); }; el('ovg-m-x').onclick = close;
    el('ovg-m-send').onclick = async () => { const b = el('ovg-m-send'); b.disabled = true; try { const r = await req('/overages/email', { method: 'POST', body: JSON.stringify({ week_start: d.week_start, ids: name ? [] : selIds, group: g === 'sup' ? 'supplier' : g, name, to: el('ovg-m-to').value, no_cc: true, note: el('ovg-m-note').value }) }); el('ovg-m-msg').textContent = 'Sent to ' + r.to.join(', '); setTimeout(close, 1400); await load(true); paint(); } catch (e) { el('ovg-m-msg').textContent = e.message; b.disabled = false; } };
  }

  // ── Returns (VelOzity): the rejects' batches — pick, pack, tell, collect ──
  async function loadReturns() { S.ret = await req('/overages/returns'); return S.ret; }
  const STG = ['rejected', 'picked', 'packed', 'told', 'collected']; const STG_L = { rejected: 'Rejected', picked: 'Picked', packed: 'Packed', told: 'Supplier told', collected: 'Collected' };
  function paintReturns(root, d, seg) {
    const R = S.ret || { batches: [], history: [] };
    const bat = (b) => { const i = STG.indexOf(b.state); const who = (st) => st.by ? ' · ' + st.by : '';
      const stages = STG.map((k, j) => { const st = b.stages[k]; const done = j <= i; const cur = j === i + 1; const sub = k === 'rejected' ? (st.at ? fmtD(st.at) : '') : k === 'picked' ? (st.at ? fmtD(st.at) + who(st) + ' · ' + b.units + ' units' : 'confirm units, hold cards on') : k === 'packed' ? (st.at ? fmtD(st.at) + who(st) + ' · ' + st.cartons + ' carton' + (st.cartons === 1 ? '' : 's') + ' · ' + st.labels + ' labels' : 'cartons, labels') : k === 'told' ? (st.at ? fmtD(st.at) + ' · ' + (st.to || []).join(', ') : (b.supplier_email || 'no supplier address')) : (st.at ? fmtD(st.at) + ' · ' + (st.mode === 'courier' ? 'courier ' + (st.courier_ref || '') : st.by || 'supplier') : (b.storage.running ? 'storage day ' + b.storage.days : 'storage from ' + fmtD(b.storage.from)));
        return `<div class="ovg-st"><span class="d" style="background:${done ? C.ink : cur ? C.amber : '#E5E5EA'}"></span><span class="n" style="${done || cur ? '' : 'color:' + C.mute}">${STG_L[k]}</span><div class="w">${esc(sub)}</div></div>`; }).join('');
      const nx = b.next; let act = '';
      if (nx === 'picked') act = `<div style="display:flex;flex-direction:column;gap:6px"><div class="ovg-note">Pick list · what the warehouse pulls — confirm units and the UIDs per line. Pinpoint proposes the last ones applied; scan or paste the actual UIDs if different. Confirmed UIDs leave the client's stock at Mark picked.</div>${b.items.map(it => `<div class="ovg-pl" style="grid-template-columns:1fr 70px 90px;row-gap:6px"><div><b>${esc(it.product)}</b><div class="ovg-note">PO ${esc(it.po)} · ${esc(it.sku)} · received ${nf(it.applied)}, planned ${nf(it.planned)}</div></div><div style="text-align:right;font-weight:700;color:${C.rose}">+${nf(it.over)}</div><div style="text-align:right"><input type="number" min="0" max="${it.over}" value="${S.pick[it.id] == null ? it.over : S.pick[it.id]}" data-pick="${it.id}"></div><div style="grid-column:1 / -1"><textarea data-uids="${it.id}" rows="2" placeholder="UIDs, one per line or comma separated" style="width:100%;box-sizing:border-box;border:.5px solid #d6d2c4;border-radius:8px;padding:6px 8px;font:inherit;font-size:11.5px;font-family:ui-monospace,monospace;background:#fff">${esc((it.proposed || []).join('\n'))}</textarea><div class="ovg-note" data-uidn="${it.id}">${(it.proposed || []).length} proposed · the last applied for this PO × SKU</div></div></div>`).join('')}<div style="display:flex;gap:8px;justify-content:flex-end;flex-wrap:wrap"><button type="button" class="ovg-ghost" data-pdf="${b.id}/hold">Hold cards PDF</button><button type="button" class="ovg-ghost" data-pdf="${b.id}/pick">Pick list PDF</button><button type="button" class="ovg-rose" data-stage="picked" data-bid="${b.id}">Mark picked</button></div></div>`;
      else if (nx === 'packed') act = `<div style="display:flex;gap:8px;justify-content:flex-end;align-items:center;flex-wrap:wrap">${isAdmin() ? `<button type="button" class="ovg-ghost" data-release="${b.id}" title="Put the UIDs back in stock and the batch back to rejected">Release to stock</button>` : ''}<button type="button" class="ovg-ghost" data-pdf="${b.id}/hold">Hold cards PDF</button><span class="ovg-note">cartons</span><input class="ovg-in" type="number" min="1" value="${Math.max(1, Math.ceil(b.items.length / 2))}" id="ovg-cart-${b.id}" style="width:60px"><span class="ovg-note">carton labels printed</span><input class="ovg-in" type="number" min="0" value="${Math.max(1, Math.ceil(b.items.length / 2)) * 2}" id="ovg-lab-${b.id}" style="width:60px"><button type="button" class="ovg-rose" data-stage="packed" data-bid="${b.id}">Mark packed</button></div>`;
      else if (nx === 'told') act = `<div style="display:flex;gap:8px;justify-content:flex-end;align-items:center;flex-wrap:wrap"><button type="button" class="ovg-ghost" data-pdf="${b.id}/note">Return note PDF</button><span class="ovg-note">to</span><input class="ovg-in" id="ovg-to-${b.id}" value="${esc(b.supplier_email || '')}" placeholder="supplier address (from the plan, or type)" style="min-width:260px"><button type="button" class="ovg-rose" data-tell="${b.id}">Tell supplier</button></div>`;
      else if (nx === 'collected') act = `<div style="display:flex;gap:8px;justify-content:flex-end;align-items:center;flex-wrap:wrap"><button type="button" class="ovg-ghost" data-pdf="${b.id}/note">Return note PDF</button><button type="button" class="ovg-ghost" data-tell="${b.id}" title="Send the return note again">Resend note</button><span class="ovg-note">collected on</span><input class="ovg-in" type="date" id="ovg-cd-${b.id}" value="${new Date().toISOString().slice(0, 10)}"><input class="ovg-in" id="ovg-cb-${b.id}" placeholder="by (supplier driver, or courier ref)" style="min-width:220px"><button type="button" class="ovg-rose" data-stage="collected" data-bid="${b.id}">Mark collected</button></div>`;
      const lines = nx === 'picked' ? '' : `<div style="display:flex;flex-direction:column;gap:2px">${b.items.map(it => `<div class="ovg-line"><span></span><div><div class="p">${esc(it.product)} <span>· PO ${esc(it.po)} · ${esc(it.sku)}</span></div><div class="m">${esc(it.brand || 'no brand')} · ${esc(deptLabel(it.dept_code))} · ${nf(it.picked_units == null ? it.over : it.picked_units)} units${it.picked_units != null && it.picked_units !== it.over ? ' of ' + nf(it.over) + ' rejected' : ''} · ${usd(it.value)}${it.uids_held ? ' · ' + nf(it.uids_held) + ' UIDs on hold' : ''}${it.uids_returned ? ' · ' + nf(it.uids_returned) + ' UIDs returned' : ''}</div></div><div></div></div>`).join('')}</div>`;
      return `<div class="ovg-card" style="gap:12px"><div class="ovg-bar"><div><div class="ovg-crumb" style="color:${C.rose}">Return batch</div><div style="font-size:18px;font-weight:700;margin-top:2px">${esc(b.ref)} · ${esc(b.supplier)} · ${esc(b.label)}</div><div class="ovg-sub">${nf(b.units)} units · ${b.items.length} line${b.items.length === 1 ? '' : 's'} · ${usd(b.value)} of goods${b.cartons ? ' · ' + b.cartons + ' carton' + (b.cartons === 1 ? '' : 's') : ''}</div></div><span class="ovg-chip ${b.state === 'collected' ? 'closed' : ''}" style="${b.next === 'told' && !b.supplier_email ? 'background:' + C.rose + ';color:#fff' : ''}">${b.next ? 'Next · ' + STG_L[b.next].toLowerCase() : 'Collected'}</span></div><div class="ovg-stages">${stages}</div>${lines}${act}</div>`; };
    const hist = R.history.length ? `<div class="ovg-card soft"><div class="ovg-crumb">Returns · last 5 weeks</div><div class="ovg-hist h"><div>Batch</div><div>Supplier</div><div>Rejected</div><div style="text-align:right">Units</div><div>Collected</div><div>Storage</div><div style="text-align:right">Goods USD</div></div>${R.history.map(h => `<div class="ovg-hist"><div><b>${esc(h.ref)}</b></div><div>${esc(h.supplier)}</div><div>${esc(fmtD(h.rejected_at))}</div><div style="text-align:right">${nf(h.units)}</div><div style="${h.collected_at ? '' : 'color:' + C.mute}">${h.collected_at ? esc(fmtD(h.collected_at)) : h.state === 'rejected' ? 'to pick' : h.state}</div><div>${h.storage_days ? h.storage_days + ' day' + (h.storage_days === 1 ? '' : 's') + (h.collected_at ? '' : ' · running') : '—'}</div><div style="text-align:right">${nf(h.value)}</div></div>`).join('')}</div>` : '';
    root.innerHTML = `<div class="ovg-head"><div><div class="ovg-crumb">Pinpoint · VelOzity · client ${esc(d.client)} · Operations</div><h1 class="ovg-h1">Overages · returns</h1><div class="ovg-sub">The rejected lines, batched per supplier and week. Pick, pack, tell the supplier, mark collected — each with a date and who. Charges follow on the RTV invoice.</div></div><div style="display:flex;flex-direction:column;align-items:flex-end;gap:6px">${seg}</div></div>
      ${R.batches.length ? R.batches.map(bat).join('') : `<div class="ovg-empty">Nothing to return. Rejected lines become a batch here the moment they are rejected.</div>`}${hist}`;
    root.querySelectorAll('[data-tab]').forEach(b => b.onclick = () => { S.tab = b.dataset.tab; paint(); });
    root.querySelectorAll('[data-pick]').forEach(i => i.onchange = () => { S.pick[i.dataset.pick] = Number(i.value); });
    root.querySelectorAll('[data-uids]').forEach(t => t.oninput = () => { const n = t.value.split(/[\s,;]+/).filter(Boolean).length; const want = Number((root.querySelector(`[data-pick="${t.dataset.uids}"]`) || {}).value || 0); const m = root.querySelector(`[data-uidn="${t.dataset.uids}"]`); if (m) { m.textContent = `${n} UID${n === 1 ? '' : 's'}${n === want ? ' · matches the units picked' : ' · ' + want + ' picked — counts must match'}`; m.style.color = n === want ? '' : C.rose; } });
    root.querySelectorAll('[data-pdf]').forEach(b => b.onclick = () => { const [bid, kind] = b.dataset.pdf.split('/'); pdfOpen('/overages/returns/' + bid + '/pdf/' + kind); });
    root.querySelectorAll('[data-stage]').forEach(b => b.onclick = () => { const bid = b.dataset.bid, st = b.dataset.stage; const body = { stage: st };
      if (st === 'picked') { body.picked = {}; body.uids = {}; root.querySelectorAll('[data-pick]').forEach(i => { body.picked[i.dataset.pick] = Number(i.value); }); root.querySelectorAll('[data-uids]').forEach(t => { body.uids[t.dataset.uids] = t.value.split(/[\s,;]+/).map(x => x.trim()).filter(Boolean); }); }
      if (st === 'packed') { body.cartons = Number((el('ovg-cart-' + bid) || {}).value) || 1; body.labels = Number((el('ovg-lab-' + bid) || {}).value) || 0; }
      if (st === 'collected') { body.date = (el('ovg-cd-' + bid) || {}).value; const by = ((el('ovg-cb-' + bid) || {}).value || '').trim(); body.by = by; if (/^[A-Z0-9-]{8,}$/i.test(by.replace(/\s+/g, ''))) { body.mode = 'courier'; body.courier_ref = by; } }
      act(async () => { await req('/overages/returns/' + bid + '/stage', { method: 'POST', body: JSON.stringify(body) }); S.pick = {}; await loadReturns(); }); });
    root.querySelectorAll('[data-release]').forEach(b => b.onclick = () => { if (!confirm('Put these UIDs back into the client\'s stock and the batch back to "rejected"? Use this when the wrong cartons were pulled.')) return; act(async () => { await req('/overages/returns/' + b.dataset.release + '/release', { method: 'POST', body: '{}' }); await loadReturns(); }); });
    root.querySelectorAll('[data-tell]').forEach(b => b.onclick = () => { const bid = b.dataset.tell; const to = (el('ovg-to-' + bid) || {}).value; act(async () => { const r = await req('/overages/returns/' + bid + '/tell', { method: 'POST', body: JSON.stringify(to != null ? { supplier_email: to } : {}) }); await loadReturns(); if (r && r.to) setTimeout(() => alert('Return note sent to ' + r.to.join(', ')), 50); }); });
  }
  async function pdfOpen(path) { try { const t = await tok(); const h = {}; if (t) h.Authorization = 'Bearer ' + t; if (window.pinpointClient) h['x-pinpoint-client'] = window.pinpointClient; const r = await fetch(apiBase() + path, { headers: h }); if (!r.ok) throw new Error('HTTP ' + r.status); const u = URL.createObjectURL(await r.blob()); window.open(u, '_blank'); } catch (e) { alert('Could not open the PDF: ' + e.message); } }

  // ── the page ──
  function page() {
    let sec = el('page-overages'); if (!sec) { sec = document.createElement('section'); sec.id = 'page-overages'; sec.className = 'hidden'; document.body.appendChild(sec); }
    if (!el('ovg-root')) { const r = document.createElement('div'); r.id = 'ovg-root'; r.className = 'ovg-root'; sec.appendChild(r); }
    return sec;
  }
  async function show() {
    styles(); const sec = page(); sec.classList.remove('hidden'); sec.style.display = 'block'; const root = el('ovg-root');
    if (!_data) root.innerHTML = `<div class="ovg-empty">Loading overages…</div>`;
    try { await load(true); paint(); } catch (e) { root.innerHTML = `<div class="ovg-empty">${esc(e.status === 404 ? 'Overages are not on for ' + (window.pinpointClient || 'this client') + '.' : e.message)}</div>`; }
  }
  window.showOveragesPage = show;

  // ── Insights → Overages: the pattern, no buttons ──
  async function insights(root) {
    styles(); root.innerHTML = `<div class="ovg-empty">Loading…</div>`; let d; try { d = await req('/overages?sync=0'); } catch (e) { root.innerHTML = `<div class="ovg-empty">${esc(e.status === 404 ? 'Overages are not on for this client.' : e.message)}</div>`; return; }
    const by = { supplier: 'Supplier', brand: 'Brand', dept: 'Department' }; let view = 'supplier';
    const paintIns = () => { const H = d.history; const rowsObj = H.by[view]; const names = Object.keys(rowsObj).sort((a, b) => rowsObj[b].value.reduce((x, y) => x + y, 0) - rowsObj[a].value.reduce((x, y) => x + y, 0));
      root.innerHTML = `<div class="ovg-ins"><div style="display:flex;justify-content:space-between;align-items:flex-end;gap:12px;flex-wrap:wrap"><div><div style="font-size:14px;font-weight:700">Over plan · last 5 weeks before ${esc(d.label)}</div><div class="ovg-note">units above tolerance, value at the plan's unit cost · ${H.weeks.map(w => w.label).join(' · ')}</div></div><div style="font-size:16px;font-weight:700">${usd(H.totals.value)} <span class="ovg-note">· ${nf(H.totals.units)} units · ${nf(H.totals.rejected_units)} returned</span></div></div>
        <div class="ovg-tabs" style="align-self:flex-start">${Object.entries(by).map(([k, l]) => `<button type="button" class="ovg-tab ${view === k ? 'on' : ''}" data-ins="${k}">By ${l.toLowerCase()}</button>`).join('')}</div>
        ${names.length ? `<table><thead><tr><th>${by[view]}</th><th>${H.weeks.map(w => w.label).join(' · ')}</th><th class="r">Units</th><th class="r">USD</th><th class="r">Rejected</th></tr></thead><tbody>${names.map(n => { const h = rowsObj[n]; const dd = view === 'dept' && d.departments[n]; return `<tr><td><b>${esc(view === 'dept' && dd && dd.name ? n + ' · ' + dd.name : n)}</b>${dd && dd.admin ? `<div class="ovg-note">${esc(dd.admin)}</div>` : ''}</td><td>${h.units.map(pill).join('')}</td><td class="r">${nf(h.units.reduce((a, b) => a + b, 0))}</td><td class="r"><b>${nf(h.value.reduce((a, b) => a + b, 0))}</b></td><td class="r" style="color:${h.rejected_units ? C.rose : C.mute}">${nf(h.rejected_units)}</td></tr>`; }).join('')}</tbody></table>` : `<div class="ovg-empty">No overages in the five weeks before ${esc(d.label)}.</div>`}
        <div class="ovg-note">Pills: ${pill(0)} none · ${pill(5)} 1–19 · ${pill(20)} 20+ units over. This week (${esc(d.label)}): ${d.stats.lines} line${d.stats.lines === 1 ? '' : 's'} · ${nf(d.stats.units)} units · ${usd(d.stats.value)}${d.stats.open ? ' · ' + d.stats.open + ' to decide' : ''} — <a href="#overages" onclick="event.preventDefault();window.show('#overages')" style="color:${C.rose};font-weight:600">open Overages</a></div></div>`;
      root.querySelectorAll('[data-ins]').forEach(b => b.onclick = () => { view = b.dataset.ins; paintIns(); }); };
    paintIns();
  }
  window._overages = { show, insights, status: () => _status, refresh: () => load(true).then(paint) };

  function boot() {
    styles(); let last = null;
    setInterval(() => { const k = (window.pinpointClient || '') + '|' + (window.Clerk?.session ? 1 : 0); if (k !== last) { last = k; _data = null; _week = null; S.sel.clear(); S.open = null; status(); const sec = el('page-overages'); if (sec && sec.style.display === 'block') show(); } }, 1500);
    setInterval(status, 5 * 60 * 1000);
    // the Control Tower repaints its rows; put ours back each time
    const fa = () => { const h = el('flow-actions'); if (h && !h.__ovgObs) { h.__ovgObs = true; new MutationObserver(() => { if (!h.querySelector('.pn-ct-ovg')) ctRow(); }).observe(h, { childList: true }); ctRow(); } };
    fa(); new MutationObserver(fa).observe(document.body, { childList: true, subtree: true });
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
})();
