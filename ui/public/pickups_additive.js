/* ── VelOzity Pinpoint — Pickups (door-to-door clients) ──
   The page a door-to-door client's ops team lives in: every collection across live bookings —
   supplier, booking, the goods-ready day, what is being collected, the supplier's documents, and
   whether it was collected on the day. Same five colours as the dashboard: booked (white) · at
   risk (amber: the day has passed, not collected) · on time (lime: collected on the day) · late
   (red: collected after it) · not accepted (grey: the booking is still with the client).
   VelOzity marks a collection from the row; the client sees it; Trends' pickup punctuality reads it.

   Owns #receiving when the client has capability pickup_receiving (the nav item already reads
   "Pickups" for them); every other client keeps the Receiving Ops page untouched.
   Data: GET /bookings/pickups; POST /bookings/:id/pickups/:pid/collected (staff). */
;(function () {
  'use strict';
  if (window.__PP_PICKUPS__) return; window.__PP_PICKUPS__ = true;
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
  const SC = { not_accepted: { col: '#8E8E93', text: '#4A4A4F', label: 'not accepted' }, booked: { col: '#C7C7CC', text: '#1C1C1E', label: 'to collect' }, on_time: { col: '#C8F902', text: '#3E6B12', label: 'collected on the day' }, at_risk: { col: '#F5BD25', text: '#7A5A00', label: 'overdue' }, late: { col: '#E24B4A', text: '#C0392B', label: 'collected late' } };
  const DAY = 86400000; const monday = (d) => { const x = new Date(String(d).slice(0, 10) + 'T00:00:00Z'); x.setUTCDate(x.getUTCDate() - ((x.getUTCDay() + 6) % 7)); return x.toISOString().slice(0, 10); };
  const wk = (ws) => { const d = new Date(ws + 'T00:00:00Z'); const x = new Date(d); x.setUTCDate(x.getUTCDate() - ((x.getUTCDay() + 6) % 7) + 3); const f = new Date(Date.UTC(x.getUTCFullYear(), 0, 4)); return 'W' + (1 + Math.round(((x - f) / DAY - 3 + ((f.getUTCDay() + 6) % 7)) / 7)); };
  const st = { data: null, err: null, chip: 'open', supplier: '', q: '', isOpen: false, timer: null };
  window._pickups = { state: st };
  const hasCap = () => !!window.pinpointPartnerOps || (Array.isArray(window.pinpointCaps) && window.pinpointCaps.includes('pickup_receiving') && window.pinpointCaps.includes('bookings'));
  const collectedPath = (bk, pid) => window.pinpointPartnerOps ? `/partner/ops/pickups/${bk}/${pid}/collected` : `/bookings/${bk}/pickups/${pid}/collected`;

  function styles() {
    if (el('pk-css')) return; const s = document.createElement('style'); s.id = 'pk-css';
    s.textContent = `
      #page-pickups{padding:0;} .pk{color:${C.ink};padding:4px 0 32px;display:flex;flex-direction:column;gap:14px;} .pk *{box-sizing:border-box;}
      .pk-eyebrow{font-size:10px;letter-spacing:.12em;text-transform:uppercase;color:${C.mute};font-weight:600;} .pk-h1{font-size:26px;font-weight:600;letter-spacing:-.02em;line-height:1.15;margin:4px 0 0;} .pk-h1 em{font-style:normal;color:${C.wine};}
      .pk-head{display:flex;align-items:flex-end;justify-content:space-between;gap:16px;flex-wrap:wrap;}
      .t{transition:transform .18s ease,box-shadow .18s ease;} .t:hover{transform:translateY(-3px);box-shadow:0 12px 28px rgba(0,0,0,.09);}
      .pk-tiles{display:grid;grid-template-columns:repeat(5,minmax(0,1fr));gap:12px;} .pk-tile{background:#fff;border:0.5px solid ${C.line};border-radius:12px;padding:12px 16px;text-align:left;font:inherit;color:${C.ink};cursor:pointer;} .pk-tile .k{font-size:9px;letter-spacing:.08em;text-transform:uppercase;color:${C.dim};font-weight:600;} .pk-tile .v{font-size:20px;font-weight:700;margin-top:2px;line-height:1.1;} .pk-tile .s{font-size:10.5px;color:${C.mute};margin-top:2px;}
      .pk-card{background:#fff;border:0.5px solid ${C.line};border-radius:14px;padding:14px 18px;} .pk-bar{display:flex;gap:10px;align-items:center;flex-wrap:wrap;} .pk-chips{display:flex;gap:5px;flex-wrap:wrap;} .pk-chips button{font:inherit;font-size:11px;border:0.5px solid rgba(0,0,0,.14);background:#fff;border-radius:999px;padding:4px 11px;cursor:pointer;} .pk-chips button.on{background:${C.ink};color:#fff;border-color:${C.ink};}
      .pk-bar select,.pk-bar input{font:inherit;font-size:12px;border:0.5px solid rgba(0,0,0,.18);border-radius:999px;padding:5px 10px;background:#fff;} .pk-bar input{width:220px;}
      .pk-wk{font-size:10px;letter-spacing:.08em;text-transform:uppercase;color:${C.dim};font-weight:600;padding:14px 0 6px;border-bottom:0.5px solid ${C.line};display:flex;justify-content:space-between;} .pk-wk b{color:${C.ink};}
      .pk-row{display:grid;grid-template-columns:14px 1.5fr 110px 100px 1.4fr 110px 1.2fr auto;gap:12px;align-items:center;padding:10px 6px;border-bottom:0.5px solid rgba(0,0,0,.05);font-size:12px;border-radius:8px;} .pk-row:hover{background:#FAFAF8;} .pk-row .dot{width:10px;height:10px;border-radius:50%;border:1.5px solid ${C.ink};} .pk-row .sup b{display:block;font-size:12.5px;} .pk-row .sup small{color:${C.dim};font-size:10.5px;display:block;} .pk-row a{color:${C.wine};font-weight:600;text-decoration:none;cursor:pointer;} .pk-row .st{font-weight:600;} .pk-row .dim{color:${C.mute};font-size:11px;}
      .pk-row .act{display:flex;gap:6px;justify-content:flex-end;} .pk-btn{font:inherit;font-size:11px;font-weight:600;border-radius:999px;padding:4px 10px;cursor:pointer;border:0.5px solid ${C.ink};background:#fff;color:${C.ink};} .pk-btn.wine{background:${C.wine};border-color:${C.wine};color:#fff;} .pk-btn.x{border-color:rgba(0,0,0,.14);color:${C.mute};}
      .pk-docs{font-size:11px;} .pk-docs.ok{color:#3E6B12;} .pk-docs.no{color:#B08400;font-weight:600;}
      .pk-empty{text-align:center;color:${C.mute};padding:30px 20px;font-size:12.5px;}
      @media(max-width:1100px){.pk-tiles{grid-template-columns:repeat(2,1fr);} .pk-row{grid-template-columns:14px 1fr 1fr;} .pk-row .hide{display:none;}}
    `; document.head.appendChild(s);
  }

  // ── route: #receiving for a pickup client ──
  const PAGES = ['page-dashboard', 'page-intake', 'page-exec', 'page-receiving', 'page-reports', 'page-map', 'page-finance', 'page-d2d', 'page-elevate', 'page-uid-labels', 'page-flow', 'page-performance', 'page-simulator', 'page-products', 'page-bookings', 'page-home', 'page-shelf', 'page-insights'];
  function section() { let s = el('page-pickups'); if (!s) { s = document.createElement('section'); s.id = 'page-pickups'; s.className = 'hidden'; s.style.display = 'none'; const main = document.querySelector('main.vo-wrap') || document.querySelector('main') || document.body; main.appendChild(s); } return s; }
  function wrapRouter() {
    if (window.__pkRouted) return; window.__pkRouted = true; const orig = window.show;
    window.show = function (hash) {
      let h = String(hash || location.hash || '').trim(); if (h.startsWith('#/')) h = '#' + h.slice(2);
      if ((h === '#receiving' || h === '#pickups') && hasCap()) {
        PAGES.forEach(id => { const p = el(id); if (p) { p.classList.add('hidden'); p.style.display = 'none'; } }); if (typeof window.hideReceivingPage === 'function') { try { window.hideReceivingPage(); } catch (_) {} }
        if (location.hash !== '#receiving') history.replaceState(null, '', '#receiving');
        const s = section(); s.classList.remove('hidden'); s.style.display = 'block'; document.querySelectorAll('.pn-nav-item').forEach(x => x.classList.remove('active')); const n = el('nav-receiving'); if (n) n.classList.add('active');
        st.isOpen = true; open().catch(e => console.error('[pickups] open failed', e)); return;
      }
      st.isOpen = false; const s = el('page-pickups'); if (s) { s.classList.add('hidden'); s.style.display = 'none'; } clearTimeout(st.timer);
      if (typeof orig === 'function') return orig.apply(this, arguments);
    };
  }
  async function open() {
    styles(); section(); st.err = null; if (!st.data) render();
    try { st.data = await req(window.pinpointPartnerOps ? '/partner/ops/pickups' : '/bookings/pickups'); } catch (e) { st.err = e; }
    render(); clearTimeout(st.timer); if (st.isOpen) st.timer = setTimeout(() => { if (st.isOpen) open(); }, 60000);
  }

  // ── render ──
  function rowHtml(r, d) {
    const S = SC[r.state] || SC.booked; const t = d.today;
    const when = r.collected_at ? `<span class="st" style="color:${S.text}">${dmy(r.collected_at)}${r.days_vs_ready > 0 ? ` · +${r.days_vs_ready} d` : r.days_vs_ready != null ? ' · on the day' : ''}</span><div class="dim">${r.collected_source === 'receiving' ? 'from the receiving scan' : 'marked by VelOzity'}${r.collected_note ? ' · ' + esc(r.collected_note) : ''}</div>`
      : r.state === 'not_accepted' ? `<span class="dim">waiting for the booking to be accepted</span>` : r.state === 'at_risk' ? `<span class="st" style="color:${S.text}">not yet — ${Math.max(1, Math.round((new Date(t) - new Date(r.ready_date)) / DAY))} d past goods-ready</span>` : `<span class="dim">${r.ready_date === t ? 'today' : 'due ' + dmy(r.ready_date)}</span>`;
    const docs = r.documents && r.documents.required ? `<span class="pk-docs ${r.documents.complete ? 'ok' : 'no'}">${r.documents.done} of ${r.documents.required}${r.documents.complete ? ' in' : ' awaited'}</span>` : `<span class="dim">—</span>`;
    const lines = `${r.lines.length} line${r.lines.length === 1 ? '' : 's'} · ${nf(r.units)} u${r.cartons ? ` · ${nf(r.cartons)} ctn` : ''}${r.cbm ? ` · ${r.cbm} cbm` : ''}<div class="dim" style="white-space:nowrap;overflow:hidden;text-overflow:ellipsis;max-width:260px">${esc(r.lines.slice(0, 3).map(l => (l.description || l.sku_code || l.po_number) + (l.units ? ' ' + nf(l.units) : '')).join(' · '))}${r.lines.length > 3 ? ' …' : ''}</div>`;
    const act = d.internal && r.booking_status === 'confirmed' ? (r.collected_at && r.collected_source === 'marked' ? `<button class="pk-btn x" data-clear="${esc(r.id)}" data-bk="${esc(r.booking_id)}">clear</button>` : r.collected_at ? '' : `<button class="pk-btn${r.state === 'at_risk' ? ' wine' : ''}" data-collect="${esc(r.id)}" data-bk="${esc(r.booking_id)}" data-sup="${esc(r.supplier)}">Mark collected</button>`) : '';
    return `<div class="pk-row" data-id="${esc(r.id)}"><span class="dot" style="background:${S.col};${r.state === 'booked' ? 'background:#fff' : ''}"></span>
      <div class="sup"><b>${esc(r.supplier)}</b><small>${esc([r.city, r.country].filter(Boolean).join(', '))}${r.contact ? ' · ' + esc(r.contact) : ''}${d.internal && !r.contact_email ? ' · <span style="color:#B08400">no e-mail</span>' : ''}</small></div>
      <div><a data-go="${esc(r.booking_id)}">${esc(r.ref)}</a><div class="dim">${esc(r.mode)}${r.need_by_date ? ' · needed ' + dmy(r.need_by_date) : ''}</div></div>
      <div class="hide"><b>${dmy(r.ready_date)}</b><div class="dim">goods ready${r.ready_note ? ' · ' + esc(r.ready_note) : ''}</div></div>
      <div class="hide">${lines}</div><div class="hide">${docs}</div><div>${when}</div><div class="act">${act}</div></div>`;
  }
  function render() {
    const s = section(); styles(); const d = st.data;
    const head = `<div class="pk-head"><div><div class="pk-eyebrow">Pickups · ${esc(window.pinpointClient || (st.data && st.data.client) || '')}${window.pinpointPartnerOps ? ' · partner view' : ''}</div><h1 class="pk-h1">What we collect, <em>and when</em></h1></div>${window.pinpointPartnerOps ? '' : `<button class="pk-btn wine" style="height:36px;padding:0 16px;font-size:12.5px" data-act="new">+ New booking</button>`}</div>`;
    let body = '';
    if (st.err) body = `<div class="pk-empty">${esc(st.err.status === 404 ? 'Bookings are not switched on for this client.' : st.err.message || 'Could not load')}</div>`;
    else if (!d) body = `<div class="pk-empty">Loading…</div>`;
    else {
      const T = d.tiles; const all = d.pickups;
      const tiles = `<div class="pk-tiles">
        <button class="pk-tile t" data-chip="due"><div class="k">Due this week</div><div class="v">${T.due_this_week}</div><div class="s">goods ready ${dmy(monday(d.today))} – ${dmy(new Date(new Date(monday(d.today) + 'T00:00:00Z').getTime() + 6 * DAY).toISOString().slice(0, 10))}</div></button>
        <button class="pk-tile t" data-chip="overdue"><div class="k">Overdue</div><div class="v" style="color:${T.overdue ? '#B08400' : C.ink}">${T.overdue}</div><div class="s">${T.overdue ? 'goods-ready day passed, not collected' : 'nothing past its day'}</div></button>
        <button class="pk-tile t" data-chip="collected"><div class="k">Collected · 30 days</div><div class="v">${T.collected_30d}</div><div class="s">${T.collected_30d ? 'pickups' : 'none yet'}</div></button>
        <button class="pk-tile t" data-chip="collected"><div class="k">On the day</div><div class="v" style="color:${T.on_the_day_pct == null ? C.ink : T.on_the_day_pct >= 80 ? '#3E6B12' : T.on_the_day_pct >= 50 ? '#B08400' : C.wine}">${T.on_the_day_pct == null ? '—' : T.on_the_day_pct + '%'}</div><div class="s">${T.on_the_day_pct == null ? 'no history yet' : `average slip ${T.avg_slip_days} d`}</div></button>
        <button class="pk-tile t" data-chip="pending"><div class="k">Awaiting acceptance</div><div class="v" style="color:${T.awaiting_acceptance ? C.wine : C.ink}">${T.awaiting_acceptance}</div><div class="s">${T.awaiting_acceptance ? 'pickups on bookings not yet accepted' : 'every booking accepted'}</div></button></div>`;
      const q = st.q.toLowerCase();
      const rows = all.filter(r => (st.chip === 'all') || (st.chip === 'open' && r.booking_status === 'confirmed' && !r.collected_at) || (st.chip === 'due' && !r.collected_at && r.booking_status === 'confirmed' && r.ready_date && monday(r.ready_date) === monday(d.today)) || (st.chip === 'overdue' && r.state === 'at_risk') || (st.chip === 'collected' && r.collected_at) || (st.chip === 'pending' && r.booking_status !== 'confirmed'))
        .filter(r => !st.supplier || r.supplier === st.supplier).filter(r => !q || [r.supplier, r.ref, r.city, ...r.lines.map(l => (l.description || '') + ' ' + (l.sku_code || '') + ' ' + (l.po_number || ''))].some(v => v && String(v).toLowerCase().includes(q)));
      const groups = []; for (const r of rows) { const w = r.ready_date ? monday(r.ready_date) : 'none'; let g = groups.find(x => x.w === w); if (!g) { g = { w, rows: [] }; groups.push(g); } g.rows.push(r); }
      const CH = [['open', 'To collect'], ['due', 'Due this week'], ['overdue', 'Overdue'], ['collected', 'Collected'], ['pending', 'Awaiting acceptance'], ['all', 'All']];
      const bar = `<div class="pk-bar"><div class="pk-chips">${CH.map(([k, l]) => `<button data-chip="${k}" class="${st.chip === k ? 'on' : ''}">${l}</button>`).join('')}</div><select data-sup><option value="">every supplier</option>${d.suppliers.map(x => `<option ${st.supplier === x ? 'selected' : ''}>${esc(x)}</option>`).join('')}</select><input data-q placeholder="find a supplier, booking, PO or product" value="${esc(st.q)}"><span style="font-size:10.5px;color:${C.dim};margin-left:auto">${rows.length} of ${all.length} · <i style="display:inline-block;width:8px;height:8px;border-radius:50%;background:#fff;border:1.5px solid ${C.ink};vertical-align:-1px"></i> to collect <i style="display:inline-block;width:8px;height:8px;border-radius:50%;background:${C.amber};border:1.5px solid ${C.ink};vertical-align:-1px;margin-left:6px"></i> overdue <i style="display:inline-block;width:8px;height:8px;border-radius:50%;background:${C.lime};border:1.5px solid ${C.ink};vertical-align:-1px;margin-left:6px"></i> on the day <i style="display:inline-block;width:8px;height:8px;border-radius:50%;background:${C.red};border:1.5px solid ${C.ink};vertical-align:-1px;margin-left:6px"></i> late</span></div>`;
      const list = groups.length ? groups.map(g => `<div class="pk-wk"><span>${g.w === 'none' ? 'No goods-ready date yet' : `<b>${wk(g.w)}</b> · week of ${dmy(g.w)}${g.w === monday(d.today) ? ' · this week' : ''}`}</span><span>${g.rows.length} pickup${g.rows.length === 1 ? '' : 's'} · ${nf(g.rows.reduce((a, r) => a + r.units, 0))} units</span></div>${g.rows.map(r => rowHtml(r, d)).join('')}`).join('')
        : `<div class="pk-empty">${all.length ? 'Nothing matches.' : 'No pickups yet — they appear here once a booking is accepted.' + (window.pinpointPartnerOps || window.pinpointIsPartner ? '' : ' <a data-act="new" style="color:' + C.wine + ';font-weight:600;cursor:pointer">Make a booking</a>.')}</div>`;
      body = tiles + `<div class="pk-card">${bar}${list}</div>`;
    }
    s.innerHTML = `<div class="pk">${head}${body}</div>`; wire(s);
  }
  function wire(s) {
    s.querySelectorAll('[data-act="new"]').forEach(b => b.onclick = () => window.show('#bookings/new'));
    s.querySelectorAll('[data-chip]').forEach(b => b.onclick = () => { st.chip = b.getAttribute('data-chip'); render(); });
    const sup = s.querySelector('[data-sup]'); if (sup) sup.onchange = () => { st.supplier = sup.value; render(); };
    const q = s.querySelector('[data-q]'); if (q) q.oninput = () => { st.q = q.value; const at = q.selectionStart; render(); const n = s.querySelector('[data-q]'); n.focus(); try { n.setSelectionRange(at, at); } catch (_) {} };
    s.querySelectorAll('[data-go]').forEach(a => a.onclick = () => { if (window.pinpointPartnerOps) { if (window._ops) window._ops.open(a.getAttribute('data-go')); } else window.show('#bookings/' + a.getAttribute('data-go')); });
    s.querySelectorAll('[data-collect]').forEach(b => b.onclick = async () => { const date = prompt(`Collected at ${b.getAttribute('data-sup')} — on which day? (YYYY-MM-DD, blank = today)`, st.data.today); if (date === null) return; const note = prompt('Anything to note? (cartons short, late at the gate…) — optional', ''); if (note === null) return;
      try { await req(collectedPath(b.getAttribute('data-bk'), b.getAttribute('data-collect')), { method: 'POST', body: JSON.stringify({ date: date.trim() || undefined, note }) }); await open(); } catch (e) { alert(e.message); } });
    s.querySelectorAll('[data-clear]').forEach(b => b.onclick = async () => { if (!confirm('Clear this collection?')) return; try { await req(collectedPath(b.getAttribute('data-bk'), b.getAttribute('data-clear')), { method: 'POST', body: JSON.stringify({ clear: true }) }); await open(); } catch (e) { alert(e.message); } });
  }

  function boot() { styles(); wrapRouter(); if (/^#(receiving|pickups)$/.test(location.hash) && hasCap()) window.show('#receiving'); }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
  window.addEventListener('tenancy:ready', () => { if (/^#(receiving|pickups)$/.test(location.hash) && hasCap() && !st.isOpen) window.show('#receiving'); });
  window._pickups.render = render; window._pickups.open = open;
})();
