/* ── VelOzity Pinpoint — nav groups v1 ──
   The header grouped by job, without moving a page or a permission:
     Week Hub · Operations ▾ · Products · Performance ▾ · Intelligence ▾ · Quote Review · Finance
   Operations: Receiving Ops, Transit Movements, Shipments, Operations, Labelling, Fulfilment, UID labels.
   Performance: Executive, Reports & Downloads, Performance, Supplier performance (direct).
   Intelligence: What if (the simulator), Pulse (the conversation, full screen).
   Every item keeps its id, its click and its capability/role gate (nav_owner decides what shows);
   this module only decides where it sits. A group with one visible item shows that item on its
   own; a group with none hides. Hashes unchanged, so Go cards, mails and bookmarks keep working.
   Additive: hooks pinpointNav.onSettle. Pulse opens the rail in its full (conversational) layout. */
(function () {
  if (window.__navGroupsLoaded) return; window.__navGroupsLoaded = true;
  const el = (id) => document.getElementById(id);
  const GROUPS = [
    { id: 'nav-ops-dd', label: 'Operations', members: ['nav-ops', 'nav-receiving', 'nav-map', 'nav-d2d', 'nav-overages', 'nav-vas-labelling', 'nav-vas-fulfilment', 'nav-vas-uidlabels'] },
    { id: 'nav-perf-dd', label: 'Performance', members: ['nav-exec', 'nav-reports', 'nav-performance', 'nav-insights', 'nav-supplier-perf', 'nav-commitments'] },
    { id: 'nav-intel-dd', label: 'Intelligence', members: ['nav-whatif', 'nav-pulse'] },
  ];
  function styles() {
    if (el('navg-css')) return; const s = document.createElement('style'); s.id = 'navg-css'; s.textContent = `
      .pn-nav-menu .pn-nav-item{display:block;padding:8px 11px;border-radius:7px;font-size:12px;font-weight:500;color:#1C1C1E;white-space:nowrap}
      .pn-nav-menu .pn-nav-item.active{background:#990033;color:#fff;box-shadow:none}
      .pn-nav-menu .pn-nav-item small{display:block;font-size:10px;color:#6E6E73;font-weight:400}
      .pn-nav-menu .pn-nav-item.active small{color:rgba(255,255,255,.75)}
      .pn-nav-dd > .pn-nav-item.on-child{color:#990033;font-weight:600}
      #pn-nav-items > .pn-nav-item small{display:none}
    `; document.head.appendChild(s);
  }
  // ── the extra items ──
  function ensureItem(id, label, small, onClick) {
    let a = el(id); if (a) return a;
    a = document.createElement('a'); a.className = 'pn-nav-item'; a.id = id; a.href = '#'; a.innerHTML = label + (small ? `<small>${small}</small>` : '');
    a.onclick = (e) => { e.preventDefault(); e.stopPropagation(); closeAll(); onClick(); };
    const bar = el('pn-nav-items'); if (bar) bar.appendChild(a); return a;
  }
  function extras() {
    const I = window.pinpointNav ? window.pinpointNav.identity() : {}; const partner = !!(window.pinpointIsPartner || window.pinpointPartnerOps);
    const sup = ensureItem('nav-supplier-perf', 'Supplier performance', 'on-time, by supplier', () => { window.show('#reports'); let n = 0; const f = () => { const c = el('rp-supplier-performance'); if (c) c.scrollIntoView({ behavior: 'smooth', block: 'start' }); else if (n++ < 20) setTimeout(f, 250); }; setTimeout(f, 300); });
    sup.style.display = !partner && (el('nav-reports') && el('nav-reports').style.display !== 'none') ? '' : 'none';
    const cmt = ensureItem('nav-commitments', 'Commitments', 'KPI clocks and the scorecard', () => window.show('#commitments'));
    cmt.style.display = !partner && window._commitments && window._commitments.status() && window._commitments.status().shown ? '' : 'none';
    const whatif = ensureItem('nav-whatif', 'What if', 'plan a week or a season', () => window.show('#simulator'));
    whatif.style.display = !partner && (window.pinpointIsInternal || el('wh-btn-sim') || !!document.querySelector('[data-sim-open]')) ? '' : 'none';
    const pulse = ensureItem('nav-pulse', 'Pulse', 'the conversation, full screen', () => { const R = window._pulseRail; if (R && R.enable) { try { if (!R.state.on) R.enable(); R.setSize('full'); } catch (e) { if (typeof window.togglePulse === 'function') window.togglePulse(true); } } else if (typeof window.togglePulse === 'function') window.togglePulse(true); });
    pulse.style.display = !partner && (el('pulse-bar') || window._pulseRail) ? '' : 'none';
  }
  // ── the groups ──
  function closeAll() { document.querySelectorAll('.pn-nav-dd.open').forEach(d => d.classList.remove('open')); }
  function ensureGroup(g) {
    let dd = el(g.id); if (dd) return dd;
    dd = document.createElement('span'); dd.className = 'pn-nav-dd'; dd.id = g.id;
    dd.innerHTML = `<a class="pn-nav-item" href="#" id="${g.id}-top">${g.label} ▾</a><span class="pn-nav-menu" id="${g.id}-menu"></span>`;
    const bar = el('pn-nav-items'); if (bar) bar.appendChild(dd);
    dd.querySelector('a').onclick = (e) => { e.preventDefault(); e.stopPropagation(); const open = dd.classList.contains('open'); closeAll(); if (!open) { dd.classList.add('open'); const close = (ev) => { if (!dd.contains(ev.target)) { dd.classList.remove('open'); document.removeEventListener('click', close); } }; setTimeout(() => document.addEventListener('click', close), 0); } };
    return dd;
  }
  let busy = false;
  function arrange() {
    if (busy) return; busy = true;
    try {
      styles(); extras(); const bar = el('pn-nav-items'); if (!bar) return;
      for (const g of GROUPS) {
        const dd = ensureGroup(g); const menu = el(g.id + '-menu');
        const nodes = g.members.map(el).filter(Boolean);
        const visible = nodes.filter(n => n.style.display !== 'none');
        if (visible.length === 0) { dd.style.display = 'none'; nodes.forEach(n => { if (n.parentNode !== menu) menu.appendChild(n); }); continue; }
        if (visible.length === 1) { dd.style.display = 'none'; const one = visible[0]; if (one.parentNode !== bar) bar.insertBefore(one, dd); nodes.filter(n => n !== one).forEach(n => { if (n.parentNode !== menu) menu.appendChild(n); }); continue; }
        dd.style.display = ''; nodes.forEach(n => { if (n.parentNode !== menu) menu.appendChild(n); });
        const top = el(g.id + '-top'); if (top) top.classList.toggle('on-child', nodes.some(n => n.classList.contains('active')));
      }
      if (bar.classList.contains('pn-settling')) bar.classList.remove('pn-settling');   // first arrangement done: paint the bar
    } catch (e) { console.warn('[nav-groups]', e.message); throw e; } finally { busy = false; }
  }
  function wrapRouter() { /* nothing routed here: Pulse is the rail's full layout, What if is #simulator */ }
  window._navGroups = { arrange };
  function boot() {
    styles(); wrapRouter();
    // after the whole settle (other hooks fold singles away, then ordering), so the counts are final
    const hook = () => { if (window.pinpointNav && window.pinpointNav.onArranged) { window.pinpointNav.onArranged(() => arrange()); } else setTimeout(hook, 200); }; hook();
    setTimeout(() => { const b = el('pn-nav-items'); if (b && b.classList.contains('pn-settling')) b.classList.remove('pn-settling'); }, 3000);
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
})();
