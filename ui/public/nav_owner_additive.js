/* ── VelOzity Pinpoint — the menu has one owner ──
   Every module used to add, hide, re-order or remove menu items on its own timer or observer, and
   the bar settled differently each load depending on who ran last. Now a module REGISTERS what it
   offers — id, label, page, the capability or identity it needs — and this one pass decides what
   shows, in the fixed order, from the resolved identity (org type, partner mode, capabilities,
   role). It runs when identity resolves, on registration, on a hash change, when something else
   adds or removes a bar item, and on a slow heartbeat; it writes only what differs, so passes are
   free when nothing changed and can never loop. Modules keep their page; the bar is not theirs.

     pinpointNav.register({ id, label, href, onClick, cap | caps:[any of], internalOnly,
                            partner: 'ok' | 'hide' | 'only', rolesNot: [...], partnerOpsRoleOk,
                            when(identity), labelFn(identity), off })
     pinpointNav.onSettle(fn)   a hook run after visibility, before ordering (the Operations and
                                Reports & Insights groups live here) — must be idempotent
     pinpointNav.set(id, patch) change a registered spec (e.g. off: true after an auth failure)
     pinpointNav.settle()       run the pass now; schedule() runs it on the next tick

   Identity is read from the globals tenancy_additive publishes: pinpointIsInternal, pinpointIsPartner,
   pinpointPartnerOps, pinpointCaps, _pnRoleKey. Loaded before every module that has a menu item. */
(function () {
  'use strict';
  if (window.pinpointNav) return;
  // The static items in index.html and what gates them (mirrors tenancy_additive's NAV_CAPS).
  const NAV_CAPS = { 'nav-weekhub': 'week_hub', 'nav-receiving': 'receiving_ops', 'nav-vas-labelling': 'vas_labelling', 'nav-exec': 'executive', 'nav-map': 'live_map', 'nav-reports': 'reports' };
  const NAV_ORDER = ['nav-home', 'nav-weekhub', 'nav-bookings', 'nav-ops-dd', 'nav-ops', 'nav-receiving', 'nav-map', 'nav-products', 'nav-vas-dd', 'nav-perf-dd', 'nav-exec', 'nav-performance', 'nav-reports', 'nav-insights', 'nav-supplier-perf', 'nav-intel-dd', 'nav-whatif', 'nav-pulse', 'nav-aqi', 'nav-finance'];
  function orderNav() {
    const nav = document.getElementById('pn-nav-items'); if (!nav) return;
    const want = NAV_ORDER.map(id => document.getElementById(id)).filter(n => n && n.parentNode === nav);
    const now = [...nav.children].filter(n => want.includes(n)); if (want.every((n, i) => n === now[i])) return;
    for (const n of want) nav.appendChild(n);
  }
  window.pinpointOrderNav = orderNav;
  // ── The menu has one owner ──
  // Every module used to add, hide, re-order or remove menu items on its own timer or observer, and
  // the bar settled differently each load depending on who ran last. Now a module REGISTERS what it
  // offers — id, label, page, the capability or identity it needs — and this one pass decides what
  // shows, in the fixed order, from the resolved identity (org type, partner mode, capabilities,
  // role). It runs when identity resolves, on registration, on a hash change, when something else
  // adds or removes a bar item, and on a slow heartbeat; it writes only what differs, so passes are
  // free when nothing changed and can never loop. Modules keep their page; the bar is not theirs.
  //
  //   pinpointNav.register({ id, label, href, onClick, cap | caps:[any of], internalOnly,
  //                          partner: 'ok' | 'hide' | 'only', rolesNot: [...], partnerOpsRoleOk,
  //                          when(identity), labelFn(identity), off })
  //   pinpointNav.onSettle(fn)   a hook run after visibility, before ordering (the Operations and
  //                              Reports & Insights groups live here) — must be idempotent
  //   pinpointNav.set(id, patch) change a registered spec (e.g. off: true after an auth failure)
  //   pinpointNav.settle()       run the pass now
  const PARTNER_OPS_NAV = ['nav-home', 'nav-ops', 'nav-products', 'nav-insights'];   // a partner working a client's Operations
  const NAV = { specs: new Map(), hooks: [], post: [], timer: null, busy: false, sig: '' };
  function navIdentity() {
    return { internal: window.pinpointIsInternal === true, partner: !!window.pinpointIsPartner, partnerOps: !!window.pinpointPartnerOps,
             caps: Array.isArray(window.pinpointCaps) ? window.pinpointCaps : null, role: window._pnRoleKey || document.body.getAttribute('data-pn-role') || '',
             hash: String(location.hash || '').split('/')[0] };
  }
  function navVisible(spec, I) {
    if (spec.off) return false;
    if (spec.internalOnly && !I.internal) return false;
    if (spec.partner === 'hide' && I.partner) return false;
    if (spec.partner === 'only' && !I.partner) return false;
    if (spec.rolesNot && spec.rolesNot.includes(I.role) && !(spec.partnerOpsRoleOk && I.partnerOps)) return false;
    if (spec.cap || spec.caps) { if (!I.caps) return false; const any = spec.caps || [spec.cap]; if (!any.some(c => I.caps.includes(c))) return false; }
    if (typeof spec.when === 'function') { try { if (!spec.when(I)) return false; } catch (e) { return false; } }
    if (I.partnerOps && !PARTNER_OPS_NAV.includes(spec.id) && !spec.partnerOpsOk) return false;
    return true;
  }
  function navSettle() {
    const bar = document.getElementById('pn-nav-items'); if (!bar) return;
    const I = navIdentity(); NAV.busy = true;
    try {
      for (const spec of NAV.specs.values()) {
        let a = document.getElementById(spec.id);
        if (!a && spec.label) {
          a = document.createElement('a'); a.className = 'pn-nav-item'; a.id = spec.id; a.href = spec.href || '#'; a.textContent = spec.label; a.style.display = 'none';
          a.addEventListener('click', (e) => { e.preventDefault(); if (spec.onClick) spec.onClick(e); else if (spec.href && typeof window.show === 'function') window.show(spec.href); });
          bar.appendChild(a);
        }
        if (!a) continue;
        const want = navVisible(spec, I) ? '' : 'none';
        if (a.style.display !== want) a.style.display = want;
        if (spec.labelFn) { const t = spec.labelFn(I); if (t && a.textContent !== t && !a.querySelector('*')) a.textContent = t; }
      }
      // A partner working a client's Operations sees the allow-list and nothing else — including items
      // nobody registered (legacy static ones), which would otherwise paint for them.
      if (I.partnerOps) for (const n of bar.querySelectorAll('.pn-nav-item, [id^="nav-"]')) { if (!PARTNER_OPS_NAV.includes(n.id) && !(NAV.specs.get(n.id) || {}).partnerOpsOk && n.style.display !== 'none') n.style.display = 'none'; }
      for (const fn of NAV.hooks) { try { fn(I); } catch (e) {} }
      for (const fn of NAV.post) { try { fn(I); } catch (e) {} }
      orderNav();
      NAV.sig = navSig(bar, I);
    } finally { NAV.busy = false; }
  }
  // The bar's state plus the identity it was settled for: the heartbeat re-settles when either moved.
  const navSig = (bar, I) => [...bar.children].map(n => n.id + ':' + (n.style.display || '')).join(',') + '|' + [I.internal, I.partner, I.partnerOps, I.role, I.hash, (I.caps || ['-']).join('+')].join('|');
  function navSchedule() { clearTimeout(NAV.timer); NAV.timer = setTimeout(navSettle, 25); }
  window.pinpointNav = {
    register(spec) { if (!spec || !spec.id) return; NAV.specs.set(spec.id, Object.assign(NAV.specs.get(spec.id) || {}, spec)); navSchedule(); },
    set(id, patch) { const cur = NAV.specs.get(id); if (cur) { Object.assign(cur, patch || {}); navSchedule(); } },
    onSettle(fn) { if (typeof fn === 'function' && !NAV.hooks.includes(fn)) NAV.hooks.push(fn); navSchedule(); },
    onArranged(fn) { if (typeof fn === 'function' && !NAV.post.includes(fn)) NAV.post.push(fn); navSchedule(); },   // after every hook, before ordering
    settle: navSettle, schedule: navSchedule, identity: navIdentity, visible: (id) => { const s = NAV.specs.get(id); return !!s && navVisible(s, navIdentity()); },
  };
  // The static items in index.html: registered from what already gates them, adopted as they are.
  // The static items carry index.html's role gate too: a known role for the pages, admin for Finance.
  const KNOWN_ROLES = ['org:admin_auth', 'org:member', 'org:client_auth', 'org:supplier_auth', 'org:api_auth'];
  const knownRole = (I) => !I.role || KNOWN_ROLES.includes(I.role);
  for (const [id, cap] of Object.entries(NAV_CAPS)) window.pinpointNav.register({ id, cap, partner: 'ok', when: knownRole });
  window.pinpointNav.register({ id: 'nav-aqi', internalOnly: true });
  window.pinpointNav.register({ id: 'nav-finance', internalOnly: true, when: (I) => I.role === 'org:admin_auth' });
  // VAS parent: shown only while one of its children shows (a hook, since it depends on three others).
  window.pinpointNav.onSettle((I) => {
    const lab = document.getElementById('nav-vas-labelling'), ful = document.getElementById('nav-vas-fulfilment'), uid = document.getElementById('nav-vas-uidlabels'), dd = document.getElementById('nav-vas-dd');
    if (uid && I.caps && !I.caps.includes('vas_labelling') && !I.caps.includes('vas_ops') && uid.style.display !== 'none') uid.style.display = 'none';
    if (dd && I.caps) { const on = [lab, ful, uid].some(n => n && n.style.display !== 'none' && dd.contains(n)); const want = on ? '' : 'none'; if (dd.style.display !== want) dd.style.display = want; }
  });
  window.addEventListener('hashchange', navSchedule);
  window.addEventListener('tenancy:ready', navSchedule);
  // Something else added or removed a bar item: settle again (childList only — attribute flips by a
  // module on its own item are its business and must not restart the pass).
  (function watchBar() { const bar = document.getElementById('pn-nav-items'); if (!bar) return setTimeout(watchBar, 200); new MutationObserver(() => { if (!NAV.busy) navSchedule(); }).observe(bar, { childList: true }); })();
  setInterval(() => { const bar = document.getElementById('pn-nav-items'); if (!bar) return; if (navSig(bar, navIdentity()) !== NAV.sig) navSettle(); }, 1000);

})();
