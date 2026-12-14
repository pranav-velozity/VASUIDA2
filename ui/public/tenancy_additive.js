/* ── VelOzity Pinpoint — Tenancy switchers v1 ──
   Client switcher (internal users) + org switcher (multi-org users, e.g. KLN).
   Adds x-pinpoint-client to API calls so writes carry an explicit client.
   Read-only with respect to data — enforcement lands in Step 3C. */
;(function () {
  'use strict';

  const BRAND = '#990033', MID = '#6E6E73', LIGHT = '#AEAEB2';
  const LS_KEY = 'pinpoint.activeClient';
  let _who = null;

  function apiBase() {
    return (document.querySelector('meta[name="api-base"]')?.content || window.apiBase || '').replace(/\/+$/, '');
  }
  async function token() {
    if (window.Clerk && window.Clerk.session) { try { return await window.Clerk.session.getToken(); } catch (e) {} }
    return null;
  }

  // ── active client (internal users only; client/partner orgs derive it server-side) ──
  function getActiveClient() { try { return localStorage.getItem(LS_KEY) || null; } catch (e) { return null; } }
  function setActiveClient(c) {
    try { c ? localStorage.setItem(LS_KEY, c) : localStorage.removeItem(LS_KEY); } catch (e) {}
    window.pinpointClient = c || null;
  }
  window.pinpointClient = getActiveClient();
  // staff pages that work across clients (Quote Review) switch the active client and reload to open a booking
  // A client switch reloads the page — but never with the old client's page still in the URL. The hash is
  // cleared first (or set to the page asked for), a flag marks the reload as a switch so index.html keeps
  // the old layout from painting, and landOnOwnPage below picks the new client's own first page from its
  // capabilities once whoami resolves. Carrying the hash over was the blank page after every switch: Iconic's
  // #week-hub on Shelfbot, Shelfbot's #home on Iconic — a page the new client does not have, so nothing drew.
  function reloadInto(hash) {
    try { sessionStorage.setItem('pp_switching', '1'); } catch (e) {}
    try { history.replaceState(null, '', location.pathname + location.search + (hash ? (hash.startsWith('#') ? hash : '#' + hash) : '')); } catch (e) { location.hash = hash || ''; }
    location.reload();
  }
  window.pinpointSwitchClient = (c, hash) => { setActiveClient(c || null); reloadInto(hash || ''); };

  // ── fetch interceptor: attach the active client to API calls ──
  (function patchFetch() {
    if (window.__pinpointClientFetchPatched) return;
    window.__pinpointClientFetchPatched = true;
    const orig = window.fetch;
    window.fetch = async function (input, init) {
      try {
        const base = apiBase();
        const url = typeof input === 'string' ? input : (input && input.url) || '';
        const active = window.pinpointClient;
        if (base && active && url.startsWith(base)) {
          init = init || {};
          const h = new Headers(init.headers || (typeof input !== 'string' && input.headers) || {});
          if (!h.has('x-pinpoint-client')) h.set('x-pinpoint-client', active);
          init.headers = h;
        }
      } catch (e) { /* never block a request */ }
      return orig.call(this, input, init);
    };
  })();

  // ── Capability-gated nav ──
  // Subtractive only: hide what the active client doesn't have. Never force-show, so the
  // existing role-based gating (e.g. Finance) keeps the final say.
  const NAV_CAPS = {
    'nav-weekhub':        'week_hub',
    'nav-receiving':      'receiving_ops',
    'nav-vas-labelling':  'vas_labelling',
    'nav-exec':           'executive',
    'nav-map':            'live_map',
    'nav-reports':        'reports',
    // nav-finance is deliberately NOT here: Finance is VelOzity's page over every client (admin role from
    // the role gate, internal org from INTERNAL_ONLY below), so a client's own capability list must not
    // decide whether staff can reach it — it hid Finance on Shelfbot, which was provisioned without it.
  };
  // Controls outside the nav that are equally client-specific. These live in the static
  // markup, so without this they paint for every client and only stop being wrong once
  // someone notices. Same treatment as the nav.
  const CTRL_CAPS = {
    'wh-btn-upload':   'plan_upload',
    'btn-upload-plan': 'plan_upload',
    'wh-btn-zero':     'plan_upload',
    'btn-zero-plan':   'plan_upload',
    'wh-btn-zero-uids': 'plan_upload',
    'aq-btn-open':     'air_quotes',
    // 'nav-aqi' is NOT here. Capabilities are resolved for the ACTIVE client, and a
    // VelOzity admin works as ICONIC or EHP through the picker — so a client-scoped
    // capability would hide Quote Review from the very people who need it. It is gated on
    // org type below instead, which follows the person rather than the client they are
    // currently viewing.
  };

  // Elements only ever shown to VelOzity staff, whichever client they are viewing.
  // Finance shows revenue, expenses, margin and the rate card across the whole business,
  // so it follows Quote Review: entitlement comes from the org type, not a client
  // capability. It was granted as a capability to both clients, and the endpoints checked
  // only the Clerk admin role — which a client's own org admin passes.
  const INTERNAL_ONLY = ['nav-aqi', 'nav-finance'];

  // Hidden from partner organisations regardless of capability. A partner resolves to the
  // client that owns its facility, so it inherits that client's capabilities — Kerry
  // Shenzhen sits on VOZ_KY and would otherwise pick up ICONIC's air_quotes.
  const NOT_FOR_PARTNERS = ['aq-btn-open'];

  function applyCapabilityNav() {
    if (!_who) return;
    const r = _who.resolved || {};
    const active = window.pinpointClient || (r.client_ids || [])[0];
    // Identity is published FIRST and unconditionally. It used to sit after the early
    // return below, so an org with no resolvable capabilities — a partner, or an org not
    // yet mapped — never had pinpointIsInternal set, and anything gated on it stayed
    // visible. Internal-only surfaces must fail closed, not open.
    const _wasInternal = window.pinpointIsInternal;
    window.pinpointOrgType = r.org_type || null;
    window.pinpointIsInternal = (r.org_type === 'internal');
    for (const id of INTERNAL_ONLY) {
      const n = document.getElementById(id);
      if (!n) continue;
      if (r.org_type !== 'internal') { n.dataset.ppHidden = '1'; n.style.display = 'none'; }
      else if (n.dataset.ppHidden === '1') { delete n.dataset.ppHidden; n.style.display = ''; }
    }
    window.pinpointIsPartner = (r.org_type === 'partner');
    // Operations-only partner mode (Kerry on a door-to-door client) needs the client's partner_ops AND bookings capabilities —
    // a partner on ICONIC keeps the app exactly as before
    { const c = (r.capabilities && r.capabilities[active]) || []; window.pinpointPartnerOps = window.pinpointIsPartner && c.includes('partner_ops') && c.includes('bookings'); }
    // Tell late-mounting modules the moment identity is known, so they do not sit waiting
    // on a polling interval to discover they are allowed to render. Fired only once every
    // identity flag above is set: it used to fire before pinpointIsPartner, so a module that
    // gates on "partner" (UID labels for the Kerry warehouse) re-checked too early and stayed hidden.
    if (_wasInternal !== window.pinpointIsInternal) {
      try { window.dispatchEvent(new CustomEvent('tenancy:ready')); } catch (e) {}
    }
    for (const id of NOT_FOR_PARTNERS) {
      const n = document.getElementById(id);
      if (!n) continue;
      if (r.org_type === 'partner') { n.dataset.ppHidden = '1'; n.style.display = 'none'; }
    }

    const caps = (r.capabilities && r.capabilities[active]) || null;
    if (!caps) { document.documentElement.classList.remove('pp-booting'); return; }
    for (const [id, cap] of Object.entries(NAV_CAPS)) {
      const n = document.getElementById(id);
      if (n && !caps.includes(cap)) n.style.display = 'none';
    }
    // Hide what is not entitled. Only ever UN-hide something this function hid itself —
    // marked below. A blanket un-hide previously reversed a module's own decision to hide
    // an element after an authorisation failure, putting an internal-only nav item back in
    // front of a client.
    for (const [id, cap] of Object.entries(CTRL_CAPS)) {
      const n = document.getElementById(id);
      if (!n) continue;
      if (!caps.includes(cap)) {
        n.dataset.ppHidden = '1';
        n.style.display = 'none';
      } else if (n.dataset.ppHidden === '1') {
        delete n.dataset.ppHidden;
        n.style.display = '';
      }
    }
    // Expose the resolved set so late-mounting modules can gate themselves without
    // re-fetching whoami, and re-apply when one of them appears.
    window.pinpointCaps = caps;
    orderNav();
    document.documentElement.classList.remove('pp-booting');
    landOnOwnPage(caps, active);
    // If Labelling is hidden, only show the VAS Ops parent when Fulfilment is available.
    const lab = document.getElementById('nav-vas-labelling');
    const ful = document.getElementById('nav-vas-fulfilment');
    const uid = document.getElementById('nav-vas-uidlabels');   // UID labels: staff and partner warehouses
    const dd  = document.getElementById('nav-vas-dd');
    // UID labels is an ICONIC warehouse tool: staff see it only while working as a client with VAS.
    if (uid && !caps.includes('vas_labelling') && !caps.includes('vas_ops')) uid.style.display = 'none';
    if (dd) {
      const labOn = lab && lab.style.display !== 'none';
      const fulOn = ful && ful.style.display !== 'none';
      const uidOn = uid && uid.style.display !== 'none';
      if (!labOn && !fulOn && !uidOn) dd.style.display = 'none';
    }
  }

  // ── one menu order, whoever mounted the item and whenever ──
  // Modules add their nav items at boot in whatever order their scripts load; this puts the menu in
  // the order the pages are used: Dashboard · Week Hub · Bookings · Pickups/Receiving · Transit
  // Movements · Products · VAS Ops · Executive · Performance · Reports & Downloads · Quote Review · Finance.
  const NAV_ORDER = ['nav-home', 'nav-weekhub', 'nav-bookings', 'nav-ops', 'nav-receiving', 'nav-map', 'nav-products', 'nav-vas-dd', 'nav-exec', 'nav-performance', 'nav-reports', 'nav-insights', 'nav-aqi', 'nav-finance'];
  function orderNav() {
    const nav = document.getElementById('pn-nav-items'); if (!nav) return;
    const want = NAV_ORDER.map(id => document.getElementById(id)).filter(n => n && n.parentNode === nav);
    const now = [...nav.children].filter(n => want.includes(n)); if (want.every((n, i) => n === now[i])) return;
    for (const n of want) nav.appendChild(n);
  }
  window.pinpointOrderNav = orderNav;
  setInterval(orderNav, 1000);

  // A client with no Week Hub must never sit on the Week Hub page (it is the router's default, and
  // for them it is an empty frame). Their home is the door-to-door hub when they have it, otherwise
  // the first page their nav actually shows. Only the default landing is redirected — a page the
  // person chose is left alone.
  let _landed = null;
  // Which page a hash needs. The static nav carries most of it (href → id → NAV_CAPS); module pages that
  // mount later are listed here so a deep link into them can be judged before the module exists.
  const HASH_CAPS = { '#home': 'dashboard', '#bookings': 'bookings', '#pickups': 'bookings', '#products': 'bookings', '#simulator': 'bookings', '#d2d': 'freight_d2d', '#performance': null, '#insights': null, '#finance': null, '#aqi': null, '#uid-labels': null };
  function hashCap(h) {
    const k = String(h || '').split('/')[0];
    if (k in HASH_CAPS) return HASH_CAPS[k];
    const a = document.querySelector(`#pn-nav-items a.pn-nav-item[href="${k}"]`);
    return a ? (NAV_CAPS[a.id] === undefined ? null : NAV_CAPS[a.id]) : null;   // unknown hash: not judged
  }
  function defaultLanding(caps) {
    if (window.pinpointPartnerOps) return '#receiving';
    if (caps.includes('week_hub')) return '#week-hub';
    if (caps.includes('dashboard')) return '#home';
    if (caps.includes('freight_d2d')) return '#d2d';
    if (caps.includes('bookings')) return '#bookings';
    const first = [...document.querySelectorAll('#pn-nav-items a.pn-nav-item[href^="#"]')].find(a => a.id !== 'nav-weekhub' && getComputedStyle(a).display !== 'none');
    return first ? first.getAttribute('href') : '#week-hub';
  }
  // Land once per client, deterministically: a page the client has is kept (a deep link into Bookings, say);
  // the default-landing hashes and any page this client lacks go to the client's own first page. The page is
  // shown when its module has drawn it — retried until a page element is visible — never on a timer alone.
  function landOnOwnPage(caps, active) {
    try {
      active = active || window.pinpointClient || 'default';
      if (_landed === active) return;
      _landed = active;
      const h = String(location.hash || ''); const k = h.split('/')[0];
      const generic = !h || h === '#' || k === '#week-hub' || k === '#flow' || k === '#home' || k === '#dashboard' || k === '#operations' || k === '#ops';
      const cap = generic ? undefined : hashCap(k);
      const keep = !generic && (cap === null || caps.includes(cap));
      const target = keep ? h : defaultLanding(caps);
      window.__ppLanding = { client: active, from: h, target, keep, tries: 0, done: false };   // diagnostics: what the landing decided and why
      // After landing, the legacy boot may still fire its own "initial route" (DOMContentLoaded + 50 ms shows the hash
      // it captured — Week Hub) and flip the page back. For three seconds a flip to the legacy default is undone once.
      const done = () => {
        window.__ppLanding.done = true; document.documentElement.classList.remove('pp-switching'); try { sessionStorage.removeItem('pp_switching'); } catch (e) {}
        const want = norm(target.split('/')[0]); const rejected = norm(k);   // the carried-over hash this client does not have
        let n = 0; const guard = setInterval(() => {
          const now = norm(String(location.hash || '').split('/')[0]);
          const flipped = now !== want && (now === '#week-hub' || now === '' || now === '#' || (!keep && now === rejected));
          if (flipped) { window.__ppLanding.undid = (window.__ppLanding.undid || 0) + 1; try { window.show(target); } catch (e) {} }
          if (++n >= 20) clearInterval(guard);
        }, 150);
      };
      if (keep && location.hash === target) { done(); return; }
      let tries = 0, after = null; const norm = (x) => x === '#flow' ? '#week-hub' : x;   // the legacy router rewrites #week-hub to #flow
      const legacy = (id) => id === 'page-flow' || id === 'page-dashboard';
      // the page element each landing draws; unknown hashes count any module page
      const PAGE_OF = { '#week-hub': ['page-flow', 'page-dashboard'], '#home': ['page-home'], '#bookings': ['page-bookings'], '#receiving': ['page-receiving', 'page-pickups'], '#pickups': ['page-pickups'], '#map': ['page-map'], '#reports': ['page-reports'], '#exec': ['page-exec'], '#d2d': ['page-d2d', 'page-sim'], '#products': ['page-shelf', 'page-products'], '#performance': ['page-insights', 'page-performance'], '#simulator': ['page-sim', 'page-simulator'], '#finance': ['page-finance'], '#uid-labels': ['page-uid-labels'] };
      const own = PAGE_OF[norm(target.split('/')[0])] || null;
      const shown = (p) => p.offsetHeight > 40 && getComputedStyle(p).display !== 'none';
      const attempt = () => {
        const now = norm(String(location.hash || '').split('/')[0]);
        // the person moved on: the hash is neither the target nor what our own show() left behind (the legacy
        // router answers an unknown page by staying on Week Hub, which must not count as the person's choice)
        if (after !== null && now && now !== '#' && now !== norm(target.split('/')[0]) && now !== after) { done(); return; }
        try { if (typeof window.show === 'function') window.show(target); } catch (e) {}
        after = norm(String(location.hash || '').split('/')[0]);
        const visible = own ? own.some(id => { const p = document.getElementById(id); return !!p && shown(p); }) : [...document.querySelectorAll('[id^="page-"]')].some(p => !legacy(p.id) && shown(p));
        window.__ppLanding.tries = tries + 1; window.__ppLanding.last = { now, after, visible, hash: location.hash };
        if ((visible && norm(location.hash.split('/')[0]) === norm(target.split('/')[0])) || ++tries > 40) done(); else setTimeout(attempt, 150);
      };
      attempt();
    } catch (e) { document.documentElement.classList.remove('pp-switching'); }
  }

  // ── UI ──
  function styles() {
    if (document.getElementById('tenancy-styles')) return;
    const s = document.createElement('style'); s.id = 'tenancy-styles';
    s.textContent = `
      /* Deliberately quiet: context, not a control to be drawn to. No boxes, no brand
         colour — it only gains definition on hover. */
      .tn-wrap{display:flex;align-items:center;gap:14px;margin-right:12px;}
      .tn-box{display:flex;align-items:baseline;gap:5px;border:none;background:transparent;padding:0;
              border-bottom:1px solid transparent;transition:border-color .15s;}
      .tn-box:hover{border-bottom-color:rgba(0,0,0,0.18);}
      .tn-lbl{font-size:8.5px;text-transform:uppercase;letter-spacing:.08em;color:${LIGHT};font-weight:500;}
      .tn-sel{border:none;outline:none;background:transparent;font:500 11.5px/1 inherit;color:${MID};
              cursor:pointer;padding:1px 0;transition:color .15s;}
      .tn-sel:hover{color:#1C1C1E;}
      .tn-sel:disabled{color:${MID};cursor:default;}
    `;
    document.head.appendChild(s);
  }

  function render() {
    styles();
    const host = document.querySelector('.pn-user');
    if (!host || !_who) return;
    let wrap = document.getElementById('tn-wrap');
    if (!wrap) {
      wrap = document.createElement('div');
      wrap.id = 'tn-wrap'; wrap.className = 'tn-wrap';
      host.insertBefore(wrap, host.firstChild);   // sits left of date/user/sign-out
    }

    const r = _who.resolved || {};
    const memberships = (window.Clerk && window.Clerk.user && window.Clerk.user.organizationMemberships) || [];
    let html = '';

    // Org switcher — only when the user belongs to more than one org (e.g. Kason: KLN CN + KLN US)
    if (memberships.length > 1) {
      const cur = window.Clerk?.organization?.id || '';
      html += `<div class="tn-box"><span class="tn-lbl">Org</span><select class="tn-sel" id="tn-org">
        ${memberships.map(m => {
          const o = m.organization || {};
          return `<option value="${o.id}" ${o.id === cur ? 'selected' : ''}>${(o.name || o.id)}</option>`;
        }).join('')}
      </select></div>`;
    }

    // Client switcher — shown to ANY org serving more than one client, not just internal.
    // A partner's scope comes from the facilities it works at, so Kerry Shenzhen covers both
    // ICONIC and GRBA at Kerry Yantian. With two clients the server can no longer derive
    // which one is meant, and guessing would mean updating the wrong client's dates.
    const pickable = (r.client_ids || []).filter(c => c !== 'VOZ');   // VOZ = internal placeholder, not an operating tenant
    if (pickable.length > 1) {
      const active = window.pinpointClient || '';
      html += `<div class="tn-box"><span class="tn-lbl">Client</span><select class="tn-sel" id="tn-client">
        ${!active ? '<option value="">Select…</option>' : ''}
        ${pickable.map(c => `<option value="${c}" ${c === active ? 'selected' : ''}>${c}</option>`).join('')}
      </select></div>`;
    }
    // A client or partner org with exactly one client still has it derived server-side and
    // sees nothing — unchanged for EHP, ICONIC and Kerry US.

    wrap.innerHTML = html;

    const orgSel = document.getElementById('tn-org');
    if (orgSel) orgSel.addEventListener('change', async () => {
      try {
        await window.Clerk.setActive({ organization: orgSel.value });
        setActiveClient(null);          // scope changed — drop any stale client pick
        reloadInto('');
      } catch (e) { alert('Could not switch organisation: ' + (e.message || e)); }
    });

    const cliSel = document.getElementById('tn-client');
    if (cliSel) cliSel.addEventListener('change', () => {
      setActiveClient(cliSel.value || null);
      reloadInto('');                   // re-fetch everything under the new client, landing on its own first page
    });
  }

  // A newly provisioned client should appear in the switcher without a reload (Finance → Clients → New client).
  window.addEventListener('tenancy:refresh', () => { load().catch(() => {}); });
  async function load() {
    const base = apiBase(); if (!base) return;
    const t = await token(); if (!t) return;
    try {
      const res = await fetch(base + '/tenancy/whoami', { headers: { Authorization: 'Bearer ' + t } });
      if (!res.ok) return;
      _who = await res.json();
      const r = _who.resolved || {};

      if (r.org_type === 'internal') {
        // Default to ICONIC on first load — the only client with data today, so behaviour is unchanged.
        if (!window.pinpointClient && (r.client_ids || []).includes('ICONIC')) setActiveClient('ICONIC');
      } else if ((r.client_ids || []).filter(c => c !== 'VOZ').length > 1) {
        // More than one client: the server cannot derive it, so a stored choice is kept and
        // anything stale is dropped. No default is applied on purpose — picking one for the
        // user is how somebody updates the wrong client's shipment without noticing.
        const ok = (r.client_ids || []).includes(window.pinpointClient);
        if (!ok) setActiveClient(null);
      } else {
        // Exactly one client: the server derives it; don't send a header that could conflict.
        setActiveClient(null);
      }
      render();
      applyCapabilityNav();
      console.log('[tenancy v6] org:', r.org_type, '| clients:', (r.client_ids || []).join(','), '| active:', window.pinpointClient || '(server-derived)');
    } catch (e) { /* diagnostics only — never block the app */ }
  }

  function init() {
    // Retry with backoff: a page loaded during an API restart must not stay dead all session.
    let tries = 0;
    (function attempt() {
      load().then(() => {
        if (!_who && tries < 6) { tries++; setTimeout(attempt, 1000 * tries); }
      }).catch(() => { if (tries < 6) { tries++; setTimeout(attempt, 1000 * tries); } });
    })();
    window.addEventListener('state:ready', load);
    // header can re-render on navigation — re-assert the switcher
    setInterval(() => { if (_who && !document.getElementById('tn-wrap')) render(); applyCapabilityNav(); }, 1000);
    window.pinpointTenancy = () => _who;
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init);
  else init();
})();
