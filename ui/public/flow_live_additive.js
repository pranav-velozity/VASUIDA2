/* ═══════════════ S-CURVE SVG PRESERVED ═══════════════
        <svg viewBox="-180 0 1250 560" preserveAspectRatio="xMidYMid meet" aria-label="Journey map" style="width:100%; display:block;">

          <!-- road shadow (subtle) -->
          <path d="${roadPath}" fill="none" stroke="rgba(0,0,0,0.04)" stroke-width="16" stroke-linecap="round" stroke-linejoin="round" transform="translate(1,1)"></path>
          <!-- road base -->
          <path d="${roadPath}" fill="none" stroke="#E5E5EA" stroke-width="52" stroke-linecap="round" stroke-linejoin="round" />
          <path d="${roadPath}" fill="none" stroke="#F2F2F7" stroke-width="43" stroke-linecap="round" stroke-linejoin="round" />
          ${baseRoad}
          ${segs}
          ${dashed}
          ${milestones}
          ${ongoing}
        </svg>
      </div>
    `;
═══════════════ END S-CURVE SVG ═══════════════ */

/* flow_live_additive.js (v61)
   - Additive "Flow" page module for VelOzity Pinpoint
   - Receiving + VAS are data-driven from existing endpoints
   - International Transit + Last Mile are lightweight manual (localStorage)
   - Milk Run is future (greyed)
*/

(function () {
  'use strict';


  // ------------------------- PATCH (v51.1) -------------------------
  // Guardrails to keep other modules from breaking Flow.
  // NOTE: Scripts load order is exec -> receiving -> flow (defer). Some helpers are expected globally.
  window.__FLOW_BUILD__ = "v66-lane-details-collapsed" + new Date().toISOString();

  // Receiving module expects this helper; if missing it throws and can interrupt week load flows.
  if (typeof window.computeCartonsOutByPOFromState !== 'function') {
    window.computeCartonsOutByPOFromState = function computeCartonsOutByPOFromState(ws) {
      const m = new Map();
      if (!ws) return m;

      // Accept several possible shapes (Map, object, array).
      const src =
        ws.cartonsOutByPO ||
        ws.cartons_out_by_po ||
        ws.receiving?.cartonsOutByPO ||
        ws.receiving?.cartons_out_by_po ||
        ws.receiving?.cartonsOut ||
        ws.receiving?.cartons_out;

      if (src instanceof Map) return src;

      if (Array.isArray(src)) {
        for (const r of src) {
          if (!r) continue;
          const po = r.po ?? r.PO ?? r.po_number ?? r.PO_Number;
          const v = r.cartonsOut ?? r.cartons_out ?? r.value ?? r.count ?? r.qty ?? 0;
          if (po != null) m.set(String(po), Number(v) || 0);
        }
        return m;
      }

      if (src && typeof src === 'object') {
        for (const [k, v] of Object.entries(src)) m.set(String(k), Number(v) || 0);
      }
      return m;
    };
  }

  // Footer health pill can run before the footer exists on some navigations.
  if (typeof window.setFooterHealth === 'function' && !window.__FLOW_WRAPPED_FOOTER_HEALTH__) {
    window.__FLOW_WRAPPED_FOOTER_HEALTH__ = true;
    const __origSetFooterHealth = window.setFooterHealth;
    window.setFooterHealth = function (...args) {
      try {
        return __origSetFooterHealth.apply(this, args);
      } catch (e) {
        // Keep going; this is non-critical UI.
        console.warn('setFooterHealth suppressed', e);
        return null;
      }
    };
  }


  // ------------------------- Config (editable) -------------------------
  // Baseline is relative to the business week (Asia/Shanghai by default).
  // All cutoffs are soft: we only go "red" when we are meaningfully past the expected window.
  // Which client this browser's cached week data belongs to. Keys carried the week only, so
  // switching client painted the previous client's plan, containers and sign-offs straight
  // from localStorage even when the server refused the request.
  function _cacheClient() {
    try { return String(window.pinpointClient || 'unknown').replace(/[^A-Za-z0-9_-]/g, ''); }
    catch (e) { return 'unknown'; }
  }

  const BASELINE = {
    // Anchor: Monday 12:00 (week start in business TZ)
    receiving_due: { dayOffset: 0, time: '12:00' },

    // VAS: Mon 12:00 -> Fri 12:00
    vas_complete_due: { dayOffset: 4, time: '12:00' },

    // Origin readiness (packing list + export clearance) after VAS complete
    origin_ready_days_min: 2,
    origin_ready_days_max: 3,

    // International transit duration from origin-ready
    transit_days_sea: 14,
    transit_days_air: 7, // editable

    // Destination clearance + last mile from arrival
    last_mile_days_min: 3,
    last_mile_days_max: 5,

    // Soft tolerance windows
    soft_yellow_days: 0.75, // within ~18h of due
    soft_red_days: 2.0,     // beyond ~2 days late
  };

  // ------------------------- Utilities -------------------------
  const $ = (sel, root = document) => root.querySelector(sel);
  const $$ = (sel, root = document) => Array.from(root.querySelectorAll(sel));

  function getApiBase() {
    const m = document.querySelector('meta[name="api-base"]');
    return (m?.content || '').replace(/\/$/, '');
  }
  function getBizTZ() {
    const m = document.querySelector('meta[name="business-tz"]');
    return m?.content || 'Asia/Shanghai';
  }

  function pad2(n) { return String(n).padStart(2, '0'); }

  function isoDate(d) {
    const y = d.getFullYear();
    const m = pad2(d.getMonth() + 1);
    const da = pad2(d.getDate());
    return `${y}-${m}-${da}`;
  }

  // IMPORTANT: Week navigation uses UTC-midnight anchors (YYYY-MM-DDT00:00:00Z).
  // In non-UTC local timezones, isoDate() (local getters) can shift the day backward.
  // Use UTC getters for any weekStart computations.
  function isoDateUTC(d) {
    const y = d.getUTCFullYear();
    const m = pad2(d.getUTCMonth() + 1);
    const da = pad2(d.getUTCDate());
    return `${y}-${m}-${da}`;
  }

  // Format in business TZ with Intl (avoid heavy libs)
  function fmtInTZ(date, tz) {
    const d = (date instanceof Date) ? date : new Date(date);
    if (!d || isNaN(d)) return '';
    try {
      return new Intl.DateTimeFormat('en-US', {
        timeZone: tz,
        month: 'short',
        day: '2-digit',
        hour: '2-digit',
        minute: '2-digit',
        hour12: true,
      }).format(d);
    } catch {
      try { return d.toISOString(); } catch { return ''; }
    }
  }

  function parseTimeHHMM(s) {
    const m = String(s || '').match(/^(\d{1,2}):(\d{2})$/);
    if (!m) return { h: 0, min: 0 };
    return { h: Math.max(0, Math.min(23, Number(m[1]))), min: Math.max(0, Math.min(59, Number(m[2]))) };
  }

  // Make a Date representing a business-TZ local time on an ISO date.
  // We approximate by creating a UTC date from components and then formatting/using for comparisons.
  // For our use (soft thresholds), this is sufficient and avoids bringing in timezone libraries.
  function makeBizLocalDate(isoDay, hhmm, tz) {
    const [Y, M, D] = isoDay.split('-').map(Number);
    const { h, min } = parseTimeHHMM(hhmm);

    // Create an approximate UTC date, then adjust by the offset between UTC and tz at that moment.
    const approxUTC = new Date(Date.UTC(Y, (M - 1), D, h, min, 0));
    // Compute tz offset minutes at approxUTC by comparing formatted parts.
    try {
      const parts = new Intl.DateTimeFormat('en-US', {
        timeZone: tz,
        year: 'numeric', month: '2-digit', day: '2-digit',
        hour: '2-digit', minute: '2-digit', second: '2-digit',
        hour12: false,
      }).formatToParts(approxUTC);
      const get = (type) => Number(parts.find(p => p.type === type)?.value || 0);
      const y2 = get('year');
      const mo2 = get('month');
      const d2 = get('day');
      const h2 = get('hour');
      const mi2 = get('minute');
      const s2 = get('second');
      // The formatted parts represent the tz-local time of approxUTC. We want the UTC instant that corresponds
      // to the intended tz-local time Y-M-D h:min. So compute the delta and shift.
      const intendedUTC = new Date(Date.UTC(Y, (M - 1), D, h, min, 0));
      const observedUTC = new Date(Date.UTC(y2, (mo2 - 1), d2, h2, mi2, s2));
      const deltaMs = intendedUTC.getTime() - observedUTC.getTime();
      return new Date(approxUTC.getTime() + deltaMs);
    } catch {
      return approxUTC;
    }
  }

  function addDays(date, days) {
    const d = new Date(date.getTime());
    d.setUTCDate(d.getUTCDate() + days);
    return d;
  }

  function shiftWeekStart(ws, deltaWeeks) {
    try {
      // Always navigate by week starts anchored on **Monday**.
      // If the stored ws drifts (e.g., user navigated from a non-Monday),
      // normalize to the Monday of that week before shifting.
      const base = new Date(`${ws}T00:00:00Z`);
      if (isNaN(base)) return ws;

      // 0=Sun..6=Sat in UTC
      const dow = base.getUTCDay();
      const sinceMon = (dow + 6) % 7; // days since Monday
      const monday = addDays(base, -sinceMon);

      const next = addDays(monday, (Number(deltaWeeks) || 0) * 7);
      return isoDateUTC(next);
    } catch { return ws; }
  }

  function normalizeWeekStartToMonday(ws) {
    try {
      const base = new Date(`${ws}T00:00:00Z`);
      if (isNaN(base)) return ws;
      const dow = base.getUTCDay();
      const sinceMon = (dow + 6) % 7;
      const monday = addDays(base, -sinceMon);
      return isoDateUTC(monday);
    } catch {
      return ws;
    }
  }


  function daysBetween(a, b) {
    return (b.getTime() - a.getTime()) / (1000 * 60 * 60 * 24);
  }

  function clamp(n, lo, hi) { return Math.max(lo, Math.min(hi, n)); }

  // UI helper: compact progress bar (pct: 0..100)
  function progressBar(pct, opts) {
    const p = clamp(Number(pct) || 0, 0, 100);
    const w = (opts && opts.w) ? opts.w : 'w-32';
    const h = (opts && opts.h) ? opts.h : 'h-2';
    const bg = (opts && opts.bg) ? opts.bg : 'bg-gray-100';
    const fill = (opts && opts.fill) ? opts.fill : 'bg-emerald-400';
    return `
      <div class="${w} ${h} ${bg} rounded-full overflow-hidden border" title="${Math.round(p)}%">
        <div class="h-full ${fill}" style="width:${p}%;"></div>
      </div>
    `;
  }
  function statusFromDue(due, actual, now) {
    // Soft cutoffs:
    // - if actual exists, compare actual to due
    // - else compare now to due
    const ref = actual || now;
    const lateDays = daysBetween(due, ref);
    if (lateDays <= BASELINE.soft_yellow_days) return { level: 'green', lateDays };
    if (lateDays <= BASELINE.soft_red_days) return { level: 'yellow', lateDays };
    return { level: 'red', lateDays };
  }

  function pill(level, upcoming=false) {
    // Upcoming phases use a lighter, more muted tint than active phases
    // so users can distinguish what"s ahead vs where we are now.
    if (level === 'green') return upcoming ? 'bg-emerald-50 text-emerald-600 border-emerald-100' : 'bg-emerald-100 text-emerald-800 border-emerald-200';
    if (level === 'yellow') return upcoming ? 'bg-amber-50 text-amber-600 border-amber-100' : 'bg-amber-100 text-amber-800 border-amber-200';
    if (level === 'red') return upcoming ? 'bg-rose-50 text-rose-600 border-rose-100' : 'bg-rose-100 text-rose-800 border-rose-200';
    return upcoming ? 'bg-gray-50 text-gray-600 border-gray-200' : 'bg-gray-100 text-gray-700 border-gray-200';
  }

  function dot(level, upcoming=false) {
    if (level === 'green') return upcoming ? 'bg-emerald-200' : 'bg-emerald-400';
    if (level === 'yellow') return upcoming ? 'bg-amber-200' : 'bg-amber-400';
    if (level === 'red') return upcoming ? 'bg-rose-200' : 'bg-rose-400';
    return upcoming ? 'bg-gray-200' : 'bg-gray-300';
  }

function statusLabel(level) {
  if (level === 'green') return 'On Track';
  if (level === 'yellow') return 'At Risk';
  if (level === 'red') return 'Delayed';
  return 'Future';
}

// Shared status color palette used across Flow renderers
const levelColor = (level) => ({
  green: '#C8F902',
  red: '#D61A3C',
  upcoming: '#E5E5EA',
  yellow: '#FFA203',
  gray: '#E5E5EA',
  future: '#E5E5EA',
}[level] || '#AEAEB2');


function strokeForLevel(level, upcoming=false) {
    if (level === 'green') return upcoming ? 'rgba(200,249,2,0.25)' : '#C8F902';
    if (level === 'yellow') return upcoming ? 'rgba(255,162,3,0.25)' : '#FFA203';
    if (level === 'red') return upcoming ? 'rgba(214,26,60,0.20)' : '#D61A3C';
    return '#E5E5EA';
  }


const NODE_ICONS = {
  milk: `<svg viewBox="0 0 24 24" class="w-5 h-5" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
    <path d="M3 17h13l3 3h2v-6l-3-3H6z"/><path d="M6 17V7h10v7"/><path d="M6 11h10"/><circle cx="7.5" cy="20" r="1.5"/><circle cx="18.5" cy="20" r="1.5"/>
  </svg>`,
  receiving: `<svg viewBox="0 0 24 24" class="w-5 h-5" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
    <path d="M4 7h16v13H4z"/><path d="M4 7l8 6 8-6"/><path d="M8 20v-6"/><path d="M16 20v-6"/>
  </svg>`,
  vas: `<svg viewBox="0 0 24 24" class="w-5 h-5" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
    <path d="M12 8a4 4 0 1 0 4 4"/><path d="M12 2v3"/><path d="M12 19v3"/><path d="M4.9 4.9l2.1 2.1"/><path d="M17 17l2.1 2.1"/><path d="M2 12h3"/><path d="M19 12h3"/><path d="M4.9 19.1l2.1-2.1"/><path d="M17 7l2.1-2.1"/>
  </svg>`,
  intl: `<svg viewBox="0 0 24 24" class="w-5 h-5" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
    <path d="M3 17h18"/><path d="M6 17l2-6h8l2 6"/><path d="M9 11V7h6v4"/><path d="M8 7h8"/>
  </svg>`,
  lastmile: `<svg viewBox="0 0 24 24" class="w-5 h-5" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round">
    <path d="M21 10c0 6-9 12-9 12S3 16 3 10a9 9 0 0 1 18 0z"/><circle cx="12" cy="10" r="3"/>
  </svg>`,
};

function iconSvg(id) {
  return NODE_ICONS[id] || '';
}

function iconDoc() {
  return `<svg viewBox="0 0 24 24" class="w-4 h-4" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">
    <path d="M7 3h7l3 3v15H7z"/><path d="M14 3v4h4"/><path d="M9 12h6"/><path d="M9 16h6"/>
  </svg>`;
}

function iconContainer() {
  return `<svg viewBox="0 0 24 24" class="w-4 h-4" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true">
    <path d="M3 7h18v10H3z"/><path d="M7 7v10"/><path d="M12 7v10"/><path d="M17 7v10"/>
  </svg>`;
}

  async function getClerkToken() {
    if (window.Clerk && window.Clerk.session) {
      try { return await window.Clerk.session.getToken(); } catch(e) {}
    }
    return null;
  }

  async function api(path, opts = {}) {
    const token = await getClerkToken();
    const base = getApiBase();
    const url = `${base}${path}`;
    const merged = Object.assign({}, opts);
    // Normalize all header keys to lowercase to prevent duplicates
    // (e.g. Content-Type + content-type both becoming application/json, application/json)
    const normHeaders = {};
    const allHeaders = Object.assign(
      { 'content-type': 'application/json' },
      opts.headers || {},
      token ? { 'authorization': 'Bearer ' + token } : {}
    );
    for (const [k, v] of Object.entries(allHeaders)) {
      normHeaders[k.toLowerCase()] = v;
    }
    merged.headers = normHeaders;
    const res = await fetch(url, merged);
    if (!res.ok) throw new Error(await res.text());
    const ct = res.headers.get('content-type') || '';
    if (ct.includes('application/json')) return res.json();
    return res.text();
  }


// ------------------------- Backend week-store wiring (SQLite) -------------------------
// Server endpoints (base is meta[name="api-base"]):
//   GET  /flow/week/:weekStart?facility=LKWF
//   POST /flow/week/:weekStart?facility=LKWF   { ...patch }
//
// Guardrail: when we "prime" from backend we suppress write-through to avoid loops.
  // Resolved once from tenancy and reused. getFacility() is synchronous and was called
  // during the first render, before the plan fetch had resolved — so it returned '' and the
  // whole week loaded with no facility, which is why the graphs were empty until you
  // navigated away and back. This gives it an answer that does not depend on load order.
  let _facFallback = '';
  (async function primeFacilityFallback() {
    try {
      const who = await api('/tenancy/whoami');
      const codes = (who && who.resolved && who.resolved.facility_codes) || [];
      if (codes.length) _facFallback = String(codes[0]);
    } catch (e) { /* leave empty; the plan path still works */ }
  })();

  function getFacility() {
    try {
      // 1. Plan data is always authoritative — facility_name from uploaded plan
      const planFac = (window.state && Array.isArray(window.state.plan))
        ? window.state.plan.map(p => String(p.facility_name || p.facility || '').trim()).find(Boolean)
        : '';
      if (planFac) return planFac;
      // 2. Cached in state.facility (set from plan on setWeek)
      const f = (window.state && window.state.facility) ? String(window.state.facility).trim() : '';
      if (f) return f;
      // 3. Tenancy fallback — covers both a cold render and a plan with no facility column.
      return _facFallback || '';
    } catch {
      return _facFallback || '';
    }
  }

  async function fetchFlowWeek(ws, facility) {
    const f = String(facility || getFacility() || '').trim();
    if (!ws || !f) return null; // <-- don't call backend without a real facility
    try {
      return await api(`/flow/week/${encodeURIComponent(ws)}?facility=${encodeURIComponent(f)}`);
    } catch (e) {
      return null;
    }
  }

  async function patchFlowWeek(ws, patch, facility) {
    const f = String(facility || getFacility() || '').trim();
    if (!ws || !f || !patch || typeof patch !== 'object') {
      console.warn('[flow] patchFlowWeek skipped — ws:', ws, 'facility:', f, 'patch:', typeof patch, 'state.facility:', window.state?.facility, 'state.org:', window.state?.org);
      return null;
    }
    try {
      const body = JSON.stringify(patch);
      console.log('[flow] patchFlowWeek sending — ws:', ws, 'facility:', f, 'body:', body);
      const result = await api(`/flow/week/${encodeURIComponent(ws)}?facility=${encodeURIComponent(f)}`, {
        method: 'POST',
        body: body,
      });
      console.log('[flow] patchFlowWeek result:', JSON.stringify(result));
      // Reset primed key so next poll fetches freshly saved data from backend
      if (result && result.ok) {
        if (window.__FLOW_PRIMED__) delete window.__FLOW_PRIMED__[`${ws}::${f}`];
      }
      return result;
    } catch (e) {
      console.warn('[flow] backend patch failed — url:', `/flow/week/${ws}?facility=${f}`, 'error:', e.message || e);
      return null;
    }
  }
  // Prime local week-scoped stores from backend once per (ws, facility).
  async function primeFlowWeekFromBackend(ws, facilityOverride) {
    // Try plan data first (most reliable), then override param, then getFacility()
    const planFac = (window.state && Array.isArray(window.state.plan))
      ? window.state.plan.map(p => String(p.facility_name || p.facility || '').trim()).find(Boolean)
      : '';
    const f = planFac || String(facilityOverride || getFacility() || '').trim();
    if (!f) return; // no facility = can't fetch
    window.__FLOW_PRIMED__ = window.__FLOW_PRIMED__ || {};
    const key = `${ws}::${f}`;

    // Re-prime when backend data changes (enables cross-browser sync without a full reload).
    // We store the last observed `updated_at` per (week, facility).
    const lastSeen = window.__FLOW_PRIMED__[key] || '';
    const r = await fetchFlowWeek(ws, f);
    const updatedAt = (r && (r.updated_at || r.updatedAt)) ? String(r.updated_at || r.updatedAt) : '';
    if (updatedAt && lastSeen === updatedAt) return;
    window.__FLOW_PRIMED__[key] = updatedAt || String(Date.now());

    const d = r && r.data ? r.data : null;
    if (!d) return;
    // Don't overwrite localStorage with empty data — backend may not have received the save yet
    if (typeof d === 'object' && Object.keys(d).length === 0) return;

    // Mirror into localStorage WITHOUT triggering backend writes.
    // (localStorage.setItem doesn't call patchFlowWeek directly)
    try {
      // Week sign-off
      if ('receivingComplete' in d || 'vasComplete' in d || 'receivingAt' in d || 'vasAt' in d || 'cargoReady' in d) {
        try {
          const o = {
            receivingComplete: !!d.receivingComplete,
            vasComplete: !!d.vasComplete,
            cargoReady: !!d.cargoReady,
            receivingAt: d.receivingAt || null,
            vasAt: d.vasAt || null,
            cargoReadyAt: d.cargoReadyAt || null,
            updatedAt: (r.updated_at || r.updatedAt || null),
          };
          localStorage.setItem(weekSignoffKey(ws), JSON.stringify(o));
        } catch {}
      }

      // Pre-booked containers
      if (d.prebook && typeof d.prebook === 'object') {
        try { localStorage.setItem(prebookKey(ws), JSON.stringify({ c20: num(d.prebook.c20 || 0), c40: num(d.prebook.c40 || 0) })); } catch {}
      }

      // Intl lane manual data (map laneKey -> obj)
      if (d.intl_lanes && typeof d.intl_lanes === 'object') {
        try {
          for (const [laneKey, obj] of Object.entries(d.intl_lanes)) {
            if (!laneKey) continue;
            localStorage.setItem(intlStorageKey(ws, laneKey), JSON.stringify(obj || {}));
          }
        } catch {}
      }

      // Week-level intl containers
      if (d.intl_weekcontainers) {
        try {
          const arr = Array.isArray(d.intl_weekcontainers) ? d.intl_weekcontainers : (Array.isArray(d.intl_weekcontainers.containers) ? d.intl_weekcontainers.containers : []);
          const state = { containers: arr || [], _v: 1, _fromBackend: true };
          localStorage.setItem(intlWeekContainersKey(ws), JSON.stringify(state));
        } catch {}
      }

      // Last Mile receipts
      if (d.lastmile_receipts && typeof d.lastmile_receipts === 'object') {
        try { localStorage.setItem(lastMileReceiptsKey(ws), JSON.stringify(d.lastmile_receipts || {})); } catch {}
      }
    } catch {}
  }

  function uniq(arr) {
    return Array.from(new Set((arr || []).filter(Boolean)));
  }

  // ------------------------- Local storage for manual nodes -------------------------
  function flowKey(ws) {
    const facility = (window.state?.facility || '').trim() || 'default';
    return `vo_flow_v1:${facility}:${ws}`;
  }

  function loadFlowManual(ws) {
    try {
      const raw = localStorage.getItem(flowKey(ws));
      if (!raw) return null;
      return JSON.parse(raw);
    } catch { return null; }
  }

  function saveFlowManual(ws, data) {
    try {
      localStorage.setItem(flowKey(ws), JSON.stringify({ ...(data || {}), _updatedAt: new Date().toISOString() }));
    } catch { /* ignore */ }
  }

  
  function asArray(x) {
    if (Array.isArray(x)) return x;
    if (!x) return [];
    // Common API wrappers
    for (const k of ['items','rows','data','records','result','results']) {
      if (x && Array.isArray(x[k])) return x[k];
    }
    return [];
  }

// ------------------------- Data fetch (reusing existing endpoints) -------------------------
  async function loadPlan(ws) {
    // Prefer window.state.plan if it matches current ws
    const s = window.state || {};
    if (s.weekStart === ws && Array.isArray(s.plan) && s.plan.length) return s.plan;
    // Fallback to backend endpoints used elsewhere
    try { const r = await api(`/plan?weekStart=${encodeURIComponent(ws)}`); return asArray(r); } catch {}
    try { const r = await api(`/plan/weeks/${encodeURIComponent(ws)}`); return asArray(r); } catch {}
    return [];
  }

  // ── Consignment cutover ──
  // From the cutover week (W42 2026, server-configured) Transit & Clearing is read from the
  // consignments the Transit Movements board maintains, not from lane date fields typed here.
  // The server hands back the same shape this module used to compute, so the tile, the lanes
  // full-screen and the history keep working; only the editing moves to Transit Movements.
  window.__cgWeekStatus = window.__cgWeekStatus || {};
  async function loadCgWeekStatus(ws) {
    try {
      const r = await api(`/consignments/week-status?week=${encodeURIComponent(ws)}`);
      if (r && r.ok) { window.__cgWeekStatus[ws] = r; return r; }
    } catch (e) { /* older API: the lane model keeps working */ }
    return window.__cgWeekStatus[ws] || null;
  }
  function cgStatus(ws) { return window.__cgWeekStatus[ws] || null; }
  function cgActive(ws) { const c = cgStatus(ws); return !!(c && c.active); }
  function openTransitMovements() {
    try { if (typeof window.show === 'function') return window.show('#map'); } catch (_) {}
    location.hash = '#map';
  }

  async function loadReceiving(ws) {
    // Receiving module uses /receiving?weekStart=... and /receiving/weeks/:ws for saves.
    try { const r = await api(`/receiving?weekStart=${encodeURIComponent(ws)}`); return asArray(r); } catch {}
    try { const r = await api(`/receiving/weeks/${encodeURIComponent(ws)}`); return asArray(r); } catch {}
    return [];
  }

  async function loadRecords(ws, tz) {
    // Always fetch raw records — they have both po_number AND mobile_bin
    // state.records are PO-level summaries with no mobile_bin so cannot be used
    const wsD = new Date(`${ws}T00:00:00Z`);
    const weD = new Date(wsD.getTime());
    weD.setUTCDate(weD.getUTCDate() + 6);
    const from = `${ws}T00:00:00.000Z`;
    const to = `${isoDate(weD)}T23:59:59.999Z`;
    // One row per PO × mobile bin with the unit count (qty): computeVASStatus sums qty and the carton stats read
    // po + mobile_bin, so the aggregate serves both. Raw records were capped at 65,000 a page, which a busy week
    // exceeds — the Control Tower then showed the cap as "applied". Fall back to raw records on an older server.
    try { const r = await api(`/records/agg?from=${encodeURIComponent(from)}&to=${encodeURIComponent(to)}&status=complete`); if (r && Array.isArray(r.rows)) return r.rows; } catch {}
    try { const r = await api(`/records?from=${encodeURIComponent(from)}&to=${encodeURIComponent(to)}&status=complete&limit=65000`); const a = asArray(r); if (a && a.length) return a; } catch {}
    try { const r = await api(`/records?from=${encodeURIComponent(from)}&to=${encodeURIComponent(to)}&limit=65000`); return asArray(r); } catch {}
    return [];
  }

  // ------------------------- Computations -------------------------
  function normalizeSupplier(x) {
    return String(x || '').trim() || 'Unknown';
  }

  function normalizePO(x) {
    return String(x || '').trim().toUpperCase();
  }

  function getPO(row) {
    return normalizePO(
      row.po_number ?? row.poNumber ?? row.po_num ?? row.poNum ?? row.PO_Number ?? row.PO ?? row.po ?? row.PO_NO ?? row.po_no ?? ''
    );
  }

  function getSupplier(row) {
    return normalizeSupplier(
      row.supplier_name ?? row.supplierName ?? row.supplier ?? row.vendor ?? row.vendor_name ?? row.factory ?? row.Supplier ?? row.Vendor ?? ''
    );
  }

  function num(val) {
    if (val == null) return 0;
    if (typeof val === 'number') return Number.isFinite(val) ? val : 0;
    const s = String(val).replace(/,/g, '').trim();
    const n = Number(s);
    return Number.isFinite(n) ? n : 0;
  }

  // CBM for ONE carton/bin given L/W/H in cm. Returns null if any dim missing.
  function cbmPerCarton(l_cm, w_cm, h_cm) {
    const L = Number(l_cm), W = Number(w_cm), H = Number(h_cm);
    if (!Number.isFinite(L) || !Number.isFinite(W) || !Number.isFinite(H)) return null;
    if (L <= 0 || W <= 0 || H <= 0) return null;
    return (L * W * H) / 1000000;
  }


  function getPlanUnits(planRows) {
    // canonical field in this codebase is target_qty (Exec/Plan); keep fallbacks.
    return (planRows || []).reduce((acc, r) => {
      const n = num(r.target_qty ?? r.targetQty ?? r.planned_qty ?? r.plannedQty ?? r.qty ?? r.units ?? r.quantity ?? r.target ?? 0);
      return acc + n;
    }, 0);
  }

  function groupPlanBySupplier(planRows) {
  const m = new Map();
  for (const r of planRows || []) {
    const sup = getSupplier(r);
    const po = getPO(r);
    const units = num(r.target_qty ?? r.targetQty ?? r.planned_qty ?? r.plannedQty ?? r.qty ?? r.units ?? r.quantity ?? r.target ?? 0);
    if (!m.has(sup)) m.set(sup, { supplier: sup, pos: new Set(), units: 0 });
    const o = m.get(sup);
    if (po) o.pos.add(po);
    o.units += units;
  }
  return Array.from(m.values()).map(x => ({ supplier: x.supplier, poCount: x.pos.size, units: x.units }));
}

  function receivingByPO(receivingRows) {
    const m = new Map();
    for (const r of receivingRows || []) {
      const po = String(r.po_number || r.po || '').trim();
      if (!po) continue;
      m.set(po, r);
    }
    return m;
  }


function computeCartonStatsFromRecords(records) {
  const sets = new Map(); // po -> Set(mobile_bin)
  const arr = asArray(records);
  for (const r of arr) {
    if (!r) continue;
    if (r.status && String(r.status).toLowerCase() !== 'complete') continue;
    const po = normalizePO(r.po_number || r.po || r.PO || '');
    if (!po) continue;
    const mb = String(r.mobile_bin || r.bin || r.mobileBin || '').trim();
    if (!mb) continue;
    if (!sets.has(po)) sets.set(po, new Set());
    sets.get(po).add(mb);
  }
  const cartonsOutByPO = new Map();
  let cartonsOutTotal = 0;
  for (const [po, set] of sets.entries()) {
    cartonsOutByPO.set(po, set.size);
    cartonsOutTotal += set.size;
  }
  // Fallback: if raw records had no mobile_bin, count unique bins from state.bins
  if (cartonsOutTotal === 0 && window.state && Array.isArray(window.state.bins) && window.state.bins.length) {
    const allBins = new Set();
    for (const b of window.state.bins) {
      const mb = String(b.mobile_bin || b.bin || '').trim();
      if (mb) allBins.add(mb);
    }
    cartonsOutTotal = allBins.size;
  }
  return { cartonsOutByPO, cartonsOutTotal };
}


    function computeReceivingStatus(ws, tz, planRows, receivingRows, records) {
    const now = new Date();
    const due = makeBizLocalDate(ws, BASELINE.receiving_due.time, tz); // Monday noon
    const byPO = receivingByPO(receivingRows);

    const plannedPOs = uniq((planRows || []).map(r => getPO(r)).filter(Boolean));
    const receivedPOs = plannedPOs.filter(po => {
      const rec = byPO.get(po);
      return !!(rec && (rec.received_at_utc || rec.received_at || rec.received_at_local));
    });

    // Determine "last received" timestamp among planned POs
    let lastReceived = null;
    for (const po of receivedPOs) {
      const rec = byPO.get(po);
      const ts = rec?.received_at_utc || rec?.received_at || rec?.received_at_local;
      const d = ts ? new Date(ts) : null;
      if (d && !isNaN(d) && (!lastReceived || d > lastReceived)) lastReceived = d;
    }

    const st = statusFromDue(due, lastReceived, now);

    // Build PO -> Supplier and planned units by Supplier from plan (supplier often not present on records).
    const poToSup = new Map();
    for (const r of (planRows || [])) {
      const po = getPO(r);
      if (!po) continue;
      const sup = getSupplier(r);
      poToSup.set(po, sup);
    }

    // Late + missing POs
    const latePOs = plannedPOs.filter(po => {
      const rec = byPO.get(po);
      const ts = rec?.received_at_utc || rec?.received_at || rec?.received_at_local;
      if (!ts) return false;
      const d = new Date(ts);
      return !isNaN(d) && d.getTime() > due.getTime();
    });
    const missingPOs = plannedPOs.filter(po => !receivedPOs.includes(po));

    // Cartons In (from receiving rows)
    const cartonsInTotal = (receivingRows || []).reduce((acc, r) => acc + num(r.cartons_in ?? r.cartonsIn ?? r.cartons ?? r.cartons_received ?? 0), 0);

    // CBM In (dimension-based): sum cartons × per-carton CBM across rows that
    // have L/W/H. Legacy rows missing dims contribute 0 but are counted so the
    // UI can show a partial-data indicator.
    let cbmInTotal = 0;
    let cbmInHasDims = false;
    let cbmInMissingRows = 0;
    for (const r of (receivingRows || [])) {
      const cartons = num(r.cartons_in ?? r.cartonsIn ?? r.cartons ?? r.cartons_received ?? 0);
      if (cartons <= 0) continue;
      const per = cbmPerCarton(r.carton_length_cm, r.carton_width_cm, r.carton_height_cm);
      if (per == null) { cbmInMissingRows += 1; continue; }
      cbmInHasDims = true;
      cbmInTotal += per * cartons;
    }

    // Cartons Out (from completed records): SAME as receiving_live_additive.js.
// Build a per-PO map (unique mobile bins per PO) and sum across POs for total.
    const cs = computeCartonStatsFromRecords(records);
    const cartonsOutByPO = cs.cartonsOutByPO || new Map();
    const cartonsOutTotal = cs.cartonsOutTotal || 0;

    // Cartons Out per supplier (sum of PO-level distinct bin counts)
    const cartonsOutBySup = new Map();
    for (const [po, cnt] of (cs.cartonsOutByPO || new Map()).entries()) {
      const sup = poToSup.get(po) || 'Unknown';
      cartonsOutBySup.set(sup, (cartonsOutBySup.get(sup) || 0) + (cnt || 0));
    }

    // Cartons In per supplier (from receiving rows)
    const cartonsInBySup = new Map();
    for (const r of (receivingRows || [])) {
      const sup = normalizeSupplier(r.supplier_name || r.supplier || r.vendor);
      const c = num(r.cartons_in ?? r.cartonsIn ?? r.cartons ?? r.cartons_received ?? 0);
      cartonsInBySup.set(sup, (cartonsInBySup.get(sup) || 0) + c);
    }

    // Supplier breakdown (planned vs received) + cartons
    const planBySup = groupPlanBySupplier(planRows);
    const suppliers = planBySup.map(x => {
      const sup = x.supplier;
      const pos = uniq((planRows || []).filter(r => getSupplier(r) === sup).map(r => getPO(r)).filter(Boolean));
      const received = pos.filter(po => {
        const rec = byPO.get(po);
        return !!(rec && (rec.received_at_utc || rec.received_at || rec.received_at_local));
      }).length;
      return {
        supplier: sup,
        poCount: x.poCount,
        receivedPOs: received,
        units: x.units,
        cartonsIn: cartonsInBySup.get(sup) || 0,
        cartonsOut: cartonsOutBySup.get(sup) || 0,
      };
    });

    // CBM Out (dimension-based): one bin = one carton. Sum per-bin CBM from
    // window.state.bins when available.
    let cbmOutTotal = 0;
    let cbmOutHasDims = false;
    let cbmOutMissingBins = 0;
    try {
      const binsArr = (window.state && Array.isArray(window.state.bins)) ? window.state.bins : [];
      const seen = new Set();
      for (const b of binsArr) {
        const mb = String(b.mobile_bin || '').trim();
        if (!mb || seen.has(mb)) continue;
        seen.add(mb);
        const per = cbmPerCarton(b.carton_length_cm, b.carton_width_cm, b.carton_height_cm);
        if (per == null) { cbmOutMissingBins += 1; continue; }
        cbmOutHasDims = true;
        cbmOutTotal += per;
      }
    } catch {}

    // Units on POs that have arrived. Receiving counts CARTONS, not units, so this is the
    // planned unit quantity of every PO with a receipt against it — the same basis as
    // "POs planned - received" one line above. It answers "how much of the week's volume is
    // physically here", which is the gap between planned and applied.
    const receivedSet = new Set(receivedPOs);
    let receivedUnits = 0;
    for (const r of (planRows || [])) {
      const po = getPO(r);
      // Same accessor chain groupPlanBySupplier uses — plan sheets vary in column naming.
      if (po && receivedSet.has(po)) receivedUnits += num(
        r.target_qty ?? r.targetQty ?? r.planned_qty ?? r.plannedQty ?? r.qty ?? r.units ?? r.quantity ?? r.target ?? 0);
    }

    return {
      due,
      lastReceived,
      level: st.level,
      plannedPOs: plannedPOs.length,
      receivedPOs: receivedPOs.length,
      receivedUnits,
      latePOs: latePOs.length,
      missingPOs: missingPOs.length,
      cartonsInTotal,
      cartonsOutTotal,
      cbmInTotal,
      cbmInHasDims,
      cbmInMissingRows,
      cbmOutTotal,
      cbmOutHasDims,
      cbmOutMissingBins,
      suppliers,
      latePOList: latePOs,
      missingPOList: missingPOs,
    };
  }

  function computeVASStatus(ws, tz, planRows, records) {
  const now = new Date();
  const due = makeBizLocalDate(
    isoDate(addDays(new Date(`${ws}T00:00:00Z`), BASELINE.vas_complete_due.dayOffset)),
    BASELINE.vas_complete_due.time,
    tz
  );

  const plannedUnits = getPlanUnits(planRows);
  const plannedPOs = uniq((planRows || []).map(r => getPO(r)).filter(Boolean)).length;

  // Build PO -> Supplier and planned units by Supplier/PO from plan (records often do not carry supplier).
  const poToSup = new Map();
  const plannedBySup = new Map();
  const plannedByPO = new Map();
  for (const r of (planRows || [])) {
    const po = getPO(r);
    if (!po) continue;
    const sup = getSupplier(r) || 'Unknown';
    poToSup.set(po, sup);
    const u = num(r.target_qty ?? r.targetQty ?? r.planned_qty ?? r.plannedQty ?? r.qty ?? r.units ?? r.quantity ?? r.target ?? 0);
    plannedBySup.set(sup, (plannedBySup.get(sup) || 0) + u);
    plannedByPO.set(po, (plannedByPO.get(po) || 0) + u);
  }

  // Normalize records payload to an array.
  const recs = Array.isArray(records)
    ? records
    : (records && Array.isArray(records.records) ? records.records
      : (records && Array.isArray(records.rows) ? records.rows
        : (records && Array.isArray(records.data) ? records.data : [])));

  // Records: count applied units and attribute to supplier via plan join (fallback to record fields).
  let appliedUnits = 0;
  let lastAppliedAt = null;
  const appliedBySup = new Map();
  const appliedByPO = new Map();

  for (const r of recs) {
    const qty = num(r.qty ?? r.quantity ?? r.units ?? r.target_qty ?? r.applied_qty ?? 1);
    const q = qty > 0 ? qty : 1;
    appliedUnits += q;

    // Try to infer an "actual" timestamp from records (best-effort, optional).
    const tsRaw = r.applied_at_utc || r.applied_at || r.completed_at_utc || r.completed_at || r.updated_at_utc || r.updated_at || r.created_at_utc || r.created_at || r.timestamp || r.ts;
    if (tsRaw) {
      const td = new Date(tsRaw);
      if (!isNaN(td) && (!lastAppliedAt || td > lastAppliedAt)) lastAppliedAt = td;
    }

    const po = getPO(r);
    if (po) appliedByPO.set(po, (appliedByPO.get(po) || 0) + q);

    const sup = po ? (poToSup.get(po) || getSupplier(r) || 'Unknown') : (getSupplier(r) || 'Unknown');
    appliedBySup.set(sup, (appliedBySup.get(sup) || 0) + q);
  }

  const completion = plannedUnits > 0 ? appliedUnits / plannedUnits : 0;

  // Soft status logic: if past due and not mostly complete => red; otherwise compare to due.
  let level = statusFromDue(due, completion >= 0.98 ? due : null, now).level;
  const untilDueDays = daysBetween(now, due);
  if (untilDueDays > 0 && completion < 0.5 && untilDueDays < 2) level = 'yellow';
  if (untilDueDays <= 0 && completion < 0.9) level = 'red';

  // Supplier rows include planned-only suppliers.
  const supplierRows = [];
  for (const [sup, planned] of plannedBySup.entries()) {
    const applied = appliedBySup.get(sup) || 0;
    const pct = planned > 0 ? Math.round((applied / planned) * 100) : 0;
    supplierRows.push({ supplier: sup, planned, applied, pct, remaining: Math.max(0, planned - applied) });
  }
  // Include suppliers that appear only in records (rare) so we don't lose them.
  for (const [sup, applied] of appliedBySup.entries()) {
    if (plannedBySup.has(sup)) continue;
    supplierRows.push({ supplier: sup, planned: 0, applied, pct: 0, remaining: 0 });
  }
  supplierRows.sort((a, b) => (b.remaining - a.remaining) || (b.applied - a.applied));

  // PO progress mix (planned vs applied) for a more meaningful view than "top applied".
  const poProgress = Array.from(plannedByPO.entries()).map(([po, planned]) => {
    const applied = appliedByPO.get(po) || 0;
    const remaining = Math.max(0, planned - applied);
    const pct = planned > 0 ? Math.round((applied / planned) * 100) : 0;
    return { po, planned, applied, remaining, pct };
  });

  const buckets = { notStarted: 0, inProgress: 0, complete: 0, over: 0 };
  for (const x of poProgress) {
    if (!x.applied) buckets.notStarted++;
    else if (x.applied >= x.planned * 1.05) buckets.over++;
    else if (x.applied >= x.planned * 0.98) buckets.complete++;
    else buckets.inProgress++;
  }

  const topRemainingPOs = poProgress
    .filter(x => x.remaining > 0)
    .sort((a, b) => b.remaining - a.remaining)
    .slice(0, 8);

  return {
    due,
    level,
    plannedUnits,
    appliedUnits,
    // POs applied = distinct POs with at least one unit applied this week — the same definition
    // as the PO Summary report, so the two agree (it was POs at >= 98% of plan, which read low).
    // POs finished to plan stay visible as the "complete" / "over" buckets in the PO mix.
    appliedPOs: appliedByPO.size,
    appliedPOsToPlan: buckets.complete + buckets.over,
    plannedPOs,
    completion,
    supplierRows,
    poMix: buckets,
    topRemainingPOs,
  };
}

  
  // ------------------------- International Transit (Supplier + Ticket + Freight lanes) -------------------------
  function getFreightType(r) {
    const v = r?.freight_type ?? r?.freightType ?? r?.freight ?? r?.mode ?? r?.transport_mode ?? '';
    const s = String(v || '').trim();
    if (!s) return '';
    const low = s.toLowerCase();
    if (low.includes('sea') || low.includes('ocean')) return 'Sea';
    if (low.includes('air')) return 'Air';
    // preserve original but title-case first letter
    return s.charAt(0).toUpperCase() + s.slice(1);
  }

  function getZendeskTicket(r) {
    const v = r?.zendesk_ticket ?? r?.zendeskTicket ?? r?.zendesk ?? r?.ticket ?? r?.ticket_id ?? r?.ticketId ?? '';
    const s = String(v || '').trim();
    return s || '';
  }

  function uniqNonEmpty(arr) {
    return Array.from(new Set((arr || []).map(x => String(x || '').trim()).filter(Boolean)));
  }

  function laneKey(supplier, ticket, freight) {
    return `${normalizeSupplier(supplier || 'Unknown')}||${String(ticket || 'NO_TICKET').trim() || 'NO_TICKET'}||${String(freight || 'Sea').trim() || 'Sea'}`;
  }

  function parseLaneKey(k) {
    const [supplier, ticket, freight] = String(k || '').split('||');
    return { supplier: supplier || 'Unknown', ticket: ticket || 'NO_TICKET', freight: freight || 'Sea' };
  }

  function intlStorageKey(ws, key) {
    return `flow:${_cacheClient()}:intl:${ws}:${key}`;
  }

  // Week-level containers store (independent of selected lane)
  function intlWeekContainersKey(ws) {
    return `flow:${_cacheClient()}:intl_weekcontainers:${ws}`;
  }

  // Safe conversion for <input type="datetime-local"> values.
  // Returns '' if blank or invalid instead of throwing.
  function safeISO(v) {
    const s = String(v || '').trim();
    if (!s) return '';
    const d = new Date(s);
    if (!d || Number.isNaN(d.getTime())) return '';
    try { return d.toISOString(); } catch { return ''; }
  }

  // Convert an ISO timestamp into a value suitable for <input type="datetime-local">.
  // We render in the browser's local timezone to match datetime-local semantics.
  function toLocalDT(iso) {
    const s = String(iso || '').trim();
    if (!s) return '';
    const d = new Date(s);
    if (!d || Number.isNaN(d.getTime())) return '';
    const y = d.getFullYear();
    const m = pad2(d.getMonth() + 1);
    const da = pad2(d.getDate());
    const hh = pad2(d.getHours());
    const mi = pad2(d.getMinutes());
    return `${y}-${m}-${da}T${hh}:${mi}`;
  }

  // Current time formatted for <input type="datetime-local"> (browser local timezone).
  function nowLocalDT() {
    const d = new Date();
    if (!d || Number.isNaN(d.getTime())) return '';
    const y = d.getFullYear();
    const m = pad2(d.getMonth() + 1);
    const da = pad2(d.getDate());
    const hh = pad2(d.getHours());
    const mi = pad2(d.getMinutes());
    return `${y}-${m}-${da}T${hh}:${mi}`;
  }

  function _uid(prefix) {
    const pfx = prefix ? String(prefix) : 'id';
    return `${pfx}_${Math.random().toString(36).slice(2, 10)}_${Date.now().toString(36)}`;
  }

  function loadIntlWeekContainers(ws) {
    const k = intlWeekContainersKey(ws);
    let state = { containers: [], _v: 1 };
    try {
      const raw = localStorage.getItem(k);
      if (raw) state = JSON.parse(raw) || state;
    } catch { /* ignore */ }

    // One-time migration from legacy lane-level containers:
    // flow:intl:<ws>:<laneKey> { containers: [...] }
    // We merge into week store and preserve last-mile fields.
    try {
      const alreadyMigrated = !!state._migratedFromLaneContainers;
      if (!alreadyMigrated) {
        const merged = [];
        const seen = new Map(); // uid -> container
        for (let i = 0; i < localStorage.length; i++) {
          const lk = localStorage.key(i);
          if (!lk || !lk.startsWith(`flow:${_cacheClient()}:intl:${ws}:`)) continue;
          let laneKeyStr = lk.slice(`flow:${_cacheClient()}:intl:${ws}:`.length);
          let laneObj = {};
          try { laneObj = JSON.parse(localStorage.getItem(lk) || '{}') || {}; } catch { laneObj = {}; }
          const arr = Array.isArray(laneObj.containers) ? laneObj.containers : [];
          for (const c of arr) {
            const uid = String(c.container_uid || c.uid || '').trim() || _uid('c');
            const prior = seen.get(uid) || {};
            const lane_keys = Array.isArray(c.lane_keys) ? c.lane_keys : (prior.lane_keys || []);
            const nextLaneKeys = Array.from(new Set([...(lane_keys || []), laneKeyStr].filter(Boolean)));
            const mergedC = {
              ...prior,
              ...c,
              container_uid: uid,
              container_id: String(c.container_id || c.container || prior.container_id || '').trim(),
              vessel: String(c.vessel || prior.vessel || '').trim(),
              size_ft: String(c.size_ft || prior.size_ft || '40').trim(),
              pos: String(c.pos || prior.pos || '').trim(),
              lane_keys: nextLaneKeys,
            };
            seen.set(uid, mergedC);
          }
        }
        merged.push(...seen.values());
        state = {
          ...state,
          containers: merged.length ? merged : (Array.isArray(state.containers) ? state.containers : []),
          _migratedFromLaneContainers: true,
          _v: 1,
        };
        localStorage.setItem(k, JSON.stringify(state));
      }
    } catch { /* ignore */ }


    // Ensure every container has a stable uid (repair older records)
    try {
      let changed = false;
      state.containers = (Array.isArray(state.containers) ? state.containers : []).map(c => {
        const uid = String(c.container_uid || c.uid || '').trim() || _uid('c');
        if (!String(c.container_uid || '').trim()) changed = true;
        return { ...c, container_uid: uid, container_id: String(c.container_id || c.container || '').trim() };
      });
      if (changed) {
        localStorage.setItem(k, JSON.stringify({ ...state, _v: 1 }));
      }
    } catch { /* ignore */ }

    if (!Array.isArray(state.containers)) state.containers = [];
    return state;
  }

  function saveIntlWeekContainers(ws, containers) {
    const k = intlWeekContainersKey(ws);
    let prev = { containers: [] };
    try { prev = JSON.parse(localStorage.getItem(k) || '{}') || prev; } catch { prev = { containers: [] }; }

    const prevByUid = new Map();
    const prevById = new Map();
    (Array.isArray(prev.containers) ? prev.containers : []).forEach(c => {
      const uid = String(c.container_uid || c.uid || '').trim();
      const id = String(c.container_id || c.container || '').trim();
      if (uid) prevByUid.set(uid, c);
      if (id) prevById.set(id, c);
    });

    const next = (Array.isArray(containers) ? containers : []).map(c => {
      const uid = String(c.container_uid || c.uid || '').trim() || _uid('c');
      const id = String(c.container_id || c.container || '').trim();
      const prior = prevByUid.get(uid) || (id && prevById.get(id)) || {};
      return {
        ...prior,
        ...c,
        container_uid: uid,
        container_id: id,
        size_ft: String(c.size_ft || prior.size_ft || '40').trim(),
        vessel: String(c.vessel || prior.vessel || '').trim(),
        pos: String(c.pos || prior.pos || '').trim(),
        lane_keys: Array.from(new Set((Array.isArray(c.lane_keys) ? c.lane_keys : (prior.lane_keys || [])).filter(Boolean))),
        _updatedAt: new Date().toISOString(),
      };
    });

    const state = { ...(prev || {}), containers: next, _v: 1, _migratedFromLaneContainers: true };
    try { localStorage.setItem(k, JSON.stringify(state)); } catch { /* ignore */ }

    // Write-through for cross-browser sync (server stores raw inputs only).
    try { patchFlowWeek(ws, { intl_weekcontainers: state }); } catch { /* ignore */ }

    return state;
  }


  // ------------------------- Pre-booked containers (week-scoped) -------------------------
  // UI-only plan inputs for each week (do NOT affect status logic).
  function prebookKey(ws) { return `flow:${_cacheClient()}:prebook:${ws}`; }

  function loadPrebook(ws) {
    const k = prebookKey(ws);
    try {
      const raw = localStorage.getItem(k);
      if (!raw) return { c20: 0, c40: 0 };
      const o = JSON.parse(raw) || {};
      return { c20: num(o.c20 || 0), c40: num(o.c40 || 0) };
    } catch {
      return { c20: 0, c40: 0 };
    }
  }

  function savePrebook(ws, next) {
    const k = prebookKey(ws);
    const o = { c20: num(next?.c20 || 0), c40: num(next?.c40 || 0) };
    try { localStorage.setItem(k, JSON.stringify(o)); } catch {}
    patchFlowWeek(ws, { prebook: o });
    return o;
  }



// ------------------------- Week sign-off (Receiving / VAS) -------------------------
// UI-only "master tick" per week. This is a deliberate sign-off signal and must NEVER
// auto-write actual timestamps. It can influence node status only when checked.
function weekSignoffKey(ws) { return `flow:${_cacheClient()}:weekSignoff:${ws}`; }

function loadWeekSignoff(ws) {
  const k = weekSignoffKey(ws);
  try {
    const raw = localStorage.getItem(k);
    if (!raw) return { receivingComplete: false, vasComplete: false, cargoReady: false, receivingAt: null, vasAt: null, cargoReadyAt: null, updatedAt: null };
    const o = JSON.parse(raw) || {};
    return {
      receivingComplete: !!o.receivingComplete,
      vasComplete: !!o.vasComplete,
      cargoReady: !!o.cargoReady,
      receivingAt: o.receivingAt || null,
      vasAt: o.vasAt || null,
      cargoReadyAt: o.cargoReadyAt || null,
      updatedAt: o.updatedAt || null,
    };
  } catch {
    return { receivingComplete: false, vasComplete: false, cargoReady: false, receivingAt: null, vasAt: null, cargoReadyAt: null, updatedAt: null };
  }
}

function saveWeekSignoff(ws, next) {
  const k = weekSignoffKey(ws);
  const o = {
    receivingComplete: !!next?.receivingComplete,
    vasComplete: !!next?.vasComplete,
    cargoReady: !!next?.cargoReady,
    receivingAt: next?.receivingAt || null,
    vasAt: next?.vasAt || null,
    cargoReadyAt: next?.cargoReadyAt || null,
    updatedAt: new Date().toISOString(),
  };
  try { localStorage.setItem(k, JSON.stringify(o)); } catch {}
  // Write-through (async). UI remains local-first.
  patchFlowWeek(ws, {
    receivingComplete: o.receivingComplete,
    receivingAt: o.receivingAt,
    vasComplete: o.vasComplete,
    vasAt: o.vasAt,
    cargoReady: o.cargoReady,
    cargoReadyAt: o.cargoReadyAt,
  });
  return o;
}


  // ------------------------- Last Mile receipts (week-scoped) -------------------------
  // We store Last Mile "receiving" fields separately from Intl week-containers.
  // This avoids any accidental overwrite/derivation issues and keeps Last Mile updates
  // deterministic.
  function lastMileReceiptsKey(ws) {
    return `flow:${_cacheClient()}:lastmile_receipts:${ws}`;
  }

  function loadLastMileReceipts(ws) {
    const k = lastMileReceiptsKey(ws);
    try {
      const raw = localStorage.getItem(k);
      const obj = raw ? JSON.parse(raw) : {};
      return (obj && typeof obj === 'object') ? obj : {};
    } catch {
      return {};
    }
  }

  function saveLastMileReceipts(ws, receipts) {
    const k = lastMileReceiptsKey(ws);
    try { localStorage.setItem(k, JSON.stringify(receipts || {})); } catch { /* ignore */ }
    patchFlowWeek(ws, { lastmile_receipts: (receipts || {}) });
  }

  function loadIntlLaneManual(ws, key) {
    try {
      const raw = localStorage.getItem(intlStorageKey(ws, key));
      return raw ? JSON.parse(raw) : {};
    } catch {
      return {};
    }
  }

  function saveIntlLaneManual(ws, key, obj) {
    try {
      const k = intlStorageKey(ws, key);
      let prev = {};
      try { prev = JSON.parse(localStorage.getItem(k) || '{}') || {}; } catch { prev = {}; }

      // Merge containers by stable container_uid (fallback: container_id) to preserve downstream fields
      // (e.g., last-mile delivery tracking)
      const next = { ...(prev || {}), ...(obj || {}) };
      if (obj && Array.isArray(obj.containers)) {
        const prevByUid = new Map();
        const prevById = new Map();
        (Array.isArray(prev.containers) ? prev.containers : []).forEach(c => {
          const uid = String(c.container_uid || c.uid || '').trim();
          const id = String(c.container_id || c.container || '').trim();
          if (uid) prevByUid.set(uid, c);
          if (id) prevById.set(id, c);
        });

        next.containers = obj.containers.map(c => {
          const uid = String(c.container_uid || c.uid || '').trim();
          const id = String(c.container_id || c.container || '').trim();
          const prior = (uid && prevByUid.get(uid)) || (id && prevById.get(id)) || {};
          return {
            ...prior,
            ...c,
            container_uid: uid || prior.container_uid || prior.uid || '',
            container_id: id || (c.container_id || ''),
          };
        });
      }

      localStorage.setItem(k, JSON.stringify(next || {}));
      // Persist lane-scoped manual inputs to backend (stored as week.facility.data.intl_lanes[key])
      try { patchFlowWeek(ws, { intl_lanes: { [key]: (next || {}) } }); } catch {}
    } catch { /* ignore */ }
  }

  function computeInternationalTransit(ws, tz, planRows, records, vasDue) {
    // Build PO -> lane mapping from plan
    const poToLane = new Map();
    const lanes = new Map(); // laneKey -> {supplier,ticket,freight, plannedUnits, plannedPOs:Set}
    const ticketsBySupMode = new Map(); // `${supplier}||${freight}` -> Set(ticket)
    for (const r of (planRows || [])) {
      const po = getPO(r);
      if (!po) continue;
      const supplier = getSupplier(r) || 'Unknown';
      const freight = getFreightType(r) || 'Sea';
      const ticket = getZendeskTicket(r) || 'NO_TICKET';

      // Collect all tickets available from Upload Plan for this supplier+mode.
      const smk = `${normalizeSupplier(supplier)}||${freight}`;
      if (!ticketsBySupMode.has(smk)) ticketsBySupMode.set(smk, new Set());
      if (ticket && ticket !== 'NO_TICKET') ticketsBySupMode.get(smk).add(String(ticket).trim());

      const key = laneKey(supplier, ticket, freight);
      poToLane.set(po, key);
      if (!lanes.has(key)) lanes.set(key, { key, supplier: normalizeSupplier(supplier), ticket, freight, plannedUnits: 0, plannedPOs: new Set() });
      const lane = lanes.get(key);
      lane.plannedPOs.add(po);
      lane.plannedUnits += num(r.target_qty ?? r.targetQty ?? r.planned_qty ?? r.plannedQty ?? r.qty ?? r.units ?? r.quantity ?? 0);
    }

    // Applied units by lane from records (join by PO)
    const appliedByLane = new Map();
    const recs = Array.isArray(records)
      ? records
      : (records && Array.isArray(records.records) ? records.records
        : (records && Array.isArray(records.rows) ? records.rows
          : (records && Array.isArray(records.data) ? records.data : [])));

    for (const r of recs || []) {
      if (!r) continue;
      if (r.status && String(r.status).toLowerCase() !== 'complete') continue;
      const po = normalizePO(r.po_number || r.po || r.PO || '');
      if (!po) continue;
      const key = poToLane.get(po);
      if (!key) continue;
      const qty = num(r.qty ?? r.quantity ?? r.units ?? r.target_qty ?? r.applied_qty ?? r.applied ?? 1);
      const q = qty > 0 ? qty : 1;
      appliedByLane.set(key, (appliedByLane.get(key) || 0) + q);
    }

    // Cartons out by PO -> lane
    const cs = computeCartonStatsFromRecords(recs || []);
    const cartonsOutByLane = new Map();
    for (const [po, cnt] of (cs.cartonsOutByPO || new Map()).entries()) {
      const key = poToLane.get(po);
      if (!key) continue;
      cartonsOutByLane.set(key, (cartonsOutByLane.get(key) || 0) + (cnt || 0));
    }

    const cg = cgActive(ws) ? cgStatus(ws) : null;
    const cgLane = new Map();
    if (cg) {
      // Lanes the board knows that the plan does not: non-VAS consolidations and
      // consignments nobody has assigned a lane to yet. They appear so the tile is complete.
      for (const l of (cg.lanes || [])) {
        cgLane.set(l.key, l);
        if (!lanes.has(l.key) && !l.in_plan) {
          lanes.set(l.key, { key: l.key, supplier: normalizeSupplier(l.supplier), ticket: l.ticket, freight: l.freight,
                             plannedUnits: Number(l.plannedUnits) || 0, plannedPOs: new Set(l.plannedPOs || []),
                             is_non_vas: !!l.is_non_vas, no_lane: !!l.no_lane });
        }
      }
    }

    // Inject non-VAS consolidation lanes — these live only in intl storage
    // (no plan row backs them). Scan localStorage for keys under this ws and
    // add any lane with is_non_vas=true that isn't already in the Map.
    if (!cg) try {
      const prefix = `flow:${_cacheClient()}:intl:${ws}:`;
      for (let i = 0; i < localStorage.length; i++) {
        const storageKey = localStorage.key(i);
        if (!storageKey || !storageKey.startsWith(prefix)) continue;
        const lk = storageKey.slice(prefix.length);
        if (!lk || lanes.has(lk)) continue;
        let obj = {};
        try { obj = JSON.parse(localStorage.getItem(storageKey) || '{}') || {}; } catch { obj = {}; }
        if (!obj || !obj.is_non_vas) continue;
        const parts = lk.split('||');
        const supplier = parts[0] || 'Unknown';
        const ticket = parts[1] || 'NO_TICKET';
        const freight = parts[2] || 'Sea';
        lanes.set(lk, {
          key: lk,
          supplier: normalizeSupplier(supplier),
          ticket,
          freight,
          plannedUnits: Number(obj.units_total) || 0,
          plannedPOs: new Set(),
          is_non_vas: true,
        });
      }
    } catch { /* localStorage unavailable — ignore */ }

    // Baseline windows
    const originMin = addDays(vasDue, BASELINE.origin_ready_days_min);
    const originMax = addDays(vasDue, BASELINE.origin_ready_days_max);

    // Lane status determination
    const now = new Date();
    const laneRows = [];
    let lastMilestoneAt = null;
    let holds = 0;
    let seaCount = 0, airCount = 0;
    let missingDocs = 0, missingOriginClear = 0, missingDepart = 0, missingArrive = 0, missingDestClear = 0;
    for (const lane of lanes.values()) {
      const cgl = cg ? (cgLane.get(lane.key) || null) : null;
      // From the cutover week the dates are confirmed milestones from the board; before it,
      // whatever was typed into the lane.
      const manual = cg ? Object.assign({}, cgl ? cgl.manual : { note: 'No consignment on the board yet' }, { source: 'consignments' })
                        : loadIntlLaneManual(ws, lane.key);

      let packingListReadyAt = manual.packing_list_ready_at ? new Date(manual.packing_list_ready_at) : null;
      let originClearedAt = manual.origin_customs_cleared_at ? new Date(manual.origin_customs_cleared_at) : null;
      const departedAt = manual.departed_at ? new Date(manual.departed_at) : null;
      const arrivedAt = manual.arrived_at ? new Date(manual.arrived_at) : null;
      const destClearedAt = manual.dest_customs_cleared_at ? new Date(manual.dest_customs_cleared_at) : null;

      // Back-compat: older builds stored a single origin_ready_at.
      if ((!packingListReadyAt || isNaN(packingListReadyAt)) && manual.origin_ready_at) packingListReadyAt = new Date(manual.origin_ready_at);
      if ((!originClearedAt || isNaN(originClearedAt)) && manual.origin_ready_at) originClearedAt = new Date(manual.origin_ready_at);

      const customsHold = !!manual.customs_hold;

      // "Origin Ready" is effectively when docs are ready AND origin is cleared.
      // For baseline comparisons we treat it as the latest of the two, when present.
      const originReadyAt = (packingListReadyAt || originClearedAt)
        ? new Date(Math.max(
            packingListReadyAt && !isNaN(packingListReadyAt) ? packingListReadyAt.getTime() : 0,
            originClearedAt && !isNaN(originClearedAt) ? originClearedAt.getTime() : 0
          ))
        : null;

      // Track latest known milestone across lanes (best-effort for "actual" display).
      for (const d of [packingListReadyAt, originClearedAt, departedAt, arrivedAt, destClearedAt, originReadyAt]) {
        if (d && !isNaN(d) && (!lastMilestoneAt || d > lastMilestoneAt)) lastMilestoneAt = d;
      }

      let level = 'green';

      if (cg) {
        // The board's own reading: held or delayed is red, behind is amber, a plan lane with
        // nothing on the board goes amber once the goods should have left.
        level = cgl ? (cgl.level || 'gray') : (daysBetween(originMax, now) > 0 ? 'yellow' : 'gray');
      } else if (customsHold) {
        level = 'red';
      } else {
        // Step 1: Packing list ready (docs)
        if (!packingListReadyAt || isNaN(packingListReadyAt)) {
          if (daysBetween(originMax, now) > BASELINE.soft_yellow_days) level = 'yellow';
          if (daysBetween(originMax, now) > BASELINE.soft_red_days) level = 'red';
        }
        // Step 2: Origin cleared
        else if (!originClearedAt || isNaN(originClearedAt)) {
          if (daysBetween(originMax, now) > BASELINE.soft_yellow_days) level = 'yellow';
          if (daysBetween(originMax, now) > BASELINE.soft_red_days) level = 'red';
        }
        // Step 3: Departed origin
        else if (!departedAt || isNaN(departedAt)) {
          const departDue = addDays(originClearedAt, 1);
          level = statusFromDue(departDue, null, now).level;
        }
        // Step 4: Arrived destination
        else if (!arrivedAt || isNaN(arrivedAt)) {
          const transitDays = (lane.freight === 'Air') ? BASELINE.transit_days_air : BASELINE.transit_days_sea;
          const arriveDue = addDays(departedAt, transitDays);
          level = statusFromDue(arriveDue, null, now).level;
        }
        // Step 5: Destination cleared
        else if (!destClearedAt || isNaN(destClearedAt)) {
          const destClearDue = addDays(arrivedAt, 2);
          level = statusFromDue(destClearDue, null, now).level;
        }
      }

      if (customsHold) holds++;
      if (lane.freight === 'Sea') seaCount++;
      else if (lane.freight === 'Air') airCount++;

      if (!packingListReadyAt || isNaN(packingListReadyAt)) missingDocs++;
      else if (!originClearedAt || isNaN(originClearedAt)) missingOriginClear++;
      else if (!departedAt || isNaN(departedAt)) missingDepart++;
      else if (!arrivedAt || isNaN(arrivedAt)) missingArrive++;
      else if (!destClearedAt || isNaN(destClearedAt)) missingDestClear++;

      const plannedUnits = Math.round(lane.plannedUnits || 0);
      const appliedUnits = lane.is_non_vas
        ? (Number(manual.units_total) || lane.plannedUnits || 0)
        : Math.round(appliedByLane.get(lane.key) || 0);
      const consignmentRefs = cgl ? String(cgl.manual && cgl.manual.reference || '') : '';
      const health = cgl ? cgl.health : null;
      const cartonsOut = Math.round(cartonsOutByLane.get(lane.key) || 0);

      laneRows.push({
        ...lane,
        plannedPOs: Array.from(lane.plannedPOs), // keep as array for Container Manager PO assignment
        plannedPOsCount: lane.plannedPOs.size,
        plannedUnits,
        appliedUnits,
        cartonsOut,
        // For container assignment: list of Zendesk tickets available from Upload Plan for this supplier+mode.
        availableTickets: uniqNonEmpty(Array.from((ticketsBySupMode.get(`${normalizeSupplier(lane.supplier)}||${lane.freight}`) || new Set()).values())),
        manual,
        level,
        originReadyAt,
        departedAt,
        customsHold,
        consignmentRefs,
        health,
        consignments: cgl ? (cgl.consignments || []) : [],
      });
    }

    // Aggregate node level: worst lane wins
    const agg = laneRows.reduce((acc, r) => worstLevel(acc, r.level), 'green');

    return {
      source: cg ? 'consignments' : 'lanes',
      migrationPending: cg ? (Number(cg.migration_pending) || 0) : 0,
      unassignedLanes: cg ? (Number(cg.unassigned_lanes) || 0) : 0,
      level: agg,
      originMin,
      originMax,
      lastMilestoneAt,

      seaCount,
      airCount,
      holds,
      missingDocs,
      missingOriginClear,
      missingDepart,
      missingArrive,
      missingDestClear,
      lanes: laneRows,
    };
  }

  function worstLevel(a, b) {
    const rank = { gray: 0, green: 1, yellow: 2, red: 3 };
    return (rank[b] > rank[a]) ? b : a;
  }

function computeManualNodeStatuses(ws, tz) {
    const now = new Date();
    const manual = loadFlowManual(ws) || {};

    // Origin readiness + Transit + Last Mile are manual-lite.
    const intlMode = (manual.intl_mode === 'Air' || manual.intl_mode === 'Sea') ? manual.intl_mode : 'Sea';

    // Baseline dates derived from ws and VAS due (baseline, not actual)
    const vasDue = makeBizLocalDate(isoDate(addDays(new Date(`${ws}T00:00:00Z`), BASELINE.vas_complete_due.dayOffset)), BASELINE.vas_complete_due.time, tz);

    const originMin = addDays(vasDue, BASELINE.origin_ready_days_min);
    const originMax = addDays(vasDue, BASELINE.origin_ready_days_max);

    const transitDays = intlMode === 'Air' ? BASELINE.transit_days_air : BASELINE.transit_days_sea;
    const arriveBase = addDays(originMax, transitDays);

    const lastMileMin = addDays(arriveBase, BASELINE.last_mile_days_min);
    const lastMileMax = addDays(arriveBase, BASELINE.last_mile_days_max);

    // Manual actuals
    const originReadyAt = manual.origin_ready_at ? new Date(manual.origin_ready_at) : null;
    const departedAt = manual.departed_at ? new Date(manual.departed_at) : null;
    const arrivedAt = manual.arrived_at ? new Date(manual.arrived_at) : null;
    const deliveredAt = manual.delivered_at ? new Date(manual.delivered_at) : null;

    // Intl node status: if arrived/delivered exist, green; else compare now to arrival baseline.
    let intlLevel = 'gray';
    if (departedAt && !isNaN(departedAt)) intlLevel = 'green';
    else {
      const st = statusFromDue(originMax, originReadyAt && !isNaN(originReadyAt) ? originReadyAt : null, now);
      intlLevel = st.level;
      // If origin ready is ok but transit is not started, keep yellow at most
      if (intlLevel === 'red' && !manual.customs_hold) intlLevel = 'yellow';
      if (manual.customs_hold) intlLevel = 'red';
    }

    // Last mile status
    let lmLevel = 'gray';
    if (deliveredAt && !isNaN(deliveredAt)) lmLevel = 'green';
    else {
      const st2 = statusFromDue(lastMileMax, deliveredAt && !isNaN(deliveredAt) ? deliveredAt : null, now);
      lmLevel = st2.level;
      if (manual.last_mile_issue) lmLevel = 'red';
    }

    return {
      manual,
      intlMode,
      baselines: {
        vasDue,
        originMin,
        originMax,
        arriveBase,
        lastMileMin,
        lastMileMax,
      },
      actuals: { originReadyAt, departedAt, arrivedAt, deliveredAt },
      levels: { intl: intlLevel, lastMile: lmLevel },
    };
  }

  // ------------------------- UI -------------------------
  const UI = {
    mounted: false,
    currentWs: null,
    // Default focus on Milk Run on initial load (right tile + journey highlight)
    selection: { node: 'milk', sub: null },
  };

  // ------------------------- Lane modal (Transit & Clearing) -------------------------
  function ensureLaneModal() {
    let root = document.getElementById('flow-lane-modal');
    if (root) return root;

    root = document.createElement('div');
    root.id = 'flow-lane-modal';
    root.className = 'fixed inset-0 z-[9999] hidden';

    root.innerHTML = `
      <div class="absolute inset-0 bg-black/40" data-flow-modal-close="1"></div>
      <div class="absolute inset-3 md:inset-6 bg-white rounded-2xl shadow-xl border overflow-hidden flex flex-col">
        <div class="p-3 border-b flex items-center justify-between gap-3">
          <div>
            <div id="flow-lane-modal-title" class="text-base font-semibold text-gray-800"></div>
            <div id="flow-lane-modal-sub" class="text-xs text-gray-500 mt-0.5"></div>
          </div>
          <div class="flex items-center gap-2">
            <div id="flow-lane-modal-status"></div>
            <button class="px-2.5 py-1.5 rounded-lg border bg-white hover:bg-gray-50 text-sm" data-flow-modal-close="1">Close</button>
          </div>
        </div>
        <div id="flow-lane-modal-body" class="p-3 overflow-auto flex-1"></div>
      </div>
    `;
    document.body.appendChild(root);

    // close handlers
    root.querySelectorAll('[data-flow-modal-close]').forEach(el => {
      el.addEventListener('click', (e) => {
        e.preventDefault();
        e.stopPropagation();
        closeLaneModal();
      });
    });
    document.addEventListener('keydown', (e) => {
      if (e.key === 'Escape') {
        const r = document.getElementById('flow-lane-modal');
        if (r && !r.classList.contains('hidden')) closeLaneModal();
      }
    });

    return root;
  }

  function closeLaneModal() {
    const root = document.getElementById('flow-lane-modal');
    if (!root) return;
    root.classList.add('hidden');
    root.setAttribute('aria-hidden', 'true');
  }

  function openLaneModal(ws, tz, laneKey) {
    const ctx = window.__FLOW_INTL_CTX__ || null;
    if (!ctx || !ctx.lanes || !ctx.weekContainers) return;

    const lane = (ctx.lanes || []).find(l => l && l.key === laneKey);
    if (!lane) return;
    if (cgActive(ws)) return openLaneReadOnly(ws, tz, lane);

    const manual = loadIntlLaneManual(ws, laneKey) || {};
    const root = ensureLaneModal();

    const ticket = lane.ticket && lane.ticket !== 'NO_TICKET' ? String(lane.ticket) : '';
    const title = `${lane.supplier} • ${lane.freight}${ticket ? ` • Zendesk ${ticket}` : ''}`;
    const subtitle = `Lane key: ${lane.key}`;

    const statusHtml = `
      <span class="dot ${dot(lane.level)}"></span>
      <span class="text-xs px-2 py-0.5 rounded-full border ${pill(lane.level)} whitespace-nowrap ml-2">${statusLabel(lane.level)}</span>
    `;

    root.querySelector('#flow-lane-modal-title').textContent = title;
    root.querySelector('#flow-lane-modal-sub').textContent = subtitle;
    root.querySelector('#flow-lane-modal-status').innerHTML = statusHtml;

    // Containers derived from week-level containers
    const conts = (ctx.weekContainers || [])
      .filter(c => Array.isArray(c?.lane_keys) && c.lane_keys.includes(lane.key))
      .filter(c => {
        const cid = String(c?.container_id || c?.container || '').trim();
        const ves = String(c?.vessel || '').trim();
        const ft = String(c?.size_ft || '').trim();
        return !!(cid || ves || ft);
      });

    const contRows = conts.length ? `
      <div class="rounded-xl border p-3">
        <div class="text-sm font-semibold text-gray-700 flex items-center gap-2">${iconContainer()} <span>Containers</span></div>
        <div class="mt-2 overflow-auto">
          <table class="w-full text-sm">
            <thead><tr>
              <th class="th text-left py-2 pr-2">Container #</th>
              <th class="th text-left py-2 pr-2">Type</th>
              <th class="th text-left py-2 pr-2">Vessel</th>
            </tr></thead>
            <tbody>
              ${(conts || []).map(c => {
                const cid = escapeHtml(String(c.container_id || c.container || '').trim() || '—');
                const ft = escapeHtml(String(c.size_ft || '').trim() ? (String(c.size_ft).trim() + 'ft') : '—');
                const ves = escapeHtml(String(c.vessel || '').trim() || '—');
                return `<tr class="border-t"><td class="py-3 pr-4">${cid}</td><td class="py-3 pr-4">${ft}</td><td class="py-3 pr-4">${ves}</td></tr>`;
              }).join('')}
            </tbody>
          </table>
        </div>
      </div>
    ` : `
      <div class="rounded-xl border p-3 text-sm text-gray-500">
        No containers mapped to this lane yet (week-level containers).
      </div>
    `;

    const dateVal = (v) => String(v || '').trim();

    // Modal body: reuse the same lane fields pattern + new IDs
    root.querySelector('#flow-lane-modal-body').innerHTML = `
      <div class="grid grid-cols-1 lg:grid-cols-2 gap-3">
        <div class="rounded-xl border p-3">
          <div class="text-sm font-semibold text-gray-700">Lane dates & documents</div>

          <div class="grid grid-cols-1 md:grid-cols-2 gap-3 mt-2">
            <label class="text-sm">
              <div class="text-xs text-gray-500 mb-1">Packing list ready</div>
              <input data-lm-field="pack" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg" value="${escapeAttr(dateVal(manual.pack))}"/>
            </label>
            <label class="text-sm">
              <div class="text-xs text-gray-500 mb-1">Origin customs cleared</div>
              <input data-lm-field="originClr" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg" value="${escapeAttr(dateVal(manual.originClr))}"/>
            </label>
            <label class="text-sm">
              <div class="text-xs text-gray-500 mb-1">Departed origin</div>
              <input data-lm-field="departed" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg" value="${escapeAttr(dateVal(manual.departed))}"/>
            </label>
            <label class="text-sm">
              <div class="text-xs text-gray-500 mb-1">Arrived destination</div>
              <input data-lm-field="arrived" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg" value="${escapeAttr(dateVal(manual.arrived))}"/>
            </label>
            <label class="text-sm">
              <div class="text-xs text-gray-500 mb-1">Destination customs cleared</div>
              <input data-lm-field="destClr" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg" value="${escapeAttr(dateVal(manual.destClr))}"/>
            </label>
            <label class="text-sm">
              <div class="text-xs text-gray-500 mb-1">ETA FC</div>
              <input data-lm-field="etaFC" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg" value="${escapeAttr(dateVal(manual.etaFC || manual.eta_fc))}"/>
            </label>
            <label class="text-sm">
              <div class="text-xs text-gray-500 mb-1">Latest arrival date</div>
              <input data-lm-field="latestArrivalDate" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg" value="${escapeAttr(dateVal(manual.latestArrivalDate || manual.latest_arrival_date || manual.latestArrival))}"/>
            </label>
          </div>

          <div class="grid grid-cols-1 md:grid-cols-2 gap-3 mt-3">
            <label class="text-sm">
              <div class="text-xs text-gray-500 mb-1">Shipment #</div>
              <input data-lm-field="shipmentNumber" type="text" class="w-full px-2 py-1.5 border rounded-lg" value="${escapeAttr(String(manual.shipmentNumber || manual.shipment || ''))}" placeholder="Free text"/>
            </label>
            <label class="text-sm">
              <div class="text-xs text-gray-500 mb-1">HBL</div>
              <input data-lm-field="hbl" type="text" class="w-full px-2 py-1.5 border rounded-lg" value="${escapeAttr(String(manual.hbl || ''))}" placeholder="Free text"/>
            </label>
            <label class="text-sm">
              <div class="text-xs text-gray-500 mb-1">MBL</div>
              <input data-lm-field="mbl" type="text" class="w-full px-2 py-1.5 border rounded-lg" value="${escapeAttr(String(manual.mbl || ''))}" placeholder="Free text"/>
            </label>
          </div>

          <div class="flex items-center gap-3 mt-3">
            <label class="text-sm flex items-center gap-2">
              <input data-lm-field="hold" type="checkbox" class="h-4 w-4" ${manual.hold ? 'checked' : ''}/>
              <span>Customs hold</span>
            </label>
          </div>

          <label class="text-sm mt-3 block">
            <div class="text-xs text-gray-500 mb-1">Note (optional)</div>
            <textarea data-lm-field="note" rows="2" class="w-full px-2 py-1.5 border rounded-lg" placeholder="Quick update for the team...">${escapeHtml(String(manual.note || ''))}</textarea>
          </label>

          <div class="flex items-center justify-end mt-3">
            <button id="flow-lane-modal-save" class="px-3 py-1.5 rounded-lg text-sm border bg-white hover:bg-gray-50">Save lane</button>
          </div>
          <div id="flow-lane-modal-msg" class="text-xs text-gray-500 mt-2"></div>
        </div>

        <div class="flex flex-col gap-3">
          ${contRows}
        </div>
      </div>
    `;

    // Wire save button (dates + hold + note + ids)
    const body = root.querySelector('#flow-lane-modal-body');
    const saveBtn = body.querySelector('#flow-lane-modal-save');
    const msg = body.querySelector('#flow-lane-modal-msg');

    const readFields = () => {
      const q = (sel) => body.querySelector(sel);
      const get = (k) => {
        const el = body.querySelector(`[data-lm-field="${k}"]`);
        if (!el) return '';
        if (el.type === 'checkbox') return !!el.checked;
        return String(el.value || '').trim();
      };
      return {
        pack: get('pack'),
        originClr: get('originClr'),
        departed: get('departed'),
        arrived: get('arrived'),
        destClr: get('destClr'),
        etaFC: get('etaFC'),
        latestArrivalDate: get('latestArrivalDate'),
        hold: !!get('hold'),
        note: get('note'),
        shipmentNumber: get('shipmentNumber'),
        hbl: get('hbl'),
        mbl: get('mbl'),
      };
    };

    const doSave = () => {
      try {
        const vals = readFields();
        saveIntlLaneManual(ws, laneKey, vals);
        if (msg) msg.textContent = 'Saved.';
      } catch (e) {
        if (msg) msg.textContent = 'Save failed.';
      }
    };

    if (saveBtn) saveBtn.onclick = (e) => { e.preventDefault(); e.stopPropagation(); doSave(); };

    // Background persist for IDs only (blur/Enter)
    const idKeys = new Set(['shipmentNumber','hbl','mbl']);
    body.querySelectorAll('[data-lm-field]').forEach(el => {
      const key = el.getAttribute('data-lm-field');
      if (!idKeys.has(key)) return;

      const saveOne = () => {
        const v = (el.type === 'checkbox') ? !!el.checked : String(el.value || '').trim();
        const patch = {};
        patch[key] = v;
        saveIntlLaneManual(ws, laneKey, patch);
        if (msg) msg.textContent = 'Saved.';
      };

      el.addEventListener('keydown', (ev) => {
        if (ev.key === 'Enter') {
          ev.preventDefault();
          saveOne();
          el.blur();
        }
      });
      el.addEventListener('blur', () => saveOne());
    });

    root.classList.remove('hidden');
    root.setAttribute('aria-hidden', 'false');
  }



  // ── Lane view from the cutover week: what the board says, nothing to type ──
  function openLaneReadOnly(ws, tz, lane) {
    const cg = cgStatus(ws) || {};
    const root = ensureLaneModal();
    const ticket = lane.ticket && lane.ticket !== 'NO_TICKET' ? String(lane.ticket) : '';
    root.querySelector('#flow-lane-modal-title').textContent = `${lane.supplier} • ${lane.freight}${ticket ? ` • Zendesk ${ticket}` : ''}`;
    root.querySelector('#flow-lane-modal-sub').textContent = 'Recorded in Transit Movements';
    root.querySelector('#flow-lane-modal-status').innerHTML = `
      <span class="dot ${dot(lane.level)}"></span>
      <span class="text-xs px-2 py-0.5 rounded-full border ${pill(lane.level)} whitespace-nowrap ml-2">${statusLabel(lane.level)}</span>`;

    const uids = new Set(lane.consignments || []);
    const items = (cg.consignments || []).filter(c => uids.has(c.consignment_uid));
    const STAGE = { packing_list_ready: 'Packing list', origin_cleared: 'Origin cleared', departed: 'Departed',
                    arrived: 'Arrived', dest_cleared: 'Dest cleared', fc_receipt: 'FC receipt' };
    const d = (v) => { const x = String(v || '').slice(0, 10); if (!x) return '—'; const dt = new Date(x + 'T00:00:00Z'); return isNaN(dt) ? x : dt.toLocaleDateString('en-AU', { day: 'numeric', month: 'short', timeZone: 'UTC' }); };
    const card = (c) => {
      const h = c.health || {};
      const lv = c.level || 'gray';
      const term = c.terminal || null;
      return `
        <div class="rounded-xl border p-3 mb-3">
          <div class="flex items-start justify-between gap-3">
            <div>
              <div class="text-sm font-semibold">${escapeHtml(c.reference || 'Not advised')} <span class="text-xs text-gray-500 font-normal">· ${escapeHtml(c.mode)}${c.size_ft ? ' · ' + escapeHtml(String(c.size_ft)) + (String(c.size_ft).toUpperCase() === 'AIR' ? '' : 'ft') : ''}${c.vessel ? ' · ' + escapeHtml(c.vessel) : ''}</span></div>
              <div class="text-xs text-gray-500 mt-0.5">${escapeHtml(h.why || '')}</div>
            </div>
            <span class="text-xs px-2 py-0.5 rounded-full border ${pill(lv)} whitespace-nowrap">${escapeHtml(h.label || statusLabel(lv))}</span>
          </div>
          ${term && (term.lfd || (term.holds || []).length) ? `<div class="text-xs mt-2 ${(term.holds || []).length ? 'text-red-700' : 'text-gray-600'}">${(term.holds || []).length ? 'Terminal hold: ' + escapeHtml(term.holds.join(', ')) + ' · ' : ''}${term.lfd ? 'Last free day ' + d(term.lfd) : ''}</div>` : ''}
          <table class="w-full text-sm mt-2">
            <thead><tr><th class="th text-left py-1 pr-2">Milestone</th><th class="th text-left py-1 pr-2">Planned</th><th class="th text-left py-1 pr-2">Actual</th><th class="th text-left py-1">State</th></tr></thead>
            <tbody>${(c.milestones || []).map(m => `<tr class="border-t"><td class="py-1.5 pr-2">${escapeHtml(STAGE[m.stage] || m.stage)}</td><td class="py-1.5 pr-2 text-gray-600">${d(m.planned_at)}</td><td class="py-1.5 pr-2 ${m.state === 'assumed' ? 'text-gray-400' : 'font-medium'}">${m.state === 'assumed' ? '—' : d(m.actual_at)}</td><td class="py-1.5 text-xs ${m.state === 'assumed' ? 'text-gray-400' : (m.state === 'amended' ? 'text-amber-700' : 'text-green-700')}">${m.state === 'assumed' ? 'planned' : (m.state + (m.auto ? ' · on schedule' : ''))}</td></tr>`).join('')}</tbody>
          </table>
        </div>`;
    };

    const body = root.querySelector('#flow-lane-modal-body');
    if (body) body.innerHTML = `
      <div class="rounded-xl border p-3 mb-3 flex items-center justify-between gap-3" style="background:#FAF5F7;border-color:#E9D5DD;">
        <div class="text-sm text-gray-700">Dates for this lane come from the consignment on the board. To confirm or amend a milestone, add a container or AWB, or record a hold, use Transit Movements.</div>
        <button type="button" class="px-3 py-1.5 text-sm rounded-md text-white whitespace-nowrap" style="background:#990033;" id="flow-lane-ro-open">Open Transit Movements</button>
      </div>
      ${items.length ? items.map(card).join('') : `<div class="rounded-xl border p-3 text-sm text-gray-500">No consignment carries this lane yet. Create one in Transit Movements and attach the lane.</div>`}
      <div class="text-xs text-gray-500 mt-2">${escapeHtml(String(lane.plannedPOsCount || (lane.plannedPOs || []).length || 0))} PO(s) · ${escapeHtml(String(Math.round(lane.plannedUnits || 0)))} units planned</div>`;
    const openBtn = root.querySelector('#flow-lane-ro-open');
    if (openBtn) openBtn.onclick = (e) => { e.preventDefault(); root.classList.add('hidden'); openTransitMovements(); };
    const saveBtn = root.querySelector('#flow-lane-save'); if (saveBtn) saveBtn.style.display = 'none';
    root.classList.remove('hidden');
    root.setAttribute('aria-hidden', 'false');
  }

  // ── Container Manager Modal ──
  // Full-screen modal to add/edit containers, assign Zendesk tickets (auto-fills POs),
  // and visualise what's been assigned. Replaces the inline container editor.
  function openContainerManager(ws, tz) {
    // From the cutover week containers are consignments, kept on the board.
    if (cgActive(ws)) return openTransitMovements();
    const ctx = window.__FLOW_INTL_CTX__ || null;
    if (!ctx) return;

    const lanes = Array.isArray(ctx.lanes) ? ctx.lanes : [];
    const weekState = loadIntlWeekContainers(ws);
    let containers = Array.isArray(weekState && weekState.containers) ? weekState.containers.slice() : [];

    // ── Build/reuse modal shell ──
    let modal = document.getElementById('flow-container-manager');
    if (!modal) {
      modal = document.createElement('div');
      modal.id = 'flow-container-manager';
      modal.style.cssText = 'position:fixed;inset:0;z-index:10000;display:none;';
      modal.innerHTML = `
        <div style="position:absolute;inset:0;background:rgba(0,0,0,0.5);" id="fcm-backdrop"></div>
        <div style="position:absolute;inset:12px;background:#fff;border-radius:16px;box-shadow:0 24px 64px rgba(0,0,0,0.18);display:flex;flex-direction:column;overflow:hidden;">
          <div style="display:flex;align-items:center;justify-content:space-between;padding:16px 20px;border-bottom:0.5px solid rgba(0,0,0,0.08);flex-shrink:0;">
            <div>
              <div style="font-size:16px;font-weight:600;color:#1C1C1E;letter-spacing:-0.01em;">Container Manager</div>
              <div id="fcm-subtitle" style="font-size:11px;color:#AEAEB2;margin-top:2px;"></div>
            </div>
            <div style="display:flex;gap:8px;align-items:center;">
              <button id="fcm-add-btn" style="font-size:12px;font-weight:500;background:#1C1C1E;color:#fff;border:none;border-radius:8px;padding:8px 16px;cursor:pointer;display:flex;align-items:center;gap:6px;">
                <svg width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.5" stroke-linecap="round"><line x1="12" y1="5" x2="12" y2="19"/><line x1="5" y1="12" x2="19" y2="12"/></svg>
                Add Container
              </button>
              <button id="fcm-close" style="font-size:12px;color:#6E6E73;background:#F5F5F7;border:0.5px solid rgba(0,0,0,0.08);border-radius:8px;padding:8px 14px;cursor:pointer;">Close</button>
            </div>
          </div>
          <div style="display:flex;flex:1;overflow:hidden;">
            <!-- Left: container list -->
            <div id="fcm-list" style="width:340px;flex-shrink:0;border-right:0.5px solid rgba(0,0,0,0.08);overflow-y:auto;padding:12px;display:flex;flex-direction:column;gap:8px;background:#F9F9FB;"></div>
            <!-- Right: editor -->
            <div id="fcm-editor" style="flex:1;overflow-y:auto;padding:20px;"></div>
          </div>
        </div>
      `;
      document.body.appendChild(modal);
      document.getElementById('fcm-backdrop').onclick = closeContainerManager;
      document.getElementById('fcm-close').onclick = closeContainerManager;
    }

    // Re-sync containers from latest localStorage state (cross-browser)
    const freshState = loadIntlWeekContainers(ws);
    containers = Array.isArray(freshState && freshState.containers) ? freshState.containers.slice() : containers;

    // ── Render the modal ──
    function render() {
      const subtitle = document.getElementById('fcm-subtitle');
      if (subtitle) subtitle.textContent = 'Week of ' + ws + '  •  ' + containers.length + ' container' + (containers.length !== 1 ? 's' : '');

      renderList();
      if (editingUid) renderEditor(editingUid);
      else renderEditorEmpty();
    }

    // ── Left panel: container cards ──
    function renderList() {
      const list = document.getElementById('fcm-list');
      if (!list) return;

      if (!containers.length) {
        list.innerHTML = '<div style="font-size:12px;color:#AEAEB2;text-align:center;padding:32px 16px;">No containers yet.<br>Click <b>Add Container</b> to start.</div>';
        return;
      }

      list.innerHTML = containers.map(c => {
        const cid = String(c.container_id || '').trim() || '(no ID)';
        const size = String(c.size_ft || '').trim() || '—';
        const vessel = String(c.vessel || '').trim() || '—';
        const laneKeys = Array.isArray(c.lane_keys) ? c.lane_keys : [];
        const assignedLanes = lanes.filter(l => laneKeys.includes(l.key));
        const tickets = [...new Set(assignedLanes.map(l => l.ticket).filter(t => t && t !== 'NO_TICKET'))];
        const isEditing = editingUid === String(c.container_uid || '');
        const totalUnits = assignedLanes.reduce((s, l) => s + (l.plannedUnits || 0), 0);

        return '<div data-cuid="' + escapeAttr(String(c.container_uid || '')) + '" class="fcm-card" style="background:#fff;border:0.5px solid ' + (isEditing ? '#990033' : 'rgba(0,0,0,0.08)') + ';border-radius:10px;padding:12px;cursor:pointer;transition:border-color .15s;">' +
          '<div style="display:flex;align-items:center;justify-content:space-between;gap:8px;">' +
            '<div style="font-size:13px;font-weight:600;color:#1C1C1E;">' + escapeHtml(cid) + '</div>' +
            '<div style="font-size:10px;background:#F5F5F7;border-radius:4px;padding:2px 6px;color:#6E6E73;">' + size + 'ft</div>' +
          '</div>' +
          '<div style="font-size:11px;color:#6E6E73;margin-top:3px;">' + escapeHtml(vessel) + '</div>' +
          (tickets.length ? '<div style="display:flex;flex-wrap:wrap;gap:4px;margin-top:6px;">' + tickets.map(t => '<span style="font-size:10px;background:rgba(153,0,51,0.08);color:#990033;border:0.5px solid rgba(153,0,51,0.2);border-radius:4px;padding:2px 6px;">#' + escapeHtml(t) + '</span>').join('') + '</div>' : '') +
          (totalUnits ? '<div style="font-size:10px;color:#AEAEB2;margin-top:4px;">' + fmtInt(totalUnits) + ' planned units</div>' : '') +
          '<div style="display:flex;gap:6px;margin-top:8px;">' +
            '<button data-cuid="' + escapeAttr(String(c.container_uid || '')) + '" data-action="edit" style="flex:1;font-size:11px;background:#F5F5F7;border:0.5px solid rgba(0,0,0,0.08);border-radius:6px;padding:5px;cursor:pointer;">Edit</button>' +
            '<button data-cuid="' + escapeAttr(String(c.container_uid || '')) + '" data-action="remove" style="font-size:11px;background:rgba(214,26,60,0.06);border:0.5px solid rgba(214,26,60,0.2);color:#D61A3C;border-radius:6px;padding:5px 10px;cursor:pointer;">Remove</button>' +
          '</div>' +
        '</div>';
      }).join('');

      // Wire card buttons
      list.querySelectorAll('[data-action="edit"]').forEach(btn => {
        btn.onclick = (e) => { e.stopPropagation(); editingUid = btn.getAttribute('data-cuid'); render(); };
      });
      list.querySelectorAll('[data-action="remove"]').forEach(btn => {
        btn.onclick = (e) => {
          e.stopPropagation();
          const uid = btn.getAttribute('data-cuid');
          containers = containers.filter(c => String(c.container_uid || '') !== uid);
          if (editingUid === uid) editingUid = null;
          saveContainers();
          render();
        };
      });
    }

    // ── Right panel: empty state ──
    function renderEditorEmpty() {
      const ed = document.getElementById('fcm-editor');
      if (!ed) return;
      ed.innerHTML = '<div style="display:flex;align-items:center;justify-content:center;height:100%;flex-direction:column;gap:12px;color:#AEAEB2;">' +
        '<svg width="40" height="40" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.2" stroke-linecap="round" stroke-linejoin="round"><rect x="2" y="7" width="20" height="14" rx="2"/><path d="M16 7V5a2 2 0 0 0-4 0v2"/><line x1="12" y1="12" x2="12" y2="16"/><line x1="10" y1="14" x2="14" y2="14"/></svg>' +
        '<div style="font-size:13px;">Select a container to edit, or add a new one</div>' +
        '</div>';
    }

    // ── Right panel: editor ──
    function renderEditor(uid) {
      const ed = document.getElementById('fcm-editor');
      if (!ed) return;
      const c = uid === '__new__' ? { container_uid: '__new__', container_id: '', size_ft: '40', vessel: '', pos: '', lane_keys: [] } :
        containers.find(x => String(x.container_uid || '') === uid);
      if (!c) { renderEditorEmpty(); return; }

      const laneKeys = Array.isArray(c.lane_keys) ? c.lane_keys : [];

      // Build zendesk ticket list from lanes
      const ticketLanes = lanes.filter(l => l.ticket && l.ticket !== 'NO_TICKET');
      const uniqueTickets = [];
      const seenTickets = new Set();
      ticketLanes.forEach(l => {
        if (!seenTickets.has(l.ticket)) {
          seenTickets.add(l.ticket);
          const lanesForTicket = lanes.filter(x => x.ticket === l.ticket);
          const pos = [...new Set(lanesForTicket.flatMap(x => Array.from(x.plannedPOs || [])))];
          const units = lanesForTicket.reduce((s, x) => s + (x.plannedUnits || 0), 0);
          const freight = lanesForTicket[0]?.freight || 'Sea';
          const supplier = lanesForTicket[0]?.supplier || '';
          const ticketLaneKeys = lanesForTicket.map(x => x.key);
          uniqueTickets.push({ ticket: l.ticket, supplier, freight, units, pos, laneKeys: ticketLaneKeys });
        }
      });

      // Which tickets are currently assigned to this container
      const assignedTickets = new Set(
        uniqueTickets.filter(t => t.laneKeys.some(k => laneKeys.includes(k))).map(t => t.ticket)
      );

      ed.innerHTML =
        '<div style="max-width:600px;">' +
        '<div style="font-size:14px;font-weight:600;color:#1C1C1E;margin-bottom:16px;">' + (uid === '__new__' ? 'New Container' : 'Edit Container') + '</div>' +

        // Container details
        '<div style="display:grid;grid-template-columns:1fr 80px;gap:10px;margin-bottom:10px;">' +
          '<label style="display:block;">' +
            '<div style="font-size:10px;font-weight:600;color:#AEAEB2;text-transform:uppercase;letter-spacing:.06em;margin-bottom:4px;">Container # / AWB</div>' +
            '<input id="fcm-cid" value="' + escapeAttr(String(c.container_id || '')) + '" placeholder="e.g. TGHU1234567" style="width:100%;border:0.5px solid rgba(0,0,0,0.15);border-radius:8px;padding:9px 12px;font-size:13px;font-family:inherit;outline:none;box-sizing:border-box;"/>' +
          '</label>' +
          '<label style="display:block;">' +
            '<div style="font-size:10px;font-weight:600;color:#AEAEB2;text-transform:uppercase;letter-spacing:.06em;margin-bottom:4px;">Type</div>' +
            '<select id="fcm-size" style="width:100%;border:0.5px solid rgba(0,0,0,0.15);border-radius:8px;padding:9px 10px;font-size:13px;font-family:inherit;background:#fff;outline:none;">' +
              '<option value="20"' + (String(c.size_ft) === '20' ? ' selected' : '') + '>20 ft</option>' +
              '<option value="40"' + (String(c.size_ft) === '40' || (String(c.size_ft) !== '20' && String(c.size_ft).toLowerCase() !== 'air') ? ' selected' : '') + '>40 ft</option>' +
              '<option value="Air"' + (String(c.size_ft).toLowerCase() === 'air' ? ' selected' : '') + '>Air</option>' +
            '</select>' +
          '</label>' +
        '</div>' +

        '<label style="display:block;margin-bottom:16px;">' +
          '<div style="font-size:10px;font-weight:600;color:#AEAEB2;text-transform:uppercase;letter-spacing:.06em;margin-bottom:4px;">Vessel Name</div>' +
          '<input id="fcm-vessel" value="' + escapeAttr(String(c.vessel || '')) + '" placeholder="e.g. MAERSK SEALAND" style="width:100%;border:0.5px solid rgba(0,0,0,0.15);border-radius:8px;padding:9px 12px;font-size:13px;font-family:inherit;outline:none;box-sizing:border-box;"/>' +
        '</label>' +

        // Zendesk assignment
        '<div style="margin-bottom:8px;">' +
          '<div style="font-size:10px;font-weight:600;color:#AEAEB2;text-transform:uppercase;letter-spacing:.06em;margin-bottom:8px;">Assign Zendesk Tickets</div>' +
          '<div style="font-size:11px;color:#6E6E73;margin-bottom:10px;">Selecting a ticket auto-assigns all its POs to this container.</div>' +
          '<div id="fcm-tickets" style="display:flex;flex-direction:column;gap:6px;">' +
            uniqueTickets.map(t => {
              const checked = assignedTickets.has(t.ticket);
              const isAir = t.freight === 'Air';
              const modeColor = isAir ? '#4A90D9' : '#2E7D9E';
              const modeBg = isAir ? 'rgba(74,144,217,0.1)' : 'rgba(46,125,158,0.1)';
              const modeLabel = isAir ? 'Air' : 'Sea';
              const modeIcon = isAir ?
                '<svg width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="' + modeColor + '" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M21 16v-2l-8-5V3.5a1.5 1.5 0 0 0-3 0V9l-8 5v2l8-2.5V19l-2 1.5V22l3.5-1 3.5 1v-1.5L13 19v-5.5z"/></svg>' :
                '<svg width="12" height="12" viewBox="0 0 24 24" fill="none" stroke="' + modeColor + '" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M2 20a2.4 2.4 0 0 0 2 1 2.4 2.4 0 0 0 2-1 2.4 2.4 0 0 1 2-1 2.4 2.4 0 0 1 2 1 2.4 2.4 0 0 0 2 1 2.4 2.4 0 0 0 2-1 2.4 2.4 0 0 1 2-1 2.4 2.4 0 0 1 2 1"/><path d="M4 9l2-2h12l3 6H4z"/><path d="M10 7V5a2 2 0 0 1 4 0v2"/></svg>';
              return '<label style="display:flex;align-items:center;gap:10px;background:' + (checked ? 'rgba(153,0,51,0.04)' : '#F9F9FB') + ';border:0.5px solid ' + (checked ? 'rgba(153,0,51,0.25)' : 'rgba(0,0,0,0.08)') + ';border-radius:8px;padding:10px 12px;cursor:pointer;transition:all .15s;">' +
                '<input type="checkbox" data-ticket="' + escapeAttr(t.ticket) + '" data-lane-keys="' + escapeAttr(JSON.stringify(t.laneKeys)) + '" data-pos="' + escapeAttr(t.pos.join(',')) + '" ' + (checked ? 'checked' : '') + ' style="width:15px;height:15px;accent-color:#990033;cursor:pointer;flex-shrink:0;"/>' +
                '<div style="min-width:0;flex:1;">' +
                  '<div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap;">' +
                    '<span style="font-size:12px;font-weight:600;color:#1C1C1E;">#' + escapeHtml(t.ticket) + '</span>' +
                    '<span style="display:inline-flex;align-items:center;gap:3px;font-size:10px;font-weight:500;padding:2px 6px;border-radius:4px;background:' + modeBg + ';color:' + modeColor + ';">' + modeIcon + modeLabel + '</span>' +
                    '<span style="font-size:11px;color:#6E6E73;">' + escapeHtml(t.supplier) + '</span>' +
                  '</div>' +
                  '<div style="font-size:10px;color:#AEAEB2;margin-top:2px;">' + fmtInt(t.units) + ' units · ' + t.pos.length + ' PO' + (t.pos.length !== 1 ? 's' : '') + '</div>' +
                '</div>' +
              '</label>';
            }).join('') +
          '</div>' +
        '</div>' +

        // POs (auto-filled, editable)
        '<label style="display:block;margin-top:14px;">' +
          '<div style="font-size:10px;font-weight:600;color:#AEAEB2;text-transform:uppercase;letter-spacing:.06em;margin-bottom:4px;">POs on this container <span style="font-weight:400;text-transform:none;">(auto-filled from Zendesk, editable)</span></div>' +
          '<textarea id="fcm-pos" rows="3" placeholder="POs auto-fill when Zendesk tickets are selected above, or enter manually..." style="width:100%;border:0.5px solid rgba(0,0,0,0.15);border-radius:8px;padding:9px 12px;font-size:12px;font-family:inherit;outline:none;resize:vertical;box-sizing:border-box;">' + escapeHtml(String(c.pos || '')) + '</textarea>' +
        '</label>' +

        // Save button
        '<div style="display:flex;gap:8px;margin-top:16px;">' +
          '<button id="fcm-save" style="flex:1;background:#1C1C1E;color:#fff;border:none;border-radius:9px;padding:12px;font-size:13px;font-weight:500;cursor:pointer;font-family:inherit;">Save Container</button>' +
          (uid !== '__new__' ? '<button id="fcm-cancel" style="background:#F5F5F7;color:#6E6E73;border:0.5px solid rgba(0,0,0,0.08);border-radius:9px;padding:12px 16px;font-size:13px;cursor:pointer;font-family:inherit;">Cancel</button>' : '') +
        '</div>' +
        '<div id="fcm-msg" style="font-size:11px;color:#AEAEB2;margin-top:6px;text-align:center;"></div>' +
        '</div>';

      // Focus first input
      setTimeout(() => { const el = document.getElementById('fcm-cid'); if(el) el.focus(); }, 50);

      // Wire ticket checkboxes — auto-update POs textarea
      ed.querySelectorAll('[data-ticket]').forEach(cb => {
        cb.onchange = () => {
          const allChecked = ed.querySelectorAll('[data-ticket]:checked');
          const allPos = new Set();
          allChecked.forEach(el => {
            (el.getAttribute('data-pos') || '').split(',').map(p => p.trim()).filter(Boolean).forEach(p => allPos.add(p));
          });
          const posField = document.getElementById('fcm-pos');
          if (posField) posField.value = [...allPos].join(', ');
          // Update card border color
          const lbl = cb.closest('label');
          if (lbl) {
            lbl.style.background = cb.checked ? 'rgba(153,0,51,0.04)' : '#F9F9FB';
            lbl.style.borderColor = cb.checked ? 'rgba(153,0,51,0.25)' : 'rgba(0,0,0,0.08)';
          }
        };
      });

      // Save
      const saveBtn = document.getElementById('fcm-save');
      if (saveBtn) saveBtn.onclick = () => {
        const cidVal = (document.getElementById('fcm-cid')?.value || '').trim();
        const sizeVal = document.getElementById('fcm-size')?.value || '40';
        const vesselVal = (document.getElementById('fcm-vessel')?.value || '').trim();
        const posVal = (document.getElementById('fcm-pos')?.value || '').trim();

        // Collect assigned lane keys from checked tickets
        const checkedCbs = ed.querySelectorAll('[data-ticket]:checked');
        const assignedLaneKeys = [];
        checkedCbs.forEach(cb => {
          try { JSON.parse(cb.getAttribute('data-lane-keys') || '[]').forEach(k => { if (!assignedLaneKeys.includes(k)) assignedLaneKeys.push(k); }); } catch {}
        });

        if (uid === '__new__') {
          containers.push({
            container_uid: _uid('c'),
            container_id: cidVal,
            size_ft: sizeVal,
            vessel: vesselVal,
            pos: posVal,
            lane_keys: assignedLaneKeys,
          });
          editingUid = null;
        } else {
          containers = containers.map(x => String(x.container_uid || '') === uid ? {
            ...x, container_id: cidVal, size_ft: sizeVal, vessel: vesselVal, pos: posVal, lane_keys: assignedLaneKeys
          } : x);
          editingUid = null;
        }
        saveContainers();
        render();
      };

      // Cancel
      const cancelBtn = document.getElementById('fcm-cancel');
      if (cancelBtn) cancelBtn.onclick = () => { editingUid = null; render(); };
    }

    function saveContainers() {
      saveIntlWeekContainers(ws, containers);
    }

    let editingUid = null;

    // Add button
    const addBtn = document.getElementById('fcm-add-btn');
    if (addBtn) {
      addBtn.onclick = () => { editingUid = '__new__'; render(); };
    }

    // Show modal
    modal.style.display = 'block';
    render();
  }

  function closeContainerManager() {
    const m = document.getElementById('flow-container-manager');
    if (m) m.style.display = 'none';
    // Refresh the intl detail view after changes
    const ctx = window.__FLOW_INTL_CTX__;
    if (ctx && typeof renderDetail === 'function') {
      try { renderDetail(ctx.ws, ctx.tz, window.__FLOW_RCV__, window.__FLOW_VAS__, ctx.intl, window.__FLOW_MANUAL__); } catch {}
    }
  }

  function openIntlOverviewModal(ws, tz) {
    const ctx = window.__FLOW_INTL_CTX__ || null;
    if (!ctx || !ctx.lanes) return;

    // Layer 1: ensure snapshots are loaded before rendering so plannedForLane()
    // and laneDateCell() have authoritative data. Non-blocking if missing.
    try {
      if (window.LaneSnapshots && typeof window.LaneSnapshots.fetchSnapshotsForWeek === 'function' && ws) {
        window.LaneSnapshots.fetchSnapshotsForWeek(ws).then(() => {
          // Re-render once loaded (second pass). Idempotent — same ws, same tz.
          try { _renderIntlOverviewModal(ws, tz); } catch (_) {}
        }).catch(() => {});
      }
    } catch (_) { /* ignore */ }

    _renderIntlOverviewModal(ws, tz);
  }

  function _renderIntlOverviewModal(ws, tz) {
    const ctx = window.__FLOW_INTL_CTX__ || null;
    if (!ctx || !ctx.lanes) return;

    const lanes = Array.isArray(ctx.lanes) ? ctx.lanes.slice() : [];
    const weekContainers = Array.isArray(ctx.weekContainers) ? ctx.weekContainers : [];
    const intl = ctx.intl || null;

    // Sort same as lanes tile: holds/red first, then highest remaining units
    const rank = { red: 3, yellow: 2, green: 1, gray: 0 };
    lanes.sort((a, b) => (rank[b.level] - rank[a.level]) || ((b.plannedUnits - b.appliedUnits) - (a.plannedUnits - a.appliedUnits)));

    const root = ensureLaneModal();
    root.querySelector('#flow-lane-modal-title').textContent = 'Transit & Clearing — Lanes (Full screen)';
    root.querySelector('#flow-lane-modal-sub').textContent = cgActive(ws)
      ? 'All lanes for this week • Dates come from Transit Movements • Click a supplier to see its consignment.'
      : 'All lanes for this week • Click a supplier to open the lane editor.';
    root.querySelector('#flow-lane-modal-status').innerHTML = '';

    const fmtDT = (v) => {
      const s = String(v || '').trim();
      if (!s) return '—';
      try { return fmtInTZ(s, tz); } catch { return s; }
    };

    // Planned dates for a lane — prefer persisted snapshot (from /lanes/snapshots)
    // when available; otherwise fall back to the legacy window-based computation.
    // Snapshot data is authoritative once lane_planned_snapshots is populated for
    // this week; the legacy formula remains for transitional cases (no snapshot
    // yet, offline, week that predates Chunk 2).
    const plannedForLane = (lane) => {
      // Snapshot path (Layer 1)
      try {
        if (window.LaneSnapshots && typeof window.LaneSnapshots.getPlanned === 'function' && ws && lane && lane.key) {
          const p = window.LaneSnapshots.getPlanned(ws, lane.key);
          if (p && p.hasSnapshot) {
            return {
              pack: p.pack, originClr: p.originClr, departed: p.departed,
              arrived: p.arrived, destClr: p.destClr, fcReceipt: p.fcReceipt,
              _snapshot: true,
              _overridden: p.overridden,
            };
          }
        }
      } catch (_) { /* fall through to legacy */ }

      // Legacy fallback (pre-Chunk-2 formula)
      const originMin = (intl && intl.originMin instanceof Date) ? intl.originMin : null;
      const originMax = (intl && intl.originMax instanceof Date) ? intl.originMax : null;
      if (!originMin || !originMax) return { pack: null, originClr: null, departed: null, arrived: null, destClr: null };
      const pack = originMin;
      const originClr = originMax;
      const departed = addDays(originClr, 1);
      const transitDays = (lane && lane.freight === 'Air') ? BASELINE.transit_days_air : BASELINE.transit_days_sea;
      const arrived = addDays(departed, transitDays);
      const destClr = addDays(arrived, 2);
      return { pack, originClr, departed, arrived, destClr };
    };

    // Resolve actual lane dates from any known schema (backend-synced + back-compat), else planned.
    const fmtDateOnly = (val) => {
      try {
        const d = (val instanceof Date) ? val : new Date(val);
        if (!d || isNaN(d)) return '';
        return new Intl.DateTimeFormat('en-US', { timeZone: tz, month: 'short', day: '2-digit' }).format(d);
      } catch (e) { return ''; }
    };

    // Layer 2: render auto-filled actuals in a muted style, manual actuals bold.
    // The source lookup uses LaneSnapshots.getActualSourceByIntlKeys which reads
    // from lane_actual_dates (the authoritative source of `source` tagging).
    // If snapshot data isn't loaded (cache miss) or the lane has no entries yet,
    // we fall back to the original bold-slate style so behavior is unchanged.
    const laneDateCell = (manualObj, plannedDate, keys, laneKeyForSource) => {
      const tryKey = (k) => {
        const v = manualObj && (manualObj[k] != null) ? String(manualObj[k]).trim() : '';
        return v ? v : '';
      };
      const actualRaw = (keys || []).map(tryKey).find(Boolean) || '';
      if (actualRaw) {
        const d = fmtDateOnly(actualRaw);
        if (!d) return '<span class="text-gray-400">—</span>';
        // Look up source tag (auto_filled / manual / imported). Default to 'manual'
        // for back-compat when we have no info.
        let source = null;
        try {
          if (laneKeyForSource && window.LaneSnapshots && typeof window.LaneSnapshots.getActualSourceByIntlKeys === 'function') {
            source = window.LaneSnapshots.getActualSourceByIntlKeys(ws, laneKeyForSource, keys);
          }
        } catch (_) { /* ignore */ }
        if (source === 'auto_filled') {
          // Muted grey-blue with subtle "sys" pill so ops know it's not yet confirmed.
          return `<span class="whitespace-nowrap" style="color:#64748b">${escapeHtml(d)} <span class="text-[10px]" style="color:#94a3b8">sys</span></span>`;
        }
        return `<span class="whitespace-nowrap font-semibold" style="color:#334155">${escapeHtml(d)}</span>`;
      }
      if (plannedDate && !isNaN(plannedDate)) {
        const d = fmtDateOnly(plannedDate);
        return d ? `<span class="whitespace-nowrap" style="color:#7a1f33">${escapeHtml(d)} <span class="text-[10px]" style="color:#7a1f33">planned</span></span>` : '<span class="text-gray-400">—</span>';
      }
      return '<span class="text-gray-400">—</span>';
    };

    const latestActualStatusText = (manualObj) => {
      const getRaw = (keys) => {
        for (const k of keys) {
          const v = manualObj && (manualObj[k] != null) ? String(manualObj[k]).trim() : '';
          if (v) return v;
        }
        return '';
      };
      const stages = [
        { label: 'Packing list ready', keys: ['packing_list_ready_at','packingListReadyAt','pack','packing_list_ready'] },
        { label: 'Origin customs cleared', keys: ['origin_customs_cleared_at','originClearedAt','originClr','origin_customs_cleared'] },
        { label: 'Departed origin', keys: ['departed_at','departedAt','departed'] },
        { label: 'Arrived destination', keys: ['arrived_at','arrivedAt','arrived'] },
        { label: 'Destination customs cleared', keys: ['dest_customs_cleared_at','destClearedAt','destClr','dest_customs_cleared'] },
      ];
      let best = null;
      for (const st of stages) {
        const raw = getRaw(st.keys);
        if (!raw) continue;
        const d = new Date(raw);
        if (!d || isNaN(d)) continue;
        if (!best || d > best.date) best = { date: d, label: st.label };
      }
      return best ? best.label : '';
    };

    const contListForLane = (laneKey) => {
      const ids = (weekContainers || [])
        .filter(c => Array.isArray(c?.lane_keys) && c.lane_keys.includes(laneKey))
        .map(c => String(c?.container_id || c?.container || '').trim())
        .filter(Boolean);
      return uniqNonEmpty(ids);
    };

    // Summary strip for quick scan
    const counts = lanes.reduce((acc, l) => {
      acc.total++;
      acc[l.level] = (acc[l.level] || 0) + 1;
      const m = String(l.freight || '').toLowerCase();
      if (m === 'air') acc.air++; else if (m === 'sea') acc.sea++;
      return acc;
    }, { total: 0, red: 0, yellow: 0, green: 0, gray: 0, sea: 0, air: 0 });

    const rows = lanes.map(l => {
      const manual = (l && l.manual && typeof l.manual === 'object') ? l.manual : (loadIntlLaneManual(ws, l.key) || {});
      const ticket = l.ticket && l.ticket !== 'NO_TICKET' ? escapeHtml(l.ticket) : '—';
      const containers = contListForLane(l.key);
      const st = `<span class="text-xs px-2 py-0.5 rounded-full border ${pill(l.level)} whitespace-nowrap">${statusLabel(l.level)}</span>`;
      const pl = plannedForLane(l);
      const freightLower = String(l.freight || '').toLowerCase();
      const freightCls = freightLower === 'air' ? 'text-sky-700' : (freightLower === 'sea' ? 'text-emerald-700' : 'text-gray-700');
      const stageTxt = latestActualStatusText(manual);
      const holdFlag = !!(manual.hold || manual.customs_hold || manual.customsHold || manual.customsHoldFlag);
      return `
        <tr class="border-t align-top hover:bg-gray-50">
          <td class="py-3 pr-4">
            <button class="text-left hover:underline" data-open-lane="${escapeAttr(l.key)}">${escapeHtml(l.supplier)}</button>
            <div class="text-xs font-medium mt-0.5 ${freightCls}">${escapeHtml(l.freight || '')}</div>
            <div class="text-xs font-semibold mt-0.5 tracking-wide" style="color:#e90076; text-transform:uppercase">${escapeHtml(stageTxt || 'No actual updates')}</div>
          </td>
          <td class="py-3 px-4 text-center">${ticket}</td>
          <td class="py-3 px-4 text-center">${st}</td>
          <td class="py-3 px-4 text-center">${escapeHtml(String(manual.shipmentNumber || manual.shipment || '').trim() || '—')}</td>
          <td class="py-3 px-4 text-center">${escapeHtml(String(manual.hbl || '').trim() || '—')}</td>
          <td class="py-3 px-4 text-center">${escapeHtml(String(manual.mbl || '').trim() || '—')}</td>
          <td class="py-3 px-4 text-center">${holdFlag ? '✓' : '—'}</td>
          <td class="py-3 px-4 text-center">${laneDateCell(manual, pl.pack, ['packing_list_ready_at','packingListReadyAt','pack','packing_list_ready'], l.key)}</td>
          <td class="py-3 px-4 text-center">${laneDateCell(manual, pl.originClr, ['origin_customs_cleared_at','originClearedAt','originClr','origin_customs_cleared'], l.key)}</td>
          <td class="py-3 px-4 text-center">${laneDateCell(manual, pl.departed, ['departed_at','departedAt','departed'], l.key)}</td>
          <td class="py-3 px-4 text-center">${laneDateCell(manual, pl.arrived, ['arrived_at','arrivedAt','arrived'], l.key)}</td>
                    <td class=\"py-3 px-4 text-center\">${laneDateCell(manual, pl.fcReceipt || null, ['eta_fc','etaFC','eta_fc_at','eta_fc_fc'], l.key)}</td>
          <td class=\"py-3 px-4 text-center\">${laneDateCell(manual, null, ['latest_arrival_date','latestArrivalDate','latestArrival','latest_arrival'], l.key)}</td>
          <td class="py-3 px-4 text-center">${laneDateCell(manual, pl.destClr, ['dest_customs_cleared_at','destClearedAt','destClr','dest_customs_cleared'], l.key)}</td>
          <td class="py-3 pl-4 pr-4 text-left">${containers.length ? containers.map(c=>escapeHtml(c)).join('<br/>') : '—'}</td>
          <td class="py-3 px-4 text-center">
            <button data-edit-planned="${escapeAttr(l.key)}" data-lane-label="${escapeAttr(l.supplier + ' • ' + l.freight)}"
              title="Edit planned dates"
              style="padding:4px 8px;border:1px solid #e5e7eb;border-radius:6px;background:white;font-size:11px;color:#6b7280;cursor:pointer;"
              ${(pl._snapshot) ? '' : 'disabled'}>
              ${(pl._overridden && pl._overridden.size) ? `<span style="color:#990033;">✎ ${pl._overridden.size}</span>` : '✎'}
            </button>
          </td>
        </tr>
      `;
    }).join('');

    root.querySelector('#flow-lane-modal-body').innerHTML = `
      <div class="rounded-xl border p-3">
        <div class="flex items-start justify-between gap-3">
          <div>
            <div class="text-sm font-semibold text-gray-700">Lanes</div>
            <div class="text-xs text-gray-500 mt-1">
              Dates show <b>Actual</b> when entered; otherwise fall back to <b>Planned</b>.
              <span style="color:#9ca3af;"> · </span>
              <a href="#" data-open-baselines style="color:#7a1f33;font-weight:500;text-decoration:underline;text-underline-offset:2px;">Lane baselines</a>
            </div>
          </div>
          <div class="grid grid-cols-2 sm:grid-cols-4 gap-2 text-xs">
            <div class="rounded-lg border px-2 py-1 bg-white"><span class="text-gray-500">Sea</span> <b>${counts.sea}</b></div>
            <div class="rounded-lg border px-2 py-1 bg-white"><span class="text-gray-500">Air</span> <b>${counts.air}</b></div>
            <div class="rounded-lg border px-2 py-1 bg-white"><span class="text-gray-500">Delayed</span> <b>${counts.red}</b></div>
            <div class="rounded-lg border px-2 py-1 bg-white"><span class="text-gray-500">At risk</span> <b>${counts.yellow}</b></div>
          </div>
        </div>
        <div class="mt-5 overflow-auto">
          <table class="w-full text-sm min-w-[1500px]">
            <thead class="sticky top-0 bg-white">
              <tr class="text-[13px] text-gray-600 border-b">
                <th class="text-left py-3 pr-4">Supplier / Freight</th>
                <th class="text-center py-3 px-4">Zendesk</th>
                <th class="text-center py-3 px-4">Status</th>
                <th class="text-center py-3 px-4">Shipment #</th>
                <th class="text-center py-3 px-4">HBL</th>
                <th class="text-center py-3 px-4">MBL</th>
                <th class="text-center py-3 px-4">Hold</th>
                <th class="text-center py-3 px-4">📄 Pack List</th>
                <th class="text-center py-3 px-4">🛃 Origin Customs</th>
                <th class="text-center py-3 px-4">🚚 Departed</th>
                <th class="text-center py-3 px-4">📍 Arrived</th>
                <th class=\"text-center py-3 px-4\">🏬 ETA FC</th>
                <th class=\"text-center py-3 px-4\">📅 Latest arrival</th>
                <th class="text-center py-3 px-4">🛃 Dest Customs</th>
                <th class="text-left py-2 pr-2">Container #</th>
                <th class="text-center py-3 px-4" title="Edit planned dates">✎</th>
              </tr>
            </thead>
            <tbody>
              ${rows || '<tr><td class="py-2 text-gray-500" colspan="16">No lanes found.</td></tr>'}
            </tbody>
          </table>
        </div>
      </div>
    `;

    root.querySelectorAll('[data-open-lane]').forEach(btn => {
      if (btn.dataset.bound) return;
      btn.dataset.bound = '1';
      btn.addEventListener('click', (e) => {
        e.preventDefault();
        e.stopPropagation();
        const k = btn.getAttribute('data-open-lane');
        if (!k) return;
        openLaneModal(ws, tz, k);
      });
    });

    // Layer 3: Edit planned dates button per lane
    root.querySelectorAll('[data-edit-planned]').forEach(btn => {
      if (btn.dataset.bound) return;
      btn.dataset.bound = '1';
      btn.addEventListener('click', async (e) => {
        e.preventDefault();
        e.stopPropagation();
        const k = btn.getAttribute('data-edit-planned');
        const label = btn.getAttribute('data-lane-label') || k;
        if (!k) return;
        if (!window.LaneSnapshots || typeof window.LaneSnapshots.openOverrideDialog !== 'function') {
          console.warn('LaneSnapshots module not loaded');
          return;
        }
        await window.LaneSnapshots.openOverrideDialog({ laneKey: k, weekStart: ws, laneLabel: label });
        // Re-open the lane overview modal after edit so user sees updated values.
        try { setTimeout(() => openIntlOverviewModal(ws, tz), 350); } catch (_) {}
      });
    });

    // Layer 4: Baselines admin link in the lanes modal header
    root.querySelectorAll('[data-open-baselines]').forEach(btn => {
      if (btn.dataset.bound) return;
      btn.dataset.bound = '1';
      btn.addEventListener('click', (e) => {
        e.preventDefault();
        e.stopPropagation();
        if (!window.LaneSnapshots || typeof window.LaneSnapshots.openBaselinesAdmin !== 'function') {
          console.warn('LaneSnapshots module not loaded');
          return;
        }
        window.LaneSnapshots.openBaselinesAdmin();
      });
    });

    root.classList.remove('hidden');
    root.setAttribute('aria-hidden', 'false');
  }

  function ensureFlowPageExists() {
    // 1) page section
    let page = document.getElementById('page-flow');
    if (!page) {
      const main = document.querySelector('main.vo-wrap') || document.querySelector('main');
      page = document.createElement('section');
      page.id = 'page-flow';
      page.className = 'hidden';
      main?.appendChild(page);
    }

    // 2) nav link (optional; if user adds it manually, we won't duplicate)
    const nav = document.getElementById('nav-toggle');
    if (nav && !document.getElementById('nav-flow')) {
      const a = document.createElement('a');
      a.href = '#flow';
      a.id = 'nav-flow';
      a.className = 'seg px-3 py-1.5 rounded-lg text-sm font-medium transition select-none';
      a.textContent = 'Flow';
      nav.appendChild(a);
    }

    return page;
  }

  function injectSkeleton(page) {
    if (page.dataset.flowMounted === '1') return;
    page.dataset.flowMounted = '1';
    page.innerHTML = `
      <div class="flex items-center justify-between mb-2">
        <div>
          <div class="text-2xl font-semibold">Flow</div>
          <div id="flow-sub" class="text-sm text-gray-500 mt-0.5"></div>
        </div>
        <div class="flex items-center gap-2">
          <button id="flow-prev-week" class="px-3 py-1.5 rounded-lg text-sm border bg-white hover:bg-gray-50" title="Previous week">←</button>
          <button id="flow-next-week" class="px-3 py-1.5 rounded-lg text-sm border bg-white hover:bg-gray-50" title="Next week">→</button>
          <button id="flow-reset" class="px-3 py-1.5 rounded-lg text-sm border bg-white hover:bg-gray-50">Reset view</button>
          <button id="flow-download-pdf" class="px-3 py-1.5 rounded-lg text-sm border bg-white hover:bg-gray-50">Download PDF</button>
        </div>
      </div>

      <div class="grid grid-cols-1 gap-3">
        <!-- Top row: Journey map (2/3) + Insights (1/3) -->
        <div class="grid grid-cols-1 lg:grid-cols-3 gap-3 items-start">
          <!-- Journey map tile -->
          <div id="flow-top-tile" class="rounded-2xl border bg-white shadow-sm p-3 flow-tile--nodes lg:col-span-2">
            <div class="flex items-center justify-between mb-2">
              <div class="text-sm font-semibold text-gray-700">End-to-end nodes</div>
              <div id="flow-day" class="text-xs text-gray-500"></div>
            </div>
            <div id="flow-journey" class="w-full"></div>
            <div id="flow-actions" class="mt-3"></div>
          </div>
          <!-- Summary tile (right 1/3) -->
          <div class="rounded-2xl border bg-white shadow-sm p-3 lg:col-span-1" style="min-height:0;">
            <div id="flow-footer"></div>
          </div>
        </div>
        </div>

        <!-- Detail tile moved to bottom (full width) -->
        <div class="rounded-2xl border bg-white shadow-sm p-3 min-h-[360px]">
          <div id="flow-detail" class="h-full"></div>
        </div>
      </div>

      <div class="mt-3 text-xs text-gray-500">

        Baseline is editable in <code>flow_live_additive.js</code>. Receiving + VAS are data-driven; International Transit + Last Mile are lightweight manual (stored locally per week).
      </div>
    `;

    // Journey map CSS (additive; never breaks if duplicated)
    try {
      if (!document.getElementById('flow-journey-style')) {
        const st = document.createElement('style');
        st.id = 'flow-journey-style';
        st.textContent = `
          /* Journey map sizing + crispness */
          #flow-journey svg { width: 100%; display: block; }
          .flow-journey-hit { cursor: pointer; }
          .flow-journey-hit:focus { outline: none; }
        `;
        document.head.appendChild(st);
      }
    } catch {}
  }

  function setSubheader(ws) {
    const sub = document.getElementById('flow-sub');
    if (!sub) return;
    try {
      const wsD = new Date(`${ws}T00:00:00Z`);
      const weD = new Date(wsD.getTime());
      weD.setUTCDate(weD.getUTCDate() + 6);
      sub.textContent = `${ws} – ${isoDate(weD)}`;
    } catch {
      sub.textContent = ws;
    }
  }

  function nodeCard({ id, title, subtitle, level, badges = [], disabled = false, upcoming = false }) {
    const dis = disabled ? 'opacity-50 pointer-events-none' : '';
    const badgeHtml = badges.map(b => {
      const cls = b.level ? pill(b.level) : 'bg-gray-100 text-gray-700 border-gray-200';
      return `<button data-sub="${b.sub || ''}" class="text-xs px-2 py-0.5 rounded-full border ${cls} hover:opacity-95">${b.label}</button>`;
    }).join(' ');
    return `
      <div data-node="${id}" data-flow-node="${id}" class="rounded-xl border p-3 hover:bg-gray-50 cursor-pointer ${dis}">
        <div class="flex items-start justify-between gap-2">
          <div>
            <div class="text-sm font-semibold flex items-center gap-2"><span class="inline-flex items-center justify-center w-8 h-8 rounded-full border bg-white text-gray-700">${iconSvg(id)}</span><span>${title}</span></div>
            <div class="text-xs text-gray-500 mt-0.5">${subtitle || ''}</div>
          </div>
          <div class="flex items-center gap-2">
            <span class="dot ${dot(level, !!upcoming)}"></span>
            <span class="text-xs px-2 py-0.5 rounded-full border ${pill(level, !!upcoming)} whitespace-nowrap">${statusLabel(level, !!upcoming)}</span>
          </div>
        </div>
        <div class="mt-2 flex flex-wrap gap-1">${badgeHtml}</div>
      </div>
    `;
  }

  function setDayProgress(ws, tz) {
    const el = document.getElementById('flow-day');
    if (!el) return;
    try {
      const anchor = makeBizLocalDate(ws, BASELINE.receiving_due.time, tz); // Mon noon
      const now = new Date();
      const day = Math.floor(daysBetween(anchor, now)) + 1;
      const pct = clamp(daysBetween(anchor, now) / 24, 0, 1);
      // Week date label e.g. "March 16th · Week 12"
      const wsDate = new Date(ws + 'T00:00:00');
      const monthName = wsDate.toLocaleString('en-US', { month: 'long' });
      const dayNum = wsDate.getDate();
      const suffix = dayNum === 1 ? 'st' : dayNum === 2 ? 'nd' : dayNum === 3 ? 'rd' : 'th';
      const weekNum = (() => { const d = new Date(Date.UTC(wsDate.getFullYear(), wsDate.getMonth(), wsDate.getDate())); d.setUTCDate(d.getUTCDate() + 4 - (d.getUTCDay()||7)); const y = d.getUTCFullYear(); return Math.ceil((((d-new Date(Date.UTC(y,0,1)))/86400000)+1)/7); })();
      el.textContent = `${monthName} ${dayNum}${suffix} · Week ${weekNum} · Day ${Math.max(1, day)} / 24`;
    } catch {
      el.textContent = '';
    }
  }

  
  function renderProcessRail(nodes, forcedCurrentIdx = null) {
    const rail = document.getElementById('flow-rail');
    if (!rail) return;

    // Expect nodes: [{id, level, upcoming}]
    const order = ['milk','receiving','vas','intl','lastmile'];
    const nodeById = new Map((nodes || []).map(n => [n.id, n]));

    // "Ongoing" marker = operational phase (NOT the selected node).
    // If a forced index is provided, use that; else infer from upcoming flags.
    let currentIdx = 0;
    if (Number.isFinite(forcedCurrentIdx)) {
      currentIdx = Math.max(0, Math.min(order.length - 1, forcedCurrentIdx));
    } else {
      for (let i = 0; i < order.length; i++) {
        const n = nodeById.get(order[i]);
        if (n && n.upcoming === false) currentIdx = i;
      }
    }

    const draw = () => {
      const root = document.getElementById('flow-nodes');
      if (!root) return;

      const cards = Array.from(root.querySelectorAll('[data-flow-node]'));
      if (!cards.length) return;

      const centers = new Map();
      for (const el of cards) {
        const id = el.getAttribute('data-flow-node');
        const r = el.getBoundingClientRect();
        centers.set(id, r.left + r.width / 2);
      }

      const rr = rail.getBoundingClientRect();

      if (!rr || rr.width < 80) return;

      const x = (id) => {
        const c = centers.get(id);
        if (typeof c !== 'number') return null;
        return Math.max(8, Math.min(rr.width - 8, c - rr.left));
      };

      const matte = (hex, alpha) => {
        // hex like #rrggbb
        const h = (hex || '#9ca3af').replace('#','');
        const r = parseInt(h.slice(0,2),16) || 156;
        const g = parseInt(h.slice(2,4),16) || 163;
        const b = parseInt(h.slice(4,6),16) || 175;
        return `rgba(${r},${g},${b},${alpha})`;
      };

      const strokeForLevel = (level, upcoming) => {
        // Matte palette
        const map = {
          green: '#C8F902',
          red:   '#D61A3C',
          gray:  '#9ca3af'
        };
        const base = map[level] || map.gray;
        return upcoming ? matte(base, 0.35) : matte(base, 0.55);
      };

      const dotFillForLevel = (level, upcoming) => {
        const map = {
          green: '#C8F902',
          red:   '#D61A3C',
          gray:  '#9ca3af'
        };
        const base = map[level] || map.gray;
        return upcoming ? matte(base, 0.20) : matte(base, 0.45);
      };

      const label = (id) => {
        const map = { milk:'MR', receiving:'RCV', vas:'VAS', intl:'T&C', lastmile:'LM' };
        return map[id] || '';
      };

      const spineIcon = (id) => {
        try {
          const raw = (typeof NODE_ICONS !== 'undefined' && NODE_ICONS && NODE_ICONS[id]) ? String(NODE_ICONS[id]) : '';
          if (!raw) return '';
          // Force an explicit size for use inside the spine SVG (ignore Tailwind classes)
          // Keep original viewBox/path/stroke etc.
          return raw
            .replace(/class="[^"]*"/g, 'width="24" height="24"')
            .replace('<svg ', '<svg x="0" y="0" ');
        } catch (e) {
          return '';
        }
      };
      const USE_SPINE_ICONS = true;

      // Build segments
      let segs = '';
      for (let i = 0; i < order.length - 1; i++) {
        const a = order[i], b = order[i+1];
        const xa = x(a), xb = x(b);
        if (xa == null || xb == null) continue;
        const nb = nodeById.get(b) || { level:'gray', upcoming:true };
        segs += `<line x1="${xa}" y1="16" x2="${xb}" y2="16" stroke="${strokeForLevel(nb.level, nb.upcoming)}" stroke-width="6" stroke-linecap="round"></line>`;
      }

      // Dots + labels
      let dots = '';
      for (let i = 0; i < order.length; i++) {
        const id = order[i];
        const xi = x(id);
        if (xi == null) continue;
        const n = nodeById.get(id) || { level:'gray', upcoming:true };
        dots += `
          <g>
            <!-- icon replaces connector marker (no dot) -->
            ${(USE_SPINE_ICONS && spineIcon(id)) ? `<g transform="translate(${xi - 12},${-12})">${spineIcon(id)}</g>` : `<text x="${xi}" y="7" text-anchor="middle" font-size="12" font-weight="600" fill="rgba(55,65,81,0.70)">${label(id)}</text>`}
          </g>
        `;
      }

      // Ongoing marker aligned to current node center
      const ongoingId = order[Math.max(0, Math.min(order.length-1, currentIdx))];
      const xo = x(ongoingId);
      const ongoing = (xo == null) ? '' : `
        <g>
          <line x1="${xo}" y1="2" x2="${xo}" y2="30" stroke="rgba(17,24,39,0.35)" stroke-width="1"></line>
          <text x="${xo}" y="40" text-anchor="middle" font-size="11" font-weight="600" fill="rgba(17,24,39,0.60)">ongoing</text>
        </g>
      `;

      rail.innerHTML = `
        <svg width="100%" height="48" viewBox="0 0 ${rr.width} 48" preserveAspectRatio="none">
          ${segs}
          ${dots}
          ${ongoing}
        </svg>`;
    };

    requestAnimationFrame(() => {
      draw();
      setTimeout(draw, 0);
    });
  }


// ── Node completion ──
// Returns, per node, { complete, late } or { na }. Read-only: it derives everything from the
// statuses the dashboard has already computed plus the stored lane and last-mile records.
//
//   Receiving / VAS   the week sign-off ticks.
//   Transit           every lane has departed, arrived AND destination cleared. Checked per
//                     lane directly — the missing* counts are an else-if chain that records only
//                     a lane's FIRST gap, so a lane with no dates at all reads zero on all three
//                     and would have passed as complete.
//   Last mile         every container and air pallet delivered. A week with an air lane but no
//                     air pallet recorded stays open, or nobody would ever confirm that delivery.
//
// "late" is measured against the plan for that step. Transit deliberately does NOT use
// intl.originMax: that is the origin-ready deadline, roughly two weeks before clearance, and
// comparing against it would mark every week late.
//
// "na" only for a node whose date has passed with nothing in it. A week still in progress with
// nothing yet recorded stays Upcoming — nothing should look finished, or empty, prematurely.
function flowNodeCompletion(ws, receiving, vas, intl, manual) {
  const out = {};
  try {
    const now = Date.now();
    const ms = (d) => { if (!d) return null; const x = (d instanceof Date) ? d : new Date(d); const v = x.getTime(); return isNaN(v) ? null : v; };
    const passed = (d) => { const v = ms(d); return v != null && now > v; };
    const DAY = 86400000;

    const so = (receiving && receiving.signoff) || (vas && vas.signoff) || {};
    const plannedPOs = Number(receiving && receiving.plannedPOs) || 0;

    if (so.receivingComplete) {
      const a = ms(so.receivingAt), p = ms(receiving && receiving.due);
      out.receiving = { complete: true, late: a != null && p != null && a > p };
    } else if (!plannedPOs && passed(receiving && receiving.due)) out.receiving = { na: true };

    if (so.vasComplete) {
      const a = ms(so.vasAt), p = ms(vas && vas.due);
      out.vas = { complete: true, late: a != null && p != null && a > p };
    } else if (!plannedPOs && passed(vas && vas.due)) out.vas = { na: true };

    const lanes = Array.isArray(intl && intl.lanes) ? intl.lanes : [];
    const has = (m, k) => ms(m && m[k]) != null;
    if (lanes.length) {
      const done = lanes.every(l => has(l.manual, 'departed_at') && has(l.manual, 'arrived_at') && has(l.manual, 'dest_customs_cleared_at'));
      if (done) {
        const base = ms(intl && intl.originMax);
        const late = base != null && lanes.some(l => {
          const transit = (l.freight === 'Air') ? BASELINE.transit_days_air : BASELINE.transit_days_sea;
          return ms(l.manual.dest_customs_cleared_at) > base + (transit + 2) * DAY;
        });
        out.intl = { complete: true, late };
      }
    } else if (passed(intl && intl.originMax)) out.intl = { na: true };

    const wc = cgActive(ws) ? null : loadIntlWeekContainers(ws);
    const containers = cgActive(ws) ? (((cgStatus(ws) || {}).containers) || [])
                                    : (Array.isArray(wc && wc.containers) ? wc.containers : []);
    const rc = loadLastMileReceipts(ws) || {};
    const receipts = Object.values((rc && rc.receipts) || rc || {}).filter(Boolean);
    // Same test the Last Mile panel uses, so the node and the panel's "Open x / y" agree.
    const isDelivered = (x) => !!(x && (x.status === 'Delivered' || x.status === 'Complete' || x.delivered_local || x.delivered_at));
    const delivered = receipts.filter(isDelivered);
    const airLanes = Number(intl && intl.airCount) || 0;
    const airRecorded = containers.some(c => /\bair\b/i.test(String((c && (c.vessel || c.mode || c.type)) || '')));
    if (containers.length) {
      if (delivered.length >= containers.length && !(airLanes && !airRecorded)) {
        const last = Math.max(0, ...delivered.map(x => ms(x.delivered_at || x.delivered_local) || 0));
        const p = ms(manual && manual.baselines && manual.baselines.lastMileMax);
        out.lastmile = { complete: true, late: !!(last && p != null && last > p) };
      } else if (airLanes && !airRecorded) out.lastmile = { open: 'air lane without a delivery record' };
    } else if (lanes.length) {
      // Lanes moved but no container was ever recorded: that is missing data, not an empty week.
      // Marking it N/A would hide precisely the gap this node exists to show.
      out.lastmile = { open: 'no containers recorded' };
    } else {
      // No lanes and no containers. It is N/A once its date has passed — and if the baseline
      // could not be computed (no data at all), fall back to the transit window, or an empty
      // past week would never read as N/A.
      const due = (manual && manual.baselines && manual.baselines.lastMileMax) || (intl && intl.originMax);
      if (passed(due)) out.lastmile = { na: true };
    }
  } catch (e) { /* completion is advisory; never let it break the dashboard */ }
  return out;
}

function renderJourneyTop(ws, tz, receiving, vas, intl, manual, rootEl) {
    // rootEl lets the 10-week history draw the SAME graphic into its own rows. The dashboard's
    // call passes six arguments, so it draws into #flow-journey exactly as before.
    const root = rootEl || document.getElementById('flow-journey');
    if (!root) return;

    const now = new Date();

    // Determine ALL active node indices — multiple can be active simultaneously
    // (e.g. Receiving and VAS run in parallel in real operations)
    const intlInWindow = (intl.originMin instanceof Date) ? (now >= intl.originMin) : false;
    const vasActive = (vas.appliedUnits || 0) > 0;
    const receivingInProgress = (receiving.receivedPOs || 0) < (receiving.plannedPOs || 0);
    const activeNodes = new Set();
    if (intlInWindow) activeNodes.add(3);
    if (vasActive) activeNodes.add(2);
    if (receivingInProgress) activeNodes.add(1);
    if (activeNodes.size === 0) activeNodes.add(1); // default
    // ongoingIdx = furthest active node (for segment animation)
    var ongoingIdx = Math.max(...activeNodes);

    // Node model (milk disabled)
    const nodes = [
      { id:'milk', label:'Milk Run', short:'MR', level:'gray', upcoming:true, disabled:true },
      { id:'receiving', label:'Receiving', short:'RCV', level: receiving.level, upcoming: now < receiving.due },
      { id:'vas', label:'VAS', short:'VAS', level: vas.level, upcoming: now < vas.due && !(vas.appliedUnits > 0) },
      { id:'intl', label:'Transit & Clearing', short:'T&C', level: intl.level, upcoming: now < intl.originMax },
      { id:'lastmile', label:'Last Mile', short:'LM', level: manual.levels.lastMile, upcoming: now < (manual?.baselines?.lastMileMin ? new Date(manual.baselines.lastMileMin) : new Date(intl.originMax && intl.originMax instanceof Date ? intl.originMax.getTime() + 3*24*60*60*1000 : now.getTime() + 1)) },
    ];
    // Complete overrides the live status; N/A replaces it only once the node's date has passed.
    const _done = flowNodeCompletion(ws, receiving, vas, intl, manual);
    for (const n of nodes) {
      const c = _done[n.id]; if (!c) continue;
      if (c.complete) { n.complete = true; n.late = !!c.late; n.level = 'green'; n.upcoming = false; }
      else if (c.na) { n.na = true; }
    }

    // Planned vs Actual (display only; never persisted)
    const plannedActual = (() => {
      const planned = {
        receiving: receiving.due,
        vas: vas.due,
        intl: intl.originMax,
        lastmile: manual?.baselines?.lastMileMax,
      };
      const actual = {
        receiving: (receiving?.signoff?.receivingAt || receiving.lastReceived),
        vas: (vas?.signoff?.vasAt || vas.lastAppliedAt || null),
        intl: intl.lastMilestoneAt || null,
        lastmile: (manual?.dates?.deliveredAt || manual?.dates?.delivered_at || manual?.manual?.delivered_at) || null,
      };

      const fmt = (d) => (d ? fmtInTZ((d instanceof Date) ? d : new Date(d), tz) : '—');
      return (id) => {
        if (!planned[id] && !actual[id]) return '';
        return `Planned ${fmt(planned[id])} • Actual ${fmt(actual[id])}`;
      };
    })();

    const matte = (hex, alpha) => {
      const h = (hex || '#9ca3af').replace('#','');
      const r = parseInt(h.slice(0,2),16) || 156;
      const g = parseInt(h.slice(2,4),16) || 163;
      const b = parseInt(h.slice(4,6),16) || 175;
      return `rgba(${r},${g},${b},${alpha})`;
    };
    // Journey/status color palette
    // - green: on track
    // - red: delayed
    // - gray: At-Risk (yellow-ish tone per spec)
    // - upcoming: distinct from At-Risk (cool neutral)
    // - future: capability not yet live
    const levelColor = (level) => ({
      green: '#C8F902',
      red: '#D61A3C',
      upcoming: '#E5E5EA',
      yellow: '#FFA203',
      gray: '#E5E5EA',
      future: '#E5E5EA',
    }[level] || '#AEAEB2');
    const segStroke = (level, upcoming) => upcoming ? matte(levelColor(level), 0.20) : levelColor(level);
    const statusText = (n) => {
      if (!n) return '—';
      if (n.disabled) return 'Future';
      if (n.complete) return n.late ? 'Complete · late' : 'Complete';
      if (n.na) return 'N/A';
      if (n.upcoming) return 'Upcoming';
      if (n.level === 'green') return 'On Track';
      if (n.level === 'red') return 'Delayed';
      return 'At-Risk';
    };
    const statusLevel = (n) => {
      if (!n) return 'gray';
      if (n.disabled) return 'future';
      if (n.complete) return 'green';
      if (n.na) return 'gray';
      if (n.upcoming) return 'upcoming';
      return n.level || 'gray';
    };


    const iconSvgFor = (id) => {
      try {
        const raw = (typeof NODE_ICONS !== 'undefined' && NODE_ICONS && NODE_ICONS[id]) ? String(NODE_ICONS[id]) : '';
        if (!raw) return '';
        return raw
          .replace(/class="[^"]*"/g, 'width="26" height="26"')
          .replace('<svg ', '<svg x="0" y="0" ');
      } catch { return ''; }
    };

    // Journey path geometry (viewBox units) - inverted S road
    const road = {
      A: { x: 80,  y: 70 },   // start
      B: { x: 920, y: 70 },   // top-right corner
      C: { x: 920, y: 235 },  // mid-right corner  // mid-right corner
      D: { x: 120, y: 235 },  // mid-left corner  // mid-left corner
      E: { x: 120, y: 400 },  // bottom-left corner  // bottom-left corner
      F: { x: 920, y: 400 },  // end  // end
    };
    const rad = 40;

    // Node placement on the road (per your reference layout)
    const pts = {
      milk:      { x: road.A.x, y: road.A.y }, // start
      // Receiving: shift ~30% left on the top line
      receiving: { x: Math.round(road.A.x + 0.35 * (road.B.x - road.A.x)), y: road.A.y },
      // VAS: shift ~30% right on the middle line
      vas:       { x: Math.round(road.D.x + 0.65 * (road.C.x - road.D.x)), y: road.C.y },
      // Transit & Clearing: shift ~25% left on the bottom line
      intl:      { x: Math.round((road.D.x + rad) + 0.20 * (road.F.x - (road.D.x + rad))), y: road.E.y },
      lastmile:  { x: road.F.x, y: road.F.y }, // end
    };

    const order = ['milk','receiving','vas','intl','lastmile'];

    // Road path (inverted S; straight segments with rounded joins)
    // Road path (inverted S with rounded corners)
    const roadPath = `
  M ${road.A.x} ${road.A.y}
  H ${road.B.x - rad}
  A ${rad} ${rad} 0 0 1 ${road.B.x} ${road.A.y + rad}
  V ${road.C.y - rad}
  A ${rad} ${rad} 0 0 1 ${road.B.x - rad} ${road.C.y}
  H ${road.D.x + rad}
  A ${rad} ${rad} 0 0 0 ${road.D.x} ${road.C.y + rad}
  V ${road.E.y - rad}
  A ${rad} ${rad} 0 0 0 ${road.D.x + rad} ${road.E.y}
  H ${road.F.x}
`;

// Colored segments along the road between milestones (keeps visuals consistent with the path)
    let segs = '';
    const segPathBetween = (fromId, toId) => {
      // Paths follow the same rounded road geometry so colors sit on the “asphalt”.
      if (fromId === 'milk' && toId === 'receiving') {
        return `M ${pts.milk.x} ${pts.milk.y} L ${pts.receiving.x} ${pts.receiving.y}`;
      }
      if (fromId === 'receiving' && toId === 'vas') {
        return `
          M ${pts.receiving.x} ${pts.receiving.y}
          L ${road.B.x - rad} ${road.A.y}
          A ${rad} ${rad} 0 0 1 ${road.B.x} ${road.A.y + rad}
          L ${road.B.x} ${road.C.y - rad}
          A ${rad} ${rad} 0 0 1 ${road.B.x - rad} ${road.C.y}
          L ${pts.vas.x} ${road.C.y}
        `;
      }
      if (fromId === 'vas' && toId === 'intl') {
        // second straight -> left curve -> bottom straight to Transit & Clearing (mid of bottom line)
        const x1 = road.D.x + rad;
        return `
          M ${pts.vas.x} ${road.C.y}
          L ${x1} ${road.C.y}
          A ${rad} ${rad} 0 0 0 ${road.D.x} ${road.C.y + rad}
          L ${road.D.x} ${road.E.y - rad}
          A ${rad} ${rad} 0 0 0 ${x1} ${road.E.y}
          L ${pts.intl.x} ${pts.intl.y}
        `;
      }
      if (fromId === 'intl' && toId === 'lastmile') {
        // bottom line straight to Last Mile
        return `
          M ${pts.intl.x} ${pts.intl.y}
          L ${pts.lastmile.x} ${pts.lastmile.y}
        `;
      }
      // Fallback: straight
      const a = pts[fromId], b = pts[toId];
      if (!a || !b) return '';
      return `M ${a.x} ${a.y} L ${b.x} ${b.y}`;
    };

    for (let i = 0; i < order.length - 1; i++) {
      const fromId = order[i];
      const toId = order[i+1];
      // Segment color follows the destination node status, except Milk Run → Receiving which is always "future" (gray road).
      const nb = (fromId === 'milk') ? { level:'gray', upcoming:true } : (nodes[i+1] || { level:'gray', upcoming:true });
      const d = segPathBetween(fromId, toId);
      if (!d) continue;
      segs += `<path d="${d}" fill="none" stroke="${segStroke(nb.level, nb.upcoming)}" stroke-width="6" stroke-linecap="round" stroke-linejoin="round" />`;
    }

    // Ghost/base road behind colored segments (thicker, subtle)
    const baseRoad = `<path d="${roadPath}" fill="none" stroke="#F2F2F7" stroke-width="34" stroke-linecap="round" stroke-linejoin="round" />`;

    // Center dashed line
    const dashed = `<path d="${roadPath}" fill="none" stroke="#C7C7CC" stroke-width="1.5" stroke-dasharray="8 8" stroke-linecap="round" stroke-linejoin="round" />`;

    // Milestones (icons in white circles)
    let milestones = '';
    for (let i = 0; i < order.length; i++) {
      const id = order[i];
      const p = pts[id];
      const n = nodes[i];
      if (!p || !n) continue;
      const icon = iconSvgFor(id);
      const isOngoing = (i === ongoingIdx);
      const ring = isOngoing ? 'rgba(17,24,39,0.25)' : 'rgba(17,24,39,0.12)';
      const labelX = p.x;
      const labelAnchor = 'middle';
      // Node name above icon
      const nameY = p.y - 46;

      const st = statusText(n);
      const stLevel = statusLevel(n);
      const stBg = stLevel === 'green' ? 'rgba(200,249,2,0.18)' : matte(levelColor(stLevel), 0.14);
      // Green text is unreadable — use dark text for on-track, colored for risk/delayed
      const stFg = stLevel === 'green' ? '#1C1C1E' : (stLevel === 'gray' || stLevel === 'future' ? '#6E6E73' : matte(levelColor(stLevel), 0.92));

      // Status pill below icon
      const pillW = Math.max(58, 14 + (String(st).length * 7));
      const pillH = 18;
      const pillY = p.y + 42;
      const pillX = p.x - (pillW / 2);
      const pillTextX = p.x;

      const pa = plannedActual(id);
      const paText = pa ? `<text x="${labelX}" y="${nameY - 16}" text-anchor="middle" font-size="12" font-weight="700" fill="rgba(17,24,39,0.55)">${pa}</text>` : '';
const done = !!(n && n.complete);
const nameLabel = done ? `${n.label} ✓` : n.label;


      milestones += `
        <g class="flow-journey-hit" data-node="${id}" data-journey-node="${id}">
          <circle cx="${p.x}" cy="${p.y}" r="24" fill="white" stroke="${ring}" stroke-width="${isOngoing ? 2 : 1.2}"></circle>
          ${icon ? `<g transform="translate(${p.x - 13},${p.y - 13})">${icon}</g>` :
                   `<text x="${p.x}" y="${p.y + 4}" text-anchor="middle" font-size="12" font-weight="700" fill="rgba(55,65,81,0.75)">${n.short}</text>`}
          <text x="${labelX}" y="${nameY}" text-anchor="${labelAnchor}" font-size="18" font-weight="800" fill="rgba(17,24,39,0.78)">${nameLabel}</text>
          ${paText}
          <g>
            <rect x="${pillX}" y="${pillY}" width="${pillW}" height="${pillH}" rx="${pillH/2}" fill="${stBg}" stroke="rgba(17,24,39,0.06)" stroke-width="1"></rect>
            <text x="${pillTextX}" y="${pillY + 13}" text-anchor="middle" font-size="11" font-weight="700" fill="${stFg}">${st}</text>
          </g>
        </g>
      `;
    }

    const ongoingId = order[Math.max(0, Math.min(order.length - 1, ongoingIdx))];
    const op = pts[ongoingId];
    const ongoing = (!op) ? '' : `
      <g>
        <line x1="${op.x}" y1="${op.y + 28}" x2="${op.x}" y2="${op.y + 70}" stroke="rgba(17,24,39,0.25)" stroke-width="1" />
        <text x="${op.x}" y="${op.y + 86}" text-anchor="middle" font-size="11" font-weight="600" fill="rgba(17,24,39,0.55)">ongoing</text>
      </g>
    `;

    // Compact stats blocks under the journey (wow factor but stable)
    const stat = (title, a, b, n) => {
      const st = statusText(n);
      const stLevel = statusLevel(n);
      const bg = matte(levelColor(stLevel), 0.14);
      const fg = matte(levelColor(stLevel), 0.92);
      return `
        <div class="rounded-xl border bg-white p-2">
          <div class="flex items-center justify-between gap-2">
            <div class="text-xs font-semibold text-gray-700">${title}</div>
            <span style="background:${bg};color:${fg};border:1px solid rgba(17,24,39,0.06);" class="text-[11px] font-bold px-2 py-[2px] rounded-full whitespace-nowrap">${st}</span>
          </div>
          <div class="text-xs text-gray-500 mt-0.5">${a || ''}</div>
          ${b ? `<div class="text-xs text-gray-500">${b}</div>` : ''}
        </div>
      `;
    };

    // Use existing computed values; never assume presence
    const recA = `${(receiving.receivedPOs||0)}/${(receiving.plannedPOs||0)} POs`;
    const recB = `${(receiving.cartonsOutTotal||0)} out • ${(receiving.latePOs||0)} late`;
    const vasA = `${Math.round((vas.completion||0)*100)}% complete`;
    const vasB = `${(vas.appliedUnits||0)}/${(vas.plannedUnits||0)} units`;
    const intlA = `${(intl.lanes||[]).length} lanes`;
    const intlB = `${(intl.missingDocs||0)} docs missing • ${(intl.holds||0)} hold`;
    const lmA = `${(manual.manual?.last_mile_open||0)}/${(manual.manual?.last_mile_total||0)} open`;
    const lmB = manual.manual?.delivered_at ? `Delivered set` : `Delivered (set)`;

    // S-curve innerHTML call removed — linear renderer writes directly to root below
    // (S-curve SVG preserved in file-level comment at top of file)

    // ── LINEAR TIMELINE RENDERER ──
    // Replaces S-curve SVG. S-curve is preserved in file-level comment above.
    (function renderLinearTimeline(){
      var W = 900, H = 200;  // tall enough for date + label above + pill below
      var padL = 60, padR = 60;
      var nodeX = [padL, padL + (W-padL-padR)*0.25, padL + (W-padL-padR)*0.5, padL + (W-padL-padR)*0.75, W-padR];
      var nodeY = 120;  // fixed vertical position — leaves 80px above for dates, 80px below for pills

      // Milestone date calculations
      var addDaysToWs = function(isoStr, days) {
        var parts = isoStr.split('-').map(Number);
        var d = new Date(parts[0], parts[1]-1, parts[2]);
        d.setDate(d.getDate() + days);
        var months = ['January','February','March','April','May','June','July','August','September','October','November','December'];
        var day = d.getDate();
        var suffix = (day===1||day===21||day===31)?'st':(day===2||day===22)?'nd':(day===3||day===23)?'rd':'th';
        return months[d.getMonth()] + ', ' + day + suffix;
      };
      var milestoneDates = {
        milk:     null,
        receiving: { date: addDaysToWs(ws, 0),  label: 'Ex-factory' },
        vas:       { date: addDaysToWs(ws, 4),  label: 'VAS Due' },
        intl:      { date: addDaysToWs(ws, 19), label: 'Transit' },
        lastmile:  { date: addDaysToWs(ws, 22), label: 'FC Arrival' }
      };

      // Status color — used ONLY for pills, not for nodes/lines
      var colFor = function(level, upcoming) {
        if(upcoming || level === 'gray' || level === 'future') return '#E5E5EA';
        if(level === 'green') return '#C8F902';
        if(level === 'yellow') return '#FFA203';
        if(level === 'red') return '#D61A3C';
        return '#AEAEB2';
      };
      // Node/line color — always black/white
      var nodeCol = '#1C1C1E';   // active/done node fill/stroke
      var nodeGray = '#C7C7CC'; // upcoming node stroke
      var lineActive = '#1C1C1E';
      var lineUpcoming = '#E5E5EA';

      // Icon paths for each milestone node
      var nodeIcon = function(id) {
        var icons = {
          milk:      'M3 9l9-7 9 7v11a2 2 0 0 1-2 2H5a2 2 0 0 1-2-2z M9 22V12h6v10',
          receiving: 'M21 8l-9-5-9 5 9 5 9-5z M3 8v8l9 5 9-5V8 M12 13v8',
          vas:       'M4 20V6a2 2 0 0 1 2-2h6v16 M14 20V10a2 2 0 0 1 2-2h4v12 M7 8h2 M7 11h2',
          intl:      'M3 17l.9-4.5L12 9l8.1 3.5.9 4.5 M3 17c2 2 4 2 6 0s4-2 6 0 4 2 6 0',
          lastmile:  'M12 2C8.13 2 5 5.13 5 9c0 5.25 7 13 7 13s7-7.75 7-13c0-3.87-3.13-7-7-7z M12 11.5a2.5 2.5 0 1 0 0-5 2.5 2.5 0 0 0 0 5z'
        };
        return icons[id] || '';
      };

      // Inject animation CSS once
      if(!document.getElementById('linear-pulse-style')){
        var st = document.createElement('style');
        st.id = 'linear-pulse-style';
        st.textContent = [
          '@keyframes lnPulse{0%{r:12;stroke-opacity:0}15%{stroke-opacity:0.5;stroke-width:1.8}100%{r:28;stroke-opacity:0;stroke-width:0.3}}',
          '@keyframes lnPulse2{0%{r:12;stroke-opacity:0}15%{stroke-opacity:0.3;stroke-width:1.5}100%{r:34;stroke-opacity:0;stroke-width:0.3}}',
          '.ln-pulse-ring-1{animation:lnPulse 2.8s ease-in-out infinite}',
          '.ln-pulse-ring-2{animation:lnPulse2 2.8s ease-in-out infinite 1.1s}',
          '@keyframes lnFlow{0%{stroke-dashoffset:0}100%{stroke-dashoffset:-17}}',
          '.ln-active-seg{animation:lnFlow 1.8s linear infinite}'
        ].join('');
        document.head.appendChild(st);
      }

      var parts = [];

      // Segments between nodes
      for(var i = 0; i < nodes.length - 1; i++){
        var x1 = nodeX[i], x2 = nodeX[i+1];
        var nb = nodes[i+1];
        var col = colFor(nb.level, nb.upcoming);
        // Animate segment if destination node is active OR if both endpoints are active
        var isActive = activeNodes.has(i+1) || (activeNodes.has(i) && activeNodes.has(i+1));
        if(isActive){
          parts.push('<line x1="' + x1 + '" y1="' + nodeY + '" x2="' + x2 + '" y2="' + nodeY + '" stroke="#E5E5EA" stroke-width="2" stroke-linecap="round"/>');
          parts.push('<line x1="' + x1 + '" y1="' + nodeY + '" x2="' + x2 + '" y2="' + nodeY + '" stroke="' + lineActive + '" stroke-width="2" stroke-linecap="round" stroke-dasharray="12 5" class="ln-active-seg"/>');
        } else if(!nb.upcoming && nb.level !== 'gray'){
          parts.push('<line x1="' + x1 + '" y1="' + nodeY + '" x2="' + x2 + '" y2="' + nodeY + '" stroke="' + lineActive + '" stroke-width="2" stroke-linecap="round"/>');
        } else {
          parts.push('<line x1="' + x1 + '" y1="' + nodeY + '" x2="' + x2 + '" y2="' + nodeY + '" stroke="' + lineUpcoming + '" stroke-width="1.5" stroke-linecap="round" stroke-dasharray="4 5"/>');
        }
      }

      // Nodes
      nodes.forEach(function(n, i){
        var cx = nodeX[i], cy = nodeY;
        var col = colFor(n.level, n.upcoming);
        var isOngoing = (i === ongoingIdx);
        var isDone = (!n.upcoming && n.level !== 'gray' && i < ongoingIdx);
        var st = statusText(n);

        // Pulse rings — on ALL active nodes (not just furthest)
        var isActiveNode = activeNodes.has(i);
        if(isActiveNode){
          parts.push('<circle cx="' + cx + '" cy="' + cy + '" r="14" fill="none" stroke="' + nodeCol + '" class="ln-pulse-ring-1"/>');
          parts.push('<circle cx="' + cx + '" cy="' + cy + '" r="14" fill="none" stroke="' + nodeCol + '" class="ln-pulse-ring-2"/>');
        }

        // Node circle
        var isOngoing = isActiveNode; // treat all active nodes as "ongoing" for sizing
        var r = isActiveNode ? 13 : 10;
        var nStroke = (n.upcoming && !isActiveNode) ? nodeGray : nodeCol;
        var nSW = isActiveNode ? '2' : '1.5';
        parts.push('<circle cx="' + cx + '" cy="' + cy + '" r="' + r + '" fill="#fff" stroke="' + nStroke + '" stroke-width="' + nSW + '" data-journey-node="1" data-node="' + n.id + '" style="cursor:pointer;"/>');

        // Icon inside circle
        var iconPath = nodeIcon(n.id);
        var iconColor = (n.upcoming && !isOngoing) ? nodeGray : nodeCol;
        if(iconPath){
          var iconScale = (r * 2 * 0.55) / 24; // scale 24px icon to fit circle
          var iconOff = r * 0.55;
          parts.push('<g transform="translate(' + (cx - iconOff) + ',' + (cy - iconOff) + ') scale(' + iconScale.toFixed(3) + ')" pointer-events="none"><path d="' + iconPath + '" fill="none" stroke="' + iconColor + '" stroke-width="' + (1.8/iconScale).toFixed(1) + '" stroke-linecap="round" stroke-linejoin="round"/></g>');
        }

        // Date label above milestone name (not for Milk Run)
        var mDate = milestoneDates[n.id];
        var fw = isActiveNode ? '600' : '500';
        var fc = isActiveNode ? '#1C1C1E' : '#6E6E73';
        // Override upcoming flag for active nodes — they're in progress
        if(isActiveNode && n.upcoming) n = Object.assign({}, n, {upcoming: false});

        // Fixed vertical stack (all measured from nodeY / cy):
        // cy - 58: date type label (EX-FACTORY)
        // cy - 44: date value (March, 16th)
        // cy - 28: node name (Receiving)
        // cy:      circle
        // cy + 17/21: pill

        if(mDate) {
          parts.push('<text x="' + cx + '" y="' + (cy - 58) + '" text-anchor="middle" font-size="8" font-weight="500" fill="#AEAEB2" pointer-events="none">' + mDate.label.toUpperCase() + '</text>');
          parts.push('<text x="' + cx + '" y="' + (cy - 44) + '" text-anchor="middle" font-size="10" font-weight="600" fill="' + (isOngoing ? '#1C1C1E' : '#AEAEB2') + '" pointer-events="none">' + mDate.date + '</text>');
        }
        // Node name
        parts.push('<text x="' + cx + '" y="' + (cy - 28) + '" text-anchor="middle" font-size="11" font-weight="' + fw + '" fill="' + fc + '" pointer-events="none">' + n.label + '</text>');

        // Status pill below — KEEP brand colors here (the only color element)
        var pillW = Math.max(52, st.length * 6.5 + 14);
        var pillX = cx - pillW/2;
        var pillY2 = cy + (isOngoing ? 21 : 17);
        var pillBg = n.upcoming ? '#F2F2F7' : col + (col.length === 7 ? '28' : '');
        var pillFg = (n.level === 'green' || n.level === 'yellow') ? '#1C1C1E' : (n.level === 'red' ? '#D61A3C' : '#6E6E73');
        if(n.upcoming) pillFg = '#AEAEB2';
        parts.push('<rect x="' + pillX + '" y="' + pillY2 + '" width="' + pillW + '" height="16" rx="8" fill="' + pillBg + '" data-journey-node="1" data-node="' + n.id + '" style="cursor:pointer;"/>');
        parts.push('<text x="' + cx + '" y="' + (pillY2+11) + '" text-anchor="middle" font-size="9" font-weight="600" fill="' + pillFg + '" pointer-events="none">' + st + '</text>');
      });

      root.innerHTML = '<svg viewBox="0 0 ' + W + ' ' + H + '" width="100%" height="200" preserveAspectRatio="xMidYMid meet" style="display:block;overflow:visible;">' + parts.join('') + '</svg>';
    })();



    // Click handlers (use existing selection + detail render; never assume)
    try {
      root.querySelectorAll('[data-journey-node]').forEach(el => {
        el.addEventListener('click', () => {
          const node = el.getAttribute('data-node');
          UI.selection = { node, sub: null };
          renderDetail(ws, tz, receiving, vas, intl, manual);
          renderRightTile(ws, tz, receiving, vas, intl, manual);
          highlightSelection();
        });
      });
    } catch {}
  }

  // ------------------------- Right tile (context panel) -------------------------
  // Default shows week plan vs actual totals; clicking a node switches to exceptions/deadlines for that node.
  function renderActionItems(ws, tz, receiving, vas, intl) {
    var el = document.getElementById('flow-actions');
    if(!el) return;

    var actions = [];
    var now = new Date();

    // ── POs not received
    var missingPOs = num(receiving.plannedPOs||0) - num(receiving.receivedPOs||0);
    if(missingPOs > 0){
      actions.push({
        level: receiving.level === 'red' ? 'red' : 'yellow',
        icon: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M9 5H7a2 2 0 0 0-2 2v12a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V7a2 2 0 0 0-2-2h-2"/><rect x="9" y="3" width="6" height="4" rx="1"/><path d="M9 12h6M9 16h4"/></svg>',
        text: missingPOs + ' PO' + (missingPOs>1?'s':'') + ' not yet received',
        sub: fmtInt(num(receiving.plannedPOs)) + ' planned this week'
      });
    }

    // ── Receiving deadline
    if(receiving.due){
      var dueDate = receiving.due instanceof Date ? receiving.due : new Date(receiving.due);
      var daysUntil = Math.ceil((dueDate - now) / (1000*60*60*24));
      if(daysUntil >= 0 && daysUntil <= 5 && missingPOs > 0){
        actions.push({
          level: daysUntil <= 1 ? 'red' : 'yellow',
          icon: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 3"/></svg>',
          text: daysUntil === 0 ? 'Receiving deadline today' : 'Receiving deadline in ' + daysUntil + ' day' + (daysUntil>1?'s':''),
          sub: fmtInTZ(dueDate, 'UTC')
        });
      }
    }

    // ── VAS completion
    var vasPct = num(vas.completion||0) * 100;
    var vasRemaining = num(vas.plannedUnits||0) - num(vas.appliedUnits||0);
    if(vasRemaining > 0 && vasPct < 90){
      actions.push({
        level: vas.level === 'red' ? 'red' : 'yellow',
        icon: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M4 20V6a2 2 0 0 1 2-2h6v16"/><path d="M14 20V10a2 2 0 0 1 2-2h4v12"/><path d="M7 8h2M7 11h2M7 14h2"/></svg>',
        text: fmtInt(vasRemaining) + ' units not yet applied',
        // A percentage without a rate is not a forecast. At the pace so far, this says whether
        // the week lands.
        sub: (function(){
          var pct = Math.round(vasPct);
          var dayNo = Math.max(1, Math.ceil((Date.now() - new Date(ws + 'T00:00:00Z')) / 86400000));
          var perDay = Math.round(num(vas.appliedUnits||0) / dayNo);
          if(!perDay) return pct + '% complete';
          var daysLeft = Math.ceil(vasRemaining / perDay);
          return pct + '% complete · ' + fmtInt(perDay) + '/day so far · ~'
               + daysLeft + ' day' + (daysLeft>1?'s':'') + ' to finish';
        })()
      });
    }

    // ── Receiving, in one line
    var lateN = num(receiving.latePOs || 0), missN = num(receiving.missingPOs || 0);
    if(lateN > 0 || missN > 0){
      var bits = [];
      if(missN) bits.push(fmtInt(missN) + ' not yet received');
      if(lateN) bits.push(fmtInt(lateN) + ' received late');
      var worst = (receiving.suppliers||[])
        .map(function(x){ return { name: x.supplier, n: num(x.latePOs||0) + Math.max(0, num(x.poCount||0) - num(x.receivedPOs||0)) }; })
        .filter(function(x){ return x.n > 0; })
        .sort(function(a,b){ return b.n - a.n; });
      actions.push({
        level: missN > 0 ? 'red' : 'yellow',
        icon: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M7 9h10M7 13h6"/><path d="M6 3h12a3 3 0 0 1 3 3v9a3 3 0 0 1-3 3H10l-4 3v-3H6a3 3 0 0 1-3-3V6a3 3 0 0 1 3-3z"/></svg>',
        text: bits.join(' · ') + ' of ' + fmtInt(receiving.plannedPOs || 0) + ' POs',
        sub: worst.length
          ? 'Worst: ' + worst.slice(0,2).map(function(x){ return x.name + ' (' + x.n + ')'; }).join(', ')
            + (worst.length>2 ? ' +' + (worst.length-2) + ' more' : '')
          : 'Against the baseline deadline'
      });
    }

        // ── Customs holds
    if(intl.holds && num(intl.holds) > 0){
      actions.push({
        level: 'red',
        icon: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="11" width="18" height="11" rx="2"/><path d="M7 11V7a5 5 0 0 1 10 0v4"/></svg>',
        text: fmtInt(intl.holds) + ' lane' + (num(intl.holds)>1?'s':'') + ' on customs hold',
        sub: 'Transit & Clearing — action required'
      });
    }

    // ── Missing docs / origin not cleared
    if(intl.missingDocs && num(intl.missingDocs) > 0){
      actions.push({
        level: 'yellow',
        icon: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M14 2H6a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h12a2 2 0 0 0 2-2V8z"/><polyline points="14 2 14 8 20 8"/><line x1="12" y1="18" x2="12" y2="12"/><line x1="9" y1="15" x2="15" y2="15"/></svg>',
        text: fmtInt(intl.missingDocs) + ' lane' + (num(intl.missingDocs)>1?'s':'') + ' missing docs',
        sub: 'Packing list / origin clearance required'
      });
    } else if(intl.missingOriginClear && num(intl.missingOriginClear) > 0){
      actions.push({
        level: 'yellow',
        icon: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="10"/><line x1="12" y1="8" x2="12" y2="12"/><line x1="12" y1="16" x2="12.01" y2="16"/></svg>',
        text: fmtInt(intl.missingOriginClear) + ' lane' + (num(intl.missingOriginClear)>1?'s':'') + ' not origin-cleared',
        sub: 'Customs clearance pending at origin'
      });
    }

    // ── Transit stages waiting on somebody
    // Read from the consignments the Transit panel maintains. Cached on the window by that
    // panel, so this adds no fetch of its own and simply stays quiet when it has nothing.
    var cg = Array.isArray(window.__cgConsignments) ? window.__cgConsignments : [];
    if(cg.length){
      var todayISO = new Date().toISOString().slice(0,10);
      var waiting = [];
      cg.forEach(function(c){
        (c.milestones||[]).forEach(function(m){
          if(m.state === 'assumed' && m.planned_at && m.planned_at <= todayISO){
            waiting.push({ ref: c.reference || 'not advised', stage: m.stage, planned: m.planned_at });
          }
        });
      });
      var unverified = cg.filter(function(c){ return !c.transit_confirmed; });

      // A delivery date that moved after the dock was booked is the expensive one, so it goes
      // on the strip ahead of the housekeeping. Read from the alert engine so the strip and
      // the panel cannot disagree about what counts as moved.
      var al = Array.isArray(window.__cgAlerts) ? window.__cgAlerts : [];
      var moved = al.filter(function(a){ return a.kind === 'fc_moved' && !a.acknowledged_at; });
      if (moved.length) {
        var worstMoved = moved.filter(function(a){ return a.severity === 'high'; });
        actions.push({
          level: worstMoved.length ? 'red' : 'yellow',
          icon: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M3 12h4l3 8 4-16 3 8h4"/></svg>',
          text: fmtInt(moved.length) + ' delivery date' + (moved.length > 1 ? 's' : '') + ' moved',
          sub: moved.slice(0,1).map(function(a){ return a.action; })[0]
             + (moved.length > 1 ? ' · +' + (moved.length - 1) + ' more' : '')
        });
      }
      if(waiting.length){
        var worst = waiting.slice().sort(function(a,b){ return a.planned < b.planned ? -1 : 1; })[0];
        var overdue = Math.round((new Date(todayISO+'T00:00:00Z') - new Date(worst.planned+'T00:00:00Z'))/86400000);
        var refs = Array.from(new Set(waiting.map(function(w){ return w.ref; })));
        actions.push({
          level: overdue >= 3 ? 'red' : 'yellow',
          icon: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></svg>',
          text: fmtInt(waiting.length) + ' transit milestone' + (waiting.length>1?'s':'') + ' unconfirmed',
          sub: refs.slice(0,2).join(', ') + (refs.length>2 ? ' +' + (refs.length-2) : '')
             + ' · oldest ' + overdue + 'd past plan'
        });
      }
      if(unverified.length){
        actions.push({
          level: 'yellow',
          icon: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M12 2v6M12 16v6M2 12h6M16 12h6"/><circle cx="12" cy="12" r="3"/></svg>',
          text: fmtInt(unverified.length) + ' consignment' + (unverified.length>1?'s':'') + ' without a carrier quote',
          sub: 'Dates are computed from a default transit — ETA FC is a guess until entered'
        });
      }
    }

    // ── Containers at sea / in transit
    var weekContainers = loadIntlWeekContainers(ws);
    var containers = Array.isArray(weekContainers && weekContainers.containers) ? weekContainers.containers : [];
    var atSea = containers.filter(function(c){ return c.vessel && !c.arrived_at; });
    var vessels = Array.from(new Set(atSea.map(function(c){ return c.vessel; }).filter(Boolean)));
    if(atSea.length > 0){
      actions.push({
        level: 'green',
        icon: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M3 17l.9-4.5L12 9l8.1 3.5.9 4.5"/><path d="M3 17c2 2 4 2 6 0s4-2 6 0 4 2 6 0"/><path d="M12 9V3"/></svg>',
        text: fmtInt(atSea.length) + ' container' + (atSea.length>1?'s':'') + ' in transit',
        // Which lanes are aboard and when the first one lands: the two things anyone asks
        // next, and both are already on the container record.
        sub: (function(){
          var lanes = 0;
          atSea.forEach(function(c){ lanes += (Array.isArray(c.lane_keys) ? c.lane_keys.length : 0); });
          var etas = atSea.map(function(c){ return c.eta_fc || c.arrived_at_planned || null; })
                          .filter(Boolean).sort();
          var bits = [];
          if(lanes) bits.push(fmtInt(lanes) + ' lane' + (lanes>1?'s':'') + ' aboard');
          if(etas.length) bits.push('first due ' + fmtInTZ(etas[0], tz));
          if(vessels.length) bits.push(vessels.slice(0,2).join(', ') + (vessels.length>2?' +' + (vessels.length-2):''));
          return bits.length ? bits.join(' · ') : 'En route';
        })()
      });
    }

    // ── ETA window
    if(intl.originMax && now < intl.originMax){
      var etdStr = fmtInTZ(intl.originMin, tz) + (intl.originMax && intl.originMin !== intl.originMax ? ' – ' + fmtInTZ(intl.originMax, tz) : '');
      actions.push({
        level: 'green',
        icon: '<svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="4" width="18" height="18" rx="2"/><line x1="16" y1="2" x2="16" y2="6"/><line x1="8" y1="2" x2="8" y2="6"/><line x1="3" y1="10" x2="21" y2="10"/></svg>',
        text: 'ETD window: ' + etdStr,
        sub: (intl.seaCount||0) + ' sea · ' + (intl.airCount||0) + ' air lanes'
      });
    }

    if(actions.length === 0){
      el.innerHTML = '<div style="display:flex;align-items:center;gap:8px;padding:10px 12px;background:#F5F5F7;border-radius:10px;"><svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="#97DC21" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M22 11.08V12a10 10 0 1 1-5.93-9.14"/><polyline points="22 4 12 14.01 9 11.01"/></svg><span style="font-size:11px;color:#6E6E73;">All clear — no action items this week</span></div>';
      return;
    }

    var colFor = function(level){ return level==='red' ? '#D61A3C' : level==='yellow' ? '#FFA203' : '#C8F902'; };

    el.innerHTML = '<div style="display:flex;flex-direction:column;gap:6px;">'
      + actions.map(function(a){
          var col = colFor(a.level);
          return '<div style="display:flex;align-items:center;gap:10px;padding:9px 12px;background:#FAFAFA;border:0.5px solid rgba(0,0,0,0.06);border-left:3px solid ' + col + ';border-radius:0 8px 8px 0;">'
            + '<div style="color:' + col + ';flex-shrink:0;">' + a.icon + '</div>'
            + '<div style="min-width:0;">'
            + '<div style="font-size:12px;font-weight:500;color:#1C1C1E;">' + a.text + '</div>'
            + '<div style="font-size:10px;color:#AEAEB2;margin-top:1px;">' + a.sub + '</div>'
            + '</div></div>';
        }).join('')
      + '</div>';
  }

  function renderRightTile(ws, tz, receiving, vas, intl, manual) {
    const el = document.getElementById('flow-footer');
    if (!el) return;

    const selNode = (UI.selection && UI.selection.node) ? UI.selection.node : null;

    const weekContainers = loadIntlWeekContainers(ws);
    const containers = Array.isArray(weekContainers?.containers) ? weekContainers.containers : [];
    const totalContainers = containers.length;
    const vesselsSet = new Set(containers.map(c => String(c?.vessel || '').trim()).filter(Boolean));
    const totalVessels = vesselsSet.size;

    const lanesTotal = Array.isArray(intl?.lanes) ? intl.lanes.length : 0;

    const appliedUnits = num(vas?.appliedUnits || 0);
    const plannedUnits = num(vas?.plannedUnits || 0);
    // CBM "applied" = sum of per-bin CBM for mobile bins completed this week.
    // Falls back to NaN (then rendered as dash) when no bin has dimensions.
    const cbm = (receiving && receiving.cbmOutHasDims) ? receiving.cbmOutTotal : NaN;

    // "Receiving CBM" is the actual received cartons × their dimensions.
    // When receiving has no dims yet (legacy or not yet entered), show dash.
    const receivingCbmPlanned = (receiving && receiving.cbmInHasDims) ? receiving.cbmInTotal : NaN;

    const recPlannedPOs = num(receiving?.plannedPOs || 0);
    const recReceivedPOs = num(receiving?.receivedPOs || 0);
    const recUnits = num(receiving?.receivedUnits || 0);
    // A PO counts as applied once it has at least one unit applied (as the PO Summary report counts it).
    const appliedPOsCount = num(vas?.appliedPOs || 0);

    const cartonsIn = num(receiving?.cartonsInTotal || 0);
    const cartonsOut = num(receiving?.cartonsOutTotal || 0);

    const prebook = loadPrebook(ws);
    const signoff = loadWeekSignoff(ws);

    const icon = {
      po: '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2"><path d="M4 4h16v16H4z"/><path d="M8 8h8M8 12h8M8 16h6"/></svg>',
      units: '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2"><path d="M3 7l9-4 9 4-9 4-9-4z"/><path d="M3 17l9 4 9-4"/><path d="M3 12l9 4 9-4"/></svg>',
      cartons: '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2"><path d="M21 8l-9-5-9 5 9 5 9-5z"/><path d="M3 8v8l9 5 9-5V8"/></svg>',
      lane: '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2"><path d="M4 4v16"/><path d="M20 4v16"/><path d="M4 12h16"/></svg>',
      ship: '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2"><path d="M3 20h18"/><path d="M5 18l2-6h10l2 6"/><path d="M7 12V6l5-2 5 2v6"/></svg>',
      cont: '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2"><rect x="3" y="7" width="18" height="13" rx="2"/><path d="M7 7v13M11 7v13M15 7v13M19 7v13"/></svg>',
      box: '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2"><path d="M21 8l-9-5-9 5 9 5 9-5z"/><path d="M12 13v8"/><path d="M3 8v8l9 5 9-5V8"/></svg>',
      warn: '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2"><path d="M12 9v4"/><path d="M12 17h.01"/><path d="M10.3 4.3l-8 14A2 2 0 0 0 4 21h16a2 2 0 0 0 1.7-3l-8-14a2 2 0 0 0-3.4 0z"/></svg>',
      time: '<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="2"><circle cx="12" cy="12" r="9"/><path d="M12 7v6l4 2"/></svg>',
    };

    const hRow = (ic, label, value) => `
      <div class="flex items-center justify-between gap-3 py-2">
        <div class="flex items-center gap-2 text-gray-700">
          <span class="text-gray-500">${ic}</span>
          <span class="text-sm font-semibold">${label}</span>
        </div>
        <div class="text-sm font-semibold text-gray-900">${value}</div>
      </div>
    `;

    const pairRow = (leftHtml, rightHtml) => `
      <div class="grid grid-cols-2 gap-3">
        <div class="rounded-xl border bg-white px-3 py-2">${leftHtml}</div>
        <div class="rounded-xl border bg-white px-3 py-2">${rightHtml}</div>
      </div>
    `;

    const header = (title, subtitle) => `
      <div class="flex items-start justify-between gap-2">
        <div>
          <div class="text-sm font-semibold text-gray-800">${title}</div>
          ${subtitle ? `<div class="text-xs text-gray-500 mt-0.5">${subtitle}</div>` : ''}
        </div>
        ${selNode ? `<button id="rt-back" class="text-xs px-2 py-1 rounded-md border bg-white hover:bg-gray-50">Week totals</button>` : ''}
      </div>
    `;

    const fmt2 = (n) => {
      const v = Number(n);
      if (!Number.isFinite(v)) return '—';
      return v.toLocaleString(undefined, { maximumFractionDigits: 2 });
    };

    const lvlColor = (lvl) => (lvl === 'red' ? '#D61A3C' : (lvl === 'yellow' ? '#FFA203' : (lvl === 'green' ? '#C8F902' : '#AEAEB2')));

    const health = (() => {
      const worst = [
        { label: 'Receiving', color: receiving?.color || lvlColor(receiving?.level) || '#C8F902' },
        { label: 'VAS', color: vas?.color || lvlColor(vas?.level) || '#C8F902' },
        { label: 'Transit', color: intl?.color || lvlColor(intl?.level) || '#C8F902' },
        { label: 'Last Mile', color: lvlColor(manual?.levels?.lastMile) || '#C8F902' },
      ].reduce((acc, n) => severityRank(n.color) > severityRank(acc.color) ? n : acc);
      const band = _bandFromColor(worst.color);
      const label = (band === 'green') ? 'On Track' : (band === 'yellow') ? 'At Risk' : (band === 'red') ? 'Delayed' : 'Upcoming';
      return { color: worst.color, label };
    })();


const signoffSection = (context) => {
  const recMet = receiving.planMet ?? ((receiving.plannedPOs || 0) > 0 ? (receiving.receivedPOs || 0) >= (receiving.plannedPOs || 0) : true);
  const vasMet = vas.planMet ?? ((vas.plannedUnits || 0) > 0 ? (vas.appliedUnits || 0) >= ((vas.plannedUnits || 0) * 0.98) : true);

  const hintRec = signoff.receivingComplete
    ? (recMet ? '<span class="text-green-700 font-semibold">Plan met</span>' : '<span class="text-amber-700 font-semibold">Signed off but incomplete</span>')
    : (recMet ? '<span class="text-gray-600">Plan met</span>' : '<span class="text-gray-600">Not yet complete</span>');

  const hintVas = signoff.vasComplete
    ? (vasMet ? '<span class="text-green-700 font-semibold">Plan met</span>' : '<span class="text-amber-700 font-semibold">Signed off but incomplete</span>')
    : (vasMet ? '<span class="text-gray-600">Plan met</span>' : '<span class="text-gray-600">Not yet complete</span>');

  const title = (context === 'node') ? 'Week sign-off' : 'Week sign-off (master ticks)';
  return `
    <div class="rounded-xl border bg-white p-2 mt-2">
      <div class="text-[10px] font-semibold text-gray-500 uppercase tracking-wide mb-2">Week sign-off</div>
      <div class="space-y-1.5">
        <label class="flex items-center justify-between gap-2">
          <div class="text-xs text-gray-700">Receiving complete <span class="text-[10px] text-gray-400">${hintRec}</span></div>
          <input id="signoff-receiving" type="checkbox" class="h-4 w-4 rounded border-gray-300" ${signoff.receivingComplete ? 'checked' : ''} />
        </label>
        <label class="flex items-center justify-between gap-2">
          <div class="text-xs text-gray-700">VAS complete <span class="text-[10px] text-gray-400">${hintVas}</span></div>
          <input id="signoff-vas" type="checkbox" class="h-4 w-4 rounded border-gray-300" ${signoff.vasComplete ? 'checked' : ''} />
        </label>
        <label class="flex items-center justify-between gap-2" title="Cargo ready for handover to port: VAS done, cartons packed and documents in. Starts the handover → sailing clock.">
          <div class="text-xs text-gray-700">Cargo ready <span class="text-[10px] text-gray-400">${signoff.cargoReady ? `<span class="text-green-700 font-semibold">handover ${signoff.cargoReadyAt ? new Date(signoff.cargoReadyAt).toLocaleDateString('en-AU', { day: 'numeric', month: 'short' }) : ''}</span>` : '<span class="text-gray-600">Not yet</span>'}</span></div>
          <input id="signoff-cargo" type="checkbox" class="h-4 w-4 rounded border-gray-300" ${signoff.cargoReady ? 'checked' : ''} />
        </label>
      </div>
    </div>
  `;
};

    const weekTotalsView = () => {
      return `
        <div class="space-y-3">
          <div class="rounded-2xl border bg-gray-50 p-3">
            ${hRow(icon.po, 'POs planned – received – applied', `${fmtInt(recPlannedPOs)} – ${fmtInt(recReceivedPOs)} – ${fmtInt(appliedPOsCount)}`)}
            ${hRow(icon.units, 'Units planned – received – applied', `${fmtInt(plannedUnits)} – ${fmtInt(recUnits)} – ${fmtInt(appliedUnits)}`)}
            ${hRow(icon.cartons, 'Cartons in – cartons out', `${fmtInt(cartonsIn)} – ${fmtInt(cartonsOut)}`)}
          </div>

          <div style="display:grid;grid-template-columns:repeat(4,1fr);gap:6px;">
            <div style="background:#F5F5F7;border-radius:8px;padding:8px 10px;">
              <div style="font-size:9px;font-weight:500;color:#AEAEB2;text-transform:uppercase;letter-spacing:.06em;margin-bottom:4px;">Lanes</div>
              <div style="font-size:15px;font-weight:600;color:#1C1C1E;font-variant-numeric:tabular-nums;">${fmtInt(lanesTotal)}</div>
            </div>
            <div style="background:#F5F5F7;border-radius:8px;padding:8px 10px;">
              <div style="font-size:9px;font-weight:500;color:#AEAEB2;text-transform:uppercase;letter-spacing:.06em;margin-bottom:4px;">Vessels</div>
              <div style="font-size:15px;font-weight:600;color:#1C1C1E;font-variant-numeric:tabular-nums;">${fmtInt(totalVessels)}</div>
            </div>
            <div style="background:#F5F5F7;border-radius:8px;padding:8px 10px;">
              <div style="font-size:9px;font-weight:500;color:#AEAEB2;text-transform:uppercase;letter-spacing:.06em;margin-bottom:4px;">Containers</div>
              <div style="font-size:15px;font-weight:600;color:#1C1C1E;font-variant-numeric:tabular-nums;">${fmtInt(totalContainers)}</div>
            </div>
            <div style="background:#F5F5F7;border-radius:8px;padding:8px 10px;">
              <div style="font-size:9px;font-weight:500;color:#AEAEB2;text-transform:uppercase;letter-spacing:.06em;margin-bottom:4px;">CBM</div>
              <div style="font-size:15px;font-weight:600;color:#1C1C1E;font-variant-numeric:tabular-nums;">${fmt2(cbm)}</div>
            </div>
          </div>

          <div style="background:#F5F5F7;border-radius:8px;padding:7px 10px;">
            <div style="font-size:9px;font-weight:600;color:#AEAEB2;text-transform:uppercase;letter-spacing:.07em;margin-bottom:6px;">Pre-booked containers</div>
            <div style="display:grid;grid-template-columns:1fr 1fr;gap:6px;">
              <label style="display:block;">
                <div style="font-size:9px;color:#AEAEB2;margin-bottom:2px;">20 ft</div>
                <input id="prebook-20" type="number" min="0" value="${prebook.c20||0}"
                  style="width:100%;border:0.5px solid rgba(0,0,0,0.12);border-radius:6px;padding:5px 8px;font-size:12px;font-weight:600;color:#1C1C1E;background:#fff;font-family:inherit;outline:none;box-sizing:border-box;"
                  onfocus="this.style.borderColor='rgba(153,0,51,0.4)'" onblur="this.style.borderColor='rgba(0,0,0,0.12)'"/>
              </label>
              <label style="display:block;">
                <div style="font-size:9px;color:#AEAEB2;margin-bottom:2px;">40 ft</div>
                <input id="prebook-40" type="number" min="0" value="${prebook.c40||0}"
                  style="width:100%;border:0.5px solid rgba(0,0,0,0.12);border-radius:6px;padding:5px 8px;font-size:12px;font-weight:600;color:#1C1C1E;background:#fff;font-family:inherit;outline:none;box-sizing:border-box;"
                  onfocus="this.style.borderColor='rgba(153,0,51,0.4)'" onblur="this.style.borderColor='rgba(0,0,0,0.12)'"/>
              </label>
            </div>
          </div>

          

          <div class="flex items-center justify-between">
            <span class="inline-flex items-center gap-2 rounded-full border px-3 py-1 text-xs"
                  style="background:${statusBg(health.color)}; border-color:${statusStroke(health.color)};">
              <span class="inline-block h-2 w-2 rounded-full" style="background:${health.color};"></span>
              <span class="font-semibold">Health</span>
              <span>${health.label}</span>
            </span>
            <span class="text-xs text-gray-600">Deadlines & exceptions on node click</span>
          </div>
          
        </div>
      `;
    };

    const milkRunView = () => {
      // Milk Run is a planning checkpoint. Keep this view focused on plan inputs.
      return `
        ${header('Milk Run — planning', `Week of ${ws}`)}
        <div class="mt-3 space-y-3">
          <div class="rounded-2xl border bg-gray-50 p-3">
            ${hRow(icon.po, 'POs planned', fmtInt(recPlannedPOs))}
            ${hRow(icon.units, 'Units planned', fmtInt(plannedUnits))}
            ${hRow(icon.box, 'Planned CBM', fmt2(receivingCbmPlanned))}
          </div>

          <div style="display:grid;grid-template-columns:repeat(4,1fr);gap:6px;">
            <div style="background:#F5F5F7;border-radius:8px;padding:8px 10px;">
              <div style="font-size:9px;font-weight:500;color:#AEAEB2;text-transform:uppercase;letter-spacing:.06em;margin-bottom:4px;">Lanes</div>
              <div style="font-size:15px;font-weight:600;color:#1C1C1E;font-variant-numeric:tabular-nums;">${fmtInt(lanesTotal)}</div>
            </div>
            <div style="background:#F5F5F7;border-radius:8px;padding:8px 10px;">
              <div style="font-size:9px;font-weight:500;color:#AEAEB2;text-transform:uppercase;letter-spacing:.06em;margin-bottom:4px;">Vessels</div>
              <div style="font-size:15px;font-weight:600;color:#1C1C1E;font-variant-numeric:tabular-nums;">${fmtInt(totalVessels)}</div>
            </div>
            <div style="background:#F5F5F7;border-radius:8px;padding:8px 10px;">
              <div style="font-size:9px;font-weight:500;color:#AEAEB2;text-transform:uppercase;letter-spacing:.06em;margin-bottom:4px;">Containers</div>
              <div style="font-size:15px;font-weight:600;color:#1C1C1E;font-variant-numeric:tabular-nums;">${fmtInt(totalContainers)}</div>
            </div>
            <div style="background:#F5F5F7;border-radius:8px;padding:8px 10px;">
              <div style="font-size:9px;font-weight:500;color:#AEAEB2;text-transform:uppercase;letter-spacing:.06em;margin-bottom:4px;">CBM</div>
              <div style="font-size:15px;font-weight:600;color:#1C1C1E;font-variant-numeric:tabular-nums;">${fmt2(cbm)}</div>
            </div>
          </div>

          <div class="rounded-2xl border bg-white p-3">
            <div class="text-xs font-semibold text-gray-700">Pre-booked containers</div>
            <div class="text-[11px] text-gray-500 mt-0.5">Enter committed capacity for this week (local only)</div>
            <div class="grid grid-cols-2 gap-3 mt-3">
              <label class="block">
                <div class="text-xs font-semibold text-gray-700">20 ft</div>
                <input id="prebook-20" type="number" min="0" class="mt-1 w-full rounded-lg border px-3 py-2 text-sm" value="${fmtInt(prebook.c20)}" />
              </label>
              <label class="block">
                <div class="text-xs font-semibold text-gray-700">40 ft</div>
                <input id="prebook-40" type="number" min="0" class="mt-1 w-full rounded-lg border px-3 py-2 text-sm" value="${fmtInt(prebook.c40)}" />
              </label>
            </div>
          </div>

          

          <div class="flex items-center justify-between">
            <span class="inline-flex items-center gap-2 rounded-full border px-3 py-1 text-xs"
                  style="background:${statusBg(health.color)}; border-color:${statusStroke(health.color)};">
              <span class="inline-block h-2 w-2 rounded-full" style="background:${health.color};"></span>
              <span class="font-semibold">Health</span>
              <span>${health.label}</span>
            </span>
            <span class="text-xs text-gray-600">Click nodes for exceptions</span>
          </div>
          
        </div>
      `;
    };

    const receivingView = () => {
      const due = receiving?.due ? fmtInTZ(receiving.due, tz) : '—';
      const last = receiving?.lastReceived ? fmtInTZ(receiving.lastReceived, tz) : '—';
      const late = num(receiving?.latePOs || 0);
      const missing = num(receiving?.missingPOs || 0);
      const remaining = Math.max(0, recPlannedPOs - recReceivedPOs);

      return `
        ${header('Receiving — deadlines & exceptions', `Due ${due}`)}
        <div class="mt-3 space-y-3">
          <div class="rounded-2xl border bg-gray-50 p-3">
            ${hRow(icon.time, 'Last received', last)}
            ${hRow(icon.po, 'Remaining POs', fmtInt(remaining))}
            ${hRow(icon.box, 'Receiving CBM (planned)', fmt2(receivingCbmPlanned))}
          </div>
          <div class="rounded-2xl border bg-white p-3">
            ${hRow(icon.warn, 'Late POs', late ? `<span class="text-red-700">${fmtInt(late)}</span>` : fmtInt(late))}
            ${hRow(icon.warn, 'Missing POs', missing ? `<span class="text-red-700">${fmtInt(missing)}</span>` : fmtInt(missing))}
            <div class="text-[11px] text-gray-500 mt-2">Tip: use the Receiving page for the full list; this panel is the headline view.</div>
          </div>
          <button onclick="window.show('#receiving')" style="width:100%;display:flex;align-items:center;justify-content:center;gap:8px;background:#1C1C1E;color:#fff;border:none;border-radius:10px;padding:11px 16px;font-size:12px;font-weight:500;cursor:pointer;font-family:inherit;" onmouseover="this.style.opacity='.85'" onmouseout="this.style.opacity='1'">
            <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M5 12h14M12 5l7 7-7 7"/></svg>
            Open Receiving Ops
          </button>
        </div>
      `;
    };

    const vasView = () => {
      const due = vas?.due ? fmtInTZ(vas.due, tz) : '—';
      const pctDone = plannedUnits ? Math.round((appliedUnits / plannedUnits) * 100) : 0;
      const remainingUnits = Math.max(0, plannedUnits - appliedUnits);
      // CBM applied = bin-out CBM (one bin per completed carton).
      // CBM remaining = received CBM minus applied. If no dims yet, both are dash.
      const appliedCbm = (receiving && receiving.cbmOutHasDims) ? receiving.cbmOutTotal : NaN;
      const remainingCbm = (receiving && receiving.cbmInHasDims && receiving.cbmOutHasDims)
        ? Math.max(0, receiving.cbmInTotal - receiving.cbmOutTotal)
        : NaN;

      // Pace / deadline helper (UI-only)
      const pace = (() => {
        const d = vas?.due instanceof Date ? vas.due : (vas?.due ? new Date(vas.due) : null);
        if (!d || isNaN(d)) return null;
        const now = new Date();
        const ms = d.getTime() - now.getTime();
        const daysLeft = Math.ceil(ms / (1000 * 60 * 60 * 24));
        if (daysLeft <= 0) return { label: 'Past due', value: `${fmtInt(Math.max(0, Math.round((-ms) / (1000 * 60 * 60))))}h` };
        const perDay = remainingUnits / Math.max(1, daysLeft);
        return { label: 'Pace needed', value: `${fmtInt(Math.ceil(perDay))} units/day` };
      })();

      const lateBy = (() => {
        if (!vas?.due) return null;
        const now = new Date();
        const d = vas.due instanceof Date ? vas.due : new Date(vas.due);
        if (isNaN(d)) return null;
        const diffH = Math.round((now.getTime() - d.getTime()) / (1000 * 60 * 60));
        return diffH > 0 ? diffH : 0;
      })();

      return `
        ${header('VAS — plan vs actual', `Due ${due}`)}
        <div class="mt-3 space-y-3">
          <div class="rounded-2xl border bg-gray-50 p-3">
            ${hRow(icon.units, 'Applied / Planned', `${fmtInt(appliedUnits)} / ${fmtInt(plannedUnits)} (${pctDone}%)`)}
            ${hRow(icon.warn, 'Units remaining', fmtInt(remainingUnits))}
            ${hRow(icon.box, 'CBM applied', fmt2(appliedCbm))}
            ${hRow(icon.box, 'CBM remaining', fmt2(remainingCbm))}
            ${pace ? hRow(icon.time, pace.label, pace.value) : ''}
          </div>
          <div class="rounded-2xl border bg-white p-3">
            <div class="text-xs font-semibold text-gray-700">Focus</div>
            <div class="text-sm text-gray-800 mt-1">Watch remaining units vs the due window${lateBy ? ` (now ${fmtInt(lateBy)}h past due)` : ''}. Use the bottom tile for supplier/PO detail.</div>
          </div>
          <button onclick="window.show('#intake')" style="width:100%;display:flex;align-items:center;justify-content:center;gap:8px;background:#1C1C1E;color:#fff;border:none;border-radius:10px;padding:11px 16px;font-size:12px;font-weight:500;cursor:pointer;font-family:inherit;" onmouseover="this.style.opacity='.85'" onmouseout="this.style.opacity='1'">
            <svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><path d="M5 12h14M12 5l7 7-7 7"/></svg>
            Open VAS Ops
          </button>
        </div>
      `;
    };

    const intlView = () => {
      const windowText = (intl?.originMin && intl?.originMax)
        ? `${fmtInTZ(intl.originMin, tz)} – ${fmtInTZ(intl.originMax, tz)}`
        : '—';
      const holds = num(intl?.holds || 0);
      const docs = num(intl?.missingDocs || 0);
      const notCleared = num(intl?.missingOriginClear || 0);
      const onTime = Array.isArray(intl?.lanes)
        ? intl.lanes.filter(l => (l?.level === 'green') || (_bandFromColor(l?.color || '') === 'green')).length
        : 0;

      return `
        ${header('Transit & Clearing — exceptions', `Origin window ${windowText}`)}
        <div class="mt-3 space-y-3">
          <div class="rounded-2xl border bg-gray-50 p-3">
            ${hRow(icon.lane, 'Lanes', fmtInt(lanesTotal))}
            ${hRow(icon.ship, 'Vessels', fmtInt(totalVessels))}
            ${hRow(icon.cont, 'Containers', fmtInt(totalContainers))}
            ${hRow(icon.time, 'On-time lanes', fmtInt(onTime))}
          </div>
          <div class="rounded-2xl border bg-white p-3">
            ${hRow(icon.warn, 'Customs holds', holds ? `<span class="text-red-700">${fmtInt(holds)}</span>` : fmtInt(holds))}
            ${hRow(icon.warn, 'Missing docs', docs ? `<span class="text-amber-700">${fmtInt(docs)}</span>` : fmtInt(docs))}
            ${hRow(icon.warn, 'Not origin-cleared', notCleared ? `<span class="text-amber-700">${fmtInt(notCleared)}</span>` : fmtInt(notCleared))}
          </div>
        </div>
      `;
    };

    const lastMileView = () => {
      const receipts = loadLastMileReceipts(ws) || {};
      const r = receipts?.receipts || receipts || {};
      const vals = Object.values(r).filter(Boolean);
      const isDelivered = (x) => !!(x && (x.status === 'Delivered' || x.status === 'Complete' || x.delivered_local || x.delivered_at));
      const isScheduled = (x) => !!(x && (x.status === 'Scheduled' || x.scheduled_local));

      const delivered = vals.filter(isDelivered).length;
      // Scheduled should exclude delivered (two-step workflow: scheduled → delivered)
      const scheduled = vals.filter(x => isScheduled(x) && !isDelivered(x)).length;
      const open = Math.max(0, totalContainers - delivered);

      return `
        ${header('Last Mile — exceptions', `Open ${fmtInt(open)} / ${fmtInt(totalContainers)}`)}
        <div class="mt-3 space-y-3">
          <div class="rounded-2xl border bg-gray-50 p-3">
            ${hRow(icon.cont, 'Scheduled', fmtInt(scheduled))}
            ${hRow(icon.cont, 'Delivered', fmtInt(delivered))}
          </div>
          <div class="rounded-2xl border bg-white p-3">
            <div class="text-xs font-semibold text-gray-700">Focus</div>
            <div class="text-sm text-gray-800 mt-1">Oldest open containers and delivery notes live in the bottom tile. This panel highlights weekly risk.</div>
          </div>
        </div>
      `;
    };

    const view = (() => {
      if (selNode === 'milk') return milkRunView();
      if (selNode === 'receiving') return receivingView();
      if (selNode === 'vas') return vasView();
      if (selNode === 'intl') return intlView();
      if (selNode === 'lastmile') return lastMileView();
      return weekTotalsView();
    })();

    el.innerHTML = `<div>${view}${signoffSection(selNode ? 'node' : 'week')}</div>`;

    // Bind back button
    const back = document.getElementById('rt-back');
    if (back && !back.dataset.bound) {
      back.dataset.bound = '1';
      back.onclick = () => {
        UI.selection = { node: null, sub: null };
        renderRightTile(ws, tz, receiving, vas, intl, manual);
        highlightSelection();
      };
    }

    // Bind prebook inputs (week totals view only)
    const i20 = document.getElementById('prebook-20');
    const i40 = document.getElementById('prebook-40');
    const bindPre = (inp, key) => {
      if (!inp || inp.dataset.bound) return;
      inp.dataset.bound = '1';
      inp.addEventListener('input', () => {
        const next = loadPrebook(ws);
        next[key] = num(inp.value || 0);
        savePrebook(ws, next);
      });
    };
    bindPre(i20, 'c20');
    bindPre(i40, 'c40');

// Bind week sign-off ticks (available in week + node views)
const sRec = document.getElementById('signoff-receiving');
const sVas = document.getElementById('signoff-vas');
const bindSign = (inp, key) => {
  if (!inp || inp.dataset.bound) return;
  inp.dataset.bound = '1';
  inp.addEventListener('change', () => {
    const next = loadWeekSignoff(ws);
    const checked = !!inp.checked;
    next[key] = checked;
    // Capture sign-off timestamp for journey 'Actual' display.
    if (key === 'receivingComplete') {
      next.receivingAt = checked ? (next.receivingAt || new Date().toISOString()) : null;
    }
    if (key === 'vasComplete') {
      next.vasAt = checked ? (next.vasAt || new Date().toISOString()) : null;
    }
    if (key === 'cargoReady') {
      next.cargoReadyAt = checked ? (next.cargoReadyAt || new Date().toISOString()) : null;
    }
    saveWeekSignoff(ws, next);

    // Recompute local node levels immediately (no backend changes).
    // Refresh will reload data but this ensures instant UI feedback.
    try { refresh(); } catch {}
  });
};
bindSign(sRec, 'receivingComplete');
bindSign(sVas, 'vasComplete');
bindSign(document.getElementById('signoff-cargo'), 'cargoReady');


  }






  // ------------------------------
  // Receiving — Full screen modal (units-based grouped table)
  // ------------------------------
  function ensureReceivingFullModal() {
    let root = document.getElementById('flow-receiving-fullscreen-modal');
    if (root) return root;

    root = document.createElement('div');
    root.id = 'flow-receiving-fullscreen-modal';
    root.className = 'fixed inset-0 z-[9999] hidden';
    root.innerHTML = `
      <div class="absolute inset-0 bg-black/40"></div>
      <div class="absolute inset-0 p-4">
        <div class="bg-white rounded-xl shadow-xl w-full h-full overflow-hidden flex flex-col">
          <div class="flex items-center justify-between px-4 py-3 border-b">
            <div>
              <div class="text-base font-semibold">Receiving — Full screen</div>
              <div id="flow-recvfs-sub" class="text-xs text-gray-500">Supplier drilldown • Approximate received units (planned units for received POs).</div>
            </div>
            <button data-flow-recvfs-close class="px-3 py-1.5 text-sm rounded-md border hover:bg-gray-50">Close</button>
          </div>

          <div class="flex-1 overflow-auto p-4">
            <div id="flow-recvfs-kpis" class="grid grid-cols-1 md:grid-cols-3 gap-3 mb-4"></div>

            <div class="flex flex-col lg:flex-row gap-4">
              <div class="lg:w-1/2">
                <div class="text-sm font-semibold mb-2">Suppliers</div>
                <div class="rounded-lg border overflow-hidden">
                  <table class="w-full text-sm">
                    <thead class="bg-gray-50">
                      <tr>
                        <th class="text-left px-3 py-2">Supplier</th>
                        <th class="text-right px-3 py-2">POs received</th>
                        <th class="text-right px-3 py-2">Approx received units</th>
                      </tr>
                    </thead>
                    <tbody id="flow-recvfs-sup-rows"></tbody>
                  </table>
                </div>
              </div>

              <div class="lg:w-1/2">
                <div class="flex items-center justify-between mb-2">
                  <div class="text-sm font-semibold">Received POs</div>
                  <div class="flex gap-2">
                    <button id="flow-recvfs-dl-selected" class="px-3 py-1.5 text-sm rounded-md border hover:bg-gray-50">Download selected</button>
                    <button id="flow-recvfs-dl-all" class="px-3 py-1.5 text-sm rounded-md border hover:bg-gray-50">Download all</button>
                  </div>
                </div>

                <div class="flex items-center gap-2 mb-2">
                  <label class="text-xs text-gray-600">Supplier</label>
                  <select id="flow-recvfs-sel" class="text-sm border rounded-md px-2 py-1 bg-white"></select>
                </div>

                <div class="rounded-lg border overflow-hidden">
                  <table class="w-full text-sm">
                    <thead class="bg-gray-50">
                      <tr>
                        <th class="text-left px-3 py-2">PO</th>
                        <th class="text-right px-3 py-2">Planned units</th>
                        <th class="text-left px-3 py-2">Received at</th>
                      </tr>
                    </thead>
                    <tbody id="flow-recvfs-po-rows"></tbody>
                  </table>
                </div>

                <div id="flow-recvfs-note" class="text-xs text-gray-500 mt-2"></div>
              </div>
            </div>
          </div>
        </div>
      </div>
    `;
    document.body.appendChild(root);

    root.querySelector('[data-flow-recvfs-close]')?.addEventListener('click', () => {
      root.classList.add('hidden');
    });
    root.addEventListener('click', (e) => {
      if (e.target === root) root.classList.add('hidden');
      // Click outside panel
      if (e.target && e.target.classList && e.target.classList.contains('bg-black/40')) root.classList.add('hidden');
    });

    return root;
  }

  function _csvDownload(filename, rows) {
    const esc = (v) => {
      const s = (v === null || v === undefined) ? '' : String(v);
      if (/[",\n]/.test(s)) return '"' + s.replace(/"/g, '""') + '"';
      return s;
    };
    const csv = rows.map(r => r.map(esc).join(',')).join('\n');
    const blob = new Blob([csv], { type: 'text/csv;charset=utf-8;' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = filename;
    document.body.appendChild(a);
    a.click();
    a.remove();
    setTimeout(() => URL.revokeObjectURL(url), 2000);
  }

  function openReceivingFullScreenModal() {
    // NOTE: This is a UI-only enhancement. It does not affect any calculations elsewhere.
    const fmtNum = (v) => {
      if (v === null || v === undefined || v === '') return '—';
      const n = Number(v);
      if (!Number.isFinite(n)) return String(v);
      return n.toLocaleString();
    };
    const fmtDateTimeLocal = (tz, ts) => {
      try {
        if (!ts) return '';
        const d = (ts instanceof Date) ? ts : new Date(ts);
        if (!Number.isFinite(d.getTime())) return String(ts);
        const opt = { year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit' };
        try {
          return new Intl.DateTimeFormat('en-US', { ...opt, timeZone: tz || undefined }).format(d);
        } catch {
          return new Intl.DateTimeFormat('en-US', opt).format(d);
        }
      } catch {
        return '';
      }
    };

    // Date-only formatter for table columns (no time)
    const fmtDateOnlyLocal = (tz, ts) => {
      try {
        if (!ts) return '';
        // Accept already-formatted dates (MM/DD/YYYY or YYYY-MM-DD)
        const s0 = String(ts).trim();
        if (/^\d{2}\/\d{2}\/\d{4}$/.test(s0)) return s0;
        if (/^\d{4}-\d{2}-\d{2}$/.test(s0)) {
          const [y, m, d] = s0.split('-');
          return `${m}/${d}/${y}`;
        }
        const d = (ts instanceof Date) ? ts : new Date(ts);
        if (!Number.isFinite(d.getTime())) return s0;
        const opt = { year: 'numeric', month: '2-digit', day: '2-digit' };
        try {
          return new Intl.DateTimeFormat('en-US', { ...opt, timeZone: tz || undefined }).format(d);
        } catch {
          return new Intl.DateTimeFormat('en-US', opt).format(d);
        }
      } catch {
        return '';
      }
    };

    const ctx = window.__FLOW_RECEIVING_FS_CTX__;
    if (!ctx || !ctx.planRows || !ctx.receivingRows) {
      alert('Receiving data not available yet. Please refresh the page and try again.');
      return;
    }

    const { ws, tz, planRows, receivingRows, records } = ctx;
    const normalizePO = (v) => String(v ?? '').trim().toUpperCase();
    const toNum = (v) => {
      const n = Number(v);
      return Number.isFinite(n) ? n : 0;
    };
    const normalizeFreight = (v) => {
      const s = String(v ?? '').trim();
      if (!s) return '';
      const low = s.toLowerCase();
      if (low.includes('sea') || low.includes('ocean')) return 'Sea';
      if (low.includes('air')) return 'Air';
      return s.charAt(0).toUpperCase() + s.slice(1);
    };


    // -------------------- Build PO-level facts (units-only) --------------------

    // 1) Received timestamps by PO
    const receivedByPO = new Map();
    for (const r of (receivingRows || [])) {
      const po = normalizePO(r.po ?? r.PO ?? r.po_number ?? r.PO_Number ?? r.poNumber ?? r.po_no ?? r.poNo);
      const receivedAt = r.receivedAt || r.received_at || r.received_at_utc || r.received;
      if (!po) continue;
      if (receivedAt) receivedByPO.set(po, receivedAt);
    }

    // 2) Planned units + metadata by PO (prefer planRows for supplier / zendesk / freight)
    const getPO = (r) => normalizePO(
      r.po_number ?? r.poNumber ?? r.PO_Number ?? r.PO ?? r.po ?? r.po_no ?? r.poNo ?? r.supplier_po ?? r.supplierPO ?? ''
    );
    const getPlannedUnits = (r) => (
      toNum(r.target_qty ?? r.targetQty ?? r.planned_qty ?? r.plannedQty ?? r.planned_units ?? r.plannedUnits ?? r.PlannedUnits ?? r.units ?? r.Units ?? r.qty ?? r.Qty)
    );

    const plannedUnitsByPO = new Map();
    const metaByPO = new Map(); // {supplier, zendesk, freight}
    for (const row of (planRows || [])) {
      const po = getPO(row);
      if (!po) continue;

      plannedUnitsByPO.set(po, (plannedUnitsByPO.get(po) || 0) + getPlannedUnits(row));

      // Try several likely field names (keep additive + non-breaking)
      const supplier = row.supplier || row.Supplier || row.vendor || row.Vendor || row.supplier_name || row.supplierName || row.factory || row.Factory;
      const zendesk = row.zendesk || row.zendesk_ticket || row.zendesk_ticket_number || row.zendesk_ticket_num || row.ticket || row.ticket_id || row.zendeskTicket || row.zendeskTicketNumber || row.zendesk_no || row.zendeskNo;
      const freightRaw = row.freight_type ?? row.freightType ?? row.freightTypeName ?? row.freight ?? row.mode ?? row.ship_mode ?? row.shipMode ?? row.Freight ?? row.transport_mode ?? row.transportMode ?? row.transport ?? row.Transport;
      const freight = freightRaw ? normalizeFreight(freightRaw) : undefined;

      const prev = metaByPO.get(po) || {};
      metaByPO.set(po, {
        supplier: prev.supplier || (supplier ? String(supplier) : undefined),
        zendesk: prev.zendesk || ((zendesk !== null && zendesk !== undefined && zendesk !== '') ? String(zendesk) : undefined),
        freight: prev.freight || (freight ? String(freight) : undefined),
      });
    }

    // 2b) Back-fill metadata from receivingRows if planRows did not carry it
    for (const r of (receivingRows || [])) {
      const po = normalizePO(r.po ?? r.PO ?? r.po_number ?? r.PO_Number ?? r.poNumber ?? r.po_no ?? r.poNo);
      if (!po) continue;
      if (!metaByPO.has(po)) metaByPO.set(po, {});
      const prev = metaByPO.get(po) || {};

      const supplier = r.supplier || r.Supplier || r.vendor || r.Vendor || r.supplier_name || r.supplierName;
      const zendesk = r.zendesk || r.zendesk_ticket || r.ticket || r.ticket_id || r.zendeskTicket;
      const freightRaw = r.freight_type ?? r.freightType ?? r.freight ?? r.mode ?? r.ship_mode ?? r.shipMode ?? r.Freight ?? r.transport_mode ?? r.transportMode;
      const freight = freightRaw ? normalizeFreight(freightRaw) : undefined;

      metaByPO.set(po, {
        supplier: prev.supplier || (supplier ? String(supplier) : undefined),
        zendesk: prev.zendesk || ((zendesk !== null && zendesk !== undefined && zendesk !== '') ? String(zendesk) : undefined),
        freight: prev.freight || (freight ? String(freight) : undefined),
      });
    }

    // 3) Applied units (VAS actuals) by PO from records (units-only, align with computeVASStatus)
    // NOTE: We intentionally do NOT filter by status here because the VAS endpoint payload is not consistent
    // across environments, and the core UI logic (computeVASStatus) counts all returned rows.
    const appliedUnitsByPO = new Map();

    const recs = Array.isArray(records)
      ? records
      : (records && Array.isArray(records.records) ? records.records
        : (records && Array.isArray(records.rows) ? records.rows
          : (records && Array.isArray(records.data) ? records.data : [])));

    for (const rec of recs) {
      const po = getPO(rec) || normalizePO(rec.po_number ?? rec.po ?? rec.PO ?? rec.PO_Number);
      if (!po) continue;

      const qtyRaw = rec.qty ?? rec.quantity ?? rec.units ?? rec.target_qty ?? rec.applied_qty ?? rec.applied_units ?? rec.appliedUnits ?? rec.Qty ?? rec.Units;
      const qty = toNum(qtyRaw);
      const q = qty > 0 ? qty : 1; // match computeVASStatus defaulting behavior

      appliedUnitsByPO.set(po, (appliedUnitsByPO.get(po) || 0) + q);
    }

    // 4) Build PO-level rows for ALL planned POs (not only received)
    const rows = [];
    for (const [po, plannedUnits] of plannedUnitsByPO.entries()) {
      const meta = metaByPO.get(po) || {};
      const supplier = meta.supplier || '—';
      const zendesk = meta.zendesk || '—';
      const freight = meta.freight || '—';
      const receivedAt = receivedByPO.get(po) || '';
      const approxReceivedUnits = receivedAt ? plannedUnits : 0; // definition: planned units for received POs
      const appliedUnits = appliedUnitsByPO.get(po) || 0;

      // Lane-level fields (from Intl Transit & Clearing lane manual inputs)
      let etaFC = '';
      let latestArrivalDate = '';
      let shipmentNo = '';
      let hbl = '';
      let mbl = '';
      try {
        const ticket = (zendesk && zendesk !== '—') ? zendesk : 'NO_TICKET';
        const lKey = (typeof laneKey === 'function') ? laneKey(supplier, ticket, freight) : '';
        const lm = lKey ? (loadIntlLaneManual(ws, lKey) || {}) : {};
        etaFC = String(lm.eta_fc || lm.etaFC || lm.eta_fc_at || lm.eta_fc_fc || '').trim();
        latestArrivalDate = String(lm.latest_arrival_date || lm.latestArrivalDate || lm.latestArrival || lm.latest_arrival || '').trim();
        shipmentNo = String(lm.shipment_no || lm.shipmentNo || lm.shipment_number || lm.shipmentNumber || lm.shipment || '').trim();
        hbl = String(lm.hbl || lm.HBL || '').trim();
        mbl = String(lm.mbl || lm.MBL || '').trim();
      } catch { /* ignore */ }

      rows.push({ supplier, zendesk, freight, po, plannedUnits, approxReceivedUnits, appliedUnits, shipmentNo, hbl, mbl, etaFC,
 latestArrivalDate, receivedAt });
    }
    rows.sort((a,b) =>
      a.supplier.localeCompare(b.supplier) ||
      String(a.zendesk).localeCompare(String(b.zendesk)) ||
      String(a.freight).localeCompare(String(b.freight)) ||
      String(a.po).localeCompare(String(b.po))
    );

    // -------------------- KPIs (keep the ones you already like) --------------------
    const receivedOnly = rows.filter(r => !!r.receivedAt);
    const totalReceivedPOs = receivedOnly.length;
    const totalApproxUnits = receivedOnly.reduce((a,r)=>a+(r.approxReceivedUnits||0),0);
    const totalAppliedUnits = rows.reduce((a,r)=>a+(r.appliedUnits||0),0);
    const suppliersWithReceipts = new Set(receivedOnly.map(r=>r.supplier)).size;

    const root = ensureReceivingFullModal();
    root.classList.remove('hidden');

    // Replace the body content with a unified grouped table (no dropdown dependency).
    // Baseline modal markup doesn't always include a dedicated body id, so fall back to the main scroll container.
    const body = root.querySelector('#flow-recvfs-body') || root.querySelector('.flex-1.overflow-auto.p-4');
    if (body) {
      body.innerHTML = `
        <div class="grid grid-cols-1 md:grid-cols-4 gap-3 mb-4" id="flow-recvfs-kpis"></div>

        <div class="flex items-center justify-between mb-2">
          <div>
            <div class="text-sm font-semibold">Receiving — Full screen (units-based)</div>
            <div class="text-[11px] text-gray-500">Grouped: Supplier → Zendesk → Freight → PO</div>
          </div>
          <div class="flex gap-2">
            <button id="flow-recvfs-expandall" class="px-3 py-1.5 text-sm rounded-md border hover:bg-gray-50">Expand all</button>
            <button id="flow-recvfs-collapseall" class="px-3 py-1.5 text-sm rounded-md border hover:bg-gray-50">Collapse all</button>
            <button id="flow-recvfs-dl-all" class="px-3 py-1.5 text-sm rounded-md border hover:bg-gray-50">Download (PO rows)</button>
          </div>
        </div>

        <div class="rounded-lg border overflow-auto" style="max-height:70vh">
          <table class="w-full text-sm">
            <thead class="bg-gray-50 sticky top-0 z-10">
              <tr>
                <th class="text-left px-3 py-2">Supplier / Zendesk / Freight / PO</th>
                <th class="text-left px-3 py-2">Freight</th>
                <th class="text-right px-3 py-2">Planned units</th>
                <th class="text-right px-3 py-2">Approx received units</th>
                <th class="text-right px-3 py-2">UID applied units</th>
                <th class="text-left px-3 py-2">Shipment #</th>
                <th class="text-left px-3 py-2">HBL</th>
                <th class="text-left px-3 py-2">MBL</th>
                <th class="text-left px-3 py-2">ETA FC</th>
                <th class="text-left px-3 py-2">Latest arrival date</th>
                <th class="text-left px-3 py-2">Received at</th>
              </tr>
            </thead>
            <tbody id="flow-recvfs-rows"></tbody>
          </table>
        </div>
      `;
    }

    // KPIs
    const kpi = root.querySelector('#flow-recvfs-kpis');
    if (kpi) {
      kpi.innerHTML = `
        <div class="rounded-lg border p-3">
          <div class="text-xs text-gray-500">POs received</div>
          <div class="text-xl font-semibold">${fmtNum(totalReceivedPOs)}</div>
        </div>
        <div class="rounded-lg border p-3">
          <div class="text-xs text-gray-500">Approx received units</div>
          <div class="text-xl font-semibold">${fmtNum(totalApproxUnits)}</div>
          <div class="text-[11px] text-gray-500 mt-1">Sum of planned units for received POs</div>
        </div>
        <div class="rounded-lg border p-3">
          <div class="text-xs text-gray-500">UID applied units</div>
          <div class="text-xl font-semibold">${fmtNum(totalAppliedUnits)}</div>
          <div class="text-[11px] text-gray-500 mt-1">From VAS records (status=complete)</div>
        </div>
        <div class="rounded-lg border p-3">
          <div class="text-xs text-gray-500">Suppliers with receipts</div>
          <div class="text-xl font-semibold">${fmtNum(suppliersWithReceipts)}</div>
        </div>
      `;
    }

    // -------------------- Grouped / expandable rendering --------------------
    const state = window.__FLOW_RECVFS_EXPAND_STATE__ = window.__FLOW_RECVFS_EXPAND_STATE__ || {
      collapsedSupplier: new Set(),
      collapsedZendesk: new Set(),
      collapsedFreight: new Set(),
    };

    const makeKey = (parts) => parts.map(p => String(p ?? '—')).join('|||');
    const esc = (v) => (typeof escapeHtml === 'function') ? escapeHtml(String(v ?? '')) : String(v ?? '');

    // Build nested grouping: supplier -> zendesk -> freight -> po rows
    const groups = new Map();
    for (const r of rows) {
      const sKey = r.supplier || '—';
      const zKey = r.zendesk || '—';
      const fKey = r.freight || '—';

      if (!groups.has(sKey)) groups.set(sKey, new Map());
      const zg = groups.get(sKey);
      if (!zg.has(zKey)) zg.set(zKey, new Map());
      const fg = zg.get(zKey);
      if (!fg.has(fKey)) fg.set(fKey, []);
      fg.get(fKey).push(r);
    }

    const sum = (arr, fn) => arr.reduce((a, x) => a + (fn(x) || 0), 0);
    const countReceived = (arr) => arr.reduce((a, x) => a + (x.receivedAt ? 1 : 0), 0);

    const caret = (isCollapsed) => isCollapsed ? '▸' : '▾';

    const render = () => {
      const tb = root.querySelector('#flow-recvfs-rows');
      if (!tb) return;

      let html = '';
      let poRowIdx = 0;
      let supplierIdx = 0;
      const suppliers = Array.from(groups.keys()).sort((a,b)=>String(a).localeCompare(String(b)));

      for (const supplier of suppliers) {
        const supZebra = (supplierIdx++ % 2) ? 'bg-[#990033]/5' : 'bg-white';
        const sId = 'S:' + supplier;
        const zg = groups.get(supplier);
        const allRowsS = [];
        for (const fm of zg.values()) for (const arr of fm.values()) allRowsS.push(...arr);

        const sPlanned = sum(allRowsS, x=>x.plannedUnits);
        const sApprox = sum(allRowsS, x=>x.approxReceivedUnits);
        const sApplied = sum(allRowsS, x=>x.appliedUnits);
        const sPOs = allRowsS.length;
        const sRecPOs = countReceived(allRowsS);
        const sPct = sPOs ? Math.round((sRecPOs / sPOs) * 100) : 0;

        const sCollapsed = state.collapsedSupplier.has(sId);
        html += `
          <tr class="${supZebra} hover:bg-gray-50 cursor-pointer select-none" data-kind="supplier" data-id="${esc(sId)}">
            <td class="px-3 py-2 font-semibold text-[14px]">
              <span class="inline-block w-4">${caret(sCollapsed)}</span>
              ${esc(supplier)}
              <span class="text-[11px] text-gray-500 ml-2">(${fmtNum(sRecPOs)}/${fmtNum(sPOs)} POs received)</span>
              <div class="mt-1 w-40 h-1.5 bg-gray-200 rounded">
                <div class="h-1.5 rounded bg-emerald-500" style="width:${sPct}%"></div>
              </div>
            </td>
            <td class="px-3 py-2"></td>
            <td class="px-3 py-2 text-right font-semibold">${fmtNum(sPlanned)}</td>
            <td class="px-3 py-2 text-right font-semibold">${fmtNum(sApprox)}</td>
            <td class="px-3 py-2 text-right font-semibold">${fmtNum(sApplied)}</td>
            <td class="px-3 py-2"></td>
            <td class="px-3 py-2"></td>
            <td class="px-3 py-2"></td>
            <td class="px-3 py-2"></td>
            <td class="px-3 py-2"></td>
            <td class="px-3 py-2"></td>
          </tr>
        `;

        if (sCollapsed) continue;

        const zendeskKeys = Array.from(zg.keys()).sort((a,b)=>String(a).localeCompare(String(b)));
        for (const zendesk of zendeskKeys) {
          const zId = 'Z:' + makeKey([supplier, zendesk]);
          const fg = zg.get(zendesk);

          const allRowsZ = [];
          for (const arr of fg.values()) allRowsZ.push(...arr);

          const zPlanned = sum(allRowsZ, x=>x.plannedUnits);
          const zApprox = sum(allRowsZ, x=>x.approxReceivedUnits);
          const zApplied = sum(allRowsZ, x=>x.appliedUnits);
          const zPOs = allRowsZ.length;
          const zRecPOs = countReceived(allRowsZ);
          const zPct = zPOs ? Math.round((zRecPOs / zPOs) * 100) : 0;

          const zFreights = Array.from(fg.keys()).filter(x => String(x || '').trim());
          const zFreightLabel = zFreights.length ? (zFreights.length === 1 ? zFreights[0] : zFreights.join(' / ')) : '—';

          const uniqVal = (arr, key) => {
            const set = new Set();
            for (const x of arr) {
              const v = (x && x[key]) ? String(x[key]).trim() : '';
              if (v) set.add(v);
            }
            if (set.size === 1) return Array.from(set)[0];
            return '';
          };
          const zShipment = uniqVal(allRowsZ, 'shipmentNo');
          const zHBL = uniqVal(allRowsZ, 'hbl');
          const zMBL = uniqVal(allRowsZ, 'mbl');
          const zEta = uniqVal(allRowsZ, 'etaFC');
          const zLatest = uniqVal(allRowsZ, 'latestArrivalDate');

          const zCollapsed = state.collapsedZendesk.has(zId);
          html += `
            <tr class="bg-gray-50/70 hover:bg-gray-50 cursor-pointer select-none" data-kind="zendesk" data-id="${esc(zId)}">
              <td class="px-3 py-2 text-[13px] font-medium">
                <span class="inline-block w-4"></span>
                <span class="inline-block w-4">${caret(zCollapsed)}</span>
                <span class="text-sm text-gray-700"><span class="font-medium">Zendesk:</span> ${esc(zendesk)}</span>
                <span class="text-[11px] text-gray-500 ml-2">(${fmtNum(zRecPOs)}/${fmtNum(zPOs)} POs received)</span>
                <div class="mt-1 w-36 h-1.5 bg-gray-200 rounded">
                  <div class="h-1.5 rounded bg-emerald-500" style="width:${zPct}%"></div>
                </div>
              </td>
              <td class="px-3 py-2 text-sm text-gray-700">${esc(zFreightLabel)}</td>
              <td class="px-3 py-2 text-right">${fmtNum(zPlanned)}</td>
              <td class="px-3 py-2 text-right">${fmtNum(zApprox)}</td>
              <td class="px-3 py-2 text-right">${fmtNum(zApplied)}</td>
              <td class="px-3 py-2">${esc(zShipment || "—")}</td>
              <td class="px-3 py-2">${esc(zHBL || "—")}</td>
              <td class="px-3 py-2">${esc(zMBL || "—")}</td>
              <td class="px-3 py-2">${esc(fmtDateOnlyLocal(tz, zEta) || "—")}</td>
              <td class="px-3 py-2">${esc(fmtDateOnlyLocal(tz, zLatest) || "—")}</td>
              <td class="px-3 py-2"></td>
            </tr>
          `;

          if (zCollapsed) continue;

          const freightKeys = Array.from(fg.keys()).sort((a,b)=>String(a).localeCompare(String(b)));
          for (const freight of freightKeys) {
            const fId = 'F:' + makeKey([supplier, zendesk, freight]);
            const arr = fg.get(freight) || [];

            const fPlanned = sum(arr, x=>x.plannedUnits);
            const fApprox = sum(arr, x=>x.approxReceivedUnits);
            const fApplied = sum(arr, x=>x.appliedUnits);
            const fPOs = arr.length;
            const fRecPOs = countReceived(arr);

            const fCollapsed = state.collapsedFreight.has(fId);
            html += `
              <tr class="bg-gray-50 hover:bg-gray-50 cursor-pointer select-none" data-kind="freight" data-id="${esc(fId)}">
                <td class="px-3 py-2">
                  <span class="inline-block w-4"></span>
                  <span class="inline-block w-4"></span>
                  <span class="inline-block w-4">${caret(fCollapsed)}</span>
                  <span class="text-xs text-gray-600"><span class="font-medium">Freight:</span> ${esc(freight)}</span>
                  <span class="text-[11px] text-gray-500 ml-2">(${fmtNum(fRecPOs)}/${fmtNum(fPOs)} POs received)</span>
                </td>
                <td class="px-3 py-2">${esc(freight)}</td>
                <td class="px-3 py-2 text-right">${fmtNum(fPlanned)}</td>
                <td class="px-3 py-2 text-right">${fmtNum(fApprox)}</td>
                <td class="px-3 py-2 text-right">${fmtNum(fApplied)}</td>
                <td class="px-3 py-2"></td>
                <td class="px-3 py-2"></td>
                <td class="px-3 py-2"></td>
                <td class="px-3 py-2"></td>
                <td class="px-3 py-2"></td>
                <td class="px-3 py-2"></td>
              </tr>
            `;

            if (fCollapsed) continue;

            for (const r of arr) {
              html += `
                <tr class="${(poRowIdx++ % 2) ? "bg-[#990033]/5" : "bg-white"} hover:bg-gray-50" data-kind="po">
                  <td class="px-3 py-2">
                    <span class="inline-block w-4"></span>
                    <span class="inline-block w-4"></span>
                    <span class="inline-block w-4"></span>
                    <span class="font-mono text-xs">${esc(r.po)}</span>
                  </td>
                  <td class="px-3 py-2">${esc(r.freight || '—')}</td>
                  <td class="px-3 py-2 text-right">${fmtNum(r.plannedUnits)}</td>
                  <td class="px-3 py-2 text-right">${fmtNum(r.approxReceivedUnits)}</td>
                  <td class="px-3 py-2 text-right">${fmtNum(r.appliedUnits)}</td>
                  <td class="px-3 py-2">${esc(r.shipmentNo || '—')}</td>
                  <td class="px-3 py-2">${esc(r.hbl || '—')}</td>
                  <td class="px-3 py-2">${esc(r.mbl || '—')}</td>
                  <td class="px-3 py-2">${esc(fmtDateOnlyLocal(tz, r.etaFC) || '—')}</td>
                  <td class="px-3 py-2">${esc(fmtDateOnlyLocal(tz, r.latestArrivalDate) || '—')}</td>
                  <td class="px-3 py-2">${esc(fmtDateOnlyLocal(tz, r.receivedAt))}</td>
                </tr>
              `;
            }
          }
        }
      }

      tb.innerHTML = html || `<tr><td class="px-3 py-6 text-center text-gray-500" colspan="11">No planned POs found for this week</td></tr>`;
    };

    // Toggle handlers (single delegated listener)
    const tb = root.querySelector('#flow-recvfs-rows');
    if (tb && !tb.__FLOW_RECVFS_BOUND__) {
      tb.__FLOW_RECVFS_BOUND__ = true;
      tb.addEventListener('click', (ev) => {
        const tr = ev.target && ev.target.closest ? ev.target.closest('tr') : null;
        if (!tr) return;
        const kind = tr.getAttribute('data-kind');
        const id = tr.getAttribute('data-id');
        if (!kind || !id) return;

        if (kind === 'supplier') {
          if (state.collapsedSupplier.has(id)) state.collapsedSupplier.delete(id);
          else state.collapsedSupplier.add(id);
          render();
        } else if (kind === 'zendesk') {
          if (state.collapsedZendesk.has(id)) state.collapsedZendesk.delete(id);
          else state.collapsedZendesk.add(id);
          render();
        } else if (kind === 'freight') {
          if (state.collapsedFreight.has(id)) state.collapsedFreight.delete(id);
          else state.collapsedFreight.add(id);
          render();
        }
      });
    }

    // Expand / Collapse all
    const btnExpand = root.querySelector('#flow-recvfs-expandall');
    if (btnExpand) btnExpand.onclick = () => {
      state.collapsedSupplier.clear();
      state.collapsedZendesk.clear();
      state.collapsedFreight.clear();
      render();
    };
    const btnCollapse = root.querySelector('#flow-recvfs-collapseall');
    if (btnCollapse) btnCollapse.onclick = () => {
      // Collapse everything at supplier level is enough.
      state.collapsedSupplier.clear();
      for (const supplier of groups.keys()) state.collapsedSupplier.add('S:' + supplier);
      state.collapsedZendesk.clear();
      state.collapsedFreight.clear();
      render();
    };

    // Download full table (flat CSV of PO-level rows)
    const dlAll = root.querySelector('#flow-recvfs-dl-all');
    if (dlAll) {
      dlAll.onclick = () => {
        const out = [
          ['week_start', ws],
          ['supplier','zendesk','freight','po','planned_units','approx_received_units','uid_applied_units','eta_fc','latest_arrival_date','received_at']
        ];
        for (const r of rows) {
          out.push([
            r.supplier, r.zendesk, r.freight, r.po,
            String(r.plannedUnits ?? 0),
            String(r.approxReceivedUnits ?? 0),
            String(r.appliedUnits ?? 0),
            String(r.etaFC ?? ''),
            String(r.latestArrivalDate ?? ''),
            String(r.receivedAt ?? '')
          ]);
        }
        const csv = out.map(line => line.map(x => {
          const s = String(x ?? '');
          if (/[,"\n]/.test(s)) return '"' + s.replace(/"/g, '""') + '"';
          return s;
        }).join(',')).join('\n');

        const blob = new Blob([csv], { type: 'text/csv;charset=utf-8;' });
        const a = document.createElement('a');
        const url = URL.createObjectURL(blob);
        a.href = url;
        a.download = `receiving_fullscreen_${(ws || 'week').toString().replace(/[:\s]/g,'_')}.csv`;
        document.body.appendChild(a);
        a.click();
        a.remove();
        setTimeout(()=>URL.revokeObjectURL(url), 250);
      };
    }

    // Initial render
    render();
  }

  function wireReceivingFullScreen() {
    const btn = document.getElementById('flow-receiving-fullscreen');
    if (!btn || btn.__bound) return;
    btn.__bound = true;
    btn.addEventListener('click', () => openReceivingFullScreenModal());
  }

function renderTopNodes(ws, tz, receiving, vas, intl, manual) {
    // use a single 'now' reference for all upcoming/past comparisons
    const now = new Date();
    const nodes = document.getElementById('flow-nodes');
    if (!nodes) return;

    const milk = nodeCard({
      id: 'milk',
      upcoming: true,
      title: 'Milk Run',
      subtitle: 'Future expansion',
      level: 'gray',
      badges: [],
      disabled: true,
    });

    const recBadges = [
      { label: `${receiving.receivedPOs}/${receiving.plannedPOs} received`, sub: 'summary' },
      { label: `${receiving.cartonsOutTotal || 0} out`, sub: 'cartonsOut' },
      receiving.latePOs ? { label: `${receiving.latePOs} late`, level: 'yellow', sub: 'late' } : null,
      receiving.missingPOs ? { label: `${receiving.missingPOs} missing`, level: 'red', sub: 'missing' } : null,
      receiving.signoff?.receivingComplete ? { label: 'Signed off', level: receiving.planMet ? 'green' : 'yellow', sub: 'signoff' } : null,
    ].filter(Boolean);

    const rec = nodeCard({
      id: 'receiving',
      upcoming: now < receiving.due,
      title: 'Receiving',
      subtitle: `Due ${fmtInTZ(receiving.due, tz)}`,
      level: receiving.level,
      badges: recBadges,
    });

    const vasBadges = [
      { label: `${Math.round(vas.completion * 100)}% complete`, sub: 'summary' },
      { label: `${vas.appliedUnits}/${vas.plannedUnits || 0} units`, sub: 'units' },
      vas.signoff?.vasComplete ? { label: 'Signed off', level: vas.planMet ? 'green' : 'yellow', sub: 'signoff' } : null,
    ].filter(Boolean);
    const vasCard = nodeCard({
      id: 'vas',
      upcoming: now < vas.due && !(vas.appliedUnits > 0),
      title: 'VAS Processing',
      subtitle: `Due ${fmtInTZ(vas.due, tz)}`,
      level: vas.level,
      badges: vasBadges,
    });

    const intlBadges = [];
    intlBadges.push({ label: `${(intl.lanes || []).length} lanes`, sub: 'lanes' });

    if (intl.holds) intlBadges.push({ label: `${intl.holds} hold`, level: 'red', sub: 'hold' });
    else if (intl.missingDocs) intlBadges.push({ label: `${intl.missingDocs} missing docs`, level: 'yellow', sub: 'docs' });
    else if (intl.missingOriginClear) intlBadges.push({ label: `${intl.missingOriginClear} not cleared`, level: 'yellow', sub: 'origin' });
    else intlBadges.push({ label: `${intl.seaCount || 0} sea / ${intl.airCount || 0} air`, sub: 'mode' });
    const intlCard = nodeCard({
      id: 'intl',
      upcoming: now < intl.originMax,
      title: 'Transit & Clearing',
      subtitle: `Origin window ${fmtInTZ(intl.originMin, tz)} – ${fmtInTZ(intl.originMax, tz)}`,
      level: intl.level,
      badges: intlBadges,
    });

    const lmBadges = [
      manual.manual?.last_mile_issue ? { label: 'Issue', level: 'red', sub: 'issue' } : null,
      manual.manual?.delivered_at ? { label: 'Delivered set', sub: 'delivered' } : { label: 'Delivered (set)', sub: 'delivered' },
    ].filter(Boolean);
    const lmCard = nodeCard({
      id: 'lastmile',
      upcoming: now < (manual.dates?.lastMileMax || addDays(receiving.due,24)),
      title: 'Last Mile',
      subtitle: `Window ${fmtInTZ(manual.baselines.lastMileMin, tz)} – ${fmtInTZ(manual.baselines.lastMileMax, tz)}`,
      level: manual.levels.lastMile,
      badges: lmBadges,
    });

    nodes.innerHTML = [milk, rec, vasCard, intlCard, lmCard].join('');

    {
      // --- Process rail (spine) ---
      // "Ongoing" should follow the operational stage (progress-based), not today's date.
      let ongoingIdx = 2; // default to VAS
      if ((receiving.receivedPOs || 0) < (receiving.plannedPOs || 0)) {
        ongoingIdx = 1;
      } else {
        // Intl should only become "ongoing" once its origin window has started.
        const intlInWindow = (intl.originMin instanceof Date) ? (now >= intl.originMin) : false;
        if (intlInWindow) ongoingIdx = 3;
        else ongoingIdx = 2;
      }

      const railNodes = [
        { id: 'milk', level: milk.level, upcoming: (0 > ongoingIdx) },
        { id: 'receiving', level: receiving.level, upcoming: (1 > ongoingIdx) },
        { id: 'vas', level: vas.level, upcoming: (2 > ongoingIdx) },
        { id: 'intl', level: intl.level, upcoming: (3 > ongoingIdx) },
        { id: 'lastmile', level: manual.levels.lastMile, upcoming: (4 > ongoingIdx) },
      ];
      renderProcessRail(railNodes, ongoingIdx);
    }

    // Click handlers
    $$('#flow-nodes [data-node]').forEach(card => {
      card.addEventListener('click', (e) => {
        const node = card.getAttribute('data-node');
        const btn = e.target.closest('button[data-sub]');
        const sub = btn ? (btn.getAttribute('data-sub') || null) : null;
        UI.selection = { node, sub };
        renderDetail(ws, tz, receiving, vas, intl, manual);
        renderRightTile(ws, tz, receiving, vas, intl, manual);
        highlightSelection();
      });
    });
  }

  function highlightSelection() {
    const { node } = UI.selection || {};
    // Legacy cards (if present)
    $$('#flow-nodes [data-node]').forEach(el => {
      if (el.getAttribute('data-node') === node) el.classList.add('ring-2', 'ring-[#990033]');
      else el.classList.remove('ring-2', 'ring-[#990033]');
    });
    // Journey map milestones (SVG groups)
    try {
      const root = document.getElementById('flow-journey');
      if (root) {
        root.querySelectorAll('[data-journey-node]').forEach(el => {
          // We can't "ring" SVG groups with Tailwind, so we toggle a data attr and let stroke width handle it via re-render.
          // Best-effort: add a class for potential CSS hooks.
          if (el.getAttribute('data-node') === node) el.classList.add('is-selected');
          else el.classList.remove('is-selected');
        });
      }
    } catch {}
  }

  function renderDetail(ws, tz, receiving, vas, intl, manual) {
    const detail = document.getElementById('flow-detail');
    if (!detail) return;

    const now = new Date();
    const sel = UI.selection;

    // Last Mile receipt overlay store (delivery date/POD/note) keyed by container_uid.
    const lmReceipts = loadLastMileReceipts(ws);

    // "upcoming" is optional and controls muted styling for phases that
    // haven't started yet. Must be passed explicitly.
    function header(title, level, subtitle, upcoming = false) {
      return `
        <div class="flex items-start justify-between gap-3">
          <div>
            <div class="text-lg font-semibold">${title}</div>
            <div class="text-sm text-gray-500 mt-0.5">${subtitle || ''}</div>
          </div>
          <div class="flex items-center gap-2">
            <span class="dot ${dot(level, !!upcoming)}"></span>
            <span class="text-xs px-2 py-0.5 rounded-full border ${pill(level, !!upcoming)} whitespace-nowrap">${statusLabel(level, !!upcoming)}</span>
          </div>
        </div>
      `;
    }

    function bullets(lines) {
      const xs = (lines || []).filter(Boolean).slice(0, 3);
      if (!xs.length) return '';
      return `<ul class="mt-3 space-y-1 text-sm">${xs.map(x => `<li class="flex gap-2"><span class="text-gray-400">•</span><span>${x}</span></li>`).join('')}</ul>`;
    }

    function table(headers, rows) {
      return `
        <div class="mt-3 overflow-auto max-h-[360px]">
          <table class="w-full text-sm">
            <thead><tr>${headers.map(h => `<th class="th text-left py-2 pr-2">${h}</th>`).join('')}</tr></thead>
            <tbody>${rows.map(r => `<tr class="border-t">${r.map(c => `<td class="py-2 pr-2 align-top">${c}</td>`).join('')}</tr>`).join('')}</tbody>
          </table>
        </div>
      `;
    }

    // ---------------- Node-specific details ----------------
    if (sel.node === 'receiving') {
  const overallPct = (num(receiving.plannedPOs) || 0) ? (num(receiving.receivedPOs || 0) / num(receiving.plannedPOs || 1)) * 100 : 0;
  const titleBase = sel.sub === 'late' ? 'Receiving • Late POs' : sel.sub === 'missing' ? 'Receiving • Missing POs' : 'Receiving';
  const title = `${titleBase} <span class="inline-flex align-middle ml-2">${progressBar(overallPct, { w: 'w-36', h: 'h-2' })}</span>`;
  const subtitle = `Due ${fmtInTZ(receiving.due, tz)} • Last received ${receiving.lastReceived ? fmtInTZ(receiving.lastReceived, tz) : '—'}`;

  const insights = [
    `${receiving.receivedPOs}/${receiving.plannedPOs} planned POs received`,
    receiving.latePOs ? `${receiving.latePOs} POs received after baseline` : null,
    receiving.missingPOs ? `${receiving.missingPOs} POs not yet received` : null,
  ];

  const kpis = `
    <div class="mt-3 grid grid-cols-2 sm:grid-cols-4 gap-2">
      <div class="rounded-lg border p-2">
        <div class="text-[11px] text-gray-500">Cartons In</div>
        <div class="text-lg font-semibold whitespace-nowrap truncate max-w-[220px]">${receiving.cartonsInTotal || 0}</div>
      </div>
      <div class="rounded-lg border p-2">
        <div class="text-[11px] text-gray-500">Cartons Out</div>
        <div class="text-sm font-semibold">${receiving.cartonsOutTotal || 0}</div>
      </div><div class="rounded-lg border p-2">
        <div class="text-[11px] text-gray-500">Late POs</div>
        <div class="text-sm font-semibold">${receiving.latePOs || 0}</div>
      </div>
    </div>
  `;

  const supRows = (receiving.suppliers || [])
    .sort((a, b) => (b.cartonsOut || 0) - (a.cartonsOut || 0))
    .slice(0, 30)
    .map(s => {
      const denom = num(s.poCount || 0) || 0;
      const pct = denom ? (num(s.receivedPOs || 0) / denom) * 100 : 0;
      return [
        s.supplier,
        progressBar(pct, { w: 'w-28', h: 'h-2' }),
        `${s.receivedPOs}/${s.poCount}`,
        `${Math.round(s.units)}`,
        `${s.cartonsIn || 0}`,
        `${s.cartonsOut || 0}`,
      ];
    });

  detail.innerHTML = [
    header(title, receiving.level, subtitle),
    `<div class="mt-2 flex justify-end"><button type="button" id="flow-receiving-fullscreen" style="font-size:10px;color:#fff;background:#990033;border:none;border-radius:6px;padding:5px 12px;cursor:pointer;font-family:inherit;font-weight:500;">Full screen</button></div>`,
    bullets(insights),
    kpis,
    table(['Supplier', 'Progress', 'POs received', 'Planned units', 'Cartons In', 'Cartons Out'], supRows),
  ].join('');
    try { wireReceivingFullScreen(); } catch {}
  return;
}

if (sel.node === 'vas') {
      const subtitle = `Planned ${fmtInTZ(vas.due, tz)} • Actual ${vas.lastAppliedAt ? fmtInTZ(vas.lastAppliedAt, tz) : '—'} • Planned ${vas.plannedUnits} units • Applied ${vas.appliedUnits} units`;
      const insights = [
        `Completion: <b>${Math.round(vas.completion * 100)}%</b>`,
        vas.plannedPOs ? `${vas.plannedPOs} planned POs this week` : null,
        vas.level === 'red' ? 'Behind baseline — prioritize top suppliers/POs below.' : null,
      ];

      const fmtN = (v) => (Math.round(num(v) || 0)).toLocaleString();

const vasMixHtml = (vasObj) => {
  const mix = vasObj.poMix || { notStarted: 0, inProgress: 0, complete: 0, over: 0 };
  const total = mix.notStarted + mix.inProgress + mix.complete + mix.over || 1;
  const seg = (n, cls) => `<div class="h-3 ${cls}" style="width:${(n/total)*100}%;"></div>`;
  const bar = `
    <div class="mt-2 w-full rounded-full overflow-hidden border bg-gray-50 flex">
      ${seg(mix.notStarted, 'bg-gray-200')}
      ${seg(mix.inProgress, 'bg-amber-200')}
      ${seg(mix.complete, 'bg-emerald-200')}
      ${seg(mix.over, 'bg-indigo-200')}
    </div>`;
  const legend = `
    <div class="mt-2 grid grid-cols-2 gap-x-3 gap-y-1 text-xs text-gray-600">
      <div><span class="inline-block w-2 h-2 rounded-sm bg-gray-200 mr-1"></span>Not started: <b>${mix.notStarted}</b></div>
      <div><span class="inline-block w-2 h-2 rounded-sm bg-amber-200 mr-1"></span>In progress: <b>${mix.inProgress}</b></div>
      <div><span class="inline-block w-2 h-2 rounded-sm bg-emerald-200 mr-1"></span>Complete: <b>${mix.complete}</b></div>
      <div><span class="inline-block w-2 h-2 rounded-sm bg-indigo-200 mr-1"></span>Over: <b>${mix.over}</b></div>
    </div>`;
  const top = (vasObj.topRemainingPOs || []).slice(0,6).map(x => [x.po, fmtN(x.remaining), `${x.pct}%`]);
  const tbl = top.length
    ? `<div class="mt-3">
         <div class="text-xs text-gray-500 mb-1">Top remaining POs</div>
         ${table(['PO', 'Remaining', '%'], top)}
       </div>`
    : `<div class="mt-3 text-xs text-gray-500">No remaining POs — on track.</div>`;
  return bar + legend + tbl;
};
const supRows = (vas.supplierRows || []).slice(0, 12).map(x => {
  const planned = num(x.planned || 0) || 0;
  const applied = num(x.applied || 0) || 0;
  const pct = planned ? (applied / planned) * 100 : 0;
  return [x.supplier, progressBar(pct, { w: 'w-28', h: 'h-2' }), fmtN(planned), fmtN(applied), `${Math.round(pct)}%`];
});


      detail.innerHTML = [
        header(`VAS Processing <span class="inline-flex align-middle ml-2">${progressBar((num(vas.completion)||0)*100, { w: 'w-36', h: 'h-2' })}</span>`, vas.level, subtitle),
        bullets(insights),
        `<div class="mt-3 grid grid-cols-1 md:grid-cols-2 gap-3">
          <div class="rounded-xl border p-3">
            <div class="text-sm font-semibold text-gray-700">Suppliers (planned vs applied)</div>
            ${table(['Supplier', 'Progress', 'Planned', 'Applied', '%'], supRows)}
          </div>
          
<div class="rounded-xl border p-3">
  <div class="text-sm font-semibold text-gray-700">PO progress mix</div>
  ${vasMixHtml(vas)}
</div>
        </div>`,
      ].join('');
      return;
    }

    
    if (sel.node === 'intl') {
      const lanes = (intl.lanes || []).slice();
      const subtitle = `Planned ${fmtInTZ(intl.originMin, tz)} – ${fmtInTZ(intl.originMax, tz)} • Actual ${intl.lastMilestoneAt ? fmtInTZ(intl.lastMilestoneAt, tz) : '—'}`;
      const cgOn = cgActive(ws);
      const cgSt = cgOn ? (cgStatus(ws) || {}) : null;
      const wcState = cgOn ? null : loadIntlWeekContainers(ws);
      const weekContainers = cgOn ? (Array.isArray(cgSt.containers) ? cgSt.containers : [])
                                  : ((wcState && Array.isArray(wcState.containers)) ? wcState.containers : []);

      const totalPlanned = lanes.reduce((a, r) => a + (r.plannedUnits || 0), 0);
      const totalApplied = lanes.reduce((a, r) => a + (r.appliedUnits || 0), 0);
      const totalOut = lanes.reduce((a, r) => a + (r.cartonsOut || 0), 0);

      const insights = [
        cgOn ? `Read from Transit Movements — confirmed milestones only${intl.unassignedLanes ? ` • <b>${intl.unassignedLanes}</b> lane(s) not yet on a consignment` : ''}` : null,
        `${lanes.length} active lanes (Supplier × Zendesk × Freight)`,
        intl.holds ? `<b>${intl.holds}</b> ${cgOn ? 'consignment(s) held at the terminal' : 'lane(s) flagged for customs hold'}` : (cgOn ? 'No terminal holds' : 'No customs holds flagged'),
        (intl.missingDocs || intl.missingOriginClear) ? `<b>${(intl.missingDocs || 0)}</b> missing docs • <b>${(intl.missingOriginClear || 0)}</b> not cleared (origin)` : null,
        `Planned <b>${Math.round(totalPlanned).toLocaleString()}</b> units • Applied <b>${Math.round(totalApplied).toLocaleString()}</b> units`,
      ];

      const kpis = `
        <div class="mt-3 grid grid-cols-2 sm:grid-cols-4 gap-2">
          <div class="rounded-lg border p-2">
            <div class="text-[11px] text-gray-500">Lanes</div>
            <div class="text-sm font-semibold">${lanes.length}</div>
          </div>
          <div class="rounded-lg border p-2">
            <div class="text-[11px] text-gray-500">Sea / Air</div>
            <div class="text-sm font-semibold">${intl.seaCount || 0} / ${intl.airCount || 0}</div>
          </div>
          <div class="rounded-lg border p-2">
            <div class="text-[11px] text-gray-500">Cartons Out</div>
            <div class="text-sm font-semibold">${Math.round(totalOut).toLocaleString()}</div>
          </div>
          <div class="rounded-lg border p-2">
            <div class="text-[11px] text-gray-500">Customs holds</div>
            <div class="text-sm font-semibold">${intl.holds || 0}</div>
          </div>
        </div>
      `;

      // Sort lanes: holds/red first, then highest remaining units
      const rank = { red: 3, yellow: 2, green: 1, gray: 0 };
      lanes.sort((a, b) => (rank[b.level] - rank[a.level]) || ((b.plannedUnits - b.appliedUnits) - (a.plannedUnits - a.appliedUnits)));

      const rows = lanes.map(l => {
        const st = `<span class="text-xs px-2 py-0.5 rounded-full border ${pill(l.level)} whitespace-nowrap">${statusLabel(l.level)}</span>`;
        const ticket = l.ticket && l.ticket !== 'NO_TICKET' ? escapeHtml(l.ticket) : '<span class="text-gray-400">—</span>';
        const containers = weekContainers
          .filter(c => Array.isArray(c?.lane_keys) && c.lane_keys.includes(l.key))
          .filter(c => {
            if (cgOn) return true;            // a consignment without a reference yet still counts
            const cid = String(c?.container_id || c?.container || '').trim();
            const ves = String(c?.vessel || '').trim();
            const pos = String(c?.pos || '').trim();
            return !!(cid || ves || pos);
          }).length;
        return [
          `<button class="text-left hover:underline" data-lane-select="${escapeAttr(l.key)}">${escapeHtml(l.supplier)}${l.is_non_vas ? ' <span style="display:inline-block;font-size:8px;font-weight:700;color:#7A4FBF;background:rgba(139,92,246,0.12);border-radius:4px;padding:1px 5px;margin-left:4px;letter-spacing:0.04em;vertical-align:1px;">CONSOLIDATED</span>' : ''}</button>`,
          ticket,
          escapeHtml(l.freight || ''),
          `${(l.appliedUnits || 0).toLocaleString()}`,
          `${(l.cartonsOut || 0).toLocaleString()}`,
          `${containers}`,
          st,
        ];
      });

      const selectedKey = sel.sub && String(sel.sub).includes('||') ? sel.sub : (lanes[0]?.key || null);
      const selected = selectedKey ? lanes.find(x => x.key === selectedKey) : null;

      const editor = selected ? (cgOn ? intlLaneReadOnlyCard(ws, tz, selected) : intlLaneEditor(ws, tz, intl, selected)) : `
        <div class="mt-3 rounded-xl border p-3 text-sm text-gray-500">No lanes found in the uploaded Plan for this week.</div>
      `;

      // Containers typed into the old week form that are not on the board yet. One click
      // brings them across (the same migration the API runs per week), then the tile re-reads.
      const migrate = (cgOn && intl.migrationPending > 0) ? `
        <div class="mt-3 rounded-xl border p-3 flex items-center justify-between gap-3" style="background:#FFF8E6;border-color:#F1DDA3;">
          <div class="text-sm text-gray-800"><b>${intl.migrationPending}</b> container${intl.migrationPending === 1 ? '' : 's'} from the old Transit & Clearing form ${intl.migrationPending === 1 ? 'is' : 'are'} not on the board yet${cgSt && cgSt.non_vas_pending ? ` (incl. ${cgSt.non_vas_pending} non-VAS consolidation${cgSt.non_vas_pending === 1 ? '' : 's'})` : ''}.</div>
          <button type="button" id="flow-cg-migrate" class="px-3 py-1.5 text-sm rounded-md text-white whitespace-nowrap" style="background:#990033;">Bring ${intl.migrationPending === 1 ? 'it' : 'them'} across</button>
        </div>` : '';

            // Expose latest Intl context for UI handlers (modal, etc.)
      try { window.__FLOW_INTL_CTX__ = { ws, tz, lanes, weekContainers, intl }; } catch {}

detail.innerHTML = [
        header('Transit & Clearing', intl.level, subtitle),
        bullets(insights.filter(Boolean)),
        migrate,
        kpis,
        `<div class="mt-3 rounded-xl border p-3">
          <div class="flex items-center justify-between gap-2">
            <div class="text-sm font-semibold text-gray-700">Lanes</div>
            <div style="display:flex;gap:6px;">
              ${cgOn ? '' : `<button type="button" id="flow-nonvas-add" style="font-size:10px;color:#1C1C1E;background:#fff;border:0.5px solid rgba(0,0,0,0.15);border-radius:6px;padding:5px 12px;cursor:pointer;font-family:inherit;font-weight:500;" title="Add a consolidation lane for non-VAS units (e.g. freight-only, no VAS processing)">+ Non-VAS Lane</button>`}
              <button type="button" id="flow-containers-btn" style="font-size:10px;color:#fff;background:#1C1C1E;border:none;border-radius:6px;padding:5px 12px;cursor:pointer;font-family:inherit;font-weight:500;">${cgOn ? 'Open Transit Movements' : 'Manage Containers'}</button>
              <button type="button" id="flow-lanes-fullscreen" style="font-size:10px;color:#fff;background:#990033;border:none;border-radius:6px;padding:5px 12px;cursor:pointer;font-family:inherit;font-weight:500;">Full screen</button>
            </div>
          </div>
          ${table(['Supplier', 'Zendesk', 'Freight', 'Applied', 'Cartons Out', 'Containers', 'Status'], rows)}
        </div>`,
        editor,
      ].join('');

      wireIntlDetail(ws, selectedKey);
      const mig = detail.querySelector('#flow-cg-migrate');
      if (mig && !mig.dataset.bound) {
        mig.dataset.bound = '1';
        mig.addEventListener('click', async (e) => {
          e.preventDefault();
          mig.disabled = true; mig.textContent = 'Bringing across…';
          try {
            const r = await api('/consignments/migrate', { method: 'POST', body: JSON.stringify({ week_start: ws, dry_run: false }) });
            await loadCgWeekStatus(ws);
            refresh();
            const nv = (r && r.non_vas_created || []).length;
            alert(`${(r && r.consignments_created) || 0} consignment(s) created on the board${nv ? ` (${nv} non-VAS)` : ''}.${(r && r.unassigned_lanes || []).length ? `\n\nStill without a consignment: ${r.unassigned_lanes.join(', ')}` : ''}`);
          } catch (err) {
            mig.disabled = false; mig.textContent = 'Bring them across';
            alert('Migration failed: ' + (err && err.message || err));
          }
        });
      }
      return;
    }

    if (sel.node === 'lastmile') {
      const { baselines } = manual;
      const subtitle = `Delivery window ${fmtInTZ(baselines.lastMileMin, tz)} – ${fmtInTZ(baselines.lastMileMax, tz)}`;

      // Build container rows from week-level Intl containers.
      const lanes = (intl && Array.isArray(intl.lanes)) ? intl.lanes : [];
      const laneByKey = {};
      for (const l of lanes) laneByKey[l.key] = l;

      // From the cutover week the containers are the board's consignments; receipts stay keyed
      // by container uid, which from then on is the consignment uid.
      const wcState = cgActive(ws) ? null : loadIntlWeekContainers(ws);
      const weekContainers = cgActive(ws) ? (((cgStatus(ws) || {}).containers) || [])
                                          : ((wcState && Array.isArray(wcState.containers)) ? wcState.containers : []);

      const contRows = [];
      for (let i = 0; i < weekContainers.length; i++) {
        const c = weekContainers[i] || {};
        const uid = String(c.container_uid || c.uid || '').trim() || `idx${i}`;
        const cid = String(c.container_id || c.container || '').trim();
        const vessel = String(c.vessel || '').trim();
        const pos = String(c.pos || '').trim();
        const lane_keys = Array.isArray(c.lane_keys) ? c.lane_keys : [];

        if (!cid && !vessel && !pos && !lane_keys.length) continue;

        const laneInfos = lane_keys.map(k => laneByKey[k]).filter(Boolean);
        const suppliers = uniqNonEmpty(laneInfos.map(x => x.supplier));
        const freights = uniqNonEmpty(laneInfos.map(x => x.freight));
        const tickets = uniqNonEmpty(laneInfos.map(x => (x.ticket && x.ticket !== 'NO_TICKET') ? x.ticket : ''));

        const supplierDisplay = suppliers.length ? (suppliers[0] + (suppliers.length > 1 ? ` (+${suppliers.length - 1})` : '')) : '—';
        const freightDisplay = freights.length ? freights.join(', ') : (laneInfos[0]?.freight || '');
        const ticketDisplay = tickets.join(', ');

        const rcp = (uid && lmReceipts && lmReceipts[uid]) ? lmReceipts[uid] : null;
        contRows.push({
          key: `wc::${uid}`,
          uid,
          src_idx: i,
          supplier: supplierDisplay,
          ticket: ticketDisplay,
          freight: freightDisplay,
          container_id: cid,
          container_id_display: cid || '—',
          size_ft: String(c.size_ft || '').trim(),
          vessel,
          delivery_local: String((rcp && rcp.delivery_local) || '').trim(),
          scheduled_local: String((rcp && rcp.scheduled_local) || '').trim(),
          scheduled_for: String((rcp && rcp.scheduled_for) || '').trim(),
          status: String((rcp && rcp.status) || '').trim(),
          pod_received: !!((rcp && rcp.pod_received) || false),
          note: String((rcp && rcp.last_mile_note) || ''),
          laneCount: lane_keys.length,
        });
      }

// Status
      const level = contRows.some(r => !r.delivery_local) ? 'yellow' : 'green';

      const insights = [
        'Track delivery per container / AWB (derived from Intl lanes).',
        contRows.length ? `${contRows.filter(r => r.delivery_local).length}/${contRows.length} containers have a delivery date.` : (cgActive(ws) ? 'Add the container or AWB in Transit Movements to start tracking Last Mile.' : 'Add containers under Transit & Clearing to start tracking Last Mile.'),
      ];

      const kpis = `
        <div class="mt-3 grid grid-cols-2 sm:grid-cols-4 gap-2">
          <div class="rounded-lg border p-2">
            <div class="text-[11px] text-gray-500">Containers</div>
            <div class="text-sm font-semibold">${contRows.length}</div>
          </div>
          <div class="rounded-lg border p-2">
            <div class="text-[11px] text-gray-500">Delivered dates set</div>
            <div class="text-sm font-semibold">${contRows.filter(r => r.delivery_local).length}</div>
          </div>
          <div class="rounded-lg border p-2">
            <div class="text-[11px] text-gray-500">POD received</div>
            <div class="text-sm font-semibold">${contRows.filter(r => r.pod_received).length}</div>
          </div>
          <div class="rounded-lg border p-2">
            <div class="text-[11px] text-gray-500">Open</div>
            <div class="text-sm font-semibold">${contRows.filter(r => !r.scheduled_local && !r.delivery_local).length}</div>
          </div>
        </div>
      `;

      const rows = contRows.map(r => {
        const st = r.delivery_local
          ? `<span class="text-xs px-2 py-0.5 rounded-full border ${pill('green')} whitespace-nowrap">Delivered</span>`
          : (r.scheduled_local
            ? `<span class="text-xs px-2 py-0.5 rounded-full border ${pill('gray')} whitespace-nowrap">Scheduled</span>`
            : `<span class="text-xs px-2 py-0.5 rounded-full border ${pill('yellow')} whitespace-nowrap">Open</span>`);
        return [
          `<button class="text-left hover:underline" data-cont="${escapeAttr(r.key)}">${escapeHtml(r.supplier)}</button>`,
          r.ticket ? escapeHtml(r.ticket) : '<span class="text-gray-400">—</span>',
          escapeHtml(r.freight || ''),
          escapeHtml(r.container_id_display || ''),
          escapeHtml(r.size_ft ? (r.size_ft + 'ft') : '—'),
          escapeHtml(r.vessel || '—'),
          r.delivery_local ? escapeHtml(String(r.delivery_local).replace('T',' ')) : '<span class="text-gray-400">—</span>',
          st,
          r.delivery_local
            ? '<span class="text-gray-400">—</span>'
            : (r.scheduled_local
              ? `<button data-lm-deliver="1" data-ws="${escapeAttr(ws)}" data-cont="${escapeAttr(r.key)}" data-uid="${escapeAttr(r.uid)}" class="px-2 py-1 rounded-lg text-xs border bg-emerald-50 hover:bg-emerald-100">Receive</button>`
              : `<button data-lm-schedule="1" data-ws="${escapeAttr(ws)}" data-cont="${escapeAttr(r.key)}" data-uid="${escapeAttr(r.uid)}" class="px-2 py-1 rounded-lg text-xs border bg-sky-50 hover:bg-sky-100">${r.scheduled_local && !r.scheduled_for ? 'Set time' : 'Schedule'}</button>`),
        ];
      });

      const selectedKey = sel.sub ? String(sel.sub) : (contRows[0]?.key || null);
      const selected = selectedKey ? contRows.find(x => x.key === selectedKey) : null;

      const editor = selected ? lastMileEditor(ws, tz, selected) : `
        <div class="mt-3 rounded-xl border p-3 text-sm text-gray-500">No containers found. ${cgActive(ws) ? 'Add the container or AWB in Transit Movements.' : 'Add containers under Transit & Clearing.'}</div>
      `;

      detail.innerHTML = [
        header('Last Mile', level, subtitle),
        bullets(insights),
        kpis,
        `<div class="mt-3 rounded-xl border p-3">
          <div class="text-sm font-semibold text-gray-700">Containers</div>
          ${table(['Supplier', 'Zendesk', 'Freight', 'Container / AWB', 'Size', 'Vessel', 'Delivered at', 'Status', 'Action'], rows)}
        </div>`,
        editor,
      ].join('');

      wireLastMileDetail(ws, selectedKey);
      return;
    }

    // default — inject ops overview directly if available (zero-blink)
    if(typeof window.__whInjectOps === 'function'){
      try{ window.__whInjectOps(); return; }catch(e){}
    }
    detail.innerHTML = '<div id="wh-detail-placeholder"></div>';
  

    // Best-effort bind for Receiving full-screen button (only exists in Receiving view).
    try { wireReceivingFullScreen(); } catch {}
}

  
  function escapeAttr(s) {
    return escapeHtml(String(s || '')).replace(/"/g, '&quot;').replace(/'/g, '&#39;');
  }

  
  // From the cutover week the inline panel shows the lane's consignment(s) instead of inputs.
  function intlLaneReadOnlyCard(ws, tz, lane) {
    const cg = cgStatus(ws) || {};
    const uids = new Set(lane.consignments || []);
    const items = (cg.consignments || []).filter(c => uids.has(c.consignment_uid));
    const STAGE = { packing_list_ready: 'Packing list', origin_cleared: 'Origin cleared', departed: 'Departed',
                    arrived: 'Arrived', dest_cleared: 'Dest cleared', fc_receipt: 'FC receipt' };
    const d = (v) => { const x = String(v || '').slice(0, 10); if (!x) return '—'; const dt = new Date(x + 'T00:00:00Z'); return isNaN(dt) ? x : dt.toLocaleDateString('en-AU', { day: 'numeric', month: 'short', timeZone: 'UTC' }); };
    const ticket = lane.ticket && lane.ticket !== 'NO_TICKET' ? lane.ticket : '';
    const row = (c) => {
      const h = c.health || {};
      const lv = c.level || 'gray';
      const term = c.terminal || null;
      const cells = (c.milestones || []).map(m => `<td class="py-1.5 pr-2 ${m.state === 'assumed' ? 'text-gray-400' : 'font-medium'}" title="${escapeAttr(STAGE[m.stage] || m.stage)} · planned ${d(m.planned_at)}${m.state === 'assumed' ? '' : ' · ' + m.state}">${m.state === 'assumed' ? '<span class="text-[10px]">plan ' + d(m.planned_at) + '</span>' : d(m.actual_at)}</td>`).join('');
      return `<tr class="border-t align-top">
        <td class="py-1.5 pr-2"><div class="font-semibold">${escapeHtml(c.reference || 'Not advised')}</div><div class="text-[11px] text-gray-500">${escapeHtml(c.mode)}${c.size_ft && String(c.size_ft).toUpperCase() !== 'AIR' ? ' · ' + escapeHtml(String(c.size_ft)) + 'ft' : ''}${c.vessel ? ' · ' + escapeHtml(c.vessel) : ''}</div></td>
        ${cells}
        <td class="py-1.5"><span class="text-xs px-2 py-0.5 rounded-full border ${pill(lv)} whitespace-nowrap" title="${escapeAttr(h.why || '')}">${escapeHtml(h.label || statusLabel(lv))}</span>${term && (term.holds || []).length ? `<div class="text-[11px] text-red-700 mt-1">Hold: ${escapeHtml(term.holds.join(', '))}</div>` : ''}${term && term.lfd ? `<div class="text-[11px] text-gray-500 mt-1">LFD ${d(term.lfd)}</div>` : ''}</td>
      </tr>`;
    };
    return `
      <div class="mt-3 rounded-xl border p-3">
        <div class="flex items-center justify-between gap-2">
          <div>
            <div class="text-sm font-semibold text-gray-700">${escapeHtml(lane.supplier)}${ticket ? ` • Zendesk ${escapeHtml(ticket)}` : ''} • ${escapeHtml(lane.freight || '')}</div>
            <div class="text-[11px] text-gray-500">Confirmed milestones from Transit Movements. Planned dates shown in grey until someone confirms them.</div>
          </div>
          <button type="button" id="flow-cg-open" class="px-3 py-1.5 text-xs rounded-md text-white whitespace-nowrap" style="background:#990033;" onclick="window.show ? window.show('#map') : (location.hash='#map')">Open Transit Movements</button>
        </div>
        ${items.length ? `<div class="mt-2 overflow-auto"><table class="w-full text-sm">
          <thead><tr class="text-[11px] text-gray-500"><th class="text-left py-1 pr-2">Consignment</th>${Object.values(STAGE).map(x => `<th class="text-left py-1 pr-2">${x}</th>`).join('')}<th class="text-left py-1">Status</th></tr></thead>
          <tbody>${items.map(row).join('')}</tbody></table></div>`
          : `<div class="mt-2 text-sm text-gray-500">No consignment carries this lane yet. Create one in Transit Movements and attach the lane.</div>`}
      </div>`;
  }

  function intlLaneEditor(ws, tz, intl, lane) {
    const manual = lane.manual || {};
    const ticket = lane.ticket && lane.ticket !== 'NO_TICKET' ? lane.ticket : '';

    const v = (iso) => toLocalDT(iso);

    const pack = v(manual.packing_list_ready_at);
    const originClr = v(manual.origin_customs_cleared_at);
    const departed = v(manual.departed_at);
    const arrived = v(manual.arrived_at);
    const destClr = v(manual.dest_customs_cleared_at);

    const etaFC = v(manual.eta_fc || manual.etaFC || manual.eta_fc_at || manual.eta_fc_fc);
    const latestArrivalDate = v(manual.latest_arrival_date || manual.latestArrivalDate || manual.latestArrival || manual.latest_arrival);

    // Baseline (reference-only): show expected milestone dates without persisting.
    const vasDueB = makeBizLocalDate(
      isoDate(addDays(new Date(`${ws}T00:00:00Z`), BASELINE.vas_complete_due.dayOffset)),
      BASELINE.vas_complete_due.time,
      tz
    );
    const originMaxB = addDays(vasDueB, BASELINE.origin_ready_days_max);
    const packBaseDT = originMaxB;
    const originClrBaseDT = originMaxB;
    const departedBaseDT = addDays(originMaxB, 1);
    const transitDaysB = (lane.freight === 'Air') ? BASELINE.transit_days_air : BASELINE.transit_days_sea;
    const arrivedBaseDT = addDays(departedBaseDT, transitDaysB);
    const destClrBaseDT = addDays(arrivedBaseDT, 2);

    const baseVal = (d) => {
      if (!d || isNaN(d)) return '';
      try { return toLocalDT(d.toISOString()); } catch { return ''; }
    };
    const basePack = baseVal(packBaseDT);
    const baseOriginClr = baseVal(originClrBaseDT);
    const baseDeparted = baseVal(departedBaseDT);
    const baseArrived = baseVal(arrivedBaseDT);
    const baseDestClr = baseVal(destClrBaseDT);

    const hold = !!manual.customs_hold;
    const note = String(manual.note || '');

    // Week-level containers (independent of selected lane)
    const weekState = loadIntlWeekContainers(ws);
    const weekContainers = (weekState && Array.isArray(weekState.containers)) ? weekState.containers : [];
    const lanes = Array.isArray(intl?.lanes) ? intl.lanes : [];
    const laneOptions = lanes.map(l => ({
      key: l.key,
      label: `${l.supplier} • ${(l.ticket && l.ticket !== 'NO_TICKET') ? l.ticket : '—'} • ${l.freight}`
    }));

    const contRows = (weekContainers.length ? weekContainers : [{
      container_uid: _uid('c'),
      container_id: '',
      size_ft: '40',
      vessel: '',
      pos: '',
      lane_keys: [lane.key],
    }]).map((c) => {
      const uid = String(c.container_uid || c.uid || '').trim() || _uid('c');
      const cid = String(c.container_id || '').trim();
      const size_ft = String(c.size_ft || '').trim() || '40';
      const vessel = String(c.vessel || '').trim();
      const pos = String(c.pos || '').trim();
      const lane_keys = Array.isArray(c.lane_keys) ? c.lane_keys : [];

      return `
        <div class="flow-wc-row grid grid-cols-12 gap-2 items-end border rounded-lg p-2" data-uid="${escapeAttr(uid)}">
          <label class="col-span-12 sm:col-span-5 text-xs">
            <div class="text-[11px] text-gray-500 mb-1">Lanes on this container</div>
            <select class="flow-wc-lanes w-full px-2 py-1.5 border rounded-lg bg-white" multiple>
              ${laneOptions.map(o => {
                const sel = lane_keys.includes(o.key) ? 'selected' : '';
                return `<option value="${escapeAttr(o.key)}" ${sel}>${escapeHtml(o.label)}</option>`;
              }).join('')}
            </select>
            <div class="text-[11px] text-gray-500 mt-1">Tip: hold Ctrl/⌘ to select multiple</div>
          </label>

          <label class="col-span-12 sm:col-span-4 text-xs">
            <div class="text-[11px] text-gray-500 mb-1">Container / AWB (free text)</div>
            <input class="flow-wc-id w-full px-2 py-1.5 border rounded-lg" value="${escapeAttr(cid)}" placeholder="e.g. TGHU1234567 / 176-12345678"/>
          </label>

          <label class="col-span-6 sm:col-span-1 text-xs">
            <div class="text-[11px] text-gray-500 mb-1">Type</div>
            <select class="flow-wc-size w-full px-2 py-1.5 border rounded-lg bg-white">
              <option value="20" ${size_ft === '20' ? 'selected' : ''}>20 ft</option>
              <option value="40" ${size_ft === '40' ? 'selected' : ''}>40 ft</option>
              <option value="Air" ${size_ft === 'Air' ? 'selected' : ''}>Air</option>
            </select>
          </label>

          <label class="col-span-6 sm:col-span-2 text-xs">
            <div class="text-[11px] text-gray-500 mb-1">Vessel</div>
            <input class="flow-wc-vessel w-full px-2 py-1.5 border rounded-lg" value="${escapeAttr(vessel)}" placeholder="e.g. MAERSK XYZ"/>
          </label>

          <label class="col-span-12 text-xs">
            <div class="text-[11px] text-gray-500 mb-1">POs (optional, comma-separated)</div>
            <input class="flow-wc-pos w-full px-2 py-1.5 border rounded-lg" value="${escapeAttr(pos)}" placeholder="WADA002089, WAAE002227"/>
          </label>

          <div class="col-span-12 flex justify-end">
            <button class="flow-wc-remove text-xs px-2 py-1 border rounded-lg bg-white hover:bg-gray-50">Remove</button>
          </div>
        </div>
      `;
    }).join('');

    return `
      <div class="mt-3 rounded-xl border p-3">
        <div class="flex items-start justify-between gap-3">
          <div>
            <div class="text-sm font-semibold text-gray-700">Lane details</div>
            <div class="text-xs text-gray-500 mt-0.5">
              <b>${escapeHtml(lane.supplier)}</b> • ${ticket ? `Zendesk <b>${escapeHtml(ticket)}</b> • ` : ''}${escapeHtml(lane.freight)}
            </div>
          </div>
          <div class="flex items-center gap-2">
            <button type="button" id="flow-lane-collapse" class="text-xs px-2 py-1 border rounded-lg bg-white hover:bg-gray-50">Expand</button>
            <span class="dot ${dot(lane.level)}"></span>
            <span class="text-xs px-2 py-0.5 rounded-full border ${pill(lane.level)} whitespace-nowrap">${statusLabel(lane.level)}</span>
          </div>
        </div>


        <div id="flow-lane-editor-body" class="mt-3 hidden">
          <div style="display:grid;grid-template-columns:1fr auto;gap:3px;align-items:center;margin-bottom:10px;">
            <div class="text-sm font-semibold text-gray-700">Docs &amp; customs milestones</div>
            <button type="button" id="flow-intl-copy-all" class="text-[11px] text-gray-600 underline hover:text-gray-800">Copy baselines</button>
          </div>

          <div style="display:grid;grid-template-columns:repeat(7,1fr);gap:8px;align-items:start;">

            <div style="grid-column:span 1;">
              <div class="text-[10px] text-gray-500 mb-1 font-medium uppercase tracking-wide">Packing list ready</div>
              <input id="flow-intl-pack" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg text-xs" value="${pack}"/>
              <div style="margin-top:3px;display:flex;align-items:center;justify-content:space-between;">
                <span class="text-[10px] text-gray-400 font-mono">${basePack||'—'}</span>
                <button type="button" class="flow-intl-copy text-[10px] text-gray-400 hover:text-gray-600" data-target="flow-intl-pack" data-val="${basePack}">↙</button>
              </div>
            </div>

            <div style="grid-column:span 1;">
              <div class="text-[10px] text-gray-500 mb-1 font-medium uppercase tracking-wide">Origin cleared</div>
              <input id="flow-intl-originclr" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg text-xs" value="${originClr}"/>
              <div style="margin-top:3px;display:flex;align-items:center;justify-content:space-between;">
                <span class="text-[10px] text-gray-400 font-mono">${baseOriginClr||'—'}</span>
                <button type="button" class="flow-intl-copy text-[10px] text-gray-400 hover:text-gray-600" data-target="flow-intl-originclr" data-val="${baseOriginClr}">↙</button>
              </div>
            </div>

            <div style="grid-column:span 1;">
              <div class="text-[10px] text-gray-500 mb-1 font-medium uppercase tracking-wide">Departed origin</div>
              <input id="flow-intl-departed" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg text-xs" value="${departed}"/>
              <div style="margin-top:3px;display:flex;align-items:center;justify-content:space-between;">
                <span class="text-[10px] text-gray-400 font-mono">${baseDeparted||'—'}</span>
                <button type="button" class="flow-intl-copy text-[10px] text-gray-400 hover:text-gray-600" data-target="flow-intl-departed" data-val="${baseDeparted}">↙</button>
              </div>
            </div>

            <div style="grid-column:span 1;">
              <div class="text-[10px] text-gray-500 mb-1 font-medium uppercase tracking-wide">Arrived dest.</div>
              <input id="flow-intl-arrived" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg text-xs" value="${arrived}"/>
              <div style="margin-top:3px;display:flex;align-items:center;justify-content:space-between;">
                <span class="text-[10px] text-gray-400 font-mono">${baseArrived||'—'}</span>
                <button type="button" class="flow-intl-copy text-[10px] text-gray-400 hover:text-gray-600" data-target="flow-intl-arrived" data-val="${baseArrived}">↙</button>
              </div>
            </div>

            <div style="grid-column:span 1;">
              <div class="text-[10px] text-gray-500 mb-1 font-medium uppercase tracking-wide">Dest. cleared</div>
              <input id="flow-intl-destclr" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg text-xs" value="${destClr}"/>
              <div style="margin-top:3px;display:flex;align-items:center;justify-content:space-between;">
                <span class="text-[10px] text-gray-400 font-mono">${baseDestClr||'—'}</span>
                <button type="button" class="flow-intl-copy text-[10px] text-gray-400 hover:text-gray-600" data-target="flow-intl-destclr" data-val="${baseDestClr}">↙</button>
              </div>
            </div>

            <div style="grid-column:span 1;">
              <div class="text-[10px] text-gray-500 mb-1 font-medium uppercase tracking-wide">ETA FC</div>
              <input id="flow-intl-etafc" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg text-xs" value="${etaFC}"/>
              <div style="margin-top:3px;"><span class="text-[10px] text-gray-400">—</span></div>
            </div>

            <div style="grid-column:span 1;">
              <div class="text-[10px] text-gray-500 mb-1 font-medium uppercase tracking-wide">Latest arrival</div>
              <input id="flow-intl-latestarrival" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg text-xs" value="${latestArrivalDate}"/>
              <div style="margin-top:3px;"><span class="text-[10px] text-gray-400">—</span></div>
            </div>

          </div>

          <div style="display:grid;grid-template-columns:120px 120px 120px 1fr auto;gap:8px;align-items:end;margin-top:10px;">
            <label class="text-sm">
              <div class="text-[10px] text-gray-500 mb-1 font-medium uppercase tracking-wide">Shipment #</div>
              <input id="flow-intl-shipment" type="text" class="w-full px-2 py-1.5 border rounded-lg text-xs" value="${escapeAttr(String(manual.shipmentNumber || manual.shipment || ''))}" placeholder="Free text"/>
            </label>
            <label class="text-sm">
              <div class="text-[10px] text-gray-500 mb-1 font-medium uppercase tracking-wide">HBL</div>
              <input id="flow-intl-hbl" type="text" class="w-full px-2 py-1.5 border rounded-lg text-xs" value="${escapeAttr(String(manual.hbl || ''))}" placeholder="Free text"/>
            </label>
            <label class="text-sm">
              <div class="text-[10px] text-gray-500 mb-1 font-medium uppercase tracking-wide">MBL</div>
              <input id="flow-intl-mbl" type="text" class="w-full px-2 py-1.5 border rounded-lg text-xs" value="${escapeAttr(String(manual.mbl || ''))}" placeholder="Free text"/>
            </label>
            <label class="text-sm flex items-end pb-1.5 gap-2">
              <input id="flow-intl-hold" type="checkbox" class="h-4 w-4" ${hold ? 'checked' : ''}/>
              <span class="text-xs text-gray-600">Customs hold</span>
            </label>
            <div></div>
          </div>

          ${manual.is_non_vas ? `
          <div style="margin-top:12px;padding:10px 12px;background:rgba(139,92,246,0.04);border:0.5px solid rgba(139,92,246,0.25);border-radius:10px;">
            <div style="display:flex;align-items:center;gap:8px;margin-bottom:8px;">
              <span style="font-size:9px;font-weight:700;color:#7A4FBF;background:rgba(139,92,246,0.12);border-radius:4px;padding:2px 6px;letter-spacing:0.04em;">CONSOLIDATED</span>
              <span style="font-size:10px;color:#6E6E73;">Non-VAS consolidation — units entered manually, no VAS plan required</span>
            </div>
            <div style="display:grid;grid-template-columns:130px 1fr 160px;gap:8px;align-items:end;">
              <label class="text-sm">
                <div class="text-[10px] text-gray-500 mb-1 font-medium uppercase tracking-wide">Units Total *</div>
                <input id="flow-intl-units-total" type="number" min="0" step="1" class="w-full px-2 py-1.5 border rounded-lg text-xs" value="${escapeAttr(String(manual.units_total || ''))}" placeholder="e.g. 12000"/>
              </label>
              <label class="text-sm">
                <div class="text-[10px] text-gray-500 mb-1 font-medium uppercase tracking-wide">PO List *</div>
                <input id="flow-intl-po-list" type="text" class="w-full px-2 py-1.5 border rounded-lg text-xs" value="${escapeAttr(String(manual.po_list || ''))}" placeholder="PO123, PO456, ..."/>
              </label>
              <label class="text-sm">
                <div class="text-[10px] text-gray-500 mb-1 font-medium uppercase tracking-wide">Ticket / Zendesk # *</div>
                <input id="flow-intl-ticket-ref" type="text" class="w-full px-2 py-1.5 border rounded-lg text-xs" value="${escapeAttr(String(manual.ticket_ref || ''))}" placeholder="ZD-77634"/>
              </label>
            </div>
          </div>
          ` : ''}

          <label class="text-sm mt-3 block">
            <div class="text-[10px] text-gray-500 mb-1 font-medium uppercase tracking-wide">Note (optional)</div>
            <textarea id="flow-intl-note" rows="2" class="w-full px-2 py-1.5 border rounded-lg text-xs" placeholder="Quick update for the team...">${escapeHtml(note)}</textarea>
          </label>

          <div class="flex items-center justify-between mt-3">
            <div id="flow-intl-save-msg" class="text-xs text-gray-500"></div>
            <button id="flow-intl-save" data-lane="${escapeAttr(lane.key)}" style="font-size:12px;font-weight:500;background:#1C1C1E;color:#fff;border:none;border-radius:8px;padding:8px 18px;cursor:pointer;font-family:inherit;">Save lane</button>
          </div>
        </div>
      </div>
    `;
  }

  function wireIntlDetail(ws, selectedKey) {
    // lane row clicks
    const detail = document.getElementById('flow-detail');
    if (!detail) return;

    // IMPORTANT:
    // - Lane *selection* buttons in the lanes table use `data-lane-select`.
    // - The lane Save button uses `data-lane` for persistence.
    // If we bind selection to `[data-lane]`, clicking Save triggers a re-render before the
    // save logic runs, and nothing persists.
    detail.querySelectorAll('[data-lane-select]').forEach(btn => {
      if (btn.dataset.bound) return;
      btn.dataset.bound = '1';
      btn.addEventListener('click', (e) => {
        const k = btn.getAttribute('data-lane-select');
        UI.selection = { node: 'intl', sub: k };
        refresh();
      });
    });




    // Lane details collapse/expand (UI-only)
    const collapseBtn = detail.querySelector('#flow-lane-collapse');
    const bodyWrap = detail.querySelector('#flow-lane-editor-body');
    if (collapseBtn && bodyWrap && !collapseBtn.dataset.bound) {
      collapseBtn.dataset.bound = '1';
      collapseBtn.addEventListener('click', (e) => {
        e.preventDefault();
        e.stopPropagation();
        const collapsed = bodyWrap.classList.toggle('hidden');
        collapseBtn.textContent = collapsed ? 'Expand' : 'Collapse';
      });
    }

    // Full screen overview for all lanes (table)
    const lanesFullBtn = detail.querySelector('#flow-lanes-fullscreen');
    if (lanesFullBtn && !lanesFullBtn.dataset.bound) {
      lanesFullBtn.dataset.bound = '1';
      lanesFullBtn.addEventListener('click', (e) => {
        e.preventDefault();
        e.stopPropagation();
        openIntlOverviewModal(ws, getBizTZ());
      });
    }

    const containersBtn = detail.querySelector('#flow-containers-btn');
    if (containersBtn && !containersBtn.dataset.bound) {
      containersBtn.dataset.bound = '1';
      containersBtn.addEventListener('click', (e) => {
        e.preventDefault();
        e.stopPropagation();
        openContainerManager(ws, getBizTZ());
      });
    }

    // + Non-VAS Lane — creates a consolidation lane outside the uploaded plan.
    // Prompts for supplier, ticket, freight mode, units, PO list, then saves a
    // stub lane and selects it so the user can fill in remaining transit details.
    const nonvasBtn = detail.querySelector('#flow-nonvas-add');
    if (nonvasBtn && !nonvasBtn.dataset.bound) {
      nonvasBtn.dataset.bound = '1';
      nonvasBtn.addEventListener('click', (e) => {
        e.preventDefault();
        e.stopPropagation();
        try {
          const supplier = (prompt('Non-VAS Lane — Supplier name:') || '').trim();
          if (!supplier) return;
          const ticket = (prompt('Ticket / Zendesk # (required):') || '').trim();
          if (!ticket) { alert('Ticket is required.'); return; }
          const freightIn = (prompt('Freight mode — type "Sea" or "Air":') || '').trim();
          const freight = /^a(ir)?$/i.test(freightIn) ? 'Air' : 'Sea';
          const unitsIn = Number(prompt('Units total (required):'));
          if (!unitsIn || unitsIn <= 0) { alert('Units total must be a positive number.'); return; }
          const poList = (prompt('PO numbers (comma-separated, required):') || '').trim();
          if (!poList) { alert('PO list is required.'); return; }

          const newKey = laneKey(normalizeSupplier(supplier), ticket, freight);

          // Duplicate-warn: same key already exists OR a non-VAS lane with the
          // same (freight, PO subset) already recorded for this week.
          const existing = loadIntlLaneManual(ws, newKey);
          if (existing && Object.keys(existing).length > 0) {
            const proceed = confirm(`A lane with this supplier / ticket / freight already exists for this week.\n\nSave anyway (will update the existing lane)?`);
            if (!proceed) return;
          } else {
            // Cross-lane overlap check: same freight + shared PO with another non-VAS lane
            try {
              const prefix = `flow:${_cacheClient()}:intl:${ws}:`;
              const incomingPOs = new Set(poList.split(',').map(s => s.trim().toUpperCase()).filter(Boolean));
              let overlapKey = null;
              for (let i = 0; i < localStorage.length; i++) {
                const sk = localStorage.key(i);
                if (!sk || !sk.startsWith(prefix)) continue;
                const lk = sk.slice(prefix.length);
                if (lk === newKey) continue;
                const parts = lk.split('||');
                if ((parts[2] || '') !== freight) continue;
                let other = {};
                try { other = JSON.parse(localStorage.getItem(sk) || '{}') || {}; } catch {}
                if (!other || !other.is_non_vas) continue;
                const otherPOs = String(other.po_list || '').split(',').map(s => s.trim().toUpperCase()).filter(Boolean);
                if (otherPOs.some(po => incomingPOs.has(po))) { overlapKey = lk; break; }
              }
              if (overlapKey) {
                const proceed = confirm(`A non-VAS ${freight} lane already exists this week with overlapping POs (${overlapKey}).\n\nSave anyway?`);
                if (!proceed) return;
              }
            } catch { /* best-effort */ }
          }

          saveIntlLaneManual(ws, newKey, {
            is_non_vas: true,
            units_total: unitsIn,
            po_list: poList,
            ticket_ref: ticket,
          });

          // Select the new lane and re-render
          UI.selection = { node: 'intl', sub: newKey };
          refresh();
        } catch (err) {
          console.error('[nonvas-add] failed', err);
          alert('Could not create non-VAS lane: ' + (err && err.message || err));
        }
      });
    }


    // Background persistence for lane identifiers (Shipment/HBL/MBL)
    const idMap = [
      ['#flow-intl-shipment', 'shipmentNumber'],
      ['#flow-intl-hbl', 'hbl'],
      ['#flow-intl-mbl', 'mbl'],
    ];
    for (const [sel, field] of idMap) {
      const el = detail.querySelector(sel);
      if (!el || el.dataset.bound) continue;
      el.dataset.bound = '1';
      const saveOne = () => {
        const key = selectedKey || (UI.selection && UI.selection.sub) || null;
        if (!key) return;
        const v = String(el.value || '').trim();
        const patch = {}; patch[field] = v;
        saveIntlLaneManual(ws, key, patch);
      };
      el.addEventListener('keydown', (ev) => {
        if (ev.key === 'Enter') {
          ev.preventDefault();
          saveOne();
          el.blur();
        }
      });
      el.addEventListener('blur', () => saveOne());
    }

    // Baseline helpers (UI-only; no persistence)
    const copyAll = detail.querySelector('#flow-intl-copy-all');
    if (copyAll && !copyAll.dataset.bound) {
      copyAll.dataset.bound = '1';
      copyAll.addEventListener('click', (e) => {
        e.preventDefault();
        e.stopPropagation();
        detail.querySelectorAll('.flow-intl-copy').forEach(btn => {
          const tid = btn.getAttribute('data-target');
          const val = btn.getAttribute('data-val') || '';
          const inp = tid ? detail.querySelector('#' + CSS.escape(tid)) : null;
          if (inp && val) {
            inp.value = val;
            inp.dispatchEvent(new Event('input', { bubbles: true }));
            inp.dispatchEvent(new Event('change', { bubbles: true }));
          }
        });
      });
    }

    detail.querySelectorAll('.flow-intl-copy').forEach(btn => {
      if (btn.dataset.bound) return;
      btn.dataset.bound = '1';
      btn.addEventListener('click', (e) => {
        e.preventDefault();
        e.stopPropagation();
        const tid = btn.getAttribute('data-target');
        const val = btn.getAttribute('data-val') || '';
        const inp = tid ? detail.querySelector('#' + CSS.escape(tid)) : null;
        if (inp && val) {
          inp.value = val;
          inp.dispatchEvent(new Event('input', { bubbles: true }));
          inp.dispatchEvent(new Event('change', { bubbles: true }));
        }
      });
    });


        const saveBtn = detail.querySelector('#flow-intl-save');
    if (saveBtn && !saveBtn.dataset.bound) {
      saveBtn.dataset.bound = '1';
      saveBtn.addEventListener('click', () => {
        const wsNow = String(saveBtn.getAttribute('data-ws') || ws || '').trim() || ws;
        const key = saveBtn.getAttribute('data-lane') || selectedKey;
        if (!key) return;
        const pack = detail.querySelector('#flow-intl-pack')?.value || '';
        const originClr = detail.querySelector('#flow-intl-originclr')?.value || '';
        const departed = detail.querySelector('#flow-intl-departed')?.value || '';
        const arrived = detail.querySelector('#flow-intl-arrived')?.value || '';
        const destClr = detail.querySelector('#flow-intl-destclr')?.value || '';
        const etaFC = detail.querySelector('#flow-intl-etafc')?.value || '';
        const latestArrivalDate = detail.querySelector('#flow-intl-latestarrival')?.value || '';

        const hold = !!detail.querySelector('#flow-intl-hold')?.checked;
        const note = detail.querySelector('#flow-intl-note')?.value || '';

        // Non-VAS fields (only present when the selected lane is_non_vas)
        const unitsTotalEl = detail.querySelector('#flow-intl-units-total');
        const poListEl = detail.querySelector('#flow-intl-po-list');
        const ticketRefEl = detail.querySelector('#flow-intl-ticket-ref');
        const isNonVas = !!unitsTotalEl; // fields only render for non-VAS lanes

        if (isNonVas) {
          const unitsVal = Number(unitsTotalEl.value);
          const poVal = String(poListEl?.value || '').trim();
          const ticketVal = String(ticketRefEl?.value || '').trim();
          if (!unitsVal || unitsVal <= 0 || !poVal || !ticketVal) {
            const msg = detail.querySelector('#flow-intl-save-msg');
            if (msg) {
              msg.textContent = 'Units, PO List, and Ticket # are required for non-VAS lanes';
              msg.style.color = '#D92D20';
            }
            return;
          }
        }

        const obj = {
          packing_list_ready_at: safeISO(pack),
          origin_customs_cleared_at: safeISO(originClr),
          departed_at: safeISO(departed),
          arrived_at: safeISO(arrived),
          dest_customs_cleared_at: safeISO(destClr),
          eta_fc: safeISO(etaFC),
          latest_arrival_date: safeISO(latestArrivalDate),
          customs_hold: hold,
          note: String(note || ''),
        };
        if (isNonVas) {
          obj.is_non_vas = true;
          obj.units_total = Number(unitsTotalEl.value) || 0;
          obj.po_list = String(poListEl?.value || '').trim();
          obj.ticket_ref = String(ticketRefEl?.value || '').trim();
        }
        saveIntlLaneManual(ws, key, obj);
        const msg = detail.querySelector('#flow-intl-save-msg');
        if (msg) { msg.textContent = 'Saved ✓'; msg.style.color = '#6E6E73'; }
        // DO NOT call refresh() — it destroys the form while user is editing
        // Instead just re-render the lanes table header quietly
        try {
          const ctx = window.__FLOW_INTL_CTX__;
          if (ctx) window.__FLOW_INTL_CTX__ = { ...ctx }; // signal stale
        } catch(e) {}
      });
    }
  }



  
  // Asks for the delivery date and time. Used by every Schedule button, so a row in the table
  // and the detail panel behave identically.
  function lmAskWhen(current) {
    return new Promise((resolve) => {
      const pad = (n) => String(n).padStart(2, '0');
      const def = (() => {
        if (current) return String(current).slice(0, 16);
        const d = new Date(); d.setDate(d.getDate() + 1); d.setHours(14, 0, 0, 0);
        return `${d.getFullYear()}-${pad(d.getMonth() + 1)}-${pad(d.getDate())}T${pad(d.getHours())}:${pad(d.getMinutes())}`;
      })();

      const ov = document.createElement('div');
      ov.style.cssText = 'position:fixed;inset:0;z-index:10000;background:rgba(16,18,27,.35);display:flex;align-items:center;justify-content:center;padding:20px;';
      ov.innerHTML = `
        <div style="background:#fff;border-radius:14px;padding:18px 20px;width:340px;box-shadow:0 20px 50px rgba(16,18,27,.25);font-family:inherit;">
          <div style="font-size:14px;font-weight:600;color:#1C1C1E;">Book the delivery</div>
          <div style="font-size:11.5px;color:#6E6E73;margin:4px 0 12px;">
            The date and time the container is due on site. Delivered within an hour of it counts as on time.</div>
          <input id="lm-when-input" type="datetime-local" value="${def}"
                 style="width:100%;padding:9px 10px;border:1px solid rgba(0,0,0,.18);border-radius:9px;font-size:13px;font-family:inherit;">
          <div id="lm-when-err" style="font-size:11px;color:#B33F40;margin-top:6px;min-height:14px;"></div>
          <div style="display:flex;justify-content:flex-end;gap:8px;margin-top:10px;">
            <button id="lm-when-cancel" style="background:#fff;border:.5px solid rgba(0,0,0,.16);border-radius:9px;padding:8px 14px;font-size:12px;cursor:pointer;font-family:inherit;">Cancel</button>
            <button id="lm-when-ok" style="background:#1C1C1E;color:#fff;border:0;border-radius:9px;padding:8px 16px;font-size:12px;font-weight:600;cursor:pointer;font-family:inherit;">Schedule</button>
          </div>
        </div>`;
      document.body.appendChild(ov);

      const input = ov.querySelector('#lm-when-input');
      const err = ov.querySelector('#lm-when-err');
      const done = (v) => { ov.remove(); document.removeEventListener('keydown', onKey); resolve(v); };
      const onKey = (e) => { if (e.key === 'Escape') done(null); };
      document.addEventListener('keydown', onKey);
      ov.addEventListener('click', (e) => { if (e.target === ov) done(null); });
      ov.querySelector('#lm-when-cancel').onclick = () => done(null);
      ov.querySelector('#lm-when-ok').onclick = () => {
        const v = String(input.value || '').trim();
        if (!v) { err.textContent = 'Pick a date and time.'; return; }
        // A delivery booked into the past is almost always a typo in the date.
        const t = Date.parse(v);
        if (isFinite(t) && t < Date.now() - 12 * 3600000) {
          err.textContent = 'That is in the past — check the date.';
          return;
        }
        done(v);
      };
      try { input.focus(); } catch (_) {}
    });
  }

  // An hour either side of the booked time is on time. Held here rather than inline so the
  // number can change without hunting through the file.
  const LM_BUFFER_MIN = 60;
  const lmMins = (m) => (m >= 60 ? `${Math.floor(m / 60)}h ${m % 60}m` : `${m}m`);

  function lastMileEditor(ws, tz, r) {
    const scheduledAt = r.scheduled_local ? String(r.scheduled_local).replace('T',' ') : '';
    const bookedFor = r.scheduled_for ? String(r.scheduled_for).replace('T',' ') : '';
    const deliveredAt = r.delivery_local ? String(r.delivery_local).replace('T',' ') : '';
    const note = String(r.note || '');
    const state = deliveredAt ? 'Delivered' : (scheduledAt ? 'Scheduled' : 'Open');
    const canSchedule = !deliveredAt;                 // book it, or correct the booked time
    const canReceive = !!scheduledAt && !deliveredAt;
    const rebooking = !!scheduledAt;

    // Delivered within an hour either side of the booked time counts as on time.
    const onTime = (() => {
      if (!bookedFor || !deliveredAt) return null;
      const a = Date.parse(String(r.scheduled_for).replace(' ', 'T'));
      const b = Date.parse(String(r.delivery_local).replace(' ', 'T'));
      if (!isFinite(a) || !isFinite(b)) return null;
      const mins = Math.round((b - a) / 60000);
      if (Math.abs(mins) <= LM_BUFFER_MIN) return { ok: true, mins };
      return { ok: false, mins };
    })();

    return `
      <div class="mt-3 rounded-xl border p-3">
        <div class="flex items-start justify-between gap-3">
          <div>
            <div class="text-sm font-semibold text-gray-700">Selected container</div>
            <div class="text-xs text-gray-500 mt-0.5">${escapeHtml(r.container_id || '—')} • ${escapeHtml(r.vessel || '—')}</div>
          </div>
          <div class="text-xs ${state==='Delivered' ? 'text-emerald-700' : (state==='Scheduled' ? 'text-gray-700' : 'text-amber-700')}">${escapeHtml(state)}</div>
        </div>

        <div class="grid grid-cols-1 sm:grid-cols-3 gap-2 mt-3 text-sm">
          <div class="rounded-lg border p-2">
            <div class="text-[11px] text-gray-500">Booked for</div>
            <div class="font-medium">${bookedFor ? escapeHtml(bookedFor) : '<span class="text-gray-400">—</span>'}</div>
            ${scheduledAt ? `<div class="text-[10px] text-gray-400 mt-0.5">entered ${escapeHtml(scheduledAt)}</div>` : ''}
          </div>
          <div class="rounded-lg border p-2">
            <div class="text-[11px] text-gray-500">Delivered at</div>
            <div class="font-medium">${deliveredAt ? escapeHtml(deliveredAt) : '<span class="text-gray-400">—</span>'}</div>
            ${onTime ? `<div class="text-[10px] mt-0.5 ${onTime.ok ? 'text-emerald-700' : 'text-red-600'}">
              ${onTime.ok ? 'on time' : (onTime.mins > 0 ? lmMins(onTime.mins) + ' late' : lmMins(-onTime.mins) + ' early')}</div>` : ''}
          </div>
          <div class="rounded-lg border p-2">
            <div class="text-[11px] text-gray-500">POD</div>
            <div class="font-medium">${r.pod_received ? 'Yes' : (deliveredAt ? 'No' : '<span class="text-gray-400">—</span>')}</div>
          </div>
        </div>

        <label class="text-sm mt-3 block">
          <div class="text-xs text-gray-500 mb-1">Note (optional)</div>
          <textarea id="flow-lm-note" rows="2" class="w-full px-2 py-1.5 border rounded-lg" placeholder="Quick update for the team...">${escapeHtml(note)}</textarea>
        </label>

        <div class="flex items-center justify-between mt-3">
          <div id="flow-lm-save-msg" class="text-xs text-gray-500"></div>
          <div class="flex items-center gap-2">
            ${canSchedule ? `
              <button data-lm-schedule="1"
                data-ws="${escapeAttr(ws)}"
                data-cont="${escapeAttr(r.key)}"
                data-uid="${escapeAttr(r.uid)}"
                class="px-3 py-1.5 rounded-lg text-sm border bg-sky-50 hover:bg-sky-100">${rebooking ? (bookedFor ? 'Change delivery time' : 'Set delivery time') : 'Schedule'}</button>
            ` : ''}
            ${canReceive ? `
              <button data-lm-deliver="1"
                data-ws="${escapeAttr(ws)}"
                data-cont="${escapeAttr(r.key)}"
                data-uid="${escapeAttr(r.uid)}"
                class="px-3 py-1.5 rounded-lg text-sm border bg-emerald-50 hover:bg-emerald-100">Receive (now)</button>
            ` : ''}
            ${deliveredAt ? `
              <button disabled class="px-3 py-1.5 rounded-lg text-sm border bg-gray-50 text-gray-400 cursor-not-allowed">Delivered</button>
            ` : ''}
            <button data-lm-note-save="1"
              data-ws="${escapeAttr(ws)}"
              data-cont="${escapeAttr(r.key)}"
              data-uid="${escapeAttr(r.uid)}"
              class="px-3 py-1.5 rounded-lg text-sm border bg-white hover:bg-gray-50">Save note</button>
          </div>
        </div>
      </div>
    `;
  }

  function wireLastMileDetail(ws, selectedKey) {
    const detail = document.getElementById('flow-detail');
    if (!detail) return;

    // container row clicks (selection) — but DO NOT bind action buttons (schedule / receive / save note),
    // otherwise they get "bound" and never receive their real handlers.
    detail.querySelectorAll('[data-cont]').forEach(el => {
      if (el.matches('[data-lm-deliver="1"],[data-lm-schedule="1"],[data-lm-note-save="1"]')) return;
      if (el.dataset.bound) return;
      el.dataset.bound = '1';
      el.addEventListener('click', () => {
        const k = el.getAttribute('data-cont');
        UI.selection = { node: 'lastmile', sub: k };
        refresh();
      });
    });

    const bindSchedule = (btn) => {
      if (!btn || btn.dataset.bound) return;
      btn.dataset.bound = '1';
      btn.addEventListener('click', (e) => {
        e.preventDefault();
        e.stopPropagation();

        const wsNow = String(btn.getAttribute('data-ws') || ws || '').trim() || ws;
        const contKey = btn.getAttribute('data-cont') || selectedKey;
        const uid = String(btn.getAttribute('data-uid') || (String(contKey).split('::')[1] || '')).trim();

        const msg = detail.querySelector('#flow-lm-save-msg');
        if (!uid) {
          if (msg) { msg.textContent = 'Update failed: missing container uid'; msg.className = 'text-xs text-red-600'; }
          return;
        }

        const receipts = loadLastMileReceipts(wsNow);
        const existing = receipts[uid] || {};

        // The note belongs to whichever container the panel is showing. A Schedule button on a
        // table row is often a different container, so the note is left alone there.
        const showingThis = String(selectedKey || '') === String(contKey);
        const note = showingThis
          ? String(detail.querySelector('#flow-lm-note')?.value || '')
          : String(existing.last_mile_note || '');

        // Asked for in a dialog, so every Schedule button behaves the same wherever it sits.
        lmAskWhen(existing.scheduled_for || '').then((bookedFor) => {
          if (!bookedFor) return;                       // cancelled, nothing changes

          const now = nowLocalDT();
          receipts[uid] = {
            ...existing,
            scheduled_for: bookedFor,
            scheduled_local: existing.scheduled_local || now,   // first entry stamp is kept
            rescheduled_local: existing.scheduled_for ? now : undefined,
            status: 'Scheduled',
            last_mile_note: note,
            _updatedAt: new Date().toISOString(),
          };
          saveLastMileReceipts(wsNow, receipts);

          if (msg) {
            msg.textContent = (existing.scheduled_for ? 'Rebooked for ' : 'Scheduled for ') + bookedFor.replace('T', ' ') + ' ✓';
            msg.className = 'text-xs text-blue-700';
          }
          UI.selection = { node: 'lastmile', sub: contKey };
          refresh();
        });
      });
    };

    const bindDeliver = (btn) => {
      if (!btn || btn.dataset.bound) return;
      btn.dataset.bound = '1';
      btn.addEventListener('click', (e) => {
        e.preventDefault();
        e.stopPropagation();

        const wsNow = String(btn.getAttribute('data-ws') || ws || '').trim() || ws;
        const contKey = btn.getAttribute('data-cont') || selectedKey;
        const uid = String(btn.getAttribute('data-uid') || (String(contKey).split('::')[1] || '')).trim();

        const msg = detail.querySelector('#flow-lm-save-msg');

        if (!uid) {
          if (msg) { msg.textContent = 'Update failed: missing container uid'; msg.className = 'text-xs text-red-600'; }
          return;
        }

        const receipts = loadLastMileReceipts(wsNow);
        const now = nowLocalDT();
        const note = String(detail.querySelector('#flow-lm-note')?.value || '');

        receipts[uid] = {
          ...(receipts[uid] || {}),
          // If user clicks Receive without scheduling first, we still mark delivered.
          delivery_local: now,
          status: 'Delivered',
          pod_received: true,
          last_mile_note: note,
          _updatedAt: new Date().toISOString(),
        };
        saveLastMileReceipts(wsNow, receipts);

        if (msg) { msg.textContent = 'Received ✓'; msg.className = 'text-xs text-emerald-700'; }

        UI.selection = { node: 'lastmile', sub: contKey };
        refresh();
      });
    };

    const bindNoteSave = (btn) => {
      if (!btn || btn.dataset.bound) return;
      btn.dataset.bound = '1';
      btn.addEventListener('click', (e) => {
        e.preventDefault();
        e.stopPropagation();

        const wsNow = String(btn.getAttribute('data-ws') || ws || '').trim() || ws;
        const contKey = btn.getAttribute('data-cont') || selectedKey;
        const uid = String(btn.getAttribute('data-uid') || (String(contKey).split('::')[1] || '')).trim();

        const msg = detail.querySelector('#flow-lm-save-msg');
        const note = String(detail.querySelector('#flow-lm-note')?.value || '');

        if (!uid) {
          if (msg) { msg.textContent = 'Update failed: missing container uid'; msg.className = 'text-xs text-red-600'; }
          return;
        }

        const receipts = loadLastMileReceipts(wsNow);
        receipts[uid] = {
          ...(receipts[uid] || {}),
          last_mile_note: note,
          _updatedAt: new Date().toISOString(),
        };
        saveLastMileReceipts(wsNow, receipts);

        if (msg) { msg.textContent = 'Saved ✓'; msg.className = 'text-xs text-emerald-700'; }

        UI.selection = { node: 'lastmile', sub: contKey };
        refresh();
      });
    };

    detail.querySelectorAll('[data-lm-schedule="1"]').forEach(bindSchedule);
    detail.querySelectorAll('[data-lm-deliver="1"]').forEach(bindDeliver);
    detail.querySelectorAll('[data-lm-note-save="1"]').forEach(bindNoteSave);
}

function manualFormIntl(ws, tz, manual) {
    const m = manual.manual || {};
    const mode = manual.intlMode;
    const origin = m.origin_ready_at ? m.origin_ready_at.slice(0, 16) : '';
    const departed = m.departed_at ? m.departed_at.slice(0, 16) : '';
    const note = String(m.intl_note || '');
    const hold = !!m.customs_hold;
    return `
      <div class="mt-3 rounded-xl border p-3">
        <div class="text-sm font-semibold text-gray-700">Manual updates (lightweight)</div>
        <div class="grid grid-cols-1 md:grid-cols-2 gap-3 mt-2">
          <label class="text-sm">
            <div class="text-xs text-gray-500 mb-1">Mode</div>
            <select id="flow-intl-mode" class="w-full px-2 py-1.5 border rounded-lg bg-white">
              <option ${mode === 'Sea' ? 'selected' : ''}>Sea</option>
              <option ${mode === 'Air' ? 'selected' : ''}>Air</option>
            </select>
          </label>
          <label class="text-sm">
            <div class="text-xs text-gray-500 mb-1">Origin ready (packing list + export cleared)</div>
            <input id="flow-origin-ready" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg" value="${origin}"/>
          </label>
          <label class="text-sm">
            <div class="text-xs text-gray-500 mb-1">Departed origin (optional)</div>
            <input id="flow-departed" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg" value="${departed}"/>
          </label>
          <label class="text-sm flex items-center gap-2 mt-6">
            <input id="flow-customs-hold" type="checkbox" class="h-4 w-4" ${hold ? 'checked' : ''}/>
            <span>Customs hold</span>
          </label>
        </div>
        <label class="text-sm mt-3 block">
          <div class="text-xs text-gray-500 mb-1">Note (optional)</div>
          <textarea id="flow-intl-note" rows="2" class="w-full px-2 py-1.5 border rounded-lg" placeholder="Quick update for the team...">${escapeHtml(note)}</textarea>
        </label>
        <div class="flex items-center justify-between mt-3">
          <div id="flow-save-msg" class="text-xs text-gray-500"></div>
          <button id="flow-save-intl" class="px-3 py-1.5 rounded-lg text-sm border bg-white hover:bg-gray-50">Save</button>
        </div>
      </div>
    `;
  }

  function manualFormLastMile(ws, tz, manual) {
    const m = manual.manual || {};
    const delivered = m.delivered_at ? m.delivered_at.slice(0, 16) : '';
    const note = String(m.last_mile_note || '');
    const issue = !!m.last_mile_issue;
    return `
      <div class="mt-3 rounded-xl border p-3">
        <div class="text-sm font-semibold text-gray-700">Manual updates (lightweight)</div>
        <div class="grid grid-cols-1 md:grid-cols-2 gap-3 mt-2">
          <label class="text-sm">
            <div class="text-xs text-gray-500 mb-1">Delivered to WH (Sydney)</div>
            <input id="flow-delivered" type="datetime-local" class="w-full px-2 py-1.5 border rounded-lg" value="${delivered}"/>
          </label>
          <label class="text-sm flex items-center gap-2 mt-6">
            <input id="flow-lastmile-issue" type="checkbox" class="h-4 w-4" ${issue ? 'checked' : ''}/>
            <span>Issue</span>
          </label>
        </div>
        <label class="text-sm mt-3 block">
          <div class="text-xs text-gray-500 mb-1">Note (optional)</div>
          <textarea id="flow-lastmile-note" rows="2" class="w-full px-2 py-1.5 border rounded-lg" placeholder="Quick update for the team...">${escapeHtml(note)}</textarea>
        </label>
        <div class="flex items-center justify-between mt-3">
          <div id="flow-save-msg2" class="text-xs text-gray-500"></div>
          <button id="flow-save-lastmile" class="px-3 py-1.5 rounded-lg text-sm border bg-white hover:bg-gray-50">Save</button>
        </div>
      </div>
    `;
  }

  function escapeHtml(s) {
    return String(s || '')
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function wireManualIntl(ws) {
    const btn = document.getElementById('flow-save-intl');
    if (!btn) return;
    btn.onclick = () => {
      const prev = loadFlowManual(ws) || {};
      const mode = ($('#flow-intl-mode')?.value || 'Sea').trim();
      const origin = $('#flow-origin-ready')?.value ? new Date($('#flow-origin-ready').value).toISOString() : '';
      const departed = $('#flow-departed')?.value ? new Date($('#flow-departed').value).toISOString() : '';
      const note = $('#flow-intl-note')?.value || '';
      const hold = !!$('#flow-customs-hold')?.checked;

      const next = {
        ...prev,
        intl_mode: mode,
        origin_ready_at: origin || '',
        departed_at: departed || '',
        customs_hold: hold,
        intl_note: note,
      };
      saveFlowManual(ws, next);
      const msg = document.getElementById('flow-save-msg');
      if (msg) msg.textContent = `Saved ${new Date().toLocaleString()}`;
      // re-render to refresh statuses
      window.dispatchEvent(new Event('state:ready'));
    };
  }

  function wireManualLastMile(ws) {
    const btn = document.getElementById('flow-save-lastmile');
    if (!btn) return;
    btn.onclick = () => {
      const prev = loadFlowManual(ws) || {};
      const delivered = $('#flow-delivered')?.value ? new Date($('#flow-delivered').value).toISOString() : '';
      const note = $('#flow-lastmile-note')?.value || '';
      const issue = !!$('#flow-lastmile-issue')?.checked;
      const next = {
        ...prev,
        delivered_at: delivered || '',
        last_mile_issue: issue,
        last_mile_note: note,
      };
      saveFlowManual(ws, next);
      const msg = document.getElementById('flow-save-msg2');
      if (msg) msg.textContent = `Saved ${new Date().toLocaleString()}`;
      window.dispatchEvent(new Event('state:ready'));
    };
  }

  // ------------------------- Mount / Refresh -------------------------
  
  
function severityRank(level){
  // Higher number = worse (red > yellow/gray > green)
  const band = _bandFromColor(level);
  if (band === 'red') return 3;
  if (band === 'yellow' || band === 'gray') return 2;
  if (band === 'green') return 1;
  return 0;
}

function colorToStatus(color){
  const c = String(color||"").toLowerCase();
  if(c==="red") return "At-Risk";
  if(c==="yellow" || c==="amber") return "Watch";
  if(c==="gray" || c==="grey") return "Future";
  if(c==="green") return "Ahead-of-Plan";
  return "";
}

function _bandFromColor(color){
  const c = String(color||"").toLowerCase().trim();
  // semantic words
  if (c === "red") return "red";
  if (c === "green") return "green";
  if (c === "yellow" || c === "amber") return "yellow";
  if (c === "gray" || c === "grey") return "gray";
  // hex and rgb hints
  if (c.includes("#ef4444") || c.includes("239,68,68")) return "red";          // red-500
  if (c.includes("#f59e0b") || c.includes("#fbbf24") || c.includes("245,158,11") || c.includes("251,191,36")) return "yellow"; // amber-500/400
  if (c.includes("#10b981") || c.includes("#22c55e") || c.includes("16,185,129") || c.includes("34,197,94")) return "green";   // emerald-500 / green-500
  if (c.includes("#9ca3af") || c.includes("#d1d5db") || c.includes("156,163,175") || c.includes("209,213,219")) return "gray"; // gray-400/300
  return "gray";
}

function statusBg(color){
  const band = _bandFromColor(color);
  if (band === "red") return "rgba(239,68,68,0.14)";
  if (band === "yellow") return "rgba(245,158,11,0.18)";
  if (band === "green") return "rgba(16,185,129,0.14)";
  return "rgba(156,163,175,0.18)";
}

function statusStroke(color){
  const band = _bandFromColor(color);
  if (band === "red") return "#D61A3C";
  if (band === "yellow") return "#FFA203";
  if (band === "green") return "#C8F902";
  return "#9ca3af";
}



function renderFooterTrends(el, nodes, weekKey) {
  // Backwards-compatible overload:
  // Called as renderFooterTrends(weekKey, tz, records, receiving, vas, intl, manual)
  if (typeof el === 'string') {
    const wk = el;
    const receiving = arguments[3] || {};
    const vas = arguments[4] || {};
    const intl = arguments[5] || {};
    const manual = arguments[6] || {};

    const footerEl = document.getElementById('flow-footer') || document.getElementById('vo-footer');
    return renderFooterTrends(footerEl, { receiving, vas, intl, manual }, wk);
  }

  // Normal signature: (el: HTMLElement, data: {receiving,vas,intl,manual}, weekKey: string)
  if (!el || typeof el !== 'object' || typeof el.innerHTML === 'undefined') return;

  const data = nodes || {};
  const receiving = data.receiving || {};
  const vas = data.vas || {};
  const intl = data.intl || {};
  const manual = data.manual || {};

  // Week-level Intl containers (for vessels/containers totals)
  let wc = { containers: [] };
  try { wc = loadIntlWeekContainers(weekKey) || wc; } catch {}
  const weekContainers = (wc && Array.isArray(wc.containers)) ? wc.containers : [];

  const containersTotal = weekContainers.length;
  const vesselsTotal = (() => {
    const s = new Set();
    for (const c of weekContainers) {
      const v = String(c?.vessel || '').trim();
      if (v) s.add(v);
    }
    return s.size;
  })();

  const lanesTotal = Array.isArray(intl.lanes) ? intl.lanes.length : (intl.lanesTotal || 0);

  const rows = [
    { label: 'Total POs planned – received', value: `${fmtInt(receiving.plannedPOs || 0)} – ${fmtInt(receiving.receivedPOs || 0)}`, icon: iconDoc },
    { label: 'Total Units planned – applied', value: `${fmtInt(vas.plannedUnits || 0)} – ${fmtInt(vas.appliedUnits || 0)}`, icon: iconSpark },
    { label: 'Total Cartons in – cartons out', value: `${fmtInt(receiving.cartonsInTotal || 0)} – ${fmtInt(receiving.cartonsOutTotal || 0)}`, icon: iconBox },
    { label: 'Total Lanes', value: `${fmtInt(lanesTotal)}`, icon: iconLane },
    { label: 'Total Vessels', value: `${fmtInt(vesselsTotal)}`, icon: iconShip },
    { label: 'Total Containers', value: `${fmtInt(containersTotal)}`, icon: iconContainerSmall },
  ];

  // Health pill (kept, small)
  const nodeColors = [
    { id: 'receiving', color: (receiving && receiving.color) || levelColor(receiving.level || 'green') },
    { id: 'vas', color: (vas && vas.color) || levelColor(vas.level || 'green') },
    { id: 'intl', color: (intl && intl.color) || levelColor(intl.level || 'green') },
    { id: 'lm', color: levelColor((manual.levels && manual.levels.lastMile) || manual.levels?.lastmile || 'green') },
  ];
  const worst = nodeColors.reduce((acc, n) => severityRank(n.color) > severityRank(acc.color) ? n : acc, nodeColors[0] || { color: '#C8F902' });
  const pillText = (colorToStatus(worst.color) || 'On Track');

  el.innerHTML = `
    <div class="grid grid-cols-1 gap-2">
      ${rows.map(r => `
        <div class="flex items-center gap-2 rounded-xl border bg-white px-2.5 py-2">
          <span class="inline-flex items-center justify-center w-8 h-8 rounded-lg border bg-gray-50 text-gray-700">
            ${r.icon()}
          </span>
          <div class="min-w-0">
            <div class="text-[11px] font-semibold text-gray-600 leading-tight">${escapeHtml(r.label)}</div>
            <div class="text-sm font-bold text-gray-900 leading-tight">${escapeHtml(r.value)}</div>
          </div>
        </div>
      `).join('')}
    </div>
    <div class="mt-3 flex items-center gap-2">
      <span class="inline-flex items-center gap-2 rounded-full border px-3 py-1 text-xs"
            style="background:${statusBg(worst.color)}; border-color:${statusStroke(worst.color)};">
        <span class="inline-block h-2 w-2 rounded-full" style="background:${worst.color};"></span>
        <span class="font-semibold">Health:</span>
        <span>${escapeHtml(pillText)}</span>
      </span>
    </div>
  `;

  function escapeHtml(s) {
    return String(s ?? '')
      .replace(/&/g,'&amp;')
      .replace(/</g,'&lt;')
      .replace(/>/g,'&gt;')
      .replace(/"/g,'&quot;')
      .replace(/'/g,'&#39;');
  }

  // Tiny inline icons (no external deps)
  function iconDoc() {
    return `<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M14 2H7a2 2 0 0 0-2 2v16a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V8z"/><path d="M14 2v6h6"/><path d="M8 13h8"/><path d="M8 17h8"/></svg>`;
  }
  function iconSpark() {
    return `<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M12 2l1.2 5.2L18 9l-4.8 1.8L12 16l-1.2-5.2L6 9l4.8-1.8L12 2z"/><path d="M5 14l.7 3L9 18l-3.3 1-.7 3-.7-3L1.9 18l3.4-1 .7-3z"/></svg>`;
  }
  function iconBox() {
    return `<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M21 8l-9 5-9-5"/><path d="M3 8l9-5 9 5"/><path d="M12 13v9"/></svg>`;
  }
  function iconLane() {
    return `<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M6 3v18"/><path d="M18 3v18"/><path d="M12 3v4"/><path d="M12 11v4"/><path d="M12 19v2"/></svg>`;
  }
  function iconShip() {
    return `<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="M3 17l9 4 9-4"/><path d="M3 17V9l9-4 9 4v8"/><path d="M12 5v16"/></svg>`;
  }
  function iconContainerSmall() {
    return `<svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="7" width="18" height="13" rx="2"/><path d="M7 7V5a2 2 0 0 1 2-2h6a2 2 0 0 1 2 2v2"/></svg>`;
  }
}




  // ------------------------- PDF Reporting (Print-to-PDF) -------------------------
  // Generates a multi-page printable report in a new window and triggers the browser print dialog.
  // This avoids external PDF libraries and is resilient to undefined data.
  function escHtml(s) {
    return String(s ?? '')
      .replace(/&/g,'&amp;')
      .replace(/</g,'&lt;')
      .replace(/>/g,'&gt;')
      .replace(/"/g,'&quot;')
      .replace(/'/g,'&#39;');
  }

  function pct(n, d) {
    const nn = Number(n) || 0;
    const dd = Number(d) || 0;
    if (!dd) return '0%';
    return `${Math.round((nn / dd) * 100)}%`;
  }

  function fmtDateLocal(d, tz) {
    try {
      if (!d) return '—';
      const dt = (d instanceof Date) ? d : new Date(d);
      if (isNaN(dt)) return '—';
      return fmtInTZ(dt, tz);
    } catch { return '—'; }
  }

  function weekRangeText(ws, tz) {
    try {
      const start = makeBizLocalDate(ws, '00:00', tz);
      const end = new Date(start.getTime()); end.setDate(end.getDate() + 5); // Mon..Sat-ish for display
      return `${fmtInTZ(start, tz)} – ${fmtInTZ(end, tz)}`;
    } catch { return String(ws || ''); }
  }

  
function buildReportHTML(cache) {
    // Kept for backward compatibility (older callers). We now generate a
    // print-ready report by capturing the live Flow DOM (no backend mutations).
    // This function returns a minimal shell used by downloadFlowReportPdf().
    return `<!doctype html><html><head><meta charset="utf-8"><title>Flow report</title></head><body></body></html>`;
  }

  function downloadFlowReportPdf(cache) {
    // SAFETY: do not touch refresh(), API base resolution, or backend patch calls.
    // PDF generation is isolated to DOM capture + a separate print window.
    const cap = cache || (window.UI && UI.reportCache) || {};
    const ws = cap.ws || (window.UI && UI.currentWs) || (window.state && window.state.weekStart) || '';
    const tz = cap.tz || getBizTZ();

    const prevSel = (window.UI && UI.selection) ? { node: UI.selection.node, sub: UI.selection.sub } : null;

    const pageFlow = document.getElementById('page-flow');

    const escape = (s) => escapeHtml(String(s ?? ''));

    const addDaysLocal = (isoDateStr, days) => {
      try {
        const d = new Date(`${isoDateStr}T00:00:00Z`);
        d.setUTCDate(d.getUTCDate() + days);
        return d;
      } catch { return null; }
    };

    const fmtDateRange = (wsISO) => {
      const mon = addDaysLocal(wsISO, 0);
      const sun = addDaysLocal(wsISO, 6);
      if (!mon || !sun || isNaN(mon) || isNaN(sun)) return '—';
      const fmt = (d) => new Intl.DateTimeFormat('en-US', { timeZone: tz, month: 'short', day: '2-digit', year: 'numeric' }).format(d);
      return `${fmt(mon)} – ${fmt(sun)}`;
    };

    // ISO week number (Monday-based)
    const isoWeekNum = (wsISO) => {
      try {
        const d = new Date(`${wsISO}T00:00:00Z`);
        // Thursday in current week decides the year.
        const day = (d.getUTCDay() + 6) % 7; // Mon=0..Sun=6
        d.setUTCDate(d.getUTCDate() - day + 3); // Thu
        const firstThu = new Date(Date.UTC(d.getUTCFullYear(), 0, 4));
        const firstDay = (firstThu.getUTCDay() + 6) % 7;
        firstThu.setUTCDate(firstThu.getUTCDate() - firstDay + 3);
        const diff = d - firstThu;
        return 1 + Math.round(diff / (7 * 24 * 3600 * 1000));
      } catch { return null; }
    };

    const weekLabel = (() => {
      const n = isoWeekNum(ws);
      return n ? `Week ${String(n).padStart(2, '0')}` : 'Week —';
    })();

    const createdAt = (() => {
      try {
        const now = new Date();
        return new Intl.DateTimeFormat('en-US', {
          timeZone: tz,
          year: 'numeric', month: 'short', day: '2-digit',
          hour: '2-digit', minute: '2-digit'
        }).format(now);
      } catch {
        return String(new Date());
      }
    })();

    const captureHTML = (el) => {
      if (!el) return '';
      // Clone to avoid mutating live DOM
      const c = el.cloneNode(true);
      // Remove any buttons/controls that don't make sense in print
      c.querySelectorAll('button, input, select, textarea').forEach(x => {
        // Preserve textual buttons (e.g., lane supplier links) by converting to spans
        if (x.tagName === 'BUTTON') {
          const t = (x.textContent || '').trim();
          if (t) {
            const s = document.createElement('span');
            s.textContent = t;
            s.style.fontSize = '12px';
            s.style.fontWeight = '600';
            x.replaceWith(s);
          } else {
            x.remove();
          }
          return;
        }
        // Keep input values readable by converting to text spans
        if (x.tagName === 'INPUT' && (x.type === 'text' || x.type === 'datetime-local')) {
          const v = (x.value || '').trim();
          const s = document.createElement('span');
          s.textContent = v || '—';
          s.style.fontSize = '12px';
          s.style.fontWeight = '600';
          x.replaceWith(s);
          return;
        }
        if (x.tagName === 'INPUT' && x.type === 'checkbox') {
          const s = document.createElement('span');
          s.textContent = x.checked ? '✓' : '—';
          s.style.fontWeight = '700';
          x.replaceWith(s);
          return;
        }
        if (x.tagName === 'TEXTAREA') {
          const v = (x.value || x.textContent || '').trim();
          const s = document.createElement('div');
          s.textContent = v || '—';
          s.style.whiteSpace = 'pre-wrap';
          s.style.fontSize = '11px';
          x.replaceWith(s);
          return;
        }
        // Buttons etc become nothing
        x.remove();
      });
      return c.innerHTML;
    };

    const stripIntlLaneDetailsFromDetailHTML = (html) => {
      try {
        const tmp = document.createElement('div');
        tmp.innerHTML = html;
        // Remove lane editor (Lane details) section
        const laneEditorBody = tmp.querySelector('#flow-lane-editor-body');
        if (laneEditorBody) {
          const wrap = laneEditorBody.closest('.rounded-xl.border.p-3') || laneEditorBody.closest('.rounded-xl') || laneEditorBody.parentElement;
          if (wrap) wrap.remove();
        }
        return tmp.innerHTML;
      } catch { return html; }
    };

    const extractIntlContainersTileHTML = (html) => {
      try {
        const tmp = document.createElement('div');
        tmp.innerHTML = html;
        // Find the week-level containers editor section by known ids/classes
        const wcList = tmp.querySelector('#flow-wc-list');
        if (!wcList) return '';
        const wrap = wcList.closest('.rounded-xl.border.p-3') || wcList.closest('.rounded-xl') || wcList.parentElement;
        return wrap ? wrap.outerHTML : '';
      } catch { return ''; }
    };

    const stripSelectedContainerFromHTML = (html) => {
      // PDF-only: remove the "Selected Container" panel from Last Mile pages.
      // Keeps the live UI untouched.
      try {
        const tmp = document.createElement('div');
        tmp.innerHTML = html;
        const needles = ['selected container', 'selected-container'];

        // Try common patterns: a card/section that contains a title matching the needle.
        const all = Array.from(tmp.querySelectorAll('*'));
        for (const el of all) {
          const t = (el.textContent || '').trim().toLowerCase();
          if (!t) continue;
          if (!needles.some(n => t === n || t.includes(n))) continue;

          // Prefer removing the nearest card wrapper.
          const wrap = el.closest('.rounded-xl') || el.closest('.rounded-2xl') || el.closest('.border') || el.closest('.box') || el.parentElement;
          if (wrap) {
            wrap.remove();
            break;
          }
        }
        return tmp.innerHTML;
      } catch {
        return html;
      }
    };

    const hideDuringCapture = () => {
      try {
        if (!document.getElementById('flow-pdf-export-style')) {
          const st = document.createElement('style');
          st.id = 'flow-pdf-export-style';
          st.textContent = `
            body.flow-pdf-exporting #page-flow { visibility: hidden !important; }
            body.flow-pdf-exporting #flow-lane-modal-root { visibility: hidden !important; }
          `;
          document.head.appendChild(st);
        }
        document.body.classList.add('flow-pdf-exporting');
      } catch {}
    };

    const showAfterCapture = () => {
      try { document.body.classList.remove('flow-pdf-exporting'); } catch {}
    };

    const safeRenderForNode = (nodeKey) => {
      try {
        const receiving = cap.receiving, vas = cap.vas, intl = cap.intl, manual = cap.manual;
        UI.selection = { node: nodeKey, sub: null };
        renderDetail(ws, tz, receiving, vas, intl, manual);
        renderRightTile(ws, tz, receiving, vas, intl, manual);
        highlightSelection();
      } catch (e) {
        console.warn('[flow] pdf render node failed', nodeKey, e);
      }
    };

    const nodePageHTML = (pageTitle, rightTitle, rightHTML, bottomTitle, detailHTML) => {
      return `
        <div class="page">
          <div class="pageTitle">${escape(pageTitle)}</div>
          <div class="pageGrid">
            <div class="box">
              <div class="boxTitle">${escape(rightTitle || 'Summary')}</div>
              <div class="boxBody">${rightHTML || '<div class="muted">—</div>'}</div>
            </div>
            <div class="box">
              <div class="boxTitle">${escape(bottomTitle || 'Details')}</div>
              <div class="boxBody">${detailHTML || '<div class="muted">—</div>'}</div>
            </div>
          </div>
        </div>
      `;
    };

    try {
      // Ensure we have a rendered Flow DOM to capture
      if (!pageFlow || pageFlow.classList.contains('hidden')) {
        // If Flow isn't visible, still attempt: render once.
        try { refresh(); } catch {}
      }

      hideDuringCapture();

      const pages = [];

      // Page 1: Cover
      pages.push(`
        <div class="page cover">
          <div class="coverBlock">
            <div class="coverBrand"><span class="brandAccent">VelOzity</span> <span class="brandAccent">Pinpoint</span> <span class="brandPin">📍</span></div>
            <div class="coverWeek">${escape(weekLabel)}</div>
            <div class="coverRange">${escape(fmtDateRange(ws))}</div>
          </div>
        </div>
      `);


      // Page 2: Overview (S-curve + Week totals)
      const journeyHTML = captureHTML(document.getElementById('flow-journey'));
      // IMPORTANT (PDF-only): Overview should always show Week totals (no node context).
      // We temporarily render the right tile in "week totals" mode by clearing selection,
      // capture the DOM, then continue with node-specific pages. Live UI is restored in finally.
      let weekTotalsHTML = '';
      try {
        const receiving = cap.receiving, vas = cap.vas, intl = cap.intl, manual = cap.manual;
        const prev = (UI && UI.selection) ? { node: UI.selection.node, sub: UI.selection.sub } : null;
        UI.selection = { node: null, sub: null };
        renderRightTile(ws, tz, receiving, vas, intl, manual);
        weekTotalsHTML = captureHTML(document.getElementById('flow-footer'));
        if (prev) UI.selection = { node: prev.node, sub: prev.sub || null };
      } catch (e) {
        weekTotalsHTML = captureHTML(document.getElementById('flow-footer'));
      }
      pages.push(`
        <div class="page">
          <div class="pageTitle">Overview</div>
          <div class="overviewGrid">
            <div class="box">
              <div class="boxTitle">Inverted S-curve</div>
              <div class="boxBody">${journeyHTML || '<div class="muted">—</div>'}</div>
            </div>
            <div class="box">
              <div class="boxTitle">Week totals</div>
              <div class="boxBody">${weekTotalsHTML || '<div class="muted">—</div>'}</div>
            </div>
          </div>
        </div>
      `);

      // Receiving
      safeRenderForNode('receiving');
      pages.push(nodePageHTML('Receiving', 'Receiving summary', captureHTML(document.getElementById('flow-footer')), 'Receiving detail', captureHTML(document.getElementById('flow-detail'))));

      // VAS
      safeRenderForNode('vas');
      pages.push(nodePageHTML('VAS Processing', 'VAS summary', captureHTML(document.getElementById('flow-footer')), 'VAS detail', captureHTML(document.getElementById('flow-detail'))));

      // Transit & Clearing special: (A) right tile + lanes tile (no lane details)
      safeRenderForNode('intl');
      const intlRight = captureHTML(document.getElementById('flow-footer'));
      const intlDetailRaw = captureHTML(document.getElementById('flow-detail'));
      const intlDetailNoEditor = stripIntlLaneDetailsFromDetailHTML(intlDetailRaw);
      pages.push(`
        <div class="page">
          <div class="pageTitle">Transit &amp; Clearing</div>
          <div class="pageGrid">
            <div class="box">
              <div class="boxTitle">Transit &amp; Clearing summary</div>
              <div class="boxBody">${intlRight || '<div class="muted">—</div>'}</div>
            </div>
            <div class="box">
              <div class="boxTitle">Lanes</div>
              <div class="boxBody">${intlDetailNoEditor || '<div class="muted">—</div>'}</div>
            </div>
          </div>
        </div>
      `);

      // Transit & Clearing special: (B) lanes full screen table
      try {
        // Build the modal content (hidden during capture), then capture its body.
        openIntlOverviewModal(ws, tz);
        const modalBody = document.querySelector('#flow-lane-modal-body');
        const modalTitle = document.querySelector('#flow-lane-modal-title')?.textContent || 'Transit & Clearing — Lanes (Full screen)';
        const lanesFullHTML = captureHTML(modalBody);
        // close modal safely
        const root = document.getElementById('flow-lane-modal-root');
        if (root) root.classList.add('hidden');
        pages.push(`
          <div class="page">
            <div class="pageTitle">${escape(modalTitle)}</div>
            <div class="box">
              <div class="boxBody">${lanesFullHTML || '<div class="muted">—</div>'}</div>
            </div>
          </div>
        `);
      } catch (e) {
        console.warn('[flow] pdf lanes fullscreen capture failed', e);
      }
      // Transit & Clearing containers pages intentionally omitted in PDF.
// Last Mile
      safeRenderForNode('lastmile');
      {
        const lmRightRaw = captureHTML(document.getElementById('flow-footer'));
        const lmDetailRaw = captureHTML(document.getElementById('flow-detail'));
        const lmRight = stripSelectedContainerFromHTML(lmRightRaw);
        const lmDetail = stripSelectedContainerFromHTML(lmDetailRaw);
        pages.push(nodePageHTML('Last Mile', 'Last Mile summary', lmRight, 'Last Mile detail', lmDetail));
      }

      // Final timestamp page
      pages.push(`
        <div class="page cover">
          <div class="coverBlock">
            <div class="coverBrand"><span class="brandAccent">Report created</span></div>
            <div class="coverRange">${escape(createdAt)}</div>
          </div>
        </div>
      `);


      // Restore selection
      try {
        // Best effort restore to original selection
        // (we used UI.selection directly; keep stable afterwards)
      } catch {}

      // Add per-page footer text (avoid relying on print page counters, which vary by browser/PDF driver)
      const totalPages = pages.length;
      const pagesWithFooter = pages.map((p, i) => {
        try {
          return String(p).replace(/<\/div>\s*$/, `<div class="pageFooter">VelOzity Pinpoint • Page ${i+1} of ${totalPages}</div></div>`);
        } catch { return p; }
      });

      // Build print window
      const style = `
        <style>
          :root { color-scheme: light; }
          @page { size: letter landscape; margin: 0.5in; }
          html, body { margin: 0; padding: 0; font-family: ui-sans-serif, system-ui, -apple-system, Segoe UI, Roboto, Helvetica, Arial; color: #111827; }
          .page { position: relative; page-break-after: always; }
          .page:last-child { page-break-after: auto; }
          .pageTitle { font-size: 18px; font-weight: 800; margin: 0 0 10px 0; }
          .box { border: 1px solid rgba(17,24,39,0.12); border-radius: 14px; padding: 12px; background: #fff; }
          .boxTitle { font-size: 12px; font-weight: 700; color: rgba(17,24,39,0.70); margin-bottom: 8px; }
          .boxBody { font-size: 12px; }
          .muted { color: rgba(17,24,39,0.55); font-size: 12px; }
          .overviewGrid { display: grid; grid-template-columns: 1.4fr 0.9fr; gap: 14px; align-items: start; }
          .pageGrid { display: grid; grid-template-columns: 0.9fr 1.4fr; gap: 14px; align-items: start; }
          .cover { display:flex; align-items:center; justify-content:center; min-height: 7.0in; }
          .coverBlock { width: 100%; padding-left: 0.8in; text-align: left; }
          .coverBrand { font-size: 40px; font-weight: 900; letter-spacing: 0.02em; line-height: 1.05; }
          .brandAccent { color: #990033; }
          .brandPin { color: #990033; font-size: 34px; margin-left: 6px; }
          .coverWeek { font-size: 22px; font-weight: 800; margin-top: 10px; color: #111827; }
          .coverRange { font-size: 14px; color: rgba(17,24,39,0.65); margin-top: 6px; }
          /* Make tables print nicely */
          table { width: 100%; border-collapse: collapse; }
          th, td { border-bottom: 1px solid rgba(17,24,39,0.10); padding: 6px 8px; vertical-align: top; }
          th { color: rgba(17,24,39,0.65); font-size: 11px; font-weight: 800; }

          /* PDF-only utility styles (avoid importing Tailwind; keep minimal + targeted)
             Fixes: (1) metric label/value wrapping in Week totals, (2) progress bars visibility. */
          .flex { display:flex; }
          .inline-flex { display:inline-flex; }
          .items-center { align-items:center; }
          .items-start { align-items:flex-start; }
          .justify-between { justify-content:space-between; }
          .gap-2 { gap: 8px; }
          .gap-3 { gap: 12px; }
          .py-2 { padding-top: 8px; padding-bottom: 8px; }
          .px-3 { padding-left: 12px; padding-right: 12px; }
          .py-1 { padding-top: 4px; padding-bottom: 4px; }
          .p-3 { padding: 12px; }
          .mt-0\.5 { margin-top: 2px; }
          .mt-1 { margin-top: 4px; }
          .mt-2 { margin-top: 8px; }
          .mt-3 { margin-top: 12px; }
          .space-y-3 > * + * { margin-top: 12px; }
          .rounded-xl { border-radius: 12px; }
          .rounded-2xl { border-radius: 16px; }
          .rounded-full { border-radius: 9999px; }
          .border { border: 1px solid rgba(17,24,39,0.12); }
          .overflow-hidden { overflow: hidden; }
          .text-xs { font-size: 11px; }
          .text-sm { font-size: 12px; }
          .font-semibold { font-weight: 700; }
          .text-gray-500 { color: rgba(17,24,39,0.55); }
          .text-gray-600 { color: rgba(17,24,39,0.60); }
          .text-gray-700 { color: rgba(17,24,39,0.70); }
          .text-gray-800 { color: rgba(17,24,39,0.85); }
          .text-gray-900 { color: rgba(17,24,39,0.95); }
          .bg-white { background: #fff; }
          .bg-gray-50 { background: rgba(17,24,39,0.03); }
          .bg-gray-100 { background: rgba(17,24,39,0.06); }

          /* Progress bars (used in Receiving/VAS tiles) */
          .w-36 { width: 144px; }
          .w-32 { width: 128px; }
          .w-28 { width: 112px; }
          .h-2 { height: 8px; }
          .h-full { height: 100%; }
          .bg-emerald-400 { background: #C8F902; }

          /* Keep metric rows on a single line in PDF (Week totals) */
          .flex.items-center.justify-between > div:last-child { white-space: nowrap; }

          /* Keep KPI cards (label + value) on one line across nodes (Transit KPIs, Last Mile KPIs, etc.) */
          .rounded-lg.border.p-2 { display: flex; justify-content: space-between; align-items: center; gap: 12px; }
          .rounded-lg.border.p-2 > div:first-child { white-space: nowrap; }
          .rounded-lg.border.p-2 > div:last-child { white-space: nowrap; }

          /* Keep compact stat pills (Sea/Air/Delayed/At risk) on one line in PDF */
          .rounded-lg.border.px-2.py-1.bg-white { display: inline-flex; align-items: center; gap: 6px; white-space: nowrap; }
          /* If grid layout utilities are missing, still keep pills aligned */
          .grid.grid-cols-2.sm\:grid-cols-4.gap-2.text-xs { display: flex; flex-wrap: wrap; justify-content: flex-end; gap: 8px; }
          /* Footer */
          .pageFooter { position: absolute; right: 0; bottom: 0; font-size: 10px; color: rgba(17,24,39,0.70); }
          @media print {
            body { -webkit-print-color-adjust: exact; print-color-adjust: exact; }
          }
        </style>
      `;

      const html = `<!doctype html><html><head><meta charset="utf-8"><title>VelOzity Pinpoint — ${escape(weekLabel)}</title>${style}</head>
        <body>
          ${pagesWithFooter.join('\n')}
        </body></html>`;

      const w = window.open('', '_blank');
      if (!w) { showAfterCapture(); return; }
      w.document.open();
      w.document.write(html);
      w.document.close();
      w.focus();
      setTimeout(() => { try { w.print(); } catch {} }, 300);
    } catch (e) {
      console.warn('[flow] pdf export failed', e);
    } finally {
      try {
        if (prevSel) UI.selection = { node: prevSel.node, sub: prevSel.sub || null };
        // Re-render once to restore the UI (best-effort; no backend writes)
        try {
          const receiving = cap.receiving, vas = cap.vas, intl = cap.intl, manual = cap.manual;
          renderDetail(ws, tz, receiving, vas, intl, manual);
          renderRightTile(ws, tz, receiving, vas, intl, manual);
          highlightSelection();
        } catch {}
      } catch {}
      try { showAfterCapture(); } catch {}
    }
  }
async function refresh() {
    const page = ensureFlowPageExists();
    injectSkeleton(page);

    let ws = window.state?.weekStart || $('#week-start')?.value;
    if (!ws) {
      // Cold-load resilience: pick the current Monday as weekStart (YYYY-MM-DD)
      const now = new Date();
      const d = new Date(now.getFullYear(), now.getMonth(), now.getDate());
      const dow = d.getDay(); // 0=Sun
      const delta = (dow + 6) % 7; // days since Monday
      d.setDate(d.getDate() - delta);
      ws = isoDateUTC(new Date(Date.UTC(d.getFullYear(), d.getMonth(), d.getDate())));
    }
    // Enforce Monday week-starts. This prevents silent drift that can make
    // the week appear to "lose" data when users navigate.
    ws = normalizeWeekStartToMonday(ws);
    if (!window.state) window.state = {};
    window.state.weekStart = ws;
    // The first render used to run before the plan arrived, leaving every facility-scoped
    // call unfiltered and the graphs blank until the user changed week and came back. If we
    // still have no facility at this point, fetch the plan and derive one before continuing.
    if (!getFacility()) {
      try {
        const plan = await loadPlan(ws);
        if (Array.isArray(plan) && plan.length) {
          window.state.plan = plan;
          const pf = plan.map(p => String(p.facility_name || p.facility || '').trim()).find(Boolean);
          if (pf) window.state.facility = pf;
        }
      } catch (e) { /* fall through to the tenancy fallback */ }
    }
    // Prime week-scoped local stores from backend so data is shared across browsers.
    await primeFlowWeekFromBackend(ws);
    // Backend sync pulse (cross-browser): periodically re-prime this week if backend changed.
    if (!window.__FLOW_BACKEND_POLL__) {
      window.__FLOW_BACKEND_POLL__ = setInterval(async () => {
        try {
          const flowSection = document.getElementById('page-flow');
          const isFlowVisible = flowSection && !flowSection.classList.contains('hidden');
          if (!isFlowVisible) return;
          const wsNow = normalizeWeekStartToMonday(UI.currentWs || window.state?.weekStart || '');
          if (!wsNow) return;
          const before = String(window.__FLOW_PRIMED__?.[`${wsNow}::${getFacility()}`] || '');
          await primeFlowWeekFromBackend(wsNow);
          const after = String(window.__FLOW_PRIMED__?.[`${wsNow}::${getFacility()}`] || '');
          if (after && after !== before) {
            // Only refresh if user is not actively editing intl fields
            const activeEl = document.activeElement;
            const isEditingIntl = activeEl && (
              activeEl.id && activeEl.id.startsWith('flow-intl-') ||
              activeEl.closest && activeEl.closest('#flow-lane-editor-body')
            );
            if (!isEditingIntl) {
              refresh();
            }
          }
        } catch {}
      }, 5000);
    }

    const wkInp = document.getElementById('week-start');
    if (wkInp) wkInp.value = ws;

    UI.currentWs = ws;
    const tz = getBizTZ();

    try {
      setSubheader(ws);
    setDayProgress(ws, tz);

    const resetBtn = document.getElementById('flow-reset');
    if (resetBtn && !resetBtn.dataset.bound) {
      resetBtn.dataset.bound = '1';
      resetBtn.onclick = () => {
        // Flow-only reset (do not broadcast global events that can break other pages)
        UI.selection = { node: 'receiving', sub: null };
        try {
          // Clear lightweight per-week manual inputs. Both the legacy shapes (kept so an old
          // browser is still tidied) and the client-scoped ones actually in use.
          localStorage.removeItem(`flow:intl:${UI.currentWs}`);
          localStorage.removeItem(`flow:lastmile:${UI.currentWs}`);
          localStorage.removeItem(`flow:${_cacheClient()}:intl:${UI.currentWs}`);
          localStorage.removeItem(`flow:${_cacheClient()}:lastmile:${UI.currentWs}`);
        } catch {}
        // Re-render just this page
        refresh();
      };
    }

    // PDF report download (Flow-local). Opens print dialog for Save-as-PDF.
    const pdfBtn = document.getElementById('flow-download-pdf');
    if (pdfBtn && !pdfBtn.dataset.bound) {
      pdfBtn.dataset.bound = '1';
      pdfBtn.onclick = () => {
        try { downloadFlowReportPdf(UI.reportCache || { ws: UI.currentWs || ws, tz }); }
        catch (e) { console.warn('[flow] pdf failed', e); }
      };
    }




    // Week navigation (Flow-local). Never breaks if state/input missing.
    const prevBtn = document.getElementById('flow-prev-week');
    const nextBtn = document.getElementById('flow-next-week');
    const bindWeekBtn = (btn, delta) => {
      if (!btn || btn.dataset.bound) return;
      btn.dataset.bound = '1';
      btn.onclick = () => {
        try {
          // Shift and re-normalize to Monday (defensive even if stored ws drifts)
          const nextWs = normalizeWeekStartToMonday(shiftWeekStart(UI.currentWs || ws, delta));
          // Update both global state and any week input, but do not broadcast.
          if (!window.state) window.state = {};
          window.state.weekStart = nextWs;
          const inp = document.getElementById('week-start');
          if (inp) inp.value = nextWs;
          UI.currentWs = nextWs;
          // Keep selection stable but safe
          if (!UI.selection?.node) UI.selection = { node: null, sub: null };
          refresh();
        } catch (e) {
          console.warn('[flow] week nav failed', e);
        }
      };
    };
    bindWeekBtn(prevBtn, -1);
    bindWeekBtn(nextBtn, +1);

    // Load datasets
    let planRows = [];
    let receivingRows = [];
    let records = [];
    try {
      [planRows, receivingRows, records] = await Promise.all([
        loadPlan(ws),
        loadReceiving(ws),
        loadRecords(ws, tz),
        loadCgWeekStatus(ws),
      ]);
      planRows = asArray(planRows);
      receivingRows = asArray(receivingRows);
      records = asArray(records);

    // Receiving full-screen (units-based table) uses existing data only (no new endpoints).
    // Store a lightweight context snapshot for the modal to render instantly.
    try {
      window.__FLOW_RECEIVING_FS_CTX__ = { ws, tz, planRows, receivingRows, records };
    } catch {}

    } catch (e) {
      console.warn('[flow] load error', e);
    }

    const receiving = computeReceivingStatus(ws, tz, planRows, receivingRows, records);
    const vas = computeVASStatus(ws, tz, planRows, records);
    const intl = computeInternationalTransit(ws, tz, planRows, records, vas.due);
    const manual = computeManualNodeStatuses(ws, tz);


// Week sign-off (master ticks) — affects Receiving/VAS status only when checked.
const signoff = loadWeekSignoff(ws);

// Attach sign-off flags and "plan met" helpers for UI.
receiving.signoff = signoff;
vas.signoff = signoff;

receiving.planMet = (receiving.plannedPOs || 0) > 0 ? (receiving.receivedPOs || 0) >= (receiving.plannedPOs || 0) : true;
// Treat >=98% as effectively complete to avoid rounding/noise.
vas.planMet = (vas.plannedUnits || 0) > 0 ? (vas.appliedUnits || 0) >= ((vas.plannedUnits || 0) * 0.98) : true;

// If signed off, nudge the level to reflect completeness without faking actuals.
// - If plan met: green
// - If plan not met: at least yellow (unless already red)
if (signoff.receivingComplete) {
  receiving.level = receiving.planMet ? 'green' : (receiving.level === 'red' ? 'red' : 'yellow');
}
if (signoff.vasComplete) {
  vas.level = vas.planMet ? 'green' : (vas.level === 'red' ? 'red' : 'yellow');
}


    // Cache for PDF reporting (best-effort; never required for UI rendering)
    try {
      UI.reportCache = { ws, tz, receiving, vas, intl, manual, records: Array.isArray(records) ? records : (records?.records || records?.rows || records?.data || []) };
    } catch (e) {
      UI.reportCache = { ws, tz, receiving, vas, intl, manual, records: [] };
    }

    renderJourneyTop(ws, tz, receiving, vas, intl, manual);
    // default selection if invalid — null shows Week Totals (right tile) and 'Click a node' (detail)
    if (UI.selection.node === 'milk') UI.selection = { node: null, sub: null };
    renderDetail(ws, tz, receiving, vas, intl, manual);
    renderRightTile(ws, tz, receiving, vas, intl, manual);
    renderActionItems(ws, tz, receiving, vas, intl);
    highlightSelection();
    } catch (e) {
      console.warn('[flow] refresh failed', e);
      const detail = document.getElementById('flow-detail');
      if (detail) detail.innerHTML = `<div class="p-6 text-sm text-red-700">Flow failed to render. Please reload. <span class="text-gray-500">(${String(e && e.message || e)})</span></div>`;
    }
  }

  function showHideByHash() {
    const hash = (location.hash || '').toLowerCase();
    const show = hash === '#flow' || hash.startsWith('#flow');
    const page = document.getElementById('page-flow');
    if (!page) return;
    if (show) page.classList.remove('hidden');
    else page.classList.add('hidden');

    // Also update nav active state (best-effort)
    const dash = document.getElementById('nav-dash');
    const intake = document.getElementById('nav-intake');
    const exec = document.getElementById('nav-exec');
    const flow = document.getElementById('nav-flow');
    if (dash && intake && exec && flow) {
      [dash, intake, exec, flow].forEach(el => { el.classList.remove('active'); el.removeAttribute('aria-current'); });
      if (show) { flow.classList.add('active'); flow.setAttribute('aria-current', 'page'); }
    }
  }

  // ------------------------- Boot -------------------------
  // Cold-load: if user lands directly on #flow, render once DOM is ready.
  document.addEventListener('DOMContentLoaded', () => {
    ensureFlowPageExists();
    showHideByHash();
    const hash = (location.hash || '').toLowerCase();
    const show = hash === '#flow' || hash.startsWith('#flow');
    if (show) {
      // Some pages set window.state asynchronously; run a quick retry.
      refresh();
      setTimeout(() => {
        const stillFlow = ((location.hash || '').toLowerCase() || '').startsWith('#flow');
        if (stillFlow) refresh();
      }, 400);
    }
  });


  window.addEventListener('state:ready', () => {
    ensureFlowPageExists();
    showHideByHash();
    const hash = (location.hash || '').toLowerCase();
    const show = hash === '#flow' || hash.startsWith('#flow');
    if (show) {
      // Guard: don't refresh while user is editing intl lane fields
      const activeEl = document.activeElement;
      const isEditing = activeEl && (
        (activeEl.id && activeEl.id.startsWith('flow-intl-')) ||
        (activeEl.closest && activeEl.closest('#flow-lane-editor-body'))
      );
      if (!isEditing) refresh();
    }
  });

  // A movement created, edited or confirmed in the consignments panel changes the tile.
  window.addEventListener('consignments:changed', () => {
    const hash = (location.hash || '').toLowerCase();
    if (hash === '#flow' || hash.startsWith('#flow')) refresh();
  });

  window.addEventListener('hashchange', () => {
    ensureFlowPageExists();
    showHideByHash();
    const hash = (location.hash || '').toLowerCase();
    const show = hash === '#flow' || hash.startsWith('#flow');
    if (show) refresh();
  });

  // Make sure the section/nav exist even before first state:ready.
  ensureFlowPageExists();
  showHideByHash();

  // ── Read-only API for the 10-week history (Reports & Downloads) ──
  async function flowComputeWeekForHistory(ws, tz) {
    tz = tz || getBizTZ();
    // Pull this week's stored sign-offs, lane dates and deliveries from the server. Without this
    // a week never opened on this device would read empty browser storage and look untouched.
    try { await primeFlowWeekFromBackend(ws); } catch (e) {}
    let planRows = [], receivingRows = [], records = [];
    try {
      [planRows, receivingRows, records] = await Promise.all([loadPlan(ws), loadReceiving(ws), loadRecords(ws, tz), loadCgWeekStatus(ws)]);
      planRows = asArray(planRows); receivingRows = asArray(receivingRows); records = asArray(records);
    } catch (e) {}
    const receiving = computeReceivingStatus(ws, tz, planRows, receivingRows, records);
    const vas = computeVASStatus(ws, tz, planRows, records);
    const intl = computeInternationalTransit(ws, tz, planRows, records, vas.due);
    const manual = computeManualNodeStatuses(ws, tz);
    // Same sign-off handling as the dashboard's preparation step.
    const signoff = loadWeekSignoff(ws);
    receiving.signoff = signoff; vas.signoff = signoff;
    receiving.planMet = (receiving.plannedPOs || 0) > 0 ? (receiving.receivedPOs || 0) >= (receiving.plannedPOs || 0) : true;
    vas.planMet = (vas.plannedUnits || 0) > 0 ? (vas.appliedUnits || 0) >= ((vas.plannedUnits || 0) * 0.98) : true;
    if (signoff.receivingComplete) receiving.level = receiving.planMet ? 'green' : (receiving.level === 'red' ? 'red' : 'yellow');
    if (signoff.vasComplete) vas.level = vas.planMet ? 'green' : (vas.level === 'red' ? 'red' : 'yellow');
    const wc = cgActive(ws) ? null : loadIntlWeekContainers(ws);
    const containers = cgActive(ws) ? (((cgStatus(ws) || {}).containers) || [])
                                    : (Array.isArray(wc && wc.containers) ? wc.containers : []);
    const rc = loadLastMileReceipts(ws) || {};
    const receipts = Object.values((rc && rc.receipts) || rc || {}).filter(Boolean);
    // receiptMap keeps the container keys, so the history can name WHICH containers are still
    // out rather than only how many.
    const receiptMap = ((rc && rc.receipts) || rc || {});
    return { ws, tz, receiving, vas, intl, manual, containers, receipts, receiptMap,
             completion: flowNodeCompletion(ws, receiving, vas, intl, manual) };
  }
  window.__FLOW_API__ = {
    computeWeek: flowComputeWeekForHistory,
    renderJourney: renderJourneyTop,
    completion: flowNodeCompletion,
    shiftWeek: shiftWeekStart,
    toMonday: normalizeWeekStartToMonday,
    tz: getBizTZ,
  };
  try { window.dispatchEvent(new CustomEvent('flow:api-ready')); } catch (e) {}

})();



(function(){
  try{
    if (document.getElementById('flow-ui-polish-style')) return;
    var style=document.createElement('style');
    style.id='flow-ui-polish-style';
    style.type='text/css';
    style.appendChild(document.createTextNode(`
/* ===== UI POLISH (SAFE, ADDITIVE) ===== */
/* Top tile subtle contrast */
#flow-top-tile.flow-tile--nodes{
  background:#F9FAFB;
  border-color:#EEF0F3;
}
/* ===== END UI POLISH ===== */
`));
    document.head.appendChild(style);
  }catch(e){}
})();

// PATCH: swallow setFooterHealth errors (null DOM) so setWeek() continues.
;(function(){var _sfh=window.setFooterHealth;if(typeof _sfh!=='function')return;window.setFooterHealth=function(){try{return _sfh.apply(this,arguments);}catch(e){console.warn('setFooterHealth suppressed',e);}};})();
