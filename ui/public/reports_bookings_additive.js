/* ── Pinpoint: Reports page — the Bookings group for door-to-door clients ──
   Adds a "Bookings" group at the top of the Reports page for a client with capability bookings:
   Bookings & transit, Supplier punctuality — Excel downloads built by the API from the same data the
   Dashboard, Pickups and Bookings pages show. A window (from / to, default the last 90 days) sits in
   the group header; live bookings are always included. Re-applies after every render of the page. */
(function () {
  'use strict';
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const apiBase = () => (document.querySelector('meta[name="api-base"]')?.content || window.apiBase || '').replace(/\/+$/, '');
  async function tok() { if (window.Clerk?.session) { try { return await window.Clerk.session.getToken(); } catch (e) {} } return null; }
  const caps = () => Array.isArray(window.pinpointCaps) ? window.pinpointCaps : null;
  const ymd = (d) => d.toISOString().slice(0, 10);
  const st = { from: ymd(new Date(Date.now() - 90 * 86400000)), to: ymd(new Date()), busy: {} };
  const ICON = { bookings: '<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="#990033" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><path d="M3 7h13l5 5v5H3z"/><circle cx="7.5" cy="17.5" r="1.8"/><circle cx="17" cy="17.5" r="1.8"/><path d="M16 7v5h5"/></svg>', suppliers: '<svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="#990033" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></svg>' };
  const REPORTS = [
    { key: 'bookings', name: 'Bookings & transit', desc: 'Every booking with the six stages planned vs actual, the need-by verdict, units, containers, the three price lines and documents; a Lines sheet by PO and SKU.', path: '/bookings/reports/bookings.xlsx' },
    { key: 'suppliers', name: 'Supplier punctuality', desc: 'Per supplier: pickups collected on the goods-ready day, late, average and worst slip, documents in; every collection on a Pickups sheet.', path: '/bookings/reports/suppliers.xlsx' },
  ];
  function card(r) {
    return `<div data-rb-card="${r.key}" style="background:#fff;border-radius:10px;border:0.5px solid rgba(0,0,0,0.07);padding:14px 16px;display:flex;align-items:flex-start;gap:12px;">
      <div style="flex-shrink:0;width:36px;height:36px;border-radius:9px;background:#F5F5F7;display:flex;align-items:center;justify-content:center;">${ICON[r.key]}</div>
      <div style="flex:1;min-width:0;">
        <div style="display:flex;align-items:flex-start;justify-content:space-between;gap:8px;margin-bottom:4px;">
          <div style="font-size:12px;font-weight:500;color:#1C1C1E;line-height:1.3;">${esc(r.name)}</div>
          <button data-rb-dl="${r.key}" style="flex-shrink:0;width:28px;height:28px;border-radius:7px;background:#1C1C1E;border:none;cursor:pointer;display:flex;align-items:center;justify-content:center;" title="Download ${esc(r.name)}"><svg width="12" height="12" viewBox="0 0 12 12" fill="none"><path d="M6 1v7M3 5l3 3 3-3M1 10h10" stroke="#fff" stroke-width="1.4" stroke-linecap="round" stroke-linejoin="round"/></svg></button>
        </div>
        <div style="font-size:10px;color:#6E6E73;line-height:1.4;margin-bottom:8px;">${esc(r.desc)}</div>
        <div style="display:flex;align-items:center;gap:6px;"><span style="font-size:9px;font-weight:600;padding:2px 7px;border-radius:6px;font-family:monospace;background:#E8F5E9;color:#2E7D32">XLSX</span><span style="font-size:9px;color:#AEAEB2;">Client · VelOzity</span><span data-rb-msg="${r.key}" style="font-size:9.5px;color:#6E6E73;margin-left:auto"></span></div>
      </div></div>`;
  }
  function groupHtml() {
    return `<div id="rp-bookings-group" style="background:#fff;border:0.5px solid rgba(0,0,0,0.08);border-radius:12px;overflow:hidden;margin-bottom:14px;">
      <div style="padding:12px 18px;border-bottom:0.5px solid rgba(0,0,0,0.06);display:flex;align-items:center;justify-content:space-between;gap:10px;flex-wrap:wrap;">
        <div style="font-size:12px;font-weight:500;color:#1C1C1E;display:flex;align-items:center;gap:8px;"><span>Bookings</span><span style="font-size:9px;background:#F5F5F7;color:#AEAEB2;padding:2px 8px;border-radius:10px;">2 reports</span></div>
        <div style="display:flex;align-items:center;gap:6px;font-size:10px;color:#6E6E73;"><span>window</span><input type="date" data-rb-from value="${st.from}" style="height:26px;border:0.5px solid rgba(0,0,0,.14);border-radius:7px;padding:0 6px;font:inherit;font-size:10.5px;"><span>to</span><input type="date" data-rb-to value="${st.to}" style="height:26px;border:0.5px solid rgba(0,0,0,.14);border-radius:7px;padding:0 6px;font:inherit;font-size:10.5px;"><span style="color:#AEAEB2">· live bookings always included</span></div>
      </div>
      <div style="padding:8px 12px;"><div style="display:grid;grid-template-columns:1fr 1fr;gap:0;">${REPORTS.map((r, i) => `<div style="padding:6px;${i % 2 ? 'background:rgba(0,0,0,0.015);border-radius:8px;' : ''}">${card(r)}</div>`).join('')}</div></div></div>`;
  }
  async function download(key, root) {
    const r = REPORTS.find(x => x.key === key); const msg = root.querySelector(`[data-rb-msg="${key}"]`); if (st.busy[key]) return; st.busy[key] = true; if (msg) msg.textContent = 'building…';
    try { const t = await tok(); const headers = {}; if (t) headers.Authorization = 'Bearer ' + t; if (window.pinpointClient) headers['x-pinpoint-client'] = window.pinpointClient;
      const path = window.pinpointPartnerOps ? r.path.replace('/bookings/reports/', '/partner/ops/reports/') : r.path;   // the partner's copy: same workbook, no money column
      const res = await fetch(apiBase() + path + `?from=${encodeURIComponent(st.from)}&to=${encodeURIComponent(st.to)}`, { headers }); if (!res.ok) { let j = null; try { j = await res.json(); } catch (_) {} throw new Error((j && (j.message || j.error)) || 'HTTP ' + res.status); }
      const blob = await res.blob(); const cd = res.headers.get('content-disposition') || ''; const m = cd.match(/filename="([^"]+)"/); const a = document.createElement('a'); a.href = URL.createObjectURL(blob); a.download = m ? m[1] : `${r.key}.xlsx`; document.body.appendChild(a); a.click(); setTimeout(() => { URL.revokeObjectURL(a.href); a.remove(); }, 1500); if (msg) msg.textContent = 'downloaded'; }
    catch (e) { if (msg) msg.textContent = e.message; }
    finally { st.busy[key] = false; setTimeout(() => { if (msg && /downloaded/.test(msg.textContent)) msg.textContent = ''; }, 4000); }
  }
  function apply(root) {
    root = root || document.getElementById('page-reports'); const c = caps(); if (!root || !c) return;
    const want = c.includes('bookings'); let g = root.querySelector('#rp-bookings-group');
    if (!want) { if (g) g.remove(); return; }
    if (!g) { const hdr = root.querySelector('#rp-week-header'); const wrap = document.createElement('div'); wrap.innerHTML = groupHtml(); g = wrap.firstElementChild; const note = root.querySelector('#rp-caps-note'); if (note) note.insertAdjacentElement('afterend', g); else if (hdr) hdr.insertAdjacentElement('afterend', g); else root.prepend(g); }
    // the partner sees the Bookings group alone: the rest of the Reports page is ICONIC's and reads data a partner is refused
    if (window.pinpointPartnerOps) { [...g.parentElement.children].forEach(ch => { if (ch !== g && !ch.contains(g)) ch.style.display = 'none'; }); const wrapTitle = g.parentElement.querySelector('[style*="font-size:22px"]'); if (wrapTitle && wrapTitle.parentElement) { wrapTitle.parentElement.style.display = ''; wrapTitle.parentElement.querySelectorAll('button').forEach(b => b.remove()); } const d = g.querySelector('[data-rb-card="bookings"] div[style*="font-size:10px"]'); if (d) d.textContent = 'Every booking with the six stages planned vs actual, the need-by verdict, units, containers and documents; a Lines sheet by PO and SKU.'; }
    g.querySelector('[data-rb-from]').onchange = (e) => { st.from = e.target.value || st.from; }; g.querySelector('[data-rb-to]').onchange = (e) => { st.to = e.target.value || st.to; };
    g.querySelectorAll('[data-rb-dl]').forEach(b => b.onclick = () => download(b.getAttribute('data-rb-dl'), g));
  }
  function wrap() {
    const orig = window.renderReportsPage; if (typeof orig !== 'function' || orig.__rbWrapped) return false;
    const w = function (container) { const r = orig.apply(this, arguments); try { apply(container || document.getElementById('page-reports')); } catch (e) { console.warn('[reports bookings]', e.message); } return r; };
    w.__rbWrapped = true; window.renderReportsPage = w; return true;
  }
  if (!wrap()) document.addEventListener('DOMContentLoaded', wrap);
  window.addEventListener('tenancy:ready', () => { try { apply(); } catch (_) {} });
  window._reportsBookings = { apply, state: st, REPORTS, download };
})();
