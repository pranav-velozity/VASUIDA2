/* ── Pinpoint: Reports page, trimmed to the client's capabilities ──
   The Reports page is one static set of cards written for ICONIC. A second client with the
   `reports` page sees only the cards its capabilities fit: Stock Status for anyone with Reports,
   Transit & Clearing for a client on the shared board (live_map / transit_clearing), Supplier
   Timeliness for a client with Receiving. The VAS / UID / shipment-ticket / APO cards need the
   ICONIC capabilities and stay hidden for everyone else. Groups with nothing left are hidden, the
   "N reports" badges recount, and "Download All" (the ICONIC consolidated workbook) needs Week Hub.

   Wraps window.renderReportsPage; re-applies on tenancy:ready. Subtractive only. */
(function () {
  'use strict';
  // card title → any one of these capabilities shows it
  const NEED = {
    'Applied UIDs Export': ['vas_ops'], 'PO × SKU Summary': ['vas_ops'], 'PO Summary': ['vas_ops'], 'Mobile Bin Export': ['vas_ops'],
    'Shipment Summary': ['iconic_sftp', 'freight_lanes'], 'Shipment Details': ['iconic_sftp', 'freight_lanes'], 'PO Container / AWB': ['iconic_sftp', 'freight_lanes'],
    'Transit & Clearing Status': ['live_map', 'transit_clearing', 'freight_lanes'],
    'Ops Summary Report': ['vas_ops'], 'Stock Status': ['reports'], 'Cost Utilisation Report': ['vas_ops'], 'Monthly Client Report': ['vas_ops'],
    'Supplier Cost Allocation': ['vas_ops'], 'Air PO Milestone Report': ['vas_ops', 'freight_lanes'], 'Supplier Timeliness': ['receiving_ops'], 'Supplier Discrepancy Reporting': ['non_compliance', 'vas_ops'],
  };
  const caps = () => Array.isArray(window.pinpointCaps) ? window.pinpointCaps : null;
  function apply(root) {
    const c = caps(); if (!c || !root) return;   // no capability list yet → leave the page as it is (role gating still applies)
    const has = (list) => list.some(k => c.includes(k));
    // Once an element's style is touched the browser re-serialises it ("border-radius: 10px"), so match
    // the authored styles with a tolerant regex, not an attribute-substring selector.
    const styled = (el, re) => re.test(el.getAttribute('style') || '');
    const up = (el, re) => { let n = el; while (n && n !== root) { if (n.tagName === 'DIV' && styled(n, re)) return n; n = n.parentElement; } return null; };
    const CARD = /border-radius:\s*10px/, GROUP = /border-radius:\s*12px[^"]*overflow:\s*hidden/;
    root.querySelectorAll('[data-proxy]').forEach(btn => { const card = up(btn, CARD); if (!card) return; const title = (btn.getAttribute('title') || '').replace(/^Download\s+/, '').trim(); const need = NEED[title]; if (!need) return; const wrap = card.parentElement && /padding:\s*6px/.test(card.parentElement.getAttribute('style') || '') ? card.parentElement : card; wrap.style.display = has(need) ? '' : 'none'; wrap.setAttribute('data-rc', has(need) ? 'on' : 'off'); });
    // groups: hide a group with nothing left; recount its badge
    [...root.querySelectorAll('div')].filter(g => styled(g, GROUP)).forEach(g => { if (g.id === 'apo-section') { g.style.display = has(['apo_generator']) ? '' : 'none'; return; }
      const cards = [...g.querySelectorAll('[data-proxy]')]; if (!cards.length) return; const on = cards.filter(b => { const w = b.closest('[data-rc]'); return !w || w.getAttribute('data-rc') === 'on'; }).length;
      g.style.display = on ? '' : 'none'; const badge = [...g.querySelectorAll('span')].find(s => /^\d+ reports?$/.test(s.textContent.trim())); if (badge) badge.textContent = on + (on === 1 ? ' report' : ' reports'); });
    const all = root.querySelector('#btn-consolidated-download'); if (all) all.style.display = has(['week_hub']) ? '' : 'none';
    // a client with none of the ICONIC sets gets a line saying what the page holds for them
    let note = root.querySelector('#rp-caps-note'); const trimmed = Object.keys(NEED).some(t => !has(NEED[t]));
    if (trimmed && !has(['vas_ops'])) { if (!note) { note = document.createElement('div'); note.id = 'rp-caps-note'; note.style.cssText = 'font-size:11px;color:#6E6E73;margin:-6px 0 14px;'; const hdr = root.querySelector('#rp-week-header'); if (hdr) hdr.insertAdjacentElement('afterend', note); } note.textContent = 'Reports for this client: the week\'s stock status against plan, transit and clearing by lane, and supplier timeliness against the goods-ready date. The Products page has the product summary as a workbook.'; }
    else if (note) note.remove();
  }
  function wrap() {
    const orig = window.renderReportsPage; if (typeof orig !== 'function' || orig.__rcWrapped) return false;
    const w = function (container) { const r = orig.apply(this, arguments); try { apply(container || document.getElementById('page-reports')); } catch (e) { console.warn('[reports caps]', e.message); } return r; };
    w.__rcWrapped = true; window.renderReportsPage = w; return true;
  }
  if (!wrap()) document.addEventListener('DOMContentLoaded', wrap);
  window.addEventListener('tenancy:ready', () => { try { apply(document.getElementById('page-reports')); } catch (_) {} });
  window._reportsCaps = { apply, NEED };
})();
