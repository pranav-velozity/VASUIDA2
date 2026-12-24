/* ── VelOzity Pinpoint — Air Freight Quotes (client surface) v1 ──
   Panel on the Week Hub plus the request modal.

   Three deliberate choices:

   1. Everything lives behind one toolbar button beside Upload Plan. No permanent panel —
      the Week Hub is busy enough, and quotes are an occasional action, not a daily read.

   2. The button carries a count badge when quotes are awaiting approval. Without the
      panel there is nothing else to signal it, and a released quote sitting unseen is the
      one failure this workflow cannot afford.

   3. The modal carries its OWN week selector rather than inheriting the page's week, and
      lists ALL quotes regardless of week. Quotes run several weeks ahead of the plan
      upload — a request raised in week 35 is usually for week 40 — so inheriting the
      displayed week would be backwards, and a week filter would hide what was just
      raised. Nothing pre-fills from the plan, because there is no plan yet.

   Nothing in this file references cost or margin. The server never sends them to a client;
   this module must never start asking. */
;(function () {
  'use strict';

  const BRAND = '#990033', DARK = '#1C1C1E', MID = '#6E6E73', LIGHT = '#AEAEB2';
  const AMBER = '#B7791F', GREEN = '#1B7F3B', RED = '#B33F40';
  const LIFT = '0 1px 2px rgba(0,0,0,0.04), 0 4px 12px rgba(0,0,0,0.06)';

  let _on = false, _capClient = null, _data = null, _vendors = [], _q = '';

  const el = id => document.getElementById(id);
  const esc = s => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;' }[c]));
  const nf = n => Number(n || 0).toLocaleString();
  const money = (n, c) => n == null ? '—' : (c || 'USD') + ' ' + Number(n).toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const apiBase = () => (document.querySelector('meta[name="api-base"]')?.content || window.apiBase || '').replace(/\/+$/, '');

  async function tok() { if (window.Clerk?.session) { try { return await window.Clerk.session.getToken(); } catch (e) {} } return null; }
  async function req(path, opts) {
    const t = await tok(), o = opts || {};
    const headers = { 'Content-Type': 'application/json', ...(o.headers || {}) };
    if (t) headers.Authorization = 'Bearer ' + t;
    if (window.pinpointClient) headers['x-pinpoint-client'] = window.pinpointClient;
    const r = await fetch(apiBase() + path, { ...o, headers });
    const txt = await r.text(); let d = null;
    try { d = txt ? JSON.parse(txt) : null; } catch (e) { d = txt; }
    if (!r.ok) { const e = new Error((d && d.error) || ('HTTP ' + r.status)); e.status = r.status; throw e; }
    return d;
  }

  // ── week helpers ──
  // ISO week number, so the selector can be labelled the way the client talks about it
  // ("Week 40") while Pinpoint keys on the Monday date underneath.
  function isoWeek(d) {
    const t = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate()));
    t.setUTCDate(t.getUTCDate() + 4 - (t.getUTCDay() || 7));
    const y0 = new Date(Date.UTC(t.getUTCFullYear(), 0, 1));
    return Math.ceil((((t - y0) / 86400000) + 1) / 7);
  }
  function mondayOf(d) {
    const x = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate()));
    x.setUTCDate(x.getUTCDate() - ((x.getUTCDay() + 6) % 7));
    return x;
  }
  const fmtDay = d => d.toLocaleDateString(undefined, { day: 'numeric', month: 'short', year: 'numeric', timeZone: 'UTC' });
  // Four weeks back through twenty-six ahead. Past weeks stay selectable but flagged —
  // retrospective quotes happen, and blocking them just moves the conversation to email.
  function weekOptions() {
    const base = mondayOf(new Date()), out = [];
    for (let i = -4; i <= 26; i++) {
      const d = new Date(base); d.setUTCDate(d.getUTCDate() + i * 7);
      out.push({ value: d.toISOString().slice(0, 10), week: isoWeek(d), date: fmtDay(d), past: i < 0, next: i === 1 });
    }
    return out;
  }

  function styles() {
    if (el('aq-styles')) return;
    const s = document.createElement('style'); s.id = 'aq-styles';
    s.textContent = `
      .aq-s{font-size:10px;color:${LIGHT};margin-top:2px;}
      #aq-btn-open{display:inline-flex !important;flex-direction:row !important;
        align-items:center !important;justify-content:center !important;flex-wrap:nowrap !important;
        gap:6px !important;white-space:nowrap !important;line-height:1 !important;
        min-width:140px !important;padding:7px 18px !important;font-size:11px !important;
        font-weight:500 !important;color:#fff !important;background:${BRAND} !important;
        border:0.5px solid ${BRAND} !important;border-radius:8px !important;cursor:pointer;
        flex:0 0 auto !important;text-align:center;}
      #aq-btn-open svg{width:13px !important;height:13px !important;flex:0 0 auto !important;
        display:inline-block !important;vertical-align:middle;}
      #aq-btn-open span{display:inline-block !important;white-space:nowrap !important;}
      .aq-btn{border:0;border-radius:9px;background:${BRAND};color:#fff;
              font:600 12px inherit;padding:8px 14px;cursor:pointer;white-space:nowrap;}
      .aq-btn.ok{background:${GREEN};}
      .aq-btn.g{background:#fff;color:${DARK};border:.5px solid rgba(0,0,0,.16);}
      .aq-btn:disabled{opacity:.55;cursor:default;}
      /* Three across, two even rows. Six tiles in an auto-fit grid reflowed to an odd
         trailing row at most widths, which is what made it look unfinished. */
      .aq-tiles{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;margin:10px 0 4px;}
      @media (max-width:640px){ .aq-tiles{grid-template-columns:repeat(2,minmax(0,1fr));} }
      .aq-tile{border:.5px solid rgba(0,0,0,.09);border-radius:9px;padding:8px 10px;box-shadow:${LIFT};
               min-height:0;}
      .aq-tl{font-size:8px;font-weight:600;text-transform:uppercase;letter-spacing:.06em;color:${LIGHT};
             line-height:1.2;}
      .aq-tv{font-size:15px;font-weight:700;color:${DARK};margin-top:2px;font-variant-numeric:tabular-nums;
             letter-spacing:-.02em;line-height:1.15;}
      .aq-ts{font-size:9px;color:${LIGHT};margin-top:1px;line-height:1.25;}
      /* Fixed layout with declared widths. Auto layout let Vendor claim whatever a long
         company name needed and squeezed Quoted and the actions into wrapping. */
      table.aq{width:100%;border-collapse:collapse;font-size:11px;margin-top:8px;table-layout:fixed;}
      /* CBM takes 6%, found by trimming PO, vendor and actions — the three with slack.
         Fixed layout, so these must total 100 or the browser reflows them itself. */
      table.aq col.c-ref{width:8%;}  table.aq col.c-po{width:10%;}
      table.aq col.c-ven{width:13%;} table.aq col.c-ctn{width:6%;}
      table.aq col.c-unt{width:6%;}  table.aq col.c-cbm{width:6%;}
      table.aq col.c-kg{width:8%;}
      table.aq col.c-tr{width:7%;}   table.aq col.c-amt{width:10%;}
      table.aq col.c-st{width:9%;}   table.aq col.c-act{width:14%;}
      table.aq col.c-del{width:3%;}
      /* A replaced request is history. Struck through so it cannot be mistaken for the live
         one sitting beside it, with the reference and actions left readable. */
      table.aq tr.superseded td{opacity:.5;text-decoration:line-through;}
      table.aq tr.superseded td:first-child,
      table.aq tr.superseded td.act{text-decoration:none;}
      table.aq td.ven{word-break:break-word;line-height:1.35;}
      table.aq th{text-align:left;font-size:9px;text-transform:uppercase;letter-spacing:.05em;
                  color:${LIGHT};font-weight:600;padding:6px;border-bottom:.5px solid rgba(0,0,0,.08);}
      /* Numeric headers must follow their column, or they float left over right-aligned figures. */
      table.aq th.n{text-align:right;}
      table.aq td{padding:7px 6px;border-bottom:.5px solid rgba(0,0,0,.05);color:${DARK};vertical-align:middle;}
      /* Money and figures must never wrap — "USD" landing on its own line above the amount
         reads as two separate values. */
      table.aq td.n{text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap;}
      table.aq td.act{white-space:nowrap;text-align:right;}
      /* The PO list is the only free-growing column, so it is the one that gives up width. */
      table.aq td.po{max-width:190px;font-size:10px;color:${MID};line-height:1.35;
                     word-break:break-word;}
      .aq-st{display:flex;flex-direction:column;align-items:flex-start;gap:2px;white-space:nowrap;}
      .aq-pill{display:inline-block;font-size:9px;font-weight:600;padding:2px 7px;border-radius:20px;}
      .aq-none{font-size:11px;color:${LIGHT};padding:14px 2px;}
      /* Deliberately quiet — withdrawing is rare, and it should not compete with Approve. */
      .aq-del{border:0;background:none;color:${LIGHT};font-size:15px;line-height:1;
              cursor:pointer;padding:2px 5px;border-radius:6px;}
      .aq-del:hover{color:${RED};background:rgba(179,63,64,.08);}
      .aq-ov{position:fixed;inset:0;background:rgba(0,0,0,.34);z-index:9600;display:flex;
             align-items:flex-start;justify-content:center;padding:18px;overflow:auto;
             -webkit-backdrop-filter:blur(3px);backdrop-filter:blur(3px);}
      /* Wide enough for the quote table without horizontal scroll; the form stays
         comfortable inside it. */
      .aq-modal.aq-wide{width:min(1480px,100%)}
      .aq-modal{background:#fff;border-radius:16px;width:min(1200px,100%);padding:24px 28px 28px;
                box-shadow:0 18px 60px rgba(0,0,0,.22);}
      .aq-x{background:none;border:0;font-size:22px;line-height:1;color:${LIGHT};cursor:pointer;padding:0 2px;}
      .aq-x:hover{color:${DARK};}
      .aq-tabs{display:inline-flex;border:.5px solid rgba(0,0,0,.14);border-radius:9px;
               overflow:hidden;margin:14px 0 4px;}
      .aq-tab{border:0;background:#fff;color:${MID};font:600 11px inherit;padding:7px 15px;cursor:pointer;
              display:inline-flex;align-items:center;}
      .aq-sec{font-size:9px;font-weight:700;color:${LIGHT};text-transform:uppercase;
              letter-spacing:.06em;margin:16px 0 2px;}
      #aq-body{max-height:min(80vh,940px);overflow:auto;padding-right:4px;}
      .aq-lbl{display:block;font-size:11px;font-weight:600;color:${MID};margin:12px 0 4px;}
      .aq-in{width:100%;padding:9px 11px;border:.5px solid rgba(0,0,0,.14);border-radius:9px;
             font:inherit;font-size:13px;color:${DARK};background:#fff;}
      .aq-in:focus{outline:2px solid rgba(153,0,51,.22);outline-offset:1px;}
      .aq-row{display:grid;grid-template-columns:1fr 1fr;gap:12px;}
      .aq-chg{margin-top:14px;padding:11px 13px;background:#F5F5F7;border-radius:10px;}
      .aq-chg b{font-size:17px;}
      .aq-msg{margin-top:10px;padding:9px 11px;border-radius:8px;font-size:11px;}
    `;
    document.head.appendChild(s);
  }

  const STATE_STYLE = {
    submitted:   { t: 'Submitted',        c: MID,   b: 'rgba(0,0,0,.05)' },
    in_progress: { t: 'Pricing',          c: AMBER, b: 'rgba(183,121,31,.12)' },
    quoted:      { t: 'Pending approval', c: BRAND, b: 'rgba(153,0,51,.10)' },
    approved:    { t: 'Approved',         c: GREEN, b: 'rgba(27,127,59,.12)' },
    declined:    { t: 'Declined',         c: RED,   b: 'rgba(179,63,64,.12)' },
    expired:     { t: 'Expired',          c: LIGHT, b: 'rgba(0,0,0,.05)' },
  };
  const pill = st => { const s = STATE_STYLE[st] || STATE_STYLE.submitted;
    return `<span class="aq-pill" style="color:${s.c};background:${s.b}">${s.t}</span>`; };

  // ── mount: a button in the Week Hub action bar, next to Upload Plan ──
  function onWeekHub() {
    const h = (location.hash || '').toLowerCase();
    return h === '' || h === '#' || h.includes('week-hub') || h.includes('flow') || h.includes('dashboard');
  }

  // Matches wh-btn-upload's inline styling rather than importing a new visual language
  // into a toolbar that already has one.
  // A partner org inherits the capabilities of the client owning its facility, so the
  // capability check alone is not enough here. Air quotes are a client conversation.
  const isPartner = () => window.pinpointOrgType === 'partner';

  function ensureButton() {
    if (isPartner()) { const x = el('aq-btn-open'); if (x) x.remove(); return null; }
    let b = el('aq-btn-open');
    if (!b) {
      const anchor = el('wh-btn-upload'); if (!anchor || !anchor.parentNode) return null;
      b = document.createElement('button');
      b.id = 'aq-btn-open';
      b.style.transition = 'all .15s';   // everything else lives in the #aq-btn-open rule
      b.title = 'Request an air freight quote';
      b.addEventListener('click', openModal);
      anchor.parentNode.insertBefore(b, anchor);
    }
    return b;
  }

  function paintButton() {
    const b = ensureButton(); if (!b) return;
    const n = (_data && _data.awaiting_approval) || 0;
    b.innerHTML = `<svg width="13" height="13" viewBox="0 0 24 24" fill="none" stroke="currentColor"
        stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round" style="flex:0 0 auto;">
        <path d="M21 15.5 3 10V7l2 .5 1.5 2 4 1L9 4.5 11 5l3 4.5 6 1.6a1.6 1.6 0 0 1 0 3.1z"/></svg>`
      + `<span style="white-space:nowrap;">Air Quotes</span>`
      + (n ? `<span style="background:#fff;color:${BRAND};font-size:9px;font-weight:700;
           border-radius:20px;padding:1px 6px;margin-left:1px;">${n}</span>` : '');
  }

  // Quote being revised, if any. Cleared once the revision is submitted or the modal is
  // closed, so a stale source can never attach itself to an unrelated request.
  let _reviseFrom = null;

  // ── modal body: two views behind one button ──
  // Defaults to Quotes when something is awaiting approval, otherwise to the request form.
  // The alternative — always opening on the form — buries the one thing needing action.
  let _view = null;

  function tilesHtml() {
    // USD is the only currency air quotes use; the row amounts below are already hardcoded
    // to it, so the tiles must not diverge.
    const t = (_data && _data.tiles) || {}, cur = 'USD';
    if (!t.approved_count) return '';
    const tile = (label, value, sub) => `<div class="aq-tile">
      <div class="aq-tl">${esc(label)}</div><div class="aq-tv">${value}</div>
      <div class="aq-ts">${esc(sub || '')}</div></div>`;
    // Three unit rates in one row. Counts, spend and approval rate are VelOzity's numbers,
    // not the client's — they live on the internal Quote Review page.
    return `<div class="aq-tiles">
        ${tile('Per chargeable kg', t.per_chargeable_kg == null ? '—' : money(t.per_chargeable_kg, cur), 'not per gross kg · air freight only')}
        ${tile('Per carton', t.per_carton == null ? '—' : money(t.per_carton, cur), '')}
        ${tile('Per unit', t.per_unit == null ? '—' : money(t.per_unit, cur),
               t.per_unit == null ? 'no unit counts entered' : t.per_unit_basis + ' of ' + t.approved_count + ' quotes')}
      </div>
      <div class="aq-s" style="margin:2px 0 10px;">Averages cover approved air-freight quotes over a rolling ${t.window_weeks} weeks${t.courier && t.courier.n ? ` (${t.courier.n} courier quote${t.courier.n === 1 ? '' : 's'} left out &mdash; a different product)` : ''}. Air rates move seasonally &mdash; read them against the trend, not as a fixed benchmark.</div>`;
  }

  function rowsHtml(list, showAction) {
    return list.map(q => `<tr class="${q.superseded_by ? 'superseded' : ''}">
      <td><b>${esc(q.ref || '')}</b><div style="color:${LIGHT};font-size:10px;">${esc(q.week_label || q.week_start)}</div>
        ${q.superseded_by ? `<div style="color:${AMBER};font-size:9px;font-weight:600;">Replaced by ${esc(q.superseded_by)}</div>` : ''}</td>
      <td class="po" title="${esc(q.po_numbers || '')}">${esc(q.po_numbers || '—')}</td>
      <td class="ven">${esc(q.vendor)}</td>
      <td class="n">${nf(q.cartons)}</td>
      <td class="n">${q.units ? nf(q.units) : '—'}</td>
      <td class="n">${q.cbm ? Number(q.cbm).toFixed(2) : '—'}</td>
      <td class="n">${nf(q.chargeable_kg)}</td>
      <td>${q.transit_mode
        ? `<span class="aq-pill" style="color:${q.transit_mode === 'VOZAIR' ? BRAND : MID};background:${q.transit_mode === 'VOZAIR' ? 'rgba(153,0,51,.10)' : 'rgba(0,0,0,.05)'}">${esc(q.transit_mode)}</span>`
        : `<span style="color:${LIGHT}">—</span>`}</td>
      <td class="n">${q.quoted_amount == null ? '—' : money(q.quoted_amount, 'USD')}</td>
      <td><div class="aq-st">${pill(q.state)}${q.state === 'quoted' && q.valid_until ? `<span style="color:${LIGHT};font-size:9px;">until ${esc(q.valid_until)}</span>` : ''}</div></td>
      <td class="act">
        ${q.state === 'quoted'
          ? `<button class="aq-btn ok" data-ok="${esc(q.id)}" style="padding:5px 9px;">Approve</button>
             <button class="aq-btn g" data-no="${esc(q.id)}" style="padding:5px 9px;margin-left:4px;">Decline</button>`
          : (q.decided_at ? `<span style="color:${LIGHT};font-size:10px;" title="${esc(q.decided_by || '')}">${esc(String(q.decided_at).slice(0, 10))}${q.decided_by ? `<br>${esc(String(q.decided_by).split('@')[0])}` : ''}</span>` : '')}
        <button class="aq-btn g" data-rev="${esc(q.id)}" style="padding:5px 9px;margin-left:5px;"
                title="Start a new quote from this one">Revise</button>
      </td>
      <td class="act">${!['approved', 'declined'].includes(q.state)
          ? `<button class="aq-del" data-del="${esc(q.id)}" title="Withdraw this request">&times;</button>` : ''}
      </td></tr>`).join('');
  }

  const TH = `<colgroup>
      <col class="c-ref"><col class="c-po"><col class="c-ven"><col class="c-ctn"><col class="c-unt">
      <col class="c-cbm"><col class="c-kg"><col class="c-tr"><col class="c-amt"><col class="c-st"><col class="c-act"><col class="c-del">
    </colgroup>
    <thead><tr><th>Reference</th><th>PO number(s)</th><th>Vendor</th><th class="n">Cartons</th>
      <th class="n">Units</th><th class="n">CBM</th><th class="n">Chargeable kg</th><th>Transit</th>
      <th class="n">Quoted</th><th>Status</th><th></th><th></th></tr></thead>`;

  // Every field someone might have to hand: a Zendesk number from an email, a PO from a
  // packing list, a vendor name, a reference, an amount. Both lists arrive fully loaded —
  // all weeks in one payload — so filtering here is instant and complete. That is not true
  // of the EHP orders list, which pages and therefore searches server-side.
  function aqMatches(q, needle) {
    if (!needle) return true;
    const hay = [q.ref, q.zendesk_ticket, q.po_numbers, q.vendor, q.week_label, q.week_start,
                 q.state, q.transit_mode, q.origin, q.destination, q.client_note,
                 q.cartons, q.units, q.chargeable_kg, q.cbm, q.quoted_amount]
      .filter(v => v != null).join(' ').toLowerCase();
    // Every term must match, so "d&j 81317" narrows rather than widens.
    return needle.toLowerCase().split(/\s+/).filter(Boolean).every(t => hay.indexOf(t) >= 0);
  }

  function searchBar(count, total) {
    return `<div style="display:flex;gap:10px;align-items:center;margin:0 0 10px;">
      <input id="aq-search" placeholder="Search reference, Zendesk, PO, vendor, amount…"
             value="${esc(_q)}" autocomplete="off"
             style="flex:1;min-width:220px;padding:8px 11px;border:.5px solid rgba(0,0,0,.14);
                    border-radius:9px;font:inherit;font-size:12px;">
      ${_q ? `<span style="font-size:11px;color:${LIGHT};white-space:nowrap;">${count} of ${total}</span>
              <button class="aq-btn g" id="aq-clear" style="padding:6px 11px;">Clear</button>` : ''}
    </div>`;
  }

  function quotesHtml() {
    const allOpen = (_data && _data.open) || [], allHist = (_data && _data.history) || [];
    if (!allOpen.length && !allHist.length)
      return `<div class="aq-none">No quotes yet. Use <b>New request</b> above &mdash; you can raise one for any upcoming week without waiting for the plan.</div>`;
    const open = allOpen.filter(q => aqMatches(q, _q));
    const hist = allHist.filter(q => aqMatches(q, _q));
    const total = allOpen.length + allHist.length;
    if (_q && !open.length && !hist.length)
      return `${tilesHtml()}${searchBar(0, total)}
        <div class="aq-none">Nothing matches &ldquo;${esc(_q)}&rdquo;.</div>`;
    return `
      ${tilesHtml()}
      ${searchBar(open.length + hist.length, total)}
      <div class="aq-s" style="margin:0 0 8px;">All quoted prices are <b>door-to-door all-inclusive air freight</b> and exclude GST and customs clearance charges.</div>
      ${open.length ? `<div class="aq-sec">Open</div>
        <table class="aq">${TH}<tbody>${rowsHtml(open, true)}</tbody></table>` : ''}
      ${hist.length ? `<div class="aq-sec">History</div>
        <table class="aq">${TH}<tbody>${rowsHtml(hist, false)}</tbody></table>` : ''}`;
  }

  // Approve / decline. Confirmed with the amount, and recorded against the Clerk identity
  // rather than "whoever opened the email" — this commits spend.
  async function decide(id, decision) {
    const all = ((_data && _data.open) || []).concat((_data && _data.history) || []);
    const q = all.find(x => x.id === id) || {};
    const label = decision === 'approve' ? 'Approve' : 'Decline';
    if (!confirm(`${label} ${q.ref || 'this quote'}?\n\n${q.vendor || ''} · ${money(q.quoted_amount, 'USD')}\n\nThis is recorded against your Pinpoint login.`)) return;
    let note = null;
    if (decision === 'decline') note = prompt('Reason for declining (optional):', '') || null;
    try {
      await req('/air-quotes/' + encodeURIComponent(id) + '/decision',
        { method: 'POST', body: JSON.stringify({ decision, note }) });
      await load();
      if (document.querySelector('.aq-ov')) paintModal();
    } catch (e) { alert('Could not record the decision: ' + (e.message || e)); }
  }

  // Withdraw. Warns when the partner has already priced it — that is wasted work on their
  // side, and the client should know before discarding it.
  async function withdraw(id) {
    const all = ((_data && _data.open) || []).concat((_data && _data.history) || []);
    const q = all.find(x => x.id === id) || {};
    const priced = q.state === 'quoted' || q.quoted_amount != null;
    if (!confirm(`Withdraw ${q.ref || 'this request'}?\n\n${q.vendor || ''} · ${q.week_label || q.week_start || ''}`
      + (priced ? '\n\nThis has already been priced. Withdrawing discards that quote.' : '')
      + '\n\nThis cannot be undone.')) return;
    try {
      await req('/air-quotes/' + encodeURIComponent(id), { method: 'DELETE' });
      await load();
      if (document.querySelector('.aq-ov')) paintModal();
    } catch (e) { alert('Could not withdraw: ' + (e.message || e)); }
  }

  // Start a new quote from an existing one. Deliberately not an edit: a quote that has
  // been sent to the partner, or priced, or seen by the client, is a record. Revising
  // creates the next quote on the same Zendesk ticket, which the server numbers -02.
  function revise(id) {
    const all = ((_data && _data.open) || []).concat((_data && _data.history) || []);
    const q = all.find(x => x.id === id);
    if (!q) return;
    _reviseFrom = q;
    _view = 'form';
    paintModal();
    // Fill after paint, since the form is rebuilt each time the view changes.
    const set = (elId, v) => { const n = el(elId); if (n && v != null && v !== '') n.value = v; };
    set('aq-zendesk', q.zendesk_ticket);
    set('aq-vendor', q.vendor);
    set('aq-cartons', q.cartons);
    set('aq-units', q.units);
    set('aq-gross', q.gross_weight_kg);
    set('aq-cbm', q.cbm);
    set('aq-note', q.po_numbers);
    const wk = el('aq-week');
    if (wk && q.week_start && [...wk.options].some(o => o.value === q.week_start)) wk.value = q.week_start;
    const g = el('aq-gross'); if (g) g.dispatchEvent(new Event('input'));   // refresh chargeable weight
    const body = el('aq-body'); if (body) body.scrollTop = 0;
  }

  // ── modal ──
  function closeModal() {
    const o = document.querySelector('.aq-ov'); if (o) o.remove();
    _reviseFrom = null;
  }

  function formHtml() {
    const weeks = weekOptions();
    return `
      ${_reviseFrom ? `<div class="aq-msg" style="background:rgba(153,0,51,.07);color:${DARK};margin:0 0 10px;">
        Revising <b>${esc(_reviseFrom.ref)}</b> &mdash; this creates a new quote on the same Zendesk ticket.
        ${!['approved','declined'].includes(_reviseFrom.state)
          ? `<label style="display:flex;align-items:center;gap:6px;margin-top:7px;font-size:11px;cursor:pointer;">
               <input type="checkbox" id="aq-wd-src" checked style="accent-color:${BRAND};">
               Withdraw ${esc(_reviseFrom.ref)} once this is sent</label>`
          : `<div style="font-size:10px;color:${LIGHT};margin-top:4px;">${esc(_reviseFrom.ref)} has been ${esc(_reviseFrom.state)} and will be kept as a record.</div>`}
      </div>` : ''}
      <div class="aq-s" style="margin-bottom:2px;">Choose any upcoming week &mdash; the plan doesn't need to be uploaded yet. Quotes are door-to-door all-inclusive air freight and exclude GST and customs clearance charges.</div>

      <label class="aq-lbl" for="aq-week">Shipping week</label>
      <select class="aq-in" id="aq-week">
        ${weeks.map(w => `<option value="${w.value}" data-wk="Week ${w.week}" ${w.next ? 'selected' : ''}>Week ${w.week} · ${esc(w.date)}${w.past ? '  (past)' : ''}</option>`).join('')}
      </select>

      <label class="aq-lbl" for="aq-zendesk">Zendesk ticket <span style="color:${BRAND}">*</span></label>
      <input class="aq-in" id="aq-zendesk" placeholder="e.g. 38214" autocomplete="off">
      <div class="aq-s">Used as the quote reference and to tie this shipment to its transit lane.</div>

      <label class="aq-lbl" for="aq-vendor">Vendor</label>
      <input class="aq-in" id="aq-vendor" list="aq-vendorlist" placeholder="Start typing…" autocomplete="off">
      <datalist id="aq-vendorlist">${_vendors.map(v => `<option value="${esc(v.name)}">`).join('')}</datalist>

      <div class="aq-row">
        <div><label class="aq-lbl" for="aq-cartons">Carton count</label>
          <input class="aq-in" id="aq-cartons" type="number" min="0" step="1" inputmode="numeric" placeholder="0"></div>
        <div><label class="aq-lbl" for="aq-units">Units <span style="color:${BRAND}">*</span></label>
          <input class="aq-in" id="aq-units" type="number" min="1" step="1" inputmode="numeric" placeholder="0"></div>
      </div>

      <div class="aq-row">
        <div><label class="aq-lbl" for="aq-gross">Gross weight (kg)</label>
          <input class="aq-in" id="aq-gross" type="number" min="0" step="0.01" inputmode="decimal" placeholder="0.00"></div>
        <div><label class="aq-lbl" for="aq-cbm">Volume (CBM)</label>
          <input class="aq-in" id="aq-cbm" type="number" min="0" step="0.01" inputmode="decimal" placeholder="0.00"></div>
      </div>

      <div class="aq-chg">
        <div style="font-size:9px;color:${MID};text-transform:uppercase;letter-spacing:.06em;font-weight:600;">Chargeable weight</div>
        <b id="aq-chgv">—</b>
        <div style="font-size:10px;color:${MID};margin-top:3px;" id="aq-chgn">Air freight bills on the greater of gross and volumetric weight.</div>
      </div>

      <label class="aq-lbl" for="aq-note">PO number(s)</label>
      <input class="aq-in" id="aq-note" placeholder="One or several, comma separated">

      <div style="display:flex;gap:10px;margin-top:18px;">
        <button class="aq-btn g" id="aq-cancel" style="flex:1;padding:11px;">Cancel</button>
        <button class="aq-btn" id="aq-submit" style="flex:2;padding:11px;">Send request</button>
      </div>
      <div id="aq-mmsg"></div>`;
  }

  const seaOn = () => !!(window._seaQuotes && window._seaQuotes.shown());
  function paintModal() {
    const b = el('aq-body'); if (!b) return;
    const awaiting = (_data && _data.awaiting_approval) || 0;
    const modal = document.querySelector('.aq-modal'); if (modal) modal.classList.toggle('aq-wide', _view === 'sea');
    if (_view === 'sea') { b.innerHTML = ''; document.querySelectorAll('[data-tab]').forEach(t => { const on = t.getAttribute('data-tab') === 'sea'; t.style.color = on ? '#fff' : MID; t.style.background = on ? DARK : '#fff'; }); if (window._seaQuotes) window._seaQuotes.mountInto(b, { force: true }); return; }
    b.innerHTML = _view === 'form' ? formHtml() : quotesHtml();

    document.querySelectorAll('[data-tab]').forEach(t => {
      const on = t.getAttribute('data-tab') === _view;
      t.style.color = on ? '#fff' : MID;
      t.style.background = on ? DARK : '#fff';
    });
    const badge = el('aq-tabbadge');
    if (badge) badge.innerHTML = awaiting ? `<span style="background:${BRAND};color:#fff;font-size:9px;font-weight:700;border-radius:20px;padding:1px 6px;margin-left:5px;">${awaiting}</span>` : '';

    if (_view === 'form') {
      // Live chargeable weight. Seeing it before submitting removes an entire category of
      // "why is this so expensive" once the quote comes back.
      const recalc = () => {
        const g = Number(el('aq-gross').value) || 0, c = Number(el('aq-cbm').value) || 0;
        const vol = Math.round(c * 166.67 * 100) / 100;
        const chg = Math.max(g, vol);
        el('aq-chgv').textContent = chg ? nf(Math.round(chg * 100) / 100) + ' kg' : '—';
        el('aq-chgn').innerHTML = chg
          ? `Greater of gross (${nf(g)} kg) and volumetric (${nf(vol)} kg at 166.67 kg/CBM) &mdash; <b>${vol > g ? 'volumetric' : 'gross'}</b> applies.`
          : 'Air freight bills on the greater of gross and volumetric weight.';
      };
      ['aq-gross', 'aq-cbm'].forEach(id => el(id).addEventListener('input', recalc));
      el('aq-cancel').addEventListener('click', closeModal);
      el('aq-submit').addEventListener('click', submitRequest);
    } else {
      const si = el('aq-search');
      if (si) {
        let t = null;
        si.addEventListener('input', () => {
          clearTimeout(t);
          // Debounced: redrawing the table on every keystroke is wasted work on a long list.
          t = setTimeout(() => { _q = si.value.trim(); paintModal(); }, 200);
        });
        // paintModal rebuilds the panel, so focus and caret have to be restored or the box
        // becomes unusable after the first character.
        si.focus();
        si.setSelectionRange(si.value.length, si.value.length);
      }
      el('aq-clear')?.addEventListener('click', () => { _q = ''; paintModal(); });

      b.querySelectorAll('[data-ok]').forEach(x => x.addEventListener('click', () => decide(x.getAttribute('data-ok'), 'approve')));
      b.querySelectorAll('[data-no]').forEach(x => x.addEventListener('click', () => decide(x.getAttribute('data-no'), 'decline')));
      b.querySelectorAll('[data-del]').forEach(x => x.addEventListener('click', () => withdraw(x.getAttribute('data-del'))));
      b.querySelectorAll('[data-rev]').forEach(x => x.addEventListener('click', () => revise(x.getAttribute('data-rev'))));
    }
  }

  async function submitRequest() {
    const sel = el('aq-week');
    const payload = {
      week_start: sel.value,
      week_label: sel.selectedOptions[0].getAttribute('data-wk'),
      zendesk_ticket: el('aq-zendesk').value.trim(),
      po_numbers: el('aq-note').value.trim() || null,
      revision_of: _reviseFrom ? _reviseFrom.id : null,
      vendor: el('aq-vendor').value.trim(),
      cartons: parseInt(el('aq-cartons').value, 10) || 0,
      units: parseInt(el('aq-units').value, 10) || 0,
      gross_weight_kg: Number(el('aq-gross').value) || 0,
      cbm: Number(el('aq-cbm').value) || 0,
    };
    const fail = m => { const t = el('aq-mmsg'); if (t) t.innerHTML = `<div class="aq-msg" style="background:rgba(179,63,64,.10);color:${RED};">${esc(m)}</div>`; };
    if (!payload.zendesk_ticket) return fail('Zendesk ticket is required — it becomes the quote reference.');
    if (!payload.units) return fail('Units are required — they drive the cost-per-unit comparison.');
    if (!payload.vendor) return fail('Vendor is required.');
    if (!payload.gross_weight_kg && !payload.cbm) return fail('Enter a gross weight or a CBM figure.');
    const btn = el('aq-submit'); btn.disabled = true; btn.textContent = 'Sending…';
    try {
      await req('/air-quotes', { method: 'POST', body: JSON.stringify(payload) });
      // Retire the source only after the replacement exists — otherwise a failure here
      // would leave them with neither.
      const wd = el('aq-wd-src');
      if (_reviseFrom && wd && wd.checked) {
        try { await req('/air-quotes/' + encodeURIComponent(_reviseFrom.id), { method: 'DELETE' }); }
        catch (e) { console.warn('[air-quotes] could not withdraw source', e.message); }
      }
      _reviseFrom = null;
      await load();
      _view = 'quotes';          // land on the list so the new request is visible
      paintModal();
    } catch (e) { fail(e.message || String(e)); btn.disabled = false; btn.textContent = 'Send request'; }
  }

  function openModal() {
    if (isPartner()) return;
    styles(); closeModal();
    _view = ((_data && _data.awaiting_approval) || 0) ? 'quotes' : 'form';
    const o = document.createElement('div'); o.className = 'aq-ov';
    o.addEventListener('click', e => { if (e.target === o) closeModal(); });
    o.innerHTML = `<div class="aq-modal">
      <div style="display:flex;justify-content:space-between;align-items:flex-start;gap:14px;">
        <div><div style="font-size:15px;font-weight:700;color:${DARK};">Freight quotes</div>
          <div class="aq-s">Air: request, track and approve &mdash; all weeks. Sea: choose the week's sailing.</div></div>
        <button class="aq-x" id="aq-close">&times;</button>
      </div>
      <div class="aq-tabs">
        <button class="aq-tab" data-tab="form">New request</button>
        <button class="aq-tab" data-tab="quotes">Quotes<span id="aq-tabbadge"></span></button>
        ${seaOn() ? `<button class="aq-tab" data-tab="sea">Sea</button>` : ''}
      </div>
      <div id="aq-body"></div>
    </div>`;
    document.body.appendChild(o);
    el('aq-close').addEventListener('click', closeModal);
    document.querySelectorAll('[data-tab]').forEach(t =>
      t.addEventListener('click', () => {
        const next = t.getAttribute('data-tab');
        if (next === 'form') _reviseFrom = null;   // tabbing in starts a fresh request
        _view = next; paintModal();
      }));
    document.addEventListener('keydown', function esc2(ev) {
      if (ev.key === 'Escape') { closeModal(); document.removeEventListener('keydown', esc2); }
    });
    paintModal();
    load().then(() => { if (document.querySelector('.aq-ov')) paintModal(); });
  }
  window._aq = Object.assign(window._aq || {}, { open: (tab) => { if (!document.querySelector('.aq-ov')) openModal(); if (tab) { _view = tab; paintModal(); } }, close: () => closeModal() });

  // ── load / gate ──
  async function load() {
    try {
      _data = await req('/air-quotes');
      try { _vendors = (await req('/air-quotes/vendors')).vendors || []; } catch (e) {}
      paintButton();
    } catch (e) { /* leave the button as it was */ }
  }

  async function check() {
    styles();
    if (isPartner()) { const x = el('aq-btn-open'); if (x) x.remove(); _on = false; return; }
    const active = window.pinpointClient || 'unknown';
    const existing = el('aq-btn-open');
    if (!onWeekHub()) { if (existing) existing.style.display = 'none'; return; }
    if (existing) existing.style.display = '';
    if (_capClient === active) { if (_on) load(); return; }
    // Fail closed on a definite refusal; ignore transient errors so a cold load (401 before
    // the Clerk token is ready) never permanently removes the button.
    try { _data = await req('/air-quotes'); _on = true; }
    catch (e) {
      if (e.status === 403 || e.status === 409) {
        _on = false; _capClient = active;
        const b = el('aq-btn-open'); if (b) b.remove();
      }
      return;
    }
    _capClient = active;
    try { _vendors = (await req('/air-quotes/vendors')).vendors || []; } catch (e) {}
    paintButton();
  }

  function init() {
    styles();
    window.addEventListener('hashchange', check);
    window.addEventListener('state:ready', check);
    window.addEventListener('air-quotes:changed', load);
    setInterval(() => { if (document.visibilityState === 'visible') check(); }, 20000);
    setTimeout(check, 800);
    console.log('[air-quotes] module v16 loaded');
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', init);
  else init();
})();
