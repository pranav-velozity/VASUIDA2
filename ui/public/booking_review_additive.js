/* ── VelOzity Pinpoint — Booking review (internal) v1 ──
   The Bookings tab inside Quote Review: the one place a booking's partner cost, margin and
   price sit side by side across the whole pipeline — awaiting cost → costed → priced → released
   → confirmed — for the active client. Mounted by air_quotes_internal_additive.js as a tab;
   reads /bookings (internal view) and /mail-settings. Nothing here loads for a client org:
   Quote Review itself is internal-only and the server strips cost from clients regardless.

   Also carries the client's mail settings (sender, internal inbox, client recipients, partner),
   because that is what decides where every booking mail goes. */
(function () {
  if (window._bkReview) return;
  const el = id => document.getElementById(id);
  const esc = s => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const nf = n => n == null ? '—' : Number(n).toLocaleString();
  const dmy = s => { if (!s) return '—'; const d = new Date(String(s).slice(0, 10) + 'T00:00:00Z'); return isNaN(d) ? String(s) : d.toLocaleDateString('en-AU', { day: 'numeric', month: 'short' }); };
  const apiBase = () => (document.querySelector('meta[name="api-base"]')?.content || window.apiBase || '').replace(/\/+$/, '');
  async function tok() { if (window.Clerk?.session) { try { return await window.Clerk.session.getToken(); } catch (e) {} } return null; }
  // every row carries its own client: actions go to that client, whatever the switcher says
  const _clientOf = {};
  async function req(path, opts, client) {
    const t = await tok(), o = opts || {}; const headers = { 'Content-Type': 'application/json', ...(o.headers || {}) };
    if (t) headers.Authorization = 'Bearer ' + t; const c = client || window.pinpointClient; if (c) headers['x-pinpoint-client'] = c;
    const r = await fetch(apiBase() + path, { ...o, headers }); let j = null; try { j = await r.json(); } catch (_) {}
    if (!r.ok) { const e = new Error((j && (j.message || j.error)) || ('HTTP ' + r.status)); e.status = r.status; throw e; }
    return j;
  }
  const C = { ink: '#1C1C1E', mute: '#6E6E73', dim: '#8E8E93', wine: '#990033', lime: '#C8F902', red: '#E24B4A', line: 'rgba(0,0,0,.08)' };
  function styles() {
    if (el('bkr-css')) return; const s = document.createElement('style'); s.id = 'bkr-css';
    s.textContent = `
      .bkr{font-size:12px;color:${C.ink};} .bkr h4{margin:18px 0 8px;font-size:10px;letter-spacing:.1em;text-transform:uppercase;color:${C.mute};font-weight:700;display:flex;gap:8px;align-items:center;} .bkr h4 b{background:${C.ink};color:#fff;border-radius:999px;padding:1px 7px;font-size:10px;}
      .bkr-row{display:grid;grid-template-columns:130px minmax(160px,1fr) 150px 250px 90px 110px auto;gap:12px;align-items:center;padding:10px 12px;background:#fff;border:.5px solid ${C.line};border-radius:10px;margin-bottom:6px;} .bkr-row>*{min-width:0;} .bkr-lines>div{min-width:0;} .bkr-lines label{overflow:hidden;text-overflow:ellipsis;} @media(max-width:1180px){.bkr-row{grid-template-columns:130px 1fr 150px 250px;} .bkr-row>*:nth-child(n+5){grid-column:auto;}}
      .bkr-row .ref{font-weight:700;} .bkr-row .ref small{display:block;font-weight:400;color:${C.dim};font-size:10.5px;} .bkr-row .d{color:${C.mute};font-size:11px;line-height:1.35;} .bkr-row .d b{color:${C.ink};font-weight:500;}
      .bkr-row .k{font-size:9.5px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600;display:block;} .bkr-row .v{font-weight:600;font-variant-numeric:tabular-nums;}
      .bkr-row input{box-sizing:border-box;font:inherit;font-size:13px;border:.5px solid rgba(0,0,0,.18);border-radius:7px;padding:5px 10px;width:100%;height:32px;background:#fff;font-variant-numeric:tabular-nums;} .bkr-row input:focus{outline:none;border-color:${C.wine};}
      .bkr-act{display:flex;gap:6px;justify-content:flex-end;flex-wrap:wrap;} .bkr-btn{font:inherit;font-size:11px;font-weight:600;border:.5px solid rgba(0,0,0,.18);background:#fff;color:${C.ink};border-radius:7px;padding:0 10px;height:28px;cursor:pointer;} .bkr-btn.wine{background:${C.wine};color:#fff;border-color:${C.wine};} .bkr-btn.ink{background:${C.ink};color:#fff;border-color:${C.ink};} .bkr-btn:disabled{opacity:.45;cursor:default;}
      .bkr-m{font-size:11px;font-weight:600;} .bkr-m.low{color:${C.red};} .bkr-m.ok{color:#4A6A00;}
      .bkr-pill{display:inline-block;font-size:10px;font-weight:600;padding:2px 8px;border-radius:999px;background:rgba(153,0,51,.07);color:${C.wine};}
      .bkr-mail{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;align-items:end;} .bkr-mail label{display:block;font-size:10px;letter-spacing:.06em;text-transform:uppercase;color:${C.dim};font-weight:600;} .bkr-mail input{font:inherit;font-size:12px;border:.5px solid rgba(0,0,0,.18);border-radius:7px;padding:6px 8px;width:100%;margin-top:4px;} .bkr-mail small{display:block;color:${C.dim};font-size:10px;margin-top:3px;font-weight:400;letter-spacing:0;text-transform:none;}
      .bkr-note{font-size:11px;color:${C.mute};margin:4px 0 0;} .bkr-err{font-size:11px;color:${C.red};}
      .bkr-legs{font-size:10.5px;color:${C.mute};margin-top:4px;line-height:1.45;} .bkr-legs span{white-space:nowrap;} .bkr-legs b{color:${C.ink};font-weight:500;}
      .bkr-lines{display:grid;grid-template-columns:1fr 1fr 1fr;gap:6px;margin-top:6px;} .bkr-lines label{font-size:9px;letter-spacing:.04em;text-transform:uppercase;color:${C.dim};display:block;white-space:nowrap;} .bkr-lines input{height:28px;font-size:12px;padding:3px 8px;min-width:70px;} .bkr-lines .sum{grid-column:1/-1;font-size:10px;color:${C.dim};} .bkr-lines .sum.bad{color:${C.red};}
      @media(max-width:1100px){.bkr-row{grid-template-columns:1fr 1fr;} .bkr-mail{grid-template-columns:1fr 1fr;}}
    `; document.head.appendChild(s);
  }

  let _host = null, _floor = 15, _mail = null, _clients = [], _floors = {};
  const floorOf = (b) => _floors[b.client_id] || _floor;
  async function load(host) {
    styles(); _host = host; if (!host) return; host.innerHTML = '<div class="aqi-none">Loading bookings…</div>';
    try {
      const [l, ref, ms] = await Promise.all([req('/bookings?all=1'), req('/bookings/ports').catch(() => ({})), req('/mail-settings').catch(() => null)]);
      for (const b of (l.bookings || [])) _clientOf[b.id] = b.client_id; _clients = l.clients || [];
      _floors = {}; await Promise.all(_clients.map(async c => { try { _floors[c] = (await req('/bookings/ports', null, c)).margin_floor_pct || 15; } catch (_) {} }));
      _floor = (ref && ref.margin_floor_pct) || 15; _mail = ms;
      if (!l.internal) { host.innerHTML = '<div class="aqi-none">Booking review is for VelOzity staff.</div>'; return; }
      render(l.bookings || []);
    } catch (e) { host.innerHTML = `<div class="aqi-none">${esc(e.message || 'Could not load')}</div>`; }
  }
  const marginOf = (b, price) => (b.cost_amount != null && price > 0) ? Math.round((price - b.cost_amount) / price * 1000) / 10 : null;
  function row(b, stage) {
    const price = b.price_amount, m = marginOf(b, price);
    const _floor = floorOf(b); const sug = b.cost_amount != null ? Math.ceil(b.cost_amount / (1 - _floor / 100) / 10) * 10 : null;   // the smallest round price that clears the floor
    const facts = `<b>${esc(b.mode)}${b.load_type ? ' · ' + esc(b.load_type) : ''}${b.equipment && b.equipment.length ? ' · ' + b.equipment.map(e => e.qty + '×' + e.size_ft).join(', ') : ''}</b><br>${esc([b.origin_port_name || b.origin_port, b.dest_port_name || b.dest_port].filter(Boolean).join(' → ') || 'ports tbc')} · ready ${dmy(b.goods_ready_date)}${b.need_by_date ? ' · need by ' + dmy(b.need_by_date) : ''}<br>${nf(b.units)} u · ${b.cbm ? Number(b.cbm).toFixed(1) + ' cbm' : '—'}${b.revised_at ? ' · <span style="color:' + C.wine + '">revised after submission</span>' : ''}`;
    const legs = (b.cost_legs_list || []).filter(l => l.amount != null && l.amount > 0);
    const costCell = `<span class="k">Partner cost</span>${b.cost_amount != null ? `<span class="v">USD ${nf(b.cost_amount)}</span><div class="bkr-note">${esc([b.partner_name, b.partner_transit_days != null ? b.partner_transit_days + ' d' : null].filter(Boolean).join(' · ') || 'entered by VelOzity')}</div>${legs.length ? `<div class="bkr-legs">${legs.map(l => `<span>${esc(l.label)} <b>${nf(l.amount)}</b>${l.days != null ? ' · ' + l.days + 'd' : ''}</span>`).join(' · ')}</div>` : ''}` : `<input type="number" step="0.01" placeholder="enter cost" data-cost="${esc(b.id)}">`}`;
    const PL = b.price_lines_list || null; const lv = (k) => PL ? (PL.find(x => x.key === k) || {}).amount : '';
    const priceCell = stage === 'confirmed' ? `<span class="k">Price</span><span class="v">USD ${nf(price)}</span>${PL ? `<div class="bkr-legs">${PL.map(l => `<span>${esc(l.label)} <b>${nf(l.amount)}</b></span>`).join(' · ')}</div>` : ''}` : `<span class="k">Price to client</span><input type="number" step="1" value="${price != null ? esc(price) : (sug != null ? sug : '')}" data-price="${esc(b.id)}" ${b.cost_amount == null ? 'placeholder="cost first"' : ''}>
      <div class="bkr-lines" data-lines="${esc(b.id)}"><div><label>Freight</label><input type="number" step="1" data-pl="freight" value="${esc(lv('freight'))}"></div><div><label>Duty (est.)</label><input type="number" step="1" data-pl="duty" value="${esc(lv('duty'))}"></div><div><label>Other</label><input type="number" step="1" data-pl="other" value="${esc(lv('other'))}"></div><div class="sum">three lines the client sees · <a href="#" data-duty-est="${esc(b.id)}" style="color:${C.wine};text-decoration:none;font-weight:600" title="duty & GST from HS code + unit value">duty estimate</a> · <a href="#" data-split="${esc(b.id)}" style="color:${C.wine};text-decoration:none;font-weight:600">split from the legs</a></div></div>`;
    const mCell = `<span class="k">Margin</span><span class="bkr-m ${m == null ? '' : m < _floor ? 'low' : 'ok'}" data-margin="${esc(b.id)}">${m == null ? '—' : m + '%'}</span>${sug != null && stage !== 'confirmed' ? `<div class="bkr-note">floor ${_floor}% → ≥ ${nf(sug)}</div>` : ''}`;
    const statusCell = `<span class="k">Status</span><span class="bkr-pill">${esc({ requested: b.cost_amount != null ? 'Costed' : 'Awaiting cost', quoted: 'Priced', released: 'With the client', confirmed: 'Confirmed' }[b.status] || b.status)}</span>${b.released_at ? `<div class="bkr-note">released ${dmy(b.released_at)}</div>` : ''}`;
    const acts = stage === 'confirmed' ? `${b.cost_amount == null ? `<button class="bkr-btn" data-savecost="${esc(b.id)}" title="the partner's cost can be entered after confirmation — margin follows">Save cost</button>` : ''}${b.documents && b.documents.required ? `<span class="bkr-pill" style="${b.documents.complete ? 'background:rgba(200,249,2,.35)' : 'background:rgba(245,189,37,.22)'}" title="supplier documents">Docs ${b.documents.done}/${b.documents.required}</span>` : ''}<button class="bkr-btn" data-open="${esc(b.id)}">Open</button>` :
      `${b.cost_amount == null ? `<button class="bkr-btn" data-savecost="${esc(b.id)}">Save cost</button>` : ''}<button class="bkr-btn ink" data-setprice="${esc(b.id)}" ${b.cost_amount == null && price == null ? '' : ''}>Set price</button><button class="bkr-btn wine" data-release="${esc(b.id)}" ${b.status === 'quoted' ? '' : 'disabled'} title="Send the price to the client">Release</button><button class="bkr-btn" data-open="${esc(b.id)}">Open</button>`;
    return `<div class="bkr-row" data-row="${esc(b.id)}"><div class="ref">${esc(b.ref)}<small>${esc(b.client_id || '')} · ${b.pickups_n || 0} pickup${(b.pickups_n || 0) === 1 ? '' : 's'}</small></div><div class="d">${facts}</div><div>${costCell}</div><div>${priceCell}</div><div>${mCell}</div><div>${statusCell}</div><div class="bkr-act">${acts}</div></div>`;
  }
  function mailCard() {
    const ids = _clients.length ? _clients : [window.pinpointClient].filter(Boolean);
    return ids.map(client => { const c = (_mail && _mail.clients.find(x => x.client_id === client)) || { client_id: client, from: '', internal_to: '', client_to: '', partner_to: '', partner_name: '', source: {} };
      const missing = ['from', 'internal_to', 'client_to', 'partner_to'].filter(k => !c[k]);
      return `<div class="aqi-card" style="margin-top:10px;display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap"><div><b style="font-size:12.5px">Mail for ${esc(client)}</b> <span style="font-size:11px;color:#6E6E73">sender ${esc(c.from || '—')} · VelOzity ${esc(c.internal_to || '—')} · client ${esc(c.client_to || '—')} · partner ${esc(c.partner_name ? c.partner_name + ' ' : '')}${esc(c.partner_to || '—')}</span>${missing.length ? `<div style="font-size:11px;color:#990033;margin-top:4px">${esc(missing.join(', '))} not set — that mail is skipped</div>` : ''}</div><a href="#finance" data-client="${esc(client)}" onclick="event.preventDefault();if(window.pinpointClient!==this.dataset.client&&window.pinpointSwitchClient)return window.pinpointSwitchClient(this.dataset.client,'#finance');window.show('#finance');setTimeout(()=>window._finTab&&window._finTab('clients'),300)" style="font-size:11.5px;font-weight:600;color:#990033">Edit in Finance → Clients</a></div>`; }).join('');
  }
  function render(list) {
    const host = _host; if (!host) return;
    const by = (f) => list.filter(f);
    const awaiting = by(b => b.status === 'requested' && b.cost_amount == null), costed = by(b => b.status === 'requested' && b.cost_amount != null), priced = by(b => b.status === 'quoted'), released = by(b => b.status === 'released'), confirmed = by(b => b.status === 'confirmed').slice(0, 10);
    const sec = (title, rows, stage, empty) => `<h4>${title}${rows.length ? `<b>${rows.length}</b>` : ''}</h4>${rows.length ? rows.map(b => row(b, stage)).join('') : `<div class="aqi-none">${empty}</div>`}`;
    host.innerHTML = `<div class="bkr">
      <div class="bkr-note" style="margin-bottom:4px">Every client's bookings in one queue. Partner cost → margin → price → release to the client → the client accepts → confirmed and in the plan. Margin floor per client (Finance → Clients → Rules); a lower margin is allowed, flagged.</div>
      ${sec('Awaiting partner cost', awaiting, 'open', 'Nothing waiting on the partner.')}
      ${sec('Costed — set the price', costed, 'open', 'Nothing to price.')}
      ${sec('Priced — not yet released', priced, 'open', 'Nothing to release.')}
      ${sec('With the client to accept', released, 'open', 'Nothing with the client.')}
      ${sec('Confirmed — recent', confirmed, 'confirmed', 'Nothing confirmed yet.')}
      ${mailCard()}
    </div>`;
    const reload = () => load(host);
    host.querySelectorAll('[data-price]').forEach(i => i.addEventListener('input', () => { const b = list.find(x => x.id === i.getAttribute('data-price')); const m = marginOf(b, Number(i.value)); const t = host.querySelector(`[data-margin="${b.id}"]`); if (t) { t.textContent = m == null ? '—' : m + '%'; t.className = 'bkr-m ' + (m == null ? '' : m < floorOf(b) ? 'low' : 'ok'); } }));
    host.querySelectorAll('[data-savecost]').forEach(x => x.onclick = async () => { const id = x.getAttribute('data-savecost'); const v = host.querySelector(`[data-cost="${id}"]`).value; if (!v) return; try { await req('/bookings/' + id + '/cost', { method: 'POST', body: JSON.stringify({ cost_amount: v }) }, _clientOf[id]); reload(); } catch (e) { alert(e.message); } });
    host.querySelectorAll('[data-setprice]').forEach(x => x.onclick = async () => { const id = x.getAttribute('data-setprice'); const v = host.querySelector(`[data-price="${id}"]`).value; if (!v) return alert('Enter a price.'); const b = list.find(y => y.id === id); const m = marginOf(b, Number(v)); if (m != null && m < floorOf(b) && !confirm(`Margin ${m}% is below the ${floorOf(b)}% floor. Set it anyway?`)) return;
      const body = { price_amount: v, price_note: b.price_note || 'all-in, door to door' }; const box = host.querySelector(`[data-lines="${id}"]`); if (box) { const g = (k) => box.querySelector(`[data-pl="${k}"]`).value; if (g('freight') !== '' || g('duty') !== '' || g('other') !== '') { body.price_freight = Number(g('freight')) || 0; body.price_duty = Number(g('duty')) || 0; body.price_other = Number(g('other')) || 0; const sum = body.price_freight + body.price_duty + body.price_other; if (Math.abs(sum - Number(v)) > 0.5) return alert(`The three lines add to ${sum.toLocaleString()}, the price is ${Number(v).toLocaleString()}.`); } }
      try { await req('/bookings/' + id + '/quote', { method: 'POST', body: JSON.stringify(body) }, _clientOf[id]); reload(); } catch (e) { alert(e.message); } });
    // split the price across the three client lines in the proportions of the partner's legs (duty is a pass-through: whatever is typed there stays, the rest is shared)
    host.querySelectorAll('[data-split]').forEach(x => x.onclick = (e) => { e.preventDefault(); const id = x.getAttribute('data-split'); const b = list.find(y => y.id === id); const total = Number(host.querySelector(`[data-price="${id}"]`).value) || 0; const box = host.querySelector(`[data-lines="${id}"]`); if (!box || !total) return;
      const legs = (b.cost_legs_list || []).filter(l => l.amount > 0); const freightCost = legs.filter(l => ['carriage', 'origin'].includes(l.key)).reduce((a, l) => a + l.amount, 0); const allCost = legs.reduce((a, l) => a + l.amount, 0);
      const duty = Number(box.querySelector('[data-pl="duty"]').value) || 0; const rest = Math.max(0, total - duty); const share = allCost > 0 ? freightCost / allCost : 0.7; const freight = Math.round(rest * share); box.querySelector('[data-pl="freight"]').value = freight; box.querySelector('[data-pl="duty"]').value = duty; box.querySelector('[data-pl="other"]').value = rest - freight; });
    host.querySelectorAll('[data-lines] input').forEach(i => i.addEventListener('input', () => { const box = i.closest('[data-lines]'); const id = box.getAttribute('data-lines'); const total = Number(host.querySelector(`[data-price="${id}"]`).value) || 0; const sum = [...box.querySelectorAll('[data-pl]')].reduce((a, n) => a + (Number(n.value) || 0), 0); const el2 = box.querySelector('.sum'); if (el2) { el2.classList.toggle('bad', Math.abs(sum - total) > 0.5 && sum > 0); if (sum > 0 && Math.abs(sum - total) > 0.5) el2.firstChild.textContent = `lines add to ${sum.toLocaleString()} vs ${total.toLocaleString()} · `; } }));
    // duty: pull the estimate (HS code + unit value from the catalogue, origin from the pickup) into the Duty line
    host.querySelectorAll('[data-duty-est]').forEach(x => x.onclick = async (e) => { e.preventDefault(); const id = x.getAttribute('data-duty-est'); x.textContent = '…'; try { const r = await req('/bookings/' + id, null, _clientOf[id]); const d = r.duty_estimate; if (!d || !d.lines.length) { x.textContent = 'no HS/value in the catalogue'; return; } const box = host.querySelector(`[data-lines="${id}"]`); box.querySelector('[data-pl="duty"]').value = Math.round(d.totals.total); box.querySelector('[data-pl="duty"]').dispatchEvent(new Event('input', { bubbles: true })); x.textContent = `${d.complete ? 'estimate' : 'partial estimate'} ${Math.round(d.totals.total).toLocaleString()} · duty ${Math.round(d.totals.duty).toLocaleString()} + GST ${Math.round(d.totals.gst).toLocaleString()}`; } catch (err) { x.textContent = 'estimate failed'; } });
    host.querySelectorAll('[data-release]').forEach(x => x.onclick = async () => { const id = x.getAttribute('data-release'); const b = list.find(y => y.id === id); if (!confirm(`Release USD ${nf(b.price_amount)} to the client for ${b.ref}? They will be e-mailed to accept.`)) return; try { const r = await req('/bookings/' + id + '/release', { method: 'POST', body: '{}' }, _clientOf[id]); if (r.notify && r.notify.skipped) alert('Released, but the client was not e-mailed: ' + r.notify.reason + '. Set client recipients below.'); reload(); } catch (e) { alert(e.message); } });
    host.querySelectorAll('[data-open]').forEach(x => x.onclick = () => { const id = x.getAttribute('data-open'); const c = _clientOf[id]; if (c && window.pinpointClient && c !== window.pinpointClient && typeof window.pinpointSwitchClient === 'function') return window.pinpointSwitchClient(c, '#bookings/' + id); const close = el('aqi-close'); if (close) close.click(); if (typeof window.show === 'function') window.show('#bookings/' + id); });
  }
  window._bkReview = { load };
})();
