/* ── Pinpoint: Finance → Clients ──
   One place for everything that is "about this client" rather than about a week: who mail is from
   and goes to, the booking lanes the dated plan uses, the rules the bookings flow runs on, and the
   pages the client's menu shows. VelOzity staff only (the Finance page is admin-gated already);
   the Pages toggles need an admin.

   Reads  GET /mail-settings (every client, with rules and pages) and GET /bookings/lanes.
   Writes PUT /mail-settings/:client, /rules, /pages; PUT /bookings/lanes.
   Mounted by finance_additive.js: window._finClients.render(hostEl). */
(function () {
  'use strict';
  const C = { ink: '#1C1C1E', mute: '#6E6E73', dim: '#AEAEB2', wine: '#990033', line: 'rgba(0,0,0,.08)', lime: '#C8F902', amber: '#F5BD25' };
  const esc = (s) => String(s == null ? '' : s).replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
  const apiBase = () => (document.querySelector('meta[name="api-base"]')?.content || window.apiBase || '').replace(/\/+$/, '');
  async function tok() { try { if (window.Clerk && window.Clerk.session) return await window.Clerk.session.getToken(); } catch (_) {} return null; }
  async function req(path, opts) {
    const t = await tok(), o = opts || {}; const headers = { 'Content-Type': 'application/json', ...(o.headers || {}) };
    if (t) headers.Authorization = 'Bearer ' + t; if (window.pinpointClient) headers['x-pinpoint-client'] = window.pinpointClient;
    const r = await fetch(apiBase() + path, { ...o, headers }); const txt = await r.text(); let d = null; try { d = txt ? JSON.parse(txt) : null; } catch (e) { d = txt; }
    if (!r.ok) { const e = new Error((d && (d.message || d.error)) || ('HTTP ' + r.status)); e.status = r.status; throw e; }
    return d;
  }
  let _css = false;
  function styles() {
    if (_css) return; _css = true; const s = document.createElement('style'); s.textContent = `
      .fc{font-family:Inter,-apple-system,sans-serif;color:${C.ink};display:grid;gap:14px;}
      .fc-card{background:#fff;border:0.5px solid ${C.line};border-radius:12px;padding:16px 18px;}
      .fc-card h3{margin:0;font-size:13px;font-weight:700;display:flex;justify-content:space-between;align-items:baseline;gap:10px;flex-wrap:wrap;} .fc-card h3 small{font-weight:400;color:${C.dim};font-size:10.5px;}
      .fc-g{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin-top:12px;} .fc-g.g3{grid-template-columns:repeat(3,1fr);} .fc-g.g2{grid-template-columns:repeat(2,1fr);}
      .fc-f{display:flex;flex-direction:column;gap:4px;} .fc-f label{font-size:10px;font-weight:600;color:${C.mute};text-transform:uppercase;letter-spacing:.05em;} .fc-f input{height:34px;border:0.5px solid rgba(0,0,0,.16);border-radius:8px;padding:0 10px;font:inherit;font-size:12.5px;} .fc-f input:focus{outline:none;border-color:${C.wine};box-shadow:0 0 0 3px rgba(153,0,51,.08);} .fc-f small{font-size:10px;color:${C.dim};} .fc-f .src{color:${C.wine};}
      .fc-f .hint{font-size:10.5px;color:${C.mute};line-height:1.4;}
      .fc-btn{font:inherit;font-size:12px;font-weight:600;border-radius:999px;padding:7px 14px;cursor:pointer;border:0.5px solid ${C.ink};background:#fff;color:${C.ink};} .fc-btn.wine{background:${C.wine};border-color:${C.wine};color:#fff;} .fc-btn:disabled{opacity:.5;cursor:default;}
      .fc-msg{font-size:11.5px;margin-top:10px;color:${C.mute};} .fc-msg.ok{color:#3E6B12;} .fc-msg.err{color:${C.wine};}
      .fc-tbl{width:100%;border-collapse:collapse;font-size:12px;margin-top:10px;} .fc-tbl th{font-size:9.5px;text-transform:uppercase;letter-spacing:.05em;color:${C.dim};text-align:left;padding:6px 8px;border-bottom:0.5px solid ${C.line};font-weight:600;} .fc-tbl td{padding:6px 8px;border-bottom:0.5px solid rgba(0,0,0,.05);vertical-align:middle;} .fc-tbl input{width:70px;height:30px;border:0.5px solid rgba(0,0,0,.16);border-radius:7px;padding:0 8px;font:inherit;font-size:12px;text-align:right;} .fc-tbl .r{text-align:right;}
      .fc-pg{display:grid;grid-template-columns:repeat(2,1fr);gap:8px 20px;margin-top:12px;} .fc-pg label{display:flex;gap:10px;align-items:flex-start;font-size:12.5px;cursor:pointer;padding:8px 10px;border-radius:9px;border:0.5px solid ${C.line};} .fc-pg label:hover{background:#FAFAF8;} .fc-pg label.off{color:${C.mute};} .fc-pg label b{display:block;font-size:12.5px;color:${C.ink};} .fc-pg label span{font-size:10.5px;color:${C.mute};line-height:1.4;} .fc-pg input{margin-top:3px;accent-color:${C.wine};}
      .fc-sw{display:inline-flex;align-items:center;gap:8px;font-size:12.5px;cursor:pointer;} .fc-sw input{accent-color:${C.wine};width:16px;height:16px;}
      @media(max-width:1100px){.fc-g,.fc-g.g3{grid-template-columns:repeat(2,1fr);} .fc-pg{grid-template-columns:1fr;}}`;
    document.head.appendChild(s);
  }

  let _host = null, _data = null, _lanes = null, _flash = null, _used = [], _q = '', _duty = null, _docRules = null;   // _flash: [id, text, cls] shown once after a re-render
  const client = () => window.pinpointClient || 'ICONIC';
  const isAdmin = () => /admin/.test(String(window._pnRoleKey || document.body.getAttribute('data-role') || ''));

  async function render(host) {
    styles(); _host = host; host.innerHTML = `<div style="padding:24px;color:${C.mute};font-size:12px">Loading…</div>`;
    try { const [ms, ln, bk] = await Promise.all([req('/mail-settings'), req('/bookings/lanes').catch(() => ({ lanes: [] })), req('/bookings').catch(() => ({ bookings: [] }))]); _data = ms; _lanes = ln.lanes || []; _used = [...new Set((bk.bookings || []).map(b => `${b.mode}|${b.origin_port}|${b.dest_port}`))]; _duty = await req('/bookings/duty-rates?client=' + encodeURIComponent(client())).catch(() => null); _docRules = await req('/bookings/doc-rules?client=' + encodeURIComponent(client())).catch(() => null); }
    catch (e) { host.innerHTML = `<div style="padding:24px;color:${C.wine};font-size:12px">${esc(e.message)}</div>`; return; }
    paint();
  }
  function paint() {
    const host = _host; const cid = client(); const c = (_data.clients || []).find(x => x.client_id === cid) || { client_id: cid, set: null, source: {}, rules: { source: {} }, pages: [] };
    const src = (k) => c.source && c.source[k] === 'client' ? 'set for this client' : c.source && c.source[k] && c.source[k].startsWith('env:') ? 'from the environment (' + c.source[k].slice(4) + ')' + (c.env_owner && ['client_to', 'partner_to'].includes(k) ? ' — ' + c.env_owner + '\'s' : '') : (['client_to', 'partner_to'].includes(k) ? 'NOT SET — nothing is sent to this ' + (k === 'client_to' ? 'client' : 'partner') + ' until it is; VelOzity\'s inbox is told each time' : 'not set');
    const bad = (k) => c.source && c.source[k] === 'unset' && ['client_to', 'partner_to'].includes(k);
    const cat = _data.rule_catalogue || []; const R = c.rules || { source: {} };
    const ruleRow = (r) => { const set = R.source && R.source[r.key] === 'client'; const v = R[r.key]; const isSw = r.unit === 'on/off';
      return `<div class="fc-f"><label>${esc(r.label)}</label>${isSw ? `<label class="fc-sw"><input type="checkbox" data-rule="${esc(r.key)}" ${v ? 'checked' : ''}> ${v ? 'on' : 'off'}</label>` : `<div style="display:flex;gap:6px;align-items:center"><input type="number" data-rule="${esc(r.key)}" min="${r.min}" max="${r.max}" step="${r.max <= 60 ? 0.01 : 1}" value="${esc(v == null ? '' : v)}" placeholder="${esc(r.default)}" style="width:90px"><span style="font-size:11px;color:${C.mute}">${esc(r.unit)}</span></div>`}<small class="${set ? 'src' : ''}">${set ? 'set for this client' : R.source && R.source[r.key] && R.source[r.key].startsWith('env:') ? 'from the environment' : 'default ' + esc(r.default) + (isSw ? '' : ' ' + esc(r.unit))}</small><div class="hint">${esc(r.hint)}</div></div>`; };
    // the lanes this client's bookings run on, then any the search matches (the seed is hundreds of port pairs)
    const key = (l) => `${l.mode}|${l.origin_port}|${l.dest_port}`; const q = _q.trim().toUpperCase();
    const lanes = _lanes.filter(l => _used.includes(key(l)) || (q && (l.origin_port.includes(q) || l.dest_port.includes(q) || key(l).includes(q)))).sort((a, b) => (_used.includes(key(b)) - _used.includes(key(a))) || a.mode.localeCompare(b.mode) || a.origin_port.localeCompare(b.origin_port)).slice(0, 60);
    host.innerHTML = `<div class="fc">
      <div class="fc-card"><h3>Mail · ${esc(cid)} <small>who booking, document and digest mail is from and goes to for this client. Sender and VelOzity inbox fall back to the environment; client and partner recipients never borrow another client's — set them here.</small></h3>
        <div class="fc-g">
          <div class="fc-f"><label>Sender</label><input id="fc-from" value="${esc(c.set && c.set.from_addr || '')}" placeholder="${esc(c.from || 'bookings@velozity.au')}"><small class="${c.source && c.source.from === 'client' ? 'src' : ''}">${esc(src('from'))}</small><div class="hint">Must be a Resend-verified address.</div></div>
          <div class="fc-f"><label>VelOzity inbox</label><input id="fc-int" value="${esc(c.set && c.set.internal_to || '')}" placeholder="${esc(c.internal_to || 'ops@velozity.au')}"><small class="${c.source && c.source.internal_to === 'client' ? 'src' : ''}">${esc(src('internal_to'))}</small><div class="hint">Cost in, document links, digest copy.</div></div>
          <div class="fc-f"><label>Client recipients</label><input id="fc-cli" value="${esc(c.set && c.set.client_to || '')}" placeholder="${esc(c.client_to || 'buyer@client, planner@client')}"><small class="${c.source && c.source.client_to === 'client' ? 'src' : ''}" style="${bad('client_to') ? 'color:' + C.wine + ';font-weight:600' : ''}">${esc(src('client_to'))}</small><div class="hint">Price ready, revisions, the daily digest.</div></div>
          <div class="fc-f"><label>Partner (collects &amp; moves)</label><input id="fc-par" value="${esc(c.set && c.set.partner_to || '')}" placeholder="${esc(c.partner_to || 'ops@partner')}"><small class="${c.source && c.source.partner_to === 'client' ? 'src' : ''}" style="${bad('partner_to') ? 'color:' + C.wine + ';font-weight:600' : ''}">${esc(src('partner_to'))}</small><div class="hint">Cost requests, booked — proceed. Never named to the client.</div></div>
          <div class="fc-f"><label>Overages · decide</label><input id="fc-ovg" value="${esc(c.set && c.set.overages_to || '')}" placeholder="planner@client, inbound@client"><small class="${c.overages_to ? 'src' : ''}" style="${!c.overages_to ? 'color:' + C.wine + ';font-weight:600' : ''}">${c.overages_to ? 'set for this client' : 'NOT SET — no overage mail goes until it is; the page and Go still work'}</small><div class="hint">Who gets the 06:00 Accept / Reject mail and the Go cards for units above plan. They decide signed in.</div></div>
          <div class="fc-f"><label>Overages · copy</label><input id="fc-ovgcc" value="${esc(c.set && c.set.overages_cc || '')}" placeholder="${esc(c.internal_to || 'ops@velozity.au')}"><small class="${c.source && c.source.overages_cc === 'client' ? 'src' : ''}">${c.source && c.source.overages_cc === 'client' ? 'set for this client' : 'VelOzity inbox, as above'}</small><div class="hint">Cc on every overage mail, the ones sent from the page too. From Pulse's mailbox.</div></div>
        </div>
        <div style="display:flex;gap:10px;align-items:center;margin-top:12px;flex-wrap:wrap"><input id="fc-parname" value="${esc(c.partner_name || '')}" placeholder="partner name, as greeted in mail" style="height:34px;border:0.5px solid rgba(0,0,0,.16);border-radius:8px;padding:0 10px;font:inherit;font-size:12.5px;width:260px"><button class="fc-btn wine" id="fc-mail-save">Save mail</button><span id="fc-mail-msg" class="fc-msg" style="margin:0"></span></div>
      </div>
      <div class="fc-card"><h3>Rules · ${esc(cid)} <small>what the bookings flow promises and polices for this client. Blank = default.</small></h3>
        <div class="fc-g g3">${cat.map(ruleRow).join('')}</div>
        <div style="display:flex;gap:10px;align-items:center;margin-top:12px"><button class="fc-btn wine" id="fc-rules-save">Save rules</button><span id="fc-rules-msg" class="fc-msg" style="margin:0"></span></div>
      </div>
      <div class="fc-card" id="fc-docs"><h3>Documents · ${esc(cid)} <small>who sends each shipping document and when it is needed. The date told to the owner carries the buffer; the real date is when the movement needs it. Pinpoint asks at confirmation, reminds two days before the told date, chases the day after and again three days later, then flags the booking at risk to VelOzity at the real date.</small></h3>
        ${_docRules && _docRules.rules ? `<table class="fc-tbl" id="fc-doc-tbl"><thead><tr><th>Document</th><th>Owner</th><th>Told: anchor</th><th>± days</th><th>Real: anchor</th><th>± days</th><th>On</th></tr></thead><tbody>${_docRules.rules.map(r => `<tr data-dk="${esc(r.doc_key)}"><td><b>${esc(r.label)}</b><div style="font-size:11px;color:${C.mute}">${esc(r.hint || '')}${r.source === 'client' ? ' · <span style="color:' + C.wine + '">set for this client</span>' : ''}</div></td><td><select data-downer><option value="supplier" ${r.owner === 'supplier' ? 'selected' : ''}>Supplier</option><option value="partner" ${r.owner === 'partner' ? 'selected' : ''}>Partner</option></select></td><td><select data-dat>${['ready', 'depart', 'arrive'].map(a => `<option value="${a}" ${r.anchor_told === a ? 'selected' : ''}>${esc(_docRules.anchors[a])}</option>`).join('')}</select></td><td><input data-dtd type="number" min="-60" max="60" value="${r.told_days}" style="width:64px"></td><td><select data-dar>${['ready', 'depart', 'arrive'].map(a => `<option value="${a}" ${r.anchor_real === a ? 'selected' : ''}>${esc(_docRules.anchors[a])}</option>`).join('')}</select></td><td><input data-drd type="number" min="-60" max="60" value="${r.real_days}" style="width:64px"></td><td><input type="checkbox" data-don ${r.enabled ? 'checked' : ''}></td></tr>`).join('')}</tbody></table>
        <div style="display:flex;gap:10px;align-items:center;margin-top:12px"><button class="fc-btn wine" id="fc-docs-save">Save documents</button><span id="fc-docs-msg" class="fc-msg" style="margin:0"></span><span style="font-size:11px;color:${C.mute}">Negative days = before the anchor. Dates on live bookings move at the next clock tick.</span></div>` : `<div class="fc-note">Not available.</div>`}
      </div>
      <div class="fc-card"><h3>Duty rates · ${esc(cid)} <small>import duty by HS prefix for this client's estimate (longest prefix wins). Blank = built-in general rate by chapter; goods from an FTA partner are shown duty-free with a certificate of origin. GST ${_duty && _duty.gst_pct || 10}% on top.</small></h3>
        <table class="fc-tbl" id="fc-duty-tbl"><thead><tr><th>HS prefix</th><th class="r">Rate %</th><th>Note</th><th></th></tr></thead><tbody>${((_duty && _duty.rates) || []).map(r => `<tr><td><input data-dhs value="${esc(r.hs_prefix)}" style="width:110px"></td><td class="r"><input data-dpct type="number" min="0" max="100" step="0.5" value="${esc(r.pct)}" style="width:70px;text-align:right"></td><td><input data-dnote value="${esc(r.note || '')}" style="width:100%"></td><td><button class="fc-btn ghost" data-drm>remove</button></td></tr>`).join('')}<tr class="new"><td><input data-dhs placeholder="e.g. 6110" style="width:110px"></td><td class="r"><input data-dpct type="number" min="0" max="100" step="0.5" placeholder="5" style="width:70px;text-align:right"></td><td><input data-dnote placeholder="why — e.g. TCO, by-law, broker advice" style="width:100%"></td><td></td></tr></tbody></table>
        <div style="display:flex;gap:10px;align-items:center;margin-top:12px"><button class="fc-btn wine" id="fc-duty-save">Save duty rates</button><span id="fc-duty-msg" class="fc-msg" style="margin:0"></span></div>
      </div>
      <div class="fc-card"><h3>Pages · ${esc(cid)} <small>what this client's menu shows. ${isAdmin() ? 'Changes apply at the client\'s next page load.' : 'Admins can change these.'}</small></h3>
        <div class="fc-pg">${(c.pages || []).map(p => `<label class="${p.on ? '' : 'off'}"><input type="checkbox" data-page="${esc(p.key)}" ${p.on ? 'checked' : ''} ${isAdmin() ? '' : 'disabled'}><div><b>${esc(p.label)}</b><span>${esc(p.hint)}</span></div></label>`).join('')}</div>
        <div style="display:flex;gap:10px;align-items:center;margin-top:12px"><button class="fc-btn wine" id="fc-pages-save" ${isAdmin() ? '' : 'disabled'}>Save pages</button><span id="fc-pages-msg" class="fc-msg" style="margin:0"></span></div>
      </div>
      <div class="fc-card"><h3>Lanes <small>port to port transit days the dated plan and the need-by verdict use. Shared across clients — the sea is the same for everyone.</small></h3>
        <div style="display:flex;gap:10px;align-items:center;margin-top:10px"><input id="fc-ln-q" value="${esc(_q)}" placeholder="find a lane — port code, e.g. CNSHA or AUMEL" style="height:32px;border:0.5px solid rgba(0,0,0,.16);border-radius:8px;padding:0 10px;font:inherit;font-size:12px;width:320px"><span style="font-size:11px;color:${C.mute}">${_used.length ? `${_used.length} lane${_used.length === 1 ? '' : 's'} in this client's bookings shown first` : 'no bookings yet — search to find a lane'} · ${_lanes.length} in all</span></div>
        <table class="fc-tbl"><thead><tr><th>Mode</th><th>From</th><th>To</th><th class="r">Transit days</th><th>Source</th><th></th></tr></thead><tbody>
          ${lanes.map(l => `<tr style="${_used.includes(key(l)) ? 'background:rgba(153,0,51,.03)' : ''}"><td>${esc(l.mode)}</td><td>${esc(l.origin_port)}</td><td>${esc(l.dest_port)}</td><td class="r"><input type="number" min="1" max="90" data-lane="${esc(l.mode)}|${esc(l.origin_port)}|${esc(l.dest_port)}" value="${esc(l.transit_days)}"></td><td style="color:${C.mute};font-size:11px">${esc(l.source)}${l.updated_at ? ' · ' + esc(String(l.updated_at).slice(0, 10)) : ''}</td><td class="r"><button class="fc-btn" data-lane-save="${esc(l.mode)}|${esc(l.origin_port)}|${esc(l.dest_port)}" style="padding:4px 10px;font-size:11px">Save</button></td></tr>`).join('') || `<tr><td colspan="6" style="color:${C.dim}">${q ? 'No lane matches.' : 'Search for a lane, or add one below.'}</td></tr>`}
          <tr><td><select id="fc-ln-mode" style="height:30px;border:0.5px solid rgba(0,0,0,.16);border-radius:7px;font:inherit;font-size:12px;background:#fff"><option>Sea</option><option>Air</option></select></td><td><input id="fc-ln-o" placeholder="CNYTN" style="width:90px;text-align:left"></td><td><input id="fc-ln-d" placeholder="AUSYD" style="width:90px;text-align:left"></td><td class="r"><input id="fc-ln-days" type="number" min="1" max="90" placeholder="days"></td><td></td><td class="r"><button class="fc-btn" id="fc-ln-add" style="padding:4px 10px;font-size:11px">Add lane</button></td></tr>
        </tbody></table><div id="fc-lanes-msg" class="fc-msg"></div>
      </div>
      ${isAdmin() ? `<div class="fc-card" id="fc-api"><h3>API · ${esc(cid)} <small>keys and webhooks for this client's own systems: the same Pinpoint, without a person signed in. A key is shown once. <a href="${esc(apiBase())}/v1/docs" target="_blank" rel="noopener" style="color:${C.wine};font-weight:600">API reference ↗</a></small></h3>
        <div id="fc-api-body" style="font-size:12.5px;color:${C.mute}">reading…</div>
      </div>` : ''}
      ${isAdmin() ? `<div class="fc-card" id="fc-new"><h3>New client <small>stand one up exactly like an existing client: its pages, rules and mail set-up are copied; the Clerk organisation is mapped; the facility link decides which partner can see it. Preview first.</small></h3>
        <div class="fc-g">
          <div class="fc-f"><label>Client id</label><input id="fc-n-id" placeholder="SHELFBOT" maxlength="12" style="text-transform:uppercase"><div class="hint">2–12 characters, A–Z 0–9 _. Shown in the client switcher and on every record.</div></div>
          <div class="fc-f"><label>Short code</label><input id="fc-n-code" placeholder="SHB" maxlength="4" style="text-transform:uppercase"><div class="hint">2–4 letters. Prefixes every booking reference and invoice number (SHB-2612-001). Set once; must differ from every other client's.</div></div>
          <div class="fc-f"><label>Name</label><input id="fc-n-name" placeholder="Shelfbot"><div class="hint">As it reads on the page and in mail.</div></div>
          <div class="fc-f"><label>Clerk organisation id</label><input id="fc-n-org" placeholder="org_…"><div class="hint">Create the organisation in Clerk first; its id is on the organisation's page.</div></div>
          <div class="fc-f"><label>Client recipients</label><input id="fc-n-cli" placeholder="buyer@client, planner@client"><div class="hint">Who gets price-ready, revisions and the digest. Required — a client never borrows another client's addresses.</div></div>
          <div class="fc-f"><label>Like</label><select id="fc-n-from" style="height:34px;border:0.5px solid rgba(0,0,0,.16);border-radius:8px;font:inherit;font-size:12.5px;background:#fff"></select><div class="hint">The client whose pages, rules and mail set-up are copied.</div></div>
        </div>
        <div class="fc-f" style="margin-top:12px"><label>Facilities</label><div id="fc-n-fac" style="display:flex;gap:14px;flex-wrap:wrap;font-size:12.5px"></div><div class="hint">A partner organisation linked to a facility sees every client at that facility.</div></div>
        <div id="fc-n-preview" style="margin-top:12px"></div>
        <div style="display:flex;gap:10px;align-items:center;margin-top:12px"><button class="fc-btn" id="fc-n-preview-btn">Preview</button><button class="fc-btn wine" id="fc-n-create" disabled>Create client</button><span id="fc-n-msg" class="fc-msg" style="margin:0"></span></div>
      </div>` : ''}
    </div>`;
    const msg = (id, text, cls) => { const m = host.querySelector('#' + id); if (m) { m.textContent = text; m.className = 'fc-msg ' + (cls || ''); m.style.margin = '0'; } };
    if (_flash) { msg(..._flash); _flash = null; }
    const g = (id) => host.querySelector('#' + id);
    g('fc-mail-save').onclick = async () => { try { await req('/mail-settings/' + cid, { method: 'PUT', body: JSON.stringify({ from_addr: g('fc-from').value, internal_to: g('fc-int').value, client_to: g('fc-cli').value, partner_to: g('fc-par').value, partner_name: g('fc-parname').value, overages_to: g('fc-ovg').value, overages_cc: g('fc-ovgcc').value }) }); _flash = ['fc-mail-msg', 'Saved.', 'ok']; await render(host); } catch (e) { msg('fc-mail-msg', e.message, 'err'); } };
    const ds = g('fc-docs-save'); if (ds) ds.onclick = async () => { const rules = [...host.querySelectorAll('#fc-doc-tbl tbody tr')].map(tr => ({ doc_key: tr.getAttribute('data-dk'), owner: tr.querySelector('[data-downer]').value, anchor_told: tr.querySelector('[data-dat]').value, told_days: tr.querySelector('[data-dtd]').value, anchor_real: tr.querySelector('[data-dar]').value, real_days: tr.querySelector('[data-drd]').value, enabled: tr.querySelector('[data-don]').checked }));
      try { await req('/bookings/doc-rules?client=' + encodeURIComponent(cid), { method: 'PUT', body: JSON.stringify({ rules }) }); _flash = ['fc-docs-msg', 'Saved.', 'ok']; await render(host); } catch (e) { msg('fc-docs-msg', e.message, 'err'); } };
    host.querySelectorAll('[data-drm]').forEach(b => b.onclick = () => b.closest('tr').remove());
    g('fc-duty-save').onclick = async () => { const rates = [...host.querySelectorAll('#fc-duty-tbl tbody tr')].map(tr => ({ hs_prefix: tr.querySelector('[data-dhs]').value.trim(), pct: tr.querySelector('[data-dpct]').value, note: tr.querySelector('[data-dnote]').value })).filter(r => r.hs_prefix);
      const removed = ((_duty && _duty.rates) || []).filter(r => !rates.some(x => x.hs_prefix.replace(/\D/g, '') === r.hs_prefix)).map(r => ({ hs_prefix: r.hs_prefix, remove: true }));
      try { await req('/bookings/duty-rates?client=' + encodeURIComponent(cid), { method: 'PUT', body: JSON.stringify({ rates: rates.concat(removed) }) }); _flash = ['fc-duty-msg', 'Saved.', 'ok']; await render(host); } catch (e) { msg('fc-duty-msg', e.message, 'err'); } };
    g('fc-rules-save').onclick = async () => { const body = {}; host.querySelectorAll('[data-rule]').forEach(i => { body[i.getAttribute('data-rule')] = i.type === 'checkbox' ? (i.checked ? 1 : 0) : (i.value === '' ? null : Number(i.value)); });
      try { await req('/mail-settings/' + cid + '/rules', { method: 'PUT', body: JSON.stringify(body) }); _flash = ['fc-rules-msg', 'Saved.', 'ok']; await render(host); } catch (e) { msg('fc-rules-msg', e.message, 'err'); } };
    host.querySelectorAll('[data-rule][type="checkbox"]').forEach(i => i.addEventListener('change', () => { i.parentNode.lastChild.textContent = i.checked ? ' on' : ' off'; }));
    host.querySelectorAll('[data-page]').forEach(i => i.addEventListener('change', () => i.closest('label').classList.toggle('off', !i.checked)));
    g('fc-pages-save').onclick = async () => { const body = {}; host.querySelectorAll('[data-page]').forEach(i => { body[i.getAttribute('data-page')] = i.checked; });
      try { await req('/mail-settings/' + cid + '/pages', { method: 'PUT', body: JSON.stringify(body) }); _flash = ['fc-pages-msg', 'Saved — the client sees it at their next page load.', 'ok']; await render(host); } catch (e) { msg('fc-pages-msg', e.message, 'err'); } };
    host.querySelectorAll('[data-lane-save]').forEach(b => b.onclick = async () => { const [mode, o, d] = b.getAttribute('data-lane-save').split('|'); const v = host.querySelector(`[data-lane="${mode}|${o}|${d}"]`).value;
      try { await req('/bookings/lanes', { method: 'PUT', body: JSON.stringify({ mode, origin_port: o, dest_port: d, transit_days: Number(v) }) }); _flash = ['fc-lanes-msg', `${o} → ${d} (${mode}) saved: ${v} days.`, 'ok']; await render(host); } catch (e) { msg('fc-lanes-msg', e.message, 'err'); } });
    g('fc-ln-q').oninput = (e) => { _q = e.target.value; const at = e.target.selectionStart; paint(); const n = g('fc-ln-q'); n.focus(); try { n.setSelectionRange(at, at); } catch (_) {} };
    if (g('fc-new')) wireNew(host, g, msg);
    if (g('fc-api')) wireApi(cid, g, msg);
    g('fc-ln-add').onclick = async () => { const o = g('fc-ln-o').value.trim().toUpperCase(), d = g('fc-ln-d').value.trim().toUpperCase(), days = Number(g('fc-ln-days').value); if (!o || !d || !days) return msg('fc-lanes-msg', 'Origin, destination and days, please.', 'err');
      try { await req('/bookings/lanes', { method: 'PUT', body: JSON.stringify({ mode: g('fc-ln-mode').value, origin_port: o, dest_port: d, transit_days: days }) }); _flash = ['fc-lanes-msg', `${o} → ${d} added.`, 'ok']; await render(host); } catch (e) { msg('fc-lanes-msg', e.message, 'err'); } };
  }
  // ── API keys (admin): issue, reveal once, revoke; sandbox; the last calls ──
  async function wireApi(cid, g, msg) {
    const body = g('fc-api-body'); let reveal = null, wsec = null;
    const paint = async () => {
      let d, w; try { d = await req('/clients/' + encodeURIComponent(cid) + '/api-keys'); w = await req('/clients/' + encodeURIComponent(cid) + '/webhooks'); } catch (e) { body.innerHTML = `<span style="color:${C.wine}">${esc(e.message)}</span>`; return; }
      const when = (t) => t ? String(t).slice(0, 16).replace('T', ' ') : '—';
      body.innerHTML = `
        ${reveal ? `<div style="border:1px solid ${C.wine};border-radius:10px;padding:12px 14px;margin-bottom:12px;background:#fff"><div style="font-size:10.5px;letter-spacing:.08em;text-transform:uppercase;color:${C.wine};font-weight:700">New key — copy it now, it will not be shown again</div><div style="display:flex;gap:8px;align-items:center;margin-top:6px"><code style="flex:1;font-size:12.5px;word-break:break-all;color:${C.ink}">${esc(reveal.key)}</code><button class="fc-btn" data-copy>Copy</button><button class="fc-btn" data-done>Done</button></div></div>` : ''}
        <div style="display:flex;align-items:center;gap:14px;flex-wrap:wrap;margin-bottom:10px">
          <label class="fc-sw" style="text-transform:none;letter-spacing:0;font-size:12.5px;font-weight:500;color:${C.ink}"><input type="checkbox" data-sandbox ${d.sandbox ? 'checked' : ''}> Sandbox <span style="color:${C.mute};font-weight:400">· no mail leaves Pinpoint for this client — for a developer's test client, never a live one</span></label>
          <span style="margin-left:auto;color:${C.dim}">${d.calls_24h} call${d.calls_24h === 1 ? '' : 's'} in 24 h</span>
        </div>
        <table class="fc-t" style="width:100%"><thead><tr style="text-align:left;color:${C.mute};font-weight:600"><th>Key</th><th>Name</th><th>Scopes</th><th>Created</th><th>Last used</th><th></th></tr></thead><tbody>
          ${(d.keys || []).map(k => `<tr style="${k.revoked_at ? 'opacity:.5' : ''}"><td><code style="font-size:11.5px">${esc(k.prefix)}</code></td><td>${esc(k.name)}</td><td>${esc(k.scopes.join(', '))}</td><td>${when(k.created_at)}</td><td>${when(k.last_used_at)}</td><td style="text-align:right">${k.revoked_at ? `<small style="color:${C.dim}">revoked ${when(k.revoked_at)}</small>` : `<button class="fc-btn" data-revoke="${esc(k.id)}">Revoke</button>`}</td></tr>`).join('') || `<tr><td colspan="6" style="color:${C.dim}">no keys yet</td></tr>`}
        </tbody></table>
        <div style="display:flex;gap:8px;align-items:center;margin-top:10px;flex-wrap:wrap">
          <input data-name placeholder="Key name (e.g. ERP integration)" style="height:32px;flex:1;min-width:200px;border:0.5px solid rgba(0,0,0,.16);border-radius:8px;padding:0 10px;font:inherit;font-size:12.5px">
          <label class="fc-sw" style="text-transform:none;letter-spacing:0;font-size:12px;color:${C.ink}"><input type="checkbox" data-write checked> can write</label>
          <button class="fc-btn wine" data-issue>Issue key</button>
        </div>
        <div style="margin-top:16px;border-top:0.5px solid ${C.line};padding-top:12px">
          <div style="font-size:10.5px;letter-spacing:.08em;text-transform:uppercase;color:${C.mute};font-weight:700;margin-bottom:6px">Webhooks <span style="font-weight:400;letter-spacing:0;text-transform:none">· Pinpoint pushes signed events to the client's endpoint as they happen — price released, confirmed, collected, each shipment stage, documents. The secret is shown once.</span></div>
          ${wsec ? `<div style="border:1px solid ${C.wine};border-radius:10px;padding:12px 14px;margin-bottom:10px;background:#fff"><div style="font-size:10.5px;letter-spacing:.08em;text-transform:uppercase;color:${C.wine};font-weight:700">Endpoint secret — copy it now, it will not be shown again</div><div style="display:flex;gap:8px;align-items:center;margin-top:6px"><code style="flex:1;font-size:12.5px;word-break:break-all;color:${C.ink}">${esc(wsec.secret)}</code><button class="fc-btn" data-wcopy>Copy</button><button class="fc-btn" data-wdone>Done</button></div></div>` : ''}
          <table class="fc-t" style="width:100%"><thead><tr style="text-align:left;color:${C.mute};font-weight:600"><th>Endpoint</th><th>Events</th><th>Last success</th><th>Last failure</th><th></th></tr></thead><tbody>
            ${(w.endpoints || []).map(h => `<tr style="${h.active ? '' : 'opacity:.5'}"><td><code style="font-size:11.5px;word-break:break-all">${esc(h.url)}</code>${h.description ? `<div style="color:${C.mute};font-size:11px">${esc(h.description)}</div>` : ''}</td><td style="font-size:11.5px">${esc(h.events.join(', '))}</td><td>${when(h.last_success_at)}</td><td style="color:${h.failures ? C.wine : C.mute}">${when(h.last_failure_at)}${h.failures ? ` · ${h.failures} in a row` : ''}</td><td style="text-align:right;white-space:nowrap"><button class="fc-btn" data-wping="${esc(h.id)}">Ping</button> <button class="fc-btn" data-wpause="${esc(h.id)}" data-active="${h.active ? 1 : 0}">${h.active ? 'Pause' : 'Resume'}</button> <button class="fc-btn" data-wdel="${esc(h.id)}">Remove</button></td></tr>`).join('') || `<tr><td colspan="5" style="color:${C.dim}">no endpoints yet</td></tr>`}
          </tbody></table>
          <div style="display:flex;gap:8px;align-items:center;margin-top:10px;flex-wrap:wrap">
            <input data-wurl placeholder="https://their-system.example.com/pinpoint" style="height:32px;flex:2;min-width:260px;border:0.5px solid rgba(0,0,0,.16);border-radius:8px;padding:0 10px;font:inherit;font-size:12.5px">
            <input data-wdesc placeholder="Description (optional)" style="height:32px;flex:1;min-width:160px;border:0.5px solid rgba(0,0,0,.16);border-radius:8px;padding:0 10px;font:inherit;font-size:12.5px">
            <select data-wevents style="height:32px;border:0.5px solid rgba(0,0,0,.16);border-radius:8px;font:inherit;font-size:12.5px;background:#fff"><option value="*">All events</option>${(w.events || []).map(e => `<option value="${esc(e)}">${esc(e)}</option>`).join('')}</select>
            <button class="fc-btn wine" data-wadd>Add endpoint</button>
          </div>
          ${(w.deliveries || []).length ? `<details style="margin-top:10px"><summary style="cursor:pointer;color:${C.mute};font-size:12px">Last ${w.deliveries.length} deliveries</summary><table class="fc-t" style="margin-top:6px;width:100%"><tbody>${w.deliveries.map(d => `<tr><td style="color:${C.dim};white-space:nowrap">${when(d.at || d.next_at)}</td><td><code style="font-size:11px">${esc(d.event)}</code>${d.ref ? ` <span style="color:${C.mute}">${esc(d.ref)}</span>` : ''}</td><td style="text-align:right;white-space:nowrap;color:${d.status === 'ok' ? C.mute : d.status === 'dead' ? C.wine : '#B07000'}">${esc(d.status)}${d.http_status ? ' · ' + d.http_status : ''}${d.attempt > 1 ? ' · try ' + d.attempt : ''}${d.status !== 'ok' ? ` <button class="fc-btn" data-wredo="${esc(d.id)}" style="height:22px;padding:0 8px;font-size:11px">Retry</button>` : ''}</td></tr>`).join('')}</tbody></table></details>` : ''}
        </div>
        ${(d.calls || []).length ? `<details style="margin-top:12px"><summary style="cursor:pointer;color:${C.mute};font-size:12px">Last ${d.calls.length} calls</summary><table class="fc-t" style="margin-top:6px"><tbody>${d.calls.map(c => `<tr><td style="color:${C.dim};white-space:nowrap">${when(c.at)}</td><td><code style="font-size:11px">${esc(c.method)} ${esc(c.path)}</code></td><td style="text-align:right;color:${c.status >= 400 ? C.wine : C.mute}">${c.status} · ${c.ms} ms</td></tr>`).join('')}</tbody></table></details>` : ''}`;
      body.querySelector('[data-issue]').onclick = async () => { const name = body.querySelector('[data-name]').value.trim() || 'API key'; const scopes = body.querySelector('[data-write]').checked ? ['read', 'write'] : ['read'];
        try { reveal = await req('/clients/' + encodeURIComponent(cid) + '/api-keys', { method: 'POST', body: JSON.stringify({ name, scopes }) }); await paint(); } catch (e) { msg('fc-n-msg', e.message, 'err'); } };
      body.querySelectorAll('[data-revoke]').forEach(b => { b.onclick = async () => { if (!confirm('Revoke this key? Systems using it stop working at once.')) return; try { await req('/clients/' + encodeURIComponent(cid) + '/api-keys/' + b.dataset.revoke, { method: 'DELETE' }); await paint(); } catch (e) { msg('fc-n-msg', e.message, 'err'); } }; });
      const sb = body.querySelector('[data-sandbox]'); sb.onchange = async () => { try { await req('/clients/' + encodeURIComponent(cid) + '/sandbox', { method: 'PUT', body: JSON.stringify({ on: sb.checked }) }); } catch (e) { sb.checked = !sb.checked; msg('fc-n-msg', e.message, 'err'); } };
      const cp = body.querySelector('[data-copy]'); if (cp) cp.onclick = async () => { try { await navigator.clipboard.writeText(reveal.key); cp.textContent = 'Copied'; } catch (_) {} };
      const dn = body.querySelector('[data-done]'); if (dn) dn.onclick = () => { reveal = null; paint(); };
      const W = '/clients/' + encodeURIComponent(cid) + '/webhooks';
      body.querySelector('[data-wadd]').onclick = async () => { const url = body.querySelector('[data-wurl]').value.trim(); const ev = body.querySelector('[data-wevents]').value; const desc = body.querySelector('[data-wdesc]').value.trim();
        try { wsec = await req(W, { method: 'POST', body: JSON.stringify({ url, events: [ev], description: desc }) }); await paint(); } catch (e) { msg('fc-n-msg', e.message, 'err'); } };
      body.querySelectorAll('[data-wdel]').forEach(b => { b.onclick = async () => { if (!confirm('Remove this endpoint? Deliveries to it stop at once.')) return; try { await req(W + '/' + b.dataset.wdel, { method: 'DELETE' }); await paint(); } catch (e) { msg('fc-n-msg', e.message, 'err'); } }; });
      body.querySelectorAll('[data-wpause]').forEach(b => { b.onclick = async () => { try { await req(W + '/' + b.dataset.wpause, { method: 'PUT', body: JSON.stringify({ active: b.dataset.active !== '1' }) }); await paint(); } catch (e) { msg('fc-n-msg', e.message, 'err'); } }; });
      body.querySelectorAll('[data-wping]').forEach(b => { b.onclick = async () => { b.textContent = '…'; try { const r = await req(W + '/' + b.dataset.wping + '/ping', { method: 'POST', body: '{}' }); b.textContent = r.status === 'ok' ? 'Reached ✓' : 'Failed ✗'; setTimeout(paint, 1200); } catch (e) { b.textContent = 'Failed ✗'; msg('fc-n-msg', e.message, 'err'); } }; });
      body.querySelectorAll('[data-wredo]').forEach(b => { b.onclick = async () => { try { await req(W + '/deliveries/' + b.dataset.wredo + '/redeliver', { method: 'POST', body: '{}' }); await paint(); } catch (e) { msg('fc-n-msg', e.message, 'err'); } }; });
      const wc = body.querySelector('[data-wcopy]'); if (wc) wc.onclick = async () => { try { await navigator.clipboard.writeText(wsec.secret); wc.textContent = 'Copied'; } catch (_) {} };
      const wd = body.querySelector('[data-wdone]'); if (wd) wd.onclick = () => { wsec = null; paint(); };
    };
    await paint();
  }
  // ── New client (admin): template → preview → create, through /ops/provision-client ──
  let _tpl = null;
  async function wireNew(host, g, msg) {
    const from = g('fc-n-from'), fac = g('fc-n-fac'), pv = g('fc-n-preview'), create = g('fc-n-create');
    const loadTpl = async (name) => { try { _tpl = await req('/ops/provision-client/template?from=' + encodeURIComponent(name || 'GRBA')); } catch (e) { msg('fc-n-msg', e.message, 'err'); return; }
      if (!from.options.length) from.innerHTML = (_tpl.clients || []).map(c => `<option value="${esc(c.id)}" ${c.id === _tpl.from ? 'selected' : ''}>${esc(c.id)} — ${esc(c.name)}</option>`).join('');
      fac.innerHTML = (_tpl.all_facilities || []).map(f => `<label class="fc-sw" style="text-transform:none;letter-spacing:0;font-size:12.5px;font-weight:500;color:${C.ink}"><input type="checkbox" data-fac="${esc(f.code)}" ${(_tpl.facilities || []).includes(f.code) ? 'checked' : ''}> ${esc(f.code)} <span style="color:${C.mute};font-weight:400">· ${esc(f.name)}</span></label>`).join('') || `<span style="color:${C.dim}">no facilities</span>`;
      pv.innerHTML = ''; create.disabled = true; };
    await loadTpl('GRBA'); if (_tpl && !_tpl.exists && (_tpl.clients || []).length) { from.value = _tpl.clients[0].id; await loadTpl(from.value); }   // no GRBA here: start from the first client
    from.onchange = () => loadTpl(from.value);
    const codeEl = g('fc-n-code'); let codeTouched = false; codeEl.addEventListener('input', () => { codeTouched = !!codeEl.value.trim(); });
    g('fc-n-id').addEventListener('input', () => { if (!codeTouched) codeEl.value = g('fc-n-id').value.toUpperCase().replace(/[^A-Z]/g, '').slice(0, 3); });
    const body = () => ({ client_id: g('fc-n-id').value.trim().toUpperCase(), code: codeEl.value.trim().toUpperCase(), name: g('fc-n-name').value.trim(), clerk_org_id: g('fc-n-org').value.trim(), client_to: g('fc-n-cli').value.trim(), copy_from: from.value, facilities: [...fac.querySelectorAll('[data-fac]:checked')].map(i => i.getAttribute('data-fac')), sort_order: _tpl && _tpl.next_sort_order });
    ['fc-n-id', 'fc-n-code', 'fc-n-name', 'fc-n-org', 'fc-n-cli'].forEach(id => g(id).addEventListener('input', () => { create.disabled = true; }));
    g('fc-n-preview-btn').onclick = async () => {
      msg('fc-n-msg', '', ''); pv.innerHTML = '';
      try { const p = await req('/ops/provision-client/preview', { method: 'POST', body: JSON.stringify(body()) });
        if (!p.client_to) p.errs = (p.errs || []).concat(['client recipients: at least one e-mail address']);
        const li = (arr) => arr.length ? arr.map(esc).join(', ') : '—';
        pv.innerHTML = `<div style="border:0.5px solid ${C.line};border-radius:10px;padding:12px 14px;font-size:12px;line-height:1.6">
          ${p.errs && p.errs.length ? `<div style="color:${C.wine};font-weight:600">${p.errs.map(esc).join('<br>')}</div>` : `<div><b>${esc(p.client_id)}</b> · code ${esc(p.code || '—')} — ${esc(p.name)} · Clerk ${esc(p.org)}${p.already && p.already.client ? ` <span style="color:${C.wine}">(client already exists — nothing is overwritten)</span>` : ''}</div>`}
          <div><b>Pages &amp; capabilities</b> (from ${esc(p.copy_from || 'the form')}): ${li(p.caps || [])}</div>
          <div><b>Facilities</b>: ${li(p.facilities || [])}${p.partners_gaining_access && p.partners_gaining_access.length ? ` · <span style="color:#B07000">partner organisations that will see this client: ${li(p.partners_gaining_access)}</span>` : ' · no partner organisation sees this client yet'}</div>
          ${p.copied ? `<div><b>Rules copied</b>: ${p.copied.rules.length} · <b>Mail</b>: ${p.copied.mail ? 'sender, VelOzity inbox and partner copied' : 'sender and VelOzity inbox from the environment; partner not set'} · <b>client recipients</b>: ${esc(p.client_to || '—')}</div>` : ''}
        </div>`;
        create.disabled = !!(p.errs && p.errs.length);
      } catch (e) { msg('fc-n-msg', e.message, 'err'); }
    };
    create.onclick = async () => {
      create.disabled = true;
      try { const r = await req('/ops/provision-client', { method: 'POST', body: JSON.stringify({ ...body(), confirm: '1' }) });
        _flash = ['fc-n-msg', `${r.client_id} created — pick it in the client switcher to add its suppliers and products.`, 'ok'];
        try { window.dispatchEvent(new CustomEvent('tenancy:refresh')); } catch (_) {}
        await render(host); const n = host.querySelector('#fc-new'); if (n) n.scrollIntoView({ block: 'nearest' });
      } catch (e) { msg('fc-n-msg', e.message, 'err'); create.disabled = false; }
    };
  }
  window._finClients = { render, used: () => _used.slice() };
})();
