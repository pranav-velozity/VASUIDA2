// commitments_additive.js — the Commitments page: every KPI and obligation as a clock (this week) and the month's
// scorecard (Part A · VelOzity, Part B · the client and its vendors). One page for VelOzity and the client; money
// (credit exposure, Part B charges) shows to VelOzity admins only. Level 0 = measure only — nothing here bills.
(function () {
  'use strict';
  const el = (id) => document.getElementById(id);
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const apiBase = () => (document.querySelector('meta[name="api-base"]')?.content || window.apiBase || '').replace(/\/+$/, '');
  async function tok() { if (window.Clerk?.session) { try { return await window.Clerk.session.getToken(); } catch (e) {} } return null; }
  async function req(path, opts) {
    const t = await tok(), o = opts || {}; const headers = { 'Content-Type': 'application/json', ...(o.headers || {}) };
    if (t) headers.Authorization = 'Bearer ' + t; if (window.pinpointClient) headers['x-pinpoint-client'] = window.pinpointClient;
    const r = await fetch(apiBase() + path, { ...o, headers }); const txt = await r.text(); let d = null; try { d = txt ? JSON.parse(txt) : null; } catch (e) { d = txt; }
    if (!r.ok) { const e = new Error((d && (d.message || d.error)) || ('HTTP ' + r.status)); e.status = r.status; e.body = d; throw e; } return d;
  }
  const C = { ink: '#1C1C1E', mute: '#6E6E73', faint: '#AEAEB2', line: 'rgba(0,0,0,.08)', rose: '#990033', amber: '#F5BD25', lime: '#C7EA46', ground: '#F5F5F7' };
  const nf = (n) => Number(n || 0).toLocaleString('en-AU'); const usd = (n) => 'USD ' + Number(n || 0).toLocaleString('en-US', { minimumFractionDigits: 0, maximumFractionDigits: 0 });
  const mondayOf = (d) => { const x = new Date(d); const dow = x.getUTCDay() || 7; x.setUTCDate(x.getUTCDate() - (dow - 1)); return x.toISOString().slice(0, 10); };
  const addDays = (s, n) => { const d = new Date(s + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return d.toISOString().slice(0, 10); };
  const fmtDay = (s) => s ? new Date(String(s).slice(0, 10) + 'T00:00:00Z').toLocaleDateString('en-AU', { day: 'numeric', month: 'short', timeZone: 'UTC' }) : '';
  const fmtAt = (iso) => iso ? new Date(iso).toLocaleString('en-AU', { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit', timeZone: 'Australia/Sydney' }) + ' SYD' : '';
  const ICO = {
    clock: '<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round"><circle cx="12" cy="12" r="9"/><path d="M12 7v5l3 2"/></svg>',
    x: '<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.8" stroke-linecap="round"><path d="M6 6l12 12M18 6L6 18"/></svg>',
    check: '<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.8" stroke-linecap="round" stroke-linejoin="round"><path d="M5 12.5l4.5 4.5L19 7"/></svg>',
    hand: '<svg width="15" height="15" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.4" stroke-linecap="round"><path d="M7 11V6a1.5 1.5 0 013 0v5M10 10V4.5a1.5 1.5 0 013 0V10M13 10V6a1.5 1.5 0 013 0v7"/><path d="M16 13l2-2a1.4 1.4 0 012 2l-4 5a5 5 0 01-4 2H11a5 5 0 01-5-5v-3"/></svg>',
    dot: '<svg width="15" height="15" viewBox="0 0 24 24" fill="currentColor"><circle cx="12" cy="12" r="4"/></svg>',
  };
  const gi = (name, tone) => `<span class="cmt-gi ${tone}" aria-hidden="true">${ICO[name]}</span>`;
  const TONE = { open: ['clock', 'amber'], at_risk: ['clock', 'amber'], missed: ['x', 'rose'], lapsed: ['hand', 'ink'], met: ['check', 'mint'], unmeasured: ['dot', 'faint'], excluded: ['dot', 'faint'] };
  const WORD = { open: 'running', missed: 'breached', lapsed: 'lapsed', met: 'met', unmeasured: 'no capture yet', excluded: 'excluded' };

  function styles() {
    if (el('cmt-css')) return; const s = document.createElement('style'); s.id = 'cmt-css'; s.textContent = `
      .cmt-root{padding:20px 28px 40px;color:${C.ink};font-family:inherit;display:flex;flex-direction:column;gap:16px;max-width:1480px;margin:0 auto}
      .cmt-head{display:flex;justify-content:space-between;align-items:flex-end;gap:16px;flex-wrap:wrap}
      .cmt-h1{font-size:22px;font-weight:800;letter-spacing:-.02em}.cmt-sub{font-size:12.5px;color:${C.mute};margin-top:3px}
      .cmt-chip{display:inline-block;background:${C.ground};font-size:11.5px;font-weight:700;padding:5px 12px;border-radius:999px;white-space:nowrap}.cmt-chip.mint{background:${C.lime};color:#1f3d2b}.cmt-chip.amber{background:${C.amber}}.cmt-chip.ink{background:${C.ink};color:#fff}
      .cmt-tiles{display:grid;grid-template-columns:repeat(4,1fr);gap:12px}
      .cmt-tile{background:#fff;border:.5px solid ${C.line};border-radius:16px;padding:14px 16px;display:flex;align-items:center;gap:12px}.cmt-tile b{font-size:24px;font-weight:800;letter-spacing:-.02em;display:block;line-height:1}.cmt-tile small{font-size:11.5px;color:${C.mute}}
      .cmt-gi{width:30px;height:30px;border-radius:9px;flex:none;display:inline-flex;align-items:center;justify-content:center;position:relative;box-shadow:0 4px 10px rgba(0,0,0,.22),inset 0 1px 0 rgba(255,255,255,.45),inset 0 -2px 4px rgba(0,0,0,.22);color:#fff}.cmt-gi::before{content:'';position:absolute;inset:1px;border-radius:8px;background:linear-gradient(180deg,rgba(255,255,255,.35),rgba(255,255,255,0) 55%);pointer-events:none}
      .cmt-gi.rose{background:linear-gradient(145deg,#FF7FA6,#B8003F)}.cmt-gi.amber{background:linear-gradient(145deg,#FFD27A,#D98A00)}.cmt-gi.mint{background:linear-gradient(145deg,#8FEBC2,#17885A)}.cmt-gi.ink{background:linear-gradient(145deg,#6B6B75,#1C1C1E)}.cmt-gi.faint{background:linear-gradient(145deg,#E5E5EA,#B9B9C0);color:#fff}
      .cmt-bar{display:flex;justify-content:space-between;align-items:center;gap:12px;flex-wrap:wrap}
      .cmt-tabs{display:flex;gap:3px;background:${C.ground};border-radius:10px;padding:3px}.cmt-tab{border:none;background:transparent;color:${C.mute};font:600 12px inherit;padding:6px 14px;border-radius:8px;cursor:pointer}.cmt-tab.on{background:${C.rose};color:#fff}
      .cmt-step{display:inline-flex;align-items:center;gap:6px}.cmt-step button{border:.5px solid #d6d2c4;background:#fff;border-radius:8px;width:28px;height:28px;cursor:pointer;font-size:14px;font-family:inherit}.cmt-step select{border:.5px solid #d6d2c4;border-radius:8px;padding:5px 8px;font:600 12px inherit;background:#fff}
      .cmt-card{background:#fff;border:.5px solid ${C.line};border-radius:16px;padding:16px 18px;display:flex;flex-direction:column;gap:10px}
      .cmt-sec{font-size:11.5px;font-weight:800;letter-spacing:.06em;text-transform:uppercase;color:${C.mute};margin-top:4px}
      .cmt-row{display:grid;grid-template-columns:30px 54px minmax(0,1fr) 150px 130px 160px;gap:12px;align-items:center;padding:8px 0;border-top:.5px solid ${C.line};font-size:12.5px}.cmt-row:first-of-type{border-top:none}
      .cmt-row .k{font-weight:800;color:${C.mute}}.cmt-row .l{font-weight:600}.cmt-row .s{color:${C.mute};font-size:11.5px}.cmt-row .v{font-variant-numeric:tabular-nums;text-align:right}.cmt-row .r{color:${C.mute};font-size:11.5px}
      .cmt-row .why{grid-column:3 / -1;font-size:11.5px;color:${C.mute};margin-top:-4px}
      .cmt-pill{display:inline-block;padding:3px 9px;border-radius:999px;font-size:11px;font-weight:700;background:${C.ground}}.cmt-pill.met{background:#E8F2CF}.cmt-pill.missed{background:#F3D9E0;color:${C.rose}}.cmt-pill.lapsed{background:${C.ink};color:#fff}.cmt-pill.open{background:${C.amber}}
      .cmt-money{display:grid;grid-template-columns:repeat(3,1fr);gap:12px}.cmt-money .cmt-tile b{font-size:20px}
      .cmt-empty{padding:40px;text-align:center;color:${C.mute};font-size:13px}
      .cmt-two{display:grid;grid-template-columns:1fr 1fr;gap:16px;align-items:start}.cmt-root.narrow .cmt-two{grid-template-columns:1fr}
      .cmt-btn{white-space:nowrap;background:#fff;color:${C.ink};border:.5px solid #d6d2c4;border-radius:8px;padding:5px 10px;font-size:11.5px;font-weight:600;font-family:inherit;cursor:pointer}.cmt-btn.rose{background:${C.rose};color:#fff;border-color:${C.rose}}.cmt-btn:disabled{opacity:.5}
      .cmt-in{width:100%;border:.5px solid #d6d2c4;border-radius:7px;padding:5px 7px;font:inherit;font-size:12px;background:#fff}.cmt-card label{display:flex;flex-direction:column;gap:3px;font-size:11px;color:${C.mute};font-weight:600}
      .cmt-fold{cursor:pointer;user-select:none}.cmt-fold::before{content:'▸ ';color:${C.faint}}.cmt-fold.on::before{content:'▾ '}
      .cmt-root.narrow .cmt-tiles,.cmt-root.narrow .cmt-money{grid-template-columns:repeat(2,1fr)}.cmt-root.narrow .cmt-row{grid-template-columns:30px 54px minmax(0,1fr) 110px}.cmt-root.narrow .cmt-row .r,.cmt-root.narrow .cmt-row .d{display:none}
    `; document.head.appendChild(s);
  }

  const S = { week: null, month: null, tab: 'clocks', clocks: null, score: null, settle: null, defs: null, foldUn: false, ready: null, inc: null, incForm: null, readyOpen: null, busy: null, props: null, cases: null, caseForm: null, respondTo: null };
  const internal = () => !!window.pinpointIsInternal && !window.pinpointIsPartner;
  async function load() {
    if (!S.week) S.week = mondayOf(new Date()); if (!S.month) S.month = S.week.slice(0, 7);
    if (!S.defs) S.defs = await req('/commitments/defs');
    if (S.tab === 'clocks') { S.clocks = await req(`/commitments/clocks?week=${S.week}`);
      if (internal() || window.pinpointIsPartner) { S.ready = await req(`/readiness?week=${S.week}`).catch(() => null); S.inc = await req(`/incidents?week=${S.week}`).catch(() => null); S.props = internal() ? await req('/pulse/proposals').catch(() => null) : null; }
      S.cases = await req(`/cases?status=open`).catch(() => null); }
    else { S.score = await req(`/commitments/scorecard?month=${S.month}`); S.settle = internal() ? await req(`/commitments/settlement?month=${S.month}`).catch(() => null) : null; }
  }
  function page() {
    let sec = el('page-commitments'); if (!sec) { sec = document.createElement('section'); sec.id = 'page-commitments'; sec.className = 'hidden'; document.body.appendChild(sec); }
    if (!el('cmt-root')) { const r = document.createElement('div'); r.id = 'cmt-root'; r.className = 'cmt-root'; sec.appendChild(r); }
    return sec;
  }
  function subjectText(i) { const t = i.subject_type; if (t === 'week') return ''; if (t === 'consignment') return i.subject_id; if (t === 'po') return 'PO ' + i.subject_id; if (t === 'overage') return (i.detail && i.detail.po ? 'PO ' + i.detail.po + ' · ' + i.detail.sku : 'overage'); if (t === 'batch') return i.detail && i.detail.ref || 'return'; return i.subject_id; }
  function valueText(i) {
    if (i.status === 'unmeasured') return ''; if (i.value == null && i.status === 'open') return i.due_at ? 'due ' + fmtAt(i.due_at) : '';
    const u = { pct: '%', pct_of: '%', pct_pos: '% of POs', hours_late: ' h late', calendar_days: ' d', days: ' d', day: '', bd: ' bd', pos: ' POs', approved: '', incidents: '' }[i.unit] ?? (' ' + (i.unit || ''));
    const yesno = { approved: ['approved', 'auto-chosen'], stamped: ['recorded', 'not recorded'], on_time: ['on time', 'late'], on_file: ['on file', 'missing'] }[i.unit];
    const v = i.value == null ? '—' : (i.unit === 'day' ? 'Day ' + i.value : yesno ? (i.value ? yesno[0] : yesno[1]) : nf(i.value) + u);
    const tg = i.target == null || yesno ? '' : ` <span class="s">· ${i.unit === 'pct_of' || i.unit === 'incidents' ? 'limit' : 'target'} ${i.unit === 'day' ? 'Day ' + i.target : (i.unit === 'hours_late' ? 'on time' : nf(i.target) + u)}</span>`;
    return v + tg;
  }
  function row(i) {
    const st = i.status === 'open' && i.due_at && (new Date(i.due_at) - Date.now()) < 48 * 3600000 ? 'at_risk' : i.status; const [ic, tone] = TONE[st] || TONE.open;
    const why = i.status === 'lapsed' ? `Lapsed — ${esc(i.lapse_reason || i.lapse_by)}` : (i.status === 'unmeasured' ? esc(i.detail && i.detail.note || 'no capture point yet') : (i.lapse_by && i.status !== 'met' ? `Prerequisite missed: ${esc(i.lapse_by)}` : ''));
    const charge = internal() && i.charge && (i.charge.usd || i.charge.qty) ? `<span class="cmt-pill missed">${i.charge.usd != null ? usd(i.charge.usd) : nf(i.charge.qty) + ' × rate'}</span>` : '';
    return `<div class="cmt-row" data-obs="${i.id}">${gi(ic, tone)}<span class="k">${esc(i.key)}</span><span class="l">${esc(i.label)}${subjectText(i) ? ` <span class="s">· ${esc(subjectText(i))}</span>` : ''}</span><span class="v">${valueText(i)}</span><span class="d s">${i.due_at ? (i.status === 'open' ? 'due ' : 'by ') + fmtAt(i.due_at) : ''}</span><span class="r">${WORD[i.status] || i.status}${i.credit_eligible === false && i.status !== 'unmeasured' ? ' · implementation' : ''} ${charge}</span>${why ? `<div class="why">${why}</div>` : ''}</div>`;
  }
  // Pulse decisions — what the agents propose at "propose"; approving executes, rejecting or editing with a note teaches
  function proposalsCard() {
    const P = S.props.proposals || []; if (!P.length) return '';
    return `<div class="cmt-card"><div class="cmt-sec" style="display:flex;justify-content:space-between;align-items:center"><span>Pulse proposes · ${P.length} waiting</span><span style="font-weight:600;text-transform:none;letter-spacing:0">approve executes · a note becomes a lesson</span></div>
      ${P.map(r => `<div class="cmt-row" style="grid-template-columns:30px minmax(0,1fr) 260px">${gi('clock', 'amber')}<span class="l">${esc(r.action)}<span class="s" style="display:block">${esc(r.agent || 'Pulse')} · ${esc(r.category)} · ${esc(r.reasoning || '')}${r.used && r.used.lessons && r.used.lessons.length ? ` · applying: “${esc(r.used.lessons[0])}”` : ''}</span></span>
        <span class="r" style="display:flex;gap:6px;justify-content:flex-end;align-items:center"><input class="cmt-in" data-pnote="${r.id}" placeholder="note (optional)" style="width:120px"><button class="cmt-btn rose" data-pdec="${r.id}" data-st="accepted">Approve</button><button class="cmt-btn" data-pdec="${r.id}" data-st="rejected">Reject</button></span></div>`).join('')}</div>`;
  }
  // Cases — support, exceptions, feedback, disputes, SOP notices; the requester sees the status, VelOzity works them
  function casesCard() {
    const C_ = S.cases; const list = C_.cases || []; const f = S.caseForm; const K = C_.kinds || {};
    const due = (c) => c.due_at ? ((new Date(c.due_at) < Date.now() && c.status === 'open') ? `<span class="cmt-pill missed">overdue</span>` : `due ${fmtAt(c.due_at)}`) : '';
    const form = f ? `<div class="why" style="margin-top:6px;display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;align-items:end">
        <label>Kind<select data-cf="kind" class="cmt-in">${Object.entries(K).filter(([k]) => internal() || ['support', 'feedback', 'dispute', 'sop'].includes(k)).map(([k, l]) => `<option value="${k}" ${f.kind === k ? 'selected' : ''}>${esc(l)}</option>`).join('')}</select></label>
        <label>Priority<select data-cf="priority" class="cmt-in">${(C_.priorities || []).map(p => `<option ${f.priority === p ? 'selected' : ''}>${p}</option>`).join('')}</select></label>
        <label>Subject<input data-cf="subject_id" class="cmt-in" placeholder="movement, PO, invoice ref (optional)"></label>
        <label style="grid-column:1 / span 3">Title<input data-cf="title" class="cmt-in" placeholder="what is needed"></label>
        <label style="grid-column:1 / span 3">Detail<input data-cf="body" class="cmt-in" placeholder="context, dates, references"></label>
        ${f.kind === 'sop' ? `<label>Effective date<input type="date" data-cfm="effective_date" class="cmt-in"></label>` : ''}${f.kind === 'dispute' ? `<label>Invoice date<input type="date" data-cfm="invoice_date" class="cmt-in"></label>` : ''}
        ${f.err ? `<div style="grid-column:1 / span 3;color:${C.rose};font-weight:600">${esc(f.err)}</div>` : ''}
        <div style="grid-column:1 / span 3;display:flex;gap:8px"><button class="cmt-btn rose" data-csave ${S.busy ? 'disabled' : ''}>Open the case</button><button class="cmt-btn" data-ccancel>Cancel</button></div></div>` : '';
    const line = (c) => { const rt = S.respondTo === c.id; return `<div class="cmt-row" style="grid-template-columns:30px 60px minmax(0,1fr) 150px 200px">${gi(c.status === 'resolved' ? 'check' : (c.priority === 'P1' ? 'x' : 'clock'), c.status === 'resolved' ? 'mint' : (c.priority === 'P1' ? 'rose' : 'amber'))}<span class="k">${esc(c.priority)}</span><span class="l">${esc(c.title)}<span class="s" style="display:block">${esc(c.ref)} · ${esc(K[c.kind] || c.kind)}${c.subject_id ? ' · ' + esc(c.subject_id) : ''} · ${esc(c.requester_org)}${c.owner ? ' · ' + esc(c.owner) : ''} · opened ${fmtAt(c.opened_at)}${c.first_response_at ? ' · responded ' + fmtAt(c.first_response_at) : ''}${c.escalations && c.escalations.length ? ` · escalated ×${c.escalations.length}` : ''}</span></span><span class="v">${due(c)}</span><span class="r" style="display:flex;gap:6px;justify-content:flex-end">${internal() || window.pinpointIsPartner ? (c.status !== 'resolved' ? `<button class="cmt-btn" data-crespond="${c.id}">${c.first_response_at ? 'Note' : 'Respond'}</button><button class="cmt-btn" data-cresolve="${c.id}">Resolve</button>` : '') : (c.status === 'resolved' ? `<button class="cmt-btn" data-creopen="${c.id}">Reopen</button>` : '')}</span>
      ${rt ? `<div class="why" style="margin-top:4px;display:flex;gap:8px"><input class="cmt-in" data-ctext="${c.id}" placeholder="${S.respondKind === 'resolve' ? 'how it was resolved' : 'your response to the requester'}" style="flex:1"><button class="cmt-btn rose" data-csend="${c.id}">${S.respondKind === 'resolve' ? 'Resolve' : 'Send'}</button><button class="cmt-btn" data-ccancelr>Cancel</button></div>` : ''}</div>`; };
    return `<div class="cmt-card"><div class="cmt-sec" style="display:flex;justify-content:space-between;align-items:center"><span>Cases · ${list.length} open</span>${!f ? `<button class="cmt-btn" data-copen>Open a case</button>` : ''}</div>${list.length ? list.map(line).join('') : '<div class="cmt-empty">Nothing open.</div>'}${form}</div>`;
  }
  function readinessCard() {
    const R = S.ready; const lv = R.level; const sups = R.suppliers || [];
    const line = (sp) => { const open = S.readyOpen === sp.supplier; return `<div class="cmt-row" style="grid-template-columns:30px minmax(0,1fr) 120px 170px"><span class="cmt-fold ${open ? 'on' : ''}" data-rsup="${esc(sp.supplier)}"></span><span class="l">${esc(sp.supplier)} <span class="s">· ${nf(sp.pos)} PO${sp.pos === 1 ? '' : 's'} · ${nf(sp.units)} units${sp.email ? '' : ' · no email on the plan'}</span></span><span class="v">${sp.confirmed === sp.pos ? '<span class="cmt-pill met">confirmed</span>' : sp.escalated ? '<span class="cmt-pill lapsed">escalated</span>' : sp.confirmed ? `<span class="cmt-pill open">${sp.confirmed} of ${sp.pos}</span>` : `<span class="cmt-pill">${sp.sent_at ? (sp.chases ? `chased ×${sp.chases}` : 'link sent') : 'not asked'}</span>`}</span><span class="r">${lv >= 1 && sp.email && sp.confirmed < sp.pos ? `<button class="cmt-btn" data-rsend="${esc(sp.supplier)}" data-kind="${sp.sent_at ? 'chase' : 'ask'}">${sp.sent_at ? 'Chase' : 'Send link'}</button>${sp.chases >= 2 && !sp.escalated ? ` <button class="cmt-btn rose" data-resc="${esc(sp.supplier)}">Tell the client</button>` : ''}` : ''}</span>
      ${open ? `<div class="why" style="margin-top:4px">${sp.rows.map(r => `<div style="display:flex;gap:10px;align-items:center;padding:3px 0"><span style="min-width:110px;font-weight:600;color:${C.ink}">${esc(r.po)}</span><span style="min-width:70px">${nf(r.planned_units)} u</span><input type="date" value="${esc((r.expected_handover || '').slice(0, 10))}" data-rpo="${esc(r.po)}" style="border:.5px solid #d6d2c4;border-radius:7px;padding:3px 6px;font:inherit;font-size:11.5px"><span>${r.confirmed_at ? `confirmed · ${r.confirmed_via === 'link' ? 'by the vendor' : 'by VelOzity'}` : 'not confirmed'}</span><button class="cmt-btn" data-rconf="${esc(r.po)}">Confirm</button></div>`).join('')}</div>` : ''}</div>`; };
    return `<div class="cmt-card"><div class="cmt-sec" style="display:flex;justify-content:space-between;align-items:center"><span>Vendor readiness · handover dates</span><span style="font-weight:600;text-transform:none;letter-spacing:0">${R.confirmed} of ${R.pos} POs confirmed${lv === 0 ? ' · links off (Clients → Features → Vendor readiness)' : ''}</span></div>
      ${sups.length ? sups.map(line).join('') : '<div class="cmt-empty">No plan for this week yet.</div>'}
      ${lv >= 1 && sups.some(sp => sp.email && !sp.sent_at) ? `<div style="padding-top:8px"><button class="cmt-btn rose" data-rsend-all>Send links to every supplier with an email</button></div>` : ''}</div>`;
  }
  function incidentsCard() {
    const I_ = S.inc; const list = I_.incidents || []; const K = Object.fromEntries((I_.kinds || []).map(k => [k.kind, k])); const f = S.incForm;
    const form = f ? `<div class="why" style="margin-top:6px;display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:8px;align-items:end">
        <label>What<select data-if="kind" class="cmt-in">${(I_.kinds || []).map(k => `<option value="${k.kind}" ${f.kind === k.kind ? 'selected' : ''}>${esc(k.label)}</option>`).join('')}</select></label>
        <label>Attributed to<select data-if="attributed" class="cmt-in">${(I_.who || []).map(w => `<option value="${w}" ${f.attributed === w ? 'selected' : ''}>${w}</option>`).join('')}</select></label>
        <label>When<input type="date" data-if="at" class="cmt-in" value="${esc(f.at || new Date().toISOString().slice(0, 10))}"></label>
        <label>Subject<input data-if="subject_id" class="cmt-in" placeholder="consignment ref, PO or blank" value="${esc(f.subject_id || '')}"></label>
        <label>Type<select data-if="subject_type" class="cmt-in">${['consignment', 'po', 'week'].map(t => `<option ${f.subject_type === t ? 'selected' : ''}>${t}</option>`).join('')}</select></label>
        <label>Quantity<input type="number" min="0" step="1" data-if="quantity" class="cmt-in" value="${esc(f.quantity == null ? 1 : f.quantity)}"></label>
        <label style="grid-column:1 / span 3">Cause<input data-if="cause" class="cmt-in" placeholder="what happened and why" value="${esc(f.cause || '')}"></label>
        ${f.err ? `<div style="grid-column:1 / span 3;color:${C.rose};font-weight:600">${esc(f.err)}</div>` : ''}
        <div style="grid-column:1 / span 3;display:flex;gap:8px"><button class="cmt-btn rose" data-isave ${S.busy ? 'disabled' : ''}>Record</button><button class="cmt-btn" data-icancel>Cancel</button></div></div>` : '';
    return `<div class="cmt-card"><div class="cmt-sec" style="display:flex;justify-content:space-between;align-items:center"><span>Incidents · loss, damage, D&amp;D, slot changes</span>${!f ? `<button class="cmt-btn" data-iopen>Record an incident</button>` : ''}</div>
      ${list.length ? list.map(i => `<div class="cmt-row" style="grid-template-columns:30px minmax(0,1fr) 110px 120px">${gi('x', i.attributed === 'velozity' || i.attributed === 'partner' ? 'rose' : 'ink')}<span class="l">${esc((K[i.kind] || {}).label || i.kind)}${i.subject_id ? ` <span class="s">· ${esc(i.subject_id)}</span>` : ''}<span class="s" style="display:block">${esc(i.cause)} · attributed to <b>${esc(i.attributed)}</b> · ${fmtDay(i.at)}</span></span><span class="v">${nf(i.quantity)} ${esc(i.unit || '')}</span><span class="r">${internal() ? `<button class="cmt-btn" data-ivoid="${i.id}" title="Void (recorded in error)">void</button>` : ''}</span></div>`).join('') : '<div class="cmt-empty">None recorded this week.</div>'}
      ${form}</div>`;
  }
  function paintClocks(root) {
    const d = S.clocks; const c = d.counts; const impl = d.implementation || {};
    const live = d.items.filter(i => i.status !== 'unmeasured'); const un = d.items.filter(i => i.status === 'unmeasured');
    const sortK = (a, b) => ({ missed: 0, lapsed: 1, open: 2, met: 3 }[a.status] - { missed: 0, lapsed: 1, open: 2, met: 3 }[b.status]) || String(a.key).localeCompare(String(b.key), undefined, { numeric: true }) || String(a.subject_id).localeCompare(String(b.subject_id));
    const A = live.filter(i => i.part === 'A').sort(sortK), Bp = live.filter(i => i.part === 'B').sort(sortK);
    const unKeys = [...new Map(un.map(i => [i.key, i])).values()];
    return `
      <div class="cmt-tiles">
        <div class="cmt-tile">${gi('clock', 'amber')}<div><b>${nf(c.at_risk)}</b><small>at risk · next 48 h</small></div></div>
        <div class="cmt-tile">${gi('x', 'rose')}<div><b>${nf(c.breached)}</b><small>breached</small></div></div>
        <div class="cmt-tile">${gi('hand', 'ink')}<div><b>${nf(c.lapsed)}</b><small>lapsed · prerequisite missed by the other side</small></div></div>
        <div class="cmt-tile">${gi('check', 'mint')}<div><b>${nf(c.met)}</b><small>met</small></div></div>
      </div>
      ${S.props && S.props.proposals ? proposalsCard() : ''}
      ${S.cases ? casesCard() : ''}
      ${(S.ready || S.inc) ? `<div class="cmt-two">${S.ready ? readinessCard() : ''}${S.inc ? incidentsCard() : ''}</div>` : ''}
      <div class="cmt-card"><div class="cmt-sec">Part A · VelOzity's service levels</div>${A.length ? A.map(row).join('') : `<div class="cmt-empty">No shipments or POs in this week yet.</div>`}</div>
      <div class="cmt-card"><div class="cmt-sec">Part B · ${esc(window.pinpointClient || 'the client')} and vendors</div>${Bp.length ? Bp.map(row).join('') : `<div class="cmt-empty">No plan for this week yet.</div>`}</div>
      <div class="cmt-card"><div class="cmt-sec cmt-fold ${S.foldUn ? 'on' : ''}" data-fold="un">${unKeys.length} definitions without a capture point yet</div>${S.foldUn ? unKeys.map(row).join('') : ''}</div>`;
  }
  function paintScore(root) {
    const m = S.score; const items = m.items; const A = items.filter(i => i.part === 'A'), Bp = items.filter(i => i.part === 'B');
    const pill = (r) => `<span class="cmt-pill ${r}">${r === 'missed' ? 'missed' : r === 'met' ? 'met' : r === 'open' ? 'running' : 'no capture'}</span>`;
    const line = (i) => `<div class="cmt-row"><span></span><span class="k">${esc(i.key)}</span><span class="l">${esc(i.label)}${i.lapsed_by.length ? ` <span class="s">· lapsed by ${esc(i.lapsed_by.join(', '))}</span>` : ''}</span><span class="v">${i.pct != null ? `${nf(i.pct)}% <span class="s">· target ${nf(i.target)}%</span>` : ''}</span><span class="d s">${i.counts.met + i.counts.missed + i.counts.lapsed ? `${nf(i.counts.met)} met · ${nf(i.counts.missed)} missed${i.counts.lapsed ? ` · ${nf(i.counts.lapsed)} lapsed` : ''}` : (i.counts.open ? `${nf(i.counts.open)} running` : '')}</span><span class="r">${pill(i.result)}${internal() && i.credit_pct ? ` <span class="cmt-pill missed">−${i.credit_pct}%</span>` : ''}</span></div>`;
    const money = internal() ? `<div class="cmt-money">
        <div class="cmt-tile">${gi('x', 'rose')}<div><b>${m.credit_pct}% · ${usd(m.credit_usd)}</b><small>${m.status === 'signed' || m.status === 'deemed' ? (m.credit_note ? 'credited · ' + esc(m.credit_note.ref) : 'credit on this closed month') : 'credit this month would be'} · ${m.kpis_missed} KPI${m.kpis_missed === 1 ? '' : 's'} missed, cap ${m.cap_pct}% · base ${usd(m.base.usd)} (${m.base.basis === 'container_lines' ? 'container lines stand in for the set price' : 'set-price lines'})</small></div></div>
        <div class="cmt-tile">${gi('hand', 'ink')}<div><b>${usd(m.charges_usd)}</b><small>Part B charges with evidence · ${m.charges.length} line${m.charges.length === 1 ? '' : 's'}</small></div></div>
        <div class="cmt-tile">${gi('dot', 'faint')}<div><b>Level ${m.level}</b><small>${['measure only — nothing reaches an invoice', 'propose — drafted and held for an admin', 'commit — credit notes and charges go to invoices'][m.level] || ''}</small></div></div>
      </div>` : '';
    const isAdmin = () => /admin/.test(String(window._pnRoleKey || window.pinpointRole || '')) || internal();
    const when = (iso) => iso ? new Date(iso).toLocaleDateString('en-AU', { day: 'numeric', month: 'short', timeZone: 'Australia/Sydney' }) : '';
    const cs = S.defs && S.defs.client_settings || {}; const lvl = Number(m.level || 0);
    const status = m.status === 'signed' ? `<span class="cmt-chip mint">signed off ${when(m.signed_at)}${m.signed_by && internal() ? ' · ' + esc(String(m.signed_by).replace(/^(client|velozity):/, '')) : ''}</span>`
      : m.status === 'deemed' ? `<span class="cmt-chip">deemed accepted ${when(m.signed_at)} · no sign-off within 10 business days</span>`
      : m.status === 'issued' ? `<span class="cmt-chip amber">issued ${when(m.issued_at)} · sign-off due ${when(m.due_at)}</span>`
      : `<span class="cmt-chip">draft · not yet issued</span>`;
    const actions = (m.status === 'issued' && isAdmin() ? `<button class="cmt-btn rose" data-sc-sign ${S.busy ? 'disabled' : ''}>Sign off this scorecard</button>` : '')
      + (m.status === 'draft' && internal() && lvl >= 1 ? `<button class="cmt-btn" data-sc-issue ${S.busy ? 'disabled' : ''}>Issue to ${esc(cs.named_approver || 'the named approver')}</button>` : '');
    const credit = m.credit_note ? `<span class="s">credit note ${esc(m.credit_note.ref)} · ${usd(m.credit_note.usd)}</span>` : '';
    const strip = `<div class="cmt-card" style="display:flex;justify-content:space-between;align-items:center;gap:10px;flex-wrap:wrap"><div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">${status}${credit}</div><div style="display:flex;gap:6px">${actions}</div></div>`;
    const st = S.settle; const settled = internal() && st && (st.charges.length || st.pending.length || st.credit) ? `<div class="cmt-card"><div class="cmt-sec">Settlement · where the money went</div>
        ${st.charges.map(c => `<div class="cmt-row"><span></span><span class="k">${esc(c.evidence || '')}</span><span class="l">${esc(c.text)}</span><span class="v">${usd(c.usd)}</span><span class="d s">${c.status === 'committed' ? `on ${esc(c.ref_number || 'invoice')} · ${esc(c.invoice_status || '')}` : c.status === 'proposed' ? 'proposed — waiting for approval' : esc(c.status)}</span></div>`).join('')}
        ${st.pending.map(c => `<div class="cmt-row"><span></span><span class="k">${esc(c.evidence || '')}</span><span class="l">${esc(c.description)}</span><span class="v">${usd(c.total)}</span><span class="d s">rides on the next VAS draft</span></div>`).join('')}
        ${st.credit ? `<div class="cmt-row"><span></span><span class="k">credit</span><span class="l">${esc(st.credit.text)}</span><span class="v">${usd(st.credit.usd)}</span><span class="d s">${esc(st.credit.ref_number || '')} · ${esc(st.credit.invoice_status || '')}</span></div>` : ''}
      </div>` : '';
    const charges = internal() && m.charges.length ? `<div class="cmt-card"><div class="cmt-sec">Charges this month (evidence attached)</div>${m.charges.map(c => `<div class="cmt-row"><span></span><span class="k">${esc(c.def)}</span><span class="l">${esc(c.text || c.code)}</span><span class="v">${c.usd != null ? usd(c.usd) : nf(c.qty) + ' × ' + esc(c.rate_code || 'rate')}</span><span class="d s">${esc(c.week_start ? 'week of ' + fmtDay(c.week_start) : '')}</span><span class="r">${c.credit_eligible ? '' : 'implementation'}</span></div>`).join('')}</div>` : '';
    return `${strip}${money}<div class="cmt-card"><div class="cmt-sec">Part A · VelOzity's service levels</div>${A.map(line).join('')}</div><div class="cmt-card"><div class="cmt-sec">Part B · ${esc(window.pinpointClient || 'the client')} and vendors</div>${Bp.map(line).join('')}</div>${settled}${charges}`;
  }
  function paint() {
    const root = el('cmt-root'); if (!root) return; root.classList.toggle('narrow', root.clientWidth < 1000);
    const impl = (S.tab === 'clocks' && S.clocks && S.clocks.implementation) || {}; const cs = S.defs && S.defs.client_settings || {};
    const implChip = cs.commencement_date ? (impl.week_no != null ? (impl.implementation ? `<span class="cmt-chip amber">implementation · week ${impl.week_no} of ${S.defs.settings.implementation_weeks || 8}</span>` : impl.in_scope ? `<span class="cmt-chip">contract week ${impl.week_no}</span>` : `<span class="cmt-chip">before commencement</span>`) : '') : `<span class="cmt-chip">commencement date not set</span>`;
    const isoW = (ws) => { const d = new Date(ws + 'T00:00:00Z'); const t = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate())); const dn = t.getUTCDay() || 7; t.setUTCDate(t.getUTCDate() + 4 - dn); return 'W' + String(Math.ceil(((t - Date.UTC(t.getUTCFullYear(), 0, 1)) / 86400000 + 1) / 7)).padStart(2, '0'); };
    const weeks = []; for (let i = -8; i <= 4; i++) weeks.push(addDays(mondayOf(new Date()), 7 * i)); if (S.week && !weeks.includes(S.week)) { weeks.push(S.week); weeks.sort(); }
    const months = []; for (let i = -6; i <= 2; i++) { const d = new Date(); d.setUTCDate(1); d.setUTCMonth(d.getUTCMonth() + i); months.push(d.toISOString().slice(0, 7)); } if (S.month && !months.includes(S.month)) { months.push(S.month); months.sort(); }
    root.innerHTML = `
      <div class="cmt-head"><div><div class="cmt-h1">Commitments</div><div class="cmt-sub">${esc(S.defs && S.defs.label || '')}${S.defs && S.defs.version ? ` · v${S.defs.version}` : ''}</div></div>
        <div style="display:flex;gap:8px;align-items:center;flex-wrap:wrap">${implChip}
          <div class="cmt-tabs"><button class="cmt-tab ${S.tab === 'clocks' ? 'on' : ''}" data-tab="clocks">This week's clocks</button><button class="cmt-tab ${S.tab === 'score' ? 'on' : ''}" data-tab="score">Scorecard</button></div>
          ${S.tab === 'clocks' ? `<div class="cmt-step"><button data-step="-1">‹</button><select data-week>${weeks.map(w => `<option value="${w}" ${w === S.week ? 'selected' : ''}>${isoW(w)} · ${fmtDay(w)}</option>`).join('')}</select><button data-step="1">›</button></div>`
                               : `<div class="cmt-step"><select data-month>${months.map(m => `<option value="${m}" ${m === S.month ? 'selected' : ''}>${new Date(m + '-01T00:00:00Z').toLocaleDateString('en-AU', { month: 'long', year: 'numeric', timeZone: 'UTC' })}</option>`).join('')}</select></div>`}
        </div></div>
      ${S.tab === 'clocks' ? (S.clocks ? paintClocks(root) : '') : (S.score ? paintScore(root) : '')}`;
    root.querySelectorAll('[data-tab]').forEach(b => b.onclick = async () => { S.tab = b.dataset.tab; await reload(); });
    root.querySelectorAll('[data-step]').forEach(b => b.onclick = async () => { S.week = addDays(S.week, 7 * Number(b.dataset.step)); await reload(); });
    const ws = root.querySelector('[data-week]'); if (ws) ws.onchange = async () => { S.week = ws.value; await reload(); };
    const ms = root.querySelector('[data-month]'); if (ms) ms.onchange = async () => { S.month = ms.value; await reload(); };
    root.querySelectorAll('[data-fold]').forEach(f => f.onclick = () => { S.foldUn = !S.foldUn; paint(); });
    const act = async (fn) => { S.busy = 1; try { await fn(); } catch (e) { alert(e.message || String(e)); } S.busy = null; await reload(); };
    root.querySelectorAll('[data-rsup]').forEach(b => b.onclick = () => { S.readyOpen = S.readyOpen === b.dataset.rsup ? null : b.dataset.rsup; paint(); });
    root.querySelectorAll('[data-rsend]').forEach(b => b.onclick = () => act(() => req('/readiness/send', { method: 'POST', body: JSON.stringify({ week: S.week, suppliers: [b.dataset.rsend], kind: b.dataset.kind }) })));
    const rall = root.querySelector('[data-rsend-all]'); if (rall) rall.onclick = () => act(() => req('/readiness/send', { method: 'POST', body: JSON.stringify({ week: S.week }) }));
    root.querySelectorAll('[data-resc]').forEach(b => b.onclick = () => { if (confirm(`Tell ${window.pinpointClient || 'the client'} that ${b.dataset.resc} has not confirmed after two chases?`)) act(() => req('/readiness/escalate', { method: 'POST', body: JSON.stringify({ week: S.week, supplier: b.dataset.resc }) })); });
    root.querySelectorAll('[data-rconf]').forEach(b => b.onclick = () => { const po = b.dataset.rconf; const inp = root.querySelector(`[data-rpo="${CSS.escape(po)}"]`); act(() => req('/readiness/confirm-internal', { method: 'POST', body: JSON.stringify({ week: S.week, po, handover: inp ? inp.value : '' }) })); });
    const io = root.querySelector('[data-iopen]'); if (io) io.onclick = () => { S.incForm = { kind: 'damage', attributed: 'vendor', subject_type: 'consignment', quantity: 1 }; paint(); };
    const ic = root.querySelector('[data-icancel]'); if (ic) ic.onclick = () => { S.incForm = null; paint(); };
    const is = root.querySelector('[data-isave]'); if (is) is.onclick = async () => { const f = {}; root.querySelectorAll('[data-if]').forEach(i => f[i.dataset.if] = i.value); f.week_start = S.week; S.incForm = { ...S.incForm, ...f };
      try { S.busy = 1; paint(); await req('/incidents', { method: 'POST', body: JSON.stringify(f) }); S.incForm = null; S.busy = null; await reload(); } catch (e) { S.busy = null; S.incForm.err = e.message || String(e); paint(); } };
    const sg = root.querySelector('[data-sc-sign]'); if (sg) sg.onclick = () => { if (!confirm('Sign off the ' + S.month + ' scorecard? This closes the month and releases any service credit.')) return; act(() => req(`/commitments/scorecard/${S.month}/sign`, { method: 'POST', body: '{}' })); };
    const si = root.querySelector('[data-sc-issue]'); if (si) si.onclick = () => act(() => req(`/commitments/scorecard/${S.month}/issue`, { method: 'POST', body: '{}' }));
    root.querySelectorAll('[data-pdec]').forEach(b => b.onclick = () => { const n = root.querySelector(`[data-pnote="${b.dataset.pdec}"]`); act(() => req(`/pulse/receipts/${b.dataset.pdec}/decide`, { method: 'POST', body: JSON.stringify({ status: b.dataset.st, note: n ? n.value : '' }) })); });
    const co = root.querySelector('[data-copen]'); if (co) co.onclick = () => { S.caseForm = { kind: 'support', priority: 'P3' }; paint(); };
    const cc = root.querySelector('[data-ccancel]'); if (cc) cc.onclick = () => { S.caseForm = null; paint(); };
    const ck = root.querySelector('[data-cf="kind"]'); if (ck) ck.onchange = () => { S.caseForm = { ...S.caseForm, kind: ck.value }; paint(); };
    const csv = root.querySelector('[data-csave]'); if (csv) csv.onclick = async () => { const f = { meta: {} }; root.querySelectorAll('[data-cf]').forEach(i => f[i.dataset.cf] = i.value); root.querySelectorAll('[data-cfm]').forEach(i => f.meta[i.dataset.cfm] = i.value); if (f.subject_id) f.subject_type = /^[A-Z0-9]{4}\d{3,}$/.test(f.subject_id) ? 'po' : 'consignment'; f.week_start = S.week;
      try { S.busy = 1; paint(); await req('/cases', { method: 'POST', body: JSON.stringify(f) }); S.caseForm = null; S.busy = null; await reload(); } catch (e) { S.busy = null; S.caseForm.err = e.message || String(e); paint(); } };
    root.querySelectorAll('[data-crespond]').forEach(b => b.onclick = () => { S.respondTo = b.dataset.crespond; S.respondKind = 'respond'; paint(); });
    root.querySelectorAll('[data-cresolve]').forEach(b => b.onclick = () => { S.respondTo = b.dataset.cresolve; S.respondKind = 'resolve'; paint(); });
    root.querySelectorAll('[data-ccancelr]').forEach(b => b.onclick = () => { S.respondTo = null; paint(); });
    root.querySelectorAll('[data-csend]').forEach(b => b.onclick = () => { const id = b.dataset.csend; const t = (root.querySelector(`[data-ctext="${id}"]`) || {}).value || ''; const path = S.respondKind === 'resolve' ? 'resolve' : 'respond'; S.respondTo = null; act(() => req(`/cases/${id}/${path}`, { method: 'POST', body: JSON.stringify({ text: t }) })); });
    root.querySelectorAll('[data-creopen]').forEach(b => b.onclick = () => act(() => req(`/cases/${b.dataset.creopen}/reopen`, { method: 'POST', body: JSON.stringify({ text: 'reopened by the requester' }) })));
    root.querySelectorAll('[data-ivoid]').forEach(b => b.onclick = () => { if (confirm('Void this incident? It stays on record as voided.')) act(() => req(`/incidents/${b.dataset.ivoid}/void`, { method: 'POST', body: '{}' })); });
  }
  async function reload() { const root = el('cmt-root'); try { await load(); paint(); } catch (e) { root.innerHTML = `<div class="cmt-empty">${esc(e.status === 404 ? 'Commitments are not on for ' + (window.pinpointClient || 'this client') + '.' : e.message)}</div>`; } }
  async function show() { styles(); const sec = page(); sec.classList.remove('hidden'); sec.style.display = 'block'; const root = el('cmt-root'); if (!S.clocks && !S.score) root.innerHTML = `<div class="cmt-empty">Loading commitments…</div>`; await reload(); }
  window.showCommitmentsPage = show;

  // nav: show the item when the client has a definition set (VelOzity at any level, the client from level 1)
  let _status = null;
  async function status() { try { const d = await req('/commitments/defs'); _status = { shown: !!d.version && (internal() || d.level >= 1), level: d.level }; } catch (e) { _status = { shown: false }; } const n = el('nav-commitments'); if (n) n.style.display = _status.shown ? '' : 'none'; }
  window._commitments = { show, status: () => _status, refresh: reload, goto: async (week, tab, month) => { if (week) S.week = week; if (tab) S.tab = tab; if (month) S.month = month; await reload(); } };
  function boot() {
    styles(); let last = null;
    setInterval(() => { const k = (window.pinpointClient || '') + '|' + (window.Clerk?.session ? 1 : 0); if (k !== last) { last = k; S.clocks = null; S.score = null; S.defs = null; status(); const sec = el('page-commitments'); if (sec && sec.style.display === 'block') reload(); } }, 1500);
    setInterval(status, 5 * 60 * 1000);
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', boot); else boot();
})();
