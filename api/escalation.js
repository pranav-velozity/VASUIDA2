'use strict';
// escalation.js — the escalation layer. A ladder per case kind (and priority) says who hears, when, and how: step 0 is
// the first alert, later steps climb the roster. Ladders are data per client (defaults below); the roster and the
// named approver come from the client's commitment settings. Every send is a pcase_escalation row, a case.escalated
// event and a receipt in the category the agency registry gates — at "propose" the send waits for a person.
module.exports = function escalation(deps) {
  const { db, spine, cases, agency, commitments, BI, pulseFrom, recordOutbound, sendViaResend, parseEmailList, log } = deps; const goPushOf = () => (deps.goPushRef && deps.goPushRef.current) || deps.goPush || null; const L = log || console;
  const str = (v) => String(v == null ? '' : v).trim(); const now = () => new Date().toISOString();
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  db.exec(`CREATE TABLE IF NOT EXISTS escalation_ladder (client_id TEXT NOT NULL, kind TEXT NOT NULL, priority TEXT NOT NULL DEFAULT '*', step INTEGER NOT NULL, after_minutes INTEGER NOT NULL, to_role TEXT NOT NULL, channel TEXT NOT NULL DEFAULT 'mail', PRIMARY KEY (client_id, kind, priority, step));`);
  // to_role: internal (client_mail.internal_to) · owner (the case owner, else internal) · client (client_to) · approver (named approver) · roster (every roster line) · partner (partner_to)
  const DEFAULTS = [
    ['exception', '*', 0, 0, 'client', 'both'], ['exception', '*', 1, 0, 'internal', 'push'], ['exception', '*', 2, 60, 'approver', 'mail'],
    ['support', 'P1', 0, 0, 'owner', 'push'], ['support', 'P1', 1, 120, 'internal', 'mail'], ['support', 'P1', 2, 240, 'roster', 'mail'],
    ['support', 'P2', 0, 0, 'owner', 'push'], ['support', 'P2', 1, 240, 'internal', 'mail'],
    ['support', 'P3', 0, 0, 'owner', 'push'], ['support', 'P4', 0, 0, 'owner', 'push'],
    ['vendor', '*', 0, 0, 'internal', 'push'], ['vendor', '*', 1, 1440, 'client', 'mail'],
    ['document', '*', 0, 0, 'partner', 'mail'], ['document', '*', 1, 1440, 'internal', 'push'],
    ['root_cause', '*', 0, 0, 'internal', 'push'], ['root_cause', '*', 1, 4320, 'approver', 'mail'],
  ];
  function ladder(client, kind, priority) {
    let rows = db.prepare('SELECT * FROM escalation_ladder WHERE client_id = ? AND kind = ? AND priority IN (?, ?) ORDER BY CASE priority WHEN ? THEN 0 ELSE 1 END, step').all(client, kind, priority, '*', priority);
    if (!rows.length) rows = DEFAULTS.filter(d => d[0] === kind && (d[1] === priority || d[1] === '*')).map(d => ({ client_id: client, kind: d[0], priority: d[1], step: d[2], after_minutes: d[3], to_role: d[4], channel: d[5] }));
    const seen = new Set(); return rows.filter(r => { if (seen.has(r.step)) return false; seen.add(r.step); return true; });
  }
  const mailCfg = (client) => { try { return BI.mailCfg(client) || {}; } catch (_) { return {}; } };
  function roster(client) { const cs = commitments ? commitments.clientSettings(client) : {}; const lines = String(cs.roster || '').split(/\n|;/).map(s => s.trim()).filter(Boolean); return { approver: cs.named_approver || null, approver_email: cs.approver_email || (lines.map(l => (l.match(/[\w.+-]+@[\w.-]+\.\w+/) || [])[0]).filter(Boolean)[0] || null), lines, emails: lines.map(l => (l.match(/[\w.+-]+@[\w.-]+\.\w+/) || [])[0]).filter(Boolean) }; }
  function recipients(client, role, c) {
    const cfg = mailCfg(client); const R = roster(client);
    switch (role) {
      case 'internal': return parseEmailList(cfg.internal_to || ''); case 'client': return parseEmailList(cfg.client_to || ''); case 'partner': return parseEmailList(cfg.partner_to || '');
      case 'approver': return R.approver_email ? [R.approver_email] : parseEmailList(cfg.client_to || ''); case 'roster': return R.emails.length ? R.emails : parseEmailList(cfg.client_to || '');
      case 'owner': { const o = c && c.owner; const m = o && /@/.test(o) ? [o] : []; return m.length ? m : parseEmailList(cfg.internal_to || ''); } default: return [];
    }
  }
  const FROM = () => (typeof pulseFrom === 'function' ? pulseFrom() : null) || process.env.PULSE_EMAIL_FROM || 'pulseAI@velozity.au';
  // the alert body: detection time and event time, the facts, impact, cause, next action. No provider is ever named.
  function render(client, c, step) {
    const m = c.meta || {}; const det = c.opened_at; const ev = m.event_at || det; const fmt = (iso) => new Date(iso).toLocaleString('en-AU', { day: 'numeric', month: 'short', hour: '2-digit', minute: '2-digit', timeZone: 'Australia/Sydney' }) + ' SYD';
    const rows = [['Detected', fmt(det)], ['Happened', fmt(ev)], ['Movement / subject', [c.subject_type, c.subject_id].filter(Boolean).join(' ')], ['Impact', m.impact || null], ['Cause', m.cause || null], ['Next action', m.next_action || null], ['Priority', c.priority]].filter(r => r[1]);
    const subject = `[${client}] ${c.kind === 'exception' ? 'Critical exception' : (cases.KINDS[c.kind] || c.kind)} · ${c.ref} · ${c.title}`;
    const html = `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,sans-serif;color:#1C1C1E;font-size:14px;line-height:1.5"><p style="font-size:16px;font-weight:700;margin:0 0 6px">${esc(c.title)}</p>${c.body ? `<p>${esc(c.body)}</p>` : ''}<table style="border-collapse:collapse;font-size:13px">${rows.map(r => `<tr><td style="padding:3px 12px 3px 0;color:#6E6E73">${esc(r[0])}</td><td style="padding:3px 0">${esc(r[1])}</td></tr>`).join('')}</table>${step > 0 ? `<p style="font-size:12px;color:#6E6E73">Escalation step ${step}: no response within the agreed window.</p>` : ''}<p style="font-size:12px;color:#6E6E73">Case ${esc(c.ref)} · VelOzity Pinpoint</p></div>`;
    return { subject, html, text: `${subject}\n\n${rows.map(r => r[0] + ': ' + r[1]).join('\n')}` };
  }
  async function send(client, c, L_, step) {
    const to = recipients(client, L_.to_role, c); const done = { to, channel: L_.channel, mailed: false, pushed: false };
    if ((L_.channel === 'mail' || L_.channel === 'both') && to.length) { const r = render(client, c, step); await sendViaResend({ from: FROM(), to, cc: step === 0 && L_.to_role === 'client' ? recipients(client, 'internal', c) : [], subject: r.subject, html: r.html, text: r.text }); try { if (recordOutbound) recordOutbound({ client, to, subject: r.subject, kind: 'escalation_' + c.kind }); } catch (_) {} done.mailed = true; }
    if ((L_.channel === 'push' || L_.channel === 'both') && goPushOf() && goPushOf().notifyAdmins) { try { await goPushOf().notifyAdmins(client, { title: `${c.priority} · ${c.title}`, body: `${cases.KINDS[c.kind] || c.kind} · ${c.ref}`, url: '/go/' }); done.pushed = true; } catch (_) {} }
    return done;
  }
  const CATEGORY = { exception: 'transit.exception_alert', support: 'triage.case', vendor: 'vendor.escalate', document: 'documents.ask', root_cause: 'scorecard.root_cause' };
  // run the ladders for every open case; returns what was sent, proposed or skipped
  async function tick(asOf) {
    const t = asOf ? new Date(asOf) : new Date(); const out = { sent: [], proposed: [], skipped: [] };
    const rows = db.prepare(`SELECT * FROM pcase WHERE status IN ('open','responded') ORDER BY opened_at`).all();
    for (const raw of rows) {
      const c = cases.load(raw.client_id, raw.id); if (!c) continue; const steps = ladder(c.client_id, c.kind, c.priority); if (!steps.length) continue;
      const done = new Set(db.prepare('SELECT step FROM pcase_escalation WHERE case_id = ?').all(c.id).map(r => r.step));
      const stopAfterResponse = c.kind === 'support' && c.first_response_at;   // once someone responded, support stops climbing
      for (const L_ of steps) {
        if (done.has(L_.step)) continue; if (stopAfterResponse && L_.step > 0) break;
        const due = new Date(new Date(c.opened_at).getTime() + L_.after_minutes * 60000); if (t < due) break;
        const cat = CATEGORY[c.kind] || 'triage.case'; const level = agency ? agency.levelOf(c.client_id, cat) : 'decide';
        const pending = db.prepare(`SELECT id FROM pulse_receipt WHERE client_id = ? AND category = ? AND subject_type = 'case' AND subject_id = ? AND status = 'proposed' AND json_extract(used, '$.step') = ?`).get(c.client_id, cat, c.id, L_.step);
        if (level === 'propose') { if (!pending) { const r = agency.receipt(c.client_id, { category: cat, agent: 'Escalation', subject_type: 'case', subject_id: c.id, action: `Send ${c.kind} ${c.ref} step ${L_.step} to ${L_.to_role} by ${L_.channel}: ${c.title}`, reasoning: `${cases.KINDS[c.kind] || c.kind} ${c.priority}, ladder step ${L_.step} due ${due.toISOString()}`, used: { step: L_.step, to_role: L_.to_role, channel: L_.channel, exec: { kind: 'escalate', case_id: c.id, step: L_.step } } }); out.proposed.push({ case: c.ref, step: L_.step, receipt: r.id }); } break; }
        try { const d = await send(c.client_id, c, L_, L_.step); cases.escalated(c.client_id, c.id, L_.step, d.to, L_.channel, null); if (agency) agency.receipt(c.client_id, { category: cat, agent: 'Escalation', subject_type: 'case', subject_id: c.id, action: `Sent ${c.kind} ${c.ref} step ${L_.step} to ${L_.to_role} by ${L_.channel}`, reasoning: `ladder step ${L_.step}, ${level}`, used: { step: L_.step, to: d.to } }); out.sent.push({ case: c.ref, step: L_.step, to: d.to.length, channel: L_.channel }); }
        catch (e) { out.skipped.push({ case: c.ref, step: L_.step, error: e.message }); L.warn('[escalation] ' + c.ref + ' step ' + L_.step + ': ' + e.message); break; }
      }
    }
    return out;
  }
  // a proposed step approved by a person
  async function execute(client, ex) { const c = cases.load(client, ex.case_id); if (!c) return { error: 'not_found' }; const L_ = ladder(client, c.kind, c.priority).find(s => s.step === ex.step); if (!L_) return { error: 'step' }; const d = await send(client, c, L_, L_.step); cases.escalated(client, c.id, L_.step, d.to, L_.channel, 'approved'); return { ok: true, to: d.to.length }; }
  return { tick, execute, ladder, roster, recipients, render, DEFAULTS, CATEGORY };
};
