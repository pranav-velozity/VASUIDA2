'use strict';
// settle.js — Drop 4: where the commitment engine touches money, behind the client's Commitments rule
//   0 measure  — nothing here runs
//   1 propose  — charges, the scorecard issue and the credit note are drafted as Pulse proposals; a tap commits them
//   2 commit   — they go through on their own; the receipt is still written, marked as decided by the commit toggle
// Charges (Part B): every closed obs with a charge rides on the first VAS draft created after it closed — never an
//   amendment — under its own band on the invoice, each line carrying its evidence (week · definition · case ref).
// Scorecard: rolled every night → issued on the 1st business day (SYD) of the next month to the named approver →
//   signed on Pinpoint (client admin) or deemed accepted 10 bd later (B55) → KPI credit as a CREDIT NOTE
//   (VOZ_<code>_CN_…) referenced in the notes of the next VAS invoice.
// Root cause: every Part A miss opens a root-cause case (internal, P3, 5 bd) with the evidence listed.
module.exports = function settle(deps) {
  const { db, spine, CAL, agency, cases, commitments, internal, BI, sendViaResend, parseEmailList, pulseFrom, RULE, authenticateRequest, requireRole, requireInternalOrg, tenancyResolve, curClient, writeOpLimiter, log } = deps;
  const L = log || console; const str = (v) => String(v == null ? '' : v).trim(); const now = () => new Date().toISOString(); const num = (v) => { const n = Number(v); return Number.isFinite(n) ? n : null; };
  const actOf = () => (deps.agentsRef && deps.agentsRef.current && deps.agentsRef.current.act) || null;
  const level = (client) => { try { return Number(RULE(client).commitments) || 0; } catch (_) { return 0; } };
  const esc = (s) => String(s == null ? '' : s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
  const money = (v) => 'USD ' + Number(v || 0).toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
  const monthName = (p) => new Date(p + '-01T00:00:00Z').toLocaleDateString('en-AU', { month: 'long', year: 'numeric', timeZone: 'UTC' });
  const isoWeek = (ws) => { const d = new Date(ws + 'T00:00:00Z'); const t = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate())); const dn = t.getUTCDay() || 7; t.setUTCDate(t.getUTCDate() + 4 - dn); const y0 = new Date(Date.UTC(t.getUTCFullYear(), 0, 1)); return 'W' + String(Math.ceil((((t - y0) / 86400000) + 1) / 7)).padStart(2, '0') + ' ' + t.getUTCFullYear(); };
  const FROM = () => (typeof pulseFrom === 'function' ? pulseFrom() : null) || process.env.PULSE_EMAIL_FROM || 'pulseAI@velozity.au';
  const mailCfg = (client) => { try { return BI.mailCfg(client) || {}; } catch (_) { return {}; } };
  const appBase = () => { try { return (BI.appBase && BI.appBase()) || process.env.APP_BASE_URL || 'https://pinpoint.velozity.com.au'; } catch (_) { return 'https://pinpoint.velozity.com.au'; } };
  db.exec(`
    CREATE TABLE IF NOT EXISTS commitment_settlement (
      id INTEGER PRIMARY KEY AUTOINCREMENT, client_id TEXT NOT NULL, kind TEXT NOT NULL, obs_id INTEGER, period TEXT, week_start TEXT,
      usd REAL, qty REAL, text TEXT, evidence TEXT, status TEXT NOT NULL, invoice_id TEXT, line_id TEXT, receipt_id INTEGER, created_at TEXT NOT NULL, committed_at TEXT);
    CREATE UNIQUE INDEX IF NOT EXISTS ux_cmt_settle_obs ON commitment_settlement (client_id, kind, obs_id);
    CREATE UNIQUE INDEX IF NOT EXISTS ux_cmt_settle_period ON commitment_settlement (client_id, kind, period) WHERE obs_id IS NULL;
  `);
  try { db.exec("ALTER TABLE commitment_month ADD COLUMN due_at TEXT"); } catch (_) {}
  try { db.exec("ALTER TABLE commitment_month ADD COLUMN signed_by TEXT"); } catch (_) {}
  // a receipt written at the level the commit toggle implies, not the category's own (money categories are locked to propose)
  function doneReceipt(client, o) {
    const info = db.prepare(`INSERT INTO pulse_receipt (client_id, category, agent, level, subject_type, subject_id, action, reasoning, used, status, created_at) VALUES (?,?,?,?,?,?,?,?,?,'done',?)`)
      .run(client, o.category, 'Scorecard', 'decide', o.subject_type || null, o.subject_id != null ? String(o.subject_id) : null, str(o.action).slice(0, 600), (o.reasoning ? str(o.reasoning) + ' · ' : '') + 'Commitments rule at 2 (commit)', null, now());
    return info.lastInsertRowid;
  }
  // one gate for the three money actions: level 0 nothing; 1 proposal (exec replayed on approval); 2 done now
  async function gate(client, o) {
    const lvl = level(client); if (lvl < 1) return { level: 0, done: false };
    if (lvl >= 2) { await o.run(); const rid = doneReceipt(client, o); return { level: 2, done: true, receipt: rid }; }
    const act = actOf(); if (!act) return { error: 'no_agents' };
    const r = await act(client, { ...o, agent: 'Scorecard' }); return { level: 1, done: r.done, receipt: r.receipt };
  }

  // ═══ charges ═══
  const defOf = (client, key) => { try { return (commitments.defsFor(client).defs || []).find(d => d.key === key) || {}; } catch (_) { return {}; } };
  function chargeLines(client, obsRows) {
    return obsRows.map(r => { let ch = {}; try { ch = JSON.parse(r.charge || '{}') || {}; } catch (_) {} const def = defOf(client, r.def_key); const usd = num(ch.usd); if (!usd || usd <= 0) return null;
      const qty = num(ch.qty) || 1; const rate = Math.round(usd / qty * 100) / 100; const caseRef = (() => { if (r.subject_type !== 'case') return null; const c = db.prepare('SELECT ref FROM pcase WHERE id = ?').get(r.subject_id); return c && c.ref || null; })();
      const evidence = [isoWeek(r.week_start), `${def.n ? 'B' + def.n : r.def_key}`, caseRef, r.subject_type === 'consignment' ? r.subject_id : (r.subject_type === 'po' ? 'PO ' + r.subject_id : null)].filter(Boolean).join(' · ');
      return { obs_id: r.id, week_start: r.week_start, description: `${def.label_client || def.label || r.def_key} — ${ch.text || ''}`.replace(/ — $/, '').replace(/≥\s*/g, '>= ').replace(/≤\s*/g, '<= '), unit_label: ch.per || (def.charge && def.charge.per) || 'occurrence', rate, quantity: qty, total: Math.round(usd * 100) / 100, gst_free: 0, is_misc: 0, pass_through: 0, source: 'commitment', evidence };
    }).filter(Boolean);
  }
  function pendingCharges(client) {
    const rows = db.prepare(`SELECT o.* FROM commitment_obs o WHERE o.client_id = ? AND o.status = 'missed' AND o.charge IS NOT NULL AND o.credit_eligible = 1
      AND NOT EXISTS (SELECT 1 FROM commitment_settlement s WHERE s.client_id = o.client_id AND s.kind = 'charge' AND s.obs_id = o.id AND s.status IN ('proposed','committed')) ORDER BY o.week_start, o.def_key`).all(client);
    return chargeLines(client, rows);
  }
  // put the lines on a VAS draft (direct, so the desk's totals rule is mirrored exactly: subtotal → GST 10% → + customs)
  function attach(client, invoiceId, obsIds) {
    const inv = db.prepare(`SELECT * FROM fin_invoices WHERE id = ? AND client_id = ?`).get(invoiceId, client); if (!inv) return { error: 'invoice_not_found' };
    if (inv.status !== 'draft') return { error: 'invoice_not_draft' };
    const rows = db.prepare(`SELECT * FROM commitment_obs WHERE client_id = ? AND id IN (${obsIds.map(() => '?').join(',')})`).all(client, ...obsIds);
    const lines = chargeLines(client, rows).filter(l => !db.prepare(`SELECT 1 FROM commitment_settlement WHERE client_id = ? AND kind = 'charge' AND obs_id = ? AND status = 'committed'`).get(client, l.obs_id));
    if (!lines.length) return { ok: true, attached: 0 };
    const crypto = require('crypto'); let order = (db.prepare('SELECT COALESCE(MAX(sort_order), -1) m FROM fin_invoice_lines WHERE invoice_id = ?').get(invoiceId).m) + 1; const t = now();
    const tx = db.transaction(() => {
      for (const l of lines) { const lid = crypto.randomUUID();
        db.prepare(`INSERT INTO fin_invoice_lines (id, invoice_id, sort_order, description, unit_label, rate, quantity, total, gst_free, is_misc, pass_through, source, evidence) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)`).run(lid, invoiceId, order++, l.description, l.unit_label, l.rate, l.quantity, l.total, 0, 0, 0, 'commitment', l.evidence);
        db.prepare(`INSERT INTO commitment_settlement (client_id, kind, obs_id, period, week_start, usd, qty, text, evidence, status, invoice_id, line_id, created_at, committed_at) VALUES (?,?,?,?,?,?,?,?,?,'committed',?,?,?,?)
          ON CONFLICT(client_id, kind, obs_id) DO UPDATE SET status = 'committed', invoice_id = excluded.invoice_id, line_id = excluded.line_id, committed_at = excluded.committed_at`).run(client, 'charge', l.obs_id, l.week_start.slice(0, 7), l.week_start, l.total, l.quantity, l.description, l.evidence, invoiceId, lid, t, t); }
      const all = db.prepare('SELECT * FROM fin_invoice_lines WHERE invoice_id = ?').all(invoiceId);
      const subtotal = Math.round(all.filter(l => !l.gst_free).reduce((s, l) => s + (num(l.total) || 0), 0) * 100) / 100; const gst = Math.round(subtotal * 0.10 * 100) / 100; const total = Math.round((subtotal + gst + (num(inv.customs) || 0)) * 100) / 100;
      db.prepare(`UPDATE fin_invoices SET subtotal = ?, gst = ?, total = ?, updated_at = datetime('now') WHERE id = ?`).run(subtotal, gst, total, invoiceId);
    }); tx();
    for (const l of lines) spine.emit('charge.committed', { type: 'invoice', id: invoiceId, week: inv.week_start }, { client, source: 'pulse', actor: 'pinpoint', payload: { obs_id: l.obs_id, usd: l.total, text: l.description, evidence: l.evidence } });
    return { ok: true, attached: lines.length, usd: Math.round(lines.reduce((a, l) => a + l.total, 0) * 100) / 100 };
  }
  // called when a VAS draft is created (desk or sweep): everything closed and unsettled rides on it
  async function onVasDraft(client, invoiceId, weekStart) {
    if (level(client) < 1) return { level: 0 }; const lines = pendingCharges(client); if (!lines.length) return { none: true };
    const usd = Math.round(lines.reduce((a, l) => a + l.total, 0) * 100) / 100; const obsIds = lines.map(l => l.obs_id);
    const r = await gate(client, { category: 'money.charge', subject_type: 'invoice', subject_id: invoiceId, action: `Put ${lines.length} service-schedule charge${lines.length === 1 ? '' : 's'} (${money(usd)}) on the VAS invoice for ${isoWeek(weekStart)}`,
      reasoning: lines.map(l => `${l.evidence}: ${l.description} ${money(l.total)}`).join(' · ').slice(0, 1800), exec: { kind: 'settle_charges', invoice_id: invoiceId, obs_ids: obsIds }, run: async () => attach(client, invoiceId, obsIds) });
    if (r.level === 1 && r.receipt) for (const l of lines) db.prepare(`INSERT INTO commitment_settlement (client_id, kind, obs_id, period, week_start, usd, qty, text, evidence, status, invoice_id, receipt_id, created_at) VALUES (?,?,?,?,?,?,?,?,?,'proposed',?,?,?) ON CONFLICT(client_id, kind, obs_id) DO UPDATE SET status = 'proposed', invoice_id = excluded.invoice_id, receipt_id = excluded.receipt_id`).run(client, 'charge', l.obs_id, l.week_start.slice(0, 7), l.week_start, l.total, l.quantity, l.description, l.evidence, invoiceId, r.receipt, now());
    return { ...r, lines: lines.length, usd };
  }
  // a rejected proposal frees the obs for the next draft
  function release(client, receiptId) { db.prepare(`UPDATE commitment_settlement SET status = 'released' WHERE client_id = ? AND receipt_id = ? AND status = 'proposed'`).run(client, receiptId); }

  // ═══ scorecard lifecycle ═══
  const monthRow = (client, period) => db.prepare('SELECT * FROM commitment_month WHERE client_id = ? AND period = ?').get(client, period);
  const lastPlanWeek = (client, period) => { const r = db.prepare(`SELECT MAX(week_start) w FROM commitment_obs WHERE client_id = ? AND period = ?`).get(client, period); return r && r.w || (period + '-01'); };
  function scorecardMail(client, period, m, due) {
    const cs = commitments.clientSettings(client); const to = parseEmailList(cs.approver_email || ''); const cc = parseEmailList(mailCfg(client).client_to || ''); const ccIn = parseEmailList(mailCfg(client).internal_to || '');
    const missedA = (m.items || []).filter(i => i.part === 'A' && i.result === 'missed'); const missedB = (m.items || []).filter(i => i.part === 'B' && i.result === 'missed');
    const rows = (list) => list.length ? `<ul style="margin:6px 0 0 18px;padding:0">${list.map(i => `<li>${esc((i.part === 'A' ? 'A' : 'B') + i.n)} · ${esc(i.label)} — ${i.pct != null ? i.pct + '% against ' + i.target + '%' : 'missed'}</li>`).join('')}</ul>` : '<div style="color:#6b6b70">none</div>';
    const html = `<div style="font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,sans-serif;font-size:14px;color:#1d1d1f;max-width:620px">
      <p style="margin:0 0 10px"><b>${esc(monthName(period))} service scorecard</b> — issued for sign-off by ${esc(cs.named_approver || 'the named approver')}.</p>
      <p style="margin:0 0 10px">VelOzity service levels (Part A): <b>${(m.items || []).filter(i => i.part === 'A' && i.result === 'met').length} met · ${missedA.length} missed</b>${m.credit_pct ? ` — service credit ${m.credit_pct}% of the month's set-price base` : ''}.<br>ICONIC and vendor obligations (Part B): <b>${(m.items || []).filter(i => i.part === 'B' && i.result === 'met').length} met · ${missedB.length} missed</b>.</p>
      <p style="margin:0 0 4px"><b>Part A missed</b></p>${rows(missedA)}<p style="margin:10px 0 4px"><b>Part B missed</b></p>${rows(missedB)}
      <p style="margin:14px 0 0">Please review and sign off on Pinpoint by <b>${CAL.local(due, 'syd').day}</b> (10 business days). If we hear nothing by then the scorecard is taken as accepted, as the schedule provides.</p>
      <p style="margin:8px 0 0"><a href="${appBase()}/#commitments" style="color:#990033">Open the scorecard on Pinpoint</a></p>
      <p style="margin:12px 0 0;color:#6b6b70;font-size:12px">Pulse · VelOzity</p></div>`;
    return { to: to.length ? to : cc, cc: to.length ? cc.concat(ccIn) : ccIn, subject: `${monthName(period)} scorecard — for sign-off`, html };
  }
  async function issueNow(client, period, at) {
    const t = at ? new Date(at) : new Date(); const m = commitments.rollMonth(client, period); if (!m) return { error: 'no_definitions' }; const due = CAL.instant(CAL.addWorkdays(CAL.local(t.toISOString(), 'syd').day, 10, 'syd'), '17:00', 'syd'); const mail = scorecardMail(client, period, m, due);
    if (mail.to.length) { await sendViaResend({ from: FROM(), to: mail.to, cc: mail.cc, subject: mail.subject, html: mail.html, text: mail.subject }); try { if (deps.recordOutbound) deps.recordOutbound({ client, to: mail.to, subject: mail.subject, tag: 'scorecard_' + period }); } catch (_) {} }
    db.prepare(`UPDATE commitment_month SET status = 'issued', issued_at = ?, due_at = ? WHERE client_id = ? AND period = ?`).run(t.toISOString(), due, client, period);
    spine.emit('scorecard.issued', { type: 'month', id: period, week: lastPlanWeek(client, period) }, { client, source: 'pulse', actor: 'pinpoint', payload: { credit_pct: m.credit_pct, kpis_missed: m.kpis_missed, due_at: due, to: mail.to }, dedupe: `scorecard.issued:${period}` });
    return { ok: true, issued: true, due_at: due, to: mail.to };
  }
  async function issue(client, period, at) {
    const row = monthRow(client, period) || (commitments.rollMonth(client, period) && monthRow(client, period)); if (!row) return { error: 'no_month' }; if (row.status !== 'draft') return { ok: true, already: row.status };
    const m = JSON.parse(row.data);
    return gate(client, { category: 'scorecard.issue', subject_type: 'month', subject_id: period, action: `Issue the ${monthName(period)} scorecard to ${client} for sign-off`, reasoning: `${m.kpis_missed || 0} Part A KPI(s) missed → credit ${m.credit_pct || 0}% (${money(m.credit_usd || 0)}); Part B charges ${money(m.charges_usd || 0)}`, exec: { kind: 'scorecard_issue', period }, run: () => issueNow(client, period, at) });
  }
  async function sign(client, period, who, how, at) {
    const row = monthRow(client, period); if (!row) return { error: 'no_month' }; if (row.status === 'signed' || row.status === 'deemed') return { ok: true, already: row.status }; if (row.status !== 'issued') return { error: 'not_issued' };
    db.prepare(`UPDATE commitment_month SET status = ?, signed_at = ?, signed_by = ? WHERE client_id = ? AND period = ?`).run(how === 'deemed' ? 'deemed' : 'signed', at ? new Date(at).toISOString() : now(), who || null, client, period);
    spine.emit(how === 'deemed' ? 'scorecard.deemed' : 'scorecard.signed', { type: 'month', id: period, week: lastPlanWeek(client, period) }, { client, source: how === 'deemed' ? 'pulse' : 'client', actor: who || 'pinpoint', dedupe: `scorecard.closed:${period}` });
    const c = await credit(client, period, at); return { ok: true, status: how === 'deemed' ? 'deemed' : 'signed', credit: c };
  }
  // ═══ credit note ═══
  async function createCreditNote(client, period, at) {
    const row = monthRow(client, period); const m = JSON.parse(row.data); const usd = Math.round((num(m.credit_usd) || 0) * 100) / 100; if (usd <= 0) return { ok: true, none: true };
    const exists = db.prepare(`SELECT invoice_id FROM commitment_settlement WHERE client_id = ? AND kind = 'credit' AND period = ? AND status = 'committed'`).get(client, period); if (exists) return { ok: true, already: exists.invoice_id };
    const H = { 'content-type': 'application/json', 'x-pinpoint-client': client }; const today = CAL.local(at ? new Date(at).toISOString() : now(), 'syd').day; const missed = (m.items || []).filter(i => i.part === 'A' && i.result === 'missed');
    const body = { type: 'CREDIT', week_start: lastPlanWeek(client, period), invoice_date: today, due_date: today, status: 'draft', customs: 0, misc_total: 0,
      notes: `Service credit under the service schedule for the ${monthName(period)} scorecard: ${missed.length} of the Part A service levels missed (${missed.map(i => 'A' + i.n).join(', ')}) = ${m.credit_pct}% of the month's set-price base of ${money(m.base && m.base.usd)}${m.cap_pct && m.credit_pct >= m.cap_pct ? ' (capped)' : ''}. To be applied against the next invoice.`,
      lines: [{ description: `Service credit — ${monthName(period)} scorecard (${m.credit_pct}% of set-price base)`, unit_label: 'credit', rate: -usd, quantity: 1, total: -usd, gst_free: 0, is_misc: 0, source: 'commitment', evidence: `${monthName(period)} · ${missed.map(i => 'A' + i.n).join(' ')}` }] };
    const r = await internal.json('/finance/invoices', { method: 'POST', headers: H, body: JSON.stringify(body) }); if (!r || r.error) return { error: r && r.error || 'create_failed' };
    db.prepare(`INSERT INTO commitment_settlement (client_id, kind, obs_id, period, week_start, usd, qty, text, evidence, status, invoice_id, created_at, committed_at) VALUES (?,?,NULL,?,?,?,1,?,?,'committed',?,?,?)`).run(client, 'credit', period, body.week_start, -usd, body.lines[0].description, body.lines[0].evidence, r.id, now(), now());
    m.credit_note = { id: r.id, ref: r.ref_number, usd }; db.prepare(`UPDATE commitment_month SET data = ? WHERE client_id = ? AND period = ?`).run(JSON.stringify(m), client, period);
    spine.emit('credit_note.drafted', { type: 'month', id: period, week: body.week_start }, { client, source: 'pulse', actor: 'pinpoint', payload: { ref: r.ref_number, usd }, dedupe: `credit_note:${period}` });
    return { ok: true, id: r.id, ref: r.ref_number, usd };
  }
  async function credit(client, period, at) {
    const row = monthRow(client, period); if (!row) return { error: 'no_month' }; const m = JSON.parse(row.data); const usd = num(m.credit_usd) || 0; if (usd <= 0) return { none: true };
    return gate(client, { category: 'money.credit_note', subject_type: 'month', subject_id: period, action: `Issue a credit note of ${money(usd)} for the ${monthName(period)} scorecard`, reasoning: `${m.kpis_missed} Part A KPI(s) missed × ${(m.credit_pct || 0) / Math.max(1, m.kpis_missed || 1)}% → ${m.credit_pct}% of ${money(m.base && m.base.usd)} (cap ${m.cap_pct}%)`, exec: { kind: 'credit_note', period }, run: () => createCreditNote(client, period, at) });
  }
  // the next VAS draft names the credit note that is still open
  function creditNoteNote(client) { const r = db.prepare(`SELECT s.period, i.ref_number, s.usd FROM commitment_settlement s JOIN fin_invoices i ON i.id = s.invoice_id WHERE s.client_id = ? AND s.kind = 'credit' AND s.status = 'committed' AND i.status IN ('draft','sent') ORDER BY s.period DESC LIMIT 1`).get(client); return r ? `Credit note ${r.ref_number} (${money(-r.usd)}, ${monthName(r.period)} scorecard) applies against this invoice.` : null; }

  // ═══ root-cause cases ═══
  function rootCauses(client) {
    const rows = db.prepare(`SELECT o.* FROM commitment_obs o WHERE o.client_id = ? AND o.part = 'A' AND o.status = 'missed' AND NOT EXISTS (SELECT 1 FROM pcase p WHERE p.client_id = o.client_id AND p.kind = 'root_cause' AND json_extract(p.meta, '$.obs_id') = o.id)`).all(client); let n = 0;
    for (const r of rows) { const def = defOf(client, r.def_key); let ev = []; try { ev = JSON.parse(r.evidence || '[]'); } catch (_) {}
      const events = ev.length ? db.prepare(`SELECT kind, event_at, source, actor FROM event WHERE id IN (${ev.map(() => '?').join(',')}) ORDER BY event_at`).all(...ev) : [];
      const body = [`${def.key || r.def_key} ${def.label || ''} — ${r.value != null ? r.value + ' ' + (r.unit || '') : 'missed'} against ${r.target != null ? r.target : '—'} for ${r.subject_type} ${r.subject_id} (${isoWeek(r.week_start)}).`, events.length ? 'Evidence: ' + events.map(e => `${e.kind} at ${e.event_at.slice(0, 16).replace('T', ' ')}Z by ${e.actor || e.source}`).join('; ') : 'No events on the spine for this one.', 'Write the cause, what we change, and whether it recurs; the scorecard sign-off reads from here.'].join('\n');
      const c = cases.open(client, { kind: 'root_cause', priority: 'P3', title: `Root cause · ${def.key || r.def_key} ${String(def.label || '').slice(0, 60)} · ${isoWeek(r.week_start)}`, body, subject_type: 'obs', subject_id: String(r.id), week_start: r.week_start, meta: { obs_id: r.id, def_key: r.def_key }, channel: 'pulse', requester_org: 'internal' }, { user: 'pulse', org: 'internal', source: 'pulse' });
      if (c && c.case) { n++; spine.emit('case.opened', { type: 'case', id: c.case.id, week: r.week_start }, { client, source: 'pulse', actor: 'pinpoint', payload: { kind: 'root_cause', obs_id: r.id }, dedupe: `root_cause:${r.id}` }); } }
    return { opened: n };
  }

  // ═══ the Scorecard agent's tick ═══
  async function tick(client, asOf) {
    const t = asOf ? new Date(asOf) : new Date(); const out = { root_causes: rootCauses(client), issued: [], deemed: [] }; if (level(client) < 1) return out;
    const day = CAL.ymd(t); const first = CAL.addWorkdays(day.slice(0, 7) + '-01', 0, 'syd'); const firstBd = CAL.isWorkday(day.slice(0, 7) + '-01', 'syd') ? day.slice(0, 7) + '-01' : CAL.addWorkdays(day.slice(0, 7) + '-01', 1, 'syd'); void first;
    if (day >= firstBd) { const prev = new Date(day.slice(0, 7) + '-01T00:00:00Z'); prev.setUTCMonth(prev.getUTCMonth() - 1); const period = prev.toISOString().slice(0, 7);
      const row = monthRow(client, period) || (commitments.rollMonth(client, period) && monthRow(client, period)); if (row && row.status === 'draft' && db.prepare(`SELECT 1 FROM commitment_obs WHERE client_id = ? AND period = ?`).get(client, period)) { const r = await issue(client, period, t.toISOString()); out.issued.push({ period, ...r }); } }
    for (const row of db.prepare(`SELECT period, due_at FROM commitment_month WHERE client_id = ? AND status = 'issued' AND due_at IS NOT NULL AND due_at < ?`).all(client, t.toISOString())) { const r = await sign(client, row.period, null, 'deemed', t.toISOString()); out.deemed.push({ period: row.period, ...r }); }
    return out;
  }
  // replayed by agents.execute for approved proposals
  async function execute(client, ex) {
    switch (ex.kind) {
      case 'settle_charges': return attach(client, ex.invoice_id, ex.obs_ids || []);
      case 'scorecard_issue': return issueNow(client, ex.period);
      case 'credit_note': return createCreditNote(client, ex.period);
      default: return { error: 'unknown_exec' };
    }
  }
  // the scorecard's settlement view (internal): charges with where they went, the credit note
  function view(client, period) {
    const rows = db.prepare(`SELECT s.*, i.ref_number, i.status AS invoice_status FROM commitment_settlement s LEFT JOIN fin_invoices i ON i.id = s.invoice_id WHERE s.client_id = ? AND s.period = ? ORDER BY s.kind, s.week_start, s.id`).all(client, period);
    const pending = pendingCharges(client).filter(l => l.week_start.slice(0, 7) === period); const row = monthRow(client, period) || {};
    return { period, status: row.status || 'draft', issued_at: row.issued_at || null, due_at: row.due_at || null, signed_at: row.signed_at || null, signed_by: row.signed_by || null, charges: rows.filter(r => r.kind === 'charge'), credit: rows.find(r => r.kind === 'credit') || null, pending };
  }
  function mount(app) {
    const who = (req) => { try { const t = (req.auth && req.auth.orgId && typeof tenancyResolve === 'function') ? tenancyResolve(req.auth.orgId, req.auth.orgRole) : null; const email = String((req.user && ((req.user.primaryEmailAddress && req.user.primaryEmailAddress.emailAddress) || (req.user.emailAddresses && req.user.emailAddresses[0] && req.user.emailAddresses[0].emailAddress))) || '').toLowerCase(); return { internal: !t || t.org_type === 'internal', client: !!(t && t.org_type === 'client'), admin: !t || t.role === 'admin' || /admin/.test(String(req.auth && req.auth.orgRole || '')), email, user: req.auth && req.auth.userId || null }; } catch (_) { return { internal: true, admin: true }; } };
    app.get('/commitments/settlement', authenticateRequest, requireRole(['admin']), requireInternalOrg, (req, res) => res.json(view(curClient(), str(req.query.month) || CAL.ymd(new Date()).slice(0, 7))));
    app.post('/commitments/scorecard/:period/issue', authenticateRequest, requireRole(['admin']), requireInternalOrg, writeOpLimiter, async (req, res) => { try { res.json(await issue(curClient(), req.params.period)); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
    // signed on Pinpoint by the client's admin (the named approver's login) or by VelOzity on their written say-so
    app.post('/commitments/scorecard/:period/sign', authenticateRequest, writeOpLimiter, async (req, res) => { const w = who(req); if (!w.internal && !w.client) return res.status(403).json({ error: 'not_available_to_partner' });
      const approver = String(commitments.clientSettings(curClient()).approver_email || '').toLowerCase(); if (!w.admin && !(w.client && approver && w.email === approver)) return res.status(403).json({ error: 'approver_only', message: 'Only the named approver or an admin can sign off the scorecard.' });
      try { res.json(await sign(curClient(), req.params.period, (w.client ? 'client:' : 'velozity:') + (w.user || ''), 'signed')); } catch (e) { res.status(500).json({ error: String(e.message || e) }); } });
  }
  return { mount, onVasDraft, attach, pendingCharges, issue, issueNow, sign, credit, createCreditNote, creditNoteNote, rootCauses, tick, execute, release, view, level };
};
