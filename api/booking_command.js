/* ── Pinpoint: Command & Control — the dashboard's second layer ──
   Everything the Command & Control page shows beyond the bare bookings: one of five states per
   booking (the page's colour language), where the vessel is right now, a predicted landing with
   a band from the lane's own history, the product categories with units by state, the four
   trends (on time in full, door to door, container utilisation, pickup punctuality), the ticker,
   and the lines Pulse writes (one per exception, one over the trends). Model-written text is
   marked `pulse: true` so the page shows the Pulse mark only where the model actually wrote it;
   when the model is off or fails, the template line goes out unmarked.

   enrich(client, data, ctx) mutates and returns the dashboardData payload.
   States: not_accepted (asked, priced, released) · booked (confirmed, not yet moving) · on_time ·
   at_risk (awaiting something: documents, pickup, container, hold within free days) · late
   (expected delivery past the need-by, or a container the engine calls delayed). */
'use strict';

module.exports = function ({ db, log, getAnthropic, TYPE_LABEL, utilisation, dayDiff, today, lanesFor }) {
  db.exec(`CREATE TABLE IF NOT EXISTS dash_pulse (client_id TEXT NOT NULL, key TEXT NOT NULL, day TEXT NOT NULL, text TEXT, source TEXT, PRIMARY KEY (client_id, key))`);
  const warn = (m) => (log || console).warn('[command] ' + m);
  const med = (xs) => { const a = xs.slice().sort((x, y) => x - y); if (!a.length) return null; const m = Math.floor(a.length / 2); return a.length % 2 ? a[m] : (a[m - 1] + a[m]) / 2; };
  const addDays = (d, n) => { const x = new Date(d + 'T00:00:00Z'); x.setUTCDate(x.getUTCDate() + n); return x.toISOString().slice(0, 10); };
  const monday = (d) => { const x = new Date(d + 'T00:00:00Z'); x.setUTCDate(x.getUTCDate() - ((x.getUTCDay() + 6) % 7)); return x.toISOString().slice(0, 10); };

  // ── state ──
  function stateOf(it, exc) {
    if (!it.track) return 'not_accepted';
    const s = it.track.stages; const mine = exc.filter(x => x.booking_id === it.id);
    if (s[5].actual) return it.track.days_vs_need_by > 0 ? 'late' : 'on_time';
    if ((it.track.days_vs_need_by != null && it.track.days_vs_need_by > 0) || (it.containers || []).some(c => c.health && c.health.key === 'delayed')) return 'late';
    if (mine.some(x => ['documents', 'pickup', 'container', 'hold'].includes(x.kind)) || (it.containers || []).some(c => c.health && c.health.key === 'behind') || s.some(x => x.overdue)) return 'at_risk';
    return it.track.current > 0 ? 'on_time' : 'booked';
  }
  // where the goods are between two stages, as a fraction and a day count
  function progressOf(it, t) {
    const tr = it.track; if (!tr) return null; const s = tr.stages; const cur = tr.current; if (cur <= 0 || cur >= s.length) return { leg: cur <= 0 ? 'before' : 'done', frac: cur <= 0 ? 0 : 1 };
    const from = s[cur - 1], to = s[cur]; const a = from.actual || from.planned, b = to.planned; if (!a || !b) return { leg: from.key, frac: 0 };
    const span = Math.max(1, dayDiff(a, b)); const day = Math.max(0, Math.min(span, dayDiff(a, t)));
    return { leg: from.key, next: to.key, frac: Math.round(day / span * 100) / 100, day: day + (day < span ? 1 : 0), of: span, since: a };
  }
  const last = (it) => { const tr = it.track; if (!tr) return null; const done = tr.stages.filter(s => s.actual); const l = done[done.length - 1]; return l ? { key: l.key, label: l.label, at: l.actual } : null; };

  // ── predicted landing: the lane's own history ──
  // past containers on the same lane (origin, destination, mode): actual door-to-door transit vs the
  // lane rule → median delta and spread. Fewer than three samples → the rule, band from the mode.
  function laneHistory(client, it) {
    try {
      const rows = db.prepare(`SELECT c.consignment_uid uid, c.origin_port o, c.dest_port d, c.mode m, c.transit_days plan FROM consignment c WHERE c.client_id = ? AND c.status <> 'cancelled' AND c.origin_port = ? AND c.dest_port = ? AND c.mode = ?`).all(client, it.origin && it.origin.code, it.dest && it.dest.code, it.mode);
      const deltas = [];
      for (const r of rows) { const ms = db.prepare(`SELECT stage, actual_at FROM consignment_milestone WHERE consignment_uid = ? AND stage IN ('departed','arrived') AND actual_at IS NOT NULL`).all(r.uid); const dep = ms.find(x => x.stage === 'departed'), arr = ms.find(x => x.stage === 'arrived'); if (dep && arr && r.plan) deltas.push(dayDiff(String(dep.actual_at).slice(0, 10), String(arr.actual_at).slice(0, 10)) - r.plan); }
      if (deltas.length < 3) return null; const m = med(deltas); const mad = med(deltas.map(x => Math.abs(x - m))); return { n: deltas.length, delta: Math.round(m), band: Math.max(1, Math.round(mad * 1.5)) };
    } catch (e) { return null; }
  }
  function predicted(client, it) {
    const tr = it.track; if (!tr || tr.stages[5].actual) return null; const base = tr.expected_delivery; if (!base) return null;
    const h = laneHistory(client, it); if (h) return { date: addDays(base, h.delta), band: h.band, source: 'history', samples: h.n, pulse: true };
    return { date: base, band: it.mode === 'Air' ? 1 : 2, source: 'lane', pulse: false };
  }

  // ── categories: units by state, from the lines ──
  function categories(rows, items, states) {
    const cat = {}; const stateOfId = Object.fromEntries(items.map(i => [i.id, states[i.id]]));
    for (const b of rows) { const st = stateOfId[b.id]; if (!st) continue; for (const l of b.lines || []) { const k = l.product_type || 'other'; const c = cat[k] || (cat[k] = { key: k, label: TYPE_LABEL[k] || k, units: 0, products: new Set(), bookings: new Set(), by_state: {}, lines: [] }); c.units += l.units || 0; c.products.add((l.sku_code || l.description || '').toLowerCase()); c.bookings.add(b.ref); c.by_state[st] = (c.by_state[st] || 0) + (l.units || 0); c.lines.push({ description: l.description, sku_code: l.sku_code, units: l.units, booking: b.ref, state: st }); } }
    return Object.values(cat).map(c => ({ key: c.key, label: c.label, units: c.units, products: c.products.size, bookings: [...c.bookings], by_state: c.by_state, worst: ['late', 'at_risk', 'not_accepted', 'booked', 'on_time'].find(s => c.by_state[s]) || 'on_time', lines: c.lines.sort((a, b) => b.units - a.units).slice(0, 6) })).sort((a, b) => b.units - a.units);
  }

  // ── trends: eight weekly points, the last four against the four before ──
  function trends(client, t) {
    const weeks = []; for (let i = 7; i >= 0; i--) weeks.push(monday(addDays(t, -7 * i)));
    const wk = (d) => d ? monday(String(d).slice(0, 10)) : null;
    const bookings = db.prepare(`SELECT id, ref, need_by_date, mode, origin_port, dest_port, equipment, cbm, weight_kg, load_type FROM booking WHERE client_id = ? AND status = 'confirmed'`).all(client);
    const pick = db.prepare(`SELECT booking_id, ready_date, picked_up_at FROM booking_pickup WHERE client_id = ? AND picked_up_at IS NOT NULL`).all(client);
    const cons = db.prepare(`SELECT c.consignment_uid uid, c.reference, c.size_ft, l.lane_key FROM consignment c JOIN consignment_lane l ON l.consignment_uid = c.consignment_uid WHERE c.client_id = ? AND c.status <> 'cancelled'`).all(client);
    const ms = (uid, stage) => { try { const r = db.prepare(`SELECT actual_at FROM consignment_milestone WHERE consignment_uid = ? AND stage = ? AND actual_at IS NOT NULL`).get(uid, stage); return r ? String(r.actual_at).slice(0, 10) : null; } catch (_) { return null; } };
    const byRef = {}; for (const c of cons) { const ref = String(c.lane_key || '').split('||')[1]; if (ref) (byRef[ref] = byRef[ref] || []).push(c); }
    const series = { otif: {}, d2d: {}, util: {}, pickup: {} }; const put = (k, w, v) => { if (!w || v == null) return; (series[k][w] = series[k][w] || []).push(v); };
    for (const b of bookings) {
      const cs = byRef[b.ref] || []; const delivered = cs.map(c => ms(c.uid, 'fc_receipt')).filter(Boolean).sort().slice(-1)[0] || null; const departed = cs.map(c => ms(c.uid, 'departed')).filter(Boolean).sort()[0] || null;
      const picked = pick.filter(p => p.booking_id === b.id).map(p => String(p.picked_up_at).slice(0, 10)).sort()[0] || null;
      if (delivered) { put('otif', wk(delivered), b.need_by_date ? (delivered <= b.need_by_date ? 1 : 0) : 1); if (picked) put('d2d', wk(delivered), dayDiff(picked, delivered)); }
      if (departed && b.load_type !== 'LCL' && b.mode === 'Sea') { try { const u = utilisation({ ...b, equipment: JSON.parse(b.equipment || '[]') }); if (u && u.fill_pct != null) put('util', wk(departed), Math.min(100, u.fill_pct)); } catch (_) {} }
    }
    for (const p of pick) { const w = wk(p.picked_up_at); put('pickup', w, p.ready_date ? (String(p.picked_up_at).slice(0, 10) <= p.ready_date ? 1 : 0) : 1); }
    const agg = (k, how) => weeks.map(w => { const xs = series[k][w] || []; if (!xs.length) return null; return how === 'pct' ? Math.round(xs.reduce((a, x) => a + x, 0) / xs.length * 100) : how === 'med' ? med(xs) : Math.round(xs.reduce((a, x) => a + x, 0) / xs.length); });
    const cmp = (pts, how) => { const a = pts.slice(4).filter(x => x != null), b = pts.slice(0, 4).filter(x => x != null); const f = (xs) => xs.length ? (how === 'med' ? med(xs) : Math.round(xs.reduce((p, x) => p + x, 0) / xs.length)) : null; const now = f(a), before = f(b); return { now, before, delta: now != null && before != null ? Math.round((now - before) * 10) / 10 : null, n: a.length }; };
    const mk = (key, label, how, unit, sub, good) => { const pts = agg(key, how); const c = cmp(pts, how); return { key, label, unit, sub, points: pts, weeks, ...c, good_when: good }; };
    return [mk('otif', 'On time, in full', 'pct', '%', 'units delivered by the need-by date', 'up'), mk('d2d', 'Door to door', 'med', 'd', 'median days, pickup → delivered', 'down'), mk('util', 'Container utilisation', 'avg', '%', 'of what sailed', 'up'), mk('pickup', 'Pickup punctuality', 'pct', '%', 'collected on the goods-ready day', 'up')];
  }

  // ── Pulse: a line per exception and one over the trends, cached for the day ──
  const KEY = (x) => `${x.kind}:${x.booking_id}:${String(x.title).slice(0, 40)}`;
  function cached(client, key, day) { const r = db.prepare('SELECT text, source, day FROM dash_pulse WHERE client_id = ? AND key = ?').get(client, key); return r && r.day === day ? r : null; }
  function store(client, key, day, text, source) { db.prepare('INSERT INTO dash_pulse (client_id, key, day, text, source) VALUES (?,?,?,?,?) ON CONFLICT(client_id, key) DO UPDATE SET day=excluded.day, text=excluded.text, source=excluded.source').run(client, key, day, text, source); }
  async function ask(prompt, max) {
    if (String(process.env.PULSE_DISABLED || '') === '1' || !process.env.ANTHROPIC_API_KEY || typeof getAnthropic !== 'function') return null;
    try { const ctl = new AbortController(); const to = setTimeout(() => ctl.abort(), 12000); const r = await getAnthropic().messages.create({ model: 'claude-sonnet-4-6', max_tokens: max || 160, messages: [{ role: 'user', content: prompt }] }, { signal: ctl.signal }); clearTimeout(to);
      const text = String((r && r.content && r.content[0] && r.content[0].text) || '').trim().replace(/^[-•"\s]+|["\s]+$/g, '');
      if (!text || text.length > 260 || /\b(might|possibly|perhaps|maybe)\b/i.test(text) || /\b(kerry|forwarder|partner|margin|cost)\b/i.test(text)) return null; return text; } catch (e) { warn('pulse: ' + e.message); return null; }
  }
  const RULES = 'One sentence, under 30 words, to the client\'s supply-chain team. Say what happens next and by when, and who does it (you = the client, VelOzity = us). Never name a carrier, forwarder or partner. No price, cost or margin beyond "a price is ready". No hedging. No greeting. Plain words.';
  async function pulseLines(client, data, t) {
    const out = { exceptions: {}, trends: null };
    for (const x of data.exceptions.slice(0, 8)) { const key = KEY(x); const c = cached(client, key, t); if (c) { out.exceptions[key] = { text: c.text, pulse: c.source === 'pulse' }; continue; }
      const it = data.items.find(i => i.id === x.booking_id) || {}; const facts = { exception: { kind: x.kind, title: x.title, detail: x.detail, owner: x.owner, template_next: x.next }, booking: { ref: x.ref, mode: it.mode, from: (it.pickups || []).map(p => p.name), need_by: it.need_by_date, goods_ready: it.goods_ready_date, stage: it.track ? it.track.stages[Math.max(0, it.track.current - 1)].label : it.status, expected: it.track && it.track.expected_delivery, predicted: it.predicted, documents: it.documents, state: it.state }, today: t };
      const text = await ask(`${RULES}\nWrite the "what next" line for this exception.\nFacts (JSON): ${JSON.stringify(facts)}\nWrite only the sentence.`);
      if (text) { store(client, key, t, text, 'pulse'); out.exceptions[key] = { text, pulse: true }; } else { store(client, key, t, x.next, 'template'); out.exceptions[key] = { text: x.next, pulse: false }; } }
    const tk = 'trends'; const c = cached(client, tk, t); const tr = data.trends || [];
    if (c) out.trends = { text: c.text, pulse: c.source === 'pulse' };
    else if (tr.some(x => x.now != null)) { const text = await ask(`${RULES.replace('One sentence, under 30 words', 'One or two sentences, under 45 words')}\nExplain these four operating trends together — what moved and why, from the facts only (no causes you cannot see in the facts). Facts (JSON): ${JSON.stringify({ trends: tr.map(x => ({ label: x.label, now: x.now, before: x.before, unit: x.unit, weeks: x.points })), late_reasons: (data.products && data.products.reasons) || [], exceptions: data.exceptions.map(x => x.title) })}\nWrite only the sentences.`, 220); if (text) { store(client, tk, t, text, 'pulse'); out.trends = { text, pulse: true }; } else out.trends = null; }
    return out;
  }

  // ── ticker: the updates with an icon kind ──
  const tickKind = (text) => /sailed|flown|departed/i.test(text) ? 'ship' : /picked up|collected/i.test(text) ? 'truck' : /document|uploaded|certificate|invoice/i.test(text) ? 'doc' : /price|released|accepted|confirmed/i.test(text) ? 'tag' : /held|hold|rolled|late|slip/i.test(text) ? 'alert' : /arrived|cleared|delivered/i.test(text) ? 'pin' : 'dot';

  async function enrich(client, data, ctx) {
    const t = data.today || today(); const rows = (ctx && ctx.rows) || [];
    const states = {}; for (const it of data.items) { it.state = stateOf(it, data.exceptions); states[it.id] = it.state; it.progress = progressOf(it, t); it.last_event = last(it); it.predicted = predicted(client, it); }
    data.states = { not_accepted: 'Not accepted', booked: 'Booked', on_time: 'On time', at_risk: 'At risk · awaiting', late: 'Late' };
    data.categories = categories(rows, data.items, states);
    const units = (f) => data.items.filter(f).reduce((a, i) => a + (i.units || 0), 0);
    const wkEnd = addDays(monday(t), 6);
    data.tiles2 = { units_booked: units(() => true), products: data.categories.reduce((a, c) => a + c.products, 0), bookings: data.items.length,
      on_water: units(i => i.track && i.track.stages[2].actual && !i.track.stages[5].actual), on_water_containers: data.items.filter(i => i.track && i.track.stages[2].actual && !i.track.stages[5].actual).reduce((a, i) => a + (i.containers || []).length, 0),
      landing_week: units(i => i.track && !i.track.stages[5].actual && i.track.expected_delivery && i.track.expected_delivery >= t && i.track.expected_delivery <= wkEnd),
      late_units: units(i => i.state === 'late'), late_bookings: data.items.filter(i => i.state === 'late').length, at_risk_bookings: data.items.filter(i => i.state === 'at_risk').length,
      decisions: data.exceptions.filter(x => x.owner === 'client').length };
    data.trends = trends(client, t);
    data.ticker = (data.updates || []).slice(0, 10).map(u => ({ ...u, icon: tickKind(u.text) }));
    try { const pl = await pulseLines(client, data, t); for (const x of data.exceptions) { const l = pl.exceptions[KEY(x)]; if (l) { x.next = l.text; x.pulse = l.pulse; } } data.trends_read = pl.trends; } catch (e) { warn('pulse lines: ' + e.message); }
    return data;
  }
  return { enrich, stateOf, progressOf, predicted, trends, categories, _internals: { laneHistory, tickKind } };
};
