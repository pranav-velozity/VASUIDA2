/* ── VelOzity Pinpoint — why a movement is late ──
   The carrier feed never says "because". It says the ship left on the 9th, the box reached
   Singapore on the 16th and left on the 21st, the arrival estimate moved twice, the terminal
   has a customs hold. The reason is in the order of those facts. This module reads the trail
   a consignment has accumulated — milestones, the estimate log, the tracking link, the raw
   tracking events — and says, in one line a client can read, what explains the days lost.

   Rules, in the order the evidence is weighed. Each one contributes a cause with the days it
   accounts for where the trail makes that knowable; the headline is the biggest cause, the
   others follow in the detail. Where nothing in the trail explains the slip, it says so —
   "the carrier revised the arrival; no event explains it" — rather than inventing a story.

     1. departed late     actual departure after the first planned departure
     2. rolled            the vessel the box is on changed name
     3. transshipment     the connection at a via port took longer than the transit allowed,
                          or the arrival estimate moved while the box sat at that port
     4. held at the port  the terminal reports holds (customs, line, terminal) after arrival
     5. port to FC        arrived but the delivery is later than the lane's port-to-FC time —
                          dock booking not yet made, or booked late
     6. schedule slide    arrival estimates moved at sea with no event behind them
     7. re-quoted         the transit quote itself was changed after the plan was promised

   Nothing here names the tracking provider: the words are "the carrier" and "carrier
   tracking". The output goes to clients. */
'use strict';

module.exports = function delayReasons(deps) {
  const { db } = deps;
  const DAY = 86400000;
  const ymd = (v) => { const s = v == null ? '' : String(v); return /^\d{4}-\d{2}-\d{2}/.test(s) ? s.slice(0, 10) : null; };
  const dayDiff = (a, b) => { a = ymd(a); b = ymd(b); if (!a || !b) return null; return Math.round((Date.parse(b + 'T00:00:00Z') - Date.parse(a + 'T00:00:00Z')) / DAY); };
  const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  const fmtDay = (v) => { const s = ymd(v); if (!s) return '—'; return `${Number(s.slice(8, 10))} ${MONTHS[Number(s.slice(5, 7)) - 1]}`; };
  const plural = (n, w) => `${n} ${w}${Math.abs(n) === 1 ? '' : 's'}`;
  const parse = (s) => { try { return JSON.parse(s || 'null'); } catch (_) { return null; } };

  const PORT_NAMES = { CNYTN: 'Yantian', CNSHA: 'Shanghai', CNNGB: 'Ningbo', CNSZX: 'Shenzhen', CNSHK: 'Shekou', CNTAO: 'Qingdao', CNXMN: 'Xiamen', CNDLC: 'Dalian', CNTXG: 'Tianjin', SGSIN: 'Singapore', MYPKG: 'Port Klang', MYTPP: 'Tanjung Pelepas', HKHKG: 'Hong Kong', KRPUS: 'Busan', TWKHH: 'Kaohsiung', AUSYD: 'Sydney', AUMEL: 'Melbourne', AUBNE: 'Brisbane', AUFRE: 'Fremantle', NZAKL: 'Auckland', LKCMB: 'Colombo', VNSGN: 'Ho Chi Minh City', VNHPH: 'Haiphong', IDJKT: 'Jakarta', THLCH: 'Laem Chabang', AEJEA: 'Jebel Ali' };
  const portName = (code, name) => name || PORT_NAMES[String(code || '').toUpperCase()] || code || '';

  // The raw tracking trail, oldest first, with the bits the rules read pulled out of the payload.
  function trail(uid) {
    let rows = [];
    try {
      rows = db.prepare(`SELECT id, received_at, event, note, payload FROM t49_event WHERE applied_to = ? AND outcome = 'applied' ORDER BY id`).all(uid);
    } catch (_) { return []; }
    return rows.map(r => {
      const body = parse(r.payload) || {};
      const inc = Array.isArray(body.included) ? body.included : [];
      const find = (t) => inc.find(x => x.type === t) || null;
      const ship = find('shipment'), cont = find('container'), tev = find('transport_event'), est = find('estimated_event');
      const sa = (ship && ship.attributes) || {}, ca = (cont && cont.attributes) || {}, ta = (tev && tev.attributes) || {}, ea = (est && est.attributes) || {};
      const rel = tev && tev.relationships && tev.relationships.location && tev.relationships.location.data;
      const loc = (rel && inc.find(x => x && x.id === rel.id && x.type === rel.type)) || inc.find(x => x.type === 'port' || x.type === 'terminal' || x.type === 'location');
      const la = (loc && loc.attributes) || {};
      return {
        id: r.id, at: r.received_at, event: r.event || '', note: r.note || '',
        when: ymd(ta.timestamp || ta.actual_at || ea.estimated_at || ea.timestamp || null),
        vessel: ta.vessel_name || sa.pod_vessel_name || sa.pol_vessel_name || ca.pod_vessel_name || null,
        voyage: ta.voyage_number || sa.pod_voyage_number || null,
        location: ta.location_name || ta.port_name || la.name || la.city || null,
        location_code: ta.location_locode || ta.port_locode || la.locode || la.code || la.un_locode || null,
        holds: Array.isArray(ca.holds_at_pod_terminal) ? ca.holds_at_pod_terminal : null,
        lfd: ymd(ca.pickup_lfd || (ca.import_deadlines && (ca.import_deadlines.pickup_lfd || ca.import_deadlines.pickup_lfd_terminal)) || null),
        terminal: ca.pod_terminal_name || null,
      };
    });
  }

  function holdWords(holds) {
    if (!holds || !holds.length) return '';
    const kinds = [...new Set(holds.map(h => String((h && (h.name || h.type || h.description || h)) || '').toLowerCase()).filter(Boolean))];
    const nice = kinds.map(k => /custom/.test(k) ? 'customs hold' : /line|carrier|freight/.test(k) ? 'shipping-line hold' : /terminal|tmf/.test(k) ? 'terminal hold' : /usda|quarantine|biosecurity|daff/.test(k) ? 'quarantine hold' : k.replace(/_/g, ' ') + ' hold');
    return [...new Set(nice)].join(', ') || plural(holds.length, 'hold');
  }

  /* explain(c, opts) — c is the consignment row (with baseline_fc_at, carrier_eta, carrier_etd,
     vessel, via_ports, origin_port(_name), dest_port(_name), transit_days, baseline_transit_days,
     requote_count). opts: { expected: 'YYYY-MM-DD' the FC date the plan now forecasts (delivered,
     booked or forecast — the caller knows which); lastMile: { booked, delivered } }.
     Returns null when the consignment is not late against its first promise. */
  function explain(c, opts) {
    opts = opts || {};
    const uid = c.consignment_uid;
    const promised = ymd(c.baseline_fc_at);
    const expected = ymd(opts.expected) || null;
    const late = promised && expected ? dayDiff(promised, expected) : null;

    const ms = {};
    try { for (const r of db.prepare('SELECT * FROM consignment_milestone WHERE consignment_uid = ?').all(uid)) ms[r.stage] = r; } catch (_) {}
    let est = [];
    try { est = db.prepare('SELECT field, old_value, new_value, source, recorded_at FROM consignment_estimate_log WHERE consignment_uid = ? ORDER BY id').all(uid); } catch (_) {}
    let link = null;
    try { link = db.prepare('SELECT holds, pickup_lfd, available_at, pod_terminal, last_context FROM t49_link WHERE consignment_uid = ? ORDER BY updated_at DESC LIMIT 1').get(uid) || null; } catch (_) {}
    const ev = trail(uid);

    const origin = portName(c.origin_port, c.origin_port_name);
    const dest = portName(c.dest_port, c.dest_port_name);
    const departedActual = ymd(ms.departed && ms.departed.actual_at);
    const arrivedActual = ymd(ms.arrived && ms.arrived.actual_at);
    const causes = [];

    // 1. departed late — against the first departure the plan or the carrier gave
    const firstEtd = ymd((est.find(e => e.field === 'carrier_etd') || {}).old_value) || ymd((est.find(e => e.field === 'carrier_etd') || {}).new_value) || ymd(c.departure_planned) || ymd(ms.departed && ms.departed.planned_at) || null;
    if (departedActual && firstEtd) {
      const d = dayDiff(firstEtd, departedActual);
      if (d >= 1) causes.push({ code: 'departed_late', days: d, at: departedActual, text: `Left ${origin || 'origin'} ${plural(d, 'day')} after the planned ${fmtDay(firstEtd)} sailing` });
    }

    // 2. rolled — the vessel name on the trail changed
    const vessels = []; for (const e of ev) if (e.vessel && !vessels.includes(e.vessel)) vessels.push(e.vessel);
    if (vessels.length >= 2) {
      const ch = ev.find(e => e.vessel === vessels[vessels.length - 1]);
      causes.push({ code: 'rolled', days: null, at: ch ? ymd(ch.at) : null, text: `Rolled by the carrier: moved from ${vessels[vessels.length - 2]} to ${vessels[vessels.length - 1]}` });
    }

    // 3. transshipment — arrived at a via port, left it later than a clean connection would
    const tsArr = ev.filter(e => /transshipment_arrived|feeder_arrived/.test(e.event));
    const tsDep = ev.filter(e => /transshipment_departed|feeder_departed/.test(e.event));
    for (const a of tsArr) {
      const dep = tsDep.find(d => d.id > a.id);
      const where = a.location || (c.via_ports ? (parse(c.via_ports) || []).map(p => portName(p.code, p.name))[0] : '') || 'the transshipment port';
      if (dep && a.when && dep.when) {
        const dwell = dayDiff(a.when, dep.when);
        if (dwell >= 4) causes.push({ code: 'transshipment', days: Math.max(0, dwell - 2), at: dep.when, text: `Missed the connection at ${where}: arrived ${fmtDay(a.when)}, left on the next vessel ${fmtDay(dep.when)} (${plural(dwell, 'day')} on the wharf)` });
      } else if (!dep && a.when) {
        const etaMoves = est.filter(e => e.field === 'carrier_eta' && e.recorded_at > a.at && e.old_value && e.new_value && dayDiff(e.old_value, e.new_value) > 0);
        const net = etaMoves.reduce((s, e) => s + dayDiff(e.old_value, e.new_value), 0);
        if (net > 0 || dayDiff(a.when, ymd(new Date().toISOString())) >= 4) causes.push({ code: 'transshipment_wait', days: net || null, at: a.when, text: `Waiting for the onward vessel at ${where} since ${fmtDay(a.when)}${net ? ` — arrival pushed ${plural(net, 'day')} since` : ''}` });
      }
    }

    // 4. held at the port of discharge
    const holds = link && link.holds ? parse(link.holds) : null;
    const lastHoldEv = [...ev].reverse().find(e => e.holds && e.holds.length);
    if (arrivedActual && holds && holds.length && !ymd(opts.lastMile && opts.lastMile.delivered)) {
      causes.push({ code: 'held', days: null, at: lastHoldEv ? ymd(lastHoldEv.at) : arrivedActual, text: `Held at ${link.pod_terminal || dest || 'the port'} — ${holdWords(holds)}${lastHoldEv ? ` since ${fmtDay(lastHoldEv.at)}` : ''}` });
    }

    // 5. port to FC — arrived, no hold, yet the delivery is late
    const booked = ymd(opts.lastMile && opts.lastMile.booked);
    if (arrivedActual && expected && !(holds && holds.length)) {
      const portToFc = dayDiff(arrivedActual, expected);
      const promisedPortToFc = promised && ymd(ms.arrived && ms.arrived.planned_at) ? dayDiff(ymd(ms.arrived.planned_at), promised) : null;
      if (promisedPortToFc != null && portToFc - promisedPortToFc >= 1) {
        const extra = portToFc - promisedPortToFc;
        causes.push({ code: booked ? 'dock_late' : 'dock_unbooked', days: extra, at: arrivedActual,
          text: booked ? `Dock booked for ${fmtDay(booked)}, ${plural(extra, 'day')} later than the lane's port-to-FC time` : `Arrived ${fmtDay(arrivedActual)}; no dock booking yet — ${plural(extra, 'day')} beyond the lane's port-to-FC time` });
      }
    }

    // 6. schedule slide at sea — arrival estimates moved with no event of ours behind them
    const slides = est.filter(e => e.field === 'carrier_eta' && e.old_value && e.new_value && (!departedActual || e.recorded_at >= departedActual) && !ev.some(x => /transshipment|feeder/.test(x.event) && Math.abs(Date.parse(x.at) - Date.parse(e.recorded_at)) < 36 * 3600000));
    const slideNet = slides.reduce((s, e) => s + dayDiff(e.old_value, e.new_value), 0);
    if (slideNet > 0 && !causes.some(x => x.code === 'transshipment' || x.code === 'transshipment_wait')) {
      causes.push({ code: 'schedule_slide', days: slideNet, at: ymd(slides[slides.length - 1].recorded_at), text: `The carrier revised the arrival ${slides.length === 1 ? 'once' : slural(slides.length)} at sea, net ${plural(slideNet, 'day')} later (${fmtDay(slides[0].old_value)} → ${fmtDay(slides[slides.length - 1].new_value)})` });
    }

    // 7. re-quoted transit
    if (Number(c.requote_count) > 0 && c.baseline_transit_days != null && c.transit_days != null && Number(c.transit_days) > Number(c.baseline_transit_days)) {
      const d = Math.round(Number(c.transit_days) - Number(c.baseline_transit_days));
      causes.push({ code: 'requoted', days: d, at: null, text: `Transit re-quoted by the carrier: ${c.baseline_transit_days} → ${c.transit_days} days` });
    }

    // A roll is the cause and the late departure its consequence: one line, the roll's.
    const ro = causes.find(x => x.code === 'rolled'), dl = causes.find(x => x.code === 'departed_late');
    if (ro && dl) { ro.days = dl.days; ro.text = `${ro.text} — ${dl.text.charAt(0).toLowerCase()}${dl.text.slice(1)}`; causes.splice(causes.indexOf(dl), 1); }

    if (late == null || late <= 0) return { late: late, promised, expected, causes, headline: null, explained: false };

    // Headline: the cause that accounts for the most days; ties go to the earliest in the chain.
    const ranked = [...causes].sort((a, b) => (b.days || 0) - (a.days || 0));
    const top = ranked[0] || null;
    const known = causes.reduce((s, x) => s + (x.days || 0), 0);
    let headline;
    if (!top) headline = `Running ${plural(late, 'day')} behind the first promise; the carrier has revised the plan but no event explains it yet`;
    else headline = top.text + (causes.length > 1 ? `; ${causes.filter(x => x !== top).map(x => x.text.charAt(0).toLowerCase() + x.text.slice(1)).join('; ')}` : '');
    return { late, promised, expected, causes, headline, explained: !!top, days_explained: Math.min(known, late),
             short: top ? SHORT[top.code] || top.code : 'unexplained' };
  }
  const SHORT = { departed_late: 'late departure', rolled: 'rolled', transshipment: 'missed connection', transshipment_wait: 'waiting at transshipment', held: 'held at port', dock_late: 'dock booked late', dock_unbooked: 'awaiting dock booking', schedule_slide: 'carrier schedule slide', requoted: 're-quoted transit' };
  const slural = (n) => `${n} times`;

  return { explain, trail, fmtDay, dayDiff, SHORT };
};
