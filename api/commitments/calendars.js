'use strict';
// Clocks for commitments. Origin runs on Shenzhen time with Chinese public holidays; destination on
// Sydney time with NSW holidays (workdays.js). Every instant stored on the spine is UTC; these helpers
// turn "Thursday 12:00 Shenzhen of the week before" into a UTC instant and count business time.
const WD = require('../workdays');

const ZONES = { sz: 'Asia/Shanghai', syd: 'Australia/Sydney' };
const ymd = (d) => d.toISOString().slice(0, 10);
const addDays = (s, n) => { const d = new Date(String(s).slice(0, 10) + 'T00:00:00Z'); d.setUTCDate(d.getUTCDate() + n); return ymd(d); };

// Chinese public holidays — the State Council schedule, by year. Approximate for years not yet published
// (the lunar dates are right; the bridging days may differ by a day). Overridable per year through the
// commitment_holiday table (country 'CN'); anything in that table replaces the built-in year entirely.
const CN_BUILTIN = {
  2026: ['2026-01-01', '2026-02-16', '2026-02-17', '2026-02-18', '2026-02-19', '2026-02-20', '2026-02-21', '2026-02-22', '2026-04-05', '2026-04-06', '2026-05-01', '2026-05-02', '2026-05-03', '2026-05-04', '2026-05-05', '2026-06-19', '2026-09-25', '2026-10-01', '2026-10-02', '2026-10-03', '2026-10-04', '2026-10-05', '2026-10-06', '2026-10-07'],
  2027: ['2027-01-01', '2027-02-05', '2027-02-06', '2027-02-07', '2027-02-08', '2027-02-09', '2027-02-10', '2027-02-11', '2027-04-05', '2027-05-01', '2027-05-02', '2027-05-03', '2027-05-04', '2027-05-05', '2027-06-09', '2027-09-15', '2027-10-01', '2027-10-02', '2027-10-03', '2027-10-04', '2027-10-05', '2027-10-06', '2027-10-07'],
  2028: ['2028-01-01', '2028-01-25', '2028-01-26', '2028-01-27', '2028-01-28', '2028-01-29', '2028-01-30', '2028-01-31', '2028-04-04', '2028-05-01', '2028-05-02', '2028-05-03', '2028-05-04', '2028-05-05', '2028-05-28', '2028-10-01', '2028-10-02', '2028-10-03', '2028-10-04', '2028-10-05', '2028-10-06', '2028-10-07'],
};

module.exports = function calendars(db) {
  db.exec(`CREATE TABLE IF NOT EXISTS commitment_holiday (country TEXT NOT NULL, day TEXT NOT NULL, label TEXT, PRIMARY KEY (country, day));`);
  const cache = new Map();
  function holidays(country, year) {
    const k = country + year; if (cache.has(k)) return cache.get(k);
    let set;
    const rows = db.prepare(`SELECT day FROM commitment_holiday WHERE country = ? AND day LIKE ?`).all(country, `${year}-%`);
    if (rows.length) set = new Set(rows.map(r => r.day));
    else if (country === 'CN') set = new Set(CN_BUILTIN[year] || []);
    else set = WD.nswHolidays(year);
    cache.set(k, set); return set;
  }
  const isWorkday = (day, zone) => { const d = new Date(day + 'T00:00:00Z'); const dow = d.getUTCDay(); if (dow === 0 || dow === 6) return false; return !holidays(zone === 'sz' ? 'CN' : 'AU', +day.slice(0, 4)).has(day); };

  // UTC offset (minutes) of a zone at a given UTC instant, via Intl
  function offsetMin(zone, at) {
    const tz = ZONES[zone] || zone;
    const f = new Intl.DateTimeFormat('en-US', { timeZone: tz, hourCycle: 'h23', year: 'numeric', month: '2-digit', day: '2-digit', hour: '2-digit', minute: '2-digit', second: '2-digit' });
    const p = {}; for (const x of f.formatToParts(at)) p[x.type] = x.value;
    const asUTC = Date.UTC(+p.year, +p.month - 1, +p.day, +p.hour, +p.minute, +p.second);
    return Math.round((asUTC - at.getTime()) / 60000);
  }
  // local wall-clock (YYYY-MM-DD HH:MM) in a zone → UTC ISO
  function instant(day, hhmm, zone) {
    const [h, m] = String(hhmm || '00:00').split(':').map(Number);
    const guess = new Date(`${day}T${String(h).padStart(2, '0')}:${String(m).padStart(2, '0')}:00Z`);
    const off = offsetMin(zone, guess); const d = new Date(guess.getTime() - off * 60000);
    const off2 = offsetMin(zone, d); return (off2 === off ? d : new Date(guess.getTime() - off2 * 60000)).toISOString();
  }
  // UTC ISO → local day (YYYY-MM-DD) and hour in a zone
  function local(iso, zone) {
    const at = new Date(iso); const off = offsetMin(zone, at); const l = new Date(at.getTime() + off * 60000);
    return { day: l.toISOString().slice(0, 10), hour: l.getUTCHours(), minute: l.getUTCMinutes(), dow: l.getUTCDay() };
  }
  // business hours between two instants in a zone (09:00–18:00 on working days)
  function businessHours(fromIso, toIso, zone, win) {
    const w = win || [9, 18]; let a = new Date(fromIso), b = new Date(toIso); if (!(b > a)) return 0;
    let hours = 0; let cur = local(a.toISOString(), zone).day; const endL = local(b.toISOString(), zone);
    for (let i = 0; i < 400 && cur <= endL.day; i++) {
      if (isWorkday(cur, zone)) {
        const open = new Date(instant(cur, `${w[0]}:00`, zone)), close = new Date(instant(cur, `${w[1]}:00`, zone));
        const s = a > open ? a : open, e = b < close ? b : close; if (e > s) hours += (e - s) / 3600000;
      }
      cur = addDays(cur, 1);
    }
    return Math.round(hours * 100) / 100;
  }
  // n working days after a day in a zone's calendar
  function addWorkdays(day, n, zone) { let d = day, left = n; while (left > 0) { d = addDays(d, 1); if (isWorkday(d, zone)) left--; } return d; }
  function workdaysBetween(a, b, zone) { let d = a, n = 0; while (d < b) { d = addDays(d, 1); if (isWorkday(d, zone)) n++; } return n; }
  const calendarDays = (a, b) => Math.round((new Date(String(b).slice(0, 10) + 'T00:00:00Z') - new Date(String(a).slice(0, 10) + 'T00:00:00Z')) / 86400000);

  return { ZONES, instant, local, businessHours, addWorkdays, workdaysBetween, calendarDays, isWorkday, holidays, addDays, ymd };
};
