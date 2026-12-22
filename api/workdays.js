'use strict';
// Working days for plan dates. Ships and planes move on weekends; customs brokers, bonded yards and
// delivery trucks do not. Transit stays in calendar days; the legs either side of it count working
// days. Destination-side legs also skip NSW public holidays (every delivery is Sydney); origin-side
// legs skip weekends only, because origin holidays vary by country and a wrong holiday is worse
// than none.

const ymd = (d) => d.toISOString().slice(0, 10);
const parse = (s) => new Date(String(s).slice(0, 10) + 'T00:00:00Z');
const step = (d, n) => { const x = new Date(d.getTime()); x.setUTCDate(x.getUTCDate() + n); return x; };

// Anonymous Gregorian algorithm (Meeus/Jones/Butcher) — Easter Sunday for a year.
function easter(y) {
  const a = y % 19, b = Math.floor(y / 100), c = y % 100, d = Math.floor(b / 4), e = b % 4, f = Math.floor((b + 8) / 25), g = Math.floor((b - f + 1) / 3);
  const h = (19 * a + b - d - g + 15) % 30, i = Math.floor(c / 4), k = c % 4, l = (32 + 2 * e + 2 * i - h - k) % 7, m = Math.floor((a + 11 * h + 22 * l) / 451);
  const month = Math.floor((h + l - 7 * m + 114) / 31), day = ((h + l - 7 * m + 114) % 31) + 1;
  return new Date(Date.UTC(y, month - 1, day));
}
const nthMonday = (y, month0, n) => { let d = new Date(Date.UTC(y, month0, 1)); while (d.getUTCDay() !== 1) d = step(d, 1); return step(d, 7 * (n - 1)); };
// A fixed-date holiday that lands on a weekend is taken on the following Monday (or Tuesday when Monday is already taken).
const observed = (d, taken) => { let x = d; while (x.getUTCDay() === 0 || x.getUTCDay() === 6 || taken.has(ymd(x))) x = step(x, 1); return x; };

const cache = new Map();
// NSW public holidays for a year — the state-wide ones a broker or carrier closes for.
function nswHolidays(y) {
  if (cache.has(y)) return cache.get(y);
  const set = new Set(); const take = (d) => set.add(ymd(d));
  take(observed(new Date(Date.UTC(y, 0, 1)), set));          // New Year's Day
  take(observed(new Date(Date.UTC(y, 0, 26)), set));         // Australia Day
  const es = easter(y); take(step(es, -2)); take(step(es, 1)); // Good Friday, Easter Monday (Saturday and Sunday are weekend anyway)
  take(new Date(Date.UTC(y, 3, 25)));                        // Anzac Day — not moved when it falls on a weekend in NSW
  take(nthMonday(y, 5, 2));                                  // King's Birthday — second Monday in June
  take(nthMonday(y, 9, 1));                                  // Labour Day — first Monday in October
  const xmas = observed(new Date(Date.UTC(y, 11, 25)), set); take(xmas);
  take(observed(new Date(Date.UTC(y, 11, 26)), set));        // Boxing Day
  cache.set(y, set); return set;
}

function isWorkday(s, opts) {
  const d = parse(s); const dow = d.getUTCDay(); if (dow === 0 || dow === 6) return false;
  if (opts && opts.holidays === false) return true;
  return !nswHolidays(d.getUTCFullYear()).has(ymd(d));
}
// The first working day on or after a date.
function nextWorkday(s, opts) { let d = parse(s); while (!isWorkday(ymd(d), opts)) d = step(d, 1); return ymd(d); }
// n working days after a date. The start date itself need not be a working day: counting begins
// from the next one, so goods arriving on a Saturday with a two-day clearance clear on Tuesday.
function addWorkdays(s, n, opts) {
  let d = parse(s); let left = Math.max(0, Math.round(Number(n) || 0));
  if (left === 0) return ymd(d);
  while (left > 0) { d = step(d, 1); if (isWorkday(ymd(d), opts)) left--; }
  return ymd(d);
}
// Working days between two dates (a < b), for a span shown as "n working days".
function workdaysBetween(a, b, opts) { let d = parse(a); const end = parse(b); let n = 0; while (d < end) { d = step(d, 1); if (isWorkday(ymd(d), opts)) n++; } return n; }

module.exports = { isWorkday, nextWorkday, addWorkdays, workdaysBetween, nswHolidays, easter };
