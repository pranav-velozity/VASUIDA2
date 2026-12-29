'use strict';
// mobiledock_api.js — the thin client for Mobiledock's GraphQL API (my.mobiledock.com/api/v1/graphql).
// Dormant until MOBILEDOCK_TOKEN and MOBILEDOCK_ORG_ID are set on Render. createBooking needs a token with the
// BookingParticipation permission on VelOzity's carrier organisation; bookings made this way still go through the
// location's approval. The input shape below follows the published BookingEntityRefInput (names, not UUIDs) and is
// the one piece that may need adjusting against the real tenant — a failure here falls back to the portal path.
module.exports = function mobiledockApi(deps) {
  const L = (deps && deps.log) || console;
  const base = () => (process.env.MOBILEDOCK_BASE || 'https://my.mobiledock.com').replace(/\/$/, '');
  const configured = () => !!(process.env.MOBILEDOCK_TOKEN && process.env.MOBILEDOCK_ORG_ID);
  async function gql(query, variables) {
    const r = await fetch(base() + '/api/v1/graphql', { method: 'POST', headers: { 'content-type': 'application/json', authorization: 'Bearer ' + process.env.MOBILEDOCK_TOKEN }, body: JSON.stringify({ query, variables }) });
    const j = await r.json().catch(() => ({})); if (!r.ok || (j.errors && j.errors.length)) throw new Error('mobiledock ' + r.status + ': ' + (j.errors ? j.errors.map(e => e.message).join('; ') : 'request failed')); return j.data || {};
  }
  // the booking: carrier = us, location by name, inbound, the POs as the booking's documents
  async function createBooking(k) {
    const variables = { organisationId: process.env.MOBILEDOCK_ORG_ID, bookingEntityRef: { location: { name: k.location }, carrier: { name: process.env.MOBILEDOCK_CARRIER_NAME || 'velOzity' }, direction: 'Inbound', requestedTime: k.requestedTime, reference: k.reference || undefined, documents: (k.documents || []).map(d => ({ reference: d })) } };
    const d = await gql('mutation CreateBooking($organisationId: UUID!, $bookingEntityRef: BookingEntityRefInput) { createBooking(organisationId: $organisationId, bookingEntityRef: $bookingEntityRef) }', variables);
    const id = d.createBooking; if (!id) throw new Error('mobiledock: no booking id returned'); let ref = null, pin = null;
    try { const q = await gql('query Booking($id: ID!) { booking(id: $id) { id pin status { name } requestedTime bookedTime } }', { id }); if (q.booking) { pin = q.booking.pin || null; } } catch (e) { L.warn('[mobiledock] booking lookup ' + e.message); }
    return { id, ref: ref || id, pin };
  }
  async function booking(id) { const q = await gql('query Booking($id: ID!) { booking(id: $id) { id pin status { name } requestedTime bookedTime modifiedAt } }', { id }); return q.booking || null; }
  // a webhook payload → the same shape the mail parser yields; read defensively, Mobiledock's envelope varies by event
  function fromWebhook(body) {
    const b = (body && (body.booking || body.data || body)) || {}; const ref = b.reference || b.bookingReference || b.id || b.bookingId; if (!ref) return null;
    const status = String((b.status && (b.status.name || b.status)) || body.status || body.event || '').toLowerCase(); const time = b.bookedTime || b.requestedTime || b.time || null;
    const kind = /cancel|reject|declin/.test(status) ? 'cancelled' : /approv|confirm/.test(status) ? 'approved' : /submit|creat|request/.test(status) ? 'created' : 'updated';
    const docs = Array.isArray(b.documents) ? b.documents.map(d => (d && (d.reference || d.name || d)) || '').filter(Boolean) : [];
    return { kind, ref: String(ref).toUpperCase(), pin: b.pin || null, location: (b.location && (b.location.name || b.location)) || null, status, time: time ? new Date(time).toISOString() : null, time_text: time, area: null, space: (b.space && (b.space.name || b.space)) || null, pos: docs };
  }
  return { configured, createBooking, booking, fromWebhook };
};
