// middleware/rateLimiter.js — Rate Limiting Protection

const rateLimit = require('express-rate-limit');

// General API rate limiter
// Raised to 500/15min — the app fires ~8-10 requests on load per page navigation
// Admin and API roles are always skipped
const apiLimiter = rateLimit({
  windowMs: 15 * 60 * 1000, // 15 minutes
  max: Number(process.env.RL_API_MAX) || 500,   // RL_API_MAX: the test harness loads the full page many times from one address
  message: { error: 'Too many requests, please try again later' },
  standardHeaders: true,
  legacyHeaders: false,
  skip: (req) => {
    // Skip for admin and API roles — checked after auth middleware runs
    const role = req.auth?.orgRole;
    return role === 'org:admin_auth' || role === 'org:api_auth';
  }
});

// Strict rate limiter for write operations (default 50 per 15 minutes, RL_WRITE_MAX to change).
// Keyed by the signed-in user when there is one: every Pulse tool call reaches a route from the
// server's own loopback address, so keying by IP alone would put every client's and partner's
// Pulse writes into one shared bucket.
const { ipKeyGenerator } = rateLimit;
const byUser = (req) => (req.auth && req.auth.userId) ? 'u:' + req.auth.userId : (typeof ipKeyGenerator === 'function' ? ipKeyGenerator(req.ip || '') : String(req.ip || ''));
const writeOpLimiter = rateLimit({
  windowMs: 15 * 60 * 1000,
  max: Number(process.env.RL_WRITE_MAX) || 50,
  keyGenerator: byUser,
  // v8 of the library warns when a custom key generator may fall back to an IPv6 address without its own helper; ours uses that helper where it exists. Older versions do not know the flag and would log a validation error for naming it.
  validate: typeof ipKeyGenerator === 'function' ? { keyGeneratorIpFallback: false } : undefined,
  message: { error: 'Too many write operations, please slow down' },
  skip: (req) => {
    const role = req.auth?.orgRole;
    return role === 'org:admin_auth' || role === 'org:api_auth';
  }
});

// Upload rate limiter (10 uploads per hour)
const uploadLimiter = rateLimit({
  windowMs: 60 * 60 * 1000,
  max: 10,
  message: { error: 'Upload limit exceeded, try again later' },
  skip: (req) => {
    const role = req.auth?.orgRole;
    return role === 'org:admin_auth' || role === 'org:api_auth';
  }
});

// AI / Pulse rate limiter — generous for conversational use
// 120 requests per 15 min (~8 messages/min) — enough for active chat sessions
// Admin and API roles always skipped
const aiLimiter = rateLimit({
  windowMs: 15 * 60 * 1000,
  max: 120,
  message: { error: 'Too many AI requests, please wait a moment before continuing' },
  standardHeaders: true,
  legacyHeaders: false,
  skip: (req) => {
    const role = req.auth?.orgRole;
    return role === 'org:admin_auth' || role === 'org:api_auth';
  }
});

module.exports = {
  apiLimiter,
  writeOpLimiter,
  uploadLimiter,
  aiLimiter
};
