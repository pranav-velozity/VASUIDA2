// Pinpoint Go — service worker. Installability only: nothing is cached, every request goes to the
// network, so a signed-in person always sees the live queue and a sign-out is never served from cache.
self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', (e) => e.waitUntil(self.clients.claim()));
self.addEventListener('fetch', () => {});
