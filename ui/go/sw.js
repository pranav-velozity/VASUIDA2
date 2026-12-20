// Pinpoint Go — service worker. Nothing is cached (every request goes to the network, so a signed-in
// person always sees the live queue and a sign-out is never served from cache). It exists for two
// things: installability, and push — a notification when something lands on the queue, tapping it
// opens Go.
self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', (e) => e.waitUntil(self.clients.claim()));
self.addEventListener('fetch', () => {});
self.addEventListener('push', (e) => {
  let d = {}; try { d = e.data ? e.data.json() : {}; } catch (_) { d = { body: e.data ? e.data.text() : '' }; }
  e.waitUntil(self.registration.showNotification(d.title || 'Pinpoint Go', { body: d.body || '', tag: d.tag || 'queue', renotify: true, icon: '/go/icon-192.png', badge: '/go/icon-192.png', data: { url: d.url || '/go/' } }));
});
self.addEventListener('notificationclick', (e) => {
  e.notification.close(); const url = (e.notification.data && e.notification.data.url) || '/go/';
  e.waitUntil(self.clients.matchAll({ type: 'window', includeUncontrolled: true }).then((list) => { for (const c of list) { if (c.url.includes('/go/') && 'focus' in c) { c.navigate(url); return c.focus(); } } return self.clients.openWindow(url); }));
});
