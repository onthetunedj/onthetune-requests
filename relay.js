// Request relay: public MQTT brokers over secure WebSockets.
// Each request is a retained message on its own topic, so the DJ screen
// gets the full list back whenever it (re)connects. Two brokers for redundancy.
window.OTR = (() => {
  const ROOT = 'otr/0zyj9tvh01h5sorp5b/req/';
  const BROKERS = [
    'wss://broker.emqx.io:8084/mqtt',
    'wss://broker.hivemq.com:8884/mqtt'
  ];
  const opts = () => ({
    clientId: 'otr_' + Math.random().toString(36).slice(2, 12),
    clean: true, connectTimeout: 8000, reconnectPeriod: 3000, keepalive: 30
  });
  const uid = () => Date.now().toString(36) + Math.random().toString(36).slice(2, 8);

  // Patron: publish to every broker, resolve as soon as one confirms.
  function send(data) {
    const id = data.id || uid();
    const payload = JSON.stringify(Object.assign({ t: Date.now() }, data, { id }));
    return new Promise((resolve, reject) => {
      let ok = false, fails = 0;
      const clients = BROKERS.map(url => {
        const c = mqtt.connect(url, opts());
        const fail = () => { if (!c._otrFailed) { c._otrFailed = 1; if (++fails === BROKERS.length && !ok) reject(new Error('all brokers failed')); } };
        c.on('connect', () => c.publish(ROOT + id, payload, { qos: 1, retain: true }, err => {
          if (err) return fail();
          if (!ok) { ok = true; resolve(id); }
          setTimeout(() => c.end(true), 300);
        }));
        c.on('error', fail);
        return c;
      });
      setTimeout(() => { if (!ok) { clients.forEach(c => c.end(true)); reject(new Error('timeout')); } }, 12000);
      setTimeout(() => clients.forEach(c => c.end(false)), 15000);
    });
  }

  // DJ: subscribe on every broker; callbacks get (msg) and (connectedCount).
  function listen(onMsg, onStatus) {
    const up = new Set();
    const clients = BROKERS.map(url => {
      const c = mqtt.connect(url, opts());
      c.on('connect', () => { up.add(url); onStatus(up.size); c.subscribe(ROOT + '+', { qos: 1 }); });
      c.on('close', () => { up.delete(url); onStatus(up.size); });
      c.on('offline', () => { up.delete(url); onStatus(up.size); });
      c.on('message', (topic, buf) => {
        const s = buf.toString();
        if (!s) return; // cleared
        try { const m = JSON.parse(s); if (m && m.id) onMsg(m); } catch (_) {}
      });
      return c;
    });
    return {
      // Remove retained requests from the brokers.
      clear(ids) { for (const c of clients) if (c.connected) for (const id of ids) c.publish(ROOT + id, '', { qos: 1, retain: true }); },
      reconnect() { for (const c of clients) if (!c.connected) c.reconnect(); }
    };
  }
  return { send, listen };
})();
