import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import test from 'node:test';
import { Miniflare } from 'miniflare';

import worker from '../src/index.js';
import { buildHistoryId } from '../src/database/indexOptimization.js';
import { initDatabase } from '../src/database/schema.js';
import { createApiToken } from '../src/services/harnessStorage.js';
import { saveSiteOptions } from '../src/utils/settings.js';

test('authenticated lite feed reads D1 without accessing the DO and preserves neighboring routes', async (t) => {
  const miniflare = new Miniflare({
    modules: true,
    script: 'export default { fetch() { return new Response("OK"); } }',
    d1Databases: { DB: 'router-feed-lite-test' }
  });
  t.after(() => miniflare.dispose());

  const db = await miniflare.getD1Database('DB');
  const appPassword = randomBytes(16).toString('hex');
  const origin = 'https://monitor.example.com';
  const serverId = 'router-feed-node';
  const serverName = 'Router Feed Node';
  const recent = Date.now() - 5_000;
  const older = recent - 60_000;
  const ipV4 = '192.0.2.10';
  const ipV6 = '2001:db8::10';

  await initDatabase(db);
  await saveSiteOptions(db, {
    is_public: 'true',
    app_password: appPassword,
    custom_ct: 'probe.example.com',
    custom_ct_name: 'Test Network',
    custom_cu: '0',
    custom_cm: '0'
  });
  await db.prepare(`
    INSERT INTO servers (id, name, region, tags, is_hidden, history_partition_id)
    VALUES (?, ?, 'JP', 'edge,router', '1', 1)
  `).bind(serverId, serverName).run();
  await db.batch([older, recent].map(timestamp => db.prepare(`
    INSERT INTO metrics_history (id, server_id, timestamp, ip_v4, ip_v6, ping_ct, loss_ct)
    VALUES (?, ?, ?, ?, ?, 24, 0)
  `).bind(buildHistoryId(1, timestamp), serverId, timestamp, ipV4, ipV6)));
  const { token } = await createApiToken(db, { name: 'Router test API token', scope: 'full' });

  let broadcasterAccesses = 0;
  const env = {
    API_SECRET: randomBytes(16).toString('hex'),
    DB: db,
    get METRICS_BROADCASTER() {
      broadcasterAccesses++;
      throw new Error('Unexpected MetricsBroadcaster access');
    }
  };
  const pending = [];
  const get = (path, headers = {}) => worker.fetch(new Request(`${origin}${path}`, { headers }), env, {
    waitUntil(promise) { pending.push(promise); }
  });
  const appHeaders = { 'X-App-Password': appPassword };
  const apiHeaders = { Authorization: `Bearer ${token}` };
  const litePath = '/api/servers?lite=1';

  const anonymous = await get(litePath);
  assert.equal(anonymous.status, 401);
  const apiTokenOnLite = await get(litePath, apiHeaders);
  assert.equal(apiTokenOnLite.status, 401);

  const snapshot = await get(litePath, appHeaders);
  assert.equal(snapshot.status, 200);
  assert.equal(snapshot.headers.get('X-Lite-Cache'), 'MISS');
  const data = await snapshot.json();
  assert.deepEqual(data.tasks, { ct: 'Test Network' });
  assert.equal(data.history, undefined);
  assert.equal(data.history_by_id, undefined);
  assert.deepEqual(
    data.servers.map(({ id, tags, region, is_hidden, ip_v4, ip_v6, ping, loss, timestamp, online }) =>
      ({ id, tags, region, is_hidden, ip_v4, ip_v6, ping, loss, timestamp, online })),
    [{
      id: serverId,
      tags: 'edge,router',
      region: 'JP',
      is_hidden: true,
      ip_v4: ipV4,
      ip_v6: ipV6,
      ping: { ct: 24 },
      loss: { ct: 0 },
      timestamp: recent,
      online: true
    }]
  );

  const history = await get(`${litePath}&hours=0.5&since_ms=${older}`, appHeaders);
  assert.equal(history.status, 200);
  const historyData = await history.json();
  const rows = historyData.history[serverName];
  assert.deepEqual(historyData.history_by_id, { [serverId]: rows });
  assert.deepEqual(rows.map(({ timestamp, ping_ct, loss_ct }) => ({ timestamp, ping_ct, loss_ct })), [
    { timestamp: recent, ping_ct: 24, loss_ct: 0 }
  ]);
  const invalidHours = await get(`${litePath}&hours=2`, appHeaders);
  assert.equal(invalidHours.status, 400);

  const apiList = await get('/api/v1/servers?lite=1', apiHeaders);
  assert.equal(apiList.status, 200);
  assert.equal(apiList.headers.has('X-Lite-Cache'), false);
  assert.equal((await apiList.json()).data.servers[0].id, serverId);

  const mcp = await get('/api/mcp?lite=1', { Accept: 'text/event-stream' });
  assert.equal(mcp.status, 401);
  assert.match(mcp.headers.get('WWW-Authenticate'), /resource_metadata=/);
  const metadata = await get('/.well-known/oauth-protected-resource/api/mcp');
  assert.equal(metadata.status, 200);
  assert.equal((await metadata.json()).resource, `${origin}/api/mcp`);

  await Promise.all(pending);
  assert.equal(broadcasterAccesses, 0, 'These requests must not touch METRICS_BROADCASTER');
});
