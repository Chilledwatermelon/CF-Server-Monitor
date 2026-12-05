import { checkAuth, hasAppPasswordAccess } from '../middleware/auth.js';
import { getLatestMetricsForAllServers, getMetricsHistory } from '../database/schema.js';
import { getAllServers } from '../utils/cache.js';
import { createSuccessResponse, createUnauthorizedResponse, createBadRequestResponse } from '../utils/errors.js';

const LITE_CACHE_TTL_MS = 15000;
const ALLOWED_HISTORY_HOURS = [0.167, 0.5, 1];
const PING_HISTORY_COLUMNS = [
  'timestamp',
  'ping_ct', 'ping_cu', 'ping_cm', 'ping_node_1', 'ping_node_2', 'ping_node_3',
  'loss_ct', 'loss_cu', 'loss_cm', 'loss_node_1', 'loss_node_2', 'loss_node_3'
].join(', ');

let liteSnapshotCache = { ts: 0, payload: null };

function buildActiveTasks(sys) {
  const defs = [
    ['ct', sys.custom_ct, sys.custom_ct_name || '电信'],
    ['cu', sys.custom_cu, sys.custom_cu_name || '联通'],
    ['cm', sys.custom_cm, sys.custom_cm_name || '移动'],
    ['node_1', sys.node_1, sys.node_1_name || 'Node 1'],
    ['node_2', sys.node_2, sys.node_2_name || 'Node 2'],
    ['node_3', sys.node_3, sys.node_3_name || 'Node 3'],
  ];
  const tasks = {};
  for (const [slot, target, label] of defs) {
    const t = String(target ?? '').trim();
    if (t && t !== '0') {
      tasks[slot] = String(label).trim();
    }
  }
  return tasks;
}

// 轻量只读分流供数接口：仅验 X-App-Password / 登录态，不触发 markFrontendRealtimeActive，
// 不唤醒 Durable Object (METRICS_BROADCASTER)，不查首页历史火花线，保护夜间 DO 休眠与 D1 配额。
export async function handleRouterFeedAPI(request, env, sys) {
  const authorized = hasAppPasswordAccess(request, sys) || await checkAuth(request, env, sys);
  if (!authorized) {
    return createUnauthorizedResponse();
  }

  const url = new URL(request.url);
  const rawHours = url.searchParams.get('hours');
  let historyHours = 0;
  if (rawHours !== null && rawHours !== '') {
    historyHours = parseFloat(rawHours);
    if (!ALLOWED_HISTORY_HOURS.includes(historyHours)) {
      return createBadRequestResponse('Invalid hours parameter for lite feed');
    }
  }

  const now = Date.now();
  let basePayload = null;
  let cacheHit = false;

  if (liteSnapshotCache.payload && (now - liteSnapshotCache.ts) < LITE_CACHE_TTL_MS) {
    basePayload = liteSnapshotCache.payload;
    cacheHit = true;
  } else {
    const [rawServers, latestMetricsMap] = await Promise.all([
      getAllServers(env.DB, true),
      getLatestMetricsForAllServers(env.DB)
    ]);
    const tasks = buildActiveTasks(sys);
    const activeSlots = Object.keys(tasks);

    const servers = rawServers.map(srv => {
      const m = latestMetricsMap.get(srv.id);
      const ts = m ? (Number(m.timestamp) || 0) : 0;
      const online = Boolean(m && ts > 0 && (now - ts) < 300000);
      const ping = {};
      const loss = {};
      if (m) {
        for (const slot of activeSlots) {
          ping[slot] = m[`ping_${slot}`] ?? null;
          loss[slot] = m[`loss_${slot}`] ?? null;
        }
      }
      return {
        id: srv.id,
        name: srv.name,
        server_group: srv.server_group || '',
        region: srv.region || '',
        tags: srv.tags || '',
        is_hidden: String(srv.is_hidden || '0') === '1',
        ip_v4: m ? String(m.ip_v4 || '0') : '0',
        ip_v6: m ? String(m.ip_v6 || '0') : '0',
        online,
        timestamp: ts,
        reset_day: Number(srv.reset_day) || 1,
        traffic_limit: Number(srv.traffic_limit) || 0,
        traffic_calc_type: srv.traffic_calc_type || 'total',
        expire_date: srv.expire_date || '',
        net_rx_monthly: m ? (Number(m.net_rx_monthly) || 0) : 0,
        net_tx_monthly: m ? (Number(m.net_tx_monthly) || 0) : 0,
        ping,
        loss
      };
    });

    basePayload = { ts: now, tasks, servers };
    liteSnapshotCache = { ts: now, payload: basePayload };
  }

  if (!historyHours) {
    return createSuccessResponse(basePayload, { 'X-Lite-Cache': cacheHit ? 'HIT' : 'MISS' });
  }

  const sinceMs = Number(url.searchParams.get('since_ms') || 0);
  const rawServers = await getAllServers(env.DB, true);
  const historyByServer = {};
  const historyById = {};
  await Promise.all(rawServers.map(async (srv) => {
    try {
      const rows = await getMetricsHistory(env.DB, srv.id, historyHours, PING_HISTORY_COLUMNS, srv);
      if (Array.isArray(rows) && rows.length > 0) {
        const filtered = sinceMs > 0 ? rows.filter(r => Number(r.timestamp) > sinceMs) : rows;
        if (filtered.length > 0) {
          historyByServer[srv.name] = filtered;
          historyById[srv.id] = filtered;
        }
      }
    } catch (_) {
      // 单台历史异常不阻断整体返回
    }
  }));

  return createSuccessResponse(
    { ...basePayload, history: historyByServer, history_by_id: historyById },
    { 'X-Lite-Cache': cacheHit ? 'HIT' : 'MISS' }
  );
}
