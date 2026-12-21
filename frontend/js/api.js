/**
 * 前后端彻底分离：纯后端 REST API 客户端 (直连 msg_receiver /v1/*，零 Python BFF 依赖)
 */
const STORAGE_URL_KEY = 'huaxia.apiBaseUrl';
const STORAGE_TOKEN_KEY = 'huaxia.apiKey';

export class BackendApiClient {
  constructor(connection = null) {
    if (connection) {
      this.baseUrl = this._normalizeBaseUrl(connection.baseUrl);
      this.apiKey = String(connection.apiKey || '').trim();
      return;
    }
    const runtimeCfg = window.HUAXIA_FRONTEND_CONFIG || {};
    this.baseUrl = this._normalizeBaseUrl(runtimeCfg.apiBaseUrl ?? 'http://127.0.0.1:18181');
    this.apiKey = String(runtimeCfg.apiKey ?? '').trim();
    try {
      this.baseUrl = this._normalizeBaseUrl(window.localStorage.getItem(STORAGE_URL_KEY) ?? this.baseUrl);
      this.apiKey = (window.localStorage.getItem(STORAGE_TOKEN_KEY) ?? this.apiKey).trim();
    } catch {
      // 隐私模式可能禁止本地存储，仍可使用站点配置。
    }
  }

  _normalizeBaseUrl(url) {
    const s = String(url || '').trim();
    return s.replace(/\/+$/, '');
  }

  setConnection(baseUrl, apiKey) {
    const nextUrl = this._normalizeBaseUrl(baseUrl);
    const nextKey = String(apiKey || '').trim();
    try {
      window.localStorage.setItem(STORAGE_URL_KEY, nextUrl);
      window.localStorage.setItem(STORAGE_TOKEN_KEY, nextKey);
    } catch {
      return false;
    }
    this.baseUrl = nextUrl;
    this.apiKey = nextKey;
    return true;
  }

  buildUrl(path) {
    return `${this.baseUrl}${path}`;
  }

  buildDownloadUrl(path) {
    const base = this.buildUrl(path);
    if (!this.apiKey) return base;
    const sep = base.includes('?') ? '&' : '?';
    return `${base}${sep}api_key=${encodeURIComponent(this.apiKey)}`;
  }

  buildWsUrl(path = '/v1/mq/ws', params = {}) {
    let base = this.baseUrl;
    if (!base && typeof window !== 'undefined' && window.location) {
      base = `${window.location.protocol}//${window.location.host}`;
    }
    const wsBase = String(base || 'http://127.0.0.1:18181')
      .replace(/^https:\/\//i, 'wss://')
      .replace(/^http:\/\//i, 'ws://')
      .replace(/\/+$/, '');
    const qs = new URLSearchParams();
    Object.entries(params || {}).forEach(([k, v]) => {
      if (v !== undefined && v !== null && v !== '') qs.set(k, String(v));
    });
    if (this.apiKey) {
      qs.set('api_key', this.apiKey);
    }
    const qStr = qs.toString();
    return `${wsBase}${path}${qStr ? '?' + qStr : ''}`;
  }

  _headers(extra = {}) {
    const h = { Accept: 'application/json', ...extra };
    if (this.apiKey) {
      h.Authorization = `Bearer ${this.apiKey}`;
    }
    return h;
  }

  async _request(method, path, body, contentType, externalSignal = undefined) {
    const route = path.split('?')[0].replace(/^(\/v1\/(?:inquiries|deliveries|sessions))\/.+$/, '$1/:id');
    const started = performance.now();
    const controller = new AbortController();
    const shortRequest = method === 'GET' || path === '/v1/messages/parse?async=1';
    const timer = externalSignal ? null : setTimeout(() => controller.abort(), shortRequest ? 60000 : 600000);
    const signal = externalSignal || controller.signal;
    let status = 0;
    let requestId = null;
    try {
      const resp = await fetch(this.buildUrl(path), {
        method, body, signal, cache: 'no-store',
        headers: this._headers(body === undefined ? {} : { 'Content-Type': contentType }),
      });
      status = resp.status;
      requestId = resp.headers.get('X-Request-ID');
      const data = await resp.json().catch(() => null);
      if (!data || typeof data !== 'object') return { ok: false, status, data: { error: 'INVALID_RESPONSE' } };
      return { ok: resp.ok, status, data };
    } catch (err) {
      if (externalSignal && externalSignal.aborted) throw err;
      const error = err.name === 'AbortError' ? 'REQUEST_TIMEOUT' : status ? 'INVALID_RESPONSE' : 'NETWORK_ERROR';
      return { ok: false, status, data: { error } };
    } finally {
      if (timer) clearTimeout(timer);
      // 不打印请求体、URL 参数、认证信息及会话标识。
      console.debug('[huaxia.http]', JSON.stringify({
        method, route, status, requestId, ms: Math.round(performance.now() - started),
      }));
    }
  }

  requestJson(method, path, body = undefined, signal = undefined) {
    return this._request(method, path, body === undefined ? undefined : JSON.stringify(body), 'application/json; charset=utf-8', signal);
  }

  requestBinary(method, path, arrayBuffer, contentType = 'application/octet-stream') {
    return this._request(method, path, arrayBuffer, contentType);
  }

  // 健康与元信息
  getHealth() {
    return this.requestJson('GET', '/v1/health');
  }

  getMeta() {
    return this.requestJson('GET', '/v1/meta');
  }

  getDbStats() {
    return this.requestJson('GET', '/v1/db/stats');
  }

  // 语料目录、导入与会话解析
  getPresets(domain = '') {
    const q = domain ? `?domain=${encodeURIComponent(domain)}` : '';
    return this.requestJson('GET', `/v1/presets${q}`);
  }

  async parseMessage(payload, shouldStop = () => false) {
    const { domain, session_id } = payload;
    const message_id = payload.message_id || 'static-' + Array.from(crypto.getRandomValues(new Uint8Array(16)),
      n => n.toString(16).padStart(2, '0')).join('');
    const ticket = { domain, session_id, message_id };
    const query = '/v1/messages/parse/status?' + new URLSearchParams(ticket);
    const matches = data => data.domain === domain && data.session_id === session_id && data.message_id === message_id;
    const unconfirmed = (status, reason) => ({
      ok: false, status, data: { ...ticket, error: reason + '，请核对会话，勿重复发送。消息号 ' + message_id },
    });
    const started = Date.now();
    let misses = 0, first = true;
    // 每条消息只写入一次。有效的排队和运行回执不占用网络故障的重查次数。
    let response = await this.requestJson('POST', '/v1/messages/parse?async=1', { ...payload, ...ticket });
    for (;;) {
      const { ok, status, data } = response;
      if (ok && status === 200) {
        const turn = data.turn || data;
        if ((data.turn && !matches(data)) || turn.domain !== domain || turn.session_id !== session_id ||
            turn.message?.message_id !== message_id || !turn.ui_view) {
          return unconfirmed(status, '回执与原消息不一致');
        }
        return { ok: true, status, data: turn };
      }
      if (data.status === 'failed' || (first && status >= 400 && status < 500)) {
        if (data.status === 'failed' && !matches(data)) return unconfirmed(status, '回执与原消息不一致');
        return { ok: false, status, data: { ...data, ...ticket } };
      }
      if (status === 202) {
        if (!ok || !matches(data) || !['queued', 'running'].includes(data.status)) {
          return unconfirmed(status, '无法确认原消息的处理状态');
        }
        misses = 0;
      } else if (data.error === 'PARSE_OUTCOME_UNKNOWN' || ++misses >= 8) {
        return unconfirmed(status, '结果未确认');
      }
      if (shouldStop()) return unconfirmed(status, '已停止等待，后台任务可能仍在执行');
      first = false;
      await new Promise(resolve => setTimeout(resolve, Date.now() - started < 4000 ? 350 : 1500));
      if (shouldStop()) return unconfirmed(status, '已停止等待，后台任务可能仍在执行');
      response = await this.requestJson('GET', query);
    }
  }

  listSessions(domain = '', limit = 100) {
    const params = new URLSearchParams({ limit: String(limit) });
    if (domain) params.set('domain', domain);
    return this.requestJson('GET', `/v1/sessions?${params.toString()}`);
  }

  getSessionDetail(domain, sessionId, before, epoch) {
    const path = [domain, sessionId];
    if (before != null) path.push('before', before, epoch || '-');
    return this.requestJson('GET', '/v1/sessions/' + path.map(encodeURIComponent).join('/'));
  }

  resetSession(domain, sessionId, purge = false) {
    return this.requestJson('POST', '/v1/sessions/reset', { domain, session_id: sessionId, purge });
  }

  parseImportText(text, domain = 'spot_bond') {
    return this.requestJson('POST', '/v1/imports/parse-text', { text, domain });
  }

  parseImportFile(filename, arrayBuffer, domain = 'spot_bond') {
    return this.requestBinary('POST', `/v1/imports/parse-file?filename=${encodeURIComponent(filename)}&domain=${encodeURIComponent(domain)}`, arrayBuffer);
  }

  // 数据库结构化台账查询 (询价单/成交单 & 版本修订历史 & 消息检索)
  queryInquiries({ domain = '', isDeal = '', bondCode = '', limit = 50 } = {}) {
    const params = new URLSearchParams({ limit: String(limit) });
    if (domain) params.set('domain', domain);
    if (isDeal !== '') params.set('is_deal', String(isDeal));
    if (bondCode) params.set('bond_code', bondCode);
    return this.requestJson('GET', `/v1/inquiries?${params.toString()}`);
  }

  getInquiryRevisions(domain, sessionId, inquiryId) {
    return this.requestJson(
      'GET',
      `/v1/inquiries/${encodeURIComponent(domain)}/${encodeURIComponent(sessionId)}/${encodeURIComponent(inquiryId)}/revisions`
    );
  }

  // 下游 Outbox 审计与死信手工重推
  listDeliveries({ route = '', status = '', domain = '', sessionId = '', limit = 50 } = {}) {
    const params = new URLSearchParams({ limit: String(limit) });
    if (route) params.set('route', route);
    if (status) params.set('status', status);
    if (domain) params.set('domain', domain);
    if (sessionId) params.set('session_id', sessionId);
    return this.requestJson('GET', `/v1/deliveries?${params.toString()}`);
  }

  retryDelivery(deliveryId) {
    return this.requestJson('POST', `/v1/deliveries/${encodeURIComponent(deliveryId)}/retry`, {});
  }

  updateDownstreamConfig(payload) {
    return this.requestJson('POST', '/v1/downstream/config', payload);
  }

  // 上游企点采集席位与路由管理
  getQidianSources() {
    return this.requestJson('GET', '/v1/qidian/sources');
  }

  updateQidianRouting(payload) {
    return this.requestJson('POST', '/v1/qidian/sources/routing', payload);
  }

  // 工作流配置与探测
  getWorkflowsConfig() {
    return this.requestJson('GET', '/v1/workflows/config');
  }

  updateWorkflowsConfig(payload) {
    return this.requestJson('POST', '/v1/workflows/config', payload);
  }

  probeWorkflow(payload) {
    return this.requestJson('POST', '/v1/workflows/probe', payload);
  }

  // 本方机构与本方交易员 UIN 清单热配置
  getIdentityConfig() {
    return this.requestJson('GET', '/v1/identity/config');
  }

  updateIdentityConfig(payload) {
    return this.requestJson('POST', '/v1/identity/config', payload);
  }

  // ES 主数据模糊匹配与同步（支持文件定时 file_schedule / 数据库定时抽取 db_schedule / 数据库实时直查 db_direct）
  getEsStatus(preview = 20) {
    return this.requestJson('GET', `/v1/entities/es-status?preview=${encodeURIComponent(preview)}`);
  }

  updateEsConfig(payload) {
    return this.requestJson('POST', '/v1/entities/es-config', payload);
  }

  probeMasterDb(masterDb) {
    return this.requestJson('POST', '/v1/entities/db-probe', { master_db: masterDb });
  }

  lookupEntityByPk(entityType, primaryKey) {
    const q = new URLSearchParams({
      entity_type: String(entityType || ''),
      primary_key: String(primaryKey || ''),
    });
    return this.requestJson('GET', `/v1/entities/by-pk?${q.toString()}`);
  }

  syncEs(payload) {
    return this.requestJson('POST', '/v1/entities/es-sync', payload);
  }

  uploadEsSyncFile(filename, arrayBuffer, { replaceType = '1', okPresent = '0' } = {}) {
    const q = `filename=${encodeURIComponent(filename)}&replace_type=${replaceType}&ok_present=${okPresent}`;
    return this.requestBinary('POST', `/v1/entities/es-sync-upload?${q}`, arrayBuffer);
  }

  async fuzzyMatch(payload, timeoutSeconds) {
    const path = '/v1/entities/fuzzy-match';
    if (!(timeoutSeconds > 0)) return this.requestJson('POST', path, payload);
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), (timeoutSeconds + 5) * 1000);
    try {
      const response = await this.requestJson('POST', path, payload, controller.signal);
      if (!controller.signal.aborted) return response;
    } catch (err) {
      if (!controller.signal.aborted) throw err;
    } finally {
      clearTimeout(timer);
    }
    return { ok: false, status: 504, data: { error: 'BROWSER_TIMEOUT', retryable: true } };
  }

  // 标准采集端原始消息上报接口（即收即写入 huaxia.repo.message）
  postCollectorMessage(payload, { parse = true } = {}) {
    return this.requestJson('POST', `/v1/messages?parse=${parse ? '1' : '0'}`, payload);
  }

  // Kafka MQ 队列消息按 sendTime 查询与手工重推
  listMqMessages({ domain = '', sessionId = '', topic = '', status = '', limit = 200 } = {}) {
    const params = new URLSearchParams({ limit: String(limit) });
    if (domain) params.set('domain', domain);
    if (sessionId) params.set('session_id', sessionId);
    if (topic) params.set('topic', topic);
    if (status) params.set('status', status);
    return this.requestJson('GET', `/v1/mq/messages?${params.toString()}`);
  }

  drainMq(limit = 100) {
    return this.requestJson('POST', '/v1/mq/drain', { limit });
  }

  retryMqMessage(mqMessageId) {
    return this.requestJson('POST', `/v1/mq/messages/${encodeURIComponent(mqMessageId)}/retry`, {});
  }
}
