import crypto from 'crypto';

function signQuery(secret, params) {
  return crypto.createHmac('sha256', secret).update(params).digest('hex');
}

function isTimestampDriftPayload(json) {
  if (!json || typeof json !== 'object') return false;

  const code = String(json?.code ?? '').trim();
  const msg = String(json?.msg ?? '').toLowerCase();
  return (
    code === '-1021' ||
    msg.includes('ahead of the server') ||
    msg.includes('outside of the recvwindow') ||
    msg.includes('outside of recvwindow')
  );
}

function toErrorPayload(json, fallbackMessage) {
  if (json && typeof json === 'object') {
    if (Object.prototype.hasOwnProperty.call(json, 'code') || Object.prototype.hasOwnProperty.call(json, 'msg')) {
      return json;
    }
  }

  return {
    code: 'HTTP_ERROR',
    msg: fallbackMessage,
    data: json
  };
}

export class BinanceRestClient {
  constructor({ apiKey, apiSecret, baseUrl = 'https://fapi.binance.com', recvWindow = 5000 }) {
    this.apiKey = apiKey;
    this.apiSecret = apiSecret;
    this.baseUrl = baseUrl;
    this.recvWindow = recvWindow;
    this.timeOffsetMs = 0;
    this.lastTimeSyncTs = 0;
    this.timeSyncPromise = null;
  }

  getTimestamp() {
    return Date.now() + this.timeOffsetMs;
  }

  async syncServerTime({ force = false } = {}) {
    const now = Date.now();
    if (!force && this.lastTimeSyncTs && now - this.lastTimeSyncTs < 60000) {
      return this.timeOffsetMs;
    }

    if (this.timeSyncPromise) return this.timeSyncPromise;

    this.timeSyncPromise = (async () => {
      const url = new URL(this.baseUrl + '/fapi/v1/time');
      const controller = new AbortController();
      const timeoutId = setTimeout(() => controller.abort(), 10000);

      try {
        const res = await fetch(url, { signal: controller.signal });
        const text = await res.text();

        let json;
        try {
          json = JSON.parse(text);
        } catch {
          json = null;
        }

        const serverTime = Number(json?.serverTime);
        if (!res.ok || !Number.isFinite(serverTime)) {
          throw new Error(`Binance server time sync failed (${res.status} ${res.statusText})`);
        }

        this.timeOffsetMs = serverTime - Date.now();
        this.lastTimeSyncTs = Date.now();
        return this.timeOffsetMs;
      } finally {
        clearTimeout(timeoutId);
        this.timeSyncPromise = null;
      }
    })();

    return this.timeSyncPromise;
  }

  async request(method, requestPath, { query = undefined, body = undefined, auth = false } = {}, retryState = {}) {
    const url = new URL(this.baseUrl + requestPath);
    const merged = new URLSearchParams();
    const hasRetriedTimeSync = retryState?.hasRetriedTimeSync === true;

    const appendEntries = (input) => {
      if (!input) return;
      for (const [key, value] of Object.entries(input)) {
        if (value === undefined || value === null || value === '') continue;
        merged.append(key, String(value));
      }
    };

    appendEntries(query);
    appendEntries(body);

    if (auth) {
      merged.set('timestamp', String(this.getTimestamp()));
      merged.set('recvWindow', String(this.recvWindow));
      merged.set('signature', signQuery(this.apiSecret, merged.toString()));
    }

    const upperMethod = String(method).toUpperCase();
    let payload;
    if (upperMethod === 'GET' || upperMethod === 'DELETE') {
      url.search = merged.toString();
    } else {
      payload = merged.toString();
    }

    const headers = {};
    if (auth) headers['X-MBX-APIKEY'] = this.apiKey;
    if (payload !== undefined) headers['Content-Type'] = 'application/x-www-form-urlencoded';

    const controller = new AbortController();
    const timeoutId = setTimeout(() => controller.abort(), 30000);

    let res;
    try {
      res = await fetch(url, {
        method: upperMethod,
        headers,
        body: payload,
        signal: controller.signal
      });
    } finally {
      clearTimeout(timeoutId);
    }

    const text = await res.text();
    let json;
    try {
      json = JSON.parse(text);
    } catch {
      json = { raw: text };
    }

    if (auth && !hasRetriedTimeSync && isTimestampDriftPayload(json)) {
      await this.syncServerTime({ force: true });
      return this.request(method, requestPath, { query, body, auth }, { hasRetriedTimeSync: true });
    }

    if (!res.ok) {
      const err = new Error(`Binance HTTP ${res.status} ${res.statusText}`);
      err.response = toErrorPayload(json, `HTTP ${res.status} ${res.statusText}`);
      throw err;
    }

    const businessCode = json && typeof json === 'object' ? json?.code : undefined;
    if (typeof businessCode === 'number' && businessCode < 0) {
      const err = new Error(`Binance API error code=${businessCode}${json?.msg ? ` msg=${json.msg}` : ''}`);
      err.response = json;
      throw err;
    }

    if (typeof businessCode === 'string' && businessCode.startsWith('-')) {
      const err = new Error(`Binance API error code=${businessCode}${json?.msg ? ` msg=${json.msg}` : ''}`);
      err.response = json;
      throw err;
    }

    return json;
  }
}