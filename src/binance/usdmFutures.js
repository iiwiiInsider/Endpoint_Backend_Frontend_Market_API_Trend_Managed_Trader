function decimalsFromStep(step) {
  const raw = String(step ?? '').trim();
  if (!raw) return null;
  if (!raw.includes('.')) return 0;
  return raw.replace(/0+$/, '').split('.')[1]?.length ?? 0;
}

function pickFilter(filters, type) {
  return Array.isArray(filters) ? filters.find((entry) => entry?.filterType === type) ?? null : null;
}

function isUsdMQuoteAsset(quoteAsset) {
  const quote = String(quoteAsset ?? '').toUpperCase();
  return quote === 'USDT' || quote === 'USDC' || quote === 'BUSD';
}

function isPerpetualContractType(contractType) {
  const type = String(contractType ?? '').toUpperCase();
  return type === 'PERPETUAL' || type.endsWith('_PERPETUAL');
}

export class BinanceUsdmFutures {
  constructor(restClient, { positionMode = 'ONE_WAY' } = {}) {
    this.rest = restClient;
    this.positionMode = String(positionMode || 'ONE_WAY').toUpperCase();
  }

  normalizeCandleGranularity(granularity) {
    const raw = String(granularity ?? '').trim();
    if (!raw) return '5m';
    const lower = raw.toLowerCase();

    const map = {
      '1m': '1m',
      '3m': '3m',
      '5m': '5m',
      '15m': '15m',
      '30m': '30m',
      '1h': '1h',
      '4h': '4h',
      '6h': '6h',
      '8h': '8h',
      '12h': '12h',
      '1d': '1d',
      '3d': '3d',
      '1w': '1w',
      '1mo': '1M',
      '1mon': '1M',
      '1month': '1M',
      '1hutc': '1h',
      '4hutc': '4h',
      '6hutc': '6h',
      '12hutc': '12h',
      '1dutc': '1d',
      '3dutc': '3d',
      '1wutc': '1w'
    };

    return map[lower] || raw;
  }

  async getAllTickers() {
    const [stats, bookTickers] = await Promise.all([
      this.rest.request('GET', '/fapi/v1/ticker/24hr'),
      this.rest.request('GET', '/fapi/v1/ticker/bookTicker')
    ]);

    const bookBySymbol = new Map(
      (Array.isArray(bookTickers) ? bookTickers : []).map((row) => [String(row?.symbol ?? ''), row])
    );

    const rows = (Array.isArray(stats) ? stats : []).map((row) => {
      const book = bookBySymbol.get(String(row?.symbol ?? ''));
      return {
        symbol: row?.symbol,
        lastPr: row?.lastPrice,
        lastPrice: row?.lastPrice,
        markPrice: row?.lastPrice,
        priceChangePercent: row?.priceChangePercent,
        quoteVolume: row?.quoteVolume,
        baseVolume: row?.volume,
        bidPrice: book?.bidPrice,
        askPrice: book?.askPrice,
        open24h: row?.openPrice,
        high24h: row?.highPrice,
        low24h: row?.lowPrice
      };
    });

    return { code: '00000', data: rows };
  }

  async getTicker({ symbol }) {
    const [book, mark, price] = await Promise.all([
      this.rest.request('GET', '/fapi/v1/ticker/bookTicker', { query: { symbol } }),
      this.rest.request('GET', '/fapi/v1/premiumIndex', { query: { symbol } }),
      this.rest.request('GET', '/fapi/v1/ticker/price', { query: { symbol } })
    ]);

    return {
      code: '00000',
      data: [
        {
          symbol,
          lastPr: price?.price,
          lastPrice: price?.price,
          markPrice: mark?.markPrice,
          bidPrice: book?.bidPrice,
          askPrice: book?.askPrice
        }
      ]
    };
  }

  async getContracts() {
    const res = await this.rest.request('GET', '/fapi/v1/exchangeInfo');
    const rows = (Array.isArray(res?.symbols) ? res.symbols : [])
      .filter((row) => isPerpetualContractType(row?.contractType) && isUsdMQuoteAsset(row?.quoteAsset))
      .map((row) => {
        const priceFilter = pickFilter(row?.filters, 'PRICE_FILTER');
        const lotSize = pickFilter(row?.filters, 'LOT_SIZE') ?? pickFilter(row?.filters, 'MARKET_LOT_SIZE');
        const notional = pickFilter(row?.filters, 'MIN_NOTIONAL') ?? pickFilter(row?.filters, 'NOTIONAL');
        const tickSize = priceFilter?.tickSize;
        const stepSize = lotSize?.stepSize;
        const minQty = lotSize?.minQty;

        return {
          symbol: row?.symbol,
          marginCoin: row?.quoteAsset,
          pricePlace: decimalsFromStep(tickSize),
          priceScale: decimalsFromStep(tickSize),
          volumePlace: decimalsFromStep(stepSize),
          sizePlace: decimalsFromStep(stepSize),
          minTradeNum: minQty,
          minTradeSize: minQty,
          minTradeUSDT: notional?.notional ?? notional?.minNotional,
          sizeMultiplier: 1,
          tickSize,
          stepSize,
          minPrice: priceFilter?.minPrice,
          maxPrice: priceFilter?.maxPrice,
          maxTradeNum: lotSize?.maxQty
        };
      });

    return { code: '00000', data: rows };
  }

  async getCandles({ symbol, granularity = '5m', limit, startTime, endTime }) {
    const interval = this.normalizeCandleGranularity(granularity);
    const res = await this.rest.request('GET', '/fapi/v1/klines', {
      query: {
        symbol,
        interval,
        ...(limit !== undefined ? { limit } : {}),
        ...(startTime !== undefined ? { startTime } : {}),
        ...(endTime !== undefined ? { endTime } : {})
      }
    });

    return { code: '00000', data: Array.isArray(res) ? res : [] };
  }

  async getAccounts() {
    const res = await this.rest.request('GET', '/fapi/v2/balance', { auth: true });
    const rows = (Array.isArray(res) ? res : []).map((row) => ({
      marginCoin: row?.asset,
      accountEquity: row?.balance,
      usdtEquity: row?.balance,
      equity: row?.balance,
      available: row?.availableBalance,
      availableBalance: row?.availableBalance,
      crossMaxAvailable: row?.availableBalance,
      maxWithdrawAmount: row?.maxWithdrawAmount
    }));
    return { code: '00000', data: rows };
  }

  normalizePosition(row) {
    const amount = Number(row?.positionAmt);
    const sideRaw = String(row?.positionSide ?? '').toUpperCase();
    let holdSide = null;
    if (sideRaw === 'LONG') holdSide = 'long';
    else if (sideRaw === 'SHORT') holdSide = 'short';
    else if (amount > 0) holdSide = 'long';
    else if (amount < 0) holdSide = 'short';

    return {
      symbol: row?.symbol,
      holdSide,
      positionSide: holdSide,
      posMode: sideRaw && sideRaw !== 'BOTH' ? 'hedge' : 'one_way',
      marginMode: String(row?.marginType ?? 'isolated').toLowerCase(),
      marginCoin: row?.marginAsset ?? 'USDT',
      available: Math.abs(amount),
      availableSize: Math.abs(amount),
      totalSize: Math.abs(amount),
      openSize: Math.abs(amount),
      positionSize: Math.abs(amount),
      openPriceAvg: row?.entryPrice,
      avgOpenPrice: row?.entryPrice,
      averageOpenPrice: row?.entryPrice,
      openPrice: row?.entryPrice,
      markPrice: row?.markPrice,
      unrealizedPL: row?.unRealizedProfit,
      upl: row?.unRealizedProfit,
      isolatedMargin: row?.isolatedMargin
    };
  }

  async getAllPositions() {
    const res = await this.rest.request('GET', '/fapi/v2/positionRisk', { auth: true });
    return {
      code: '00000',
      data: (Array.isArray(res) ? res : []).map((row) => this.normalizePosition(row))
    };
  }

  async getSinglePosition({ symbol }) {
    const res = await this.getAllPositions();
    return {
      code: '00000',
      data: (Array.isArray(res?.data) ? res.data : []).filter((row) => String(row?.symbol ?? '') === String(symbol ?? ''))
    };
  }

  normalizeClientOrderId(clientOid) {
    const raw = String(clientOid ?? '').trim();
    if (!raw) return undefined;
    return raw.replace(/[^\.A-Z:\/a-z0-9_-]/g, '').slice(0, 36) || undefined;
  }

  async closePositionMarket({ symbol, holdSide, size, clientOid }) {
    const side = String(holdSide || '').toLowerCase() === 'short' ? 'BUY' : 'SELL';
    const positionSide = this.positionMode === 'HEDGE'
      ? String(holdSide || '').toLowerCase() === 'short' ? 'SHORT' : 'LONG'
      : undefined;
    const normalizedClientOid = this.normalizeClientOrderId(clientOid);

    const res = await this.rest.request('POST', '/fapi/v1/order', {
      auth: true,
      body: {
        symbol,
        side,
        ...(positionSide ? { positionSide } : {}),
        ...(positionSide ? {} : { reduceOnly: 'true' }),
        type: 'MARKET',
        quantity: size,
        ...(normalizedClientOid ? { newClientOrderId: normalizedClientOid } : {}),
        newOrderRespType: 'RESULT'
      }
    });

    return {
      code: '00000',
      msg: 'OK',
      data: {
        orderId: res?.orderId,
        clientOid: res?.clientOrderId,
        status: res?.status,
        symbol: res?.symbol
      }
    };
  }
}