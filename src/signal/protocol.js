export const SIGNAL_VERSION = 1;

/**
 * Leader -> followers signal.
 *
 * This stays exchange-agnostic and maps cleanly to USDT-margined perpetual futures.
 */
export function makeOrderSignal({
  symbol,
  productType = 'USDT-M',
  marginMode = 'isolated',
  marginCoin = 'USDT',
  side,
  tradeSide,
  orderType,
  size,
  price,
  reduceOnly,
  clientOid,
  presetStopSurplusPrice,
  presetStopLossPrice
}) {
  return {
    v: SIGNAL_VERSION,
    type: 'order',
    ts: Date.now(),
    symbol,
    productType,
    marginMode,
    marginCoin,
    side,
    tradeSide,
    orderType,
    size,
    price,
    reduceOnly,
    clientOid,
    presetStopSurplusPrice,
    presetStopLossPrice
  };
}

export function isOrderSignal(obj) {
  return (
    obj &&
    obj.v === SIGNAL_VERSION &&
    obj.type === 'order' &&
    typeof obj.symbol === 'string' &&
    typeof obj.side === 'string' &&
    typeof obj.orderType === 'string' &&
    typeof obj.size !== 'undefined'
  );
}
