import WebSocket from 'ws';
import { makeOrderSignal } from '../signal/protocol.js';

function getArg(name, fallback = undefined) {
  const idx = process.argv.indexOf(`--${name}`);
  if (idx === -1) return fallback;
  return process.argv[idx + 1] ?? fallback;
}

const wsUrl = getArg('ws', 'ws://localhost:8787');
const token = getArg('token');

if (!token) {
  console.error('Missing --token');
  process.exit(1);
}

const symbol = getArg('symbol');
const side = getArg('side');
const tradeSide = getArg('tradeSide', undefined);
const orderType = getArg('orderType', 'market');
const size = getArg('size');
const price = getArg('price', undefined);

if (!symbol || !side || !size) {
  console.error('Required: --symbol, --side, --size');
  process.exit(1);
}

const signal = makeOrderSignal({
  symbol,
  side,
  tradeSide,
  orderType,
  size,
  price
});

const ws = new WebSocket(wsUrl);
ws.on('open', () => {
  ws.send(JSON.stringify({ type: 'auth', role: 'leader', token }));
  ws.send(JSON.stringify({ type: 'signal', data: signal }));
  setTimeout(() => ws.close(), 250);
});
ws.on('message', (m) => console.log('[server]', String(m)));
ws.on('error', (e) => {
  console.error(e);
  process.exit(1);
});
