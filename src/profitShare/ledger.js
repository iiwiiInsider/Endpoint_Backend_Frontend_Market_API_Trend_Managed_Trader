import fs from 'fs';
import path from 'path';

const defaultPath = path.resolve('.data', 'ledger.json');

export function loadLedger(filePath = defaultPath) {
  if (!fs.existsSync(filePath)) return { followers: {} };
  return JSON.parse(fs.readFileSync(filePath, 'utf8'));
}

export function saveLedger(ledger, filePath = defaultPath) {
  fs.mkdirSync(path.dirname(filePath), { recursive: true });
  fs.writeFileSync(filePath, JSON.stringify(ledger, null, 2));
}

export function recordEquitySnapshot(ledger, followerId, { ts = Date.now(), equity }) {
  if (!ledger.followers[followerId]) ledger.followers[followerId] = { hwm: equity, snapshots: [] };
  const f = ledger.followers[followerId];
  f.snapshots.push({ ts, equity });
  if (equity > f.hwm) f.hwm = equity;
}
