function getArg(name, fallback = undefined) {
  const idx = process.argv.indexOf(`--${name}`);
  if (idx === -1) return fallback;
  return process.argv[idx + 1] ?? fallback;
}

const startEquity = Number(getArg('startEquity'));
const endEquity = Number(getArg('endEquity'));
const hwm = Number(getArg('hwm', String(startEquity)));
const rate = Number(getArg('rate', '0.30'));

if (![startEquity, endEquity, hwm, rate].every(Number.isFinite)) {
  console.error('Usage: --startEquity N --endEquity N [--hwm N] [--rate 0.30]');
  process.exit(1);
}

// High-water mark performance fee:
// profitAboveHwm = max(0, endEquity - max(hwm, startEquity))
// fee = profitAboveHwm * rate
const baseline = Math.max(hwm, startEquity);
const profitAboveHwm = Math.max(0, endEquity - baseline);
const fee = profitAboveHwm * rate;
const newHwm = Math.max(hwm, endEquity);

console.log(
  JSON.stringify(
    {
      startEquity,
      endEquity,
      previousHwm: hwm,
      baseline,
      profitAboveHwm,
      rate,
      performanceFee: fee,
      newHwm
    },
    null,
    2
  )
);
