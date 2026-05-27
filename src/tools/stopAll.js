import fs from 'fs';
import path from 'path';

const pidFile = path.resolve('.data', 'runAll.pid');
const pidSignature = 'binance-copytrade-usdm:runAll';

function safeReadJson(filePath) {
  try {
    return JSON.parse(fs.readFileSync(filePath, 'utf8'));
  } catch {
    return null;
  }
}

function linuxCmdline(pid) {
  const cmdlinePath = `/proc/${pid}/cmdline`;
  try {
    if (!fs.existsSync(cmdlinePath)) return null;
    const buf = fs.readFileSync(cmdlinePath);
    return buf.toString('utf8').split('\0').filter(Boolean).join(' ');
  } catch {
    return null;
  }
}

function readPid() {
  if (!fs.existsSync(pidFile)) return null;
  try {
    const data = safeReadJson(pidFile);
    if (!data) return null;
    // Backward compat: older pid files didn't have a signature.
    if (data.signature !== undefined && data.signature !== pidSignature) return null;
    const pid = Number(data?.pid);
    return Number.isFinite(pid) ? pid : null;
  } catch {
    return null;
  }
}

function removePidFile() {
  try {
    if (fs.existsSync(pidFile)) fs.unlinkSync(pidFile);
  } catch {
    // ignore
  }
}

function listProcPids() {
  try {
    return fs
      .readdirSync('/proc', { withFileTypes: true })
      .filter((d) => d.isDirectory() && /^\d+$/.test(d.name))
      .map((d) => Number(d.name))
      .filter((n) => Number.isFinite(n) && n > 1);
  } catch {
    return [];
  }
}

function looksLikeOurProcess(cmdline) {
  if (!cmdline) return false;
  return (
    cmdline.includes('src/tools/runAll.js') ||
    cmdline.includes('src/server/signalServer.js') ||
    cmdline.includes('src/leader/trendLeader.js') ||
    cmdline.includes('src/follower/followerAgent.js')
  );
}

function stopAllMatchingProcesses() {
  // Linux-only fallback: find stray processes when pid file is missing/stale.
  const pids = listProcPids();
  let stopped = 0;
  for (const p of pids) {
    const cmd = linuxCmdline(p);
    if (!looksLikeOurProcess(cmd)) continue;
    try {
      process.kill(p, 'SIGINT');
      stopped++;
    } catch {
      // ignore
    }
  }
  return stopped;
}

const pid = readPid();
if (!pid) {
  console.log('[stop] no running pid found (.data/runAll.pid missing)');
  const stopped = stopAllMatchingProcesses();
  if (stopped > 0) console.log(`[stop] sent SIGINT to ${stopped} process(es) found via /proc scan`);
  process.exit(0);
}

// Safety guard (Linux only): refuse to kill a PID that doesn't look like our runner.
const cmd = linuxCmdline(pid);
if (cmd && !cmd.includes('src/tools/runAll.js')) {
  console.log(`[stop] refusing to stop pid ${pid} (unexpected process): ${cmd}`);
  console.log('[stop] delete .data/runAll.pid if this is stale, then retry');
  const stopped = stopAllMatchingProcesses();
  if (stopped > 0) console.log(`[stop] sent SIGINT to ${stopped} process(es) found via /proc scan`);
  process.exit(0);
}

try {
  // SIGINT matches the Ctrl+C behavior used by runAll shutdown.
  process.kill(pid, 'SIGINT');
  console.log(`[stop] sent SIGINT to pid ${pid}`);
} catch (e) {
  console.log(`[stop] could not signal pid ${pid}: ${String(e?.message ?? e)}`);
}

// If it was already dead, remove pid file.
removePidFile();

// Best-effort cleanup: stop any additional stray stack processes.
const stoppedExtra = stopAllMatchingProcesses();
if (stoppedExtra > 0) console.log(`[stop] also sent SIGINT to ${stoppedExtra} extra process(es)`);
