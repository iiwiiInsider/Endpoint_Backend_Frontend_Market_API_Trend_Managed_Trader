import 'dotenv/config';
import { spawn } from 'child_process';
import fs from 'fs';
import path from 'path';

const pidFile = path.resolve('.data', 'runAll.pid');
const pidSignature = 'binance-copytrade-usdm:runAll';
const autoOpenDashboard = !['0', 'false', 'no', 'off'].includes(String(process.env.OPEN_DASHBOARD_ON_START ?? 'true').toLowerCase());

let dashboardOpened = false;

let shuttingDown = false;

process.on('uncaughtException', (err) => {
  console.error('[runAll] uncaughtException:', err);
});
process.on('unhandledRejection', (reason) => {
  console.error('[runAll] unhandledRejection:', reason);
});

function writePidFile() {
  try {
    fs.mkdirSync(path.dirname(pidFile), { recursive: true });
    fs.writeFileSync(
      pidFile,
      JSON.stringify(
        {
          signature: pidSignature,
          pid: process.pid,
          startedAt: Date.now()
        },
        null,
        2
      )
    );
  } catch {
    // ignore
  }
}

function removePidFile() {
  try {
    if (fs.existsSync(pidFile)) fs.unlinkSync(pidFile);
  } catch {
    // ignore
  }
}

function commandExists(command) {
  const pathValue = String(process.env.PATH ?? '');
  const pathDirs = pathValue.split(path.delimiter).filter(Boolean);

  for (const dir of pathDirs) {
    const fullPath = path.join(dir, command);
    try {
      fs.accessSync(fullPath, fs.constants.X_OK);
      return true;
    } catch {
      // keep scanning
    }
  }

  return false;
}

function getOpenCommand(url) {
  if (process.platform === 'darwin') {
    return { command: 'open', args: [url] };
  }

  if (process.platform === 'win32') {
    return { command: 'cmd', args: ['/c', 'start', '', url] };
  }

  const candidates = [
    { command: 'xdg-open', args: [url] },
    { command: 'gio', args: ['open', url] },
    { command: 'sensible-browser', args: [url] },
    { command: 'firefox', args: [url] },
    { command: 'python3', args: ['-m', 'webbrowser', url] }
  ];

  return candidates.find((candidate) => commandExists(candidate.command)) ?? candidates[0];
}

function openDashboard(url) {
  if (!autoOpenDashboard || dashboardOpened || !url) return;

  const targetUrl = new URL(url);
  const dashboardToken = String(process.env.DASHBOARD_TOKEN ?? '').trim();
  if (dashboardToken) targetUrl.searchParams.set('token', dashboardToken);

  const openerCommand = getOpenCommand(targetUrl.toString());

  try {
    const opener = spawn(openerCommand.command, openerCommand.args, {
      detached: true,
      stdio: 'ignore'
    });
    opener.once('error', (err) => {
      dashboardOpened = false;
      console.warn(`[runAll] could not auto-open dashboard ${targetUrl}: ${String(err?.message ?? err)}`);
    });
    opener.unref();
    dashboardOpened = true;
    console.log(`[runAll] opened dashboard ${targetUrl}`);
  } catch (err) {
    console.warn(`[runAll] could not auto-open dashboard ${targetUrl}: ${String(err?.message ?? err)}`);
  }
}

function start(name, command, args, options = {}) {
  let restartCount = 0;
  let currentChild = null;
  const onLine = typeof options.onLine === 'function' ? options.onLine : null;

  function launch() {
    if (shuttingDown) return;

    const child = spawn(command, args, {
      stdio: ['ignore', 'pipe', 'pipe'],
      env: process.env
    });
    currentChild = child;

    const prefix = `[${name}] `;

    let stdoutCarry = '';
    let stderrCarry = '';

    const flush = (data, which) => {
      const isStdout = which === 'stdout';
      const carry = isStdout ? stdoutCarry : stderrCarry;
      const text = carry + String(data);
      const parts = text.split('\n');
      const lines = parts.slice(0, -1);
      const nextCarry = parts[parts.length - 1];

      for (const line of lines) {
        const out = `${prefix}${line}\n`;
        if (isStdout) process.stdout.write(out);
        else process.stderr.write(out);
        if (onLine) onLine(line, which);
      }

      if (isStdout) stdoutCarry = nextCarry;
      else stderrCarry = nextCarry;
    };

    child.stdout.on('data', (buf) => flush(buf, 'stdout'));
    child.stderr.on('data', (buf) => flush(buf, 'stderr'));

    child.on('exit', (code, signal) => {
      const msg = signal ? `signal ${signal}` : `code ${code}`;
      console.log(`${prefix}exited (${msg})`);

      if (shuttingDown) return;

      // Exponential backoff: 2s, 4s, 8s … capped at 30s
      const delay = Math.min(2000 * Math.pow(2, Math.min(restartCount, 4)), 30000);
      restartCount += 1;
      console.log(`${prefix}restarting in ${delay / 1000}s (attempt #${restartCount})…`);
      setTimeout(launch, delay);
    });

    return child;
  }

  launch();

  // Return a handle for the shutdown hook
  return {
    kill(sig) {
      shuttingDown = true;
      if (currentChild) {
        try { currentChild.kill(sig); } catch { /* ignore */ }
      }
    }
  };
}

console.log('[runAll] starting signal server + strategy relay + follower monitor');
console.log('[runAll] stop with Ctrl+C');

writePidFile();

const procs = [
  start('server', 'node', ['src/server/signalServer.js'], {
    onLine(line) {
      const match = String(line).match(/listening\s+(http:\/\/\S+)/i);
      if (match?.[1]) openDashboard(match[1]);
    }
  }),
  start('leader', 'node', ['src/leader/trendLeader.js']),
  start('follower', 'node', ['src/follower/followerAgent.js'])
];

function shutdown() {
  shuttingDown = true;
  for (const p of procs) {
    try {
      p.kill('SIGINT');
    } catch {
      // ignore
    }
  }
  removePidFile();
  setTimeout(() => process.exit(0), 300);
}

process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

process.on('exit', () => {
  removePidFile();
});
