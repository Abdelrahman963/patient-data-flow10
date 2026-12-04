// Keeps the server alive: restarts it after a crash or if it stops answering (hang). Logs to logs\server.log
const { spawn } = require('child_process'), fs = require('fs'), path = require('path'), http = require('http');
const L = path.join(__dirname, 'logs'); fs.mkdirSync(L, { recursive: true });
const LF = path.join(L, 'server.log');
const out = s => { try { if (fs.existsSync(LF) && fs.statSync(LF).size > 5e6) fs.renameSync(LF, LF + '.old'); fs.appendFileSync(LF, s); } catch {} };
let cfg = {}; try { cfg = JSON.parse(fs.readFileSync(path.join(__dirname, 'config.json'), 'utf8')); } catch {}
const PORT = process.env.PORT || cfg.port || 3000;
let child = null, crashes = [], misses = 0, stopping = false;
function start() {
  child = spawn(process.execPath, [path.join(__dirname, 'server.js')], { cwd: __dirname, env: process.env });
  out(`\n[${new Date().toISOString()}] supervisor: starting server (pid ${child.pid})\n`);
  child.stdout.on('data', d => out(d)); child.stderr.on('data', d => out(d));
  child.on('exit', (code, sig) => {
    out(`\n[${new Date().toISOString()}] supervisor: server stopped (code ${code}, signal ${sig})\n`); if (stopping) return;
    const now = Date.now(); crashes = crashes.filter(t => now - t < 60000); crashes.push(now); misses = 0;
    setTimeout(start, crashes.length > 5 ? 30000 : 3000);                       // back off if it keeps crashing
  });
}
setInterval(() => {                                                              // watchdog: is the server answering?
  const r = http.get({ host: '127.0.0.1', port: PORT, path: '/api/health', timeout: 5000 }, res => { res.resume(); misses = 0; });
  r.on('timeout', () => r.destroy()); r.on('error', () => { if (++misses >= 3 && child) { out(`\n[${new Date().toISOString()}] supervisor: server not responding - restarting\n`); misses = 0; try { child.kill('SIGKILL'); } catch {} } });
}, 30000);
['SIGINT', 'SIGTERM'].forEach(s => process.on(s, () => { stopping = true; try { child.kill(s); } catch {} setTimeout(() => process.exit(0), 1500); }));
start();
