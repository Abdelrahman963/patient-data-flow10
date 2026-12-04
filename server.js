// Patient Data Flow - department LAN server v3.8 (no npm packages needed, Node.js 18+)
const http = require('http'), fs = require('fs'), path = require('path'), crypto = require('crypto'), os = require('os'), net = require('net'), tls = require('tls'), cp = require('child_process');
const Reports = require('./reports.js');
const VERSION = '3.10.0';
const rj = (f, d) => { try { return JSON.parse(fs.readFileSync(f, 'utf8')); } catch { return d; } };
const wj = (f, o) => { fs.writeFileSync(f + '.tmp', JSON.stringify(o)); fs.renameSync(f + '.tmp', f); };   // atomic write
const log = (...a) => console.log(new Date().toLocaleString(), ...a);
const CFG = path.join(__dirname, 'config.json');
const MAIL0 = { enabled: false, from: '', pass: '', host: 'smtp.gmail.com', port: 465, secure: true, recipients: [], weekly: { on: true, day: 6, hour: 8 }, monthly: { on: false, day: 1, hour: 8 } };
let cfg = { port: 3000, backupDir: '', licenseUrl: '', graceDays: 7, licenseCheckSeconds: 300, backupEveryMinutes: 60, backupKeep: 100, timeSource: 'server', browserPath: '', ...rj(CFG, {}) };
cfg.mail = { ...MAIL0, ...(cfg.mail || {}), weekly: { ...MAIL0.weekly, ...((cfg.mail || {}).weekly || {}) }, monthly: { ...MAIL0.monthly, ...((cfg.mail || {}).monthly || {}) } };
const PORT = process.env.PORT || cfg.port, D = process.env.DATA_DIR || path.join(__dirname, 'data');
fs.mkdirSync(D, { recursive: true });
const STF = path.join(D, 'settings.json');        // settings changed from the program live here (inside the data folder): they survive restarts AND upgrades of the program folder
const DYN = ['timeSource', 'backupDir', 'backupEveryMinutes', 'backupKeep', 'mail', 'backupPassword'];
function saveSettings() { const o = {}; for (const k of DYN) o[k] = cfg[k]; try { if (fs.existsSync(STF)) fs.copyFileSync(STF, STF + '.prev'); wj(STF, o); } catch (e) { log('could not save settings', e.message); } }
cfg.backupPassword = cfg.backupPassword || '';
{ const sv = rj(STF, null) || rj(STF + '.prev', null);
  if (sv) { for (const k of DYN) if (sv[k] !== undefined) cfg[k] = k === 'mail' ? { ...cfg.mail, ...sv.mail, weekly: { ...cfg.mail.weekly, ...((sv.mail || {}).weekly || {}) }, monthly: { ...cfg.mail.monthly, ...((sv.mail || {}).monthly || {}) } } : sv[k]; }
  else saveSettings(); }
const SF = path.join(D, 'state.json'), LF = path.join(D, 'license.json'), AF = path.join(D, 'auth.json'), TF = path.join(D, 'status.json');
const bdir = () => cfg.backupDir || path.join(D, 'backups'), RE = /^Patient_Data_Flow_Backup_[\w\-]+\.json$/;
const sha = (b, alg = 'sha256') => crypto.createHash(alg).update(b).digest('hex');
const seal = e => sha(e.p + '|' + [e.seq, e.time, e.cat, e.action, e.pid, e.detail, e.actor].join('|'));
const stamp = (d = new Date()) => { const p = n => String(n).padStart(2, '0'); return `${d.getFullYear()}-${p(d.getMonth() + 1)}-${p(d.getDate())}_${p(d.getHours())}-${p(d.getMinutes())}-${p(d.getSeconds())}`; };
const newDb = () => ({ patients: [], staff: [], consultants: [], notifications: [], trash: [], audit: [], seq: 0, theme: 'light', limits: {} });
const KS = ['patients', 'staff', 'consultants', 'notifications', 'trash'];

/* ---------- status (backup / mail results) ---------- */
let status = { startedAt: new Date().toISOString(), backup: { time: '', ok: null, file: '', error: '' }, mail: { last: null, sent: {}, lastTry: 0 }, ...rj(TF, {}) };
status.startedAt = new Date().toISOString(); status.mail = status.mail || { sent: {} }; status.mail.sent = status.mail.sent || {};
const saveStatus = () => { try { wj(TF, status); } catch {} };

/* ---------- state with crash recovery ---------- */
function listBackups() {
  try { return fs.readdirSync(bdir()).filter(f => RE.test(f)).map(f => { const s = fs.statSync(path.join(bdir(), f)); return { file: f, size: s.size, time: s.mtime.toISOString() }; }).sort((a, b) => b.file.localeCompare(a.file)); }
  catch { return []; }
}
function loadState() {
  for (const f of [SF, SF + '.prev']) {
    try { const o = JSON.parse(fs.readFileSync(f, 'utf8')); if (o && 'ver' in o) { if (f !== SF) log('RECOVERY: main data file was damaged - restored the previous saved copy.'); return o; } } catch {}
  }
  for (const b of listBackups()) {
    try { const db = JSON.parse(fs.readFileSync(path.join(bdir(), b.file), 'utf8')); if (!db.patients) continue; delete db._settings; log('RECOVERY: data file missing/damaged - restored from backup ' + b.file); return { ver: 1, db, sec: '' }; } catch {}
  }
  return { ver: 0, db: null };
}
let st = loadState(); st.db = st.db || newDb(); st.db.trash = st.db.trash || []; st.db.limits = st.db.limits || {};
const changes = [];                                                           // recent change log for delta sync
function persist() { try { if (fs.existsSync(SF)) fs.copyFileSync(SF, SF + '.prev'); } catch {} st.savedAt = new Date().toISOString(); wj(SF, st); }
function commit(ch) { st.ver++; ch.ver = st.ver; changes.push(ch); if (changes.length > 800) changes.shift(); persist(); return ch; }
function srvLog(action, detail, cat = 'System', actor = 'System') {
  const db = st.db; db.seq = db.seq || 0; db.audit = db.audit || [];
  const e = { id: 'S' + Date.now().toString(36) + Math.random().toString(36).slice(2, 5), time: new Date().toISOString(), cat, action, pid: '', pname: '', detail, actor };
  e.seq = ++db.seq; e.p = (db.audit.find(x => x.h) || {}).h || ''; e.h = seal(e); db.audit.unshift(e); commit({ audit: [e] });
}

/* ---------- authentication (server side) ---------- */
let auth = rj(AF, null);
if (!auth) {                                                                   // migrate passwords from older versions
  auth = { admin: null, users: {} };
  if (st.sec) { try { const o = JSON.parse(st.sec); if (o.hash) auth.admin = { salt: o.salt, hash: o.hash, legacy: true }; for (const [id, u] of Object.entries(o.users || {})) auth.users[id] = { salt: u.salt, hash: u.hash, legacy: true }; } catch {} }
  delete st.sec; wj(AF, auth); persist();
}
const hashPw = pw => { const salt = crypto.randomBytes(16).toString('hex'); return { salt, hash: crypto.scryptSync(pw, salt, 32).toString('hex'), v: 2 }; };
function verifyPw(e, pw) {
  if (!e) return false;
  if (e.legacy) { let b = Buffer.from(e.salt + '|' + pw); for (let i = 0; i < 3000; i++) b = crypto.createHash('sha256').update(b).digest(); return b.toString('hex') === e.hash; }
  const h = crypto.scryptSync(pw, e.salt, 32); const x = Buffer.from(e.hash, 'hex'); return x.length === h.length && crypto.timingSafeEqual(h, x);
}
const SSF = path.join(D, 'sessions.json'), sess = new Map(Object.entries(rj(SSF, {}))), fails = {};   // sessions survive a server restart (stored by token hash)
let sessDirty = false; const saveSess = () => { if (!sessDirty) return; sessDirty = false; try { wj(SSF, Object.fromEntries(sess)); } catch {} }; setInterval(saveSess, 20000);
const idleMin = role => { const I = (st.db.limits || {})._idle || {}; const v = role === 'admin' ? I.admin : I.user; return v == null ? (role === 'admin' ? 15 : 30) : v; };
function getSess(req) {
  const t = req.headers['x-token'], k = t && sha(String(t)), s = k && sess.get(k); if (!s) return null;
  const lim = idleMin(s.role); if (lim > 0 && Date.now() - s.last > lim * 60000) { sess.delete(k); sessDirty = true; return null; }
  s.key = k; return s;
}
function newSess(role, name, staffId) { const t = crypto.randomBytes(24).toString('hex'); sess.set(sha(t), { role, name, staffId, last: Date.now() }); sessDirty = true; saveSess(); return t; }
const actorOf = s => s.role === 'admin' ? 'Administrator' : s.name;
function tryLogin(req, target, ok) {
  const k = (req.socket.remoteAddress || '') + '|' + target, f = fails[k] = fails[k] || { n: 0, lock: 0 };
  if (f.lock > Date.now()) return 'locked';
  if (ok) { delete fails[k]; return 'ok'; }
  f.n++; if (f.n >= 5) { f.lock = Date.now() + 5 * 60000; f.n = 0; } return 'bad';
}
const pwIds = () => Object.keys(auth.users);

/* ---------- settings inside backups (secrets are encrypted with the backup password) ---------- */
function encrypt(text, pw) { const salt = crypto.randomBytes(16), iv = crypto.randomBytes(12), key = crypto.scryptSync(pw, salt, 32), c = crypto.createCipheriv('aes-256-gcm', key, iv), data = Buffer.concat([c.update(text, 'utf8'), c.final()]); return { alg: 'aes-256-gcm+scrypt', salt: salt.toString('base64'), iv: iv.toString('base64'), tag: c.getAuthTag().toString('base64'), data: data.toString('base64') }; }
function decrypt(o, pw) { const key = crypto.scryptSync(pw, Buffer.from(o.salt, 'base64'), 32), d = crypto.createDecipheriv('aes-256-gcm', key, Buffer.from(o.iv, 'base64')); d.setAuthTag(Buffer.from(o.tag, 'base64')); return JSON.parse(Buffer.concat([d.update(Buffer.from(o.data, 'base64')), d.final()]).toString('utf8')); }
function exportSettings() {
  const m = cfg.mail, o = { v: 1, public: { timeSource: cfg.timeSource, backupEveryMinutes: cfg.backupEveryMinutes, backupKeep: cfg.backupKeep, mail: { enabled: m.enabled, from: m.from, recipients: m.recipients, weekly: m.weekly, monthly: m.monthly, host: m.host, port: m.port, secure: m.secure } } };
  if (cfg.backupPassword) o.secrets = encrypt(JSON.stringify({ mailPass: m.pass, auth }), cfg.backupPassword);   // passwords & Gmail app password: never stored in clear
  return o;
}
function applyPublic(p) { if (!p) return; if (['server', 'device'].includes(p.timeSource)) cfg.timeSource = p.timeSource; if (p.backupEveryMinutes >= 5) cfg.backupEveryMinutes = p.backupEveryMinutes; if (p.backupKeep >= 5) cfg.backupKeep = p.backupKeep; if (p.mail) { const m = cfg.mail, x = p.mail; ['enabled', 'from', 'recipients', 'weekly', 'monthly', 'host', 'port', 'secure'].forEach(k => { if (x[k] !== undefined) m[k] = x[k]; }); } }

/* ---------- backups (timestamped, verified, restorable) ---------- */
let lastBackupVer = -1, lastBackupAt = 0, infoCache = {};
function backupInfo(file) {
  const fp = path.join(bdir(), file), s = fs.statSync(fp), c = infoCache[file];
  if (c && c.m === s.mtimeMs) return c.i;
  let i; try { const db = JSON.parse(fs.readFileSync(fp, 'utf8')); i = db && Array.isArray(db.patients) && Array.isArray(db.staff) ? { ok: true, patients: db.patients.length, staff: db.staff.length, audit: (db.audit || []).length, trash: (db.trash || []).length, settings: !!db._settings, protectedSecrets: !!(db._settings && db._settings.secrets) } : { ok: false, error: 'not a valid backup' }; } catch (e) { i = { ok: false, error: 'unreadable file' }; }
  infoCache[file] = { m: s.mtimeMs, i }; return i;
}
function runBackup(force, tag = '') {
  if (!force && st.ver === lastBackupVer) return { ok: true, skipped: true };
  try {
    fs.mkdirSync(bdir(), { recursive: true });
    const name = `Patient_Data_Flow_Backup_${stamp()}${tag}.json`, fp = path.join(bdir(), name);
    fs.writeFileSync(fp, JSON.stringify({ ...st.db, _settings: exportSettings() }, null, 2));
    const chk = JSON.parse(fs.readFileSync(fp, 'utf8')); if (!Array.isArray(chk.patients) || chk.patients.length !== st.db.patients.length) throw new Error('verification of the written file failed');
    lastBackupVer = st.ver; lastBackupAt = Date.now();
    listBackups().slice(Math.max(5, cfg.backupKeep)).forEach(x => { try { fs.unlinkSync(path.join(bdir(), x.file)); } catch {} });
    status.backup = { time: new Date().toISOString(), ok: true, file: name, error: '' }; saveStatus(); return { ok: true, file: name };
  } catch (e) {
    const was = status.backup.ok === false; status.backup = { time: new Date().toISOString(), ok: false, file: '', error: String(e.message || e) }; saveStatus();
    log('BACKUP FAILED:', status.backup.error); if (!was) notifyBackupFailure(status.backup.error); return { ok: false, error: status.backup.error };
  }
}
function restoreDb(db, label, actor, o) {
  o = o || {}; if (!db || !Array.isArray(db.patients) || !Array.isArray(db.staff)) return { ok: false, error: 'invalid backup (patients/staff missing)' };
  const S = db._settings; delete db._settings; let secrets = null;
  if (o.applySettings && S && S.secrets) {
    if (!o.password) return { ok: false, needPassword: true, error: 'This backup contains protected settings. Enter the backup password, or untick "restore settings".' };
    try { secrets = decrypt(S.secrets, String(o.password)); } catch { return { ok: false, error: 'Wrong backup password.' }; }
  }
  runBackup(true, '_before-restore');
  db.trash = db.trash || []; db.limits = db.limits || {}; db.audit = db.audit || []; db.seq = db.seq || 0; st.db = db;
  if (o.applySettings && S) { applyPublic(S.public); if (secrets) { if (secrets.mailPass !== undefined) cfg.mail.pass = secrets.mailPass; if (secrets.auth) { auth = secrets.auth; wj(AF, auth); } } saveSettings(); }
  changes.length = 0; srvLog('Data restored from backup', label + (o.applySettings && S ? ' (settings' + (secrets ? ' and passwords' : '') + ' restored)' : ''), 'System', actor || 'Administrator'); changes.length = 0; lastBackupVer = -1; runBackup(true, '_restored'); return { ok: true, settings: !!(o.applySettings && S), passwords: !!secrets };
}
function restoreFrom(file, actor, o) {
  if (!RE.test(file || '') || file !== path.basename(file)) return { ok: false, error: 'invalid file name' };
  let db; try { db = JSON.parse(fs.readFileSync(path.join(bdir(), file), 'utf8')); } catch { return { ok: false, error: 'unreadable backup' }; }
  return restoreDb(db, file, actor, o);
}

/* ---------- remote license control ---------- */
let lic = rj(LF, { first: new Date().toISOString() });
async function checkLicense() {
  if (!cfg.licenseUrl) return;
  try {
    const r = await fetch(cfg.licenseUrl + (cfg.licenseUrl.includes('?') ? '&' : '?') + 't=' + Date.now(), { cache: 'no-store' }); if (!r.ok) throw 0;
    const j = await r.json(); lic = { ...lic, lastOk: new Date().toISOString(), revoked: j.active === false, msg: j.message || '', expires: j.expires || '' };
    wj(LF, lic); log('license check OK', lic.revoked ? '(TERMINATED)' : '');
  } catch { log('license check failed (offline?)'); }
}
function locked() {
  if (!cfg.licenseUrl) return '';
  if (lic.revoked) return lic.msg || 'This license has been terminated by the administrator.';
  if (lic.expires && new Date(lic.expires + 'T23:59:59') < new Date()) return 'This license expired on ' + lic.expires + '.';
  if (Date.now() - new Date(lic.lastOk || lic.first) > cfg.graceDays * 864e5) return `License could not be verified for more than ${cfg.graceDays} days.`;
  return '';
}

/* ---------- merge a client's changes (record level + conflict detection) ---------- */
function apply(d, meta) {
  const db = st.db, conf = [], ch = {};
  for (const k of KS) {
    const c = d[k]; if (!c) continue; db[k] = db[k] || []; const out = ch[k] = { set: [], del: [] };
    if (c.del && c.del.length) { db[k] = db[k].filter(x => !c.del.includes(x.id)); out.del = c.del.slice(); }
    for (const o of c.set || []) {
      if (k === 'notifications' && o.key && db[k].some(x => x.key === o.key && x.id !== o.id)) continue;
      const i = db[k].findIndex(x => x.id === o.id);
      if (k === 'patients') {
        const ex = i < 0 ? null : db[k][i], forced = (meta.force || []).includes(o.id);
        if (!forced) {
          if (ex && (ex._v || 0) !== (o._v || 0)) { conf.push({ id: o.id, type: 'changed', by: ex._by || '', at: ex._at || '' }); continue; }
          if (!ex && o._v) { conf.push({ id: o.id, type: 'deleted' }); continue; }
        }
        o._v = (ex ? ex._v || 0 : 0) + 1; o._by = meta.user || ''; o._at = new Date().toISOString();
      }
      i < 0 ? db[k].unshift(o) : (db[k][i] = o); out.set.push(o);
    }
    if (!out.set.length && !out.del.length) delete ch[k];
  }
  if (d.limits) { db.limits = d.limits; ch.limits = d.limits; }
  const au = []; for (const e of [...(d.audit || [])].reverse()) { e.actor = meta.actor; e.seq = ++db.seq; e.p = (db.audit.find(x => x.h) || {}).h || ''; e.h = seal(e); db.audit.unshift(e); au.unshift(e); }
  if (au.length) ch.audit = au;
  return { conf, ch };
}
function since(n) { if (n === st.ver) return { changes: [] }; if (n > st.ver || !changes.length || changes[0].ver > n + 1) return { needFull: true }; return { changes: changes.filter(c => c.ver > n) }; }

/* ---------- who has which case open ---------- */
const pres = new Map();
function presenceFor(cid) { const t = Date.now(), out = []; for (const [k, v] of pres) { if (t - v.t > 8000) { pres.delete(k); continue; } if (k !== cid && v.patient) out.push({ patient: v.patient, user: v.user, mode: v.mode }); } return out; }

/* ---------- e-mail (SMTP, no packages) + reports ---------- */
function smtpSend(o) {
  return new Promise((resolve, reject) => {
    const sock = o.secure ? tls.connect({ host: o.host, port: o.port, servername: o.host }) : net.connect({ host: o.host, port: o.port });
    let buf = '', wait = null, done = false;
    const fail = e => { if (done) return; done = true; try { sock.destroy(); } catch {} reject(e); };
    sock.setTimeout(30000, () => fail(new Error('SMTP timeout (no internet?)'))); sock.on('error', fail);
    sock.on('data', d => { buf += d.toString('utf8'); if (wait) { const m = buf.match(/(^|\r\n)(\d{3}) [^\r\n]*\r\n$/); if (m) { const r = buf; buf = ''; const w = wait; wait = null; w(r); } } });
    const read = () => new Promise(res => { wait = res; const m = buf.match(/(^|\r\n)(\d{3}) [^\r\n]*\r\n$/); if (m) { const r = buf; buf = ''; wait = null; res(r); } });
    const cmd = async (c, ok) => { if (c !== null) sock.write(c + '\r\n'); const r = await read(); if (!r.startsWith(String(ok))) throw new Error('SMTP: ' + r.trim().slice(0, 160)); return r; };
    const b64 = s => Buffer.from(s).toString('base64'), wrap = s => s.replace(/.{1,76}/g, '$&\r\n');
    (async () => {
      await cmd(null, 220); await cmd('EHLO patientdataflow', 250);
      if (o.pass) await cmd('AUTH PLAIN ' + b64('\0' + o.user + '\0' + o.pass), 235);
      await cmd(`MAIL FROM:<${o.from}>`, 250); for (const t of o.to) await cmd(`RCPT TO:<${t}>`, 250); await cmd('DATA', 354);
      const B = '=_pdf_' + crypto.randomBytes(8).toString('hex');
      let m = `From: Patient Data Flow <${o.from}>\r\nTo: ${o.to.join(', ')}\r\nSubject: =?UTF-8?B?${b64(o.subject)}?=\r\nDate: ${new Date().toUTCString()}\r\nMIME-Version: 1.0\r\nContent-Type: multipart/mixed; boundary="${B}"\r\n\r\n--${B}\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Transfer-Encoding: base64\r\n\r\n${wrap(b64(o.text))}`;
      for (const a of o.attachments || []) m += `--${B}\r\nContent-Type: ${a.type}; name="${a.name}"\r\nContent-Disposition: attachment; filename="${a.name}"\r\nContent-Transfer-Encoding: base64\r\n\r\n${wrap(Buffer.from(a.data).toString('base64'))}`;
      m += `--${B}--\r\n`; sock.write(m.replace(/^\./gm, '..') + '.\r\n'); const r = await read(); if (!r.startsWith('250')) throw new Error('SMTP: ' + r.trim().slice(0, 160));
      sock.write('QUIT\r\n'); done = true; sock.end(); resolve(true);
    })().catch(fail);
  });
}
function findBrowser() {
  const c = [cfg.browserPath, process.env.CHROME_PATH, 'C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe', 'C:\\Program Files\\Microsoft\\Edge\\Application\\msedge.exe', 'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe', 'C:\\Program Files (x86)\\Google\\Chrome\\Application\\chrome.exe', '/usr/bin/google-chrome', '/usr/bin/chromium', '/usr/bin/chromium-browser'].filter(Boolean);
  return c.find(p => { try { return fs.existsSync(p); } catch { return false; } }) || '';
}
function htmlToPdf(html) {
  return new Promise(res => {
    const b = findBrowser(); if (!b) return res(null);
    const dir = path.join(D, 'tmp'); fs.mkdirSync(dir, { recursive: true }); const h = path.join(dir, 'r' + Date.now() + '.html'), p = h.replace('.html', '.pdf'); fs.writeFileSync(h, html);
    cp.execFile(b, ['--headless=new', '--disable-gpu', '--no-sandbox', '--no-pdf-header-footer', '--print-to-pdf=' + p, 'file:///' + h.replace(/\\/g, '/')], { timeout: 45000 }, () => { let out = null; try { out = fs.readFileSync(p); } catch {} try { fs.unlinkSync(h); fs.unlinkSync(p); } catch {} res(out); });
  });
}
async function makeReport(type, from, to, by) {
  const M = Reports.build(st.db, { type, from, to, now: Date.now(), by }), per = `${new Date(M.from).toISOString().slice(0, 10)}_${new Date(M.to - 1).toISOString().slice(0, 10)}`;
  const att = [{ name: `${type === 'weekly' ? 'Weekly' : 'Monthly'}_Report_${per}.xlsx`, type: 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet', data: Reports.toXlsx(M) }];
  const pdf = await htmlToPdf(Reports.toHtml(M)); if (pdf) att.push({ name: `${type === 'weekly' ? 'Weekly' : 'Monthly'}_Report_${per}.pdf`, type: 'application/pdf', data: pdf });
  return { M, att, hasPdf: !!pdf };
}
async function sendMail(subject, text, att, to) {
  const m = cfg.mail; if (!m.from || !m.pass) throw new Error('Gmail address / app password not configured');
  const rcp = to || m.recipients; if (!rcp.length) throw new Error('No recipients configured');
  await smtpSend({ host: m.host, port: m.port, secure: m.secure, user: m.from, pass: m.pass, from: m.from, to: rcp, subject, text, attachments: att });
}
async function sendReportNow(type, slot, manual) {
  const pe = Reports.period(type, Date.now(), 'last');
  try {
    const { M, att, hasPdf } = await makeReport(type, pe.from, pe.to, 'Scheduled report');
    await sendMail(`Patient Data Flow – ${type === 'weekly' ? 'Weekly' : 'Monthly'} report (${new Date(M.from).toLocaleDateString('en-GB')} – ${new Date(M.to - 1).toLocaleDateString('en-GB')})`, `Automatic ${type} report from Patient Data Flow.\r\n\r\nNew patients: ${M.counts.registered}\r\nTreatment started: ${M.counts.started}\r\nOverdue now: ${M.overdue.length}\r\n${hasPdf ? '' : '\r\n(PDF could not be generated on the server - Excel attached.)'}`, att);
    status.mail.last = { time: new Date().toISOString(), ok: true, type, to: cfg.mail.recipients.length, pdf: hasPdf, manual: !!manual }; if (slot) status.mail.sent[slot] = 1; saveStatus(); log('report e-mailed:', type); return { ok: true, pdf: hasPdf };
  } catch (e) { status.mail.last = { time: new Date().toISOString(), ok: false, type, error: String(e.message || e), manual: !!manual }; saveStatus(); log('report e-mail failed:', e.message); return { ok: false, error: String(e.message || e) }; }
}
function schedTick() {
  const m = cfg.mail; if (!m.enabled || !m.recipients.length) return; const n = new Date();
  for (const type of ['weekly', 'monthly']) {
    const s = m[type]; if (!s || !s.on) continue; if (type === 'weekly' ? n.getDay() !== s.day : n.getDate() !== s.day) continue; if (n.getHours() < s.hour) continue;
    const slot = `${type}:${n.getFullYear()}-${n.getMonth() + 1}-${n.getDate()}`; if (status.mail.sent[slot]) continue; if (Date.now() - (status.mail.lastTry || 0) < 10 * 60000) continue;
    status.mail.lastTry = Date.now(); const ks = Object.keys(status.mail.sent); if (ks.length > 60) delete status.mail.sent[ks[0]]; sendReportNow(type, slot);
  }
}
function notifyBackupFailure(err) { if (cfg.mail.enabled && cfg.mail.recipients.length) sendMail('⚠ Patient Data Flow – automatic backup FAILED', `The automatic backup failed on the server.\r\n\r\nError: ${err}\r\nTime: ${new Date().toLocaleString()}\r\n\r\nPlease check the backup folder / disk space.`, []).catch(() => {}); }

/* ---------- http ---------- */
const CORS = { 'access-control-allow-origin': '*', 'access-control-allow-headers': 'content-type,x-token', 'access-control-allow-methods': 'GET,POST,OPTIONS', 'access-control-max-age': '600' };   // lets the program FILE on other PCs talk to this server
const send = (res, code, o, type, extra) => { res.writeHead(code, { 'content-type': type || 'application/json', 'cache-control': 'no-store', ...CORS, ...(extra || {}) }); res.end(type ? o : JSON.stringify(o)); };
const emails = a => (Array.isArray(a) ? a : []).map(x => String(x).trim().toLowerCase()).filter(x => /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(x)).filter((x, i, l) => l.indexOf(x) === i);
function publicCfg() { const m = cfg.mail; return { version: VERSION, timeSource: cfg.timeSource, backup: { dir: bdir(), everyMin: cfg.backupEveryMinutes, keep: cfg.backupKeep }, mail: { enabled: m.enabled, from: m.from, hasPassword: !!m.pass, host: m.host, port: m.port, secure: m.secure, recipients: m.recipients, weekly: m.weekly, monthly: m.monthly }, license: !!cfg.licenseUrl, browser: !!findBrowser(), hasBackupPassword: !!cfg.backupPassword, settingsFile: STF }; }

http.createServer((req, res) => {
  if (req.method === 'OPTIONS') { res.writeHead(204, CORS); return res.end(); }
  const url = req.url.split('?')[0], qs = new URL(req.url, 'http://x').searchParams;
  if (req.method === 'GET' && (url === '/' || url === '/index.html')) return send(res, 200, fs.readFileSync(path.join(__dirname, 'app.html')), 'text/html; charset=utf-8');
  if (url === '/api/health') return send(res, 200, { ok: true, ver: st.ver, version: VERSION, uptime: Math.round(process.uptime()) });
  if (!url.startsWith('/api/')) return send(res, 404, { error: 'not found' });
  const why = locked(); if (why) return send(res, 403, { locked: true, reason: why });
  let body = ''; req.on('data', c => { body += c; if (body.length > 8e7) req.destroy(); });
  req.on('end', async () => {
    let b = {}; try { b = body ? JSON.parse(body) : {}; } catch {}
    try {
      const T = { now: Date.now(), timeSource: cfg.timeSource };
      /* --- public --- */
      if (url === '/api/public') return send(res, 200, { hasAdmin: !!auth.admin, staff: st.db.staff.filter(s => s.active).map(s => ({ id: s.id, name: s.name, hasPw: !!auth.users[s.id] })), ...T, version: VERSION });
      if (url === '/api/setup' && req.method === 'POST') {
        if (auth.admin) return send(res, 400, { ok: false, error: 'Administrator already exists' });
        if (String(b.password || '').length < 6) return send(res, 200, { ok: false, error: 'Password must be at least 6 characters' });
        auth.admin = hashPw(String(b.password)); wj(AF, auth); srvLog('Admin password set', 'Initial administrator setup', 'Security', 'Administrator');
        return send(res, 200, { ok: true, token: newSess('admin', 'Administrator'), role: 'admin', name: 'Administrator' });
      }
      if (url === '/api/login' && req.method === 'POST') {
        if (b.mode === 'admin') {
          const lk = tryLogin(req, 'admin', null); if (lk === 'locked') return send(res, 200, { ok: false, error: 'Too many attempts. Try again in 5 minutes.' });
          if (auth.admin && verifyPw(auth.admin, String(b.password || ''))) {
            tryLogin(req, 'admin', true); if (auth.admin.legacy) { auth.admin = hashPw(String(b.password)); wj(AF, auth); }
            srvLog('Admin login', 'Administrator signed in', 'Security', 'Administrator'); return send(res, 200, { ok: true, token: newSess('admin', 'Administrator'), role: 'admin', name: 'Administrator' });
          }
          const r = tryLogin(req, 'admin', false); srvLog('Failed admin login', 'Wrong administrator password', 'Security', 'System'); return send(res, 200, { ok: false, error: r === 'locked' ? 'Too many attempts. Try again in 5 minutes.' : 'Wrong password.' });
        }
        const s = st.db.staff.find(x => x.id === b.staffId && x.active); if (!s) return send(res, 200, { ok: false, error: 'Unknown user.' });
        const u = auth.users[s.id];
        if (u) {
          if (tryLogin(req, s.id, null) === 'locked') return send(res, 200, { ok: false, error: 'Too many attempts. Try again in 5 minutes.' });
          if (!b.password) return send(res, 200, { ok: false, needPw: true, error: 'Enter your password.' });
          if (!verifyPw(u, String(b.password))) { const r = tryLogin(req, s.id, false); srvLog('Failed user login', `${s.name}: wrong password`, 'Security', 'System'); return send(res, 200, { ok: false, error: r === 'locked' ? 'Too many attempts. Try again in 5 minutes.' : 'Wrong password.' }); }
          tryLogin(req, s.id, true); if (u.legacy) { auth.users[s.id] = hashPw(String(b.password)); wj(AF, auth); }
        }
        srvLog('User sign-in', s.name + ' signed in', 'Security', s.name); return send(res, 200, { ok: true, token: newSess('user', s.name, s.id), role: 'user', name: s.name });
      }
      /* --- everything below needs a valid session --- */
      const S = getSess(req); if (!S) return send(res, 401, { needAuth: true });
      const admin = S.role === 'admin', denyA = () => send(res, 403, { error: 'Administrator only' });
      if (url === '/api/logout') { sess.delete(S.key); sessDirty = true; saveSess(); srvLog(S.role === 'admin' ? 'Admin logout' : 'User sign-out', actorOf(S) + ' signed out', 'Security', actorOf(S)); return send(res, 200, { ok: true }); }
      if (url === '/api/touch') { S.last = Date.now(); sessDirty = true; return send(res, 200, { ok: true }); }
      if (url === '/api/state') return send(res, 200, { ver: st.ver, db: st.db, pw: pwIds(), ...T, version: VERSION });
      if (url === '/api/sync') {
        const cid = qs.get('cid') || ''; if (cid) pres.set(cid, { user: qs.get('u') || actorOf(S), patient: qs.get('open') || '', mode: qs.get('m') || 'view', t: Date.now() });
        const r = since(+qs.get('since') || 0), al = admin && status.backup.ok === false ? { backup: status.backup } : null;
        return send(res, 200, { ver: st.ver, ...r, presence: presenceFor(cid), pw: pwIds(), alert: al, ...T });
      }
      if (url === '/api/patch' && req.method === 'POST') {
        S.last = Date.now(); const d = b.diff || {};
        if (!admin && (d.staff || d.consultants || d.limits || d.trash || (d.patients && d.patients.del && d.patients.del.length))) return denyA();
        const { conf, ch } = apply(d, { user: S.name, actor: actorOf(S), force: b.force || [] });
        if (Object.keys(ch).length) commit(ch);
        return send(res, 200, { ver: st.ver, conflicts: conf, ...since(+b.since || 0), ...T });
      }
      /* --- administrator only --- */
      if (url.startsWith('/api/') && !admin) return denyA();
      if (url === '/api/admin/password' && req.method === 'POST') {
        if (!verifyPw(auth.admin, String(b.old || ''))) return send(res, 200, { ok: false, error: 'Current password is wrong.' });
        if (String(b.password || '').length < 6) return send(res, 200, { ok: false, error: 'Password must be at least 6 characters' });
        auth.admin = hashPw(String(b.password)); wj(AF, auth); srvLog('Admin password changed', 'Administrator password updated', 'Security', 'Administrator'); return send(res, 200, { ok: true });
      }
      if (url === '/api/user/password' && req.method === 'POST') {
        const s = st.db.staff.find(x => x.id === b.staffId); if (!s) return send(res, 200, { ok: false, error: 'Unknown staff member' });
        if (b.password) { if (String(b.password).length < 6) return send(res, 200, { ok: false, error: 'Password must be at least 6 characters' }); auth.users[s.id] = hashPw(String(b.password)); srvLog('User password set', 'Login password set for ' + s.name, 'Security', 'Administrator'); }
        else { delete auth.users[s.id]; srvLog('User password removed', 'Login password removed for ' + s.name, 'Security', 'Administrator'); }
        wj(AF, auth); return send(res, 200, { ok: true, pw: pwIds() });
      }
      if (url === '/api/config' && req.method === 'GET') return send(res, 200, publicCfg());
      if (url === '/api/config' && req.method === 'POST') {
        const ch = [];
        if (b.timeSource && ['server', 'device'].includes(b.timeSource) && b.timeSource !== cfg.timeSource) { cfg.timeSource = b.timeSource; ch.push('time source: ' + b.timeSource); }
        if (b.backupDir !== undefined) { const dir = String(b.backupDir || '').trim(); if (dir) fs.mkdirSync(dir, { recursive: true }); if (dir !== cfg.backupDir) ch.push('backup folder: ' + (dir || 'default')); cfg.backupDir = dir; }
        if (b.everyMin !== undefined) { const v = Number(b.everyMin); if (!(v >= 5 && v <= 1440)) return send(res, 200, { ok: false, error: 'interval must be 5-1440 minutes' }); cfg.backupEveryMinutes = v; ch.push('backup every ' + v + ' min'); }
        if (b.keep !== undefined) { const v = Number(b.keep); if (!(v >= 5 && v <= 1000)) return send(res, 200, { ok: false, error: 'keep must be 5-1000' }); cfg.backupKeep = v; }
        if (b.mail) { const m = cfg.mail, x = b.mail; if (x.enabled !== undefined) m.enabled = !!x.enabled; if (typeof x.from === 'string') m.from = x.from.trim(); if (x.pass) m.pass = String(x.pass).replace(/\s+/g, ''); if (x.recipients) m.recipients = emails(x.recipients);
          for (const t of ['weekly', 'monthly']) if (x[t]) m[t] = { on: !!x[t].on, day: Math.max(0, Math.min(t === 'weekly' ? 6 : 28, +x[t].day || 0)), hour: Math.max(0, Math.min(23, +x[t].hour || 0)) };
          ch.push('scheduled e-mail reports'); }
        if (b.backupPassword !== undefined) { const v = String(b.backupPassword); if (v && v.length < 6) return send(res, 200, { ok: false, error: 'Backup password must be at least 6 characters' }); cfg.backupPassword = v; ch.push('backup protection password ' + (v ? 'set' : 'removed')); }
        saveSettings(); if (ch.length) srvLog('Server settings changed', ch.join(', '), 'System', 'Administrator'); return send(res, 200, { ok: true, ...publicCfg() });
      }
      if (url === '/api/status') return send(res, 200, { version: VERSION, startedAt: status.startedAt, uptime: Math.round(process.uptime()), backup: status.backup, mail: { last: status.mail.last }, nextBackupMin: Math.max(0, Math.round((lastBackupAt + cfg.backupEveryMinutes * 60000 - Date.now()) / 60000)), ver: st.ver, browser: !!findBrowser() });
      if (url === '/api/backup/info') { const l = listBackups(); return send(res, 200, { dir: bdir(), count: l.length, last: (l[0] || {}).file || '', everyMin: cfg.backupEveryMinutes, keep: cfg.backupKeep, lastSave: st.savedAt || '', status: status.backup }); }
      if (url === '/api/backup/list') return send(res, 200, listBackups().slice(0, 30).map(x => ({ ...x, ...backupInfo(x.file) })));
      if (url === '/api/backup' && req.method === 'POST') { const r = runBackup(true); if (r.ok) srvLog('Manual backup', r.file, 'System', 'Administrator'); return send(res, 200, r); }
      if (url === '/api/backup/verify' && req.method === 'POST') { const l = listBackups().map(x => ({ file: x.file, ...backupInfo(x.file) })); return send(res, 200, { ok: true, total: l.length, bad: l.filter(x => !x.ok) }); }
      if (url === '/api/backup/preview') { const f = qs.get('file') || ''; if (!RE.test(f)) return send(res, 200, { ok: false }); let i; try { i = backupInfo(f); } catch { return send(res, 200, { ok: false }); } return send(res, 200, { ...i, ok: i.ok, file: f, current: { patients: st.db.patients.length, staff: st.db.staff.length, audit: st.db.audit.length, trash: st.db.trash.length } }); }
      if (url === '/api/backup/download') { const f = qs.get('file') || ''; if (!RE.test(f)) return send(res, 404, { error: 'not found' }); try { return send(res, 200, fs.readFileSync(path.join(bdir(), f)), 'application/json', { 'content-disposition': `attachment; filename="${f}"` }); } catch { return send(res, 404, { error: 'not found' }); } }
      if (url === '/api/restore' && req.method === 'POST') return send(res, 200, restoreFrom(b.file, 'Administrator', { applySettings: !!b.applySettings, password: b.password }));
      if (url === '/api/restore-upload' && req.method === 'POST') return send(res, 200, restoreDb(b.db, 'uploaded file', 'Administrator', { applySettings: !!b.applySettings, password: b.password }));
      if (url === '/api/mail/test' && req.method === 'POST') { try { await sendMail('Patient Data Flow – test e-mail', 'This is a test message. Scheduled reports will be sent to this address.', [], b.to ? emails([b.to]) : null); status.mail.last = { time: new Date().toISOString(), ok: true, type: 'test' }; saveStatus(); return send(res, 200, { ok: true }); } catch (e) { status.mail.last = { time: new Date().toISOString(), ok: false, type: 'test', error: String(e.message || e) }; saveStatus(); return send(res, 200, { ok: false, error: String(e.message || e) }); } }
      if (url === '/api/mail/send-now' && req.method === 'POST') return send(res, 200, await sendReportNow(b.type === 'monthly' ? 'monthly' : 'weekly', null, true));
      send(res, 404, { error: 'not found' });
    } catch (e) { log('request error', e.message); send(res, 200, { ok: false, error: String(e.message || e) }); }
  });
}).listen(PORT, '0.0.0.0', () => {
  console.log('\nPatient Data Flow server v' + VERSION + ' is running. Open one of these on any PC in the department:');
  for (const l of Object.values(os.networkInterfaces()).flat()) if (l.family === 'IPv4' && !l.internal) console.log('   http://' + l.address + ':' + PORT);
  console.log('Data folder:   ' + D + '\nBackup folder: ' + bdir() + '  (every ' + cfg.backupEveryMinutes + ' min, keeping ' + cfg.backupKeep + ')\nTime source:   ' + cfg.timeSource + '\nLicense control: ' + (cfg.licenseUrl ? 'ON' : 'OFF') + '\n');
});
checkLicense(); setInterval(checkLicense, (cfg.licenseCheckSeconds || 300) * 1000);
setInterval(() => { if (Date.now() - lastBackupAt >= cfg.backupEveryMinutes * 60000) runBackup(false); }, 10000);
setInterval(schedTick, 60000);
process.on('uncaughtException', e => log('Error (server keeps running):', e.message));
process.on('SIGINT', () => { saveSess(); runBackup(false); process.exit(); }); process.on('SIGTERM', () => { saveSess(); runBackup(false); process.exit(); });
