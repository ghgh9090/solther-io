'use strict';
// SOLTHER.io — authoritative game server + rounds/rewards API.
// The server runs the whole simulation, so scores used for prizes cannot be faked from the browser.
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

// ---------------- config ----------------
const num = (v, d) => (v === undefined || v === '' || isNaN(+v) ? d : +v);
const CFG = {
  port: num(process.env.PORT, 8080),
  roundMinutes: num(process.env.ROUND_MINUTES, 5),
  roundPoolSol: num(process.env.ROUND_POOL_SOL, 1),   // fixed SOL per round split by the survivors; 0 = use POOL_PERCENT of the fee wallet
  poolPercent: num(process.env.POOL_PERCENT, 2),      // % of the *free* fee-wallet balance per round
  minAliveSec: num(process.env.MIN_ALIVE_SEC, 0),     // optional: must be alive this long at round end to get a share
  splitMode: process.env.SPLIT_MODE === 'equal' ? 'equal' : 'length',
  feeWallet: process.env.FEE_WALLET || '',
  tokenCa: process.env.TOKEN_CA || '',
  rpc: process.env.RPC_URL || 'https://api.mainnet-beta.solana.com',
  adminKey: process.env.ADMIN_KEY || '',
  maxPerIp: num(process.env.MAX_PER_IP, 4),
  trustProxy: process.env.TRUST_PROXY === '1',
  bots: num(process.env.BOTS, 14),
  dataDir: process.env.DATA_DIR || path.join(__dirname, 'data'),
  // SOL coins on the map
  orbPercent: num(process.env.ORB_PERCENT, 10),     // daily coin budget: % of the free fee-wallet balance (0 = off)
  orbDailySol: num(process.env.ORB_DAILY_SOL, 0.5), // SOL per day in coins. With FEE_WALLET it is also capped by ORB_PERCENT of the free balance
  orbValueSol: num(process.env.ORB_VALUE_SOL, 0.002),
  orbMax: num(process.env.ORB_MAX, 6),
  surviveSec: num(process.env.SURVIVE_SEC, 60),
};
const LAMPORTS = 1e9;
const PUBLIC_DIR = path.join(__dirname, 'public');

// ---------------- base58 / solana helpers ----------------
const B58 = '123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz';
function b58Bytes(s) {
  if (typeof s !== 'string' || !s || s.length > 100 || !/^[1-9A-HJ-NP-Za-km-z]+$/.test(s)) return -1;
  const bytes = [];
  for (const ch of s) {
    let carry = B58.indexOf(ch);
    for (let i = 0; i < bytes.length; i++) { carry += bytes[i] * 58; bytes[i] = carry & 255; carry >>= 8; }
    while (carry) { bytes.push(carry & 255); carry >>= 8; }
  }
  let zeros = 0; for (const ch of s) { if (ch === '1') zeros++; else break; }
  return bytes.length + zeros;
}
const isWallet = s => b58Bytes(s) === 32;
const isSig = s => b58Bytes(s) === 64;
const shortAddr = a => (a ? a.slice(0, 4) + '…' + a.slice(-4) : '');

let vaultCache = { at: 0, lamports: null };
const DEV_FAKE_VAULT = process.env.DEV_FAKE_VAULT_SOL ? Math.round(+process.env.DEV_FAKE_VAULT_SOL * 1e9) : null; // local testing only
async function vaultLamports(force) {
  if (DEV_FAKE_VAULT != null) { vaultCache = { at: Date.now(), lamports: DEV_FAKE_VAULT }; return DEV_FAKE_VAULT; }
  if (!CFG.feeWallet || !isWallet(CFG.feeWallet)) return null;
  if (!force && Date.now() - vaultCache.at < 60000) return vaultCache.lamports;
  try {
    const r = await fetch(CFG.rpc, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'getBalance', params: [CFG.feeWallet, { commitment: 'confirmed' }] }),
      signal: AbortSignal.timeout(8000),
    });
    const j = await r.json();
    if (j && j.result && typeof j.result.value === 'number') vaultCache = { at: Date.now(), lamports: j.result.value };
  } catch (e) { console.warn('[vault] balance fetch failed:', e.message); }
  return vaultCache.lamports;
}

// ---------------- persistence ----------------
fs.mkdirSync(CFG.dataDir, { recursive: true });
const STATE_FILE = path.join(CFG.dataDir, 'state.json');
function newRound(id) {
  const start = Date.now();
  return { id, start, end: start + CFG.roundMinutes * 60e3, scores: {} };
}
let DB = { round: newRound(1), history: [] };
try {
  const j = JSON.parse(fs.readFileSync(STATE_FILE, 'utf8'));
  if (j && j.round && Array.isArray(j.history)) DB = j;
} catch { /* first run */ }
function fillDefaults() {
  DB.balances = DB.balances || {};   // wallet -> { name, banked, paid } in lamports
  DB.payouts = DB.payouts || [];     // { wallet, name, l, sig, at }
  DB.banks = DB.banks || [];         // recent banked coins, for the public feed
  DB.orbDay = DB.orbDay || { day: '', issued: 0 };
  DB.claims = DB.claims || {};       // token -> { name, l, at }: winnings of players who haven't given an address yet
  // round length changed in config (or server was down): never wait longer than one round
  if (DB.round.end > Date.now() + CFG.roundMinutes * 60e3) DB.round.end = Date.now() + CFG.roundMinutes * 60e3;
  if (DB.round.end < Date.now()) DB.round = newRound(DB.round.id + 1); // slept through the round end: start a fresh one
}
fillDefaults();

// Optional remote copy in Upstash Redis, for hosts without a persistent disk (Render free).
// Set UPSTASH_REDIS_REST_URL and UPSTASH_REDIS_REST_TOKEN; the local file is then only a cache.
const UP_URL = (process.env.UPSTASH_REDIS_REST_URL || '').replace(/\/$/, ''), UP_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN || '';
const UP_KEY = process.env.STATE_KEY || 'solther_state';
async function upstash(cmd) {
  const r = await fetch(UP_URL, { method: 'POST', headers: { Authorization: `Bearer ${UP_TOKEN}`, 'content-type': 'application/json' }, body: JSON.stringify(cmd) });
  const j = await r.json(); if (!r.ok || j.error) throw new Error(j.error || `HTTP ${r.status}`); return j.result;
}
async function loadRemote() {
  if (!UP_URL) return;
  const raw = await upstash(['GET', UP_KEY]); // throws if Upstash is unreachable: better not to start than to start empty
  if (raw) { const j = JSON.parse(raw); if (j && j.round && Array.isArray(j.history)) { DB = j; fillDefaults(); } }
  remoteReady = true;
  console.log(`  state loaded from Upstash (${raw ? Object.keys(DB.balances).length + ' balances' : 'empty, first run'})`);
}
let remoteDirty = false, remoteBusy = null, remoteReady = !UP_URL; // never push before the saved state is loaded
async function pushRemote() {
  if (!UP_URL || !remoteReady || !remoteDirty) return remoteBusy;
  if (remoteBusy) return remoteBusy;
  remoteDirty = false;
  remoteBusy = upstash(['SET', UP_KEY, JSON.stringify(DB)])
    .catch(e => { remoteDirty = true; console.log('  Upstash save failed:', e.message); })
    .finally(() => { remoteBusy = null; });
  return remoteBusy;
}
function saveFile() {
  const tmp = STATE_FILE + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(DB));
  fs.renameSync(tmp, STATE_FILE);
}
// save() is called on every money change; only those go to Upstash (the free plan has a bandwidth cap)
function save() { saveFile(); remoteDirty = true; }
setInterval(saveFile, 30000);
setInterval(pushRemote, 3000); // money changes reach Upstash within a few seconds

// ---------------- game constants ----------------
// The whole arena fits on one screen, so it is small; food and pickups scale with its area.
// Rectangular arena (half-width WX, half-height WY), shaped like a wide screen. Walls bounce, they don't kill.
const WX = num(process.env.WORLD_W, 2200), WY = num(process.env.WORLD_H, 2200);
const AREA_K = (4 * WX * WY) / (Math.PI * 3200 * 3200);
const inRect = (x, y, m = 0) => Math.abs(x) <= WX - m && Math.abs(y) <= WY - m;
const clampRect = (x, y, m) => [clamp(x, -WX + m, WX - m), clamp(y, -WY + m, WY - m)];
const TAU = Math.PI * 2, STEP = 4, START_MASS = 12, SKIN_N = 12;
const FOOD_N = num(process.env.FOOD, Math.round(2300 * AREA_K * 1.8)), POWER_N = Math.max(2, Math.round(7 * AREA_K * 2.5));
const TICK = 30, DT = 1 / TICK, SEND_EVERY = num(process.env.SEND_EVERY, 2);
const rand = (a, b) => a + Math.random() * (b - a);
const clamp = (v, a, b) => (v < a ? a : v > b ? b : v);
function angDiff(a, b) { let d = (a - b) % TAU; if (d > Math.PI) d -= TAU; if (d < -Math.PI) d += TAU; return d; }
const radiusOf = m => 9 + Math.sqrt(m) * 0.38;
const lengthOf = m => 60 + 25 * Math.sqrt(m);
const FOOD_COLORS = ['#ff4d6d', '#ffd23f', '#39ff88', '#4dc3ff', '#b45cff', '#ff8c42', '#ff6bb5', '#7affef'];
const SKIN_HEAD = ['#39ff88', '#ff7a3d', '#7ad7ff', '#b45cff', '#2f80ff', '#ff6bb5', '#ffd23f', '#ff4d6d', '#ff4d4d', '#e3262f', '#7a7aff', '#c6ff3d'];
const BOT_NAMES = ['Noodle', 'Zap', 'Glimmer', 'Fang', 'Pixel', 'Wiggles', 'Nova', 'Byte', 'Viper99', 'Lumen', 'Kraken', 'Sprout', 'Rogue', 'Echo', 'Tango', 'Comet', 'Sir Slink', 'Mochi', 'Blitz', 'Ziggy', 'Ronin', 'Pebble', 'Orbit', 'Flux', 'Quasar', 'Banjo', 'Spool', 'Jinx', 'Hex', 'Ripple'];
const POWER_TYPES = ['magnet', 'ghost', 'surge'];
const POWER_DUR = { magnet: 9, ghost: 5, surge: 6 };

class Grid {
  constructor(cell) { this.cell = cell; this.m = new Map(); }
  clear() { for (const b of this.m.values()) b.length = 0; } // keep the bucket arrays, no re-allocation each tick
  key(i, j) { return (i + 512) * 4096 + (j + 512); }
  add(o, x, y) { const k = this.key(Math.floor(x / this.cell), Math.floor(y / this.cell)); let b = this.m.get(k); if (!b) { b = []; this.m.set(k, b); } b.push(o); return b; }
  remove(o, b) { const i = b.indexOf(o); if (i >= 0) { b[i] = b[b.length - 1]; b.pop(); } }
  box(x0, y0, x1, y1, fn) {
    const c = this.cell, i0 = Math.floor(x0 / c), i1 = Math.floor(x1 / c), j0 = Math.floor(y0 / c), j1 = Math.floor(y1 / c);
    for (let i = i0; i <= i1; i++) for (let j = j0; j <= j1; j++) { const b = this.m.get(this.key(i, j)); if (b) for (let n = 0; n < b.length; n++) fn(b[n]); }
  }
  query(x, y, r, fn) { this.box(x - r, y - r, x + r, y + r, fn); }
}
const foodGrid = new Grid(96), bodyGrid = new Grid(64);

// ---------------- world state ----------------
let deadFoods = [];
let foods = new Map(), snakes = [], powers = [], natCount = 0, nextFood = 1, nextSnake = 1, nextPower = 1, tick = 0;
let powersDirty = true;
let eatenTick = [], deathsTick = [];

function randInRect(k, m = 30) { return [rand(-(WX - m) * k, (WX - m) * k), rand(-(WY - m) * k, (WY - m) * k)]; }
function spawnFood(x, y, v, nat, col) {
  const f = { id: nextFood++, x, y, v, nat, c: col || FOOD_COLORS[(Math.random() * FOOD_COLORS.length) | 0], dead: false };
  foods.set(f.id, f); if (nat) natCount++;
  // food never moves, so it stays in the grid until eaten instead of the grid being rebuilt every tick
  if (inRect(x, y)) f._b = foodGrid.add(f, x, y); else killFood(f);
  return f;
}
function killFood(f) {
  if (f.dead) return;
  f.dead = true; if (f.nat) natCount--;
  if (f._b) { foodGrid.remove(f, f._b); f._b = null; }
  deadFoods.push(f.id);
}
function spawnNatural() { const [x, y] = randInRect(1); spawnFood(x, y, Math.random() < 0.08 ? rand(3, 5) : rand(0.8, 2.2), true); }
// ---- SOL coins: spawn from a daily budget, carried until the holder survives SURVIVE_SEC, then banked ----
let solOrbs = [], nextOrb = 1, orbsDirty = true, lastOrbSpawn = 0;
const today = () => new Date().toISOString().slice(0, 10);
const orbsOn = () => CFG.orbValueSol > 0 && (CFG.orbPercent > 0 || CFG.orbDailySol > 0);
// SOL in the fee wallet that nobody has been promised yet (coins being carried are already promised)
function freeLamports() {
  const l = vaultCache.lamports; if (l == null) return 0;
  let carried = 0; for (const s of snakes) for (const c of s.carry) carried += c.l;
  return Math.max(0, l - totalOwed() - carried - 5e6);
}
// Coins are paid from creator fees: each day ORB_PERCENT% of the free balance (capped by ORB_DAILY_SOL if set).
// A coin counts against the budget when it is picked up, not when it appears, so the field always has coins.
function orbBudgetLeft() {
  if (!orbsOn()) return 0;
  if (DB.orbDay.day !== today()) DB.orbDay = { day: today(), issued: 0, budget: 0 };
  // no fee wallet set: a fixed ORB_DAILY_SOL per day, the owner pays it out from the admin page
  if (!CFG.feeWallet && DEV_FAKE_VAULT == null) {
    DB.orbDay.budget = Math.round(CFG.orbDailySol * LAMPORTS);
    return Math.max(0, DB.orbDay.budget - DB.orbDay.issued);
  }
  const free = freeLamports();
  if (!DB.orbDay.budget && free > 0) {
    let b = Math.floor(free * Math.max(0, CFG.orbPercent) / 100);
    if (CFG.orbPercent <= 0) b = free;
    if (CFG.orbDailySol > 0) b = Math.min(b, Math.round(CFG.orbDailySol * LAMPORTS));
    DB.orbDay.budget = b;
  }
  return Math.max(0, Math.min((DB.orbDay.budget || 0) - DB.orbDay.issued, free));
}
function maybeSpawnOrb() {
  if (!orbsOn()) return;
  const value = Math.round(CFG.orbValueSol * LAMPORTS);
  const fresh = solOrbs.filter(o => !o.drop);
  if (fresh.length >= CFG.orbMax) return;
  if (fresh.reduce((a, o) => a + o.l, 0) + value > orbBudgetLeft()) return;
  const [x, y] = randInRect(0.85, 60);
  solOrbs.push({ id: nextOrb++, x, y, l: value, drop: false });
  orbsDirty = true;
}
function dropCarry(s) {
  let lost = 0;
  for (const c of s.carry) {
    lost += c.l;
    let x = s.x + rand(-40, 40), y = s.y + rand(-40, 40);
    [x, y] = clampRect(x, y, 40);
    solOrbs.push({ id: nextOrb++, x, y, l: c.l, drop: true });
  }
  if (s.carry.length) orbsDirty = true;
  s.carry = [];
  return lost;
}
function bankCheck() {
  const now = Date.now();
  for (const s of snakes) {
    if (!s.alive || !s.carry.length) continue;
    let got = 0;
    s.carry = s.carry.filter(c => { if (now - c.at >= CFG.surviveSec * 1000) { got += c.l; return false; } return true; });
    if (!got) continue;
    const owed = creditTo(s, got);
    DB.banks.unshift({ name: s.name, l: got, at: now }); if (DB.banks.length > 20) DB.banks.length = 20;
    save();
    if (s.client) send(s.client, { t: 'banked', l: got, owed, wallet: !!s.wallet });
  }
}

function spawnPower() { const [x, y] = randInRect(0.9, 60); powers.push({ id: nextPower++, x, y, t: POWER_TYPES[(Math.random() * 3) | 0] }); powersDirty = true; }

function safeSpot() {
  let best = [0, 0], bestD = -1;
  for (let i = 0; i < 24; i++) {
    const [x, y] = randInRect(0.75, 80); let md = 1e12;
    for (const s of snakes) { if (!s.alive) continue; for (let k = 0; k < s.trail.length; k += 10) { const p = s.trail[k]; const d = (p.x - x) ** 2 + (p.y - y) ** 2; if (d < md) md = d; } }
    if (md > bestD) { bestD = md; best = [x, y]; }
  }
  return best;
}
function makeSnake(opts) {
  const [x, y] = safeSpot(), ang = Math.random() * TAU, mass = opts.mass || START_MASS;
  const s = {
    id: nextSnake++, name: opts.name, skin: opts.skin | 0, bot: !!opts.bot, wallet: opts.wallet || '', client: opts.client || null,
    x, y, ang, tgt: ang, mass, trail: [], alive: true, kills: 0, born: Date.now(), peak: mass,
    wantBoost: false, boosting: false, dropAcc: 0, pw: { magnet: 0, ghost: 0, surge: 0 }, respawn: 0, carry: [],
    ai: { t: 0, wander: ang, skill: rand(0.35, 1), aggr: Math.random() },
  };
  const n = Math.ceil(lengthOf(mass) / STEP) + 2;
  for (let i = 0; i < n; i++) s.trail.push({ x: x - Math.cos(ang) * i * STEP, y: y - Math.sin(ang) * i * STEP });
  snakes.push(s); return s;
}
function makeBot() {
  const used = new Set(snakes.map(s => s.name));
  const free = BOT_NAMES.filter(n => !used.has(n));
  const name = free.length ? free[(Math.random() * free.length) | 0] : BOT_NAMES[(Math.random() * BOT_NAMES.length) | 0];
  return makeSnake({ name, skin: (Math.random() * SKIN_N) | 0, bot: true, mass: 10 + Math.pow(Math.random(), 3) * 300 });
}

for (let i = 0; i < FOOD_N; i++) spawnNatural();
for (let i = 0; i < POWER_N; i++) spawnPower();
for (let i = 0; i < CFG.bots; i++) makeBot();

// ---------------- simulation ----------------
const speedOf = s => (s.boosting ? 470 : 235);
function moveSnake(s) {
  const r = radiusOf(s.mass);
  const turn = 5.4 / (1 + (r - 9) / 26) * DT * (s.boosting ? 0.85 : 1);
  s.ang += clamp(angDiff(s.tgt, s.ang), -turn, turn);
  s.boosting = s.wantBoost && (s.pw.surge > 0 || s.mass > 16);
  if (s.boosting && s.pw.surge <= 0) {
    const drain = (5 + s.mass * 0.018) * DT; s.mass -= drain; s.dropAcc += drain;
    if (s.dropAcc >= 1.3) { const t = s.trail[s.trail.length - 1]; spawnFood(t.x + rand(-4, 4), t.y + rand(-4, 4), s.dropAcc * 0.85, false, SKIN_HEAD[s.skin]); s.dropAcc = 0; }
  }
  const sp = speedOf(s);
  s.x += Math.cos(s.ang) * sp * DT; s.y += Math.sin(s.ang) * sp * DT;
  // walls bounce the head back into the arena
  const rw = radiusOf(s.mass); let bounced = false;
  if (s.x < -WX + rw) { s.x = -WX + rw; s.ang = Math.PI - s.ang; bounced = true; } else if (s.x > WX - rw) { s.x = WX - rw; s.ang = Math.PI - s.ang; bounced = true; }
  if (s.y < -WY + rw) { s.y = -WY + rw; s.ang = -s.ang; bounced = true; } else if (s.y > WY - rw) { s.y = WY - rw; s.ang = -s.ang; bounced = true; }
  if (bounced && s.bot) { s.tgt = s.ang; s.ai.wander = s.ang; s.ai.t = 0.4; }
  const tr = s.trail, h = tr[0]; h.x = s.x; h.y = s.y;
  let p = tr[1], dx = h.x - p.x, dy = h.y - p.y, d = Math.hypot(dx, dy);
  while (d >= STEP) { tr.splice(1, 0, { x: p.x + dx / d * STEP, y: p.y + dy / d * STEP }); p = tr[1]; dx = h.x - p.x; dy = h.y - p.y; d = Math.hypot(dx, dy); }
  const need = Math.ceil(lengthOf(s.mass) / STEP) + 2;
  if (tr.length > need) tr.length = need;
  for (const k in s.pw) if (s.pw[k] > 0) s.pw[k] = Math.max(0, s.pw[k] - DT);
  if (s.mass > s.peak) s.peak = s.mass;
}
const bodyPool = []; let bodyUsed = 0;
function indexBody(s) {
  const r = radiusOf(s.mass), k = Math.max(1, Math.round(r * 0.55 / STEP)), tr = s.trail;
  for (let i = k; i < tr.length; i += k) {
    // reuse body-point objects between ticks instead of allocating thousands per tick (less GC pauses)
    const o = bodyPool[bodyUsed] || (bodyPool[bodyUsed] = {}); bodyUsed++;
    o.s = s; o.x = tr[i].x; o.y = tr[i].y; o.r = r; bodyGrid.add(o, o.x, o.y);
  }
}
function eat(s) {
  const r = radiusOf(s.mass);
  const reach = s.pw.magnet > 0 ? (r * 2.2 + 28) * 2.4 : r * 1.6 + 14;
  foodGrid.query(s.x, s.y, reach + 16, f => {
    if (f.dead) return;
    const fr = Math.min(15, 2.6 + Math.sqrt(f.v) * 2.1), er = reach + fr;
    const dx = s.x - f.x, dy = s.y - f.y;
    if (dx * dx + dy * dy < er * er) { s.mass += f.v; killFood(f); eatenTick.push([f.id, s.id]); }
  });
  for (let i = powers.length - 1; i >= 0; i--) {
    const p = powers[i];
    if (Math.hypot(p.x - s.x, p.y - s.y) < r + 18) {
      s.pw[p.t] = POWER_DUR[p.t]; powers.splice(i, 1); powersDirty = true;
      if (s.client) send(s.client, { t: 'pw', k: p.t });
    }
  }
  if (!s.bot) {
    for (let i = solOrbs.length - 1; i >= 0; i--) {
      const o = solOrbs[i];
      if (Math.hypot(o.x - s.x, o.y - s.y) < r + 22) {
        solOrbs.splice(i, 1); orbsDirty = true;
        if (!o.drop) DB.orbDay.issued += o.l; // a fresh coin spends today's budget when picked up
        s.carry.push({ l: o.l, at: Date.now() });
        if (s.client) send(s.client, { t: 'sol', l: o.l, sec: CFG.surviveSec });
      }
    }
  }
}
function collide(s) {
  const r = radiusOf(s.mass);
  if (s.pw.ghost > 0) return;
  let hit = null;
  bodyGrid.query(s.x, s.y, r + 45, o => {
    if (hit || o.s === s || !o.s.alive || o.s.pw.ghost > 0) return;
    const rr = r * 0.7 + o.r * 0.85, dx = o.x - s.x, dy = o.y - s.y;
    if (dx * dx + dy * dy < rr * rr) hit = o.s;
  });
  if (hit) kill(s, hit);
}
function kill(s, by) {
  if (!s.alive) return;
  s.alive = false;
  const r = radiusOf(s.mass), tr = s.trail, k = Math.max(1, Math.round(r * 0.9 / STEP));
  const n = Math.max(1, Math.floor(tr.length / k)), per = Math.max(1, s.mass * 0.8 / n);
  for (let i = 0; i < tr.length; i += k) { const [fx, fy] = clampRect(tr[i].x + rand(-r, r) * 0.7, tr[i].y + rand(-r, r) * 0.7, 6); spawnFood(fx, fy, per, false, SKIN_HEAD[s.skin]); }
  if (by) by.kills++;
  deathsTick.push([s.id, by ? by.id : 0]);
  recordScore(s);
  const lost = dropCarry(s);
  if (s.client) {
    const c = s.client;
    const bal = s.wallet && DB.balances[s.wallet];
    send(c, { t: 'dead', by: by ? by.name : 'the arena wall', mass: Math.floor(s.mass), peak: Math.floor(s.peak), kills: s.kills,
      lostL: lost, owedL: bal ? bal.banked - bal.paid : (DB.claims[s.claim] ? DB.claims[s.claim].l : 0),
      time: Math.floor((Date.now() - s.born) / 1000), wallet: !!s.wallet, rend: DB.round.end });
    c.deadX = s.x; c.deadY = s.y; c.deadAt = Date.now();
    c.snake = null;
  } else if (s.bot) s.respawn = rand(1.5, 4);
}

// ---------------- bots ----------------
function dangerAt(s, x, y, rad) {
  let n = 0;
  bodyGrid.query(x, y, rad + 30, o => { if (o.s !== s && o.s.pw.ghost <= 0) { const dx = o.x - x, dy = o.y - y, rr = rad + o.r; if (dx * dx + dy * dy < rr * rr) n++; } });
  if (!inRect(x, y, 30)) n += 2;
  return n;
}
function rayDanger(s, a, L) {
  const r = radiusOf(s.mass); let d = 0;
  for (let k = 1; k <= 3; k++) { const t = L * k / 3; d += dangerAt(s, s.x + Math.cos(a) * t, s.y + Math.sin(a) * t, r + 10) * (4 - k); }
  return d;
}
function botThink(s) {
  const ai = s.ai; ai.t -= DT; if (ai.t > 0) return;
  ai.t = 0.07 + (1 - ai.skill) * 0.16;
  const r = radiusOf(s.mass);
  let want = null, boost = false;
  if (ai.aggr > 0.45 && s.mass > 28) {
    let best = null, bd = 420 * 420;
    for (const o of snakes) { if (o === s || !o.alive || o.mass > s.mass * 0.85) continue; const d = (o.x - s.x) ** 2 + (o.y - s.y) ** 2; if (d < bd) { bd = d; best = o; } }
    if (best) {
      const lead = 0.35 + ai.skill * 0.3;
      want = Math.atan2(best.y + Math.sin(best.ang) * speedOf(best) * lead - s.y, best.x + Math.cos(best.ang) * speedOf(best) * lead - s.x);
      boost = Math.sqrt(bd) < 300 && s.mass > 40 && Math.random() < ai.aggr * 0.8;
    }
  }
  if (want === null) {
    let bs = 0, bx = 0, by = 0; const ca = Math.cos(s.ang), sa = Math.sin(s.ang);
    foodGrid.query(s.x, s.y, 340, f => {
      if (f.dead) return; const dx = f.x - s.x, dy = f.y - s.y, d = Math.sqrt(dx * dx + dy * dy) + 25;
      const sc = f.v / d * (1.4 + (ca * dx + sa * dy) / d); if (sc > bs) { bs = sc; bx = f.x; by = f.y; }
    });
    for (const p of powers) { const d = Math.hypot(p.x - s.x, p.y - s.y); if (d < 450 && 6 / (d + 25) > bs) { bs = 6 / (d + 25); bx = p.x; by = p.y; } }
    if (bs > 0) want = Math.atan2(by - s.y, bx - s.x);
    else { ai.wander += rand(-0.6, 0.6); if (Math.abs(s.x) > WX * 0.6 || Math.abs(s.y) > WY * 0.6) ai.wander = Math.atan2(-s.y, -s.x) + rand(-0.5, 0.5); want = ai.wander; }
  }
  const L = (r * 3 + 90) * (0.55 + ai.skill * 0.75) * (s.boosting ? 1.6 : 1);
  const dw = rayDanger(s, want, L);
  if (dw > 0) {
    let bestA = want, bestD = dw;
    for (const off of [0.35, -0.35, 0.7, -0.7, 1.1, -1.1, 1.6, -1.6, 2.2, -2.2, 3.0]) {
      const a = s.ang + off, d = rayDanger(s, a, L); if (d < bestD) { bestD = d; bestA = a; if (d === 0) break; }
    }
    want = bestA; boost = dw > 5 && s.mass > 30 && Math.random() < ai.skill * 0.4;
  }
  s.tgt = want; s.wantBoost = boost;
}

// ---------------- rounds / scores ----------------
function recordScore(s) {
  if (!s.wallet || s.bot) return;
  const best = Math.floor(s.peak);
  const e = DB.round.scores[s.wallet];
  if (!e || best > e.best) DB.round.scores[s.wallet] = { name: s.name, best, kills: s.kills, at: Date.now() };
}
// Survivors split the pool. To get a share you need: a wallet, to be alive when the round ends,
// and to have been alive for at least MIN_ALIVE_SEC (so nobody joins at 4:59 and takes a cut).
function credit(wallet, name, l) {
  const b = DB.balances[wallet] || (DB.balances[wallet] = { name, banked: 0, paid: 0 });
  b.banked += l; b.name = name; return b;
}
// Players without an address collect into a claim token kept in their browser; they add an address when they win.
function newClaimToken() { return crypto.randomBytes(16).toString('hex'); }
function creditTo(s, l) {
  if (s.wallet) { const b = credit(s.wallet, s.name, l); return b.banked - b.paid; }
  const c = DB.claims[s.claim] || (DB.claims[s.claim] = { name: s.name, l: 0, at: Date.now() });
  c.l += l; c.name = s.name; c.at = Date.now(); return c.l;
}
function totalOwed() {
  let t = 0;
  for (const b of Object.values(DB.balances)) t += Math.max(0, b.banked - b.paid);
  for (const c of Object.values(DB.claims)) t += c.l;
  return t;
}
function coinsInPlay() { let t = 0; for (const o of solOrbs) t += o.l; for (const s of snakes) for (const c of s.carry) t += c.l; return t; }
const isEligible = (s, now) => s.alive && !s.bot && now - s.born >= CFG.minAliveSec * 1000;
const weightOf = s => (CFG.splitMode === 'equal' ? 1 : Math.max(1, Math.floor(s.mass)));
// Pool comes only from SOL that is not already promised to someone (owed balances, coins on the map, today's coin budget).
function poolFrom(lamports) {
  // no fee wallet: the round pays a fixed ROUND_POOL_SOL, the owner pays it out from the admin page
  if (!CFG.feeWallet && DEV_FAKE_VAULT == null) return Math.round(CFG.roundPoolSol * LAMPORTS);
  if (lamports == null) return 0;
  const free = Math.max(0, lamports - totalOwed() - coinsInPlay() - orbBudgetLeft() - 5e6 /* keep 0.005 SOL for tx fees */);
  return CFG.roundPoolSol > 0 ? Math.min(Math.round(CFG.roundPoolSol * LAMPORTS), free) : Math.floor(free * CFG.poolPercent / 100);
}
let endingRound = false;
async function endRound() {
  if (endingRound) return; endingRound = true;
  try {
    const lamports = await vaultLamports(true);
    const now = Date.now();
    const pool = poolFrom(lamports);
    const elig = snakes.filter(s => isEligible(s, now));
    const sumW = elig.reduce((a, s) => a + weightOf(s), 0);
    const share = new Map(elig.map(s => [s, sumW > 0 ? Math.floor(pool * weightOf(s) / sumW) : 0]));
    const winners = elig.map(s => ({ wallet: s.wallet, name: s.name, mass: Math.floor(s.mass), l: share.get(s) })).sort((a, b) => b.l - a.l);
    let given = 0;
    const ended = DB.round.id, started = DB.round.start;
    DB.round = newRound(ended + 1);
    // Every human snake leaves the arena; survivors get their share plus the SOL coins they carry. Next round starts fresh.
    for (const s of snakes) {
      if (!s.alive || s.bot) continue;
      const won = share.get(s) || 0;
      let coins = 0; for (const c of s.carry) coins += c.l;
      s.carry = [];
      let owed = 0;
      if (won + coins > 0) { owed = creditTo(s, won + coins); given += won; }
      else if (s.wallet && DB.balances[s.wallet]) owed = DB.balances[s.wallet].banked - DB.balances[s.wallet].paid;
      else if (DB.claims[s.claim]) owed = DB.claims[s.claim].l;
      recordScore(s);
      s.alive = false;
      if (s.client) {
        const c = s.client;
        send(c, { t: 'roundEnd', id: ended, won, coins, reason: share.has(s) ? '' : 'late', pool: given, survivors: winners.length, mass: Math.floor(s.mass),
          aliveSec: Math.floor((now - s.born) / 1000), owed, wallet: !!s.wallet, next: DB.round.end });
        c.snake = null; c.deadAt = now; c.deadX = s.x; c.deadY = s.y;
      }
    }
    DB.history.unshift({ id: ended, start: started, end: now, poolLamports: given, survivors: winners.length, winners });
    if (DB.history.length > 300) DB.history.length = 300;
    save();
    console.log(`[round] #${ended} ended: ${winners.length} survivor(s) split ${given / LAMPORTS} SOL`);
    broadcast({ t: 'round', ended, id: DB.round.id, end: DB.round.end, pool: given, survivors: winners.length, top: winners.slice(0, 5).map(w => [w.name, w.l]) });
  } finally { endingRound = false; }
}
setInterval(() => {
  if (Date.now() >= DB.round.end) endRound();
  vaultLamports(); // keeps the cached balance fresh for the live pool estimate
}, 1000);
// unclaimed winnings expire after CLAIM_DAYS (the SOL goes back into future pools)
setInterval(() => {
  const cut = Date.now() - num(process.env.CLAIM_DAYS, 7) * 86400e3; let n = 0;
  for (const [k, c] of Object.entries(DB.claims)) if (c.at < cut || c.l <= 0) { delete DB.claims[k]; n++; }
  if (n) save();
}, 3600e3);

// ---------------- networking ----------------
const clients = new Set();
function send(c, msg) { if (c.ws.readyState === 1) c.ws.send(JSON.stringify(msg)); }
function broadcast(msg) { const j = JSON.stringify(msg); for (const c of clients) if (c.ws.readyState === 1) c.ws.send(j); }
const r1 = v => Math.round(v * 10) / 10, r2 = v => Math.round(v * 100) / 100;

function leader() { let b = null; for (const s of snakes) if (s.alive && (!b || s.mass > b.mass)) b = s; return b; }
function cleanName(n) { return String(n || '').replace(/[\u0000-\u001f\u007f<>]/g, '').trim().slice(0, 16) || 'Player'; }

function viewFor(c) {
  let cx, cy, follow = 0;
  if (c.snake && c.snake.alive) { cx = c.snake.x; cy = c.snake.y; follow = c.snake.id; }
  else if (c.deadAt && Date.now() - c.deadAt < 2500) { cx = c.deadX; cy = c.deadY; }
  else { cx = 0; cy = 0; } // lobby: the whole field
  const playing = c.snake && c.snake.alive;
  // players get their screen; the lobby may see the whole field (it shows behind the menu)
  const hw = Math.min(c.vw, playing ? 2600 : WX + 100) + 250, hh = Math.min(c.vh, playing ? 1700 : WY + 100) + 250;
  return { x0: cx - hw, x1: cx + hw, y0: cy - hh, y1: cy + hh, follow };
}
function snakeInView(s, v) {
  const tr = s.trail;
  for (let i = 0; i < tr.length; i += 8) { const p = tr[i]; if (p.x > v.x0 && p.x < v.x1 && p.y > v.y0 && p.y < v.y1) return true; }
  const p = tr[tr.length - 1]; return p.x > v.x0 && p.x < v.x1 && p.y > v.y0 && p.y < v.y1;
}
function snapshot(c, lobby) {
  const v = viewFor(c), msg = { t: 's', T: tick, f: v.follow, s: [] };
  const seen = new Set();
  for (const s of snakes) {
    if (!s.alive || !snakeInView(s, v)) continue;
    seen.add(s.id);
    const fl = (s.boosting ? 1 : 0) | (s.pw.ghost > 0 ? 2 : 0) | (s.pw.magnet > 0 ? 4 : 0) | (s.pw.surge > 0 ? 8 : 0);
    msg.s.push([s.id, r1(s.x), r1(s.y), r2(s.ang), r1(s.mass), fl]);
    if (!c.knownS.has(s.id)) {
      c.knownS.add(s.id);
      const tr = []; for (let i = 0; i < s.trail.length; i += 3) tr.push(Math.round(s.trail[i].x), Math.round(s.trail[i].y));
      (msg.n || (msg.n = [])).push({ i: s.id, nm: s.name, sk: s.skin, b: s.bot ? 1 : 0, tr });
    }
  }
  for (const id of c.knownS) if (!seen.has(id)) { c.knownS.delete(id); (msg.g || (msg.g = [])).push(id); }
  for (const [id, by] of deathsTick) if (c.knownS.has(id) || seen.has(id)) { c.knownS.delete(id); (msg.d || (msg.d = [])).push([id, by]); }
  for (const [fid, sid] of eatenTick) if (c.knownF.has(fid)) { c.knownF.delete(fid); (msg.fr || (msg.fr = [])).push([fid, sid]); }
  if (tick % (lobby ? TICK : SEND_EVERY * 2) === 0) { // the lobby syncs food once a second
    const fa = [];
    foodGrid.box(v.x0, v.y0, v.x1, v.y1, f => { if (!f.dead && !c.knownF.has(f.id)) { c.knownF.add(f.id); fa.push([f.id, Math.round(f.x), Math.round(f.y), r1(f.v), f.c]); } });
    // also new foods spawned this tick (not yet in grid)
    if (fa.length) msg.fa = fa;
    const m = 400;
    for (const id of c.knownF) {
      const f = foods.get(id);
      if (!f || f.dead || f.x < v.x0 - m || f.x > v.x1 + m || f.y < v.y0 - m || f.y > v.y1 + m) { c.knownF.delete(id); (msg.fr || (msg.fr = [])).push([id, 0]); }
    }
  }
  if (powersDirty || c.needPowers) { msg.p = powers.map(p => [p.id, Math.round(p.x), Math.round(p.y), p.t]); c.needPowers = false; }
  if (orbsDirty || tick % TICK === 0) msg.o = solOrbs.map(o => [o.id, Math.round(o.x), Math.round(o.y), o.l]);
  return msg;
}
let lbCache = null;
function leaderboardMsg(c) {
  const alive = snakes.filter(s => s.alive).sort((a, b) => b.mass - a.mass);
  const now = Date.now();
  if (!lbCache || lbCache.tick !== tick) {
    const elig = alive.filter(s => isEligible(s, now)), sumW = elig.reduce((a, s) => a + weightOf(s), 0), pool = poolFrom(vaultCache.lamports);
    lbCache = { tick, top: alive.slice(0, 10).map(s => [s.name, Math.floor(s.mass), s.id]), pool, sumW, elig: elig.length,
      round: elig.slice(0, 5).map(s => [s.name, Math.floor(s.mass), sumW ? Math.floor(pool * weightOf(s) / sumW) : 0]) };
  }
  const me = c.snake && c.snake.alive ? c.snake : null;
  const rank = me ? alive.indexOf(me) + 1 : 0;
  const myElig = me && isEligible(me, now);
  // estimate counts me even before I qualify, so the number shown is what I'd get if I make it
  const est = me ? Math.floor(lbCache.pool * weightOf(me) / (lbCache.sumW + (myElig ? 0 : weightOf(me)) || 1)) : 0;
  return { t: 'lb', top: lbCache.top, rank, n: alive.length, me: me ? Math.floor(me.mass) : 0,
    kills: c.snake ? c.snake.kills : 0, rid: DB.round.id, rend: DB.round.end, rtop: lbCache.round, online: clients.size,
    pool: lbCache.pool, elig: lbCache.elig, est, qual: myElig ? 1 : 0, wallet: me && me.wallet ? 1 : 0,
    qualIn: me && !myElig ? Math.max(0, Math.ceil((CFG.minAliveSec * 1000 - (now - me.born)) / 1000)) : 0,
    carry: c.snake && c.snake.alive ? c.snake.carry.map(x => [x.l, Math.max(0, Math.ceil((CFG.surviveSec * 1000 - (Date.now() - x.at)) / 1000))]) : [] };
}

const ipCount = new Map();
function clientIp(req) {
  if (CFG.trustProxy && req.headers['x-forwarded-for']) return String(req.headers['x-forwarded-for']).split(',')[0].trim();
  return req.socket.remoteAddress || '?';
}

function onMessage(c, raw) {
  c.msgs++;
  if (c.msgs > 150) { c.ws.close(1008, 'rate'); return; }
  let m; try { m = JSON.parse(raw); } catch { return; }
  if (!m || typeof m !== 'object') return;
  if (m.t === 'in') {
    if (c.snake && c.snake.alive) {
      if (typeof m.a === 'number' && isFinite(m.a)) c.snake.tgt = m.a;
      c.snake.wantBoost = !!m.b;
    }
  } else if (m.t === 'view') {
    c.vw = clamp(+m.w || 800, 300, WX + 100); c.vh = clamp(+m.h || 500, 300, WY + 100);
  } else if (m.t === 'join') {
    if (c.snake && c.snake.alive) return;
    const wallet = typeof m.wallet === 'string' ? m.wallet.trim() : '';
    if (wallet && !isWallet(wallet)) return send(c, { t: 'err', msg: 'That does not look like a Solana wallet address.' });
    if (wallet && snakes.some(s => s.alive && s.wallet === wallet)) return send(c, { t: 'err', msg: 'This wallet is already playing in another tab.' });
    const s = makeSnake({ name: cleanName(m.name), skin: clamp(m.skin | 0, 0, SKIN_N - 1), wallet, client: c });
    // reuse the browser's claim token if it is one we issued, otherwise hand out a new one
    s.claim = typeof m.claim === 'string' && /^[0-9a-f]{32}$/.test(m.claim) && DB.claims[m.claim] ? m.claim : (c.claim || newClaimToken());
    c.claim = s.claim;
    c.snake = s; c.deadAt = 0;
    send(c, { t: 'you', id: s.id, wallet: !!wallet, claim: s.claim });
  } else if (m.t === 'ping') send(c, { t: 'pong', k: m.k });
}

// ---------------- main loop ----------------
let lastTime = process.hrtime.bigint(), acc = 0, slow = 0;
const perf = { sum: 0, n: 0, avg: 0 };
setInterval(() => { perf.avg = perf.n ? +(perf.sum / perf.n).toFixed(2) : 0; perf.sum = 0; perf.n = 0; }, 5000);
function gameTick() {
  tick++;
  for (const s of snakes) if (s.alive && s.bot) botThink(s);
  for (const s of snakes) if (s.alive) moveSnake(s);
  bodyGrid.clear(); bodyUsed = 0; for (const s of snakes) if (s.alive) indexBody(s);
  for (const s of snakes) if (s.alive) eat(s);
  for (const s of snakes) if (s.alive) collide(s);
  for (const id of deadFoods) foods.delete(id); deadFoods.length = 0;
  for (let i = 0; i < 25 && natCount < FOOD_N; i++) spawnNatural();
  if (foods.size > 6500) { let drop = foods.size - 6500; for (const [id, f] of foods) { if (drop-- <= 0) break; if (!f.nat) { killFood(f); eatenTick.push([id, 0]); } } }
  if (powers.length < POWER_N && Math.random() < DT * 0.5) spawnPower();
  if (tick % TICK === 0) { maybeSpawnOrb(); bankCheck(); }
  // bots: respawn and keep the arena busy, fewer bots when more humans
  const humans = snakes.filter(s => s.alive && !s.bot).length;
  const targetBots = Math.max(6, CFG.bots - humans);
  for (let i = snakes.length - 1; i >= 0; i--) {
    const s = snakes[i];
    if (s.alive) continue;
    if (s.bot) { s.respawn -= DT; if (s.respawn <= 0) snakes.splice(i, 1); }
    else snakes.splice(i, 1);
  }
  const bots = snakes.filter(s => s.bot).length;
  if (bots < targetBots && tick % 15 === 0) makeBot();
  else if (bots > targetBots + 2) { const b = snakes.find(s => s.bot && s.alive && s.mass < 30); if (b) kill(b, null); }

  // snapshots go out every SEND_EVERY ticks (15/s): half the traffic and CPU of sending every tick
  if (tick % SEND_EVERY === 0) {
    for (const c of clients) {
      if (c.ws.readyState !== 1) continue;
      if (c.ws.bufferedAmount > 256 * 1024) continue; // slow client: skip a frame
      // the lobby (whole field behind the menu) gets half the snapshots: it is only a backdrop
      const lobby = !(c.snake && c.snake.alive) && !(c.deadAt && Date.now() - c.deadAt < 2500);
      if (lobby && tick % (SEND_EVERY * 2) !== 0) continue;
      send(c, snapshot(c, lobby));
      if (tick % 16 === 0) send(c, leaderboardMsg(c));
    }
    powersDirty = false; orbsDirty = false;
    eatenTick = []; deathsTick = [];
  }
  if (tick % TICK === 0) for (const c of clients) c.msgs = 0;
}
function loop() {
  const now = process.hrtime.bigint();
  acc += Number(now - lastTime) / 1e9; lastTime = now;
  if (acc > 0.25) acc = 0.25;
  while (acc >= DT) { const t0 = process.hrtime.bigint(); gameTick(); acc -= DT; const ms = Number(process.hrtime.bigint() - t0) / 1e6; perf.sum += ms; perf.n++; if (ms > 25) slow++; }
  // sleep until the next tick is due instead of polling every few ms: on a 0.1-CPU host idle wakeups eat the CPU budget
  setTimeout(loop, Math.max(1, Math.floor((DT - acc) * 1000)));
}
loop();

// ---------------- http ----------------
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.png': 'image/png', '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.json': 'application/json', '.webp': 'image/webp' };
function json(res, code, obj) { res.writeHead(code, { 'content-type': 'application/json', 'cache-control': 'no-store' }); res.end(JSON.stringify(obj)); }
function isAdmin(req) {
  if (!CFG.adminKey) return false;
  const k = String(req.headers['x-admin-key'] || '');
  const a = Buffer.from(k), b = Buffer.from(CFG.adminKey);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}
function readBody(req) {
  return new Promise((ok, bad) => {
    let s = ''; req.on('data', d => { s += d; if (s.length > 10000) { bad(new Error('too big')); req.destroy(); } });
    req.on('end', () => { try { ok(s ? JSON.parse(s) : {}); } catch (e) { bad(e); } });
  });
}
const lam = l => (l == null ? null : l / 1e9);
function publicHistory() {
  return DB.history.filter(h => h.survivors !== undefined).slice(0, 12).map(h => ({ id: h.id, end: h.end, poolSol: lam(h.poolLamports), survivors: h.survivors,
    winners: h.winners.slice(0, 5).map(w => ({ name: w.name, wallet: shortAddr(w.wallet), mass: w.mass, sol: lam(w.l) })) }));
}

const server = http.createServer(async (req, res) => {
  try {
    const url = new URL(req.url, 'http://x');
    const p = url.pathname;
    if (p === '/api/status' && req.method === 'GET') {
      const lamports = await vaultLamports();
      return json(res, 200, {
        round: { id: DB.round.id, start: DB.round.start, end: DB.round.end, minutes: CFG.roundMinutes, minAliveSec: CFG.minAliveSec, splitMode: CFG.splitMode,
          qualifiedNow: snakes.filter(s => isEligible(s, Date.now())).length },
        vault: { wallet: CFG.feeWallet, sol: lam(lamports), poolSol: lamports == null && CFG.feeWallet ? null : lam(poolFrom(lamports)) },
        tokenCa: CFG.tokenCa, online: clients.size, history: publicHistory(),
        perf: { tickMs: perf.avg, slowTicks: slow, snakes: snakes.length, foods: foods.size },
        orbs: { enabled: orbsOn() && orbBudgetLeft() > 0, percent: CFG.orbPercent, valueSol: CFG.orbValueSol, surviveSec: CFG.surviveSec, dailySol: CFG.orbDailySol,
          leftTodaySol: lam(orbBudgetLeft()), onMap: solOrbs.length },
        banks: DB.banks.slice(0, 8).map(b => ({ name: b.name, sol: lam(b.l), at: b.at })),
        payouts: DB.payouts.slice(0, 8).map(p => ({ name: p.name, wallet: shortAddr(p.wallet), sol: lam(p.l), sig: p.sig, at: p.at })),
      });
    }
    if (p === '/api/claim') {
      if (req.method === 'GET') {
        const c = DB.claims[url.searchParams.get('token') || ''];
        return json(res, 200, { sol: lam(c ? c.l : 0) });
      }
      if (req.method === 'POST') {
        const b = await readBody(req);
        const token = String(b.token || ''), wallet = String(b.wallet || '').trim();
        if (!isWallet(wallet)) return json(res, 400, { error: 'That is not a valid Solana address' });
        const c = DB.claims[token];
        if (!c || c.l <= 0) return json(res, 404, { error: 'Nothing to claim' });
        const bal = credit(wallet, c.name, c.l); const got = c.l;
        delete DB.claims[token];
        // a live snake using this token switches to the wallet so later winnings go straight there
        for (const s of snakes) if (s.alive && s.claim === token && !s.wallet) s.wallet = wallet;
        save();
        return json(res, 200, { ok: true, claimedSol: lam(got), owedSol: lam(bal.banked - bal.paid) });
      }
    }
    if (p === '/api/balance' && req.method === 'GET') {
      const w = url.searchParams.get('w') || '';
      if (!isWallet(w)) return json(res, 400, { error: 'bad wallet' });
      const b = DB.balances[w] || { banked: 0, paid: 0 };
      return json(res, 200, { bankedSol: lam(b.banked), paidSol: lam(b.paid), owedSol: lam(b.banked - b.paid) });
    }
    if (p.startsWith('/api/admin/')) {
      if (!isAdmin(req)) return json(res, 403, { error: CFG.adminKey ? 'bad admin key' : 'admin disabled: set ADMIN_KEY' });
      if (p === '/api/admin/state' && req.method === 'GET') {
        return json(res, 200, { round: { id: DB.round.id, start: DB.round.start, end: DB.round.end },
          history: DB.history.filter(h => h.survivors !== undefined).slice(0, 30), config: { ...CFG, adminKey: '***' }, slowTicks: slow,
          balances: Object.entries(DB.balances).map(([wallet, b]) => ({ wallet, name: b.name, banked: b.banked, paid: b.paid, owed: b.banked - b.paid }))
            .filter(b => b.owed > 0).sort((a, b) => b.owed - a.owed),
          payouts: DB.payouts.slice(0, 50), orbsToday: { issued: DB.orbDay.issued, left: orbBudgetLeft() } });
      }
      if (p === '/api/admin/payout' && req.method === 'POST') {
        const b = await readBody(req);
        const w = String(b.wallet || ''), sig = String(b.sig || '').trim(), l = Math.floor(+b.lamports);
        const bal = DB.balances[w];
        if (!bal) return json(res, 404, { error: 'no balance for that wallet' });
        if (!isSig(sig)) return json(res, 400, { error: 'that is not a transaction signature' });
        if (!(l > 0) || l > bal.banked - bal.paid) return json(res, 400, { error: 'amount must be > 0 and not more than owed' });
        if (DB.payouts.some(x => x.sig === sig)) return json(res, 400, { error: 'that signature is already recorded' });
        bal.paid += l;
        DB.payouts.unshift({ wallet: w, name: bal.name, l, sig, at: Date.now() }); if (DB.payouts.length > 500) DB.payouts.length = 500;
        save(); return json(res, 200, { ok: true, owed: bal.banked - bal.paid });
      }
      if (p === '/api/admin/end-round' && req.method === 'POST') { await endRound(); return json(res, 200, { ok: true, round: DB.round.id }); }
      return json(res, 404, { error: 'unknown' });
    }
    // static
    let file = p === '/' ? '/index.html' : p === '/admin' ? '/admin.html' : p;
    const fp = path.normalize(path.join(PUBLIC_DIR, decodeURIComponent(file)));
    if (!fp.startsWith(PUBLIC_DIR + path.sep)) { res.writeHead(403); return res.end(); }
    fs.readFile(fp, (err, data) => {
      if (err) { res.writeHead(404, { 'content-type': 'text/plain' }); return res.end('not found'); }
      res.writeHead(200, { 'content-type': MIME[path.extname(fp)] || 'application/octet-stream', 'cache-control': 'no-cache', 'x-content-type-options': 'nosniff' });
      res.end(data);
    });
  } catch (e) { console.error(e); if (!res.headersSent) json(res, 500, { error: 'server error' }); }
});

const wss = new WebSocketServer({ server, path: '/ws', maxPayload: 2048 });
wss.on('connection', (ws, req) => {
  const ip = clientIp(req);
  const n = (ipCount.get(ip) || 0) + 1;
  if (n > CFG.maxPerIp) { ws.close(1008, 'too many connections'); return; }
  ipCount.set(ip, n);
  const c = { ws, ip, snake: null, vw: 900, vh: 600, knownS: new Set(), knownF: new Set(), msgs: 0, deadAt: 0, needPowers: true };
  clients.add(c);
  send(c, { t: 'hello', wx: WX, wy: WY, tick: TICK, rid: DB.round.id, rend: DB.round.end, minAliveSec: CFG.minAliveSec, surviveSec: CFG.surviveSec });
  ws.on('message', d => onMessage(c, d.toString()));
  ws.on('close', () => {
    clients.delete(c);
    const k = (ipCount.get(ip) || 1) - 1; if (k <= 0) ipCount.delete(ip); else ipCount.set(ip, k);
    if (c.snake && c.snake.alive) { c.snake.client = null; kill(c.snake, null); }
  });
  ws.on('error', () => {});
});

loadRemote().then(() => {
  save();
  server.listen(CFG.port, () => {
    console.log(`SOLTHER.io running on http://localhost:${CFG.port}`);
    if (!CFG.feeWallet) console.log('  FEE_WALLET not set: prize pool will show as "not configured"');
    if (!CFG.adminKey) console.log('  ADMIN_KEY not set: admin panel disabled');
    if (!UP_URL) console.log('  Upstash not set: state is only in ' + STATE_FILE);
    if (DEV_FAKE_VAULT != null) console.log('  !!! DEV_FAKE_VAULT_SOL is set: the pool uses a FAKE balance. Never set this in production.');
  });
}, e => { console.error('Could not load state from Upstash, not starting:', e.message); process.exit(1); });
async function shutdown() { save(); try { await pushRemote(); await pushRemote(); } catch {} process.exit(0); }
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
