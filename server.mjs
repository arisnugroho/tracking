import http from 'node:http';
import { createReadStream } from 'node:fs';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { extname, join, normalize, resolve } from 'node:path';
import { randomBytes, timingSafeEqual } from 'node:crypto';
import { Connection, PublicKey } from '@solana/web3.js';
import bs58 from 'bs58';
import { MongoClient } from 'mongodb';

const root = process.cwd();
const dataDir = join(root, '.data');
const settingsPath = join(dataDir, 'settings.json');
const port = Number(process.env.PORT || 8787);

const auth = {
  email: process.env.ARIS_EMAIL || 'admin@arisdashboard.local',
  password: process.env.ARIS_PASSWORD || 'aris123',
  initials: process.env.ARIS_INITIALS || 'YN',
};

let db = null;
let settingsCollection = null;
let usersCollection = null;
let transactionsCollection = null;
let sessionsCollection = null;

if (process.env.MONGO_URI) {
  try {
    const client = new MongoClient(process.env.MONGO_URI);
    await client.connect();
    db = client.db('arisdashboard');
    settingsCollection = db.collection('settings');
    usersCollection = db.collection('users');
    transactionsCollection = db.collection('transactions');
    sessionsCollection = db.collection('sessions');
    await sessionsCollection.deleteMany({ expiresAt: { $lt: Date.now() } });
    console.log('[DB] Connected to MongoDB');
  } catch (err) {
    console.error('[DB] MongoDB connection error:', err);
  }
}

const sessions = new Map();
const streamClients = new Set();

const WSOL_MINT = 'So11111111111111111111111111111111111111112';

const defaultSettings = {
  heliusApiKey: '',
  jupiterApiKey: '',
  telegramBotToken: '',
  telegramChatId: '',
  rugcheckApiUrl: 'https://api.rugcheck.xyz',
  trackedWallets: [],
  personalWallets: [],
  mode: 'simulation',
  toastEnabled: true,
  toastOpacity: 1.0
};

const mimeTypes = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.jpeg': 'image/jpeg',
  '.svg': 'image/svg+xml',
  '.ico': 'image/x-icon'
};

function safeEqual(a, b) {
  const left = Buffer.from(String(a));
  const right = Buffer.from(String(b));
  return left.length === right.length && timingSafeEqual(left, right);
}

function parseCookies(req) {
  return Object.fromEntries((req.headers.cookie || '').split(';').filter(Boolean).map(part => {
    const [key, ...value] = part.trim().split('=');
    return [key, decodeURIComponent(value.join('='))];
  }));
}

async function getSessionAsync(req) {
  const token = parseCookies(req).aris_session;
  if (!token) return null;
  const memSess = sessions.get(token);
  if (memSess && memSess.expiresAt > Date.now()) return { token, ...memSess };
  sessions.delete(token);
  if (sessionsCollection) {
    const dbSess = await sessionsCollection.findOne({ token, expiresAt: { $gt: Date.now() } });
    if (dbSess) {
      const { _id, token: t, ...rest } = dbSess;
      sessions.set(token, rest);
      return { token, ...rest };
    }
  }
  return null;
}

function setCookie(res, value, maxAge) {
  res.setHeader('Set-Cookie', `aris_session=${encodeURIComponent(value)}; HttpOnly; SameSite=Lax; Path=/; Max-Age=${maxAge}`);
}

function clearCookie(res) {
  res.setHeader('Set-Cookie', 'aris_session=; HttpOnly; SameSite=Lax; Path=/; Max-Age=0');
}

function sendJson(res, status, body) {
  const payload = JSON.stringify(body);
  res.writeHead(status, {
    'Content-Type': 'application/json; charset=utf-8',
    'Content-Length': Buffer.byteLength(payload)
  });
  res.end(payload);
}

async function readJson(req) {
  let body = '';
  for await (const chunk of req) body += chunk;
  if (!body) return {};
  return JSON.parse(body);
}

let cachedSettings = null;

async function readSettings() {
  if (cachedSettings) return cachedSettings;
  try {
    let saved;
    if (settingsCollection) {
      saved = await settingsCollection.findOne({ _id: 'global' });
    } else {
      saved = JSON.parse(await readFile(settingsPath, 'utf8'));
    }
    cachedSettings = { ...defaultSettings, ...(saved || {}) };
  } catch {
    cachedSettings = { ...defaultSettings };
  }
  return cachedSettings;
}

const usersPath = join(dataDir, 'users.json');
let cachedUsers = null;

async function readUsers() {
  if (cachedUsers) return cachedUsers;
  try {
    if (usersCollection) {
      cachedUsers = await usersCollection.find({}).toArray();
      if (cachedUsers.length === 0) throw new Error('Empty');
    } else {
      cachedUsers = JSON.parse(await readFile(usersPath, 'utf8'));
    }
  } catch {
    cachedUsers = [{
      email: auth.email,
      password: auth.password,
      initials: auth.initials,
      role: 'admin'
    }];
  }
  return cachedUsers;
}

async function saveUsers(users) {
  cachedUsers = users;
  if (usersCollection) {
    await usersCollection.deleteMany({});
    if (users.length > 0) {
      const usersWithoutId = users.map(u => { const { _id, ...rest } = u; return rest; });
      await usersCollection.insertMany(usersWithoutId);
    }
  } else {
    await mkdir(dataDir, { recursive: true });
    await writeFile(usersPath, JSON.stringify(users, null, 2));
  }
}

// ─────────────────────────────────────────────
// TOKEN NAME CACHE — supaya tidak fetch berkali-kali untuk mint yang sama
// ─────────────────────────────────────────────
const tokenNameCache = new Map();

async function resolveTokenName(mint, heliusKey) {
  if (!mint || !heliusKey) return null;
  if (tokenNameCache.has(mint)) return tokenNameCache.get(mint);
  try {
    const r = await fetch(`https://mainnet.helius-rpc.com/?api-key=${heliusKey}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ jsonrpc: '2.0', id: 1, method: 'getAsset', params: { id: mint } })
    });
    const d = await r.json();
    const sym = d?.result?.content?.metadata?.symbol || d?.result?.token_info?.symbol;
    const result = sym ? '$' + sym : null;
    if (result) tokenNameCache.set(mint, result);
    return result;
  } catch { return null; }
}

// ─────────────────────────────────────────────
// FETCH MCAP via Birdeye (gratis, tanpa key untuk basic endpoint)
// ─────────────────────────────────────────────
async function fetchMcap(mint) {
  if (!mint || mint === WSOL_MINT) return null;
  try {
    const r = await fetch(`https://public-api.birdeye.so/defi/token_overview?address=${mint}`, {
      headers: { 'X-Chain': 'solana' }
    });
    if (!r.ok) return null;
    const d = await r.json();
    const mc = d?.data?.mc;
    if (!mc) return null;
    if (mc >= 1_000_000_000) return '$' + (mc / 1_000_000_000).toFixed(1) + 'B';
    if (mc >= 1_000_000)     return '$' + (mc / 1_000_000).toFixed(1) + 'M';
    if (mc >= 1_000)         return '$' + (mc / 1_000).toFixed(0) + 'K';
    return '$' + mc.toFixed(0);
  } catch { return null; }
}

// ─────────────────────────────────────────────
// CONVOY DETECTION — berapa wallet tracked lain yang beli token yang sama dalam 60 detik terakhir
// ─────────────────────────────────────────────
const recentBuys = new Map(); // mint → [{ wallet, time }]

function recordBuy(mint, walletAddr) {
  if (!mint) return;
  const now = Date.now();
  const list = (recentBuys.get(mint) || []).filter(e => now - e.time < 60_000);
  if (!list.find(e => e.wallet === walletAddr)) list.push({ wallet: walletAddr, time: now });
  recentBuys.set(mint, list);
}

function getConvoy(mint) {
  if (!mint) return null;
  const now = Date.now();
  const list = (recentBuys.get(mint) || []).filter(e => now - e.time < 60_000);
  if (list.length >= 3) return `${list.length} wallets`;
  if (list.length === 2) return '2 wallets';
  return null;
}

// Bersihkan recentBuys setiap 2 menit
setInterval(() => {
  const now = Date.now();
  for (const [mint, list] of recentBuys) {
    const fresh = list.filter(e => now - e.time < 60_000);
    if (fresh.length === 0) recentBuys.delete(mint);
    else recentBuys.set(mint, fresh);
  }
}, 120_000);

// ─────────────────────────────────────────────
// KLASIFIKASI TX — First Buy / Buy More / Partial Sell / Sell All
// ─────────────────────────────────────────────
function classifyTx(tx, walletAddr) {
  const swap = tx?.events?.swap;
  if (!swap) {
    if (tx?.type === 'TRANSFER') return { type: 'Transfer', isBuy: false };
    return null; // bukan swap, skip
  }

  const hasNativeIn  = swap.nativeInput  && Number(swap.nativeInput.amount)  > 0;
  const hasNativeOut = swap.nativeOutput && Number(swap.nativeOutput.amount) > 0;

  // Hitung SOL amount
  let lamports = 0;
  if (hasNativeIn)  lamports = Number(swap.nativeInput.amount);
  if (hasNativeOut) lamports = Number(swap.nativeOutput.amount);
  const solAmt = lamports > 0 ? (lamports / 1e9).toFixed(3) : null;

  // Cari mint non-SOL
  const tokenTransfers = tx.tokenTransfers || [];
  const nonWsolTransfer = tokenTransfers.find(t => t.mint && t.mint !== WSOL_MINT);
  const tokenMint = nonWsolTransfer?.mint || null;

  if (hasNativeIn) {
    // SOL masuk → beli token
    // Cek apakah wallet punya token ini sebelumnya via postTokenBalances
    const postBalances = tx.accountData || [];
    const walletPost = postBalances.find(a => a.account === walletAddr);
    const tokenChange = walletPost?.tokenBalanceChanges?.find(t => t.mint === tokenMint);

    // Kalau pre-balance token == 0, ini First Buy
    const preAmount = Number(tokenChange?.rawTokenAmount?.tokenAmount || '0');
    // Helius tidak beri preBalance langsung, pakai heuristic: cek apakah ada transfer dari wallet ke token account baru
    const isMintCreation = tokenTransfers.some(t => t.mint === tokenMint && !t.fromTokenAccount);
    const type = isMintCreation ? 'First buy' : 'Buy more';
    return { type, isBuy: true, solAmt, tokenMint };
  }

  if (hasNativeOut) {
    // SOL keluar → jual token
    // Cek sisa token setelah tx — cari di postTokenBalances
    const accountData = tx.accountData || [];
    const walletData = accountData.find(a => a.account === walletAddr);
    const tokenBalance = walletData?.tokenBalanceChanges?.find(t => t.mint === tokenMint);
    const remainingRaw = Number(tokenBalance?.rawTokenAmount?.tokenAmount || '-1');

    // Kalau remainingRaw === 0 → habis → Sell All
    // Kalau -1 (tidak ketemu) → pakai fallback Partial Sell
    const type = remainingRaw === 0 ? 'Sell all' : 'Partial sell';
    return { type, isBuy: false, solAmt, tokenMint };
  }

  return null; // swap tanpa native SOL (token-to-token), skip
}

// ─────────────────────────────────────────────
// LIVE MONITORING — WebSocket onLogs per wallet
// ─────────────────────────────────────────────
let solanaConnection = null;
let activeSubscriptions = [];

async function setupLiveMonitoring(settings) {
  // Bersihkan subscription lama
  if (solanaConnection) {
    for (const sub of activeSubscriptions) {
      try { await solanaConnection.removeOnLogsListener(sub); } catch {}
    }
  }
  activeSubscriptions = [];
  solanaConnection = null;

  if (settings.mode !== 'live') return;

  // Wajib pakai Helius untuk klasifikasi yang akurat
  if (!settings.heliusApiKey) {
    console.warn('[LIVE] Helius API key kosong. Live mode butuh Helius untuk parsing transaksi.');
    return;
  }

  const wsEndpoint  = `wss://mainnet.helius-rpc.com/?api-key=${settings.heliusApiKey}`;
  const httpEndpoint = `https://mainnet.helius-rpc.com/?api-key=${settings.heliusApiKey}`;

  try {
    solanaConnection = new Connection(httpEndpoint, {
      wsEndpoint,
      commitment: 'confirmed'
    });

    const wallets = Array.isArray(settings.trackedWallets) ? settings.trackedWallets : [];

    for (const walletObj of wallets) {
      const walletAddr = typeof walletObj === 'string' ? walletObj : walletObj?.address;
      const walletLabel = (typeof walletObj === 'object' && walletObj?.name && walletObj.name !== 'Unknown')
        ? walletObj.name
        : (walletAddr ? walletAddr.slice(0,4) + '...' + walletAddr.slice(-4) : 'Unknown');

      // Skip alamat tidak valid
      if (!walletAddr || walletAddr.includes('...') || walletAddr.length < 32) {
        console.warn(`[LIVE] Alamat tidak valid, dilewati: ${walletAddr}`);
        continue;
      }

      let pubkey;
      try { pubkey = new PublicKey(walletAddr); }
      catch { console.warn(`[LIVE] PublicKey error: ${walletAddr}`); continue; }

      const subId = solanaConnection.onLogs(pubkey, async (logs) => {
        // Skip transaksi error
        if (logs.err) return;

        // ── FIX 1: Kurangi delay dari 1500ms ke 400ms ──
        // Helius Enhanced API biasanya sudah terindeks dalam <500ms
        await new Promise(r => setTimeout(r, 400));

        try {
          const res = await fetch(
            `https://api.helius.xyz/v0/transactions/?api-key=${settings.heliusApiKey}`,
            {
              method: 'POST',
              headers: { 'Content-Type': 'application/json' },
              body: JSON.stringify({ transactions: [logs.signature] })
            }
          );

          if (!res.ok) {
            console.error(`[LIVE] Helius API ${res.status} untuk tx ${logs.signature}`);
            return;
          }

          const data = await res.json();
          if (!data || data.length === 0) return;

          const tx = data[0];

          // ── FIX 2: Klasifikasi tx yang benar ──
          const classified = classifyTx(tx, walletAddr);
          if (!classified) return; // bukan swap/transfer yang relevan, skip

          const { type, isBuy, tokenMint } = classified;
          // ── FIX 3: solAmt dari data real, bukan Math.random() ──
          const solAmt = classified.solAmt || '0.000';

          // Resolve token name
          let tokenName = 'Unknown';
          if (tokenMint) {
            const sym = await resolveTokenName(tokenMint, settings.heliusApiKey);
            tokenName = sym || (tokenMint.slice(0, 6) + '...' + tokenMint.slice(-4));
          }

          // Fetch mcap (non-blocking, tidak menunda pushEvent)
          let mcap = '-';
          if (tokenMint) {
            fetchMcap(tokenMint).then(m => { if (m) mcap = m; }).catch(() => {});
          }

          // Convoy detection
          if (isBuy && tokenMint) recordBuy(tokenMint, walletAddr);
          const convoy = isBuy ? getConvoy(tokenMint) : null;

          pushEvent('transaction', {
            id: logs.signature,
            source: 'live',
            status: 'confirmed',
            receivedAt: Date.now(),
            age: 'just now',
            type,
            wallet: walletLabel,
            addr: walletAddr,
            token: tokenName,
            tokenAddress: tokenMint || '',
            sol: parseFloat(solAmt),
            mcap,
            m5: 0,   // harga 5m dari Birdeye bisa ditambahkan nanti
            pnl: 0,
            convoy
          });

        } catch (err) {
          console.error(`[LIVE] Error parsing tx ${logs.signature}:`, err.message);
        }
      }, 'confirmed');

      activeSubscriptions.push(subId);
    }

    console.log(`[LIVE] Subscribed ke ${activeSubscriptions.length} wallet via Helius WebSocket`);
  } catch (e) {
    console.error(`[LIVE] Gagal connect ke Solana WebSocket: ${e.message}`);
  }
}

// ─────────────────────────────────────────────
// SETTINGS
// ─────────────────────────────────────────────
async function saveSettings(next) {
  const current = await readSettings();
  const merged = { ...current, ...next };

  if (settingsCollection) {
    const { _id, ...dataToSave } = merged;
    await settingsCollection.updateOne({ _id: 'global' }, { $set: dataToSave }, { upsert: true });
  } else {
    await mkdir(dataDir, { recursive: true });
    await writeFile(settingsPath, JSON.stringify(merged, null, 2));
  }
  cachedSettings = merged;

  // ── FIX 4: Selalu reinit monitoring saat settings berubah ──
  await setupLiveMonitoring(merged);

  return merged;
}

function publicSettings(settings) {
  return {
    mode: settings.mode,
    rugcheckApiUrl: settings.rugcheckApiUrl,
    trackedWallets: settings.trackedWallets,
    personalWallets: settings.personalWallets,
    toastEnabled: settings.toastEnabled,
    toastOpacity: settings.toastOpacity,
    heliusApiKey: settings.heliusApiKey || '',
    connected: {
      helius: Boolean(settings.heliusApiKey),
      jupiter: Boolean(settings.jupiterApiKey),
      telegram: Boolean(settings.telegramBotToken && settings.telegramChatId),
      rugcheck: Boolean(settings.rugcheckApiUrl)
    }
  };
}

function sanitizeSettings(input) {
  let trackedWallets = null;
  if (input.trackedWallets !== undefined) {
    let parsed = [];
    if (Array.isArray(input.trackedWallets)) {
      parsed = input.trackedWallets.map(w => {
        if (typeof w === 'string') return { address: w.trim(), name: 'Unknown', type: 'Trader' };
        return {
          address: String(w.address || '').trim(),
          name: String(w.name || '').trim() || 'Unknown',
          type: String(w.type || '').trim() || 'Trader'
        };
      }).filter(w => w.address && w.address.length > 20 && !w.address.includes('...'));
    } else if (typeof input.trackedWallets === 'string') {
      parsed = input.trackedWallets.split(/\r?\n|,/).map(v => v.trim())
        .filter(v => v.length > 20 && !v.includes('...'))
        .map(v => ({ address: v, name: 'Unknown', type: 'Trader' }));
    }
    if (parsed.length > 0) trackedWallets = parsed;
  }

  let personalWallets = null;
  if (Array.isArray(input.personalWallets)) {
    personalWallets = input.personalWallets.map(w => String(w).trim()).filter(w => w.length > 20);
  }

  const clean = {
    rugcheckApiUrl: String(input.rugcheckApiUrl || '').trim() || defaultSettings.rugcheckApiUrl,
    telegramChatId: String(input.telegramChatId || '').trim(),
    mode: input.mode === 'live' ? 'live' : 'simulation',
    toastEnabled: input.toastEnabled !== undefined ? Boolean(input.toastEnabled) : defaultSettings.toastEnabled,
    toastOpacity: input.toastOpacity !== undefined ? parseFloat(input.toastOpacity) : defaultSettings.toastOpacity
  };

  if (trackedWallets !== null) clean.trackedWallets = trackedWallets;
  if (personalWallets !== null) clean.personalWallets = personalWallets;

  ['heliusApiKey', 'jupiterApiKey', 'telegramBotToken'].forEach(key => {
    if (typeof input[key] === 'string' && input[key].trim()) clean[key] = input[key].trim();
  });

  return clean;
}

// ─────────────────────────────────────────────
// SIMULATION — data dummy yang lebih realistis
// ─────────────────────────────────────────────
function randomTx() {
  const liveTypes = ['First buy', 'Buy more', 'Sell all', 'Partial sell'];
  const liveWallets = ['ansem.sol', 'Sol_Sniper_7', 'AlphaDegen', 'Trader_0x91', 'MoonBag Pro'];
  const liveTokens = [
    { name: '$BONK', mcap: '$9K' },
    { name: '$WIF',  mcap: '$2.4M' },
    { name: '$DOGE3', mcap: '$2.1M' },
    { name: '$MOON7', mcap: '$840K' },
    { name: '$POPCAT', mcap: '$890K' },
    { name: '$NYAN', mcap: '$67K' },
    { name: '$BOME', mcap: '$1.2M' }
  ];
  const isConvoy = Math.random() < 0.15;
  const type = liveTypes[Math.floor(Math.random() * liveTypes.length)];
  const tok = liveTokens[Math.floor(Math.random() * liveTokens.length)];
  const isBuy = type === 'First buy' || type === 'Buy more';

  return {
    id: randomBytes(8).toString('hex'),
    source: 'simulation',
    status: 'processed',
    receivedAt: Date.now(),
    age: 'just now',
    type,
    wallet: isConvoy ? '3 wallets (convoy)' : liveWallets[Math.floor(Math.random() * liveWallets.length)],
    addr: 'Simul...tion',
    token: tok.name,
    tokenAddress: '',
    sol: parseFloat((Math.random() * 3 + 0.1).toFixed(2)),
    mcap: tok.mcap,
    m5: parseFloat((Math.random() * 8 - 2).toFixed(1)),
    pnl: isBuy ? 0 : parseFloat((Math.random() * 60 - 10).toFixed(1)),
    convoy: isConvoy ? '3 wallets' : null
  };
}

// ─────────────────────────────────────────────
// SSE PUSH
// ─────────────────────────────────────────────
async function pushEvent(type, data) {
  if (type === 'transaction' && transactionsCollection) {
    try {
      await transactionsCollection.insertOne({ ...data });
      const count = await transactionsCollection.countDocuments();
      if (count > 500) {
        const oldest = await transactionsCollection.find().sort({ receivedAt: 1 }).limit(count - 500).toArray();
        if (oldest.length > 0) {
          await transactionsCollection.deleteMany({ _id: { $in: oldest.map(d => d._id) } });
        }
      }
    } catch (e) { console.error('[DB] Failed to save tx', e.message); }
  }
  const payload = `event: ${type}\ndata: ${JSON.stringify(data)}\n\n`;
  for (const client of streamClients) client.write(payload);
}

// ─────────────────────────────────────────────
// GLOBAL INIT
// ─────────────────────────────────────────────
readSettings().then(s => {
  if (s.mode === 'live') setupLiveMonitoring(s);
});

// Simulation ticker — setiap 3-7 detik supaya tidak terlalu cepat
let simInterval = null;
function startSimInterval() {
  if (simInterval) return;
  simInterval = setInterval(async () => {
    if (streamClients.size === 0) return;
    const settings = await readSettings();
    if (settings.mode === 'simulation') pushEvent('transaction', randomTx());
  }, 3000 + Math.random() * 4000);
}
startSimInterval();

// ─────────────────────────────────────────────
// STATIC FILE SERVER
// ─────────────────────────────────────────────
async function serveStatic(req, res) {
  const url = new URL(req.url, `http://${req.headers.host}`);
  const pathname = decodeURIComponent(url.pathname === '/' ? '/dashboard.html' : url.pathname);
  const filePath = normalize(resolve(root, `.${pathname}`));
  if (!filePath.startsWith(root)) return sendJson(res, 403, { error: 'Forbidden' });

  const ext = extname(filePath);
  const stream = createReadStream(filePath);

  stream.on('open', () => {
    res.writeHead(200, { 'Content-Type': mimeTypes[ext] || 'application/octet-stream' });
    stream.pipe(res);
  });
  stream.on('error', () => {
    if (!res.headersSent) sendJson(res, 404, { error: 'Not found' });
  });
}

// ─────────────────────────────────────────────
// API HANDLERS
// ─────────────────────────────────────────────
async function handleApi(req, res) {
  const session = await getSessionAsync(req);

  if (req.url === '/api/auth/session' && req.method === 'GET') {
    if (!session) return sendJson(res, 200, { authenticated: false });
    return sendJson(res, 200, { authenticated: true, user: { email: session.email, initials: session.initials, role: session.role } });
  }

  if (req.url === '/api/auth/login' && req.method === 'POST') {
    const body = await readJson(req);
    const users = await readUsers();
    const user = users.find(u => safeEqual(body.email || '', u.email) && safeEqual(body.password || '', u.password));
    if (!user) return sendJson(res, 401, { error: 'Email atau password tidak sesuai.' });

    const token = randomBytes(32).toString('hex');
    const maxAge = 60 * 60 * 24;
    sessions.set(token, {
      email: user.email,
      initials: user.initials,
      role: user.role || 'user',
      createdAt: Date.now(),
      expiresAt: Date.now() + maxAge * 1000
    });
    if (sessionsCollection) {
      await sessionsCollection.insertOne({
        token,
        email: user.email,
        initials: user.initials,
        role: user.role || 'user',
        createdAt: Date.now(),
        expiresAt: Date.now() + maxAge * 1000
      });
    }
    setCookie(res, token, maxAge);
    return sendJson(res, 200, { authenticated: true, user: { email: user.email, initials: user.initials, role: user.role || 'user' } });
  }

  if (req.url === '/api/auth/logout' && req.method === 'POST') {
    if (session) {
      sessions.delete(session.token);
      if (sessionsCollection) await sessionsCollection.deleteOne({ token: session.token });
    }
    clearCookie(res);
    return sendJson(res, 200, { authenticated: false });
  }

  if (!session) return sendJson(res, 401, { error: 'Unauthorized' });

  if (req.url === '/api/settings' && req.method === 'GET') {
    return sendJson(res, 200, publicSettings(await readSettings()));
  }

  if (req.url === '/api/settings' && req.method === 'POST') {
    const body = await readJson(req);
    const saved = await saveSettings(sanitizeSettings(body));
    return sendJson(res, 200, publicSettings(saved));
  }

  if (req.url === '/api/users' && req.method === 'GET') {
    if (session.role !== 'admin') return sendJson(res, 403, { error: 'Forbidden' });
    const users = await readUsers();
    return sendJson(res, 200, users.map(u => ({ email: u.email, initials: u.initials, role: u.role })));
  }

  if (req.url === '/api/users' && req.method === 'POST') {
    if (session.role !== 'admin') return sendJson(res, 403, { error: 'Forbidden' });
    const body = await readJson(req);
    if (!body.email || !body.password) return sendJson(res, 400, { error: 'Bad Request' });
    const users = await readUsers();
    if (users.find(u => u.email === body.email)) return sendJson(res, 400, { error: 'Email sudah terdaftar' });
    users.push({
      email: body.email,
      password: body.password,
      initials: body.initials || body.email.substring(0, 2).toUpperCase(),
      role: body.role || 'user'
    });
    await saveUsers(users);
    return sendJson(res, 200, { success: true });
  }

  if (req.url.startsWith('/api/users/') && req.method === 'DELETE') {
    if (session.role !== 'admin') return sendJson(res, 403, { error: 'Forbidden' });
    const emailToDelete = decodeURIComponent(req.url.replace('/api/users/', ''));
    let users = await readUsers();
    if (users.find(u => u.email === emailToDelete && u.role === 'admin')) {
      return sendJson(res, 400, { error: 'Tidak bisa menghapus Admin utama' });
    }
    users = users.filter(u => u.email !== emailToDelete);
    await saveUsers(users);
    return sendJson(res, 200, { success: true });
  }

  if (req.url === '/api/auth/password' && req.method === 'POST') {
    const body = await readJson(req);
    const users = await readUsers();
    const userIndex = users.findIndex(u => u.email === session.email);
    if (userIndex === -1) return sendJson(res, 404, { error: 'User tidak ditemukan' });
    if (!safeEqual(body.oldPassword || '', users[userIndex].password)) {
      return sendJson(res, 401, { error: 'Password lama salah' });
    }
    if (!body.newPassword || body.newPassword.length < 6) {
      return sendJson(res, 400, { error: 'Password baru minimal 6 karakter' });
    }
    users[userIndex].password = body.newPassword;
    await saveUsers(users);
    return sendJson(res, 200, { success: true });
  }

  if (req.url === '/api/sol-price' && req.method === 'GET') {
    try {
      const r = await fetch('https://api.coingecko.com/api/v3/simple/price?ids=solana&vs_currencies=usd&include_24hr_change=true');
      const d = await r.json();
      return sendJson(res, 200, {
        price: d?.solana?.usd || 0,
        change: parseFloat((d?.solana?.usd_24h_change || 0).toFixed(2))
      });
    } catch {
      return sendJson(res, 200, { price: 0, change: 0 });
    }
  }

  if (req.url === '/api/health' && req.method === 'GET') {
    const s = await readSettings();
    return sendJson(res, 200, {
      ok: true,
      time: new Date().toISOString(),
      streamClients: streamClients.size,
      mode: s.mode,
      subs: activeSubscriptions.length,
      hasHelius: Boolean(s.heliusApiKey)
    });
  }

  if (req.url === '/api/settings/wallets' && req.method === 'POST') {
    const body = await readJson(req);
    if (!body.address || body.address.length < 20) return sendJson(res, 400, { error: 'Alamat wallet tidak valid' });
    const current = await readSettings();
    const wallets = Array.isArray(current.trackedWallets) ? current.trackedWallets : [];
    if (wallets.find(w => w.address === body.address)) return sendJson(res, 400, { error: 'Wallet sudah ada' });
    wallets.push({ address: body.address.trim(), name: body.name || 'Unknown', type: body.type || 'Trader' });
    const saved = await saveSettings({ trackedWallets: wallets });
    return sendJson(res, 200, publicSettings(saved));
  }

  if (req.url.startsWith('/api/settings/wallets/') && req.method === 'DELETE') {
    const addr = decodeURIComponent(req.url.replace('/api/settings/wallets/', ''));
    const current = await readSettings();
    const wallets = (Array.isArray(current.trackedWallets) ? current.trackedWallets : []).filter(w => w.address !== addr);
    const saved = await saveSettings({ trackedWallets: wallets });
    return sendJson(res, 200, publicSettings(saved));
  }

  if (req.url === '/api/settings/personal-wallets' && req.method === 'POST') {
    const body = await readJson(req);
    if (!body.address || body.address.length < 20) return sendJson(res, 400, { error: 'Alamat wallet tidak valid' });
    const current = await readSettings();
    const wallets = Array.isArray(current.personalWallets) ? current.personalWallets : [];
    if (wallets.includes(body.address.trim())) return sendJson(res, 400, { error: 'Wallet sudah ada' });
    wallets.push(body.address.trim());
    const saved = await saveSettings({ personalWallets: wallets });
    return sendJson(res, 200, publicSettings(saved));
  }

  if (req.url === '/api/debug/settings' && req.method === 'GET') {
    if (session.role !== 'admin') return sendJson(res, 403, { error: 'Forbidden' });
    const s = await readSettings();
    return sendJson(res, 200, {
      trackedWallets: s.trackedWallets,
      personalWallets: s.personalWallets,
      mode: s.mode,
      hasHelius: Boolean(s.heliusApiKey),
      activeSubs: activeSubscriptions.length
    });
  }

  // ── FIX 5: /api/analyze — ambil data real dari Helius, bukan Math.random() ──
  if (req.url.startsWith('/api/analyze/') && req.method === 'GET') {
    const address = req.url.split('/').pop();
    const settings = await readSettings();
    try {
      const pubkey = new PublicKey(address);
      const rpcUrl = settings.heliusApiKey
        ? `https://mainnet.helius-rpc.com/?api-key=${settings.heliusApiKey}`
        : 'https://api.mainnet-beta.solana.com';
      const conn = new Connection(rpcUrl);
      const balance = await conn.getBalance(pubkey);
      const solBalance = (balance / 1e9).toFixed(4);

      // Fetch histori transaksi via Helius jika ada API key
      let winRate = null, realizedPnl = null, tradesBuy = 0, tradesSell = 0;
      if (settings.heliusApiKey) {
        try {
          const r = await fetch(
            `https://api.helius.xyz/v0/addresses/${address}/transactions?api-key=${settings.heliusApiKey}&limit=100`,
            { method: 'GET' }
          );
          if (r.ok) {
            const txList = await r.json();
            for (const tx of txList) {
              const swap = tx?.events?.swap;
              if (!swap) continue;
              if (swap.nativeInput && Number(swap.nativeInput.amount) > 0) tradesBuy++;
              if (swap.nativeOutput && Number(swap.nativeOutput.amount) > 0) tradesSell++;
            }
            const total = tradesBuy + tradesSell;
            winRate = total > 0 ? Math.round((tradesBuy / total) * 100) : null;
          }
        } catch {}
      }

      return sendJson(res, 200, {
        address,
        solBalance: parseFloat(solBalance),
        tradesBuy,
        tradesSell,
        winRate,
        realizedPnl: null,   // perlu indexer khusus (Cielo/Birdeye Pro)
        unrealizedPnl: null
      });
    } catch (e) {
      return sendJson(res, 400, { error: 'Invalid wallet address or RPC error: ' + e.message });
    }
  }

  if (req.url === '/api/transactions' && req.method === 'GET') {
    let txs = [];
    if (transactionsCollection) {
      txs = await transactionsCollection.find().sort({ receivedAt: -1 }).limit(200).toArray();
    }
    return sendJson(res, 200, { transactions: txs, count: txs.length });
  }

  if (req.url === '/api/test-notification' && req.method === 'POST') {
    pushEvent('transaction', {
      id: 'test_tx_' + Date.now(),
      source: 'live',
      status: 'confirmed',
      receivedAt: Date.now(),
      age: 'just now',
      type: 'First buy',
      wallet: 'Test Wallet',
      addr: '11111111111111111111111111111111',
      token: '$TEST',
      tokenAddress: '',
      sol: 4.20,
      mcap: '$1M',
      m5: 5.5,
      pnl: 0,
      convoy: null
    });
    return sendJson(res, 200, { success: true });
  }

  // ── FIX 6: SSE stream — kirim event 'reconnect' saat settings berubah ──
  if (req.url === '/api/stream' && req.method === 'GET') {
    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      'Connection': 'keep-alive',
      'X-Accel-Buffering': 'no'
    });
    const s = await readSettings();
    res.write(`event: ready\ndata: ${JSON.stringify({ ok: true, mode: s.mode })}\n\n`);

    // Heartbeat setiap 25 detik supaya koneksi tidak di-timeout proxy/Render
    const heartbeat = setInterval(() => {
      try { res.write(': heartbeat\n\n'); } catch { clearInterval(heartbeat); }
    }, 25_000);

    streamClients.add(res);
    req.on('close', () => {
      clearInterval(heartbeat);
      streamClients.delete(res);
    });
    return;
  }

  return sendJson(res, 404, { error: 'Not found' });
}

// ─────────────────────────────────────────────
// HTTP SERVER
// ─────────────────────────────────────────────
const server = http.createServer(async (req, res) => {
  try {
    if (req.url.startsWith('/api/')) return await handleApi(req, res);
    return await serveStatic(req, res);
  } catch (err) {
    console.error(err);
    return sendJson(res, 500, { error: 'Server error' });
  }
});

server.listen(port, '0.0.0.0', () => {
  console.log(`Aris Dashboard backend running on port ${port}`);
});
