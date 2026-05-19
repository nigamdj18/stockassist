# AI Options Trading Assistant — Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build an AI-powered Indian stock market options trading assistant — Angel One SmartAPI feeds live data, Claude AI finds trade setups, user confirms suggestions, orders execute on Angel One.

**Architecture:** Monorepo with `server/` (Node.js + Express + node-cron AI agent) and `client/` (React + Vite). Backend proxies all Angel One calls and pushes real-time updates to frontend via WebSocket. PostgreSQL stores all suggestions, orders, positions and AI reasoning permanently.

**Tech Stack:** React 18, Vite, React Router 6, Recharts, Axios (client) | Node.js 20, Express, pg, @anthropic-ai/sdk, node-cron, ws, axios, dotenv, totp-generator (server) | PostgreSQL 15 | Jest + supertest (server tests) | Vitest (client tests)

---

## File Map

```
stock/
├── server/
│   ├── package.json
│   ├── .env.example
│   ├── src/
│   │   ├── index.js               # Express entry point, mounts routes + WS
│   │   ├── config.js              # Reads .env, exports constants
│   │   ├── db/
│   │   │   ├── index.js           # pg Pool singleton
│   │   │   └── schema.sql         # All CREATE TABLE statements
│   │   ├── angel/
│   │   │   ├── auth.js            # Login, token cache, TOTP refresh
│   │   │   ├── optionChain.js     # getOptionChain(index, expiry)
│   │   │   ├── quotes.js          # WebSocket smart stream LTP
│   │   │   └── orders.js          # placeOrder, squareOff
│   │   ├── agent/
│   │   │   ├── scanner.js         # Entry scan: OI, IV, EMA logic
│   │   │   ├── analyzer.js        # Claude API call, returns suggestion
│   │   │   ├── monitor.js         # Position monitor, exit alerts
│   │   │   └── scheduler.js       # node-cron wiring
│   │   ├── routes/
│   │   │   ├── suggestions.js     # GET /suggestions, POST /suggestions/:id/confirm|skip
│   │   │   ├── positions.js       # GET /positions, POST /positions/:id/exit
│   │   │   ├── orders.js          # GET /orders (history)
│   │   │   ├── optionChain.js     # GET /option-chain
│   │   │   └── settings.js        # GET/PUT /settings
│   │   └── ws/
│   │       └── server.js          # WS server, broadcast helpers
│   └── tests/
│       ├── angel/auth.test.js
│       ├── angel/optionChain.test.js
│       ├── angel/orders.test.js
│       ├── agent/scanner.test.js
│       ├── agent/analyzer.test.js
│       ├── agent/monitor.test.js
│       └── routes/suggestions.test.js
├── client/
│   ├── package.json
│   ├── vite.config.js
│   └── src/
│       ├── main.jsx
│       ├── App.jsx                # Router
│       ├── api/
│       │   ├── client.js          # Axios instance
│       │   ├── suggestions.js
│       │   ├── positions.js
│       │   ├── optionChain.js
│       │   └── settings.js
│       ├── hooks/
│       │   ├── useWebSocket.js
│       │   ├── useOptionChain.js
│       │   └── usePositions.js
│       ├── components/
│       │   ├── NavBar.jsx
│       │   ├── ExitAlertBanner.jsx
│       │   ├── OptionChain/
│       │   │   ├── OptionChain.jsx
│       │   │   ├── StrikeRow.jsx
│       │   │   └── Tooltip.jsx
│       │   ├── SuggestionCard/
│       │   │   ├── SuggestionCard.jsx
│       │   │   ├── PayoffMiniChart.jsx
│       │   │   └── CountdownTimer.jsx
│       │   └── PayoffDiagram/
│       │       └── PayoffDiagram.jsx
│       └── pages/
│           ├── Dashboard.jsx
│           ├── Positions.jsx
│           ├── History.jsx
│           ├── SuggestionsLog.jsx
│           └── Settings.jsx
└── docs/
```

---

## Phase 1 — Foundation

### Task 1: Monorepo scaffold + server dependencies

**Files:**
- Create: `server/package.json`
- Create: `server/.env.example`
- Create: `server/src/config.js`
- Create: `.gitignore`

- [ ] **Step 1: Create server package.json**

```json
{
  "name": "stockassist-server",
  "version": "1.0.0",
  "type": "commonjs",
  "main": "src/index.js",
  "scripts": {
    "start": "node src/index.js",
    "dev": "nodemon src/index.js",
    "test": "jest --runInBand"
  },
  "dependencies": {
    "@anthropic-ai/sdk": "^0.39.0",
    "axios": "^1.7.0",
    "cors": "^2.8.5",
    "dotenv": "^16.4.0",
    "express": "^4.19.0",
    "node-cron": "^3.0.3",
    "pg": "^8.11.0",
    "totp-generator": "^1.0.0",
    "ws": "^8.17.0"
  },
  "devDependencies": {
    "jest": "^29.7.0",
    "nodemon": "^3.1.0",
    "supertest": "^7.0.0"
  },
  "jest": {
    "testEnvironment": "node",
    "testMatch": ["**/tests/**/*.test.js"]
  }
}
```

- [ ] **Step 2: Create .env.example**

```
ANGEL_API_KEY=
ANGEL_CLIENT_ID=
ANGEL_PASSWORD=
ANGEL_TOTP_SECRET=
DATABASE_URL=postgresql://localhost:5432/stockassist
ANTHROPIC_API_KEY=
PORT=4000
NODE_ENV=development
```

- [ ] **Step 3: Create server/src/config.js**

```js
require('dotenv').config();

module.exports = {
  port: parseInt(process.env.PORT || '4000', 10),
  databaseUrl: process.env.DATABASE_URL,
  angel: {
    apiKey: process.env.ANGEL_API_KEY,
    clientId: process.env.ANGEL_CLIENT_ID,
    password: process.env.ANGEL_PASSWORD,
    totpSecret: process.env.ANGEL_TOTP_SECRET,
    baseUrl: 'https://apiconnect.angelone.in',
  },
  anthropicApiKey: process.env.ANTHROPIC_API_KEY,
  marketOpen: { hour: 9, minute: 15 },
  marketClose: { hour: 15, minute: 30 },
  maxOpenPositions: 2,
  suggestionTtlMinutes: 15,
  scanIntervalMinutes: 5,
  monitorIntervalSeconds: 60,
};
```

- [ ] **Step 4: Update root .gitignore**

Add to existing `.gitignore`:
```
server/.env
server/node_modules/
client/node_modules/
client/dist/
```

- [ ] **Step 5: Install server dependencies**

```bash
cd "/Users/nigam/Local Sites/stock/server" && npm install
```

Expected: `node_modules/` created, no errors.

- [ ] **Step 6: Commit**

```bash
cd "/Users/nigam/Local Sites/stock"
git add server/ .gitignore
git commit -m "feat: scaffold server with dependencies and config"
```

---

### Task 2: PostgreSQL database setup

**Files:**
- Create: `server/src/db/schema.sql`
- Create: `server/src/db/index.js`

- [ ] **Step 1: Create the PostgreSQL database**

```bash
createdb stockassist
```

- [ ] **Step 2: Create server/src/db/schema.sql**

```sql
CREATE TABLE IF NOT EXISTS suggestions (
  id SERIAL PRIMARY KEY,
  index VARCHAR(20) NOT NULL,
  strike INTEGER NOT NULL,
  option_type VARCHAR(2) NOT NULL CHECK (option_type IN ('CE', 'PE')),
  expiry DATE NOT NULL,
  entry_premium NUMERIC(10,2) NOT NULL,
  target_premium NUMERIC(10,2) NOT NULL,
  stop_loss_premium NUMERIC(10,2) NOT NULL,
  estimated_profit NUMERIC(10,2) NOT NULL,
  max_loss NUMERIC(10,2) NOT NULL,
  risk_reward NUMERIC(5,2) NOT NULL,
  reasoning TEXT NOT NULL,
  status VARCHAR(10) NOT NULL DEFAULT 'pending'
    CHECK (status IN ('pending','confirmed','skipped','expired')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  expires_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
  id SERIAL PRIMARY KEY,
  suggestion_id INTEGER REFERENCES suggestions(id),
  angel_order_id VARCHAR(50),
  symbol VARCHAR(30) NOT NULL,
  strike INTEGER NOT NULL,
  option_type VARCHAR(2) NOT NULL,
  action VARCHAR(4) NOT NULL CHECK (action IN ('BUY','SELL')),
  qty INTEGER NOT NULL,
  price NUMERIC(10,2),
  status VARCHAR(20) NOT NULL DEFAULT 'placed',
  placed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS positions (
  id SERIAL PRIMARY KEY,
  order_id INTEGER REFERENCES orders(id),
  entry_price NUMERIC(10,2) NOT NULL,
  current_ltp NUMERIC(10,2),
  pnl NUMERIC(10,2) DEFAULT 0,
  pnl_pct NUMERIC(6,2) DEFAULT 0,
  status VARCHAR(10) NOT NULL DEFAULT 'open'
    CHECK (status IN ('open','closed')),
  opened_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
  closed_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS ai_reasoning (
  id SERIAL PRIMARY KEY,
  suggestion_id INTEGER REFERENCES suggestions(id),
  nifty_spot NUMERIC(10,2),
  atm_strike INTEGER,
  iv_percentile NUMERIC(5,2),
  oi_analysis TEXT,
  trend_analysis TEXT,
  claude_prompt TEXT,
  claude_response TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS trade_history (
  id SERIAL PRIMARY KEY,
  position_id INTEGER REFERENCES positions(id),
  entry_price NUMERIC(10,2) NOT NULL,
  exit_price NUMERIC(10,2) NOT NULL,
  pnl NUMERIC(10,2) NOT NULL,
  pnl_pct NUMERIC(6,2) NOT NULL,
  entry_at TIMESTAMPTZ NOT NULL,
  exit_at TIMESTAMPTZ NOT NULL,
  exit_reason VARCHAR(20) NOT NULL
    CHECK (exit_reason IN ('target','stop_loss','manual','end_of_day'))
);

CREATE TABLE IF NOT EXISTS settings (
  id INTEGER PRIMARY KEY DEFAULT 1,
  max_capital_per_trade NUMERIC(12,2) NOT NULL DEFAULT 50000,
  min_risk_reward NUMERIC(4,2) NOT NULL DEFAULT 1.5,
  preferred_expiry VARCHAR(10) NOT NULL DEFAULT 'weekly'
    CHECK (preferred_expiry IN ('weekly','monthly')),
  watch_nifty BOOLEAN NOT NULL DEFAULT TRUE,
  watch_banknifty BOOLEAN NOT NULL DEFAULT TRUE,
  max_open_positions INTEGER NOT NULL DEFAULT 2
);

INSERT INTO settings (id) VALUES (1) ON CONFLICT DO NOTHING;
```

- [ ] **Step 3: Run schema**

```bash
psql stockassist < "/Users/nigam/Local Sites/stock/server/src/db/schema.sql"
```

Expected: All tables created, no errors.

- [ ] **Step 4: Create server/src/db/index.js**

```js
const { Pool } = require('pg');
const config = require('../config');

const pool = new Pool({ connectionString: config.databaseUrl });

pool.on('error', (err) => {
  console.error('Unexpected DB error', err);
  process.exit(1);
});

module.exports = {
  query: (text, params) => pool.query(text, params),
  pool,
};
```

- [ ] **Step 5: Write failing test**

Create `server/tests/db.test.js`:
```js
const db = require('../src/db');

test('db pool connects and queries', async () => {
  const result = await db.query('SELECT 1 AS val');
  expect(result.rows[0].val).toBe(1);
});

afterAll(() => db.pool.end());
```

- [ ] **Step 6: Run test**

```bash
cd "/Users/nigam/Local Sites/stock/server" && npm test -- tests/db.test.js
```

Expected: PASS

- [ ] **Step 7: Commit**

```bash
git add server/src/db/ server/tests/db.test.js
git commit -m "feat: add PostgreSQL schema and db pool"
```

---

### Task 3: Express server skeleton

**Files:**
- Create: `server/src/ws/server.js`
- Create: `server/src/index.js`

- [ ] **Step 1: Create server/src/ws/server.js**

```js
const { WebSocketServer } = require('ws');

let wss;

function init(httpServer) {
  wss = new WebSocketServer({ server: httpServer });
  wss.on('connection', (ws) => {
    ws.on('error', console.error);
  });
}

function broadcast(type, data) {
  if (!wss) return;
  const msg = JSON.stringify({ type, data });
  wss.clients.forEach((client) => {
    if (client.readyState === 1) client.send(msg);
  });
}

module.exports = { init, broadcast };
```

- [ ] **Step 2: Create server/src/index.js**

```js
const http = require('http');
const express = require('express');
const cors = require('cors');
const config = require('./config');
const ws = require('./ws/server');

const app = express();
app.use(cors());
app.use(express.json());

app.get('/health', (_req, res) => res.json({ ok: true }));

// Routes mounted in later tasks
app.use('/api/suggestions', require('./routes/suggestions'));
app.use('/api/positions', require('./routes/positions'));
app.use('/api/orders', require('./routes/orders'));
app.use('/api/option-chain', require('./routes/optionChain'));
app.use('/api/settings', require('./routes/settings'));

const server = http.createServer(app);
ws.init(server);

server.listen(config.port, () => {
  console.log(`Server running on port ${config.port}`);
});

module.exports = { app, server };
```

- [ ] **Step 3: Create stub route files so index.js doesn't crash**

Create each of these with identical content:

`server/src/routes/suggestions.js`:
```js
const router = require('express').Router();
module.exports = router;
```

Repeat for: `positions.js`, `orders.js`, `optionChain.js`, `settings.js`

- [ ] **Step 4: Write failing test**

Create `server/tests/health.test.js`:
```js
const request = require('supertest');
const { app, server } = require('../src/index');

test('GET /health returns ok', async () => {
  const res = await request(app).get('/health');
  expect(res.status).toBe(200);
  expect(res.body.ok).toBe(true);
});

afterAll(() => server.close());
```

- [ ] **Step 5: Run test**

```bash
cd "/Users/nigam/Local Sites/stock/server" && npm test -- tests/health.test.js
```

Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add server/src/
git commit -m "feat: add Express server with WebSocket and stub routes"
```

---

### Task 4: React + Vite client scaffold

**Files:**
- Create: `client/` (Vite project)
- Create: `client/src/App.jsx`
- Create: `client/src/main.jsx`

- [ ] **Step 1: Create Vite React project**

```bash
cd "/Users/nigam/Local Sites/stock"
npm create vite@latest client -- --template react
cd client && npm install
npm install axios react-router-dom recharts
npm install -D vitest @testing-library/react @testing-library/jest-dom jsdom
```

- [ ] **Step 2: Update client/vite.config.js**

```js
import { defineConfig } from 'vite';
import react from '@vitejs/plugin-react';

export default defineConfig({
  plugins: [react()],
  server: {
    port: 3000,
    proxy: {
      '/api': 'http://localhost:4000',
      '/ws': { target: 'ws://localhost:4000', ws: true },
    },
  },
  test: {
    environment: 'jsdom',
    setupFiles: ['./src/test-setup.js'],
  },
});
```

- [ ] **Step 3: Create client/src/test-setup.js**

```js
import '@testing-library/jest-dom';
```

- [ ] **Step 4: Create client/src/App.jsx**

```jsx
import { BrowserRouter, Routes, Route, Navigate } from 'react-router-dom';
import NavBar from './components/NavBar';
import Dashboard from './pages/Dashboard';
import Positions from './pages/Positions';
import History from './pages/History';
import SuggestionsLog from './pages/SuggestionsLog';
import Settings from './pages/Settings';

export default function App() {
  return (
    <BrowserRouter>
      <NavBar />
      <Routes>
        <Route path="/" element={<Navigate to="/dashboard" replace />} />
        <Route path="/dashboard" element={<Dashboard />} />
        <Route path="/positions" element={<Positions />} />
        <Route path="/history" element={<History />} />
        <Route path="/suggestions" element={<SuggestionsLog />} />
        <Route path="/settings" element={<Settings />} />
      </Routes>
    </BrowserRouter>
  );
}
```

- [ ] **Step 5: Create stub pages and NavBar**

`client/src/components/NavBar.jsx`:
```jsx
import { NavLink } from 'react-router-dom';
const links = [
  { to: '/dashboard', label: 'Dashboard' },
  { to: '/positions', label: 'Positions' },
  { to: '/history', label: 'History' },
  { to: '/suggestions', label: 'Suggestions' },
  { to: '/settings', label: 'Settings' },
];
export default function NavBar() {
  return (
    <nav style={{ display: 'flex', gap: 16, padding: '12px 24px', background: '#0f172a' }}>
      {links.map(({ to, label }) => (
        <NavLink key={to} to={to} style={({ isActive }) => ({ color: isActive ? '#a855f7' : '#94a3b8', textDecoration: 'none', fontWeight: 600 })}>
          {label}
        </NavLink>
      ))}
    </nav>
  );
}
```

Create stub pages — repeat for Dashboard, Positions, History, SuggestionsLog, Settings:
```jsx
// client/src/pages/Dashboard.jsx
export default function Dashboard() { return <div>Dashboard</div>; }
```

- [ ] **Step 6: Update client/src/main.jsx**

```jsx
import React from 'react';
import ReactDOM from 'react-dom/client';
import App from './App';

ReactDOM.createRoot(document.getElementById('root')).render(
  <React.StrictMode><App /></React.StrictMode>
);
```

- [ ] **Step 7: Verify client runs**

```bash
cd "/Users/nigam/Local Sites/stock/client" && npm run dev
```

Open http://localhost:3000 — should show NavBar with 5 links.

- [ ] **Step 8: Commit**

```bash
cd "/Users/nigam/Local Sites/stock"
git add client/
git commit -m "feat: scaffold React+Vite client with routing and stub pages"
```

---

## Phase 2 — Angel One Integration

### Task 5: Angel One authentication

**Files:**
- Create: `server/src/angel/auth.js`
- Create: `server/tests/angel/auth.test.js`

- [ ] **Step 1: Write failing test**

Create `server/tests/angel/auth.test.js`:
```js
const auth = require('../../src/angel/auth');

test('getToken returns a token string', async () => {
  const token = await auth.getToken();
  expect(typeof token).toBe('string');
  expect(token.length).toBeGreaterThan(10);
});
```

- [ ] **Step 2: Run test — verify it fails**

```bash
cd "/Users/nigam/Local Sites/stock/server" && npm test -- tests/angel/auth.test.js
```

Expected: FAIL — module not found.

- [ ] **Step 3: Create server/src/angel/auth.js**

```js
const axios = require('axios');
const totp = require('totp-generator');
const config = require('../config');

let cachedToken = null;
let tokenExpiry = null;

async function login() {
  const totpCode = totp(config.angel.totpSecret);
  const res = await axios.post(
    `${config.angel.baseUrl}/rest/auth/angelbroking/user/v1/loginByPassword`,
    {
      clientcode: config.angel.clientId,
      password: config.angel.password,
      totp: totpCode,
    },
    {
      headers: {
        'Content-Type': 'application/json',
        Accept: 'application/json',
        'X-UserType': 'USER',
        'X-SourceID': 'WEB',
        'X-ClientLocalIP': '127.0.0.1',
        'X-ClientPublicIP': '127.0.0.1',
        'X-MACAddress': '00:00:00:00:00:00',
        'X-PrivateKey': config.angel.apiKey,
      },
    }
  );
  const { jwtToken, refreshToken } = res.data.data;
  cachedToken = jwtToken;
  tokenExpiry = Date.now() + 6 * 60 * 60 * 1000; // 6 hours
  return jwtToken;
}

async function getToken() {
  if (cachedToken && Date.now() < tokenExpiry) return cachedToken;
  return login();
}

function invalidate() {
  cachedToken = null;
  tokenExpiry = null;
}

module.exports = { getToken, invalidate };
```

- [ ] **Step 4: Run test**

```bash
npm test -- tests/angel/auth.test.js
```

Expected: PASS (requires real Angel One credentials in `.env`).

- [ ] **Step 5: Commit**

```bash
git add server/src/angel/auth.js server/tests/angel/
git commit -m "feat: Angel One authentication with TOTP and token cache"
```

---

### Task 6: Option chain fetching

**Files:**
- Create: `server/src/angel/optionChain.js`
- Create: `server/tests/angel/optionChain.test.js`
- Modify: `server/src/routes/optionChain.js`

- [ ] **Step 1: Write failing test**

Create `server/tests/angel/optionChain.test.js`:
```js
const { getOptionChain } = require('../../src/angel/optionChain');

test('getOptionChain returns strikes array', async () => {
  const data = await getOptionChain('NIFTY', 'weekly');
  expect(data).toHaveProperty('spot');
  expect(data).toHaveProperty('expiry');
  expect(Array.isArray(data.strikes)).toBe(true);
  expect(data.strikes.length).toBeGreaterThan(0);
  const strike = data.strikes[0];
  expect(strike).toHaveProperty('strikePrice');
  expect(strike).toHaveProperty('CE');
  expect(strike).toHaveProperty('PE');
});
```

- [ ] **Step 2: Run — verify FAIL**

```bash
npm test -- tests/angel/optionChain.test.js
```

Expected: FAIL — module not found.

- [ ] **Step 3: Create server/src/angel/optionChain.js**

```js
const axios = require('axios');
const auth = require('./auth');
const config = require('../config');

const SYMBOL_MAP = {
  NIFTY: { name: 'NIFTY', token: '99926000' },
  BANKNIFTY: { name: 'BANKNIFTY', token: '99926009' },
};

async function getExpiryList(index) {
  const token = await auth.getToken();
  const res = await axios.get(
    `${config.angel.baseUrl}/rest/secure/angelbroking/derivatives/v1/getCandleData`,
    {
      headers: { Authorization: `Bearer ${token}`, 'X-PrivateKey': config.angel.apiKey },
    }
  );
  return res.data;
}

async function getOptionChain(index = 'NIFTY', expiryType = 'weekly') {
  const token = await auth.getToken();
  const sym = SYMBOL_MAP[index];

  const res = await axios.post(
    `${config.angel.baseUrl}/rest/secure/angelbroking/derivatives/v1/getCandleData`,
    { name: sym.name, expirytype: expiryType === 'weekly' ? 'NEAR' : 'FAR' },
    {
      headers: {
        Authorization: `Bearer ${token}`,
        'Content-Type': 'application/json',
        Accept: 'application/json',
        'X-PrivateKey': config.angel.apiKey,
      },
    }
  );

  const raw = res.data.data;
  const spot = raw.underlyingValue;
  const expiry = raw.expiry;

  const strikeMap = {};
  for (const opt of raw.optionChainData) {
    const s = opt.strikePrice;
    if (!strikeMap[s]) strikeMap[s] = { strikePrice: s, CE: null, PE: null };
    strikeMap[s][opt.optionType] = {
      ltp: opt.lastPrice,
      oi: opt.openInterest,
      iv: opt.impliedVolatility,
      bid: opt.bidPrice,
      ask: opt.askPrice,
      change: opt.change,
      token: opt.symbolToken,
    };
  }

  const atmStrike = Math.round(spot / 50) * 50;
  const strikes = Object.values(strikeMap)
    .filter((s) => Math.abs(s.strikePrice - atmStrike) <= 500)
    .sort((a, b) => a.strikePrice - b.strikePrice);

  return { index, spot, expiry, atmStrike, strikes };
}

module.exports = { getOptionChain };
```

- [ ] **Step 4: Wire route**

Update `server/src/routes/optionChain.js`:
```js
const router = require('express').Router();
const { getOptionChain } = require('../angel/optionChain');

router.get('/', async (req, res) => {
  try {
    const { index = 'NIFTY', expiry = 'weekly' } = req.query;
    const data = await getOptionChain(index, expiry);
    res.json(data);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

module.exports = router;
```

- [ ] **Step 5: Run test**

```bash
npm test -- tests/angel/optionChain.test.js
```

Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add server/src/angel/optionChain.js server/src/routes/optionChain.js server/tests/angel/optionChain.test.js
git commit -m "feat: Angel One option chain fetching with ATM filter"
```

---

### Task 7: Order placement

**Files:**
- Create: `server/src/angel/orders.js`
- Create: `server/tests/angel/orders.test.js`
- Modify: `server/src/routes/orders.js`

- [ ] **Step 1: Write failing test**

Create `server/tests/angel/orders.test.js`:
```js
const { buildOrderPayload } = require('../../src/angel/orders');

test('buildOrderPayload returns correct structure for BUY', () => {
  const payload = buildOrderPayload({
    symbol: 'NIFTY22MAY2422400CE',
    token: '12345',
    action: 'BUY',
    qty: 50,
  });
  expect(payload.transactiontype).toBe('BUY');
  expect(payload.ordertype).toBe('MARKET');
  expect(payload.producttype).toBe('INTRADAY');
  expect(payload.exchange).toBe('NFO');
  expect(payload.quantity).toBe('50');
});
```

- [ ] **Step 2: Run — verify FAIL**

```bash
npm test -- tests/angel/orders.test.js
```

- [ ] **Step 3: Create server/src/angel/orders.js**

```js
const axios = require('axios');
const auth = require('./auth');
const config = require('../config');

function buildOrderPayload({ symbol, token, action, qty }) {
  return {
    variety: 'NORMAL',
    tradingsymbol: symbol,
    symboltoken: token,
    transactiontype: action,
    exchange: 'NFO',
    ordertype: 'MARKET',
    producttype: 'INTRADAY',
    duration: 'DAY',
    quantity: String(qty),
    price: '0',
    squareoff: '0',
    stoploss: '0',
  };
}

async function placeOrder({ symbol, token, action, qty }) {
  const jwtToken = await auth.getToken();
  const payload = buildOrderPayload({ symbol, token, action, qty });
  const res = await axios.post(
    `${config.angel.baseUrl}/rest/secure/angelbroking/order/v1/placeOrder`,
    payload,
    {
      headers: {
        Authorization: `Bearer ${jwtToken}`,
        'Content-Type': 'application/json',
        Accept: 'application/json',
        'X-PrivateKey': config.angel.apiKey,
      },
    }
  );
  if (!res.data.status) throw new Error(res.data.message || 'Order failed');
  return res.data.data.orderid;
}

module.exports = { placeOrder, buildOrderPayload };
```

- [ ] **Step 4: Run test**

```bash
npm test -- tests/angel/orders.test.js
```

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add server/src/angel/orders.js server/tests/angel/orders.test.js
git commit -m "feat: Angel One order placement with market orders"
```

---

## Phase 3 — AI Agent

### Task 8: Market scanner

**Files:**
- Create: `server/src/agent/scanner.js`
- Create: `server/tests/agent/scanner.test.js`

- [ ] **Step 1: Write failing test**

Create `server/tests/agent/scanner.test.js`:
```js
const { computeATM, filterStrikes, assessIV } = require('../../src/agent/scanner');

test('computeATM rounds to nearest 50', () => {
  expect(computeATM(22437)).toBe(22450);
  expect(computeATM(22410)).toBe(22400);
});

test('filterStrikes returns ±5 strikes around ATM', () => {
  const strikes = Array.from({ length: 20 }, (_, i) => ({
    strikePrice: 22000 + i * 50,
    CE: { oi: 1000 }, PE: { oi: 1000 },
  }));
  const filtered = filterStrikes(strikes, 22400);
  expect(filtered.length).toBe(11); // ATM ± 5
  expect(filtered[5].strikePrice).toBe(22400);
});

test('assessIV returns cheap when iv < 15', () => {
  expect(assessIV(12)).toBe('cheap');
  expect(assessIV(18)).toBe('normal');
  expect(assessIV(25)).toBe('expensive');
});
```

- [ ] **Step 2: Run — verify FAIL**

```bash
npm test -- tests/agent/scanner.test.js
```

- [ ] **Step 3: Create server/src/agent/scanner.js**

```js
const { getOptionChain } = require('../angel/optionChain');

function computeATM(spot) {
  return Math.round(spot / 50) * 50;
}

function filterStrikes(strikes, atm, range = 5) {
  const atmIdx = strikes.findIndex((s) => s.strikePrice === atm);
  if (atmIdx === -1) return strikes.slice(0, range * 2 + 1);
  return strikes.slice(Math.max(0, atmIdx - range), atmIdx + range + 1);
}

function assessIV(iv) {
  if (iv < 15) return 'cheap';
  if (iv < 22) return 'normal';
  return 'expensive';
}

function analyzeOI(strikes, atm) {
  const below = strikes.filter((s) => s.strikePrice < atm);
  const above = strikes.filter((s) => s.strikePrice > atm);
  const maxPEbelow = below.reduce((m, s) => Math.max(m, s.PE?.oi || 0), 0);
  const maxCEabove = above.reduce((m, s) => Math.max(m, s.CE?.oi || 0), 0);
  const peSupport = below.find((s) => s.PE?.oi === maxPEbelow)?.strikePrice;
  const ceResistance = above.find((s) => s.CE?.oi === maxCEabove)?.strikePrice;
  return {
    peSupport,
    ceResistance,
    summary: `Strong PE OI at ${peSupport} (support), strong CE OI at ${ceResistance} (resistance).`,
  };
}

async function runScan(index = 'NIFTY', expiryType = 'weekly') {
  const chain = await getOptionChain(index, expiryType);
  const { spot, expiry, atmStrike, strikes } = chain;

  if (!strikes.length) throw new Error('Empty option chain');

  const atmStrikes = filterStrikes(strikes, atmStrike);
  const atmData = strikes.find((s) => s.strikePrice === atmStrike);
  const ceIV = atmData?.CE?.iv || 0;
  const ivLevel = assessIV(ceIV);
  const oiAnalysis = analyzeOI(strikes, atmStrike);

  return {
    index,
    spot,
    expiry,
    atmStrike,
    ivLevel,
    ceIV,
    oiAnalysis,
    strikes: atmStrikes,
  };
}

module.exports = { computeATM, filterStrikes, assessIV, analyzeOI, runScan };
```

- [ ] **Step 4: Run test**

```bash
npm test -- tests/agent/scanner.test.js
```

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add server/src/agent/scanner.js server/tests/agent/scanner.test.js
git commit -m "feat: market scanner with ATM, OI analysis, IV assessment"
```

---

### Task 9: Claude AI analyzer

**Files:**
- Create: `server/src/agent/analyzer.js`
- Create: `server/tests/agent/analyzer.test.js`

- [ ] **Step 1: Write failing test**

Create `server/tests/agent/analyzer.test.js`:
```js
const { parseSuggestion } = require('../../src/agent/analyzer');

test('parseSuggestion extracts fields from Claude JSON', () => {
  const raw = JSON.stringify({
    strike: 22400,
    optionType: 'CE',
    entryPremium: 185,
    targetPremium: 340,
    stopLossPremium: 92,
    reasoning: 'Strong uptrend with low IV.',
  });
  const result = parseSuggestion(raw);
  expect(result.strike).toBe(22400);
  expect(result.optionType).toBe('CE');
  expect(result.entryPremium).toBe(185);
  expect(result.riskReward).toBeCloseTo(1.68, 1);
});
```

- [ ] **Step 2: Run — verify FAIL**

```bash
npm test -- tests/agent/analyzer.test.js
```

- [ ] **Step 3: Create server/src/agent/analyzer.js**

```js
const Anthropic = require('@anthropic-ai/sdk');
const config = require('../config');

const client = new Anthropic({ apiKey: config.anthropicApiKey });

function parseSuggestion(rawJson) {
  const data = JSON.parse(rawJson);
  const profit = (data.targetPremium - data.entryPremium) * 50;
  const loss = (data.entryPremium - data.stopLossPremium) * 50;
  const riskReward = profit / loss;
  return {
    strike: data.strike,
    optionType: data.optionType,
    entryPremium: data.entryPremium,
    targetPremium: data.targetPremium,
    stopLossPremium: data.stopLossPremium,
    estimatedProfit: Math.round(profit),
    maxLoss: Math.round(loss),
    riskReward: Math.round(riskReward * 100) / 100,
    reasoning: data.reasoning,
  };
}

async function analyzeScan(scanResult) {
  const { index, spot, expiry, atmStrike, ivLevel, ceIV, oiAnalysis, strikes } = scanResult;

  const chainSummary = strikes
    .map((s) => `${s.strikePrice}: CE(ltp=${s.CE?.ltp}, oi=${s.CE?.oi}, iv=${s.CE?.iv}) PE(ltp=${s.PE?.ltp}, oi=${s.PE?.oi}, iv=${s.PE?.iv})`)
    .join('\n');

  const prompt = `You are an expert Indian options trader analyzing ${index} for a paper trade opportunity.

Current market data:
- Spot price: ${spot}
- ATM strike: ${atmStrike}
- Expiry: ${expiry}
- IV level: ${ivLevel} (ATM CE IV: ${ceIV}%)
- OI Analysis: ${oiAnalysis.summary}

Option chain (ATM ± 5 strikes):
${chainSummary}

Analyze this data and recommend ONE trade if there is a clear setup (minimum risk:reward 1.5). If no clear setup exists, respond with {"noTrade": true, "reason": "..."}.

If recommending a trade, respond with ONLY valid JSON (no markdown):
{
  "strike": <number>,
  "optionType": "CE" or "PE",
  "entryPremium": <current ltp of chosen strike>,
  "targetPremium": <exit target>,
  "stopLossPremium": <stop loss level>,
  "reasoning": "<2-3 sentences in plain English explaining why this trade, referencing the OI and IV data>"
}`;

  const message = await client.messages.create({
    model: 'claude-sonnet-4-6',
    max_tokens: 500,
    messages: [{ role: 'user', content: prompt }],
  });

  const text = message.content[0].text.trim();

  let parsed;
  try {
    parsed = JSON.parse(text);
  } catch {
    throw new Error(`Claude returned non-JSON: ${text}`);
  }

  if (parsed.noTrade) return null;
  return { ...parseSuggestion(text), claudePrompt: prompt, claudeResponse: text };
}

module.exports = { analyzeScan, parseSuggestion };
```

- [ ] **Step 4: Run test**

```bash
npm test -- tests/agent/analyzer.test.js
```

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add server/src/agent/analyzer.js server/tests/agent/analyzer.test.js
git commit -m "feat: Claude AI analyzer with structured prompt and JSON parsing"
```

---

### Task 10: Position monitor + scheduler

**Files:**
- Create: `server/src/agent/monitor.js`
- Create: `server/src/agent/scheduler.js`
- Create: `server/tests/agent/monitor.test.js`

- [ ] **Step 1: Write failing test**

Create `server/tests/agent/monitor.test.js`:
```js
const { shouldExit } = require('../../src/agent/monitor');

test('shouldExit returns target when ltp >= target', () => {
  expect(shouldExit({ currentLtp: 350, entryPremium: 180, targetPremium: 340, stopLossPremium: 90 }))
    .toEqual({ exit: true, reason: 'target' });
});

test('shouldExit returns stop_loss when ltp <= stop loss', () => {
  expect(shouldExit({ currentLtp: 85, entryPremium: 180, targetPremium: 340, stopLossPremium: 90 }))
    .toEqual({ exit: true, reason: 'stop_loss' });
});

test('shouldExit returns null when in range', () => {
  expect(shouldExit({ currentLtp: 200, entryPremium: 180, targetPremium: 340, stopLossPremium: 90 }))
    .toBeNull();
});
```

- [ ] **Step 2: Run — verify FAIL**

```bash
npm test -- tests/agent/monitor.test.js
```

- [ ] **Step 3: Create server/src/agent/monitor.js**

```js
const db = require('../db');
const ws = require('../ws/server');

function shouldExit({ currentLtp, targetPremium, stopLossPremium }) {
  if (currentLtp >= targetPremium) return { exit: true, reason: 'target' };
  if (currentLtp <= stopLossPremium) return { exit: true, reason: 'stop_loss' };
  return null;
}

async function runMonitor() {
  const { rows: positions } = await db.query(
    `SELECT p.id, p.order_id, p.entry_price, o.suggestion_id,
            s.target_premium, s.stop_loss_premium, s.strike, s.option_type, s.index
     FROM positions p
     JOIN orders o ON o.id = p.order_id
     JOIN suggestions s ON s.id = o.suggestion_id
     WHERE p.status = 'open'`
  );

  for (const pos of positions) {
    // In production: fetch real LTP from Angel One WebSocket
    // For now, use a placeholder — wired in Task 12
    const currentLtp = pos.current_ltp;
    if (!currentLtp) continue;

    const pnl = (currentLtp - pos.entry_price) * 50;
    const pnlPct = ((currentLtp - pos.entry_price) / pos.entry_price) * 100;

    await db.query(
      'UPDATE positions SET current_ltp=$1, pnl=$2, pnl_pct=$3 WHERE id=$4',
      [currentLtp, pnl.toFixed(2), pnlPct.toFixed(2), pos.id]
    );

    const exitSignal = shouldExit({
      currentLtp,
      targetPremium: pos.target_premium,
      stopLossPremium: pos.stop_loss_premium,
    });

    if (exitSignal) {
      ws.broadcast('exit_alert', {
        positionId: pos.id,
        reason: exitSignal.reason,
        currentLtp,
        pnl: pnl.toFixed(2),
      });
    } else {
      ws.broadcast('position_update', { positionId: pos.id, currentLtp, pnl: pnl.toFixed(2), pnlPct: pnlPct.toFixed(2) });
    }
  }
}

module.exports = { shouldExit, runMonitor };
```

- [ ] **Step 4: Create server/src/agent/scheduler.js**

```js
const cron = require('node-cron');
const config = require('../config');
const { runScan } = require('./scanner');
const { analyzeScan } = require('./analyzer');
const { runMonitor } = require('./monitor');
const db = require('../db');
const ws = require('../ws/server');

function isMarketOpen() {
  const now = new Date();
  const day = now.getDay();
  if (day === 0 || day === 6) return false;
  const h = now.getHours(), m = now.getMinutes();
  const open = h > 9 || (h === 9 && m >= 15);
  const close = h < 15 || (h === 15 && m <= 30);
  return open && close;
}

async function runEntryAgent() {
  if (!isMarketOpen()) return;

  const { rows: openPositions } = await db.query(
    "SELECT COUNT(*) AS cnt FROM positions WHERE status = 'open'"
  );
  if (parseInt(openPositions[0].cnt) >= config.maxOpenPositions) return;

  const { rows: pending } = await db.query(
    "SELECT COUNT(*) AS cnt FROM suggestions WHERE status = 'pending' AND expires_at > NOW()"
  );
  if (parseInt(pending[0].cnt) > 0) return;

  try {
    const scanResult = await runScan('NIFTY', 'weekly');
    const suggestion = await analyzeScan(scanResult);
    if (!suggestion) return;

    const expiresAt = new Date(Date.now() + config.suggestionTtlMinutes * 60 * 1000);
    const { rows } = await db.query(
      `INSERT INTO suggestions
        (index, strike, option_type, expiry, entry_premium, target_premium,
         stop_loss_premium, estimated_profit, max_loss, risk_reward, reasoning, expires_at)
       VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
       RETURNING id`,
      [
        'NIFTY', suggestion.strike, suggestion.optionType, scanResult.expiry,
        suggestion.entryPremium, suggestion.targetPremium, suggestion.stopLossPremium,
        suggestion.estimatedProfit, suggestion.maxLoss, suggestion.riskReward,
        suggestion.reasoning, expiresAt,
      ]
    );

    await db.query(
      `INSERT INTO ai_reasoning (suggestion_id, nifty_spot, atm_strike, iv_percentile, oi_analysis, claude_prompt, claude_response)
       VALUES ($1,$2,$3,$4,$5,$6,$7)`,
      [rows[0].id, scanResult.spot, scanResult.atmStrike, scanResult.ceIV,
       scanResult.oiAnalysis.summary, suggestion.claudePrompt, suggestion.claudeResponse]
    );

    ws.broadcast('new_suggestion', { id: rows[0].id, ...suggestion, expiresAt });
  } catch (err) {
    console.error('Entry agent error:', err.message);
  }
}

function start() {
  // Entry scan every 5 minutes during market hours
  cron.schedule('*/5 9-15 * * 1-5', runEntryAgent);
  // Position monitor every minute during market hours
  cron.schedule('* 9-15 * * 1-5', runMonitor);
  // Token refresh daily at 8 AM
  cron.schedule('0 8 * * 1-5', () => require('../angel/auth').invalidate());
  // Expire old suggestions every minute
  cron.schedule('* * * * *', () =>
    db.query("UPDATE suggestions SET status='expired' WHERE status='pending' AND expires_at < NOW()")
  );
  console.log('AI agent scheduler started');
}

module.exports = { start, isMarketOpen, runEntryAgent };
```

- [ ] **Step 5: Wire scheduler into index.js**

Add to `server/src/index.js` after `ws.init(server)`:
```js
require('./agent/scheduler').start();
```

- [ ] **Step 6: Run test**

```bash
npm test -- tests/agent/monitor.test.js
```

Expected: PASS

- [ ] **Step 7: Commit**

```bash
git add server/src/agent/ server/tests/agent/monitor.test.js
git commit -m "feat: position monitor, entry agent, and cron scheduler"
```

---

## Phase 4 — Backend Routes

### Task 11: Suggestions routes

**Files:**
- Modify: `server/src/routes/suggestions.js`
- Create: `server/tests/routes/suggestions.test.js`

- [ ] **Step 1: Write failing tests**

Create `server/tests/routes/suggestions.test.js`:
```js
const request = require('supertest');
const { app, server } = require('../../src/index');
const db = require('../../src/db');

afterAll(async () => {
  server.close();
  await db.pool.end();
});

test('GET /api/suggestions returns array', async () => {
  const res = await request(app).get('/api/suggestions');
  expect(res.status).toBe(200);
  expect(Array.isArray(res.body)).toBe(true);
});

test('POST /api/suggestions/:id/skip marks as skipped', async () => {
  // Insert a test suggestion
  const exp = await db.query(
    `INSERT INTO suggestions (index,strike,option_type,expiry,entry_premium,target_premium,
     stop_loss_premium,estimated_profit,max_loss,risk_reward,reasoning,expires_at)
     VALUES ('NIFTY',22400,'CE',NOW()+interval'7 days',185,340,92,7750,4650,1.67,'Test',NOW()+interval'15 minutes')
     RETURNING id`
  );
  const id = exp.rows[0].id;
  const res = await request(app).post(`/api/suggestions/${id}/skip`);
  expect(res.status).toBe(200);
  expect(res.body.status).toBe('skipped');
});
```

- [ ] **Step 2: Run — verify FAIL**

```bash
npm test -- tests/routes/suggestions.test.js
```

- [ ] **Step 3: Implement suggestions route**

Update `server/src/routes/suggestions.js`:
```js
const router = require('express').Router();
const db = require('../db');
const { placeOrder } = require('../angel/orders');
const ws = require('../ws/server');

router.get('/', async (_req, res) => {
  try {
    const { rows } = await db.query(
      "SELECT * FROM suggestions ORDER BY created_at DESC LIMIT 50"
    );
    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

router.get('/pending', async (_req, res) => {
  try {
    const { rows } = await db.query(
      "SELECT * FROM suggestions WHERE status='pending' AND expires_at > NOW() ORDER BY created_at DESC"
    );
    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

router.post('/:id/confirm', async (req, res) => {
  const { id } = req.params;
  try {
    const { rows } = await db.query('SELECT * FROM suggestions WHERE id=$1', [id]);
    if (!rows.length) return res.status(404).json({ error: 'Not found' });
    const s = rows[0];
    if (s.status !== 'pending') return res.status(400).json({ error: 'Suggestion is no longer pending' });

    const symbol = `${s.index}${s.expiry.toISOString().slice(0,7).replace('-','')}${s.strike}${s.option_type}`;
    const qty = 50; // Nifty lot size

    const angelOrderId = await placeOrder({ symbol, token: '', action: 'BUY', qty });

    await db.query("UPDATE suggestions SET status='confirmed' WHERE id=$1", [id]);
    const { rows: orderRows } = await db.query(
      `INSERT INTO orders (suggestion_id, angel_order_id, symbol, strike, option_type, action, qty, price)
       VALUES ($1,$2,$3,$4,$5,'BUY',$6,$7) RETURNING id`,
      [id, angelOrderId, symbol, s.strike, s.option_type, qty, s.entry_premium]
    );
    await db.query(
      'INSERT INTO positions (order_id, entry_price) VALUES ($1,$2)',
      [orderRows[0].id, s.entry_premium]
    );

    ws.broadcast('suggestion_confirmed', { id: parseInt(id) });
    res.json({ status: 'confirmed', orderId: orderRows[0].id });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

router.post('/:id/skip', async (req, res) => {
  try {
    const { rows } = await db.query(
      "UPDATE suggestions SET status='skipped' WHERE id=$1 AND status='pending' RETURNING *",
      [req.params.id]
    );
    if (!rows.length) return res.status(404).json({ error: 'Not found or not pending' });
    res.json({ status: 'skipped' });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

module.exports = router;
```

- [ ] **Step 4: Run tests**

```bash
npm test -- tests/routes/suggestions.test.js
```

Expected: PASS

- [ ] **Step 5: Commit**

```bash
git add server/src/routes/suggestions.js server/tests/routes/
git commit -m "feat: suggestions routes — list, confirm, skip"
```

---

### Task 12: Positions, orders, and settings routes

**Files:**
- Modify: `server/src/routes/positions.js`
- Modify: `server/src/routes/orders.js`
- Modify: `server/src/routes/settings.js`

- [ ] **Step 1: Implement positions.js**

```js
const router = require('express').Router();
const db = require('../db');
const { placeOrder } = require('../angel/orders');
const ws = require('../ws/server');

router.get('/', async (_req, res) => {
  try {
    const { rows } = await db.query(
      `SELECT p.*, o.symbol, o.strike, o.option_type, o.qty,
              s.target_premium, s.stop_loss_premium, s.reasoning
       FROM positions p
       JOIN orders o ON o.id = p.order_id
       JOIN suggestions s ON s.id = o.suggestion_id
       WHERE p.status = 'open'
       ORDER BY p.opened_at DESC`
    );
    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

router.post('/:id/exit', async (req, res) => {
  const { id } = req.params;
  const { exitReason = 'manual', exitPrice } = req.body;
  try {
    const { rows } = await db.query(
      `SELECT p.*, o.symbol, o.qty, o.strike, o.option_type
       FROM positions p JOIN orders o ON o.id = p.order_id
       WHERE p.id=$1 AND p.status='open'`,
      [id]
    );
    if (!rows.length) return res.status(404).json({ error: 'Position not found or already closed' });
    const pos = rows[0];

    await placeOrder({ symbol: pos.symbol, token: '', action: 'SELL', qty: pos.qty });

    const pnl = (exitPrice - pos.entry_price) * pos.qty;
    const pnlPct = ((exitPrice - pos.entry_price) / pos.entry_price) * 100;

    await db.query(
      "UPDATE positions SET status='closed', closed_at=NOW(), current_ltp=$1, pnl=$2, pnl_pct=$3 WHERE id=$4",
      [exitPrice, pnl.toFixed(2), pnlPct.toFixed(2), id]
    );
    await db.query(
      `INSERT INTO trade_history (position_id, entry_price, exit_price, pnl, pnl_pct, entry_at, exit_at, exit_reason)
       VALUES ($1,$2,$3,$4,$5,$6,NOW(),$7)`,
      [id, pos.entry_price, exitPrice, pnl.toFixed(2), pnlPct.toFixed(2), pos.opened_at, exitReason]
    );

    ws.broadcast('position_closed', { positionId: parseInt(id), pnl: pnl.toFixed(2) });
    res.json({ status: 'closed', pnl: pnl.toFixed(2) });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

module.exports = router;
```

- [ ] **Step 2: Implement orders.js (history)**

```js
const router = require('express').Router();
const db = require('../db');

router.get('/', async (_req, res) => {
  try {
    const { rows } = await db.query(
      `SELECT th.*, o.symbol, o.strike, o.option_type, s.reasoning
       FROM trade_history th
       JOIN positions p ON p.id = th.position_id
       JOIN orders o ON o.id = p.order_id
       JOIN suggestions s ON s.id = o.suggestion_id
       ORDER BY th.exit_at DESC`
    );
    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

router.get('/stats', async (_req, res) => {
  try {
    const { rows } = await db.query(
      `SELECT
        COUNT(*) AS total_trades,
        COUNT(*) FILTER (WHERE pnl > 0) AS winning_trades,
        ROUND(AVG(pnl_pct), 2) AS avg_return_pct,
        ROUND(SUM(pnl), 2) AS total_pnl
       FROM trade_history`
    );
    const s = rows[0];
    res.json({
      ...s,
      win_rate: s.total_trades > 0
        ? Math.round((s.winning_trades / s.total_trades) * 100)
        : 0,
    });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

module.exports = router;
```

- [ ] **Step 3: Implement settings.js**

```js
const router = require('express').Router();
const db = require('../db');

router.get('/', async (_req, res) => {
  try {
    const { rows } = await db.query('SELECT * FROM settings WHERE id=1');
    res.json(rows[0]);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

router.put('/', async (req, res) => {
  const { max_capital_per_trade, min_risk_reward, preferred_expiry, watch_nifty, watch_banknifty, max_open_positions } = req.body;
  try {
    const { rows } = await db.query(
      `UPDATE settings SET
        max_capital_per_trade=COALESCE($1, max_capital_per_trade),
        min_risk_reward=COALESCE($2, min_risk_reward),
        preferred_expiry=COALESCE($3, preferred_expiry),
        watch_nifty=COALESCE($4, watch_nifty),
        watch_banknifty=COALESCE($5, watch_banknifty),
        max_open_positions=COALESCE($6, max_open_positions)
       WHERE id=1 RETURNING *`,
      [max_capital_per_trade, min_risk_reward, preferred_expiry, watch_nifty, watch_banknifty, max_open_positions]
    );
    res.json(rows[0]);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

module.exports = router;
```

- [ ] **Step 4: Start server and verify routes**

```bash
cd "/Users/nigam/Local Sites/stock/server" && npm run dev
```

Then in a new terminal:
```bash
curl http://localhost:4000/api/settings
curl http://localhost:4000/api/suggestions
curl http://localhost:4000/api/positions
```

Expected: all return JSON.

- [ ] **Step 5: Commit**

```bash
git add server/src/routes/
git commit -m "feat: positions, orders, and settings routes"
```

---

## Phase 5 — Frontend

### Task 13: API client + WebSocket hook

**Files:**
- Create: `client/src/api/client.js`
- Create: `client/src/api/suggestions.js`
- Create: `client/src/api/positions.js`
- Create: `client/src/api/optionChain.js`
- Create: `client/src/api/settings.js`
- Create: `client/src/hooks/useWebSocket.js`

- [ ] **Step 1: Create client/src/api/client.js**

```js
import axios from 'axios';
const client = axios.create({ baseURL: '/api' });
export default client;
```

- [ ] **Step 2: Create API modules**

`client/src/api/suggestions.js`:
```js
import client from './client';
export const getSuggestions = () => client.get('/suggestions').then(r => r.data);
export const getPendingSuggestion = () => client.get('/suggestions/pending').then(r => r.data[0] || null);
export const confirmSuggestion = (id) => client.post(`/suggestions/${id}/confirm`).then(r => r.data);
export const skipSuggestion = (id) => client.post(`/suggestions/${id}/skip`).then(r => r.data);
```

`client/src/api/positions.js`:
```js
import client from './client';
export const getPositions = () => client.get('/positions').then(r => r.data);
export const exitPosition = (id, exitPrice, exitReason) =>
  client.post(`/positions/${id}/exit`, { exitPrice, exitReason }).then(r => r.data);
```

`client/src/api/optionChain.js`:
```js
import client from './client';
export const getOptionChain = (index = 'NIFTY', expiry = 'weekly') =>
  client.get('/option-chain', { params: { index, expiry } }).then(r => r.data);
```

`client/src/api/settings.js`:
```js
import client from './client';
export const getSettings = () => client.get('/settings').then(r => r.data);
export const updateSettings = (data) => client.put('/settings', data).then(r => r.data);
```

- [ ] **Step 3: Create client/src/hooks/useWebSocket.js**

```js
import { useEffect, useRef, useCallback } from 'react';

export default function useWebSocket(onMessage) {
  const ws = useRef(null);
  const onMessageRef = useRef(onMessage);
  onMessageRef.current = onMessage;

  const connect = useCallback(() => {
    const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
    ws.current = new WebSocket(`${protocol}//${window.location.host}/ws`);

    ws.current.onmessage = (event) => {
      try {
        const msg = JSON.parse(event.data);
        onMessageRef.current(msg);
      } catch {}
    };

    ws.current.onclose = () => {
      setTimeout(connect, 3000); // reconnect after 3s
    };
  }, []);

  useEffect(() => {
    connect();
    return () => ws.current?.close();
  }, [connect]);
}
```

- [ ] **Step 4: Commit**

```bash
git add client/src/api/ client/src/hooks/useWebSocket.js
git commit -m "feat: frontend API client and WebSocket hook"
```

---

### Task 14: Option chain component

**Files:**
- Create: `client/src/components/OptionChain/Tooltip.jsx`
- Create: `client/src/components/OptionChain/StrikeRow.jsx`
- Create: `client/src/components/OptionChain/OptionChain.jsx`

- [ ] **Step 1: Create Tooltip.jsx**

```jsx
import { useState } from 'react';

const TERMS = {
  IV: 'Implied Volatility — the market\'s expectation of how much the price will move. Higher IV = more expensive options.',
  OI: 'Open Interest — the total number of outstanding option contracts. High OI at a strike means it\'s a key level.',
  LTP: 'Last Traded Price — the most recent price at which this option was bought or sold.',
  ATM: 'At The Money — the strike price closest to the current Nifty spot price.',
  CE: 'Call Option — you profit if Nifty goes UP above the strike price.',
  PE: 'Put Option — you profit if Nifty goes DOWN below the strike price.',
};

export default function Tooltip({ term, children }) {
  const [show, setShow] = useState(false);
  return (
    <span style={{ position: 'relative', cursor: 'help' }}
      onMouseEnter={() => setShow(true)} onMouseLeave={() => setShow(false)}>
      {children}
      {show && TERMS[term] && (
        <span style={{
          position: 'absolute', bottom: '120%', left: '50%', transform: 'translateX(-50%)',
          background: '#1e293b', border: '1px solid #334155', color: '#e2e8f0',
          padding: '8px 12px', borderRadius: 8, fontSize: 12, width: 220, zIndex: 100,
          lineHeight: 1.5, boxShadow: '0 4px 20px rgba(0,0,0,0.4)',
        }}>
          <strong style={{ color: '#a855f7' }}>{term}</strong><br />{TERMS[term]}
        </span>
      )}
    </span>
  );
}
```

- [ ] **Step 2: Create StrikeRow.jsx**

```jsx
export default function StrikeRow({ strike, isATM }) {
  const { strikePrice, CE, PE } = strike;
  const bg = isATM ? 'rgba(168,85,247,0.1)' : 'transparent';
  const border = isATM ? '1px solid rgba(168,85,247,0.3)' : '1px solid transparent';
  const fmt = (v) => v != null ? Number(v).toFixed(2) : '—';
  const fmtOI = (v) => v != null ? (v / 1000).toFixed(1) + 'K' : '—';

  return (
    <tr style={{ background: bg, border }}>
      <td style={{ color: '#34d399', padding: '6px 8px', textAlign: 'right' }}>{fmt(CE?.ltp)}</td>
      <td style={{ color: '#34d399', padding: '6px 8px', textAlign: 'right', fontSize: 12, color: '#64748b' }}>{fmtOI(CE?.oi)}</td>
      <td style={{ color: '#34d399', padding: '6px 8px', textAlign: 'right', fontSize: 12, color: '#64748b' }}>{fmt(CE?.iv)}%</td>
      <td style={{ fontWeight: 700, padding: '6px 12px', textAlign: 'center', color: isATM ? '#a855f7' : '#e2e8f0', fontSize: isATM ? 14 : 13 }}>
        {strikePrice} {isATM && <span style={{ fontSize: 10, color: '#a855f7' }}>ATM</span>}
      </td>
      <td style={{ color: '#f87171', padding: '6px 8px', textAlign: 'left', fontSize: 12, color: '#64748b' }}>{fmt(PE?.iv)}%</td>
      <td style={{ color: '#f87171', padding: '6px 8px', textAlign: 'left', fontSize: 12, color: '#64748b' }}>{fmtOI(PE?.oi)}</td>
      <td style={{ color: '#f87171', padding: '6px 8px', textAlign: 'left' }}>{fmt(PE?.ltp)}</td>
    </tr>
  );
}
```

- [ ] **Step 3: Create OptionChain.jsx**

```jsx
import { useState, useEffect } from 'react';
import { getOptionChain } from '../../api/optionChain';
import StrikeRow from './StrikeRow';
import Tooltip from './Tooltip';

const th = { padding: '8px', fontSize: 11, color: '#64748b', textTransform: 'uppercase', letterSpacing: '0.05em' };

export default function OptionChain({ onStrikeSelect }) {
  const [data, setData] = useState(null);
  const [index, setIndex] = useState('NIFTY');
  const [error, setError] = useState(null);

  useEffect(() => {
    getOptionChain(index)
      .then(setData)
      .catch((e) => setError(e.message));
    const id = setInterval(() => getOptionChain(index).then(setData).catch(() => {}), 60000);
    return () => clearInterval(id);
  }, [index]);

  if (error) return <div style={{ color: '#f87171', padding: 16 }}>Error: {error}</div>;
  if (!data) return <div style={{ color: '#64748b', padding: 16 }}>Loading option chain...</div>;

  return (
    <div style={{ overflowY: 'auto', maxHeight: 'calc(100vh - 200px)' }}>
      <div style={{ display: 'flex', gap: 8, padding: '8px 0', marginBottom: 8 }}>
        {['NIFTY', 'BANKNIFTY'].map((idx) => (
          <button key={idx} onClick={() => setIndex(idx)} style={{
            background: index === idx ? '#7c3aed' : '#1e293b',
            color: index === idx ? 'white' : '#94a3b8',
            border: 'none', borderRadius: 6, padding: '4px 12px', cursor: 'pointer', fontSize: 13, fontWeight: 600,
          }}>{idx}</button>
        ))}
        <span style={{ marginLeft: 'auto', color: '#64748b', fontSize: 12, alignSelf: 'center' }}>
          Spot: <strong style={{ color: '#e2e8f0' }}>{data.spot}</strong> · Expiry: {data.expiry}
        </span>
      </div>
      <table style={{ width: '100%', borderCollapse: 'collapse', fontSize: 13 }}>
        <thead>
          <tr style={{ borderBottom: '1px solid #1e293b' }}>
            <th style={{ ...th, color: '#34d399', textAlign: 'right' }}><Tooltip term="LTP">LTP</Tooltip></th>
            <th style={{ ...th, textAlign: 'right' }}><Tooltip term="OI">OI</Tooltip></th>
            <th style={{ ...th, textAlign: 'right' }}><Tooltip term="IV">IV</Tooltip></th>
            <th style={{ ...th, textAlign: 'center' }}>Strike</th>
            <th style={{ ...th, textAlign: 'left' }}><Tooltip term="IV">IV</Tooltip></th>
            <th style={{ ...th, textAlign: 'left' }}><Tooltip term="OI">OI</Tooltip></th>
            <th style={{ ...th, color: '#f87171', textAlign: 'left' }}><Tooltip term="LTP">LTP</Tooltip></th>
          </tr>
          <tr>
            <th colSpan={3} style={{ ...th, color: '#34d399', textAlign: 'center', paddingBottom: 4 }}><Tooltip term="CE">CALLS (CE)</Tooltip></th>
            <th />
            <th colSpan={3} style={{ ...th, color: '#f87171', textAlign: 'center', paddingBottom: 4 }}><Tooltip term="PE">PUTS (PE)</Tooltip></th>
          </tr>
        </thead>
        <tbody>
          {data.strikes.map((s) => (
            <StrikeRow key={s.strikePrice} strike={s} isATM={s.strikePrice === data.atmStrike} />
          ))}
        </tbody>
      </table>
    </div>
  );
}
```

- [ ] **Step 4: Commit**

```bash
git add client/src/components/OptionChain/
git commit -m "feat: option chain table with tooltips and ATM highlight"
```

---

### Task 15: Suggestion card + payoff diagram

**Files:**
- Create: `client/src/components/SuggestionCard/CountdownTimer.jsx`
- Create: `client/src/components/SuggestionCard/PayoffMiniChart.jsx`
- Create: `client/src/components/SuggestionCard/SuggestionCard.jsx`
- Create: `client/src/components/PayoffDiagram/PayoffDiagram.jsx`

- [ ] **Step 1: Create CountdownTimer.jsx**

```jsx
import { useState, useEffect } from 'react';

export default function CountdownTimer({ expiresAt }) {
  const [remaining, setRemaining] = useState('');
  useEffect(() => {
    const tick = () => {
      const diff = new Date(expiresAt) - Date.now();
      if (diff <= 0) { setRemaining('Expired'); return; }
      const m = Math.floor(diff / 60000);
      const s = Math.floor((diff % 60000) / 1000);
      setRemaining(`${m}m ${s}s`);
    };
    tick();
    const id = setInterval(tick, 1000);
    return () => clearInterval(id);
  }, [expiresAt]);
  return <span style={{ fontSize: 12, color: '#94a3b8', background: '#1e293b', padding: '3px 10px', borderRadius: 20 }}>⏱ Valid: {remaining}</span>;
}
```

- [ ] **Step 2: Create PayoffMiniChart.jsx**

```jsx
import { LineChart, Line, ReferenceLine, Tooltip, ResponsiveContainer } from 'recharts';

export default function PayoffMiniChart({ spot, strike, entryPremium, targetPremium, stopLossPremium, optionType }) {
  const range = 600;
  const step = 50;
  const data = [];
  for (let price = spot - range; price <= spot + range; price += step) {
    let pnl;
    if (optionType === 'CE') {
      pnl = Math.max(price - strike, 0) - entryPremium;
    } else {
      pnl = Math.max(strike - price, 0) - entryPremium;
    }
    data.push({ price, pnl: pnl * 50 });
  }
  const breakeven = optionType === 'CE' ? strike + entryPremium : strike - entryPremium;
  return (
    <ResponsiveContainer width="100%" height={80}>
      <LineChart data={data} margin={{ top: 4, right: 4, bottom: 4, left: 4 }}>
        <Line type="monotone" dataKey="pnl" stroke="#a855f7" dot={false} strokeWidth={2} />
        <ReferenceLine y={0} stroke="#334155" strokeDasharray="3 3" />
        <ReferenceLine x={spot} stroke="#818cf8" strokeDasharray="3 3" />
        <ReferenceLine x={breakeven} stroke="#fbbf24" strokeDasharray="3 3" />
        <Tooltip formatter={(v) => [`₹${v.toFixed(0)}`, 'P&L']} labelFormatter={(v) => `Nifty: ${v}`} contentStyle={{ background: '#1e293b', border: '1px solid #334155', fontSize: 11 }} />
      </LineChart>
    </ResponsiveContainer>
  );
}
```

- [ ] **Step 3: Create SuggestionCard.jsx**

```jsx
import CountdownTimer from './CountdownTimer';
import PayoffMiniChart from './PayoffMiniChart';
import { confirmSuggestion, skipSuggestion } from '../../api/suggestions';

const stat = (label, value, color = '#e2e8f0', sub = null) => (
  <div style={{ background: '#1e293b', borderRadius: 10, padding: 12, textAlign: 'center' }}>
    <div style={{ fontSize: 11, color: '#64748b', marginBottom: 4 }}>{label}</div>
    <div style={{ fontWeight: 700, color, fontSize: 15 }}>{value}</div>
    {sub && <div style={{ fontSize: 11, color, marginTop: 2 }}>{sub}</div>}
  </div>
);

export default function SuggestionCard({ suggestion, spot, onAction }) {
  if (!suggestion) return (
    <div style={{ background: '#0f172a', border: '1px solid #1e293b', borderRadius: 16, padding: 24, display: 'flex', alignItems: 'center', justifyContent: 'center', minHeight: 200, color: '#475569', fontSize: 14 }}>
      🧠 AI is watching the market...
    </div>
  );

  const { id, index, strike, option_type, expiry, entry_premium, target_premium,
    stop_loss_premium, estimated_profit, max_loss, risk_reward, reasoning, expires_at } = suggestion;

  const handleConfirm = async () => {
    await confirmSuggestion(id);
    onAction('confirmed');
  };

  const handleSkip = async () => {
    await skipSuggestion(id);
    onAction('skipped');
  };

  return (
    <div style={{ background: '#0f172a', border: '1.5px solid rgba(168,85,247,0.5)', borderRadius: 16, overflow: 'hidden' }}>
      <div style={{ background: 'rgba(168,85,247,0.12)', padding: '12px 16px', borderBottom: '1px solid rgba(168,85,247,0.2)', display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
        <span style={{ fontWeight: 700, color: '#e2e8f0' }}>🧠 AI Trade Suggestion</span>
        <CountdownTimer expiresAt={expires_at} />
      </div>
      <div style={{ padding: 16, display: 'flex', flexDirection: 'column', gap: 12 }}>
        <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr 1fr', gap: 8 }}>
          {stat('Index', index)}
          {stat('Strike', `${strike} ${option_type}`, option_type === 'CE' ? '#34d399' : '#f87171', 'ATM')}
          {stat('Expiry', expiry?.toString().slice(0, 10))}
        </div>
        <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr 1fr 1fr', gap: 8 }}>
          {stat('Entry', `₹${entry_premium}`)}
          {stat('Target', `₹${target_premium}`, '#34d399', `+₹${estimated_profit}`)}
          {stat('Stop Loss', `₹${stop_loss_premium}`, '#f87171', `-₹${max_loss}`)}
          {stat('R:R', `1 : ${risk_reward}`, '#fbbf24')}
        </div>
        <div style={{ background: '#1e293b', borderLeft: '3px solid #a855f7', borderRadius: '0 8px 8px 0', padding: 12 }}>
          <div style={{ fontSize: 11, color: '#a855f7', marginBottom: 6, textTransform: 'uppercase', letterSpacing: '0.05em' }}>🧠 Why this trade</div>
          <div style={{ fontSize: 13, color: '#cbd5e1', lineHeight: 1.6 }}>{reasoning}</div>
        </div>
        <PayoffMiniChart spot={spot} strike={strike} entryPremium={entry_premium}
          targetPremium={target_premium} stopLossPremium={stop_loss_premium} optionType={option_type} />
        <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap: 10 }}>
          <button onClick={handleConfirm} style={{ background: '#166534', border: '1.5px solid #16a34a', color: '#86efac', padding: '12px', borderRadius: 10, fontWeight: 700, cursor: 'pointer', fontSize: 15 }}>
            ✅ Confirm Trade
          </button>
          <button onClick={handleSkip} style={{ background: '#1e293b', border: '1.5px solid #334155', color: '#94a3b8', padding: '12px', borderRadius: 10, cursor: 'pointer', fontSize: 15 }}>
            ✕ Skip
          </button>
        </div>
      </div>
    </div>
  );
}
```

- [ ] **Step 4: Create PayoffDiagram.jsx**

```jsx
import { LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, ReferenceLine, ResponsiveContainer, Legend } from 'recharts';

export default function PayoffDiagram({ positions = [], spot }) {
  if (!positions.length || !spot) return (
    <div style={{ background: '#0f172a', border: '1px solid #1e293b', borderRadius: 12, padding: 24, color: '#475569', fontSize: 13, textAlign: 'center' }}>
      Payoff diagram will appear when you have an open position or a pending suggestion.
    </div>
  );

  const range = 800;
  const step = 50;
  const data = [];

  for (let price = spot - range; price <= spot + range; price += step) {
    let totalPnl = 0;
    for (const pos of positions) {
      const intrinsic = pos.option_type === 'CE'
        ? Math.max(price - pos.strike, 0)
        : Math.max(pos.strike - price, 0);
      totalPnl += (intrinsic - pos.entry_price) * 50;
    }
    data.push({ price, pnl: Math.round(totalPnl) });
  }

  const breakevens = data.filter((d, i) =>
    i > 0 && Math.sign(data[i - 1].pnl) !== Math.sign(d.pnl)
  );

  return (
    <div style={{ background: '#0f172a', border: '1px solid #1e293b', borderRadius: 12, padding: 16 }}>
      <div style={{ fontSize: 12, color: '#64748b', marginBottom: 12, textTransform: 'uppercase', letterSpacing: '0.05em' }}>Payoff at Expiry</div>
      <ResponsiveContainer width="100%" height={200}>
        <LineChart data={data}>
          <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
          <XAxis dataKey="price" tick={{ fontSize: 11, fill: '#64748b' }} tickFormatter={(v) => v.toLocaleString('en-IN')} />
          <YAxis tick={{ fontSize: 11, fill: '#64748b' }} tickFormatter={(v) => `₹${(v / 1000).toFixed(0)}K`} />
          <Tooltip formatter={(v) => [`₹${Number(v).toLocaleString('en-IN')}`, 'P&L']} labelFormatter={(v) => `Nifty: ${v}`} contentStyle={{ background: '#1e293b', border: '1px solid #334155', fontSize: 12 }} />
          <ReferenceLine y={0} stroke="#334155" strokeWidth={1} />
          <ReferenceLine x={spot} stroke="#818cf8" strokeDasharray="5 3" label={{ value: 'Now', fill: '#818cf8', fontSize: 11 }} />
          {breakevens.map((b, i) => (
            <ReferenceLine key={i} x={b.price} stroke="#fbbf24" strokeDasharray="5 3" label={{ value: `BE: ${b.price}`, fill: '#fbbf24', fontSize: 10 }} />
          ))}
          <Line type="monotone" dataKey="pnl" stroke="#a855f7" dot={false} strokeWidth={2.5} />
        </LineChart>
      </ResponsiveContainer>
    </div>
  );
}
```

- [ ] **Step 5: Commit**

```bash
git add client/src/components/
git commit -m "feat: suggestion card, countdown timer, payoff diagrams"
```

---

### Task 16: Dashboard page

**Files:**
- Modify: `client/src/pages/Dashboard.jsx`

- [ ] **Step 1: Implement Dashboard.jsx**

```jsx
import { useState, useEffect, useCallback } from 'react';
import OptionChain from '../components/OptionChain/OptionChain';
import SuggestionCard from '../components/SuggestionCard/SuggestionCard';
import PayoffDiagram from '../components/PayoffDiagram/PayoffDiagram';
import useWebSocket from '../hooks/useWebSocket';
import { getPendingSuggestion } from '../api/suggestions';
import { getPositions } from '../api/positions';
import { getOptionChain } from '../api/optionChain';

export default function Dashboard() {
  const [suggestion, setSuggestion] = useState(null);
  const [positions, setPositions] = useState([]);
  const [spot, setSpot] = useState(null);

  const loadData = useCallback(async () => {
    const [s, p, chain] = await Promise.all([
      getPendingSuggestion(),
      getPositions(),
      getOptionChain('NIFTY'),
    ]);
    setSuggestion(s);
    setPositions(p);
    setSpot(chain.spot);
  }, []);

  useEffect(() => { loadData(); }, [loadData]);

  useWebSocket((msg) => {
    if (msg.type === 'new_suggestion') loadData();
    if (msg.type === 'suggestion_confirmed') loadData();
    if (msg.type === 'position_update') {
      setPositions((prev) =>
        prev.map((p) => p.id === msg.data.positionId ? { ...p, current_ltp: msg.data.currentLtp, pnl: msg.data.pnl } : p)
      );
    }
    if (msg.type === 'position_closed') loadData();
  });

  return (
    <div style={{ display: 'flex', flexDirection: 'column', height: 'calc(100vh - 48px)', background: '#020617' }}>
      <div style={{ display: 'grid', gridTemplateColumns: '60% 40%', gap: 0, flex: 1, overflow: 'hidden' }}>
        <div style={{ borderRight: '1px solid #1e293b', padding: 16, overflow: 'auto' }}>
          <OptionChain />
        </div>
        <div style={{ padding: 16, overflow: 'auto' }}>
          <SuggestionCard suggestion={suggestion} spot={spot} onAction={loadData} />
        </div>
      </div>
      <div style={{ borderTop: '1px solid #1e293b', padding: 16 }}>
        <PayoffDiagram positions={positions} spot={spot} />
      </div>
    </div>
  );
}
```

- [ ] **Step 2: Commit**

```bash
git add client/src/pages/Dashboard.jsx
git commit -m "feat: Dashboard page with option chain, suggestion card, payoff diagram"
```

---

### Task 17: Remaining pages

**Files:**
- Modify: `client/src/pages/Positions.jsx`
- Modify: `client/src/pages/History.jsx`
- Modify: `client/src/pages/SuggestionsLog.jsx`
- Modify: `client/src/pages/Settings.jsx`

- [ ] **Step 1: Implement Positions.jsx**

```jsx
import { useState, useEffect } from 'react';
import { getPositions, exitPosition } from '../api/positions';
import ExitAlertBanner from '../components/ExitAlertBanner';
import useWebSocket from '../hooks/useWebSocket';

export default function Positions() {
  const [positions, setPositions] = useState([]);
  const [exitAlerts, setExitAlerts] = useState([]);

  const load = () => getPositions().then(setPositions);
  useEffect(() => { load(); }, []);

  useWebSocket((msg) => {
    if (msg.type === 'exit_alert') setExitAlerts((a) => [...a, msg.data]);
    if (msg.type === 'position_update') {
      setPositions((prev) => prev.map((p) =>
        p.id === msg.data.positionId ? { ...p, current_ltp: msg.data.currentLtp, pnl: msg.data.pnl, pnl_pct: msg.data.pnlPct } : p
      ));
    }
    if (msg.type === 'position_closed') load();
  });

  const handleExit = async (alert) => {
    await exitPosition(alert.positionId, alert.currentLtp, alert.reason);
    setExitAlerts((a) => a.filter((x) => x.positionId !== alert.positionId));
    load();
  };

  if (!positions.length) return <div style={{ padding: 32, color: '#64748b' }}>No open positions.</div>;

  return (
    <div style={{ padding: 24, background: '#020617', minHeight: '100vh' }}>
      {exitAlerts.map((alert) => (
        <ExitAlertBanner key={alert.positionId} alert={alert} onConfirm={() => handleExit(alert)} onDismiss={() => setExitAlerts((a) => a.filter((x) => x.positionId !== alert.positionId))} />
      ))}
      <h2 style={{ color: '#e2e8f0', marginBottom: 16 }}>Open Positions</h2>
      <table style={{ width: '100%', borderCollapse: 'collapse', fontSize: 13 }}>
        <thead>
          <tr style={{ borderBottom: '1px solid #1e293b', color: '#64748b', fontSize: 11, textTransform: 'uppercase' }}>
            {['Symbol', 'Strike', 'Type', 'Entry', 'LTP', 'P&L', 'P&L %', 'Status'].map((h) => (
              <th key={h} style={{ padding: '8px 12px', textAlign: 'left' }}>{h}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {positions.map((p) => {
            const pnl = parseFloat(p.pnl);
            return (
              <tr key={p.id} style={{ borderBottom: '1px solid #1e293b' }}>
                <td style={{ padding: '10px 12px', color: '#e2e8f0' }}>{p.symbol}</td>
                <td style={{ padding: '10px 12px', color: '#e2e8f0' }}>{p.strike}</td>
                <td style={{ padding: '10px 12px', color: p.option_type === 'CE' ? '#34d399' : '#f87171' }}>{p.option_type}</td>
                <td style={{ padding: '10px 12px', color: '#94a3b8' }}>₹{p.entry_price}</td>
                <td style={{ padding: '10px 12px', color: '#e2e8f0' }}>₹{p.current_ltp ?? '—'}</td>
                <td style={{ padding: '10px 12px', color: pnl >= 0 ? '#34d399' : '#f87171', fontWeight: 600 }}>₹{pnl.toLocaleString('en-IN')}</td>
                <td style={{ padding: '10px 12px', color: pnl >= 0 ? '#34d399' : '#f87171' }}>{p.pnl_pct}%</td>
                <td style={{ padding: '10px 12px' }}><span style={{ background: '#166534', color: '#86efac', fontSize: 11, padding: '2px 8px', borderRadius: 20 }}>🟢 Monitoring</span></td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
```

- [ ] **Step 2: Create ExitAlertBanner.jsx**

```jsx
export default function ExitAlertBanner({ alert, onConfirm, onDismiss }) {
  const label = alert.reason === 'target' ? '🎯 Target Hit' : alert.reason === 'stop_loss' ? '🛑 Stop Loss Hit' : '🔔 Market Closing';
  return (
    <div style={{ background: 'rgba(239,68,68,0.15)', border: '1.5px solid rgba(239,68,68,0.5)', borderRadius: 12, padding: '12px 16px', marginBottom: 12, display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
      <div>
        <span style={{ color: '#fca5a5', fontWeight: 700 }}>{label}</span>
        <span style={{ color: '#94a3b8', marginLeft: 12, fontSize: 13 }}>LTP: ₹{alert.currentLtp} · P&L: ₹{alert.pnl}</span>
      </div>
      <div style={{ display: 'flex', gap: 8 }}>
        <button onClick={onConfirm} style={{ background: '#7f1d1d', color: '#fca5a5', border: '1px solid #ef4444', borderRadius: 8, padding: '6px 14px', cursor: 'pointer', fontWeight: 600 }}>Confirm Exit</button>
        <button onClick={onDismiss} style={{ background: '#1e293b', color: '#64748b', border: '1px solid #334155', borderRadius: 8, padding: '6px 14px', cursor: 'pointer' }}>Dismiss</button>
      </div>
    </div>
  );
}
```

- [ ] **Step 3: Implement History.jsx**

```jsx
import { useState, useEffect } from 'react';
import client from '../api/client';
import { LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer } from 'recharts';

export default function History() {
  const [history, setHistory] = useState([]);
  const [stats, setStats] = useState(null);

  useEffect(() => {
    client.get('/orders').then(r => setHistory(r.data));
    client.get('/orders/stats').then(r => setStats(r.data));
  }, []);

  const cumulative = history.reduce((acc, trade, i) => {
    const prev = acc[i - 1]?.cumPnl ?? 0;
    return [...acc, { date: trade.exit_at?.slice(0, 10), cumPnl: prev + parseFloat(trade.pnl) }];
  }, []);

  return (
    <div style={{ padding: 24, background: '#020617', minHeight: '100vh' }}>
      <h2 style={{ color: '#e2e8f0', marginBottom: 16 }}>Trade History</h2>
      {stats && (
        <div style={{ display: 'grid', gridTemplateColumns: 'repeat(4, 1fr)', gap: 12, marginBottom: 24 }}>
          {[
            ['Total Trades', stats.total_trades],
            ['Win Rate', `${stats.win_rate}%`],
            ['Avg Return', `${stats.avg_return_pct}%`],
            ['Total P&L', `₹${Number(stats.total_pnl).toLocaleString('en-IN')}`],
          ].map(([label, value]) => (
            <div key={label} style={{ background: '#0f172a', border: '1px solid #1e293b', borderRadius: 12, padding: 16 }}>
              <div style={{ fontSize: 11, color: '#64748b', marginBottom: 4 }}>{label}</div>
              <div style={{ fontSize: 20, fontWeight: 700, color: '#e2e8f0' }}>{value}</div>
            </div>
          ))}
        </div>
      )}
      {cumulative.length > 1 && (
        <div style={{ background: '#0f172a', border: '1px solid #1e293b', borderRadius: 12, padding: 16, marginBottom: 24 }}>
          <div style={{ fontSize: 12, color: '#64748b', marginBottom: 12 }}>Cumulative P&L</div>
          <ResponsiveContainer width="100%" height={160}>
            <LineChart data={cumulative}>
              <CartesianGrid strokeDasharray="3 3" stroke="#1e293b" />
              <XAxis dataKey="date" tick={{ fontSize: 11, fill: '#64748b' }} />
              <YAxis tick={{ fontSize: 11, fill: '#64748b' }} tickFormatter={v => `₹${v}`} />
              <Tooltip formatter={v => [`₹${v}`, 'Cumulative P&L']} contentStyle={{ background: '#1e293b', fontSize: 12 }} />
              <Line type="monotone" dataKey="cumPnl" stroke="#a855f7" dot={false} strokeWidth={2} />
            </LineChart>
          </ResponsiveContainer>
        </div>
      )}
      <table style={{ width: '100%', borderCollapse: 'collapse', fontSize: 13 }}>
        <thead>
          <tr style={{ borderBottom: '1px solid #1e293b', color: '#64748b', fontSize: 11, textTransform: 'uppercase' }}>
            {['Symbol', 'Type', 'Entry', 'Exit', 'P&L', 'Return', 'Reason', 'Date'].map(h => (
              <th key={h} style={{ padding: '8px 12px', textAlign: 'left' }}>{h}</th>
            ))}
          </tr>
        </thead>
        <tbody>
          {history.map((t) => {
            const pnl = parseFloat(t.pnl);
            return (
              <tr key={t.id} style={{ borderBottom: '1px solid #0f172a' }}>
                <td style={{ padding: '10px 12px', color: '#e2e8f0' }}>{t.symbol}</td>
                <td style={{ padding: '10px 12px', color: t.option_type === 'CE' ? '#34d399' : '#f87171' }}>{t.option_type}</td>
                <td style={{ padding: '10px 12px', color: '#94a3b8' }}>₹{t.entry_price}</td>
                <td style={{ padding: '10px 12px', color: '#94a3b8' }}>₹{t.exit_price}</td>
                <td style={{ padding: '10px 12px', color: pnl >= 0 ? '#34d399' : '#f87171', fontWeight: 600 }}>₹{pnl.toLocaleString('en-IN')}</td>
                <td style={{ padding: '10px 12px', color: pnl >= 0 ? '#34d399' : '#f87171' }}>{t.pnl_pct}%</td>
                <td style={{ padding: '10px 12px', color: '#64748b', fontSize: 11 }}>{t.exit_reason}</td>
                <td style={{ padding: '10px 12px', color: '#475569', fontSize: 11 }}>{t.exit_at?.slice(0, 10)}</td>
              </tr>
            );
          })}
        </tbody>
      </table>
    </div>
  );
}
```

- [ ] **Step 4: Implement SuggestionsLog.jsx**

```jsx
import { useState, useEffect } from 'react';
import { getSuggestions } from '../api/suggestions';

const STATUS_COLOR = { confirmed: '#34d399', skipped: '#64748b', expired: '#475569', pending: '#a855f7' };

export default function SuggestionsLog() {
  const [suggestions, setSuggestions] = useState([]);
  const [expanded, setExpanded] = useState(null);
  useEffect(() => { getSuggestions().then(setSuggestions); }, []);

  return (
    <div style={{ padding: 24, background: '#020617', minHeight: '100vh' }}>
      <h2 style={{ color: '#e2e8f0', marginBottom: 16 }}>Suggestions Log</h2>
      <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
        {suggestions.map((s) => (
          <div key={s.id} style={{ background: '#0f172a', border: '1px solid #1e293b', borderRadius: 12, overflow: 'hidden' }}>
            <div onClick={() => setExpanded(expanded === s.id ? null : s.id)}
              style={{ padding: '12px 16px', cursor: 'pointer', display: 'flex', justifyContent: 'space-between', alignItems: 'center' }}>
              <div style={{ display: 'flex', gap: 12, alignItems: 'center' }}>
                <span style={{ color: s.option_type === 'CE' ? '#34d399' : '#f87171', fontWeight: 700 }}>{s.index} {s.strike} {s.option_type}</span>
                <span style={{ color: '#64748b', fontSize: 12 }}>Entry ₹{s.entry_premium} → Target ₹{s.target_premium}</span>
                <span style={{ fontSize: 11, color: STATUS_COLOR[s.status] || '#64748b', background: '#1e293b', padding: '2px 8px', borderRadius: 20 }}>{s.status}</span>
              </div>
              <span style={{ color: '#475569', fontSize: 12 }}>{s.created_at?.slice(0, 16)}</span>
            </div>
            {expanded === s.id && (
              <div style={{ padding: '0 16px 16px', borderTop: '1px solid #1e293b' }}>
                <div style={{ fontSize: 13, color: '#94a3b8', lineHeight: 1.6, marginTop: 12 }}>{s.reasoning}</div>
                <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr 1fr', gap: 8, marginTop: 12 }}>
                  <div style={{ fontSize: 12, color: '#64748b' }}>Est. Profit: <span style={{ color: '#34d399' }}>₹{s.estimated_profit}</span></div>
                  <div style={{ fontSize: 12, color: '#64748b' }}>Max Loss: <span style={{ color: '#f87171' }}>₹{s.max_loss}</span></div>
                  <div style={{ fontSize: 12, color: '#64748b' }}>R:R: <span style={{ color: '#fbbf24' }}>1:{s.risk_reward}</span></div>
                </div>
              </div>
            )}
          </div>
        ))}
      </div>
    </div>
  );
}
```

- [ ] **Step 5: Implement Settings.jsx**

```jsx
import { useState, useEffect } from 'react';
import { getSettings, updateSettings } from '../api/settings';

export default function Settings() {
  const [form, setForm] = useState(null);
  const [saved, setSaved] = useState(false);
  useEffect(() => { getSettings().then(setForm); }, []);

  const handleSave = async () => {
    await updateSettings(form);
    setSaved(true);
    setTimeout(() => setSaved(false), 2000);
  };

  if (!form) return <div style={{ padding: 32, color: '#64748b' }}>Loading...</div>;

  const field = (label, key, type = 'number') => (
    <div style={{ marginBottom: 16 }}>
      <label style={{ display: 'block', fontSize: 12, color: '#64748b', marginBottom: 6, textTransform: 'uppercase', letterSpacing: '0.05em' }}>{label}</label>
      {type === 'checkbox' ? (
        <input type="checkbox" checked={form[key]} onChange={e => setForm(f => ({ ...f, [key]: e.target.checked }))} />
      ) : type === 'select' ? (
        <select value={form[key]} onChange={e => setForm(f => ({ ...f, [key]: e.target.value }))}
          style={{ background: '#1e293b', color: '#e2e8f0', border: '1px solid #334155', borderRadius: 8, padding: '8px 12px', width: '100%' }}>
          <option value="weekly">Weekly</option>
          <option value="monthly">Monthly</option>
        </select>
      ) : (
        <input type={type} value={form[key]} onChange={e => setForm(f => ({ ...f, [key]: e.target.value }))}
          style={{ background: '#1e293b', color: '#e2e8f0', border: '1px solid #334155', borderRadius: 8, padding: '8px 12px', width: '100%', boxSizing: 'border-box' }} />
      )}
    </div>
  );

  return (
    <div style={{ padding: 24, background: '#020617', minHeight: '100vh', maxWidth: 560 }}>
      <h2 style={{ color: '#e2e8f0', marginBottom: 24 }}>Settings</h2>
      <div style={{ background: '#0f172a', border: '1px solid #1e293b', borderRadius: 12, padding: 20, marginBottom: 16 }}>
        <h3 style={{ color: '#a855f7', marginBottom: 16, fontSize: 14, textTransform: 'uppercase', letterSpacing: '0.05em' }}>AI Parameters</h3>
        {field('Max capital per trade (₹)', 'max_capital_per_trade')}
        {field('Min risk:reward ratio', 'min_risk_reward')}
        {field('Preferred expiry', 'preferred_expiry', 'select')}
        {field('Max open positions', 'max_open_positions')}
        <div style={{ display: 'flex', gap: 16 }}>
          <label style={{ color: '#94a3b8', fontSize: 13, display: 'flex', alignItems: 'center', gap: 8 }}>
            <input type="checkbox" checked={form.watch_nifty} onChange={e => setForm(f => ({ ...f, watch_nifty: e.target.checked }))} /> Watch Nifty
          </label>
          <label style={{ color: '#94a3b8', fontSize: 13, display: 'flex', alignItems: 'center', gap: 8 }}>
            <input type="checkbox" checked={form.watch_banknifty} onChange={e => setForm(f => ({ ...f, watch_banknifty: e.target.checked }))} /> Watch BankNifty
          </label>
        </div>
      </div>
      <div style={{ background: '#0f172a', border: '1px solid #1e293b', borderRadius: 12, padding: 20, marginBottom: 16 }}>
        <h3 style={{ color: '#a855f7', marginBottom: 4, fontSize: 14, textTransform: 'uppercase', letterSpacing: '0.05em' }}>Angel One API</h3>
        <p style={{ color: '#475569', fontSize: 12, marginBottom: 16 }}>These are stored in server/.env — not editable here for security. Edit the .env file directly.</p>
        {['ANGEL_API_KEY', 'ANGEL_CLIENT_ID', 'ANGEL_TOTP_SECRET'].map(k => (
          <div key={k} style={{ background: '#1e293b', borderRadius: 8, padding: '8px 12px', marginBottom: 8, fontSize: 12, color: '#475569', fontFamily: 'monospace' }}>{k}=••••••••</div>
        ))}
      </div>
      <button onClick={handleSave} style={{ background: '#7c3aed', color: 'white', border: 'none', borderRadius: 10, padding: '12px 24px', fontWeight: 700, cursor: 'pointer', fontSize: 15 }}>
        {saved ? '✓ Saved' : 'Save Settings'}
      </button>
    </div>
  );
}
```

- [ ] **Step 6: Commit**

```bash
git add client/src/
git commit -m "feat: Positions, History, SuggestionsLog, Settings pages complete"
```

---

## Phase 6 — Final Wiring + Verification

### Task 18: End-to-end verification

- [ ] **Step 1: Copy env file and fill credentials**

```bash
cp "/Users/nigam/Local Sites/stock/server/.env.example" "/Users/nigam/Local Sites/stock/server/.env"
```

Edit `server/.env` with real Angel One API key, client ID, password, TOTP secret, and Anthropic API key.

- [ ] **Step 2: Run all server tests**

```bash
cd "/Users/nigam/Local Sites/stock/server" && npm test
```

Expected: All tests PASS.

- [ ] **Step 3: Start server**

```bash
cd "/Users/nigam/Local Sites/stock/server" && npm run dev
```

Expected: `Server running on port 4000`, `AI agent scheduler started`.

- [ ] **Step 4: Start client**

In a new terminal:
```bash
cd "/Users/nigam/Local Sites/stock/client" && npm run dev
```

Open http://localhost:3000.

- [ ] **Step 5: Verify Dashboard loads**

- NavBar shows all 5 links
- Option chain table loads with Nifty strikes
- Hovering column headers shows tooltips (IV, OI, LTP)
- ATM row is highlighted in purple
- Suggestion card shows "AI is watching the market..." when no suggestion pending

- [ ] **Step 6: Verify Settings saves**

Navigate to Settings → change Max capital per trade → click Save → value persists on refresh.

- [ ] **Step 7: Final commit**

```bash
cd "/Users/nigam/Local Sites/stock"
git add .
git commit -m "feat: complete AI options trading assistant — all screens wired"
git push origin main
```

Expected: All files pushed to https://github.com/nigamdj18/stockassist.

---

## Notes

- **During market hours only:** The AI agent cron runs Mon–Fri, 9:15–15:30 IST. Outside these hours the scanner does nothing — this is by design.
- **Angel One TOTP:** The `totp-generator` package needs your Google Authenticator secret (the base32 string from Angel One, not the 6-digit code). Find it in your Angel One app under API settings.
- **Lot sizes:** Nifty lot size is 50. If trading BankNifty, update `qty` in `routes/suggestions.js` to 15.
- **Paper vs real money:** The app places real orders on Angel One once you confirm a suggestion. Start with very small capital until you are confident in the AI's suggestions.
- **Symbol token for orders:** Angel One's `placeOrder` API requires a `symboltoken` (the numeric token for the option contract). The option chain data returns this per strike (`token` field). When wiring the confirm route in Task 11, retrieve the token from `ai_reasoning` or add a `symbol_token` column to the `suggestions` table and populate it from the option chain during the entry scan in `scheduler.js`. Pass it through to `orders.js`.
