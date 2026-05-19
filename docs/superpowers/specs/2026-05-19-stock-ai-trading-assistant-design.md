# AI Options Trading Assistant — Design Spec
**Date:** 2026-05-19  
**Project:** `/Users/nigam/Local Sites/stock`

---

## Overview

A personal AI-powered Indian stock market options trading assistant. The app watches Nifty/BankNifty live data, uses Claude AI to find good trade setups, presents a suggestion card with full reasoning, and executes the order on Angel One only after the user confirms. The user stays in control at every step while the AI does all the analysis and monitoring.

**Primary goal:** Help a complete beginner learn options trading by doing — real data, real decisions, AI guidance at every step.

---

## Tech Stack

| Layer | Technology |
|---|---|
| Frontend | React + Vite |
| Backend | Node.js + Express |
| Database | PostgreSQL |
| AI Agent | Claude API (claude-sonnet-4-6) |
| Market Data + Orders | Angel One SmartAPI |
| Charts | Recharts |
| Scheduler | node-cron |

---

## Architecture

```
Angel One SmartAPI
       ↓  (live option chain, spot price, OI, IV, WebSocket feed)
AI Agent (Node.js + Claude API)
  - Market Scanner: runs every 5 min, 9:15–15:30 IST
  - Claude Analyzer: picks best strike, CE/PE, estimates P&L, writes reasoning
  - Position Monitor: watches open trades every 1 min, triggers exit alerts
  - Alert Queue: holds pending suggestions waiting for user confirmation
       ↓ suggestion   ↑ confirm/reject
Node.js + Express Backend
  - Auth Proxy: Angel One login, token refresh, keeps credentials server-side
  - Order Executor: places confirmed trades via Angel One API
  - REST + WebSocket: pushes live suggestions and price updates to React UI
       ↓
React Frontend ←→ PostgreSQL
```

**Core user flow:**
> Open app → live data loads → AI suggestion appears → user confirms → order placed on Angel One → AI monitors position → exit alert → user confirms → squared off

---

## AI Agent Logic

The agent runs as a background Node.js worker on a cron schedule during market hours.

**Entry scan (every 5 minutes):**
1. Fetch Nifty spot price and full option chain from Angel One
2. Identify ATM strike and ±5 strikes around it
3. Check OI concentration — high PE OI = strong support below, high CE OI = resistance above
4. Check IV percentile — below 20th percentile = options cheap (favour buying)
5. Check short-term trend via 5-min OHLCV (simple EMA 9 vs EMA 21)
6. Check time to expiry — avoid entering on expiry day
7. Calculate risk:reward — only suggest if ≥ 1:1.5
8. Pass all data to Claude API with a structured prompt → Claude returns: strike, CE/PE, entry premium, target, stop loss, plain-English reasoning
9. Save suggestion to DB, push to frontend via WebSocket

**Exit monitoring (every 1 minute per open position):**
1. Fetch current LTP for each open position
2. If LTP ≥ target premium → generate "Take Profit" exit alert
3. If LTP ≤ stop loss premium → generate "Stop Loss" exit alert
4. If 30 minutes before market close and position still open → generate "End of Day" exit alert
5. Push exit alert to frontend → user confirms → order squared off

**Max positions:** 2 open at a time (configurable in Settings).

---

## Database Schema

```sql
-- AI-generated trade suggestions
suggestions (
  id, index, strike, option_type, expiry,
  entry_premium, target_premium, stop_loss_premium,
  estimated_profit, max_loss, risk_reward,
  reasoning TEXT,
  status ENUM('pending','confirmed','skipped','expired'),
  created_at, expires_at
)

-- Placed orders
orders (
  id, suggestion_id,
  angel_order_id, symbol, strike, option_type,
  action ENUM('BUY','SELL'),
  qty, price, status,
  placed_at
)

-- Open positions with live tracking
positions (
  id, order_id,
  entry_price, current_ltp,
  pnl, pnl_pct,
  status ENUM('open','closed'),
  opened_at, closed_at
)

-- Full AI reasoning log
ai_reasoning (
  id, suggestion_id,
  nifty_spot, atm_strike, iv_percentile,
  oi_analysis TEXT, trend_analysis TEXT,
  claude_prompt TEXT, claude_response TEXT,
  created_at
)

-- Completed trade history
trade_history (
  id, position_id,
  entry_price, exit_price, pnl, pnl_pct,
  entry_at, exit_at,
  exit_reason ENUM('target','stop_loss','manual','end_of_day')
)
```

---

## Frontend Screens

### 1. Dashboard (main screen)
**Layout:** Terminal style — option chain left (60%), right panel (40%), payoff diagram below.

- **Left — Option Chain:** Nifty / BankNifty toggle, expiry selector, table of strikes (Strike | CE LTP · CE OI · CE IV | PE LTP · PE OI · PE IV), ATM row highlighted, every column header has a tooltip explaining the term in plain English
- **Right — AI Suggestion Card** (when available): index, strike, CE/PE, expiry, entry premium, target, stop loss, risk:reward, plain-English AI reasoning, payoff mini-chart, **Confirm / Skip** buttons. Valid-for countdown timer.
- **Bottom — Payoff Diagram:** Recharts line chart, P&L at expiry across price range, breakeven + current price + target markers

### 2. Positions
Live table of open trades: entry price, current LTP, P&L (₹ and %), AI monitoring status badge.
Exit alert banner (red) when AI signals to close — user confirms → order placed.

### 3. History
All completed trades table. Cumulative P&L line chart over time.
AI scorecard: total suggestions, confirmed count, win rate, average return per confirmed trade.

### 4. Suggestions Log
Full log of every AI suggestion — confirmed, skipped, or expired.
Each row expandable to show full AI reasoning and what actually happened (outcome).
Learning tool: see if skipped suggestions would have worked.

### 5. Settings
- Angel One: API key, Client ID, TOTP secret (for auto-login token refresh)
- AI parameters: max capital per trade (₹), min risk:reward ratio, preferred expiry (weekly/monthly), indices to watch (Nifty / BankNifty / both)

---

## Inline Learning System

Every technical term in the option chain is hoverable — tooltip explains it in one sentence in plain English. Terms covered: IV, OI, ATM, ITM, OTM, Theta, Delta, lot size, premium, expiry, CE, PE, breakeven.

On the AI suggestion card, each data point (IV percentile, OI analysis, EMA trend) links to a short explainer. The user learns what the AI is looking at by reading its reasoning on real trades.

---

## Angel One SmartAPI Integration

- **Auth:** JWT token via client ID + API key + TOTP. Auto-refreshed daily at 8:00 AM IST via cron.
- **Option chain data:** `getOptionChainData` endpoint, polled every 60 seconds during market hours
- **Real-time quotes:** WebSocket smart stream for LTP updates on open positions
- **Order placement:** `placeOrder` endpoint, `MARKET` order type, `NSE_FO` exchange
- **Historical OHLCV:** `getCandleData` for EMA trend calculation (5-min candles)

---

## Key Constraints

- API keys stored only in backend `.env` — never exposed to frontend
- Max 2 open positions at a time (reduces risk for beginner)
- Agent only runs during market hours (9:15–15:30 IST, Mon–Fri, non-holiday)
- No automatic order execution — every trade requires explicit user confirmation
- All AI suggestions and reasoning stored permanently for learning review
