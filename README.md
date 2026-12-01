# MyDailyTradingSignals

Real-time NIFTY, BANKNIFTY, and SENSEX dashboard backed by Zerodha Kite market data.

The production UI contains four focused work areas:

- Liquidity Hunter Pro trading controls and live position monitoring
- Advanced cash-index, futures, terminal, and multi-timeframe charts
- Live Market Indices
- CRT-Based BTST Strategies

The FastAPI backend retains the existing trading, feed, risk, and algorithm modules.

## Local development

Backend:

```powershell
cd backend
..\.venv\Scripts\python.exe -m uvicorn main:app --reload --host 127.0.0.1 --port 8000
```

Frontend:

```powershell
cd frontend
npm install
npm run dev
```

The local dashboard is available at `http://localhost:3000`.

## Production

```powershell
docker compose -f docker-compose.prod.yml config --quiet
docker compose -f docker-compose.prod.yml up -d --build
```

Configure backend credentials in `backend/.env` and frontend settings in
`frontend/.env.local` for local development. Production frontend requests use
same-origin `/api` and `/ws` paths behind the reverse proxy.

For production live trading, set `LIVE_TRADE_ENABLED=true`,
`LIVE_DEPLOYMENT_MODE=production`, `FORCE_OUTBOUND_IPV4=true`, and
`LIVE_STATIC_IP` to the droplet's outbound public IPv4 in `backend/.env`.
Whitelist that same IPv4 in the Kite Connect developer IP settings, then
recreate the backend container.

### Liquidity Hunter: production shows WAIT BROKER

The dashboard WebSocket is not proof that the trading feed or broker preflight
is ready. REST fallback can keep index prices updating while trading correctly
remains blocked. The terminal's broker badge uses trading-feed readiness, and
execution errors appear separately from strategy waiting reasons.

`WAIT_BROKER` means authentication or the trading feed is unavailable.
For an AI-approved setup with connected authentication and feed, `WAIT_ARMING`
means today's broker preflight/session arming is still pending; the actual
preflight error is retained. This label does not arm trading or relax any checks.

Run these read-only checks **on the droplet**, from the repository directory:

```bash
bash scripts/check-production-env.sh "${BACKEND_ENV_FILE:-backend/.env}"
bash scripts/diagnose-liquidity-hunter.sh
```

The first command verifies the host's configured outbound IPv4; with live trading
enabled, missing/mismatched IP or disabled IPv4 fails the check. It cannot verify
the Kite developer-console whitelist. The second prints effective container
flags, environment-file differences by key name, and persisted trading-journal
health without printing credentials or calling broker APIs.

Compose defaults to `backend/.env`, **not** the root `.env.production`.
`BACKEND_ENV_FILE` can select another file. Container environment values are
frozen at creation; editing the mounted file alone does not update live flags.
After reviewing settings and open positions, recreate the backend to apply
configuration changes. Restarts reset live approvals OFF; only the owner should
manually re-enable them. Never bypass IP, freshness, preflight or risk checks to
clear a waiting badge.

Runtime databases and market-state files under `backend/data` are intentionally
excluded from builds and Git. Do not delete active algorithm databases or Docker
volumes during source cleanup.
