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

Runtime databases and market-state files under `backend/data` are intentionally
excluded from builds and Git. Do not delete active algorithm databases or Docker
volumes during source cleanup.
