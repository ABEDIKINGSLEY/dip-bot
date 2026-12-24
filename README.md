# Dip Bot – paper trading (no real money)

Runs two backtested strategies on live Binance prices, every 15 minutes, with pretend $100 accounts:

| Strategy | Coins | Buy | Sell | Stop | Time limit | Size |
|---|---|---|---|---|---|---|
| Panic Dip | $20M+ traded in 24h | 6% below the 24h low | +3% | −10% | 24h | 5 trades × 20% |
| Daily Dip | $10M+ traded in 24h | 5.5% below the 24h low | +3% | −10% | 24h | 10 trades × 10% |

Costs and fills are the strict backtest assumptions: 0.15% fee per side, 0.15% slippage on stop/time exits,
an order only fills if the price trades 0.5% through it. Safety: 3 stop-losses in a day pauses a strategy until tomorrow.

Files: `dip_bot.py` (the bot), `.github/workflows/dip-bot.yml` (the schedule), `state.json` (the bot's memory,
created automatically), `trades.csv` (every closed trade, created automatically).

Telegram: a message for each buy and sell, a scoreboard every evening around 21:00 Lagos time.
Send `/status` to the bot for the latest numbers (answered at the next run, within 15 minutes).

Secrets: `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID` (required); `EMAIL_ADDRESS`, `EMAIL_APP_PASSWORD`, `EMAIL_TO` (optional).
Actions → Dip Bot → Run workflow: `test` (check everything), `run` (normal), `report` (scoreboard now), `reset` (start over).
