# AXON agents (paper)

Server runner for the AXON paper-trading agents. Paper money only: no exchange keys, no orders are ever sent to an exchange.

- `agents` workflow: every 5 minutes, ticks every 30 s. State is published to branch `data` (`state.json`).
- `control` workflow: kill / stop / start / mode / approve from the GitHub app.
- Optional Telegram alerts: add repository secrets `TG_TOKEN` and `TG_CHAT`.
