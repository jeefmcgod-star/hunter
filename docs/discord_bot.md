# Hunter services and automatic callouts

Hunter's coordinated runtime contains three services:

- the collector, which discovers candidates and records market, fee, and
  PumpPortal migration observations;
- the RugCheck logger, which records provider security reports;
- the Discord bot, which delivers automatic callouts and updates their
  24-hour outcome status.

Run the coordinated service set from the project directory:

```powershell
.\.venv\Scripts\python.exe scripts\run_hunter.py
```

Use `--no-discord` to run the collector and RugCheck logger without Discord
delivery. The supervisor initializes the required database schemas before
starting child processes and shuts down the other services if one exits. Do
not start a second collector or RugCheck logger while the supervisor is
running. Individual scripts remain available for maintenance.

## Collection and eligibility

PumpPortal is the real-time source for Pump.fun migration events. The feed
does not promise historical replay, so a migration missed while Hunter is
offline remains unverified unless a valid event is later received. Hunter first
persists migration payloads in a durable inbox, then reconciles pending events
against exact-mint candidates and found snapshots with the matching destination
pool. Delayed matching has no three-minute cutoff. Invalid events remain
rejected. A single listener reconnects with exponential backoff capped at 60
seconds, and connection and reconnection times are recorded.

Solana Tracker's `/tokens/latest` page 1 is polled every 30 minutes for
discovery. It returns at most 100 tokens and is not complete market coverage.
DexScreener supplies batched market snapshots for known candidates. Solana
Tracker token-info requests are limited to qualifying migrated candidates;
shared request pacing, retry handling, request budgets, and usage state are
documented in [solana_tracker.md](./solana_tracker.md).

New automatic callouts require all of the following at decision time:

- a verified PumpPortal migration event for the exact mint and destination
  pool;
- market cap of at least $20,000;
- at least one provider-reported social or website link;
- a fresh Solana Tracker `risk.fees.total` observation of at least 10, used
  only as a provisional proxy for Global Fees Paid;
- fresh Solana Tracker token-info evidence for the exact mint reporting both
  mint and freeze authorities as `null`.

Solana Tracker authority claims are provider-reported, not direct on-chain
proof. An explicit `null` is treated as disabled only when both authority
fields are present and valid for the exact mint; missing, stale, conflicting,
or malformed data remains unknown and does not satisfy a gate. A social link
is not a social-post narrative or engagement signal.

After a conclusive hard-gate failure, Hunter excludes that mint from routine
collection. Existing candidate, snapshot, security, and callout history is
retained; already-delivered callouts continue to be observed through outcome
maturity.

## Callout outcomes

Each new callout tracks sampled market-cap observations for 24 hours. A win
requires an observed market cap at least 1.2 times the entry market cap.
Otherwise, a result is recorded only when the entire window has adequate
coverage. An observation gap over ten minutes or a missing boundary
observation makes the result unscorable. These are sampled observations, not
continuous prices, executable fills, or realized returns.

Callouts include a qualitative directional-evidence summary and separate
market/security risk context. Its confidence label is not a probability,
calibrated prediction, or trading instruction.

## Groq narrative and thesis

Automatic callout analysis can use the linked X post and exact-mint social
evidence already stored for a token. It reports missing or stale evidence
instead of filling gaps with an invented narrative. Groq analysis is stored
as generated analysis and does not change verified facts or bypass migration,
market, fee, authority, liquidity, or buy-ratio gates. If no current social
evidence exists, the analysis reports that limitation.

The manual `run_token_thesis.py` command remains available for research. Set
`GROQ_API_KEY` only when intentionally using Groq; do not commit credentials.

## Discord setup

1. Install dependencies in the Hunter virtual environment with
   `.\.venv\Scripts\python.exe -m pip install -r requirements.txt`.
2. Configure `DISCORD_BOT_TOKEN` and `HUNTER_CALLOUT_CHANNEL_ID` in the
   process environment or local `.env` file.
3. Invite the bot with the `bot` and `applications.commands` scopes. Grant
   permission to view the channel, send messages, embed links, and read
   message history so matured callouts can be edited.
4. Start Hunter with `scripts\run_hunter.py`.

The `/analyze` command is a manual research view and does not create an
automatic callout. `/callouts` shows delivered callouts and their tracked
outcomes. Slash-command registration is global and may take time to appear.
