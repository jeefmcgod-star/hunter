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
not start a second Hunter supervisor or service while the first is running.
With `--no-discord`, expect three processes total: the supervisor, collector,
and RugCheck logger. Add `--no-rugcheck` to omit the RugCheck child.
OS-level nonblocking exclusive locks prevent duplicate supervisors, collectors,
RugCheck workers, and Discord bots from starting within this project. Lock paths are based on the
resolved project root, not the current working directory or configured
database path. Locks are stored under `data\` and released by the operating
system when a process exits, including an abrupt process termination. Each
startup records its PID, parent PID, working directory, resolved database and
lock paths, and lock result in `logs\runtime_processes.jsonl`. Separate
checkouts have separate project roots and therefore separate locks.
The supervisor restarts any child service that exits unexpectedly using
bounded exponential backoff; restart and shutdown outcomes are recorded in
`logs\hunter_runtime.log`.

The supervisor writes bounded rotating diagnostics to
`logs\hunter_runtime.log`; collector and PumpPortal diagnostics remain in their
separate log files. Project-managed connections reject database mutations
unless they run through the shared writer transaction or coordinated schema
initialization path. Runtime SQLite busy waits are capped at one second, then
lock conflicts receive bounded transaction retries with exponential backoff.
Provider/network calls must stay outside write transactions. Repeated lock
failures should still be treated as an operational issue rather than ignored;
external tools that open the database directly do not participate in Hunter's
advisory writer lock.

## Collection and eligibility

PumpPortal is subscribed only to `subscribeMigration`; Hunter performs no
Almost Bonded, bonding-curve, token-creation subscription, or per-token trade
tracking. Only messages marked `txType=migrate` enter the active pipeline.
Migration payloads are durably spooled on the receive thread before any
database work; an independent persistence worker replays them until committed.
This keeps SQLite contention and reconciliation from blocking WebSocket intake.
Messages with diagnostic fields or unfamiliar nonempty pool labels are still
spooled. Unknown pool labels remain stored but cannot be associated with a
market or called out until supported. PumpPortal does not provide a replay
guarantee, so this protects events Hunter receives, not events missed during a
feed outage. The websocket reconnects with bounded backoff. Existing
creation-event records may still provide verified age context for
already-migrated candidates; they cannot create candidates or qualify callouts.
Historical creation and curve-tracking tables may remain in the database.

Solana Tracker `/tokens/latest` discovery and pre-migration sampling are
disabled. After a validated PumpPortal migration passes fresh RugCheck,
Hunter checks the exact mint with `/search` and requires `fees.total >= 2.7 SOL`;
only a passing result proceeds to token-info and exact-pool market statistics. Solana Tracker
token-info requests, retry handling, request budgets, and usage state are
documented in [solana_tracker.md](./solana_tracker.md).
When a candidate is deferred for missing market history, its next observation
is scheduled relative to the latest saved market snapshot; rescanning the same
snapshot does not keep pushing the collection deadline forward.
The pre-dispatch timing gate and Discord Motion field use the same resolver
for observed-history and provider price changes. Conflicting direction across
sources or a negative 5m, 1h, or 6h reading defers the callout; timing-hold
expiry cannot override a measured downtrend.

New automatic callouts require a validated PumpPortal Pump.fun migration and
the following ordered gates:

1. Fresh RugCheck evidence must pass; a rug/danger/concentration rejection
   stops processing.
2. Solana Tracker `/search` must return the exact mint with total fees paid no
   less than 2.7 SOL.
3. Solana Tracker token-info `risk.fees.total` must be at least 1 SOL, and the
   exact-mint profile must include a social link.
4. Remaining eligibility checks require market cap of $20,000-$100,000
   inclusive, liquidity of at least $10,000, and a 24-hour buy ratio of at
   least 0.5. RugCheck must have no danger-level risks or explicit
   concentration warning and must meet the top-1 <=35%, top-5 <=65%, and
   top-10 <=70% holder limits.

The verified migration and fee evidence must be available as of the callout
decision. Missing provider evidence remains queued for retry; no local
migration age or per-event request cutoff drops it. Token age is not an
eligibility gate. Directly verified present mint/freeze authorities fail and
verified absent authorities pass; missing direct authority evidence remains
NOT_CONFIGURED and does not independently block. A profile link is not a
social-post narrative or engagement signal. Existing timing and final
assessment gates still run after these hard eligibility checks.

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

The original Discord callout message is edited to report its highest sampled
market-cap return after 1, 2, and 3 hours, then again after 24 hours. Each
checkpoint uses observations only up to that checkpoint; if market cap is
unavailable, the message falls back to sampled price return or says the result
is unavailable. The latest checkpoint is persisted and retained when later
thesis or outcome edits update the same message. If Hunter is offline at a
checkpoint, the next run reports the latest elapsed checkpoint rather than
sending a burst of stale intermediate edits. These updates are observational,
not realized returns or a callout eligibility gate.

Callouts include a qualitative directional-evidence summary and separate
market/security risk context. Its confidence label is not a probability,
calibrated prediction, or trading instruction. The Discord embed shows
available 5-minute and 1-hour price changes as context; missing windows are
displayed as unavailable and are not eligibility gates. High volume alongside
falling prices is described as activity during a downtrend, not bullish
confirmation.

## Groq callout gate and thesis

Hunter runs deterministic eligibility and timing checks first. Only candidates
that pass those checks receive one compact Groq social review using exact-mint
social posts, the X profile description, token description, and available
social attention summary. Market statistics and security/fee data are not sent
to this final social gate; Hunter's existing deterministic gates have already
evaluated those areas. Profile descriptions and links are provider-reported
metadata, not verified claims or proof of affiliation. A social link is not
treated as a post, audience, sentiment, or engagement evidence. Groq may reject
only for a clearly evidenced, material identity contradiction or severe social
red flag; missing, weak, or mixed social evidence does not veto a candidate.
A valid Groq rejection blocks the callout. If the social review is unavailable
because of missing keys, quota, request errors, or invalid output, Hunter holds
the candidate and schedules at most one bounded recheck (two Groq requests
total for that snapshot); it does not bypass the final gate. The gate uses
short-timeout requests and does not retry a rate-limited key or issue an
immediate output-correction request. It uses one selected key per attempt;
the next durable attempt rotates to the next eligible key.

After successful delivery, Hunter stores one idempotent thesis job keyed to
the callout. A separate bounded worker generates the thesis and evidence
confidence from the saved callout snapshot, with up to two attempts, and edits
the Discord message with two to four concise positives and one explicit
downside. The narrative focuses on social story/hype and analytical
security/holder/authority evidence; market cap, price, liquidity, volume, and
return statistics are excluded. Confidence is displayed as LOW, MEDIUM, or
HIGH and describes support for the thesis, not price/profit odds. If thesis
generation fails, the durable post-callout job gets one retry; malformed output
does not trigger separate correction or recovery calls.
Before each keyed Groq request, Hunter reserves against both the key's stored
per-model quota and a persistent shared per-model rolling request/token budget
that is shared across configured keys. The default budgets are 29 requests/min,
7,900 tokens/min, 999 requests/day, and 199,999 tokens/day; these values are
shared across configured keys. Provider 429s
are recorded against the key and model and defer further requests during the
provider cooldown; callout gate and thesis attempts do not rotate credentials
within one attempt. Quota
headers and usage from successful HTTP responses are recorded even if the
response body is malformed. Generic HTTP 400 errors are treated as request
errors, not reasons to try another credential; only Groq's explicit JSON-mode
validation error uses a one-time request-format fallback. For
`openai/gpt-oss-20b`, Hunter omits JSON mode from the first request and validates
the returned JSON locally. Persisted job diagnostics retain the actual final
key slot and bounded, allow-listed
provider rate-limit headers/failover history, never key values or arbitrary
response headers.
Confidence means support for the thesis, not a probability of price
appreciation or profit. If current exact-token posts are unavailable, that gap
remains explicit; no social narrative is invented.
The callout reward field shows only the 1-hour and 24-hour observed rates.
Up to nine distinct Groq keys in `GROQ_API_KEY` and `GROQ_API_KEY_2` through
`GROQ_API_KEY_9` rotate round-robin using persisted key-selection state.
Duplicate key values are used only once. The callout gate and post-callout
thesis use one selected key per attempt; a bounded durable retry selects the
next eligible key rather than resending immediately across the key list. Key
values are not stored in Hunter's database. No social
provider collection or browser search is run.

The manual `run_token_thesis.py` command remains available for research. Set
Groq keys only when intentionally using Groq; do not commit credentials.

Social collection and search integrations have been removed. Groq remains enabled
for analysis of posts already in the social evidence store and for thesis
generation. Solana Tracker token-profile social links remain metadata; they are
not independently fetched or treated as social activity.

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
