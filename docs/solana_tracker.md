# Solana Tracker provider

`app.providers.solana_tracker.SolanaTrackerClient` provides token-info and
exact-pool statistics requests used by the collector. The live collector
does not use Solana Tracker's latest-token discovery endpoint.

Set credentials in `.env` using `SOLANA_TRACKER_API_KEY_9` through
`SOLANA_TRACKER_API_KEY_12`. Empty values are ignored and duplicate keys are
used only once. The client selects one active key in round-robin order for
each logical request. Rotation is thread-safe. All API methods and keys share
one provider-wide request pace,
persisted in `data/solana_tracker_usage.db` so concurrent client instances and
processes do not independently burst requests. Configure
`SOLANA_TRACKER_REQUESTS_PER_SECOND` to the documented limit for the actual
subscription; the default is a conservative 1 request per second and is not a
claim about the account's plan. A shared rolling 60-second cap is also enforced
across processes and keys. By default it is derived from the configured
per-second rate; set `SOLANA_TRACKER_REQUESTS_PER_MINUTE` lower if the
subscription has a stricter minute quota.

Migration enrichment is ordered to avoid spending provider requests on
rejected tokens: a fresh RugCheck `PASS` is required before `/search` or any
other Solana Tracker endpoint is requested. RugCheck failure rejects the
migration; missing or stale evidence stays queued. Hunter then queries
`/search` for the exact mint with `maxFeesTotal=2.7` (SOL). An unfiltered exact
mint lookup distinguishes an over-limit token from a token that is not yet
indexed; missing or malformed evidence remains queued. Only a passing exact
mint result proceeds to `/tokens/{mint}` and, when needed, `/stats/{mint}/{pool}`.
The token-info `risk.fees.total` minimum is a separate gate of 1 SOL.
When RugCheck evidence ages out before search, the migration is deferred with
backoff and its RugCheck stage is re-queued. This allows refreshed evidence to
unblock the oldest event without repeatedly polling it or starving later
migrations.

Solana Tracker enrichment is limited to verified PumpPortal Pump.fun
migrations; pre-migration tokens and DexScreener-only migration recovery do not
produce callouts. Migration jobs stay durable and retry in event order with
backoff until required provider evidence arrives or an explicit eligibility
failure is recorded. The provider also
enforces a 2,500-request monthly local
safety ceiling per active key; this local ceiling does not imply provider
entitlements.

HTTP 429 responses honor `Retry-After` (seconds or HTTP date). Each logical
request makes one HTTP attempt by default: migration jobs already persist
their request state, so inline retries would duplicate those
requests and can multiply one failure into several billed calls. If
`Retry-After` is absent or invalid, the client applies a shared short cooldown
and the worker schedules its bounded retry. One-off tooling can opt into
inline retries. The cooldown applies to every Solana Tracker endpoint and key.
Each HTTP attempt is charged to the local monthly request ceilings.
Endpoint metrics in the same usage database separately record attempts,
429s, retries, recoveries after 429, and calls that still failed after 429
for each active endpoint.

The client enforces a local ceiling of 2,500 HTTP requests per active API key
per UTC calendar month; there is no shared total cap that makes newly selected
keys inherit the previous keys' usage. Reservations are persisted before each
HTTP attempt in `data/solana_tracker_usage.db`, so restarts and concurrent
client instances share the per-key limits. Exhausted keys are skipped; failed
HTTP attempts count toward the ceilings. These local request-count guards do
not verify provider credit weighting, subscription plans, or remaining
provider credits.

An HTTP 403 quarantines that API key for 24 hours and stores the short
provider response message with its key fingerprint (never the key itself).
Other active keys continue round-robin use. If every key is quarantined or
the local monthly guard is exhausted, collection is deferred until the
earliest retry time instead of retrying every collector tick. A 403 still
requires checking the provider account or plan; the local client cannot restore
provider authorization.

Hunter's live collection does not call `/tokens/latest`; PumpPortal is the
discovery source. A validated Pump.fun migration event is persisted before
eligibility work starts. RugCheck must pass before any Solana Tracker request.
Hunter then calls `GET /search?query={mint}&maxFeesTotal=2.7`, verifies that a
returned row has the exact mint and `fees.total` no greater than 2.7 SOL, and
uses an unfiltered exact-mint search to distinguish an over-limit result from
an index miss. Unknown or incomplete data remains queued. After this gate,
Hunter requests `GET /tokens/{mint}`; PumpPortal's `pool` value can be a
protocol label such as `pump-amm`, not a pool account address. Hunter maps
that label to the provider market, requires an exact `token.mint` and pool
`tokenAddress` match, selects the corresponding `Solana Tracker pools[].poolId`,
and uses that actual pool ID in `GET /stats/{mint}/{poolId}`. The token-info
`risk.fees.total` minimum is 1 SOL and is independent of the `/search`
maximum-fees rule. It skips stats only when data already proves a hard
post-migration prerequisite fails or when required base market fields are
unavailable. Missing values remain unknown and never pass a gate.
Hunter marks market stats complete only when the exact-pool response contains
the 24-hour buy and sell counts required by the frozen eligibility rule.
Provider omissions can still leave data unavailable; missing data remains
unknown and does not pass a gate. RugCheck must pass before Solana Tracker
enrichment. RugCheck, search, token-info, and market evidence retry with
backoff while unavailable; unsupported data is never treated as a pass. There
is no migration age cutoff or per-event request cap, so delayed evidence
remains queued. A successful stats lookup is reused.
FDV is calculated as Solana Tracker USD
price multiplied by the provider's exact-pool token supply; both inputs and
the calculation method are retained with the snapshot. The response-received
time is stored as the market observation time; it is not represented as an
upstream exchange timestamp.

Solana Tracker's documented statistics windows include 5m, 1h, 4h and 24h,
not 6h. Hunter keeps 6h volume and buy/sell counts unknown and marks them
unsupported; it does not relabel 4h values as 6h. Token-info events can
provide a 6h price change, which Hunter stores when present. The active
`market_data_provider` is `solana_tracker`; the old DexScreener snapshot worker
is disabled. A passing `/search` fee result is followed by `/tokens/{mint}`,
which supplies the independent risk-fee value, profile, authority, and base
market fields. Before requesting exact-pool stats, Hunter checks whether
token-info already proves a required market-cap, minimum risk-fee, social-link,
or liquidity condition fails, or lacks the base fields needed for a complete
snapshot. For remaining migrations, Hunter requests exact-pool stats because
the frozen rule requires a 24-hour buy ratio.

The selector keeps at most 55 due migrations queued at once and dispatches one
mint per collection tick, oldest first. Migration enrichment retries missing
or invalid data with backoff and does not age out events or cap attempts.
Post-callout and pre-migration token-info sampling are disabled. Exact-mint
validation remains required.
DexScreener social fields
do not determine whether a token is queried; Solana Tracker's exact-mint
`token.strictSocials` profile supplies links used by social eligibility. The
worker stores `risk.fees.total` and the fee breakdown with observation time
and status. This independent risk-fee value must be at least 1 SOL. The
separate `/search` `maxFeesTotal=2.7` rule enforces a maximum total-fees-paid
eligibility value. Missing, invalid, stale, or not-yet-indexed values remain
unsupported and cannot pass either gate.

The same token-info response stores authority evidence only when its
`token.mint` and pool `tokenAddress` exactly match the requested mint. Hunter
treats explicit `null` values for both `pools[].security.mintAuthority` and
`freezeAuthority` as provider-reported absence. Missing, malformed, conflicting,
or older-than-25-hour evidence remains unknown; these claims are not direct
on-chain verification.

The existing token-info request also stores a bounded profile snapshot
(`token.name`, `token.symbol`, `token.description`, and up to eight HTTPS
entries from `token.strictSocials`) only when `token.mint` exactly matches the
requested mint. It is timestamped with the response and marked fresh for at
most 25 hours. Descriptions and links are unverified provider-reported
metadata; Hunter does not fetch linked pages or treat link presence as a post,
affiliation, audience, sentiment, or engagement signal. The Groq gate and
post-callout thesis may cite this metadata separately from actual stored
social posts. The profile is not a social-post ingestion source.

The Solana Tracker worker selects due migration-enrichment jobs only, queues
at most 55 per pass, and dispatches one mint at a time. It does not sample
ordinary candidates, callout watches, or post-callout outcomes. The shared
provider limiter paces requests; oldest pending events are processed first.

Candidate dormancy and reactivation are controlled by the collector and
PumpPortal migration state; Solana Tracker latest-token discovery is disabled
and cannot reactivate candidates.

Snapshot retention is bounded and conservative. By default, each pass can
remove at most 100 snapshots older than 30 days, while retaining each mint's
newest snapshot and every snapshot referenced by a callout, decision,
migration, provider/evidence record, or other snapshot-ID field. The policy
can be tuned or disabled through `callout_timing.snapshot_retention`.
KOL trade history and other non-snapshot records are not subject to this
retention policy.

The steady-state request count includes a `/search` eligibility lookup, one
`/tokens/{mint}` call for each passing migration, and an exact-pool `/stats`
call when remaining prechecks pass and the pool is present. Failed or missing
data is retried and the local monthly request ceiling still applies. Solana
Tracker discovery and post-callout sampling add zero requests in the live
collector. Actual provider credits may weight endpoints
differently from raw HTTP request counts, so the provider dashboard remains
authoritative.

Historical pool-candle/OHLCV and trade-history collection have been removed;
the rolling exact-pool statistics endpoint remains for market eligibility and
display fields. 24-hour outcome classification remains in place and uses the hourly callout
observations.

The same token-info response stores Solana Tracker's `risk.bundlers` count,
total balance, total supply percentage, and wallet detail JSON. Hunter reads
the provider's `totalPercentage`; it does not infer coordinated wallets or
recompute their combined share. The display uses the requested confidence
bands: 0% none, over 0 through 10% safe, 11 through 29% moderate, and over
30% high. Values in the gaps (over 10 through under 11, and over 29 through
30%) are explicitly uncategorized. Missing, malformed, or stale bundler data
is unknown. Bundler observations are informational and do not gate eligibility.

`config/kol_wallets.json` contains the 160 addresses and labels imported from
the supplied wallet export. Datastream documents a shared `transaction:kol`
room, not per-wallet `wallet:{address}` rooms. Hunter joins that room, then
filters incoming KOL trade batches against the configured 160-wallet roster.
Consequently, only trades present in Solana Tracker's shared KOL feed can be
observed; a configured wallet that is not on the provider's shared KOL roster
will not be tracked by this feed. Hunter stores deduplicated buy and sell
events by signature, wallet, and mint, and exposes 24-hour distinct buyer
counts. The pro-buy confidence bands are high at 6 or more distinct
tracked-wallet buyers, normal at 2 through 5, and low below 2. This is one
directional confidence group, not a hard eligibility gate or a replacement for
the overall evidence assessment. The stream begins collecting after Hunter
starts and does not backfill earlier trades; disconnects and missing prior
events mean the observed count can be an undercount. Last observed side is
shown, while current holding balance remains unknown because this feed does
not establish positions. These are confidence-only signals, never eligibility
filters.

KOL wallet streaming is controlled by `kol_wallet_tracker.enabled` in
`config/collection.json` and is currently disabled. The collector will not
start the KOL stream unless the setting is enabled. Re-enabling it requires
Datastream access and only provides the shared KOL-room coverage described
above; it does not guarantee coverage of every wallet in the local roster.

For Datastream, copy the full `wss://` URL from the Solana Tracker dashboard to
`SOLANA_TRACKER_WS_URL` in `.env`. The full URL may contain a credential, so
keep it private. `SOLANA_TRACKER_DATASTREAM_API_KEY` remains available for accounts that provide
a separate key; older deployments can still fall back to the first
`SOLANA_TRACKER_API_KEY`. The worker answers Datastream JSON `ping` frames with
`pong` and rejoins the KOL room after reconnecting. A successful socket
connection alone does not prove trades are arriving; verify
`kol_wallet_trade_observations` receives events.

PumpPortal HTTP 5xx handshake failures are upstream gateway errors. Hunter
keeps the migration inbox intact and retries with capped exponential backoff;
new migration events cannot arrive until PumpPortal accepts the connection.
The PumpSwap minimum-balance warning is separate from the free migration
subscription.
