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
rejected tokens: a current RugCheck `PASS` is required before `/tokens/{mint}`
is requested. If RugCheck is unsupported or stale, enrichment waits for a
fresh result; a RugCheck `FAIL` rejects the migration enrichment. Hunter checks
the token-info response against the post-bond market, fee, social, and
liquidity gates before requesting `/stats/{mint}/{pool}`. A failed precheck
skips the stats request.

For request conservation, Solana Tracker enrichment is limited to verified
migrations. It does not scan or enrich pre-migration candidates, and it stops
polling a mint after a callout is sent. Migration requests have a per-mint cap;
post-callout outcome coverage may therefore be incomplete. The provider also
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
discovery source, so Solana Tracker requests are reserved for confirmed
migrations. On a verified PumpPortal
migration event, Hunter requests `GET /tokens/{mint}` with the token mint
(contract address). PumpPortal's `pool` value can be a protocol label such as
`pump-amm`, not a pool account address. Hunter maps that label to the provider
market, requires an exact `token.mint` and pool `tokenAddress` match, selects
the corresponding Solana Tracker `pools[].poolId`, and uses that actual pool
ID in `GET /stats/{mint}/{poolId}`. It never sends the protocol label as the
token mint or as the stats pool address. After the single `/tokens/{mint}`
response, Hunter skips the stats request when known data already fails a hard
post-bond prerequisite (market-cap bounds, minimum fees, required social link,
or the frozen liquidity floor), or when token-info lacks fields required for a
complete market snapshot. Otherwise, it fetches exact-pool stats because the
frozen rule requires a 24-hour buy ratio. Skipped stats are recorded with the
precheck reason; missing values remain unknown and never pass a gate. Failed,
incomplete, or not-yet-indexed responses are not retried.
Hunter marks market stats
complete only when the exact-pool response contains the 24-hour buy and sell
counts required by the frozen eligibility rule. Provider omissions can still
leave data unavailable; missing data remains unknown
and does not pass a gate.
RugCheck holder requests are capped at three attempts per migration event,
with retry delays capped at 60 seconds. These independent workers start from
the same migration event, so holder and fee collection can proceed while market
data is being indexed. Fee eligibility is evaluated separately from market
data availability.
Retries do not extend the token's age or market-cap tracking window. Reaching
a request budget marks that provider stage failed/unknown; it never counts as
a passed security or eligibility check. A successful stats lookup is reused;
failed or incomplete 24-hour buy/sell responses are not retried. FDV is calculated as Solana Tracker USD
price multiplied by the provider's exact-pool token supply; both inputs and
the calculation method are retained with the snapshot. The response-received
time is stored as the market observation time; it is not represented as an
upstream exchange timestamp.

Solana Tracker's documented statistics windows include 5m, 1h, 4h and 24h,
not 6h. Hunter keeps 6h volume and buy/sell counts unknown and marks them
unsupported; it does not relabel 4h values as 6h. Token-info events can
provide a 6h price change, which Hunter stores when present. The active
`market_data_provider` is `solana_tracker`; the old DexScreener snapshot worker
is disabled. One `/tokens/{mint}` response supplies a migration's fee, profile,
authority, and base market fields. Before requesting exact-pool stats, Hunter
checks whether token-info already proves a required market-cap, fee, social-link,
or liquidity condition fails, or lacks the base fields needed for a complete
snapshot. Those cases are recorded as skipped and do not spend a stats request.
For remaining migrations, Hunter requests exact-pool stats because the frozen
rule requires a 24-hour buy ratio.
Migration enrichment uses one token-info attempt per event; subsequent
scheduled polls do not repeat that request for the same event. No Solana
Tracker observations are requested after a callout is sent. One mint is
dispatched at a time, with pending migrations first and the provider-wide
request limiter enforced. Missing or unsupported fields remain unknown, and
callouts require a verified Solana Tracker snapshot.

The token-info selector keeps at most 55 due migrations queued at once, but
dispatches only one mint per collection tick so newly received migrations can
take priority on the next tick. Migration token-info requests are limited to
one per migration event. Post-callout Solana Tracker polling is disabled. There is no
Solana Tracker latest-token discovery or pre-migration token-info sampling in
the live collection pass. Exact-mint validation remains required.
DexScreener social fields
do not determine whether a token is queried; Solana Tracker's exact-mint
`token.strictSocials` profile supplies links used by social eligibility. The
worker stores `risk.fees.total` and the fee breakdown with observation time
and status. This field is only a provisional proxy for the 3-unit Global Fees
Paid eligibility threshold: the provider's public documentation does not
establish lifetime completeness or confirm units. Missing, invalid, or stale
values do not satisfy the threshold.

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
provider limiter can pace requests further; the local per-event attempt cap
prevents repeat billing after a failed request.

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

The steady-state request count is one `/tokens/{mint}` call for each confirmed
migration that needs enrichment, plus at most one exact-pool `/stats` call when
the precheck passes and the pool is present. Precheck failures use no stats
request. The worst case is one token-info attempt and one stats attempt per
migration; failed or missing data is not retried, and the local monthly request
ceiling still applies. Solana Tracker discovery and post-callout sampling add
zero requests in the live collector. Actual provider credits may weight endpoints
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
