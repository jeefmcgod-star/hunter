# Solana Tracker provider

`app.providers.solana_tracker.SolanaTrackerClient` provides the latest-token
discovery and token-info requests used by the collector.

Set credentials in `.env` using `SOLANA_TRACKER_API_KEY`,
`SOLANA_TRACKER_API_KEY_2`, and `SOLANA_TRACKER_API_KEY_3`. Empty values are
ignored and duplicate keys are used only once. The client selects one
configured key in round-robin order for each logical request. Rotation is
thread-safe. All API methods and keys share one provider-wide request pace,
persisted in `data/solana_tracker_usage.db` so concurrent client instances and
processes do not independently burst requests. Configure
`SOLANA_TRACKER_REQUESTS_PER_SECOND` to the documented limit for the actual
subscription; the default is a conservative 1 request per second and is not a
claim about the account's plan.

HTTP 429 responses honor `Retry-After` (seconds or HTTP date). If it is absent
or invalid, Hunter applies bounded exponential backoff with jitter, for at
most three retries. The resulting cooldown applies to every Solana Tracker
endpoint and key. Each retry is charged to the local monthly request ceilings.
Endpoint metrics in the same usage database separately record attempts,
429s, retries, recoveries after 429, and calls that still failed after 429
for each active endpoint.

The client enforces a default ceiling of 2,500 HTTP requests per configured
API key and 7,500 requests total per UTC calendar month. Reservations are
persisted before each HTTP attempt in `data/solana_tracker_usage.db`, so
restarts and concurrent client instances share the limits. Exhausted keys are
skipped; failed HTTP attempts count toward the ceilings. These are request
counts, not provider-credit accounting, and do not verify subscription plans
or remaining provider credits.

Solana Tracker `/tokens/latest` page 1 supplies token and pool discovery every
30 minutes. It returns at most 100 tokens per request, so faster feed churn
may cause Hunter to miss tokens between scans. DexScreener remains the live
batched market-snapshot source for candidates.

The fee-observation worker considers at most 55 recent tokens per pass, and
only requests token info for tokens whose latest snapshot has verified
Pump.fun migration evidence, exact-mint pairing, social links, and market cap
of at least $20,000. Successful token-info observations are scheduled once per
24 hours; failed or invalid observations retry after one hour unless a final
429 supplies a longer or shorter `Retry-After` delay, subject to the shared
request ceilings. Existing fresh scheduled observations are reused rather
than requested again. The worker stores `risk.fees.total` and the fee
breakdown with observation time and status. This field is only a provisional
proxy for the 5-unit Global Fees Paid eligibility threshold: the provider's
public documentation does not establish lifetime completeness or confirm
units. Missing, invalid, or stale values do not satisfy the threshold.

The same token-info response stores authority evidence only when its
`token.mint` and pool `tokenAddress` exactly match the requested mint. Hunter
treats explicit `null` values for both `pools[].security.mintAuthority` and
`freezeAuthority` as provider-reported absence. Missing, malformed, conflicting,
or older-than-25-hour evidence remains unknown; these claims are not direct
on-chain verification.

At 55 eligible tokens over a 31-day month, one successful daily token-info
request per token uses up to 1,705 requests. One discovery request every 30
minutes adds up to 1,488, for a planned total of 3,193 requests before retries
or other calls. With three keys evenly rotated this averages about 1,065
requests per key. Failed attempts also consume budget.

Pool-statistics, OHLCV, and trade-history collection have been removed.
Entry-to-24-hour-peak scoring uses Hunter's ordinary market snapshots; it
does not require historical pool candles or trade backfills. Request ceilings
count HTTP requests, not provider-credit weighting; verify the account's
credit accounting separately.

The same token-info response stores Solana Tracker's `risk.bundlers` count,
total balance, total supply percentage, and wallet detail JSON. Hunter reads
the provider's `totalPercentage`; it does not infer coordinated wallets or
recompute their combined share. The display uses the requested confidence
bands: 0% none, over 0 through 10% safe, 11 through 29% moderate, and over
30% high. Values in the gaps (over 10 through under 11, and over 29 through
30%) are explicitly uncategorized. Missing, malformed, or stale bundler data
is unknown. Bundler observations are informational and do not gate eligibility.

`config/kol_wallets.json` contains the 160 addresses and labels imported from
the supplied wallet export. With the same configured Solana Tracker key,
`app.kol_wallet_tracker` subscribes to each `wallet:{address}` room on
`wss://datastream.solanatracker.io/{API_KEY}`. It stores deduplicated buy and
sell events by signature, wallet, and mint, and exposes 24-hour distinct buyer
counts. The confidence signal is positive at 7 or more distinct tracked-wallet
buyers and neutral at 2 through 6. Fewer than 2 is not treated as negative
while history is partial. The stream begins collecting after Hunter starts and
does not backfill earlier trades; disconnects and missing prior events mean
the observed count can be an undercount. Last observed side is shown, while
current holding balance remains unknown because this feed does not establish
positions. The supplied list is treated as the user's tracked-wallet roster;
Hunter does not claim that every listed wallet meets Solana Tracker's private
KOL-performance classification. These are confidence-only signals, never
eligibility filters.

For Datastream, copy the full `wss://` URL from the Solana Tracker dashboard to
`SOLANA_TRACKER_WS_URL` in `.env`. The full URL may contain a credential, so
keep it private. `SOLANA_TRACKER_DATASTREAM_API_KEY` remains available for
accounts that provide a separate key; older deployments can still fall back to
the first `SOLANA_TRACKER_API_KEY`. The worker answers Datastream JSON `ping`
frames with `pong` and automatically rejoins all 160 wallet rooms after a
reconnect. A successful socket connection alone does not prove trades are
arriving; verify `kol_wallet_trade_observations` receives events.

PumpPortal HTTP 5xx handshake failures are upstream gateway errors. Hunter
keeps the migration inbox intact and retries with capped exponential backoff;
new migration events cannot arrive until PumpPortal accepts the connection.
The PumpSwap minimum-balance warning is separate from the free migration
subscription.
