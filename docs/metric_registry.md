# Hunter metric and collection registry

This describes the current market-analysis and automatic-callout path.
Historical provider tables may remain in `data/hunter.db`; their presence
does not mean the retired collectors still run. See
[hunter_data_inventory.md](./hunter_data_inventory.md) for the historical
audit record.

## Collection sources and gates

| Source | Current role |
|---|---|
| PumpPortal | `subscribeMigration` only. Hunter does not subscribe to `subscribeNewToken` or per-token trade streams; unsolicited create/trade messages are ignored. Valid migration events are durably spooled and start post-migration enrichment. The feed does not promise historical replay. |
| Solana RPC | A bounded `getTransaction` lookup uses the exact PumpPortal create-event signature at `finalized` commitment for migrated candidates currently within the configured market-cap range. Hunter accepts the block time only when the returned transaction succeeded, contains the requested signature, and has an exact-mint SPL Token `initializeMint`/`initializeMint2` instruction. Transient failures retry at most twice after the initial attempt; unresolved age blocks callouts. |
| Solana Tracker | No `/tokens/latest` discovery, candidate polling, or post-callout sampling. Only verified PumpPortal migration jobs can request `/tokens/{mint}` once; exact-pool `/stats` is requested at most once and only if token-info does not already prove a hard prerequisite failure and the frozen 24-hour buy-ratio rule still needs it. Token-info also supplies fee, profile, and provider-reported authority observations. Requests share a provider-wide rate limiter and persisted request budget. |
| DexScreener | Routine batched market snapshots and exact-mint pair context remain active for known candidates; migration lookups are skipped after an exact-pool Solana Tracker snapshot has been saved. |
| RugCheck | Timestamped security reports. Provider-reported authority fields are not direct on-chain proof. |

A new automatic callout requires a verified PumpPortal migration event or a
recovered exact-mint PumpSwap pair for a token with a valid PumpPortal creation
event, exact-mint pairing, market cap from $20,000 through $100,000 inclusive, and a verified
mint-creation age under 60 minutes. Age is derived from the finalized Solana
RPC block time for the exact PumpPortal create-event transaction, not
DexScreener pool age. Age at or above 60 minutes, or missing/unverified age,
blocks the callout; queued messages are rechecked at dispatch. Before
migration, the curve screen records only provisional results and explicitly
defers social analysis. USD market-cap, holder, and fee gates remain
unsupported until their post-migration sources can evaluate them. Full
eligibility and social analysis run only after verified migration. A callout
also requires at least one social or website link,
a fresh `risk.fees.total >= 3` Solana Tracker observation, and fresh exact-mint
Solana Tracker token-info claims that both mint and freeze authorities are
`null`. Authority claims are provider-reported, not direct on-chain proof;
missing, stale, conflicting, or malformed data remains unknown and fails the
gate. The fee value is a provisional proxy for Global Fees Paid; documented
lifetime completeness and units are unavailable.

## Public analysis metrics

`app.token_analysis.METRIC_GROUPS` is the authoritative field registry used
for token analysis and thesis context. It exposes four groups:

- **Market:** `price_usd`, `mcap`, `market_cap_usd`, `fdv_usd`,
  `volume_{m5,h1,h4,h6,h24}_usd`, provider `price_change_*`, `buys_*`,
  `sells_*`, `txns_*`, `gt_buyers_*`, `gt_sellers_*`, `token_age_minutes`,
  `pool_age_minutes`, and `pair_created_at_ms`.
- **Liquidity:** `liquidity_usd`, `liquidity_to_market_cap`, and
  `liquidity_change_{m5,h1,h6,h24}_pct`.
- **Momentum:** `price_return_{m5,h1,h6,h24}_pct`,
  `volume_acceleration_{m5_vs_h1,h1_vs_h6,h6_vs_h24}`,
  `volume_to_market_cap_h24`, `price_volume_divergence_h1`,
  `abnormal_price_jump_m5`, and `prolonged_flat_minutes`.
- **Volatility and drawdown:** `price_volatility_{m5,h1,h6,h24}_pct` and
  `max_drawdown_{m5,h1,h6,h24}_pct`.

`mcap` is a legacy alias of `market_cap_usd`, not an independent measurement.
The DexScreener-derived `token_age_minutes` snapshot metric remains unavailable;
the automatic-callout age gate uses the separate verified mint-creation
observation and never substitutes `pool_age_minutes`.
Metrics derived from history use only observations at or before the snapshot
cutoff and require the configured sampling coverage. Missing or invalid
values remain unavailable; they are not converted to zero. New token-creation
observations are not collected, so token age may be unavailable.

### Market-field coverage and history

DexScreener's selected pair is retained in `snapshots.raw_json`; normalized
fields and `market_coverage_json` describe what was actually present in that
response. A `partial` snapshot is not, by itself, evidence of an API outage.
For example, missing `liquidity.usd` or `priceChange.m5` must remain unknown
when absent from the raw pair. Do not backfill these fields with zero or a
stale value. Any future cross-provider fallback must retain its own source and
observation timestamp rather than silently presenting provider data as a
DexScreener field.

Provider-reported `price_change_m5_pct` is distinct from derived
`price_return_m5_pct`. The timing gate prefers the derived return when local
same-pair observations meet sampling coverage. If they do not, the gate can
use DexScreener's `priceChange.m5` from the complete, exact-mint selected-pair
snapshot as a labeled `dexscreener_pair` fallback. The DexScreener value
remains provider reported and is not relabeled as a locally derived return.
If both sources are absent, the timing gate may use the price change between
two complete, verified observations of the same DexScreener pair when their
source timestamps are 60–300 seconds apart. This fallback is labeled
`same_pair_observations` and records its actual elapsed window; it is not
presented as an exact five-minute return. Other pairs, incomplete snapshots,
and older observations are not used.
Price history is not a compulsory callout gate: when a usable short- or
long-window signal is missing, the timing assessment passes with
`momentum_status: unknown` and records unavailable sources. The measured
sharp-decline/weak-rebound protection remains active when its required
signals are present; missing history is not interpreted as positive momentum.

Pair identity, quote/base side, market coverage, and lifecycle evidence are
structured context, not score contributions. A verified pair does not add
bullish support. The directional callout assessment is qualitative, uses
covered and fresh evidence only, and is not a calibrated probability or price
prediction. Security/rug-risk values are shown separately from market
direction.

## Security and social evidence

RugCheck reports are retained with their parse, semantic, freshness, and
source-timestamp status. The raw report is evidence, not independent chain
verification. Only the explicit mint/freeze authority gate determines
eligibility; Token-2022 extension authorities and other provider fields do
not imply a general safety verdict.

Solana Tracker token-info profile links are provider-sourced metadata. They may
include direct post URLs as well as profile or community URLs; a link is not
proof of active discussion, independent authors, account ownership, or project
affiliation. No link opening, social search, or social-provider collection is
performed. Groq analyzes only previously stored posts. Social evidence is
timestamped at thesis-generation time and is distinct from the market snapshot time. No social provider collection
or browser search runs; Groq analyzes only previously stored posts.

## Outcome tracking

New automatic callouts track sampled market-cap observations for 24 hours. A
win requires an observed peak at least 1.2 times entry market cap. Otherwise,
an outcome is resolved only with adequate coverage across the full window; a
gap over ten minutes or a missing boundary observation makes it unscorable.
These values are not continuous prices, fills, or realized returns.

Historical wallet, Helius, ML, and legacy pool-history records are not
refreshed by the current runtime. They remain historical only and are not
inputs to current eligibility.
