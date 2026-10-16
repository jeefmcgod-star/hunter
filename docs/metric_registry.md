# Hunter metric and collection registry

This describes the current market-analysis and automatic-callout path.
Historical provider tables may remain in `data/hunter.db`; their presence
does not mean the retired collectors still run. See
[hunter_data_inventory.md](./hunter_data_inventory.md) for the historical
audit record.

## Collection sources and gates

| Source | Current role |
|---|---|
| PumpPortal | Real-time Pump.fun migration events; no documented replay guarantee. Events are persisted before matching, then reconciled against the exact candidate mint, destination pool, and a found snapshot without an event-age cutoff. Connection gaps are recorded. |
| Solana Tracker | `/tokens/latest` page 1 discovery every 30 minutes and bounded token-info fee and provider-reported authority observations for qualifying migrated candidates. Requests share a provider-wide rate limiter and persisted request budget. |
| DexScreener | Batched market snapshots and exact-mint pair context for known candidates. |
| RugCheck | Timestamped security reports. Provider-reported authority fields are not direct on-chain proof. |

A new automatic callout requires a verified PumpPortal migration, exact-mint
pairing, market cap of at least $20,000, at least one social or website link,
a fresh `risk.fees.total >= 5` Solana Tracker observation, and fresh exact-mint
Solana Tracker token-info claims that both mint and freeze authorities are
`null`. Authority claims are provider-reported, not direct on-chain proof;
missing, stale, conflicting, or malformed data remains unknown and fails the
gate. The fee value is a provisional proxy for Global Fees Paid; documented
lifetime completeness and units are unavailable.

## Public analysis metrics

`app.token_analysis.METRIC_GROUPS` is the authoritative field registry used
for token analysis and thesis context. It exposes four groups:

- **Market:** `price_usd`, `mcap`, `market_cap_usd`, `fdv_usd`,
  `volume_{m5,h1,h6,h24}_usd`, provider `price_change_*`, `buys_*`,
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
Metrics derived from history use only observations at or before the snapshot
cutoff and require the configured sampling coverage. Missing or invalid
values remain unavailable; they are not converted to zero. New token-creation
observations are not collected, so token age may be unavailable.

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

A social/website link from DexScreener satisfies only the presence gate. It
does not establish active community attention, independent authors, or
narrative quality. Bluesky and X collection clients have been removed.
Groq analysis is deferred, manual, and separate from automatic callouts.

## Outcome tracking

New automatic callouts track sampled market-cap observations for 24 hours. A
win requires an observed peak at least 1.2 times entry market cap. Otherwise,
an outcome is resolved only with adequate coverage across the full window; a
gap over ten minutes or a missing boundary observation makes it unscorable.
These values are not continuous prices, fills, or realized returns.

Historical wallet, Helius, ML, and legacy pool-history records are not
refreshed by the current runtime. They remain historical only and are not
inputs to current eligibility.
