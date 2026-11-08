"""Exact token-side context for a selected Solana market pair."""


def _text(value):
    if not isinstance(value, str) or not value or value != value.strip():
        return None
    if any(character.isspace() for character in value):
        return None
    return value


def build_pairing_context(mint, pair):
    """Return pairing fields only when the exact mint occurs on one pair side."""
    if not isinstance(pair, dict) or pair.get("chainId") != "solana":
        return None
    pair_address = _text(pair.get("pairAddress"))
    base = pair.get("baseToken")
    quote = pair.get("quoteToken")
    if pair_address is None or not isinstance(base, dict) or not isinstance(quote, dict):
        return None

    base_mint = _text(base.get("address"))
    quote_mint = _text(quote.get("address"))
    if base_mint is None or quote_mint is None:
        return None
    matches_base = base_mint == mint
    matches_quote = quote_mint == mint
    if matches_base == matches_quote:
        return None

    base_symbol = _text(base.get("symbol"))
    quote_symbol = _text(quote.get("symbol"))
    target_side = "base" if matches_base else "quote"
    token_scope = (
        "token_specific" if target_side == "base"
        else "unavailable_for_quote_side"
    )
    return {
        "pairing_status": "verified_exact_mint",
        "pairing_source": pair.get("_provider", "dexscreener"),
        "target_token_mint": mint,
        "pair_address": pair_address,
        "dex_id": _text(pair.get("dexId")),
        "base_token_mint": base_mint,
        "base_token_symbol": base_symbol,
        "quote_token_mint": quote_mint,
        "quote_token_symbol": quote_symbol,
        "quote_asset": quote_symbol,
        "target_token_side": target_side,
        "metric_scope": {
            "price_usd": token_scope,
            "market_cap_usd": token_scope,
            "fdv_usd": token_scope,
            "price_change": token_scope,
            "price_return": token_scope,
            "price_volatility": token_scope,
            "max_drawdown": token_scope,
            "abnormal_price_jump": token_scope,
            "prolonged_flat_minutes": token_scope,
            "token_age_minutes": "token_specific",
            "pool_age_minutes": "pair_level",
            "liquidity_usd": "pair_level",
            "liquidity_change": "pair_level",
            "liquidity_to_market_cap": (
                "pair_liquidity_to_token_market_cap"
                if target_side == "base" else "unavailable_for_quote_side"
            ),
            "volume": "pair_level",
            "volume_acceleration": "pair_level",
            "volume_to_market_cap": (
                "pair_volume_to_token_market_cap"
                if target_side == "base" else "unavailable_for_quote_side"
            ),
            "transactions": "pair_level",
            "price_volume_divergence": (
                "target_price_plus_pair_volume"
                if target_side == "base" else "unavailable_for_quote_side"
            ),
        },
    }
