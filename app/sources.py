import time

import httpx
from app.token_creation import is_solana_public_key


DEX_PROFILE_URL = "https://api.dexscreener.com/token-profiles/latest/v1"
DEX_BATCH_URL = "https://api.dexscreener.com/tokens/v1/solana/{}"
DEX_PAIR_URL = "https://api.dexscreener.com/latest/dex/pairs/solana/{}"
DEX_TOKEN_PAIRS_URL = "https://api.dexscreener.com/token-pairs/v1/solana/{}"
DEX_REQUEST_INTERVAL_SECONDS = 0.5
RETRYABLE_DEX_TRANSPORT_ERRORS = (
    httpx.ConnectError,
    httpx.ConnectTimeout,
    httpx.ReadError,
    httpx.ReadTimeout,
    httpx.RemoteProtocolError,
    httpx.WriteError,
    httpx.WriteTimeout,
)


class DexScreenerLookupResult(tuple):
    """Three-value compatible result with the decoded body retained separately."""

    def __new__(
        cls, pairs, status, error, *, payload_available=False, decoded_payload=None,
        lookup_path=None,
    ):
        result = super().__new__(cls, (pairs, status, error))
        result.payload_available = payload_available
        result.decoded_payload = decoded_payload
        result.lookup_path = lookup_path
        return result


def _wait_for_dexscreener_slot(last_call):
    if last_call and last_call[0] is not None:
        remaining = DEX_REQUEST_INTERVAL_SECONDS - (
            time.monotonic() - last_call[0]
        )
        if remaining > 0:
            time.sleep(remaining)


def _record_dexscreener_call(last_call):
    if last_call is None:
        return
    now = time.monotonic()
    if not last_call:
        last_call.append(now)
    else:
        last_call[0] = now


def _dexscreener_get(client, url, *, params=None, last_call=None):
    for attempt in range(2):
        _wait_for_dexscreener_slot(last_call)
        try:
            response = (
                client.get(url, params=params)
                if params is not None else client.get(url)
            )
        except RETRYABLE_DEX_TRANSPORT_ERRORS:
            _record_dexscreener_call(last_call)
            if attempt == 1:
                raise
            continue
        _record_dexscreener_call(last_call)
        return response


def dexscreener_latest_profiles(client, last_call=None):
    """Fetch the latest token-profile feed for candidate address discovery."""
    try:
        response = _dexscreener_get(
            client, DEX_PROFILE_URL, last_call=last_call
        )
        try:
            payload = response.json()
            payload_available = True
        except ValueError:
            payload, payload_available = None, False
        if response.is_error:
            return payload, response.status_code, response.text
        return payload, response.status_code, (
            None if payload_available else "DexScreener returned invalid JSON."
        )
    except httpx.HTTPError as error:
        return None, "request error", f"{type(error).__name__}: {error}"


def dexscreener_lookup(client, mints, last_call=None):
    if not mints or len(mints) > 30:
        return DexScreenerLookupResult(
            None, None, "DexScreener batches must contain 1 to 30 mints."
        )

    url = DEX_BATCH_URL.format(",".join(mints))
    try:
        response = _dexscreener_get(client, url, last_call=last_call)
        if response.status_code == 429:
            try:
                payload = response.json()
                payload_available = True
            except ValueError:
                payload, payload_available = None, False
            return DexScreenerLookupResult(
                None, response.status_code, response.text,
                payload_available=payload_available,
                decoded_payload=payload,
            )
        if response.is_error:
            try:
                payload = response.json()
                payload_available = True
            except ValueError:
                payload, payload_available = None, False
            return DexScreenerLookupResult(
                None, response.status_code, response.text,
                payload_available=payload_available,
                decoded_payload=payload,
            )
        try:
            pairs = response.json()
        except ValueError as error:
            return DexScreenerLookupResult(
                None, response.status_code, str(error)
            )
        if not isinstance(pairs, list):
            return DexScreenerLookupResult(
                None, response.status_code,
                "unexpected DexScreener response shape",
                payload_available=True,
                decoded_payload=pairs,
            )
        return DexScreenerLookupResult(
            pairs, response.status_code, None,
            payload_available=True,
            decoded_payload=pairs,
        )
    except httpx.HTTPError as error:
        return DexScreenerLookupResult(
            None, "request error", f"{type(error).__name__}: {error}"
        )


def _decode_pairs_response(response, lookup_path):
    try:
        payload = response.json()
        payload_available = True
    except ValueError:
        payload, payload_available = None, False
    if response.is_error:
        return DexScreenerLookupResult(
            None, response.status_code, response.text,
            payload_available=payload_available, decoded_payload=payload,
            lookup_path=lookup_path,
        )
    if isinstance(payload, list):
        pairs = payload
    elif isinstance(payload, dict):
        pairs = payload.get("pairs")
        if pairs is None and isinstance(payload.get("pair"), dict):
            pairs = [payload["pair"]]
        if pairs is None and payload.get("pairAddress"):
            pairs = [payload]
    else:
        pairs = None
    if not isinstance(pairs, list):
        return DexScreenerLookupResult(
            None, response.status_code,
            "unexpected DexScreener pair response shape",
            payload_available=payload_available, decoded_payload=payload,
            lookup_path=lookup_path,
        )
    return DexScreenerLookupResult(
        pairs, response.status_code, None,
        payload_available=payload_available, decoded_payload=payload,
        lookup_path=lookup_path,
    )


def _pair_matches_migration_event(pair, mint, pool):
    if not isinstance(pair, dict):
        return False
    if pool and pair.get("pairAddress") != pool:
        return False
    base = pair.get("baseToken")
    quote = pair.get("quoteToken")
    return (
        isinstance(base, dict) and base.get("address") == mint
    ) or (
        isinstance(quote, dict) and quote.get("address") == mint
    )


def dexscreener_migration_lookup(client, mint, pool=None, last_call=None):
    """Prefer the migration's exact pair, then look up pools for the mint."""
    pool_is_pair_address = is_solana_public_key(pool)
    if pool_is_pair_address:
        path = DEX_PAIR_URL.format(pool.strip())
        try:
            response = _dexscreener_get(client, path, last_call=last_call)
            direct = _decode_pairs_response(response, "pair_address")
        except httpx.HTTPError as error:
            direct = DexScreenerLookupResult(
                None, "request error", f"{type(error).__name__}: {error}",
                lookup_path="pair_address",
            )
        if direct[1] == 429:
            return direct
        if (
            direct[2] is None and direct[0]
            and any(_pair_matches_migration_event(pair, mint, pool) for pair in direct[0])
        ):
            return direct

    path = DEX_TOKEN_PAIRS_URL.format(mint)
    try:
        response = _dexscreener_get(client, path, last_call=last_call)
        by_mint = _decode_pairs_response(response, "token_pools_by_mint")
    except httpx.HTTPError as error:
        return DexScreenerLookupResult(
            None, "request error", f"{type(error).__name__}: {error}",
            lookup_path="token_pools_by_mint",
        )
    if by_mint[2] is None and by_mint[0]:
        # Retain only exact-mint Solana pairs. Pair ranking and full pairing
        # validation remain in the collector's existing persistence path.
        pairs = []
        for pair in by_mint[0]:
            if not _pair_matches_migration_event(pair, mint, None):
                continue
            if pool_is_pair_address:
                if pair.get("pairAddress") != pool:
                    continue
            elif str(pair.get("dexId") or "").strip().casefold() != "pumpswap":
                continue
            pairs.append(pair)
        return DexScreenerLookupResult(
            pairs, by_mint[1], None,
            payload_available=by_mint.payload_available,
            decoded_payload=by_mint.decoded_payload,
            lookup_path=by_mint.lookup_path,
        )
    return by_mint
