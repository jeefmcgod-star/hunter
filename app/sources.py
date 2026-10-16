import time

import httpx


DEX_PROFILE_URL = "https://api.dexscreener.com/token-profiles/latest/v1"
DEX_BATCH_URL = "https://api.dexscreener.com/tokens/v1/solana/{}"
DEX_REQUEST_INTERVAL_SECONDS = 0.5


class DexScreenerLookupResult(tuple):
    """Three-value compatible result with the decoded body retained separately."""

    def __new__(
        cls, pairs, status, error, *, payload_available=False, decoded_payload=None
    ):
        result = super().__new__(cls, (pairs, status, error))
        result.payload_available = payload_available
        result.decoded_payload = decoded_payload
        return result


def _wait_for_dexscreener_slot(last_call):
    if last_call and last_call[0] is not None:
        remaining = DEX_REQUEST_INTERVAL_SECONDS - (
            time.monotonic() - last_call[0]
        )
        if remaining > 0:
            time.sleep(remaining)


def dexscreener_latest_profiles(client, last_call=None):
    """Fetch the latest token-profile feed for candidate address discovery."""
    _wait_for_dexscreener_slot(last_call)
    try:
        response = client.get(DEX_PROFILE_URL)
        if last_call is not None:
            last_call[0] = time.monotonic()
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
        return None, "request error", str(error)


def dexscreener_lookup(client, mints, last_call=None):
    if not mints or len(mints) > 30:
        return DexScreenerLookupResult(
            None, None, "DexScreener batches must contain 1 to 30 mints."
        )

    _wait_for_dexscreener_slot(last_call)
    url = DEX_BATCH_URL.format(",".join(mints))
    try:
        response = client.get(url)
        if last_call is not None:
            last_call[0] = time.monotonic()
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
        return DexScreenerLookupResult(None, "request error", str(error))
