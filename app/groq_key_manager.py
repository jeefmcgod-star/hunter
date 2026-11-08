"""Shared, secret-safe Groq key and quota bookkeeping."""

import hashlib
import os
import re
import uuid
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime


# Keyless Groq calls cannot be attributed to a configured API key. Keep their
# quota observations separate; configured key rotation still advances through
# every distinct key slot.
SHARED_QUOTA_SCOPE = "groq_unattributed_quota"
LEGACY_SHARED_QUOTA_SCOPE = "groq_organization_unknown"
GLOBAL_ROTATION_PURPOSE = "configured_api_key_pool"


def ensure_quota_schema(connection):
    """Apply additive per-key quota columns for existing runtime databases."""
    budget_columns = {
        row[1] for row in connection.execute(
            "PRAGMA table_info(groq_model_request_budget)"
        )
    }
    if "key_id" not in budget_columns:
        connection.execute(
            "ALTER TABLE groq_model_request_budget ADD COLUMN key_id TEXT"
        )
    if "organization_id" not in budget_columns:
        connection.execute(
            "ALTER TABLE groq_model_request_budget ADD COLUMN organization_id TEXT"
        )
    health_columns = {
        row[1] for row in connection.execute(
            "PRAGMA table_info(groq_key_health)"
        )
    }
    if "organization_id" not in health_columns:
        connection.execute(
            "ALTER TABLE groq_key_health ADD COLUMN organization_id TEXT"
        )
    connection.execute(
        "CREATE INDEX IF NOT EXISTS idx_groq_model_request_budget_key_window "
        "ON groq_model_request_budget(key_id,model,created_at)"
    )


def _now():
    return datetime.now(timezone.utc)


def _iso(value):
    return value.astimezone(timezone.utc).isoformat()


def key_id(api_key):
    """Stable non-reversible identifier; never persist the API key itself."""
    return hashlib.sha256(api_key.encode("utf-8")).hexdigest()[:20]


def groq_enabled():
    return os.getenv("GROQ_ENABLED", "true").strip().lower() not in {
        "0", "false", "no", "off",
    }


def configured_keys():
    keys = []
    if not groq_enabled():
        return ()
    for index in range(1, 10):
        name = "GROQ_API_KEY" if index == 1 else f"GROQ_API_KEY_{index}"
        value = os.getenv(name, "").strip()
        if value and value not in keys:
            keys.append(value)
    return tuple(keys)


def _model_budget_limits():
    names = (
        ("GROQ_RPM_LIMIT", 29),
        ("GROQ_TPM_LIMIT", 7900),
        ("GROQ_RPD_LIMIT", 1000),
        ("GROQ_TPD_LIMIT", 199999),
    )
    try:
        configured = {
            name: max(1, int(os.getenv(name, str(default))))
            for name, default in names
        }
        headroom = float(os.getenv("GROQ_QUOTA_HEADROOM", "1.0"))
    except (TypeError, ValueError) as error:
        raise ValueError("Groq request-budget limits must be numeric.") from error
    if not 0 < headroom <= 1:
        raise ValueError("GROQ_QUOTA_HEADROOM must be greater than 0 and at most 1.")
    return {
        name: max(1, int(value * headroom))
        for name, value in configured.items()
    }


def _future(value):
    if not value:
        return False
    try:
        return datetime.fromisoformat(value).astimezone(timezone.utc) > _now()
    except (TypeError, ValueError):
        return False


def _quota_counter_is_current(updated_at, reset_seconds):
    if reset_seconds is None:
        return True
    try:
        observed = datetime.fromisoformat(updated_at).astimezone(timezone.utc)
    except (TypeError, ValueError):
        return True
    return _now() < observed + timedelta(seconds=max(0.0, float(reset_seconds)))


def _shared_cooldown(connection):
    row = connection.execute(
        "SELECT cooldown_until FROM groq_shared_quota_state WHERE quota_scope=?",
        (SHARED_QUOTA_SCOPE,),
    ).fetchone()
    return row[0] if row and _future(row[0]) else None


def _key_organization_id(connection, identifier):
    row = connection.execute(
        "SELECT organization_id FROM groq_key_health WHERE key_id=?",
        (identifier,),
    ).fetchone()
    return row[0] if row and row[0] else None


def _organization_quota_scope(organization_id, model):
    return f"organization:{str(organization_id)[:100]}:{str(model)[:200]}"


def _organization_cooldown(connection, api_key, model):
    if not api_key or not model:
        return None
    organization_id = _key_organization_id(connection, key_id(api_key))
    if not organization_id:
        return None
    row = connection.execute(
        "SELECT cooldown_until FROM groq_shared_quota_state WHERE quota_scope=?",
        (_organization_quota_scope(organization_id, model),),
    ).fetchone()
    return row[0] if row and _future(row[0]) else None


def _key_cooldowns(connection):
    health = connection.execute(
        "SELECT key_id,cooldown_until FROM groq_key_health"
    ).fetchall()
    quota = connection.execute(
        "SELECT key_id,cooldown_until FROM groq_key_quota_state"
    ).fetchall()
    health_by_id = {row[0]: row[1] for row in health}
    quota_by_id = {row[0]: row[1] for row in quota}
    return health_by_id, quota_by_id


def _window_release_at(events, window_seconds, request_limit, token_limit,
                       estimated_tokens, now):
    cutoff = now - timedelta(seconds=window_seconds)
    active = [
        (created_at, tokens)
        for created_at, tokens in events
        if cutoff < created_at <= now
    ]
    release_times = []
    if request_limit is not None and len(active) + 1 > request_limit:
        releases_needed = len(active) + 1 - request_limit
        release_times.append(
            active[releases_needed - 1][0]
            + timedelta(seconds=window_seconds)
        )
    if token_limit is not None:
        remaining = sum(tokens for _, tokens in active)
        if remaining + estimated_tokens > token_limit:
            release_at = None
            for created_at, tokens in active:
                remaining -= tokens
                release_at = created_at + timedelta(seconds=window_seconds)
                if remaining + estimated_tokens <= token_limit:
                    break
            if release_at is not None:
                release_times.append(release_at)
    return max(release_times) if release_times else None


def _model_budget_retry_at(
    connection, model, estimated_tokens, api_key=None, organization_id=None
):
    ensure_quota_schema(connection)
    # The model-wide row is only for requests with no attributable key. A
    # configured key represents an account and must use its account/org quota.
    if not api_key:
        shared_cooldown = connection.execute(
            "SELECT cooldown_until FROM groq_model_rate_limit_state WHERE model=?",
            (str(model)[:200],),
        ).fetchone()
        if shared_cooldown and _future(shared_cooldown[0]):
            return shared_cooldown[0]
    limits = _model_budget_limits()
    minute_token_limit = limits["GROQ_TPM_LIMIT"]
    daily_token_limit = limits["GROQ_TPD_LIMIT"]
    estimate = max(1, int(estimated_tokens))
    if estimate > minute_token_limit or estimate > daily_token_limit:
        raise ValueError(
            "A Groq request's reserved token estimate exceeds the configured "
            "safe per-minute or per-day token budget."
        )
    now = _now()
    cutoff = _iso(now - timedelta(days=1))
    scope = organization_id
    if scope is None and api_key:
        scope = _key_organization_id(connection, key_id(api_key))
    if scope:
        rows = connection.execute(
            """SELECT created_at,COALESCE(actual_tokens,reserved_tokens)
               FROM groq_model_request_budget
               WHERE model=? AND organization_id=? AND created_at>? ORDER BY created_at""",
            (str(model)[:200], scope, cutoff),
        ).fetchall()
        known_org_keys = connection.execute(
            "SELECT key_id FROM groq_key_health WHERE organization_id=?",
            (scope,),
        ).fetchall()
        known_org_key_ids = [row[0] for row in known_org_keys]
        if known_org_key_ids:
            placeholders = ",".join("?" for _ in known_org_key_ids)
            rows.extend(connection.execute(
                f"""SELECT b.created_at,COALESCE(b.actual_tokens,b.reserved_tokens)
                    FROM groq_model_request_budget b
                    WHERE b.model=? AND b.organization_id IS NULL
                      AND b.key_id IN ({placeholders}) AND b.created_at>?""",
                (str(model)[:200], *known_org_key_ids, cutoff),
            ).fetchall())
    elif api_key:
        rows = connection.execute(
            """SELECT created_at,COALESCE(actual_tokens,reserved_tokens)
               FROM groq_model_request_budget
               WHERE model=? AND key_id=? AND organization_id IS NULL
                 AND created_at>? ORDER BY created_at""",
            (str(model)[:200], key_id(api_key), cutoff),
        ).fetchall()
    else:
        rows = connection.execute(
            """SELECT created_at,COALESCE(actual_tokens,reserved_tokens)
               FROM groq_model_request_budget
               WHERE model=? AND key_id IS NULL AND created_at>? ORDER BY created_at""",
            (str(model)[:200], cutoff),
        ).fetchall()
    events = []
    for created_at, tokens in rows:
        try:
            parsed = datetime.fromisoformat(created_at).astimezone(timezone.utc)
        except (TypeError, ValueError):
            continue
        events.append((parsed, max(0, int(tokens or 0))))
    releases = [
        _window_release_at(
            events, 60, limits["GROQ_RPM_LIMIT"],
            minute_token_limit, estimate, now,
        ),
        _window_release_at(
            events, 86400, limits["GROQ_RPD_LIMIT"],
            daily_token_limit, estimate, now,
        ),
    ]
    retry_at = max((value for value in releases if value is not None), default=None)
    return _iso(retry_at) if retry_at else None


def model_budget_retry_at(
    connection, model, estimated_tokens, api_key=None, organization_id=None
):
    """Return when this key's local rolling budget can next accept a request."""
    ensure_quota_schema(connection)
    ensure_quota_schema(connection)
    return _model_budget_retry_at(
        connection, model, estimated_tokens, api_key, organization_id
    )


def _key_retry_at(connection, api_key, model, estimated_tokens):
    """Return a key's persisted eligibility deadline, if it is unavailable."""
    identifier = key_id(api_key)
    for table in ("groq_key_health", "groq_key_quota_state"):
        row = connection.execute(
            f"SELECT cooldown_until FROM {table} WHERE key_id=?",
            (identifier,),
        ).fetchone()
        if row and _future(row[0]):
            return row[0]
    if not model:
        return None
    organization_cooldown = _organization_cooldown(
        connection, api_key, model
    )
    if organization_cooldown:
        return organization_cooldown
    retry_at = _model_budget_retry_at(
        connection, model, max(1, int(estimated_tokens or 1)), api_key
    )
    if retry_at:
        return retry_at
    quota = connection.execute(
        """SELECT cooldown_until,remaining_tokens,remaining_requests,
                  token_reset_seconds,request_reset_seconds,updated_at
           FROM groq_model_quota_state WHERE key_id=? AND model=?""",
        (identifier, str(model)[:200]),
    ).fetchone()
    if quota:
        cooldown, remaining_tokens, remaining_requests, token_reset, request_reset, updated_at = quota
        if _future(cooldown):
            return cooldown
        if not _quota_counter_is_current(updated_at, token_reset):
            remaining_tokens = None
        if not _quota_counter_is_current(updated_at, request_reset):
            remaining_requests = None
        reserved_tokens, reserved_requests, reserved_until = connection.execute(
            """SELECT COALESCE(SUM(reserved_tokens),0),COUNT(*),MAX(expires_at)
               FROM groq_quota_reservations
               WHERE key_id=? AND model=? AND expires_at>?""",
            (identifier, str(model)[:200], _iso(_now())),
        ).fetchone()
        estimate = max(1, int(estimated_tokens or 1))
        if remaining_tokens is None and reserved_requests:
            return reserved_until
        if remaining_tokens is not None and remaining_tokens - reserved_tokens < estimate:
            return _iso(_now() + timedelta(seconds=max(1.0, float(token_reset or 15))))
        if remaining_requests is not None and remaining_requests - reserved_requests <= 0:
            return _iso(_now() + timedelta(seconds=max(1.0, float(request_reset or 15))) )
    return None


def select_key(connection, purpose=None, model=None, estimated_tokens=None):
    """Select an eligible configured key in round-robin order."""
    keys = configured_keys()
    if not keys:
        return None
    row = connection.execute(
        "SELECT next_key_index FROM groq_key_rotation_state WHERE purpose=?",
        (GLOBAL_ROTATION_PURPOSE,),
    ).fetchone()
    start = (row[0] if row else 0) % len(keys)
    selected_index = None
    for offset in range(len(keys)):
        candidate_index = (start + offset) % len(keys)
        candidate = keys[candidate_index]
        if model and _key_retry_at(
            connection, candidate, model, estimated_tokens
        ):
            continue
        selected_index = candidate_index
        break
    if selected_index is None:
        return None
    key = keys[selected_index]
    connection.execute(
        """INSERT INTO groq_key_rotation_state
           (purpose,next_key_index,updated_at) VALUES (?,?,?)
           ON CONFLICT(purpose) DO UPDATE SET
           next_key_index=excluded.next_key_index,
           updated_at=excluded.updated_at""",
        (
            GLOBAL_ROTATION_PURPOSE,
            (selected_index + 1) % len(keys),
            _iso(_now()),
        ),
    )
    return key


def reserve_model_capacity(
    connection, api_key, model, estimated_tokens, *, reservation_seconds=180,
    force_attempt=False, organization_id=None,
):
    """Atomically track a request reservation for a key/model.

    By default, known quota and cooldowns can defer a request. ``force_attempt``
    keeps the local reservation record but lets API-key rotation try the
    configured key even when saved quota estimates say it may be limited.
    """
    ensure_quota_schema(connection)
    identifier = key_id(api_key)
    model = str(model)[:200]
    estimate = max(1, int(estimated_tokens))
    now = _now()
    now_iso = _iso(now)
    remaining_tokens = remaining_requests = token_reset = request_reset = None
    if not force_attempt:
        if not api_key:
            shared_cooldown = _shared_cooldown(connection)
            if shared_cooldown:
                return None, shared_cooldown
        organization_cooldown = _organization_cooldown(
            connection, api_key, model
        )
        if organization_cooldown:
            return None, organization_cooldown
        health = connection.execute(
            "SELECT cooldown_until FROM groq_key_health WHERE key_id=?",
            (identifier,),
        ).fetchone()
        account_quota = connection.execute(
            "SELECT cooldown_until FROM groq_key_quota_state WHERE key_id=?",
            (identifier,),
        ).fetchone()
        for state in (health, account_quota):
            if state and _future(state[0]):
                return None, state[0]
    if organization_id is None:
        organization_id = _key_organization_id(connection, identifier)
    model_retry_at = _model_budget_retry_at(
        connection, model, estimate, api_key, organization_id
    )
    if model_retry_at:
        return None, model_retry_at
    connection.execute(
        "DELETE FROM groq_quota_reservations WHERE expires_at<=?", (now_iso,)
    )
    row = connection.execute(
        """SELECT cooldown_until,remaining_tokens,remaining_requests,
                  token_reset_seconds,request_reset_seconds,updated_at
           FROM groq_model_quota_state WHERE key_id=? AND model=?""",
        (identifier, model),
    ).fetchone()
    if row and not force_attempt:
        (cooldown, remaining_tokens, remaining_requests, token_reset,
         request_reset, updated_at) = row
        if _future(cooldown):
            return None, cooldown
        if not _quota_counter_is_current(updated_at, token_reset):
            remaining_tokens = None
        if not _quota_counter_is_current(updated_at, request_reset):
            remaining_requests = None
    elif not force_attempt:
        remaining_tokens = remaining_requests = token_reset = request_reset = None
    reserved_tokens, reserved_requests = connection.execute(
        """SELECT COALESCE(SUM(reserved_tokens),0),COUNT(*)
           FROM groq_quota_reservations
           WHERE key_id=? AND model=? AND expires_at>?""",
        (identifier, model, now_iso),
    ).fetchone()
    if not force_attempt and remaining_tokens is None:
        # Without provider headers, permit only one outstanding request for
        # this key/model until its quota becomes observable.
        if reserved_requests:
            return None, _iso(now + timedelta(seconds=15))
    elif (
        not force_attempt
        and remaining_tokens is not None
        and remaining_tokens - reserved_tokens < estimate
    ):
        delay = max(1.0, float(token_reset or 15))
        return None, _iso(now + timedelta(seconds=min(delay, 86400)))
    if (
        not force_attempt
        and remaining_requests is not None
        and remaining_requests - reserved_requests <= 0
    ):
        delay = max(1.0, float(request_reset or 15))
        return None, _iso(now + timedelta(seconds=min(delay, 86400)))
    reservation_id = uuid.uuid4().hex
    connection.execute(
        """DELETE FROM groq_model_request_budget WHERE created_at<=?""",
        (_iso(now - timedelta(days=1)),),
    )
    connection.execute(
        """INSERT INTO groq_model_request_budget
           (request_id,key_id,organization_id,model,reserved_tokens,
            actual_tokens,request_status,created_at)
           VALUES (?,?,?,?,?,NULL,'reserved',?)""",
        (reservation_id, identifier, organization_id, model, estimate, now_iso),
    )
    connection.execute(
        """INSERT INTO groq_quota_reservations
           (reservation_id,key_id,model,reserved_tokens,expires_at,created_at)
           VALUES (?,?,?,?,?,?)""",
        (
            reservation_id, identifier, model, estimate,
            _iso(now + timedelta(seconds=max(30, reservation_seconds))), now_iso,
        ),
    )
    return reservation_id, None


def record_model_request_result(
    connection, request_id, *, actual_tokens=None, request_status="completed"
):
    """Persist completion or failure while retaining usage in rolling budgets."""
    if not request_id:
        return
    if actual_tokens is not None:
        actual_tokens = max(0, int(actual_tokens))
    connection.execute(
        """UPDATE groq_model_request_budget
           SET actual_tokens=?,reserved_tokens=COALESCE(?,reserved_tokens),
               request_status=?
           WHERE request_id=?""",
        (actual_tokens, actual_tokens, str(request_status)[:30], request_id),
    )


def release_model_capacity(connection, reservation_id):
    if reservation_id:
        connection.execute(
            "DELETE FROM groq_quota_reservations WHERE reservation_id=?",
            (reservation_id,),
        )


def _record_model_quota(connection, api_key, model, *, cooldown=None,
                        remaining_tokens=None, remaining_requests=None,
                        token_reset=None, request_reset=None,
                        limit_tokens=None, limit_requests=None,
                        last_prompt_tokens=None, last_completion_tokens=None):
    if not api_key or not model:
        return
    connection.execute(
        """INSERT INTO groq_model_quota_state
           (key_id,model,cooldown_until,remaining_tokens,remaining_requests,
            token_reset_seconds,request_reset_seconds,updated_at,limit_tokens,
            limit_requests,last_prompt_tokens,last_completion_tokens)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
           ON CONFLICT(key_id,model) DO UPDATE SET
             cooldown_until=COALESCE(excluded.cooldown_until,groq_model_quota_state.cooldown_until),
             remaining_tokens=excluded.remaining_tokens,
             remaining_requests=excluded.remaining_requests,
             token_reset_seconds=excluded.token_reset_seconds,
             request_reset_seconds=excluded.request_reset_seconds,
             updated_at=excluded.updated_at,
             limit_tokens=COALESCE(excluded.limit_tokens,groq_model_quota_state.limit_tokens),
             limit_requests=COALESCE(excluded.limit_requests,groq_model_quota_state.limit_requests),
             last_prompt_tokens=COALESCE(excluded.last_prompt_tokens,groq_model_quota_state.last_prompt_tokens),
             last_completion_tokens=COALESCE(excluded.last_completion_tokens,groq_model_quota_state.last_completion_tokens)""",
        (key_id(api_key), str(model)[:200], cooldown,
         int(remaining_tokens) if remaining_tokens is not None else None,
         int(remaining_requests) if remaining_requests is not None else None,
         token_reset, request_reset, _iso(_now()),
         int(limit_tokens) if limit_tokens is not None else None,
         int(limit_requests) if limit_requests is not None else None,
         int(last_prompt_tokens) if last_prompt_tokens is not None else None,
         int(last_completion_tokens) if last_completion_tokens is not None else None),
    )


def next_eligible_at(connection, model=None, estimated_tokens=None):
    """Return the next stored cooldown expiry when no key is currently usable."""
    keys = configured_keys()
    if not keys:
        return None
    now = _now()
    health_cooldowns, quota_cooldowns = _key_cooldowns(connection)
    expiries = []
    for key in keys:
        identifier = key_id(key)
        values = (
            health_cooldowns.get(identifier),
            quota_cooldowns.get(identifier),
        )
        active = []
        for value in values:
            if _future(value):
                try:
                    active.append(
                        datetime.fromisoformat(value).astimezone(timezone.utc)
                    )
                except (TypeError, ValueError):
                    pass
        if not active:
            expiry = now
        else:
            expiry = max(active)
        if model:
            organization_cooldown = _organization_cooldown(
                connection, key, model
            )
            if organization_cooldown:
                try:
                    expiry = max(
                        expiry,
                        datetime.fromisoformat(
                            organization_cooldown
                        ).astimezone(timezone.utc),
                    )
                except (TypeError, ValueError):
                    pass
            quota = connection.execute(
                """SELECT cooldown_until,remaining_tokens,remaining_requests,
                          token_reset_seconds,request_reset_seconds,updated_at
                   FROM groq_model_quota_state WHERE key_id=? AND model=?""",
                (identifier, str(model)[:200]),
            ).fetchone()
            reserved = connection.execute(
                """SELECT COALESCE(SUM(reserved_tokens),0),COUNT(*),MAX(expires_at)
                   FROM groq_quota_reservations
                   WHERE key_id=? AND model=? AND expires_at>?""",
                (identifier, str(model)[:200], _iso(now)),
            ).fetchone()
            if quota:
                if _future(quota[0]):
                    expiry = max(
                        expiry,
                        datetime.fromisoformat(quota[0]).astimezone(timezone.utc),
                    )
                elif _quota_counter_is_current(quota[5], quota[3]) and (
                    (
                        quota[1] is not None
                        and estimated_tokens is not None
                        and quota[1] < int(estimated_tokens)
                    )
                    or (quota[1] == 0 and quota[3])
                ):
                    expiry = max(
                        expiry, now + timedelta(
                            seconds=float(quota[3] or 15) + 0.1
                        )
                    )
                if (
                    quota[2] is not None and quota[2] <= 0
                    and _quota_counter_is_current(quota[5], quota[4])
                ):
                    expiry = max(
                        expiry, now + timedelta(
                            seconds=float(quota[4] or 15) + 0.1
                        )
                    )
                if (
                    (quota[1] is None and reserved[1] > 0)
                    or (
                        quota[1] is not None
                        and estimated_tokens is not None
                        and quota[1] - reserved[0] < int(estimated_tokens)
                    )
                    or (quota[2] is not None and quota[2] - reserved[1] <= 0)
                ) and reserved[2]:
                    try:
                        reservation_expiry = datetime.fromisoformat(
                            reserved[2]
                        ).astimezone(timezone.utc)
                        expiry = max(expiry, reservation_expiry)
                    except (TypeError, ValueError):
                        pass
            elif reserved[1] > 0 and reserved[2]:
                try:
                    expiry = max(
                        expiry,
                        datetime.fromisoformat(reserved[2]).astimezone(timezone.utc),
                    )
                except (TypeError, ValueError):
                    pass
        expiries.append(expiry)
    return _iso(min(expiries)) if expiries else None


def shared_cooldown_until(connection):
    return _shared_cooldown(connection)


def _header(headers, name):
    if not isinstance(headers, dict):
        return None
    value = next((v for k, v in headers.items() if str(k).lower() == name), None)
    try:
        return float(value)
    except (TypeError, ValueError):
        if name == "retry-after" and isinstance(value, str):
            try:
                retry_at = parsedate_to_datetime(value)
                if retry_at.tzinfo is not None:
                    return max(0.0, (retry_at - _now()).total_seconds())
            except (TypeError, ValueError, OverflowError):
                pass
        text = str(value)
        if not re.fullmatch(
            r"\s*(?:\d+(?:\.\d+)?\s*(?:ms|s|m|h)\s*)+",
            text,
            re.I,
        ):
            return None
        parts = re.findall(
            r"(\d+(?:\.\d+)?)\s*(ms|s|m|h)", text, re.I
        )
        scales = {"ms": 0.001, "s": 1, "m": 60, "h": 3600}
        return sum(float(amount) * scales[unit.lower()] for amount, unit in parts)


def record_failure(connection, api_key, diagnostics, model=None):
    """Persist cooldowns derived only from provider status and safe headers."""
    ensure_quota_schema(connection)
    diagnostics = diagnostics if isinstance(diagnostics, dict) else {}
    status = diagnostics.get("http_status")
    if not isinstance(status, int):
        return
    headers = diagnostics.get("response_headers", {})
    now = _now()
    retry_after = _header(headers, "retry-after")
    token_reset = _header(headers, "x-ratelimit-reset-tokens")
    request_reset = _header(headers, "x-ratelimit-reset-requests")
    if status == 429:
        delays = [x for x in (retry_after, token_reset, request_reset) if x and x > 0]
        delay = max(1, min(
            max(delays or [min(60, 2 ** min(
                int(diagnostics.get("attempt", 1)), 6
            ))]),
            86400,
        ))
        remaining_tokens = _header(headers, "x-ratelimit-remaining-tokens")
        remaining_requests = _header(headers, "x-ratelimit-remaining-requests")
        limit_tokens = _header(headers, "x-ratelimit-limit-tokens")
        limit_requests = _header(headers, "x-ratelimit-limit-requests")
        cooldown_until = _iso(now + timedelta(seconds=delay))
        provider_code = str(diagnostics.get("provider_code") or "").casefold()
        provider_message_raw = str(diagnostics.get("provider_message") or "")
        provider_message = provider_message_raw.casefold()
        organization_match = re.search(
            r"\borganization\s+[`'\"]?([a-z0-9_-]{4,80})",
            provider_message_raw,
            re.I,
        )
        organization_id = (
            organization_match.group(1).casefold()
            if organization_match else None
        )
        explicit_shared_scope = (
            str(diagnostics.get("quota_scope") or "").casefold()
            in {"shared", "organization", "org"}
            or provider_code in {
                "organization_rate_limit_exceeded",
                "org_rate_limit_exceeded",
                "shared_rate_limit_exceeded",
            }
            or "organization-wide quota" in provider_message
            or "shared organization quota" in provider_message
        )
        # A provider 429 is attributable to the account represented by this
        # API key. Share it across keys only when the response identifies an
        # organization and we can associate the key with that organization.
        # Generic "shared" wording without an org ID is not evidence that
        # nine separately configured accounts share a quota.
        if api_key and organization_id:
            identifier = key_id(api_key)
            connection.execute(
                """INSERT INTO groq_key_health
                   (key_id,organization_id,updated_at)
                   VALUES (?,?,?) ON CONFLICT(key_id) DO UPDATE SET
                   organization_id=excluded.organization_id,
                   updated_at=excluded.updated_at""",
                (identifier, organization_id, _iso(now)),
            )
            connection.execute(
                """UPDATE groq_model_request_budget SET organization_id=?
                   WHERE key_id=? AND organization_id IS NULL""",
                (organization_id, identifier),
            )
            quota_scope = _organization_quota_scope(organization_id, model or "")
            _record_unattributed_quota(
                connection, cooldown_until, remaining_tokens,
                remaining_requests, token_reset, request_reset, now,
                quota_scope=quota_scope,
            )
            if model:
                _record_model_quota(
                    connection, api_key, model,
                    cooldown=cooldown_until,
                    remaining_tokens=remaining_tokens,
                    remaining_requests=remaining_requests,
                    token_reset=token_reset,
                    request_reset=request_reset,
                    limit_tokens=limit_tokens,
                    limit_requests=limit_requests,
                )
            return
        if explicit_shared_scope and not api_key:
            _record_unattributed_quota(
                connection, cooldown_until, remaining_tokens,
                remaining_requests, token_reset, request_reset, now,
            )
            return
        if api_key and organization_id:
            identifier = key_id(api_key)
            connection.execute(
                """INSERT INTO groq_key_health
                   (key_id,organization_id,updated_at)
                   VALUES (?,?,?) ON CONFLICT(key_id) DO UPDATE SET
                   organization_id=excluded.organization_id,
                   updated_at=excluded.updated_at""",
                (identifier, organization_id, _iso(now)),
            )
            # Requests already recorded for this key belong to the organization
            # established by the provider error; backfill this key's history.
            connection.execute(
                """UPDATE groq_model_request_budget SET organization_id=?
                   WHERE key_id=? AND organization_id IS NULL""",
                (organization_id, identifier),
            )
            connection.execute(
                """UPDATE groq_model_request_budget SET organization_id=?
                   WHERE key_id IN (
                       SELECT key_id FROM groq_key_health
                       WHERE organization_id=?
                   ) AND organization_id IS NULL""",
                (organization_id, organization_id),
            )
        if model and api_key:
            identifier = key_id(api_key)
            if organization_id:
                connection.execute(
                    """INSERT INTO groq_key_health
                       (key_id,organization_id,updated_at)
                       VALUES (?,?,?) ON CONFLICT(key_id) DO UPDATE SET
                       organization_id=excluded.organization_id,
                       updated_at=excluded.updated_at""",
                    (identifier, organization_id, _iso(now)),
                )
                connection.execute(
                    """UPDATE groq_model_request_budget SET organization_id=?
                       WHERE key_id=? AND organization_id IS NULL""",
                    (organization_id, identifier),
                )
                connection.execute(
                    """UPDATE groq_model_request_budget SET organization_id=?
                       WHERE key_id IN (
                           SELECT key_id FROM groq_key_health
                           WHERE organization_id=?
                       ) AND organization_id IS NULL""",
                    (organization_id, organization_id),
                )
            _record_model_quota(
                connection, api_key, model,
                cooldown=cooldown_until,
                remaining_tokens=remaining_tokens,
                remaining_requests=remaining_requests,
                token_reset=token_reset,
                request_reset=request_reset,
                limit_tokens=limit_tokens,
                limit_requests=limit_requests,
            )
            return
        if api_key:
            connection.execute(
                """INSERT INTO groq_key_quota_state
                   (key_id,cooldown_until,remaining_tokens,remaining_requests,
                    token_reset_seconds,request_reset_seconds,last_status,
                    last_error_type,updated_at)
                   VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT(key_id) DO UPDATE SET
             cooldown_until=COALESCE(excluded.cooldown_until,groq_key_quota_state.cooldown_until),
                   remaining_tokens=excluded.remaining_tokens,
                   remaining_requests=excluded.remaining_requests,
                   token_reset_seconds=excluded.token_reset_seconds,
                   request_reset_seconds=excluded.request_reset_seconds,
                   last_status=excluded.last_status,
                   last_error_type=excluded.last_error_type,
                   updated_at=excluded.updated_at""",
                (key_id(api_key), cooldown_until,
                 int(remaining_tokens) if remaining_tokens is not None else None,
                 int(remaining_requests) if remaining_requests is not None else None,
                 token_reset, request_reset, status,
                 str(diagnostics.get("error_type", "rate_limited"))[:80],
                 _iso(now)),
            )
        else:
            _record_unattributed_quota(
                connection, cooldown_until, remaining_tokens,
                remaining_requests, token_reset, request_reset, now,
            )
        return
    if (
        status == 400
        and api_key
        and str(diagnostics.get("provider_code") or "").casefold()
        == "organization_restricted"
    ):
        try:
            cooldown_seconds = int(
                os.getenv("GROQ_RESTRICTED_KEY_COOLDOWN_SECONDS", "86400")
            )
        except (TypeError, ValueError):
            cooldown_seconds = 86400
        cooldown_seconds = max(60, min(30 * 86400, cooldown_seconds))
        connection.execute(
            """INSERT INTO groq_key_health
               (key_id,cooldown_until,failure_count,last_status,
                last_error_type,updated_at)
               VALUES (?,?,1,400,'organization_restricted',?)
               ON CONFLICT(key_id) DO UPDATE SET
               cooldown_until=excluded.cooldown_until,
               failure_count=groq_key_health.failure_count+1,
               last_status=400,
               last_error_type='organization_restricted',
               updated_at=excluded.updated_at""",
            (
                key_id(api_key),
                _iso(now + timedelta(seconds=cooldown_seconds)),
                _iso(now),
            ),
        )
    elif status == 401 and api_key:
        # Authentication is key-specific; permission/model errors may be shared,
        # so only 401 causes the key to be cooled down.
        connection.execute(
            """INSERT INTO groq_key_health
               (key_id,cooldown_until,failure_count,last_status,last_error_type,updated_at)
               VALUES (?,?,1,?,?,?) ON CONFLICT(key_id) DO UPDATE SET
               cooldown_until=excluded.cooldown_until,
               failure_count=groq_key_health.failure_count+1,
               last_status=excluded.last_status,
               last_error_type=excluded.last_error_type,
               updated_at=excluded.updated_at""",
            (key_id(api_key), _iso(now + timedelta(hours=1)), status,
             str(diagnostics.get("error_type", "authentication_error"))[:80],
             _iso(now)),
        )
    elif isinstance(status, int) and (status == 408 or 500 <= status <= 599) and api_key:
        row = connection.execute(
            "SELECT failure_count FROM groq_key_health WHERE key_id=?",
            (key_id(api_key),),
        ).fetchone()
        delay = min(120, 2 ** min((row[0] if row else 0) + 1, 7))
        connection.execute(
            """INSERT INTO groq_key_health
               (key_id,cooldown_until,failure_count,last_status,last_error_type,updated_at)
               VALUES (?,?,1,?,?,?) ON CONFLICT(key_id) DO UPDATE SET
               cooldown_until=excluded.cooldown_until,
               failure_count=groq_key_health.failure_count+1,
               last_status=excluded.last_status,
               last_error_type=excluded.last_error_type,
               updated_at=excluded.updated_at""",
            (key_id(api_key), _iso(now + timedelta(seconds=delay)), status,
             str(diagnostics.get("error_type", "transient_provider_error"))[:80],
             _iso(now)),
        )


def _record_unattributed_quota(
    connection, cooldown, remaining_tokens, remaining_requests,
    token_reset, request_reset, now, quota_scope=SHARED_QUOTA_SCOPE,
):
    connection.execute(
        """INSERT INTO groq_shared_quota_state
           (quota_scope,cooldown_until,remaining_tokens,remaining_requests,
            token_reset_seconds,request_reset_seconds,updated_at)
           VALUES (?,?,?,?,?,?,?) ON CONFLICT(quota_scope) DO UPDATE SET
           cooldown_until=excluded.cooldown_until,
           remaining_tokens=excluded.remaining_tokens,
           remaining_requests=excluded.remaining_requests,
           token_reset_seconds=excluded.token_reset_seconds,
           request_reset_seconds=excluded.request_reset_seconds,
           updated_at=excluded.updated_at""",
        (quota_scope, cooldown,
         int(remaining_tokens) if remaining_tokens is not None else None,
         int(remaining_requests) if remaining_requests is not None else None,
         token_reset, request_reset, _iso(now)),
    )


def record_quota_observation(
    connection, headers, api_key=None, model=None, usage=None
):
    """Persist success quota headers against the account that made the call."""
    remaining_tokens = _header(headers, "x-ratelimit-remaining-tokens")
    remaining_requests = _header(headers, "x-ratelimit-remaining-requests")
    token_reset = _header(headers, "x-ratelimit-reset-tokens")
    request_reset = _header(headers, "x-ratelimit-reset-requests")
    limit_tokens = _header(headers, "x-ratelimit-limit-tokens")
    limit_requests = _header(headers, "x-ratelimit-limit-requests")
    usage = usage if isinstance(usage, dict) else {}
    if all(value is None for value in (
        remaining_tokens, remaining_requests, token_reset, request_reset,
        limit_tokens, limit_requests,
        usage.get("prompt_tokens"), usage.get("completion_tokens"),
    )):
        return
    now = _now()
    delay = 0
    if remaining_tokens == 0 and token_reset is not None:
        delay = max(delay, token_reset)
    if remaining_requests == 0 and request_reset is not None:
        delay = max(delay, request_reset)
    cooldown = _iso(now + timedelta(seconds=min(delay, 86400))) if delay else None
    if api_key and model:
        identifier = key_id(api_key)
        existing_model = connection.execute(
            "SELECT cooldown_until FROM groq_model_quota_state "
            "WHERE key_id=? AND model=?",
            (identifier, str(model)[:200]),
        ).fetchone()
        model_cooldown = (
            existing_model[0]
            if existing_model and _future(existing_model[0])
            else cooldown
        )
        _record_model_quota(
            connection, api_key, model,
            cooldown=model_cooldown,
            remaining_tokens=remaining_tokens,
            remaining_requests=remaining_requests,
            token_reset=token_reset,
            request_reset=request_reset,
            limit_tokens=limit_tokens,
            limit_requests=limit_requests,
            last_prompt_tokens=usage.get("prompt_tokens"),
            last_completion_tokens=usage.get("completion_tokens"),
        )
        return
    if api_key:
        identifier = key_id(api_key)
        existing = connection.execute(
            "SELECT cooldown_until FROM groq_key_quota_state WHERE key_id=?",
            (identifier,),
        ).fetchone()
        existing_cooldown = existing[0] if existing else None
        if _future(existing_cooldown):
            cooldown = existing_cooldown
        if model:
            existing_model = connection.execute(
                "SELECT cooldown_until FROM groq_model_quota_state "
                "WHERE key_id=? AND model=?",
                (identifier, str(model)[:200]),
            ).fetchone()
            model_cooldown = (
                existing_model[0]
                if existing_model and _future(existing_model[0])
                else cooldown
            )
            _record_model_quota(
                connection, api_key, model,
                cooldown=model_cooldown,
                remaining_tokens=remaining_tokens,
                remaining_requests=remaining_requests,
                token_reset=token_reset,
                request_reset=request_reset,
                limit_tokens=limit_tokens,
                limit_requests=limit_requests,
                last_prompt_tokens=usage.get("prompt_tokens"),
                last_completion_tokens=usage.get("completion_tokens"),
            )
        connection.execute(
            """INSERT INTO groq_key_quota_state
               (key_id,cooldown_until,remaining_tokens,remaining_requests,
                token_reset_seconds,request_reset_seconds,updated_at)
               VALUES (?,?,?,?,?,?,?) ON CONFLICT(key_id) DO UPDATE SET
               cooldown_until=excluded.cooldown_until,
               remaining_tokens=excluded.remaining_tokens,
               remaining_requests=excluded.remaining_requests,
               token_reset_seconds=excluded.token_reset_seconds,
               request_reset_seconds=excluded.request_reset_seconds,
               updated_at=excluded.updated_at""",
            (identifier, cooldown,
             int(remaining_tokens) if remaining_tokens is not None else None,
             int(remaining_requests) if remaining_requests is not None else None,
             token_reset, request_reset, _iso(now)),
        )
        return

    # Unknown account attribution keeps the conservative shared behavior.
    existing = connection.execute(
        "SELECT cooldown_until FROM groq_shared_quota_state WHERE quota_scope=?",
        (SHARED_QUOTA_SCOPE,),
    ).fetchone()
    existing_cooldown = existing[0] if existing else None
    if _future(existing_cooldown):
        cooldown = existing_cooldown
    connection.execute(
        """INSERT INTO groq_shared_quota_state
           (quota_scope,cooldown_until,remaining_tokens,remaining_requests,
            token_reset_seconds,request_reset_seconds,updated_at)
           VALUES (?,?,?,?,?,?,?) ON CONFLICT(quota_scope) DO UPDATE SET
           cooldown_until=excluded.cooldown_until,
           remaining_tokens=excluded.remaining_tokens,
           remaining_requests=excluded.remaining_requests,
           token_reset_seconds=excluded.token_reset_seconds,
           request_reset_seconds=excluded.request_reset_seconds,
           updated_at=excluded.updated_at""",
        (SHARED_QUOTA_SCOPE, cooldown,
         int(remaining_tokens) if remaining_tokens is not None else None,
         int(remaining_requests) if remaining_requests is not None else None,
         token_reset, request_reset, _iso(now)),
    )
