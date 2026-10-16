import json
import logging
import math
import sqlite3
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone

from app.db import DB_PATH, connect, run_write_transaction
from app.providers.solana_tracker import (
    SolanaTrackerClient,
    SolanaTrackerError,
)
from app.token_creation import is_solana_public_key


POOL_LIMIT = 55
TOKEN_INFO_INTERVAL_SECONDS = 24 * 60 * 60
TOKEN_INFO_RETRY_SECONDS = 60 * 60
REQUEST_WORKERS = 5
DISCOVERY_INTERVAL_SECONDS = 30 * 60
LOGGER = logging.getLogger(__name__)


def _utc_datetime(value):
    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def _json(value):
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def _finite_number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    try:
        normalized = float(value)
        return normalized if math.isfinite(normalized) else None
    except (OverflowError, TypeError, ValueError):
        return None


def _token_authority_evidence(payload, mint):
    evidence = {
        "source": "solana_tracker_token_info",
        "source_kind": "provider_reported",
        "mint": mint,
        "status": "unknown",
        "fields": {
            name: {"status": "unknown", "address": None}
            for name in ("mint_authority", "freeze_authority")
        },
        "pool_ids": [],
        "reason": None,
    }
    token = payload.get("token")
    if not isinstance(token, dict) or token.get("mint") != mint:
        evidence["reason"] = "token_mint_missing_or_mismatched"
        return evidence
    pools = payload.get("pools")
    if not isinstance(pools, list):
        evidence["reason"] = "pools_missing_or_malformed"
        return evidence
    matching_pools = [
        pool for pool in pools
        if isinstance(pool, dict) and pool.get("tokenAddress") == mint
    ]
    if not matching_pools:
        evidence["reason"] = "no_pool_matches_exact_token_mint"
        return evidence

    names = {
        "mintAuthority": "mint_authority",
        "freezeAuthority": "freeze_authority",
    }
    for name, output_name in names.items():
        values = []
        for pool in matching_pools:
            security = pool.get("security")
            if not isinstance(security, dict) or name not in security:
                values.append(None)
                continue
            value = security[name]
            if value is None:
                values.append(("absent", None))
            elif is_solana_public_key(value):
                values.append(("present", value))
            else:
                values.append(None)
        normalized = set(value for value in values if value is not None)
        if len(normalized) == 1 and all(value is not None for value in values):
            status, address = normalized.pop()
            evidence["fields"][output_name] = {
                "status": status,
                "address": address,
            }
        elif len(normalized) > 1:
            evidence["fields"][output_name] = {
                "status": "unknown",
                "address": None,
                "reason": "conflicting_pool_authority_values",
            }
    evidence["pool_ids"] = [
        pool.get("poolId")
        for pool in matching_pools
        if isinstance(pool.get("poolId"), str)
    ]
    if all(
        evidence["fields"][field]["status"] in {"present", "absent"}
        for field in names.values()
    ):
        evidence["status"] = "valid"
    else:
        evidence["reason"] = "authority_field_missing_or_malformed"
    return evidence


class SolanaTrackerCollectionWorker:
    """Collect latest-token discovery and bounded token-fee observations."""

    def __init__(
        self,
        api_client=None,
        *,
        db_path=DB_PATH,
        stop_event=None,
        pool_limit=POOL_LIMIT,
        request_workers=REQUEST_WORKERS,
        discovery_interval_seconds=DISCOVERY_INTERVAL_SECONDS,
    ):
        for name, value in (
            ("pool_limit", pool_limit),
            ("request_workers", request_workers),
            ("discovery_interval_seconds", discovery_interval_seconds),
        ):
            if isinstance(value, bool) or not isinstance(value, int) or value < 1:
                raise ValueError(f"{name} must be a positive integer.")
        if pool_limit > POOL_LIMIT:
            raise ValueError(f"pool_limit cannot exceed {POOL_LIMIT}.")
        self.api_client = api_client or SolanaTrackerClient()
        self._owns_api_client = api_client is None
        self.db_path = db_path
        self.stop_event = stop_event or threading.Event()
        self.pool_limit = pool_limit
        self.request_workers = request_workers
        self.discovery_interval_seconds = discovery_interval_seconds
        self._thread = None

    def discover_if_due(self, *, now=None):
        now = now or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        now = now.astimezone(timezone.utc)
        observed_at = now.isoformat()

        connection = connect(self.db_path)
        try:
            def reserve_discovery():
                state = connection.execute(
                    """SELECT last_attempt_at,next_attempt_at
                    FROM solana_tracker_discovery_state WHERE id=1"""
                ).fetchone()
                if state is not None and state[1] is not None:
                    if now < _utc_datetime(state[1]):
                        return False
                elif state is not None and state[0] is not None:
                    if (now - _utc_datetime(state[0])).total_seconds() < self.discovery_interval_seconds:
                        return False
                connection.execute(
                    """INSERT INTO solana_tracker_discovery_state
                    (id,last_attempt_at,next_attempt_at) VALUES (1,?,?)
                    ON CONFLICT(id) DO UPDATE SET
                        last_attempt_at=excluded.last_attempt_at,
                        next_attempt_at=excluded.next_attempt_at""",
                    (
                        observed_at,
                        (now + timedelta(seconds=self.discovery_interval_seconds)).isoformat(),
                    ),
                )
                return True

            due, _ = run_write_transaction(
                connection, "reserve_discovery", reserve_discovery,
                component="solana_tracker_collection",
            )
            if not due:
                return {
                    "status": "not_due", "requests": 0,
                    "records_returned": 0, "candidates_added": 0,
                    "candidates_seen": 0, "malformed_records": 0,
                }
        finally:
            connection.close()

        payload = None
        error = None
        status = "failed"
        try:
            payload = self.api_client.get_latest_tokens(page=1)
            status = (
                "completed"
                if isinstance(payload, list)
                else "invalid_response"
            )
        except SolanaTrackerError as caught:
            error = caught
        if (
            error is not None
            and error.http_status == 429
            and error.retry_after_seconds is not None
        ):
            next_attempt = now + timedelta(
                seconds=max(1.0, error.retry_after_seconds)
            )
            connection = connect(self.db_path)
            try:
                run_write_transaction(
                    connection, "defer_discovery_after_429",
                    lambda: connection.execute(
                        """UPDATE solana_tracker_discovery_state
                        SET next_attempt_at=? WHERE id=1""",
                        (next_attempt.isoformat(),),
                    ),
                    component="solana_tracker_collection",
                )
            finally:
                connection.close()
        request_count = int(
            not (
                error is not None
                and "budget" in str(error).lower()
            )
        )

        added = 0
        seen = 0
        malformed = 0
        valid_count = 0
        if isinstance(payload, list):
            connection = connect(self.db_path)
            try:
                def persist_discovery_results():
                    nonlocal added, seen, malformed, valid_count, status
                    added = seen = malformed = valid_count = 0
                    processed_mints = set()
                    for item in payload:
                        token = item.get("token") if isinstance(item, dict) else None
                        mint = token.get("mint") if isinstance(token, dict) else None
                        pools = item.get("pools") if isinstance(item, dict) else None
                        if not is_solana_public_key(mint):
                            malformed += 1
                            continue
                        if mint in processed_mints:
                            continue
                        processed_mints.add(mint)
                        valid_count += 1
                        if connection.execute(
                            """SELECT 1 FROM candidate_tracking_exclusions
                            WHERE mint=?""",
                            (mint,),
                        ).fetchone() is not None:
                            seen += 1
                            continue
                        existed = connection.execute(
                            "SELECT 1 FROM candidates WHERE mint=?",
                            (mint,),
                        ).fetchone() is not None
                        symbol = token.get("symbol")
                        first_mcap = None
                        pool_entries = pools if isinstance(pools, list) else []
                        valid_pools = []
                        for pool in pool_entries:
                            if not isinstance(pool, dict):
                                malformed += 1
                                continue
                            address = pool.get("poolId")
                            if not isinstance(address, str) or not address:
                                malformed += 1
                                continue
                            valid_pools.append(pool)
                            market_cap = pool.get("marketCap")
                            if isinstance(market_cap, dict):
                                cap = _finite_number(market_cap.get("usd"))
                                if cap is not None:
                                    first_mcap = max(first_mcap or cap, cap)
                            connection.execute(
                                """INSERT INTO pools
                                (pool_address,mint,first_seen_at) VALUES (?,?,?)
                                ON CONFLICT(pool_address) DO UPDATE SET
                                    mint=excluded.mint""",
                                (address, mint, observed_at),
                            )
                        cursor = connection.execute(
                            """INSERT INTO candidates
                            (mint,first_seen_at,symbol,first_dex_id,first_mcap,
                             last_pool_seen_at)
                            VALUES (?,?,?,?,?,?)
                            ON CONFLICT(mint) DO UPDATE SET
                                symbol=COALESCE(candidates.symbol,excluded.symbol),
                                first_mcap=COALESCE(
                                    candidates.first_mcap,excluded.first_mcap
                                ),
                                last_pool_seen_at=COALESCE(
                                    excluded.last_pool_seen_at,
                                    candidates.last_pool_seen_at
                                )""",
                            (
                                mint,
                                observed_at,
                                symbol if isinstance(symbol, str) else None,
                                None,
                                first_mcap,
                                observed_at if valid_pools else None,
                            ),
                        )
                        added += int(not existed and cursor.rowcount > 0)
                        seen += int(existed)
                    if malformed and status == "completed":
                        status = "partial"
                    connection.execute(
                        """INSERT INTO solana_tracker_discovery_observations
                        (observed_at,status,records_returned,candidates_added,
                         candidates_seen,malformed_records,response_json,error)
                        VALUES (?,?,?,?,?,?,?,?)""",
                        (
                            observed_at, status, valid_count, added, seen,
                            malformed, _json(payload), None,
                        ),
                    )

                run_write_transaction(
                    connection, "persist_discovery_results",
                    persist_discovery_results,
                    component="solana_tracker_collection",
                )
            finally:
                connection.close()
        else:
            connection = connect(self.db_path)
            try:
                run_write_transaction(
                    connection, "persist_invalid_discovery_response",
                    lambda: connection.execute(
                        """INSERT INTO solana_tracker_discovery_observations
                        (observed_at,status,records_returned,candidates_added,
                         candidates_seen,malformed_records,response_json,error)
                        VALUES (?,?,?,?,?,?,?,?)""",
                        (
                            observed_at, status, 0, 0, 0, 0, None,
                            str(error) if error is not None else
                            "Unexpected Solana Tracker latest-token response shape.",
                        ),
                    ),
                    component="solana_tracker_collection",
                )
            finally:
                connection.close()
        return {
            "status": status,
            "requests": request_count,
            "records_returned": valid_count,
            "candidates_added": added,
            "candidates_seen": seen,
            "malformed_records": malformed,
            "error": str(error) if error is not None else None,
        }


    def _eligible_tokens(self, connection, now):
        cutoff = (now - timedelta(hours=6)).isoformat()
        return connection.execute(
            """WITH latest AS (
                SELECT s.id,s.mint,s.ts,
                       ROW_NUMBER() OVER (
                           PARTITION BY s.mint ORDER BY s.ts DESC,s.id DESC
                       ) AS rank
                FROM snapshots s
                WHERE s.found=1 AND s.ts>=?
                  AND NOT EXISTS (
                      SELECT 1 FROM candidate_tracking_exclusions x
                      WHERE x.mint=s.mint
                  )
            )
            SELECT latest.id AS snapshot_id,latest.mint,latest.ts
            FROM latest
            JOIN snapshots s ON s.id=latest.id
            JOIN token_lifecycle_observations tlo
              ON tlo.snapshot_id=latest.id
            WHERE latest.rank=1
              AND s.market_cap_usd>=20000
              AND s.has_social=1
              AND s.pairing_status='verified_exact_mint'
              AND s.target_token_mint=latest.mint
              AND tlo.mint=latest.mint
              AND tlo.source='pumpportal'
              AND tlo.launchpad='pump.fun'
              AND tlo.status='MIGRATED_CONFIRMED'
              AND tlo.migration_signature IS NOT NULL
              AND tlo.destination_pool IS NOT NULL
              AND datetime(tlo.observed_at)<=datetime(latest.ts)
              AND json_valid(tlo.evidence_json)
              AND json_type(
                    tlo.evidence_json,'$.pumpportal_migration_event'
                  )='true'
              AND json_extract(tlo.evidence_json,'$.event.txType')='migrate'
              AND json_extract(tlo.evidence_json,'$.event.mint')=latest.mint
              AND json_extract(
                    tlo.evidence_json,'$.event.signature'
                  )=tlo.migration_signature
              AND json_extract(
                    tlo.evidence_json,'$.event.pool'
                  )=tlo.destination_pool
              AND json_extract(
                    tlo.evidence_json,'$.received_at'
                  )=tlo.observed_at
            ORDER BY latest.ts DESC,latest.id DESC
            LIMIT ?""",
            (cutoff, self.pool_limit),
        ).fetchall()

    def _request_token_info(self, tokens, now):
        connection = connect(self.db_path)
        try:
            due = []
            now_text = now.isoformat()

            def reserve_token_info_requests():
                due.clear()
                for token in tokens:
                    mint = token["mint"]
                    schedule = connection.execute(
                        """SELECT next_attempt_at
                        FROM solana_tracker_token_info_schedule WHERE mint=?""",
                        (mint,),
                    ).fetchone()
                    if schedule is not None and _utc_datetime(schedule[0]) > now:
                        continue
                    due.append(token)
                    connection.execute(
                        """INSERT INTO solana_tracker_token_info_schedule
                        (mint,last_attempt_at,next_attempt_at,updated_at)
                        VALUES (?,?,?,?)
                        ON CONFLICT(mint) DO UPDATE SET
                            last_attempt_at=excluded.last_attempt_at,
                            next_attempt_at=excluded.next_attempt_at,
                            updated_at=excluded.updated_at""",
                        (mint, now_text, now_text, now_text),
                    )

            run_write_transaction(
                connection, "reserve_token_info_requests",
                reserve_token_info_requests,
                component="solana_tracker_collection",
            )
        finally:
            connection.close()

        def fetch(token):
            try:
                payload = self.api_client.get_token_info(token["mint"])
                return token, payload, None
            except SolanaTrackerError as error:
                return token, None, error

        with ThreadPoolExecutor(
            max_workers=min(self.request_workers, max(1, len(due)))
        ) as executor:
            futures = [executor.submit(fetch, token) for token in due]
            results = [future.result() for future in as_completed(futures)]

        observed_at = now.isoformat()
        connection = connect(self.db_path)
        failures = 0
        try:
            def persist_token_info_results():
                nonlocal failures
                failures = 0
                for token, payload, error in results:
                    fees = None
                    total = None
                    status = "failed" if error else "invalid_response"
                    error_text = str(error) if error else None
                    authority_evidence = {
                        "source": "solana_tracker_token_info",
                        "source_kind": "provider_reported",
                        "mint": token["mint"],
                        "status": "unknown",
                        "fields": {
                            name: {"status": "unknown", "address": None}
                            for name in ("mint_authority", "freeze_authority")
                        },
                        "pool_ids": [],
                        "reason": (
                            "token_info_request_failed" if error
                            else "token_info_response_invalid"
                        ),
                    }
                    bundler_status = "unknown"
                    bundler_count = None
                    bundler_total_balance = None
                    bundler_total_percentage = None
                    bundlers = None
                    if isinstance(payload, dict):
                        authority_evidence = _token_authority_evidence(
                            payload, token["mint"]
                        )
                        token_identity = payload.get("token")
                        if (
                            not isinstance(token_identity, dict)
                            or token_identity.get("mint") != token["mint"]
                        ):
                            error_text = (
                                "Solana Tracker token-info token mint was "
                                "missing or did not match the requested mint."
                            )
                        else:
                            risk = payload.get("risk")
                            fees = risk.get("fees") if isinstance(risk, dict) else None
                            raw_bundlers = risk.get("bundlers") if isinstance(risk, dict) else None
                            if isinstance(raw_bundlers, dict):
                                bundlers = raw_bundlers
                                count = raw_bundlers.get("count")
                                balance = _finite_number(raw_bundlers.get("totalBalance"))
                                percentage = _finite_number(raw_bundlers.get("totalPercentage"))
                                if (isinstance(count, int) and not isinstance(count, bool)
                                        and 0 <= count <= 9_223_372_036_854_775_807
                                        and count >= 0 and balance is not None and balance >= 0
                                        and percentage is not None and 0 <= percentage <= 100):
                                    bundler_status = "observed"
                                    bundler_count = count
                                    bundler_total_balance = balance
                                    bundler_total_percentage = percentage
                                else:
                                    bundler_status = "invalid"
                            elif isinstance(risk, dict):
                                bundler_status = "missing"
                        if (
                            isinstance(token_identity, dict)
                            and token_identity.get("mint") == token["mint"]
                            and isinstance(fees, dict)
                        ):
                            total = _finite_number(fees.get("total"))
                            if total is not None and total >= 0:
                                status = "success"
                            else:
                                error_text = (
                                    "Solana Tracker token-info risk.fees.total "
                                    "was missing, malformed, or negative."
                                )
                        elif isinstance(token_identity, dict) and token_identity.get("mint") == token["mint"]:
                            error_text = (
                                "Solana Tracker token-info risk.fees.total "
                                "was missing, malformed, or negative."
                            )
                    failures += status != "success"
                    connection.execute(
                        """INSERT INTO solana_tracker_token_info_observations
                        (mint,snapshot_id,observed_at,status,risk_fee_total,
                         risk_fees_json,authority_status,
                         authority_evidence_json,bundler_status,bundler_count,
                         bundler_total_balance,bundler_total_percentage,
                         risk_bundlers_json,error)
                        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (
                            token["mint"],
                            token["snapshot_id"],
                            observed_at,
                            status,
                            total,
                            _json(fees) if isinstance(fees, dict) else None,
                            authority_evidence["status"],
                            _json(authority_evidence),
                            bundler_status,
                            bundler_count,
                            bundler_total_balance,
                            bundler_total_percentage,
                            _json(bundlers) if isinstance(bundlers, dict) else None,
                            error_text,
                        ),
                    )
                    next_attempt = (
                        now + timedelta(seconds=TOKEN_INFO_INTERVAL_SECONDS)
                        if status == "success"
                        else now + timedelta(
                            seconds=max(1.0, error.retry_after_seconds)
                        )
                        if (
                            error is not None
                            and error.http_status == 429
                            and error.retry_after_seconds is not None
                        )
                        else now + timedelta(seconds=TOKEN_INFO_RETRY_SECONDS)
                    )
                    connection.execute(
                        """UPDATE solana_tracker_token_info_schedule
                        SET next_attempt_at=?,updated_at=? WHERE mint=?""",
                        (next_attempt.isoformat(), observed_at, token["mint"]),
                    )

            run_write_transaction(
                connection, "persist_token_info_results",
                persist_token_info_results,
                component="solana_tracker_collection",
            )
        finally:
            connection.close()
        return failures, len(results)

    def collect_once(self, *, now=None):
        now = now or datetime.now(timezone.utc)
        if now.tzinfo is None:
            now = now.replace(tzinfo=timezone.utc)
        now = now.astimezone(timezone.utc)
        discovery = self.discover_if_due(now=now)
        connection = connect(self.db_path)
        try:
            connection.row_factory = sqlite3.Row
            tokens = self._eligible_tokens(connection, now)
        finally:
            connection.close()
        counts = {
            "eligible_tokens": len(tokens),
            "discovery_requests": discovery["requests"],
            "discovery_status": discovery["status"],
            "discovery_records": discovery["records_returned"],
            "discovery_candidates_added": discovery["candidates_added"],
            "token_info_requests": 0,
            "token_info_failures": 0,
        }
        if not tokens:
            LOGGER.info(
                "Solana Tracker token-info pass has no eligible tokens; "
                "discovery_status=%s records=%s",
                discovery["status"], discovery["records_returned"],
            )
        failures, requested = self._request_token_info(tokens, now)
        counts["token_info_requests"] = requested
        counts["token_info_failures"] = failures
        return counts

    def _run(self):
        while not self.stop_event.is_set():
            try:
                result = self.collect_once()
                print(
                    "Solana Tracker collection "
                    f"eligible_tokens={result['eligible_tokens']} "
                    f"discovery={result['discovery_status']}:"
                    f"{result['discovery_records']} "
                    f"new_candidates={result['discovery_candidates_added']} "
                    f"token_info_requests={result['token_info_requests']} "
                    f"token_info_failures={result['token_info_failures']}",
                    flush=True,
                )
            except Exception:
                import traceback

                print(
                    "Solana Tracker collection pass failed:\n"
                    f"{traceback.format_exc()}",
                    flush=True,
                )
            self.stop_event.wait(60)

    def start(self):
        if self._thread is not None:
            raise RuntimeError("Solana Tracker collection worker is already started.")
        self._thread = threading.Thread(
            target=self._run,
            name="solana-tracker-collector",
            daemon=True,
        )
        self._thread.start()

    def close(self):
        if self._thread is not None:
            self.stop_event.set()
            self._thread.join(timeout=60)
            if self._thread.is_alive():
                return False
        if self._owns_api_client:
            self.api_client.close()
        return True
