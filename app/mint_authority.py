"""Point-in-time mint and freeze authority evidence from Solana RPC/providers."""

import base64
import json
import logging
import math
import os
import struct
import threading
import time
from datetime import datetime, timedelta, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path

import httpx
from dotenv import load_dotenv

from app.db import DB_PATH, connect, run_write_transaction
from app.callout_rechecks import enqueue_latest_callout_recheck

from app.token_creation import (
    TOKEN_2022_PROGRAM_ID,
    TOKEN_PROGRAM_ID,
    is_solana_public_key,
)


TOKEN_PROGRAMS = {TOKEN_PROGRAM_ID, TOKEN_2022_PROGRAM_ID}
MINT_BASE_LAYOUT_SIZE = 82
TOKEN_2022_BASE_ACCOUNT_SIZE = 165
TOKEN_2022_ACCOUNT_TYPE_MINT = 1
AUTHORITY_MAX_AGE_SECONDS = 15 * 60
AUTHORITY_REFRESH_FAILURE_SECONDS = 60
AUTHORITY_REFRESH_BATCH_SIZE = 50
AUTHORITY_REFRESH_INTERVAL_SECONDS = 60
MINT_CREATION_LOOKUP_BATCH_SIZE = 25
MINT_CREATION_MAX_ATTEMPTS = 3
MINT_CREATION_RETRY_BASE_SECONDS = 15
DEFAULT_RPC_REQUEST_INTERVAL_SECONDS = 0.5
MIN_RPC_REQUEST_INTERVAL_SECONDS = 1.0 / 3.0
DEFAULT_RPC_429_COOLDOWN_SECONDS = 30.0
MAX_RPC_429_COOLDOWN_SECONDS = 300.0
LOGGER = logging.getLogger(__name__)
MAX_EXTENSION_AUTHORITY_ROWS_TO_SCAN = 500


def _retry_after_seconds(value, *, now=None):
    if not isinstance(value, str) or not value.strip():
        return None
    value = value.strip()
    try:
        seconds = float(value)
    except ValueError:
        try:
            retry_at = parsedate_to_datetime(value)
        except (TypeError, ValueError, OverflowError):
            return None
        if retry_at.tzinfo is None:
            retry_at = retry_at.replace(tzinfo=timezone.utc)
        now = now or datetime.now(timezone.utc)
        seconds = (retry_at - now).total_seconds()
    if not math.isfinite(seconds) or seconds <= 0:
        return None
    return min(seconds, MAX_RPC_429_COOLDOWN_SECONDS)

# Token-2022 ExtensionType discriminants from spl-token-2022-interface 3.1.x.
# Names and authority meanings are kept explicit so an unknown/new type can
# never be silently interpreted as an authority-free mint.
TOKEN_2022_EXTENSION_NAMES = {
    1: "TransferFeeConfig", 2: "TransferFeeAmount", 3: "MintCloseAuthority",
    4: "ConfidentialTransferMint", 5: "ConfidentialTransferAccount",
    6: "DefaultAccountState", 7: "ImmutableOwner", 8: "MemoTransfer",
    9: "NonTransferable", 10: "InterestBearingConfig", 11: "CpiGuard",
    12: "PermanentDelegate", 13: "NonTransferableAccount", 14: "TransferHook",
    15: "TransferHookAccount", 16: "ConfidentialTransferFeeConfig",
    17: "ConfidentialTransferFeeAmount", 18: "MetadataPointer",
    19: "TokenMetadata", 20: "GroupPointer", 21: "TokenGroup",
    22: "GroupMemberPointer", 23: "TokenGroupMember",
    24: "ConfidentialMintBurn", 25: "ScaledUiAmount", 26: "Pausable",
    27: "PausableAccount", 28: "PermissionedBurn",
}
TOKEN_2022_NON_MINT_EXTENSION_IDS = {2, 5, 7, 8, 11, 13, 15, 17, 27}

# For fixed-size extensions, each tuple is (field, role, offset, encoding).
# OptionalNonZeroPubkey/MaybeNull<Address> are 32-byte zero-sentinel options.
TOKEN_2022_AUTHORITY_SPECS = {
    1: ("TransferFeeConfig", 108, (
        ("transfer_fee_config_authority", "set_transfer_fee", 0, "optional_pubkey"),
        ("withdraw_withheld_authority", "withdraw_withheld_fees", 32, "optional_pubkey"),
    )),
    3: ("MintCloseAuthority", 32, (
        ("close_authority", "close_mint", 0, "optional_pubkey"),
    )),
    4: ("ConfidentialTransferMint", 65, (
        ("authority", "configure_confidential_transfers_and_approve_accounts", 0,
         "optional_pubkey"),
    )),
    10: ("InterestBearingConfig", 52, (
        ("rate_authority", "set_interest_rate", 0, "optional_pubkey"),
    )),
    12: ("PermanentDelegate", 32, (
        ("delegate", "permanent_token_delegate", 0, "optional_pubkey"),
    )),
    14: ("TransferHook", 64, (
        ("authority", "set_transfer_hook_program_id", 0, "optional_pubkey"),
    )),
    16: ("ConfidentialTransferFeeConfig", 129, (
        ("authority", "set_confidential_withheld_fee_key", 0, "optional_pubkey"),
    )),
    18: ("MetadataPointer", 64, (
        ("authority", "set_metadata_pointer", 0, "optional_pubkey"),
    )),
    20: ("GroupPointer", 64, (
        ("authority", "set_group_pointer", 0, "optional_pubkey"),
    )),
    21: ("TokenGroup", 80, (
        ("update_authority", "update_token_group", 0, "optional_pubkey"),
    )),
    22: ("GroupMemberPointer", 64, (
        ("authority", "set_group_member_pointer", 0, "optional_pubkey"),
    )),
    25: ("ScaledUiAmount", 56, (
        ("authority", "set_ui_amount_multiplier", 0, "optional_pubkey"),
    )),
    26: ("Pausable", 33, (
        ("authority", "pause_or_resume_mint", 0, "optional_pubkey"),
    )),
    28: ("PermissionedBurn", 32, (
        ("authority", "authorize_burns", 0, "optional_pubkey"),
    )),
}
TOKEN_2022_NO_EXTENSION_AUTHORITY = {
    6: "DefaultAccountState uses the base freeze authority; it has no separate authority field.",
    9: "NonTransferable has no extension-specific authority.",
    23: "TokenGroupMember records membership only; it has no update-authority field.",
    24: "ConfidentialMintBurn is controlled by the base mint authority; it has no separate authority field.",
}
TOKEN_2022_NO_AUTHORITY_EXTENSION_SIZES = {
    6: 1,    # DefaultAccountState (one AccountState byte)
    9: 0,    # NonTransferable marker
    23: 72,  # TokenGroupMember: mint + group + member number
    24: 196, # ConfidentialMintBurn: two 64-byte ciphertexts, 36-byte AE value, 32-byte key
}
TOKEN_2022_VARIABLE_AUTHORITY = 19  # TokenMetadata.update_authority, parsed below.


def _base58_encode(value):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    number = int.from_bytes(value, "big")
    encoded = ""
    while number:
        number, remainder = divmod(number, 58)
        encoded = alphabet[remainder] + encoded
    return "1" * (len(value) - len(value.lstrip(b"\0"))) + encoded


def _valid_slot(value):
    return isinstance(value, int) and not isinstance(value, bool) and value >= 0


def _unknown_authority():
    return {"status": "unknown", "address": None}


def _read_authority(data, offset):
    tag = int.from_bytes(data[offset:offset + 4], "little")
    if tag == 0:
        return {"status": "absent", "address": None}
    if tag == 1:
        key = data[offset + 4:offset + 36]
        if len(key) != 32:
            return _unknown_authority()
        return {"status": "present", "address": _base58_encode(key)}
    return _unknown_authority()


def _base58_decode_public_key(value):
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    if not isinstance(value, str) or not value:
        return None
    number = 0
    try:
        for char in value:
            number = number * 58 + alphabet.index(char)
    except ValueError:
        return None
    raw = number.to_bytes((number.bit_length() + 7) // 8, "big") if number else b""
    raw = b"\0" * (len(value) - len(value.lstrip("1"))) + raw
    return raw if len(raw) == 32 else None


def _decode_optional_pubkey(raw):
    if len(raw) != 32:
        return _unknown_authority()
    if raw == bytes(32):
        return {"status": "absent", "address": None}
    return {"status": "present", "address": _base58_encode(raw)}


def _token_metadata_authority(raw, requested_mint):
    """Read TokenMetadata Borsh fields and validate its embedded mint."""
    if len(raw) < 64:
        return "invalid_layout", None
    expected_mint = _base58_decode_public_key(requested_mint)
    if expected_mint is None or raw[32:64] != expected_mint:
        return "invalid_identity", None
    cursor = 64

    def read_string(offset):
        if offset + 4 > len(raw):
            raise ValueError
        size = int.from_bytes(raw[offset:offset + 4], "little")
        start = offset + 4
        end = start + size
        if end > len(raw):
            raise ValueError
        raw[start:end].decode("utf-8")
        return end

    try:
        for _ in range(3):
            cursor = read_string(cursor)
        if cursor + 4 > len(raw):
            raise ValueError
        count = int.from_bytes(raw[cursor:cursor + 4], "little")
        cursor += 4
        if count > 10000:
            raise ValueError
        for _ in range(count * 2):
            cursor = read_string(cursor)
        if cursor != len(raw):
            raise ValueError
    except (UnicodeDecodeError, ValueError, OverflowError):
        return "invalid_layout", None
    return "verified", _decode_optional_pubkey(raw[:32])


def _unknown_extension_authorities(status, mint, owner, slot, observed_at, reason):
    extensions = {}
    fields = {}
    for extension_id, (name, _size, specs) in TOKEN_2022_AUTHORITY_SPECS.items():
        authority_fields = {}
        for field, role, _offset, _encoding in specs:
            item = {"status": status, "address": None, "role": role}
            authority_fields[field] = item
            fields[f"{name}.{field}"] = item
        extensions[name] = {
            "extension_id": extension_id,
            "presence_status": "unknown",
            "parse_status": status,
            "authority_fields": authority_fields,
        }
    return {
        "mint": mint,
        "source": "direct_rpc_getAccountInfo",
        "source_kind": "direct_on_chain_account",
        "account_owner_program": owner,
        "slot": slot,
        "observed_at": observed_at,
        "provider_timestamp": None,
        "verification_status": "unverified",
        "parse_status": status,
        "coverage_status": status,
        "error": reason,
        "extensions": extensions,
        "fields": fields,
        "unknown_extensions": [],
    }


def _not_applicable_extension_authorities(mint, owner, slot, observed_at, reason):
    fields = {}
    extensions = {}
    for extension_id, (name, _size, specs) in TOKEN_2022_AUTHORITY_SPECS.items():
        authority_fields = {}
        for field, role, _offset, _encoding in specs:
            item = {"status": "not_applicable", "address": None, "role": role,
                    "reason": reason}
            authority_fields[field] = item
            fields[f"{name}.{field}"] = item
        extensions[name] = {
            "extension_id": extension_id,
            "presence_status": "not_applicable",
            "parse_status": "not_applicable",
            "authority_fields": authority_fields,
        }
    return {
        "mint": mint, "source": "direct_rpc_getAccountInfo",
        "source_kind": "direct_on_chain_account",
        "account_owner_program": owner, "slot": slot, "observed_at": observed_at,
        "provider_timestamp": None, "verification_status": "not_applicable",
        "parse_status": "not_applicable", "coverage_status": "not_applicable",
        "error": None, "extensions": extensions, "fields": fields,
        "unknown_extensions": [],
    }


def _parse_token_2022_extensions(data, mint, owner, slot, observed_at):
    """Decode known mint TLVs while the RPC envelope retains all raw bytes."""
    records = {}
    unknown_extensions = []
    status = "verified"
    coverage_status = "complete_for_supported_extension_types"
    if len(data) == MINT_BASE_LAYOUT_SIZE:
        tlv = b""
    else:
        rest = data[MINT_BASE_LAYOUT_SIZE:]
        pad_size = TOKEN_2022_BASE_ACCOUNT_SIZE - MINT_BASE_LAYOUT_SIZE
        if (
            len(rest) < pad_size + 1
            or any(rest[:pad_size])
            or rest[pad_size] != TOKEN_2022_ACCOUNT_TYPE_MINT
        ):
            return _unknown_extension_authorities(
                "invalid_extension_container", mint, owner, slot, observed_at,
                "Token-2022 account-type marker or zero padding was invalid.",
            )
        tlv = rest[pad_size + 1:]

    cursor = 0
    seen = set()
    while cursor < len(tlv):
        if len(tlv) - cursor < 4:
            if not any(tlv[cursor:]):
                break
            return _unknown_extension_authorities(
                "invalid_tlv", mint, owner, slot, observed_at,
                "Token-2022 TLV header was truncated.",
            )
        extension_id = int.from_bytes(tlv[cursor:cursor + 2], "little")
        length = int.from_bytes(tlv[cursor + 2:cursor + 4], "little")
        if extension_id == 0:
            if length != 0 or any(tlv[cursor:]):
                return _unknown_extension_authorities(
                    "invalid_tlv_terminator", mint, owner, slot, observed_at,
                    "Token-2022 uninitialized TLV terminator had nonzero trailing bytes.",
                )
            break
        start = cursor + 4
        end = start + length
        if end > len(tlv):
            return _unknown_extension_authorities(
                "invalid_tlv", mint, owner, slot, observed_at,
                "Token-2022 TLV value exceeded the account data boundary.",
            )
        raw_value = tlv[start:end]
        if extension_id in seen:
            return _unknown_extension_authorities(
                "duplicate_extension", mint, owner, slot, observed_at,
                "Token-2022 mint contained a duplicate extension type.",
            )
        seen.add(extension_id)
        name = TOKEN_2022_EXTENSION_NAMES.get(extension_id)
        raw_b64 = base64.b64encode(raw_value).decode("ascii")
        if name is None:
            unknown_extensions.append({
                "extension_id": extension_id,
                "length_bytes": length,
                "raw_value_base64": raw_b64,
                "status": "unsupported_extension_type",
            })
            status = "partially_verified"
            coverage_status = "partial_unknown_extension_types"
            cursor = end
            continue
        if extension_id in TOKEN_2022_NON_MINT_EXTENSION_IDS:
            return _unknown_extension_authorities(
                "invalid_mint_extension_type", mint, owner, slot, observed_at,
                "Token-2022 account-only extension appeared in mint TLV data.",
            )

        entry = {
            "extension_id": extension_id,
            "extension_name": name,
            "presence_status": "present",
            "parse_status": "verified",
            "authority_fields": {},
            "raw_value_base64": raw_b64,
            "raw_value_length_bytes": length,
        }
        specs = TOKEN_2022_AUTHORITY_SPECS.get(extension_id)
        if extension_id == TOKEN_2022_VARIABLE_AUTHORITY:
            metadata_status, field_state = _token_metadata_authority(raw_value, mint)
            if metadata_status == "verified":
                entry["authority_fields"] = {
                    "update_authority": {
                        **field_state,
                        "role": "update_token_metadata",
                    }
                }
            else:
                entry["parse_status"] = metadata_status
                entry["authority_fields"] = {
                    "update_authority": {
                        "status": "invalid" if metadata_status == "invalid_layout"
                        else "unknown",
                        "address": None,
                        "role": "update_token_metadata",
                        "error": metadata_status,
                    }
                }
                status = "partially_verified"
        elif specs:
            _, expected_size, field_specs = specs
            if len(raw_value) != expected_size:
                entry["parse_status"] = "invalid_extension_length"
                entry["authority_fields"] = {
                    field: {
                        "status": "invalid", "address": None, "role": role,
                        "error": "extension_length_mismatch",
                    }
                    for field, role, _offset, _encoding in field_specs
                }
                status = "partially_verified"
            elif (
                (extension_id == 4 and raw_value[32] not in (0, 1))
                or (extension_id == 16 and raw_value[64] not in (0, 1))
                or (extension_id == 26 and raw_value[32] not in (0, 1))
                or (extension_id == 25 and not all(math.isfinite(value) for value in (
                    struct.unpack("<d", raw_value[32:40])[0],
                    struct.unpack("<d", raw_value[48:56])[0],
                )))
            ):
                entry["parse_status"] = "invalid_extension_value"
                entry["authority_fields"] = {
                    field: {
                        "status": "invalid", "address": None, "role": role,
                        "error": "extension_value_invalid",
                    }
                    for field, role, _offset, _encoding in field_specs
                }
                status = "partially_verified"
            else:
                embedded_mint = None
                if extension_id == 21:
                    embedded_mint = raw_value[32:64]
                elif extension_id == 23:
                    embedded_mint = raw_value[:32]
                if embedded_mint is not None and embedded_mint != _base58_decode_public_key(mint):
                    entry["parse_status"] = "invalid_identity"
                    entry["authority_fields"] = {
                        field: {
                            "status": "unknown", "address": None, "role": role,
                            "error": "embedded_mint_mismatch",
                        }
                        for field, role, _offset, _encoding in field_specs
                    }
                    status = "partially_verified"
                else:
                    for field, role, offset, _encoding in field_specs:
                        entry["authority_fields"][field] = {
                            **_decode_optional_pubkey(raw_value[offset:offset + 32]),
                            "role": role,
                        }
        elif extension_id == 23:
            expected_mint = _base58_decode_public_key(mint)
            if len(raw_value) != 72:
                entry["parse_status"] = "invalid_extension_length"
                entry["authority_applicability"] = "not_applicable"
                entry["error"] = "TokenGroupMember length did not match the supported layout."
                status = "partially_verified"
            elif expected_mint is None or raw_value[:32] != expected_mint:
                entry["parse_status"] = "invalid_identity"
                entry["authority_applicability"] = "not_applicable"
                entry["identity_status"] = "mismatched_embedded_mint"
                status = "partially_verified"
            else:
                entry["identity_status"] = "verified_exact_mint"
                entry["authority_applicability"] = "not_applicable"
                entry["authority_note"] = TOKEN_2022_NO_EXTENSION_AUTHORITY[extension_id]
        elif extension_id in TOKEN_2022_NO_EXTENSION_AUTHORITY:
            expected_size = TOKEN_2022_NO_AUTHORITY_EXTENSION_SIZES[extension_id]
            if len(raw_value) != expected_size:
                entry["parse_status"] = "invalid_extension_length"
                entry["authority_applicability"] = "unknown"
                entry["error"] = "Extension length did not match the supported layout."
                status = "partially_verified"
            elif extension_id == 6 and raw_value[0] not in (0, 1, 2):
                entry["parse_status"] = "invalid_extension_value"
                entry["authority_applicability"] = "unknown"
                entry["error"] = "DefaultAccountState contained an unsupported state value."
                status = "partially_verified"
            else:
                entry["authority_applicability"] = "not_applicable"
                entry["authority_note"] = TOKEN_2022_NO_EXTENSION_AUTHORITY[extension_id]
        else:
            entry["authority_applicability"] = "unsupported"
            entry["parse_status"] = "authority_semantics_unsupported"
            status = "partially_verified"
            coverage_status = "partial_unsupported_authority_semantics"
        records[name] = entry
        cursor = end

    for extension_id, (name, _size, specs) in TOKEN_2022_AUTHORITY_SPECS.items():
        if name not in records:
            fields = {
                field: {
                    "status": "not_applicable", "address": None,
                    "role": role, "reason": "extension_not_present",
                }
                for field, role, _offset, _encoding in specs
            }
            records[name] = {
                "extension_id": extension_id,
                "extension_name": name,
                "presence_status": "not_present",
                "parse_status": "verified_absent_from_valid_tlv",
                "authority_fields": fields,
            }
    for extension_id in TOKEN_2022_NO_EXTENSION_AUTHORITY:
        name = TOKEN_2022_EXTENSION_NAMES[extension_id]
        if name not in records:
            records[name] = {
                "extension_id": extension_id,
                "extension_name": name,
                "presence_status": "not_present",
                "parse_status": "verified_absent_from_valid_tlv",
                "authority_applicability": "not_applicable",
                "authority_note": TOKEN_2022_NO_EXTENSION_AUTHORITY[extension_id],
            }
    if "TokenMetadata" not in records:
        records["TokenMetadata"] = {
            "extension_id": 19,
            "extension_name": "TokenMetadata",
            "presence_status": "not_present",
            "parse_status": "verified_absent_from_valid_tlv",
            "authority_fields": {
                "update_authority": {
                    "status": "not_applicable", "address": None,
                    "role": "update_token_metadata",
                    "reason": "extension_not_present",
                }
            },
        }
    fields = {
        f"{extension_name}.{field_name}": field
        for extension_name, entry in records.items()
        for field_name, field in entry.get("authority_fields", {}).items()
    }
    return {
        "mint": mint,
        "source": "direct_rpc_getAccountInfo",
        "source_kind": "direct_on_chain_account",
        "account_owner_program": owner,
        "slot": slot,
        "observed_at": observed_at,
        "provider_timestamp": None,
        "verification_status": status,
        "parse_status": "verified" if status == "verified" else "partially_verified",
        "coverage_status": coverage_status,
        "error": None,
        "extensions": records,
        "fields": fields,
        "unknown_extensions": unknown_extensions,
    }


def parse_direct_mint_account(mint, response, observed_at):
    """Decode validated base mint fields and supported Token-2022 mint TLVs."""
    result = {
        "mint": mint,
        "source": "direct_rpc_getAccountInfo",
        "source_kind": "direct_on_chain_account",
        "observed_at": observed_at,
        "provider_timestamp": None,
        "slot": None,
        "account_owner_program": None,
        "token_program": None,
        "mint_authority": _unknown_authority(),
        "freeze_authority": _unknown_authority(),
        "verification_status": "unverified",
        "parse_status": "invalid_response",
        "account_space": None,
        "trailing_data_length_bytes": None,
        "extension_authorities": _unknown_extension_authorities(
            "not_parsed", mint, None, None, observed_at,
            "Token-2022 extension data has not been validated.",
        ),
        "error": None,
    }
    if not isinstance(response, dict):
        result["error"] = "getAccountInfo response was not an object."
        result["extension_authorities"] = _unknown_extension_authorities(
            "invalid_response", mint, None, None, observed_at,
            "getAccountInfo response was not an object.",
        )
        return result
    rpc_error = response.get("error")
    if rpc_error is not None:
        result["parse_status"] = "rpc_error"
        result["error"] = "RPC provider returned a JSON-RPC error."
        result["extension_authorities"] = _unknown_extension_authorities(
            "rpc_error", mint, None, result["slot"], observed_at,
            "RPC provider returned a JSON-RPC error; no extension account state was verified.",
        )
        return result
    rpc_result = response.get("result")
    if not isinstance(rpc_result, dict):
        result["error"] = "RPC response did not contain an account result."
        result["extension_authorities"] = _unknown_extension_authorities(
            "invalid_response", mint, None, result["slot"], observed_at,
            "RPC response did not contain an account result.",
        )
        return result
    context = rpc_result.get("context")
    if isinstance(context, dict) and _valid_slot(context.get("slot")):
        result["slot"] = context["slot"]
    value = rpc_result.get("value")
    if value is None:
        result["parse_status"] = (
            "account_not_found" if result["slot"] is not None
            else "account_not_found_without_valid_slot"
        )
        result["error"] = (
            "The requested mint account was not present at the observed slot."
            if result["slot"] is not None
            else "The requested account was missing and no valid context slot was returned."
        )
        result["extension_authorities"] = _unknown_extension_authorities(
            result["parse_status"], mint, None, result["slot"], observed_at,
            "The mint account was missing; no extension state was verified.",
        )
        return result
    if not isinstance(value, dict):
        result["parse_status"] = "invalid_account_value"
        result["error"] = "RPC account value was malformed."
        result["extension_authorities"] = _unknown_extension_authorities(
            "invalid_account_value", mint, None, result["slot"], observed_at,
            "RPC account value was malformed; no extension state was verified.",
        )
        return result
    owner = value.get("owner")
    result["account_owner_program"] = owner if isinstance(owner, str) else None
    if result["slot"] is None:
        result["parse_status"] = "invalid_context_slot"
        result["error"] = "RPC account context did not include a valid observation slot."
        result["extension_authorities"] = _unknown_extension_authorities(
            "invalid_context_slot", mint, owner, None, observed_at,
            "No valid RPC context slot was available for extension evidence.",
        )
        return result
    result["account_space"] = (
        value.get("space") if _valid_slot(value.get("space")) else None
    )
    if owner not in TOKEN_PROGRAMS:
        result["parse_status"] = "unsupported_program_owner"
        result["error"] = "Mint account owner was not a supported SPL token program."
        result["extension_authorities"] = _unknown_extension_authorities(
            "unsupported_program_owner", mint, owner, result["slot"], observed_at,
            "Token-2022 extension semantics do not apply to an unsupported account owner.",
        )
        return result
    result["token_program"] = owner
    echoed_mint = value.get("pubkey")
    if echoed_mint is not None and echoed_mint != mint:
        result["parse_status"] = "invalid_account_identity"
        result["error"] = "RPC response account address differed from the requested mint."
        result["extension_authorities"] = _unknown_extension_authorities(
            "invalid_account_identity", mint, owner, result["slot"], observed_at,
            "The response account identity did not match the requested mint.",
        )
        return result
    encoded = value.get("data")
    if (
        not isinstance(encoded, list)
        or len(encoded) != 2
        or encoded[1] != "base64"
        or not isinstance(encoded[0], str)
    ):
        result["parse_status"] = "invalid_account_data_encoding"
        result["error"] = "Mint account data was not the requested base64 encoding."
        result["extension_authorities"] = _unknown_extension_authorities(
            "invalid_account_data_encoding", mint, owner, result["slot"], observed_at,
            "Mint account bytes were unavailable or encoded in an unsupported form.",
        )
        return result
    try:
        data = base64.b64decode(encoded[0], validate=True)
    except (ValueError, TypeError):
        result["parse_status"] = "invalid_account_data_encoding"
        result["error"] = "Mint account base64 data was malformed."
        result["extension_authorities"] = _unknown_extension_authorities(
            "invalid_account_data_encoding", mint, owner, result["slot"], observed_at,
            "Mint account base64 data was malformed; no extension state was verified.",
        )
        return result
    result["trailing_data_length_bytes"] = max(
        0, len(data) - MINT_BASE_LAYOUT_SIZE
    )
    if len(data) < MINT_BASE_LAYOUT_SIZE:
        result["parse_status"] = "invalid_mint_layout"
        result["error"] = "Mint account data was shorter than the 82-byte base layout."
        result["extension_authorities"] = _unknown_extension_authorities(
            "invalid_mint_layout", mint, owner, result["slot"], observed_at,
            "The base mint layout was invalid; extension data was not trusted.",
        )
        return result
    initialized = data[45]
    if initialized != 1:
        result["parse_status"] = "mint_not_initialized_or_invalid_layout"
        result["error"] = "Mint initialized flag was not the valid true value."
        result["extension_authorities"] = _unknown_extension_authorities(
            "invalid_mint_initialization", mint, owner, result["slot"], observed_at,
            "The base mint initialization state was invalid; extension data was not trusted.",
        )
        return result
    result["mint_authority"] = _read_authority(data, 0)
    result["freeze_authority"] = _read_authority(data, 46)
    if (
        result["mint_authority"]["status"] == "unknown"
        or result["freeze_authority"]["status"] == "unknown"
    ):
        result["parse_status"] = "invalid_authority_option_tag"
        result["verification_status"] = "partially_verified_account_layout"
        result["error"] = "One or more mint authority option tags were invalid."
        result["extension_authorities"] = _unknown_extension_authorities(
            "invalid_base_authority_option", mint, owner, result["slot"], observed_at,
            "The base mint authority option was invalid; extension data was not trusted.",
        )
    else:
        result["parse_status"] = "verified"
        result["verification_status"] = "verified_on_chain_at_observation"
        if result["account_space"] is not None and result["account_space"] != len(data):
            result["extension_authorities"] = _unknown_extension_authorities(
                "account_space_mismatch", mint, owner, result["slot"], observed_at,
                "RPC account space did not match decoded data; extension data was not trusted.",
            )
        elif owner == TOKEN_2022_PROGRAM_ID:
            result["extension_authorities"] = _parse_token_2022_extensions(
                data, mint, owner, result["slot"], observed_at
            )
        else:
            result["extension_authorities"] = _not_applicable_extension_authorities(
                mint, owner, result["slot"], observed_at,
                "Account is owned by the legacy SPL Token Program.",
            )
    return result


def persist_mint_authority_observation(connection, mint, observation, raw_response=None):
    """Append one independently timestamped observation; never overwrite history."""
    raw_json = (
        json.dumps(raw_response, ensure_ascii=False, separators=(",", ":"))
        if raw_response is not None else None
    )
    evidence = {
        key: value for key, value in observation.items()
        if key not in {"mint", "source", "observed_at", "error"}
    }
    if "extension_authorities" not in evidence:
        evidence["extension_authorities"] = _unknown_extension_authorities(
            observation.get("parse_status", "not_parsed"),
            mint,
            observation.get("account_owner_program"),
            observation.get("slot"),
            observation.get("observed_at"),
            "No validated Token-2022 extension account data was available in this attempt.",
        )
    connection.execute(
        """INSERT OR IGNORE INTO mint_authority_observations
        (mint,source,observed_at,provider_timestamp,slot,account_owner_program,
         token_program,mint_authority_address,mint_authority_status,
         freeze_authority_address,freeze_authority_status,verification_status,
         parse_status,account_space,trailing_data_length_bytes,evidence_json,
         raw_response_json,error)
        VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            mint, observation.get("source"), observation.get("observed_at"),
            observation.get("provider_timestamp"), observation.get("slot"),
            observation.get("account_owner_program"), observation.get("token_program"),
            observation.get("mint_authority", {}).get("address"),
            observation.get("mint_authority", {}).get("status", "unknown"),
            observation.get("freeze_authority", {}).get("address"),
            observation.get("freeze_authority", {}).get("status", "unknown"),
            observation.get("verification_status", "unverified"),
            observation.get("parse_status", "invalid_response"),
            observation.get("account_space"),
            observation.get("trailing_data_length_bytes"),
            json.dumps(evidence, ensure_ascii=False, separators=(",", ":")),
            raw_json, observation.get("error"),
        ),
    )


class MintAuthorityWorker:
    """Continuously refresh exact-mint authority state through Solana RPC."""

    def __init__(self, db_path=DB_PATH, stop_event=None, client=None):
        self.db_path = Path(db_path)
        self.stop_event = stop_event or threading.Event()
        self._client = client
        self._owns_client = client is None
        self._thread = None
        self._closed = False
        load_dotenv(Path(__file__).resolve().parents[1] / ".env", override=False)
        self.rpc_url = os.getenv("SOLANA_RPC_URL", "https://api.mainnet-beta.solana.com").strip()
        if not self.rpc_url:
            raise ValueError("SOLANA_RPC_URL must not be empty")
        self.request_timeout = float(os.getenv("SOLANA_RPC_TIMEOUT_SECONDS", "12"))
        self.request_interval_seconds = float(os.getenv(
            "SOLANA_RPC_MIN_INTERVAL_SECONDS",
            str(DEFAULT_RPC_REQUEST_INTERVAL_SECONDS),
        ))
        self.rate_limit_cooldown_seconds = float(os.getenv(
            "SOLANA_RPC_429_COOLDOWN_SECONDS",
            str(DEFAULT_RPC_429_COOLDOWN_SECONDS),
        ))
        if (
            not math.isfinite(self.request_interval_seconds)
            or not MIN_RPC_REQUEST_INTERVAL_SECONDS
            <= self.request_interval_seconds <= 10
        ):
            raise ValueError(
                "SOLANA_RPC_MIN_INTERVAL_SECONDS must be at least "
                f"{MIN_RPC_REQUEST_INTERVAL_SECONDS:.6f} seconds "
                "(at most 3 requests per second) and at most 10."
            )
        if (
            not math.isfinite(self.rate_limit_cooldown_seconds)
            or not 1 <= self.rate_limit_cooldown_seconds
            <= MAX_RPC_429_COOLDOWN_SECONDS
        ):
            raise ValueError(
                "SOLANA_RPC_429_COOLDOWN_SECONDS must be from 1 to "
                f"{MAX_RPC_429_COOLDOWN_SECONDS:g}."
            )
        self._next_request_at = 0.0
        self._cooldown_until = 0.0
        self._rate_limit_streak = 0
        if self._client is None:
            self._client = httpx.Client(timeout=self.request_timeout)

    def start(self):
        if self._closed:
            raise RuntimeError("Cannot restart a closed mint-authority worker")
        if self._thread is not None and self._thread.is_alive():
            return
        self._thread = threading.Thread(
            target=self._run, name="mint-authority-refresh", daemon=True
        )
        self._thread.start()

    def _candidate_mints(self, connection):
        rows = connection.execute(
            """WITH verified_migrated_snapshots AS (
                SELECT s.id,s.mint,s.ts,
                       ROW_NUMBER() OVER (
                           PARTITION BY s.mint
                           ORDER BY datetime(s.ts) DESC,s.id DESC
                       ) AS recency
                FROM snapshots s
                WHERE s.found=1
                  AND s.market_cap_usd BETWEEN 20000 AND 100000
                  AND s.market_source='solana_tracker'
                  AND s.pairing_status='verified_exact_mint'
                  AND s.target_token_mint=s.mint
                  AND EXISTS (
                      SELECT 1 FROM token_lifecycle_observations lifecycle
                      WHERE lifecycle.snapshot_id=s.id
                        AND lifecycle.mint=s.mint
                        AND lifecycle.launchpad='pump.fun'
                        AND lifecycle.status='MIGRATED_CONFIRMED'
                        AND lifecycle.destination_pool=s.pair_address
                        AND (
                          (lifecycle.source='pumpportal'
                           AND lifecycle.migration_signature IS NOT NULL
                           AND json_valid(lifecycle.evidence_json)
                           AND json_type(lifecycle.evidence_json,
                                '$.pumpportal_migration_event')='true'
                           AND json_extract(lifecycle.evidence_json,
                                '$.event.txType')='migrate'
                           AND json_extract(lifecycle.evidence_json,
                                '$.event.mint')=s.mint
                           AND json_extract(lifecycle.evidence_json,
                                '$.event.signature')=lifecycle.migration_signature
                           AND json_extract(lifecycle.evidence_json,
                                '$.event.pool')=lifecycle.destination_pool
                           AND json_extract(lifecycle.evidence_json,
                                '$.received_at')=lifecycle.observed_at
                           AND datetime(lifecycle.observed_at)<=datetime(s.ts))
                          OR
                          (lifecycle.source='dexscreener_pumpswap'
                           AND json_valid(lifecycle.evidence_json)
                           AND json_type(lifecycle.evidence_json,
                                '$.migration_market_recovery')='true'
                           AND json_extract(lifecycle.evidence_json,
                                '$.provider')='dexscreener'
                           AND json_extract(lifecycle.evidence_json,
                                '$.pumpportal_migration_event')='false'
                           AND json_extract(lifecycle.evidence_json,
                                '$.dex_id') IN ('pumpswap','pump-amm','pump_amm')
                           AND json_extract(lifecycle.evidence_json,
                                '$.pairing_context.pairing_status')
                                ='verified_exact_mint'
                           AND json_extract(lifecycle.evidence_json,
                                '$.pairing_context.target_token_mint')=s.mint
                           AND json_extract(lifecycle.evidence_json,
                                '$.pairing_context.pair_address')=s.pair_address
                           AND lower(json_extract(lifecycle.evidence_json,
                                '$.pairing_context.dex_id'))
                                =lower(json_extract(lifecycle.evidence_json,
                                '$.dex_id'))
                           AND json_extract(lifecycle.evidence_json,
                                '$.pair_address')=s.pair_address
                           AND json_extract(lifecycle.evidence_json,
                                '$.market_source_ts')=lifecycle.observed_at
                           AND datetime(lifecycle.observed_at)<=datetime(s.ts)
                           AND datetime(s.market_source_ts)
                                BETWEEN datetime(lifecycle.observed_at)
                                    AND datetime(s.ts))
                        )
                  )
            )
            SELECT c.mint,verified.ts AS latest_snapshot
            FROM candidates c
            JOIN verified_migrated_snapshots verified
              ON verified.mint=c.mint AND verified.recency=1
            ORDER BY (SELECT MAX(o.id) FROM mint_authority_observations o
                      WHERE o.mint=c.mint) IS NOT NULL,
                     (SELECT MAX(o.observed_at) FROM mint_authority_observations o
                      WHERE o.mint=c.mint),
                     datetime(verified.ts) DESC, c.first_seen_at DESC
            LIMIT ?""",
            (AUTHORITY_REFRESH_BATCH_SIZE * 4,),
        ).fetchall()
        now = datetime.now(timezone.utc)
        due = []
        for row in rows:
            mint = row[0]
            latest = connection.execute(
                """SELECT observed_at,verification_status,parse_status
                FROM mint_authority_observations WHERE mint=?
                ORDER BY datetime(observed_at) DESC,id DESC LIMIT 1""",
                (mint,),
            ).fetchone()
            if latest is not None:
                observed = _parse_aware_utc(latest[0])
                if observed is not None:
                    age = (now - observed).total_seconds()
                    verified = (
                        latest[1] == "verified_on_chain_at_observation"
                        and latest[2] == "verified"
                    )
                    if age < (AUTHORITY_MAX_AGE_SECONDS if verified else AUTHORITY_REFRESH_FAILURE_SECONDS):
                        continue
            due.append(mint)
            if len(due) >= AUTHORITY_REFRESH_BATCH_SIZE:
                break
        return due

    def collect_once(self):
        if self._cooldown_until > time.monotonic():
            return {"attempted": 0, "verified": 0, "failed": 0}
        connection = connect(self.db_path)
        try:
            mints = self._candidate_mints(connection)
        finally:
            connection.close()
        attempted = verified = failed = 0
        for mint in mints:
            if self.stop_event.is_set():
                break
            wait_seconds = max(
                0.0,
                self._next_request_at - time.monotonic(),
                self._cooldown_until - time.monotonic(),
            )
            if wait_seconds and self.stop_event.wait(wait_seconds):
                break
            if self.stop_event.is_set():
                break
            self._next_request_at = (
                time.monotonic() + self.request_interval_seconds
            )
            attempted += 1
            observed_at = datetime.now(timezone.utc).isoformat()
            raw_response = None
            rate_limited = False
            retry_after = None
            try:
                response = self._client.post(
                    self.rpc_url,
                    json={
                        "jsonrpc": "2.0",
                        "id": mint,
                        "method": "getAccountInfo",
                        "params": [mint, {"encoding": "base64", "commitment": "finalized"}],
                    },
                )
                if response.status_code == 429:
                    rate_limited = True
                    headers = getattr(response, "headers", {})
                    retry_after = _retry_after_seconds(
                        headers.get("retry-after")
                        if hasattr(headers, "get") else None
                    )
                    self._rate_limit_streak += 1
                    cooldown = retry_after or min(
                        MAX_RPC_429_COOLDOWN_SECONDS,
                        self.rate_limit_cooldown_seconds
                        * 2 ** min(self._rate_limit_streak - 1, 10),
                    )
                    retry_after = cooldown
                    self._cooldown_until = max(
                        self._cooldown_until,
                        time.monotonic() + cooldown,
                    )
                if response.status_code < 200 or response.status_code >= 300:
                    error = RuntimeError(
                        f"RPC HTTP status {response.status_code}"
                    )
                    error.status_code = response.status_code
                    raise error
                raw_response = response.json()
                self._rate_limit_streak = 0
                observation = parse_direct_mint_account(mint, raw_response, observed_at)
                if isinstance(raw_response, dict) and raw_response.get("id") != mint:
                    observation.update(
                        verification_status="unverified",
                        parse_status="response_id_mismatch",
                        mint_authority=_unknown_authority(),
                        freeze_authority=_unknown_authority(),
                        error="JSON-RPC response ID did not match the requested mint.",
                    )
            except Exception as exc:
                response = getattr(exc, "response", None)
                http_status = getattr(exc, "status_code", None)
                if not isinstance(http_status, int):
                    response_status = getattr(response, "status_code", None)
                    http_status = (
                        response_status
                        if isinstance(response_status, int) else None
                    )
                if http_status is not None:
                    safe_error = f"RPC HTTP status {http_status}"
                else:
                    safe_error = (
                        f"RPC request failed ({type(exc).__name__})."
                    )
                observation = {
                    "mint": mint,
                    "source": "direct_rpc_getAccountInfo",
                    "source_kind": "direct_on_chain_account",
                    "observed_at": observed_at,
                    "provider_timestamp": None,
                    "slot": None,
                    "account_owner_program": None,
                    "token_program": None,
                    "mint_authority": _unknown_authority(),
                    "freeze_authority": _unknown_authority(),
                    "verification_status": "unverified",
                    "parse_status": "transport_error",
                    "account_space": None,
                    "trailing_data_length_bytes": None,
                    "error_type": type(exc).__name__,
                    "http_status": http_status,
                    "error": safe_error,
                    "retry_after_seconds": retry_after,
                }
                safe_exception = RuntimeError(safe_error)
                if rate_limited:
                    LOGGER.warning(
                        "mint authority RPC rate limited mint=%s "
                        "http_status=429 cooldown_seconds=%.1f; "
                        "remaining batch deferred",
                        mint,
                        retry_after,
                    )
                else:
                    LOGGER.error(
                        "mint authority RPC read failed mint=%s error_type=%s "
                        "http_status=%s error=%s",
                        mint, type(exc).__name__, http_status, safe_error,
                        exc_info=(
                            RuntimeError, safe_exception, exc.__traceback__
                        ),
                    )
            try:
                writer = connect(self.db_path)
                try:
                    run_write_transaction(
                        writer,
                        "mint_authority.persist_observation",
                        lambda: persist_mint_authority_observation(
                            writer, mint, observation, raw_response
                        ),
                        component="mint_authority",
                    )
                finally:
                    writer.close()
            except Exception:
                failed += 1
                LOGGER.exception("mint authority observation persistence failed mint=%s", mint)
                continue
            if observation.get("verification_status") == "verified_on_chain_at_observation":
                verified += 1
            else:
                failed += 1
            if rate_limited:
                break
        return {"attempted": attempted, "verified": verified, "failed": failed}

    def _pending_mint_creation_events(self, now):
        connection = connect(self.db_path)
        try:
            return connection.execute(
                """SELECT e.event_id,e.mint,e.event_json,
                          COALESCE(o.attempt_count,0) AS attempt_count
                FROM pumpportal_token_creation_event_inbox e
                LEFT JOIN mint_creation_observations o
                  ON o.mint=e.mint AND o.signature=e.event_id
                WHERE e.processing_status='candidate_saved'
                  AND (o.id IS NULL OR (
                      o.verification_status='retryable'
                      AND o.attempt_count < ?
                      AND datetime(o.next_attempt_at)<=datetime(?)
                  ))
                  AND NOT EXISTS (
                      SELECT 1 FROM mint_creation_observations verified
                      WHERE verified.mint=e.mint
                        AND verified.verification_status='verified'
                  )
                  AND e.event_id=(
                      SELECT earliest.event_id
                      FROM pumpportal_token_creation_event_inbox earliest
                      WHERE earliest.mint=e.mint
                        AND earliest.processing_status='candidate_saved'
                      ORDER BY datetime(earliest.received_at),earliest.event_id
                      LIMIT 1
                  )
                  AND EXISTS (
                      SELECT 1 FROM token_lifecycle_observations lifecycle
                      WHERE lifecycle.mint=e.mint
                        AND lifecycle.status='MIGRATED_CONFIRMED'
                  )
                  AND EXISTS (
                      SELECT 1 FROM snapshots s
                      WHERE s.mint=e.mint AND s.found=1
                        AND s.id=(
                            SELECT latest.id FROM snapshots latest
                            WHERE latest.mint=e.mint AND latest.found=1
                            ORDER BY latest.id DESC LIMIT 1
                        )
                        AND s.market_cap_usd BETWEEN 20000 AND 100000
                  )
                ORDER BY datetime(e.received_at) DESC,e.event_id
                LIMIT ?""",
                (
                    MINT_CREATION_MAX_ATTEMPTS,
                    now,
                    MINT_CREATION_LOOKUP_BATCH_SIZE,
                ),
            ).fetchall()
        finally:
            connection.close()

    @staticmethod
    def _verified_creation_time(mint, signature, result):
        if not isinstance(result, dict):
            return None, "transaction_result_malformed"
        transaction = result.get("transaction")
        if not isinstance(transaction, dict):
            return None, "transaction_body_missing"
        signatures = transaction.get("signatures")
        if not isinstance(signatures, list) or signature not in signatures:
            return None, "transaction_signature_mismatch"
        meta = result.get("meta")
        if not isinstance(meta, dict) or meta.get("err") is not None:
            return None, "transaction_not_successful"
        message = transaction.get("message")
        account_keys = (
            message.get("accountKeys") if isinstance(message, dict) else None
        )
        if not isinstance(account_keys, list):
            return None, "transaction_account_keys_missing"
        normalized_keys = {
            key if isinstance(key, str)
            else key.get("pubkey") if isinstance(key, dict)
            else None
            for key in account_keys
        }
        if mint not in normalized_keys:
            return None, "mint_not_in_creation_transaction"
        instructions = message.get("instructions")
        inner_groups = (
            meta.get("innerInstructions")
            if isinstance(meta.get("innerInstructions"), list) else []
        )
        instructions = list(instructions) if isinstance(instructions, list) else []
        for group in inner_groups:
            if isinstance(group, dict) and isinstance(
                group.get("instructions"), list
            ):
                instructions.extend(group["instructions"])
        initialized_mint = any(
            isinstance(instruction, dict)
            and (
                instruction.get("program") in {"spl-token", "spl-token-2022"}
                or instruction.get("programId") in TOKEN_PROGRAMS
            )
            and isinstance(instruction.get("parsed"), dict)
            and instruction["parsed"].get("type")
            in {"initializeMint", "initializeMint2"}
            and isinstance(instruction["parsed"].get("info"), dict)
            and instruction["parsed"]["info"].get("mint") == mint
            for instruction in instructions
        )
        if not initialized_mint:
            return None, "mint_initialization_instruction_missing"
        block_time = result.get("blockTime")
        if (
            isinstance(block_time, bool)
            or not isinstance(block_time, int)
            or block_time <= 0
        ):
            return None, "finalized_block_time_missing_or_invalid"
        try:
            created_at = datetime.fromtimestamp(
                block_time, timezone.utc
            ).isoformat()
        except (OverflowError, OSError, ValueError):
            return None, "finalized_block_time_out_of_range"
        if datetime.fromisoformat(created_at) > datetime.now(timezone.utc):
            return None, "finalized_block_time_in_future"
        return created_at, None

    def _persist_mint_creation_observation(
        self, mint, signature, observed_at, block_time, status,
        attempt_count, next_attempt_at, error, evidence,
    ):
        connection = connect(self.db_path)
        try:
            def persist_observation():
                connection.execute(
                    """INSERT INTO mint_creation_observations
                    (mint,signature,observed_at,block_time,
                     verification_status,attempt_count,next_attempt_at,
                     evidence_json,error)
                    VALUES (?,?,?,?,?,?,?,?,?)
                    ON CONFLICT(mint,signature) DO UPDATE SET
                        observed_at=excluded.observed_at,
                        block_time=excluded.block_time,
                        verification_status=excluded.verification_status,
                        attempt_count=excluded.attempt_count,
                        next_attempt_at=excluded.next_attempt_at,
                        evidence_json=excluded.evidence_json,
                        error=excluded.error""",
                    (
                        mint, signature, observed_at, block_time, status,
                        attempt_count, next_attempt_at,
                        json.dumps(
                            evidence, ensure_ascii=True, separators=(",", ":")
                        ),
                        error,
                    ),
                )
                if status == "verified" and block_time is not None:
                    enqueue_latest_callout_recheck(
                        connection,
                        mint,
                        observed_at,
                        reason="verified_mint_creation_time",
                    )

            run_write_transaction(
                connection,
                "mint_creation.persist_observation",
                persist_observation,
                component="mint_authority",
            )
        finally:
            connection.close()

    def collect_mint_creation_once(self):
        """Resolve bounded, callout-relevant PumpPortal create events."""
        if self._cooldown_until > time.monotonic():
            return {"attempted": 0, "verified": 0, "failed": 0}
        now = datetime.now(timezone.utc).isoformat()
        rows = self._pending_mint_creation_events(now)
        attempted = verified = failed = 0
        for row in rows:
            if self.stop_event.is_set():
                break
            event_id, mint, event_json, previous_attempts = row
            attempt_count = previous_attempts + 1
            try:
                event = json.loads(event_json)
            except (TypeError, json.JSONDecodeError):
                event = None
            signature = (
                event.get("signature") if isinstance(event, dict) else None
            )
            if (
                not isinstance(event, dict)
                or event.get("txType") != "create"
                or event.get("mint") != mint
                or not isinstance(signature, str)
                or not signature.strip()
                or signature != event_id
            ):
                self._persist_mint_creation_observation(
                    mint, event_id, now, None, "rejected",
                    attempt_count, None, "invalid_pumpportal_creation_event",
                    {"source": "pumpportal_create_event"},
                )
                failed += 1
                continue

            wait_seconds = max(
                0.0,
                self._next_request_at - time.monotonic(),
                self._cooldown_until - time.monotonic(),
            )
            if wait_seconds and self.stop_event.wait(wait_seconds):
                break
            if self.stop_event.is_set():
                break
            self._next_request_at = (
                time.monotonic() + self.request_interval_seconds
            )
            attempted += 1
            observed_at = datetime.now(timezone.utc).isoformat()
            status = "retryable"
            block_time = None
            error = None
            retry_after = None
            evidence = {
                "source": "pumpportal_create_event+solana_rpc_getTransaction",
                "commitment": "finalized",
                "signature_match": False,
                "mint_in_account_keys": False,
                "transaction_success": False,
            }
            rate_limited = False
            try:
                response = self._client.post(
                    self.rpc_url,
                    json={
                        "jsonrpc": "2.0",
                        "id": signature,
                        "method": "getTransaction",
                        "params": [
                            signature,
                            {
                                "commitment": "finalized",
                                "encoding": "jsonParsed",
                                "maxSupportedTransactionVersion": 0,
                            },
                        ],
                    },
                )
                if response.status_code == 429:
                    rate_limited = True
                    headers = getattr(response, "headers", {})
                    retry_after = _retry_after_seconds(
                        headers.get("retry-after")
                        if hasattr(headers, "get") else None
                    )
                    self._rate_limit_streak += 1
                    retry_after = retry_after or min(
                        MAX_RPC_429_COOLDOWN_SECONDS,
                        self.rate_limit_cooldown_seconds
                        * 2 ** min(self._rate_limit_streak - 1, 10),
                    )
                    self._cooldown_until = max(
                        self._cooldown_until,
                        time.monotonic() + retry_after,
                    )
                if response.status_code < 200 or response.status_code >= 300:
                    status = (
                        "retryable" if response.status_code >= 500
                        or response.status_code == 429 else "rejected"
                    )
                    error = f"rpc_http_status_{response.status_code}"
                else:
                    payload = response.json()
                    if not isinstance(payload, dict) or payload.get("id") != signature:
                        status = "rejected"
                        error = "rpc_response_id_mismatch"
                    elif payload.get("result") is None:
                        error = "rpc_transaction_not_available"
                    elif payload.get("error") is not None:
                        error = "rpc_transaction_error"
                    else:
                        block_time, verification_error = (
                            self._verified_creation_time(
                                mint, signature, payload["result"]
                            )
                        )
                        if verification_error is None:
                            status = "verified"
                            evidence.update(
                                signature_match=True,
                                mint_in_account_keys=True,
                                mint_initialization_instruction=True,
                                transaction_success=True,
                            )
                        else:
                            status = "rejected"
                            error = verification_error
                    self._rate_limit_streak = 0
            except Exception as exc:
                error = f"rpc_request_failed_{type(exc).__name__}"

            if status == "retryable":
                if attempt_count >= MINT_CREATION_MAX_ATTEMPTS:
                    status = "rejected"
                    error = f"retry_limit_reached:{error or 'unknown_rpc_failure'}"
                    next_attempt_at = None
                else:
                    delay = retry_after or min(
                        300,
                        MINT_CREATION_RETRY_BASE_SECONDS
                        * 2 ** (attempt_count - 1),
                    )
                    next_attempt_at = (
                        datetime.now(timezone.utc)
                        + timedelta(seconds=delay)
                    ).isoformat()
            else:
                next_attempt_at = None
            self._persist_mint_creation_observation(
                mint, signature, observed_at, block_time, status,
                attempt_count, next_attempt_at, error, evidence,
            )
            if status == "verified":
                verified += 1
            else:
                failed += 1
                LOGGER.warning(
                    "token creation time lookup unresolved mint=%s "
                    "status=%s reason=%s",
                    mint, status, error,
                )
            if rate_limited:
                break
        return {
            "attempted": attempted,
            "verified": verified,
            "failed": failed,
        }

    def _run(self):
        while not self.stop_event.is_set():
            try:
                result = self.collect_once()
                creation_result = self.collect_mint_creation_once()
                if result["attempted"]:
                    LOGGER.info(
                        "mint authority refresh complete attempted=%s verified=%s failed=%s",
                        result["attempted"], result["verified"], result["failed"],
                    )
                if creation_result["attempted"]:
                    LOGGER.info(
                        "mint creation time refresh complete attempted=%s "
                        "verified=%s failed=%s",
                        creation_result["attempted"],
                        creation_result["verified"],
                        creation_result["failed"],
                    )
            except Exception:
                LOGGER.exception("mint authority refresh pass failed")
            self.stop_event.wait(max(
                AUTHORITY_REFRESH_INTERVAL_SECONDS,
                self._cooldown_until - time.monotonic(),
            ))

    def close(self):
        self._closed = True
        if self._thread is not None and self._thread.is_alive():
            self.stop_event.set()
            self._thread.join(timeout=15)
        stopped = self._thread is None or not self._thread.is_alive()
        if self._owns_client:
            self._client.close()
        return stopped
def rugcheck_authority_evidence(report, requested_mint, source_timestamp, observed_at):
    """Normalize RugCheck's values as provider reports, never as chain proof."""
    evidence = {
        "source": "rugcheck_full_report",
        "source_kind": "provider_reported",
        "requested_mint": requested_mint,
        "report_mint": report.get("mint") if isinstance(report, dict) else None,
        "source_timestamp": source_timestamp,
        "observed_at": observed_at,
        "verification_status": "provider_reported_not_on_chain_verified",
        "parse_status": "invalid_payload",
        "reported_token_program": None,
        "mint_authority": {"status": "unknown", "address": None},
        "freeze_authority": {"status": "unknown", "address": None},
    }
    if not isinstance(report, dict):
        return evidence
    if report.get("mint") != requested_mint:
        evidence["parse_status"] = "report_mint_missing_or_mismatched"
        return evidence
    token_program = report.get("tokenProgram")
    if isinstance(token_program, str):
        evidence["reported_token_program"] = token_program
    token_data = report.get("token")
    token_data = token_data if isinstance(token_data, dict) else {}
    for field, output in (
        ("mintAuthority", "mint_authority"),
        ("freezeAuthority", "freeze_authority"),
    ):
        nested_value_present = field in token_data
        if not nested_value_present and field not in report:
            continue
        value = token_data[field] if nested_value_present else report[field]
        if value is None:
            if nested_value_present:
                evidence[output] = {
                    "status": "provider_reported_absent",
                    "address": None,
                }
            else:
                evidence[output] = {
                    "status": "unknown",
                    "address": None,
                    "parse_status": "null_value_semantics_unverified",
                }
        elif is_solana_public_key(value):
            evidence[output] = {
                "status": "provider_reported_present",
                "address": value,
            }
        else:
            evidence[output] = {
                "status": "unknown",
                "address": None,
                "raw_value": value,
                "parse_status": "invalid_authority_address",
            }
    evidence["parse_status"] = (
        "parsed_provider_fields_with_invalid_value"
        if any(
            isinstance(evidence.get(field), dict)
            and evidence[field].get("parse_status") == "invalid_authority_address"
            for field in ("mint_authority", "freeze_authority")
        )
        else "parsed_provider_fields_with_unknown_value"
        if any(
            isinstance(evidence.get(field), dict)
            and evidence[field].get("parse_status")
            == "null_value_semantics_unverified"
            for field in ("mint_authority", "freeze_authority")
        )
        else "parsed_provider_fields"
    )
    return evidence


def compare_authority_evidence(on_chain, provider_report):
    """Compare exact-mint point-in-time claims without choosing a source winner."""
    latest_on_chain = on_chain
    on_chain = _direct_claim_for_comparison(on_chain)
    comparison = {
        "comparison_status": "not_comparable",
        "source_kind": "cross_source_comparison",
        "on_chain_observed_at": (
            on_chain.get("observed_at") if isinstance(on_chain, dict) else None
        ),
        "on_chain_latest_attempt_observed_at": (
            latest_on_chain.get("observed_at")
            if isinstance(latest_on_chain, dict) else None
        ),
        "provider_observed_at": (
            provider_report.get("observed_at")
            if isinstance(provider_report, dict) else None
        ),
        "provider_source_timestamp": (
            provider_report.get("source_timestamp")
            if isinstance(provider_report, dict) else None
        ),
        "fields": {},
    }
    if (
        not isinstance(on_chain, dict)
        or not isinstance(provider_report, dict)
        or on_chain.get("source_kind") != "direct_on_chain_account"
        or on_chain.get("verification_status") != "verified_on_chain_at_observation"
        or provider_report.get("source_kind") != "provider_reported"
        or not isinstance(on_chain.get("mint"), str)
        or on_chain.get("mint") != provider_report.get("requested_mint")
        or on_chain.get("mint") != provider_report.get("report_mint")
        or provider_report.get("parse_status") not in {
            "parsed_provider_fields", "parsed_provider_fields_with_invalid_value",
            "parsed_provider_fields_with_unknown_value",
        }
    ):
        return comparison

    disagreements = []
    for field in ("mint_authority", "freeze_authority"):
        direct = on_chain.get(field)
        reported = provider_report.get(field)
        if not isinstance(direct, dict) or not isinstance(reported, dict):
            continue
        direct_status = direct.get("status")
        reported_status = reported.get("status")
        direct_known = direct_status in {"present", "absent"}
        reported_known = reported_status in {
            "provider_reported_present", "provider_reported_absent"
        }
        if not direct_known or not reported_known:
            continue
        direct_value = (
            direct_status,
            direct.get("address") if direct_status == "present" else None,
        )
        reported_value = (
            "present" if reported_status == "provider_reported_present" else "absent",
            reported.get("address") if reported_status == "provider_reported_present" else None,
        )
        status = "consistent_reported_value" if direct_value == reported_value else "disagreement"
        comparison["fields"][field] = {
            "status": status,
            "on_chain": direct_value,
            "provider_reported": reported_value,
        }
        if status == "disagreement":
            disagreements.append(field)
    if (
        on_chain.get("token_program") in TOKEN_PROGRAMS
        and provider_report.get("reported_token_program") in TOKEN_PROGRAMS
    ):
        direct_program = on_chain["token_program"]
        reported_program = provider_report["reported_token_program"]
        comparison["fields"]["token_program"] = {
            "status": (
                "consistent_reported_value"
                if direct_program == reported_program else "disagreement"
            ),
            "on_chain": direct_program,
            "provider_reported": reported_program,
        }
        if direct_program != reported_program:
            disagreements.append("token_program")
    if disagreements:
        comparison["comparison_status"] = "source_disagreement_unresolved"
        comparison["disagreement_fields"] = disagreements
    elif comparison["fields"]:
        comparison["comparison_status"] = "reported_values_agree_at_observations"
    comparison["resolution_policy"] = (
        "No source priority is applied. Disagreements remain unresolved; "
        "provider claims do not override direct account evidence and direct "
        "evidence does not erase the provider claim."
    )
    comparison["temporal_scope"] = (
        "point_in_time_observations; source timestamp semantics and a maximum "
        "comparison age are not established"
    )
    return comparison


def _parse_evidence_json(value):
    try:
        parsed = json.loads(value) if isinstance(value, str) else None
    except (TypeError, ValueError):
        return None
    return parsed if isinstance(parsed, dict) else None


def _parse_aware_utc(value):
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str) and value.strip():
        try:
            parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
    else:
        return None
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        return None
    return parsed.astimezone(timezone.utc)


def authority_freshness_status(
    observed_at,
    as_of,
    max_age_seconds=AUTHORITY_MAX_AGE_SECONDS,
):
    """Classify evidence age independently from its validity and state."""
    observed = _parse_aware_utc(observed_at)
    if observed is None:
        return "missing_timestamp" if observed_at is None else "invalid_timestamp"
    cutoff = _parse_aware_utc(as_of)
    if cutoff is None:
        return "missing_as_of_timestamp" if as_of is None else "invalid_as_of_timestamp"
    age_seconds = (cutoff - observed).total_seconds()
    if age_seconds < 0:
        return "future_timestamp"
    return "fresh" if age_seconds <= max_age_seconds else "stale"


def _verified_direct_observation(observation):
    return (
        isinstance(observation, dict)
        and observation.get("source") == "direct_rpc_getAccountInfo"
        and observation.get("source_kind") == "direct_on_chain_account"
        and observation.get("verification_status")
        == "verified_on_chain_at_observation"
        and observation.get("parse_status") == "verified"
    )


def _direct_claim_for_comparison(observation):
    if _verified_direct_observation(observation):
        return observation
    if isinstance(observation, dict):
        successful = observation.get("last_successful_observation")
        if _verified_direct_observation(successful):
            return successful
    return observation


def normalize_stored_authority_comparison(comparison):
    """Do not trust legacy comparisons that treated provider null as absence."""
    if not isinstance(comparison, dict):
        return comparison
    normalized = dict(comparison)
    fields = dict(normalized.get("fields", {}))
    invalidated = []
    for field, value in fields.items():
        if not isinstance(value, dict):
            continue
        provider_value = value.get("provider_reported")
        if (
            isinstance(provider_value, (list, tuple))
            and provider_value
            and provider_value[0] == "absent"
        ):
            fields[field] = {
                **value,
                "status": "unverified_legacy_null_absence",
            }
            invalidated.append(field)
    normalized["fields"] = fields
    disagreements = set(normalized.get("disagreement_fields", []))
    disagreements.difference_update(invalidated)
    normalized["disagreement_fields"] = sorted(disagreements)
    if invalidated:
        normalized["invalidated_legacy_null_absence_fields"] = sorted(invalidated)
    if (
        normalized.get("comparison_status") == "source_disagreement_unresolved"
        and not disagreements
    ):
        normalized["comparison_status"] = "not_comparable"
    history = normalized.get("historical_unresolved_conflicts")
    if isinstance(history, list):
        normalized["historical_unresolved_conflicts"] = [
            normalize_stored_authority_comparison(item)
            for item in history
        ]
    return normalized


def _authority_claim_from_row(row):
    return {
        "mint": row[0],
        "source": row[1],
        "source_kind": "direct_on_chain_account",
        "observed_at": row[2],
        "slot": row[3],
        "account_owner_program": row[4],
        "token_program": row[5],
        "mint_authority": {"status": row[7], "address": row[6]},
        "freeze_authority": {"status": row[9], "address": row[8]},
        "verification_status": row[10],
        "parse_status": row[11],
        "error": row[12],
    }


def _extension_observation_is_usable(evidence, expected_mint=None):
    if not isinstance(evidence, dict):
        return False
    if expected_mint is not None and evidence.get("mint") != expected_mint:
        return False
    owner = evidence.get("account_owner_program")
    owner_matches = owner == TOKEN_2022_PROGRAM_ID or (
        owner == TOKEN_PROGRAM_ID
        and evidence.get("verification_status") == "not_applicable"
    )
    return (
        evidence.get("source_kind") == "direct_on_chain_account"
        and owner_matches
        and _valid_slot(evidence.get("slot"))
        and evidence.get("verification_status") in {
            "verified", "partially_verified", "not_applicable"
        }
        and evidence.get("parse_status") in {
            "verified", "partially_verified", "not_applicable"
        }
        and isinstance(evidence.get("fields"), dict)
    )


def _extension_observation_signature(evidence):
    fields = evidence.get("fields", {}) if isinstance(evidence, dict) else {}
    return {
        name: (field.get("status"), field.get("address"))
        for name, field in fields.items()
        if isinstance(field, dict)
        and field.get("status") in {"present", "absent", "not_applicable"}
    }


def _resolve_extension_authorities(on_chain, as_of, max_age_seconds):
    expected_mint = on_chain.get("mint") if isinstance(on_chain, dict) else None
    latest = (
        on_chain.get("extension_authorities_latest_attempt")
        if isinstance(on_chain, dict) else None
    )
    successful = (
        on_chain.get("extension_authorities_last_successful")
        if isinstance(on_chain, dict) else None
    )
    if isinstance(on_chain, dict) and "extension_authorities" in on_chain:
        latest = latest or on_chain.get("extension_authorities")
        if successful is None and _extension_observation_is_usable(latest, expected_mint):
            successful = latest
    if not _extension_observation_is_usable(successful, expected_mint):
        freshness = "no_verified_observation"
        source = None
    else:
        source = successful
        freshness = authority_freshness_status(
            source.get("observed_at"), as_of, max_age_seconds
        )
    conflicts = {}
    same_slot = (
        on_chain.get("extension_authorities_same_slot_observations", [])
        if isinstance(on_chain, dict) else []
    )
    same_slot_complete = (
        on_chain.get("extension_authorities_same_slot_observations_complete", True)
        if isinstance(on_chain, dict) else True
    )
    history_search_truncated = (
        on_chain.get("extension_authority_history_search_truncated", False)
        if isinstance(on_chain, dict) else False
    )
    if source is not None:
        expected = _extension_observation_signature(source)
        for other in same_slot:
            if not _extension_observation_is_usable(other, expected_mint):
                continue
            if other.get("slot") != source.get("slot"):
                continue
            actual = _extension_observation_signature(other)
            # A partial parse can omit one field. Missing/invalid evidence is
            # not contradictory evidence; compare only mutually validated fields.
            for field in expected.keys() & actual.keys():
                if expected.get(field) != actual.get(field):
                    conflicts[field] = [
                        {
                            "slot": source.get("slot"),
                            "observed_at": source.get("observed_at"),
                            "state": expected.get(field),
                        },
                        {
                            "slot": other.get("slot"),
                            "observed_at": other.get("observed_at"),
                            "state": actual.get(field),
                        },
                    ]
    resolved_fields = {}
    source_fields = source.get("fields", {}) if isinstance(source, dict) else {}
    latest_fields = latest.get("fields", {}) if isinstance(latest, dict) else {}
    all_names = set(source_fields)
    all_names.update(conflicts)
    if isinstance(latest, dict) and isinstance(latest.get("fields"), dict):
        all_names.update(latest["fields"])
    for name in sorted(all_names):
        claim = source_fields.get(name) if isinstance(source_fields, dict) else None
        if claim is None and isinstance(latest_fields, dict):
            latest_claim = latest_fields.get(name)
            if (
                isinstance(latest_claim, dict)
                and latest_claim.get("status") in {"invalid", "unsupported"}
            ):
                claim = latest_claim
        state = claim.get("status") if isinstance(claim, dict) else "unknown"
        if name in conflicts:
            status = current_status = "conflicting"
        elif state in {"present", "absent", "not_applicable"}:
            status = state
            current_status = (
                state if freshness == "fresh" and same_slot_complete else "unknown"
            )
        elif state in {"invalid", "unsupported"}:
            status = current_status = state
        else:
            status = current_status = "unknown"
        resolved_fields[name] = {
            "status": status,
            "current_status": current_status,
            "address": claim.get("address") if status == "present" else None,
            "role": claim.get("role") if isinstance(claim, dict) else None,
            "freshness_status": freshness,
            "observation": source,
            "conflicting_observations": conflicts.get(name, []),
        }
    coverage_status = source.get("coverage_status") if isinstance(source, dict) else (
        latest.get("coverage_status") if isinstance(latest, dict) else "unknown"
    )
    if history_search_truncated:
        coverage_status = "extension_history_search_truncated"
    elif not same_slot_complete:
        coverage_status = "same_slot_conflict_check_truncated"
    return {
        "source_kind": "direct_on_chain_token_2022_extensions",
        "mint": source.get("mint") if isinstance(source, dict) else (
            latest.get("mint") if isinstance(latest, dict) else None
        ),
        "account_owner_program": source.get("account_owner_program")
        if isinstance(source, dict) else None,
        "observed_at": source.get("observed_at") if isinstance(source, dict) else None,
        "provider_timestamp": source.get("provider_timestamp")
        if isinstance(source, dict) else None,
        "slot": source.get("slot") if isinstance(source, dict) else None,
        "max_age_seconds": max_age_seconds,
        "freshness_status": freshness,
        "coverage_status": coverage_status,
        "same_slot_conflict_check_complete": same_slot_complete,
        "history_search_truncated": history_search_truncated,
        "verification_status": source.get("verification_status")
        if isinstance(source, dict) else "unverified",
        "parse_status": source.get("parse_status")
        if isinstance(source, dict) else (
            latest.get("parse_status") if isinstance(latest, dict) else "not_observed"
        ),
        "fields": resolved_fields,
        "latest_attempt": latest,
        "last_successful_observation": source,
    }


def latest_authority_claims(connection, mint, as_of=None):
    """Read the latest exact-mint direct on-chain and RugCheck claims."""
    direct = None
    table = connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' "
        "AND name='mint_authority_observations'"
    ).fetchone()
    if table:
        sql = """SELECT mint,source,observed_at,slot,account_owner_program,
                        token_program,mint_authority_address,mint_authority_status,
                        freeze_authority_address,freeze_authority_status,
                        verification_status,parse_status,error,evidence_json
                 FROM mint_authority_observations WHERE mint=?"""
        parameters = [mint]
        if as_of is not None:
            sql += " AND datetime(observed_at)<=datetime(?)"
            parameters.append(as_of)
        sql += " ORDER BY datetime(observed_at) DESC,id DESC LIMIT 1"
        row = connection.execute(sql, parameters).fetchone()
        if row is not None:
            direct = _authority_claim_from_row(row)
            latest_evidence = _parse_evidence_json(row[13]) or {}
            direct["extension_authorities_latest_attempt"] = latest_evidence.get(
                "extension_authorities"
            )
            direct["source_comparison"] = normalize_stored_authority_comparison(
                latest_evidence.get("source_comparison")
            )
            success_sql = """SELECT mint,source,observed_at,slot,
                    account_owner_program,token_program,mint_authority_address,
                    mint_authority_status,freeze_authority_address,
                    freeze_authority_status,verification_status,parse_status,
                    error,evidence_json
                FROM mint_authority_observations
                WHERE mint=? AND verification_status='verified_on_chain_at_observation'
                  AND parse_status='verified'
                  AND mint_authority_status IN ('present','absent')
                  AND freeze_authority_status IN ('present','absent')"""
            success_parameters = [mint]
            if as_of is not None:
                success_sql += " AND datetime(observed_at)<=datetime(?)"
                success_parameters.append(as_of)
            success_sql += " ORDER BY datetime(observed_at) DESC,id DESC LIMIT 1"
            success_row = connection.execute(
                success_sql, success_parameters
            ).fetchone()
            if success_row is not None:
                direct["last_successful_observation"] = _authority_claim_from_row(
                    success_row
                )
            extension_sql = """SELECT slot,observed_at,evidence_json
                FROM mint_authority_observations WHERE mint=?"""
            extension_parameters = [mint]
            if as_of is not None:
                extension_sql += " AND datetime(observed_at)<=datetime(?)"
                extension_parameters.append(as_of)
            extension_sql += (
                " ORDER BY datetime(observed_at) DESC,id DESC LIMIT ?"
            )
            extension_parameters.append(MAX_EXTENSION_AUTHORITY_ROWS_TO_SCAN)
            extension_cursor = connection.execute(extension_sql, extension_parameters)
            latest_extension = None
            last_successful_extension = None
            extension_rows_scanned = 0
            for extension_row in extension_cursor:
                extension_rows_scanned += 1
                stored = _parse_evidence_json(extension_row[2]) or {}
                extension = stored.get("extension_authorities")
                if latest_extension is None and extension is not None:
                    latest_extension = extension
                if _extension_observation_is_usable(extension, mint):
                    last_successful_extension = extension
                    break
            if latest_extension is not None:
                direct["extension_authorities_latest_attempt"] = latest_extension
            direct["extension_authority_history_search_truncated"] = (
                last_successful_extension is None
                and extension_rows_scanned >= MAX_EXTENSION_AUTHORITY_ROWS_TO_SCAN
            )
            if last_successful_extension is not None:
                direct["extension_authorities_last_successful"] = last_successful_extension
                last_success_slot = last_successful_extension.get("slot")
                same_slot_sql = """SELECT evidence_json
                    FROM mint_authority_observations
                    WHERE mint=? AND slot=?"""
                same_slot_parameters = [mint, last_success_slot]
                if as_of is not None:
                    same_slot_sql += " AND datetime(observed_at)<=datetime(?)"
                    same_slot_parameters.append(as_of)
                same_slot_sql += " LIMIT ?"
                same_slot_parameters.append(MAX_EXTENSION_AUTHORITY_ROWS_TO_SCAN + 1)
                same_slot_rows = connection.execute(
                    same_slot_sql, same_slot_parameters
                ).fetchall()
                direct["extension_authorities_same_slot_observations_complete"] = (
                    len(same_slot_rows) <= MAX_EXTENSION_AUTHORITY_ROWS_TO_SCAN
                )
                direct["extension_authorities_same_slot_observations"] = []
                for same_slot_row in same_slot_rows[:MAX_EXTENSION_AUTHORITY_ROWS_TO_SCAN]:
                    same_stored = _parse_evidence_json(same_slot_row[0]) or {}
                    same_extension = same_stored.get("extension_authorities")
                    if _extension_observation_is_usable(same_extension, mint):
                        direct["extension_authorities_same_slot_observations"].append(
                            same_extension
                        )

    provider = None
    columns = {
        row[1] for row in connection.execute(
            "PRAGMA table_info(security_observations)"
        )
    }
    if {"mint", "observed_at", "http_status", "report_parse_status",
        "report_json", "authority_evidence_json"}.issubset(columns):
        semantic_filter = (
            " AND so.report_semantic_status IN ('valid','partial')"
            if "report_semantic_status" in columns else ""
        )
        timestamp_filter = (
            " AND so.report_freshness_status NOT IN ('invalid','future')"
            if "report_freshness_status" in columns else ""
        )
        sql = """SELECT so.authority_evidence_json
                 FROM security_observations AS so
                 JOIN snapshots AS s ON s.id=so.snapshot_id
                 WHERE so.mint=? AND so.http_status=200
                   AND so.report_parse_status='valid' AND so.report_json IS NOT NULL
                   AND so.authority_evidence_json IS NOT NULL""" + semantic_filter + timestamp_filter
        parameters = [mint]
        if as_of is not None:
            sql += " AND datetime(so.observed_at)<=datetime(?) " \
                   "AND datetime(s.ts)<=datetime(?)"
            parameters.extend((as_of, as_of))
        sql += " ORDER BY datetime(so.observed_at) DESC,so.id DESC LIMIT 1"
        row = connection.execute(sql, parameters).fetchone()
        if row is not None:
            provider = _parse_evidence_json(row[0])
            if isinstance(provider, dict):
                for field in ("mint_authority", "freeze_authority"):
                    claim = provider.get(field)
                    if (
                        isinstance(claim, dict)
                        and claim.get("status") == "provider_reported_absent"
                    ):
                        provider[field] = {
                            "status": "unknown",
                            "address": None,
                            "parse_status": "legacy_null_semantics_unverified",
                        }
                if any(
                    isinstance(provider.get(field), dict)
                    and provider[field].get("parse_status")
                    == "legacy_null_semantics_unverified"
                    for field in ("mint_authority", "freeze_authority")
                ):
                    provider["parse_status"] = (
                        "legacy_null_semantics_unverified"
                    )
    return direct, provider


def resolve_authority_evidence(
    on_chain,
    provider_report,
    comparison=None,
    as_of=None,
    max_age_seconds=AUTHORITY_MAX_AGE_SECONDS,
):
    """Resolve validity/state and report source freshness as separate values."""
    comparison = comparison or compare_authority_evidence(on_chain, provider_report)
    latest_attempt = on_chain if isinstance(on_chain, dict) else None
    direct = _direct_claim_for_comparison(on_chain)
    direct_valid = _verified_direct_observation(direct)
    direct_freshness = (
        authority_freshness_status(
            direct.get("observed_at"), as_of, max_age_seconds
        )
        if direct_valid else "no_verified_observation"
    )
    provider_valid = (
        isinstance(provider_report, dict)
        and provider_report.get("source_kind") == "provider_reported"
        and provider_report.get("requested_mint") == provider_report.get("report_mint")
        and provider_report.get("parse_status") in {
            "parsed_provider_fields",
            "parsed_provider_fields_with_invalid_value",
            "parsed_provider_fields_with_unknown_value",
        }
    )
    provider_freshness = (
        authority_freshness_status(
            provider_report.get("observed_at"), as_of, max_age_seconds
        )
        if provider_valid else "no_valid_provider_observation"
    )
    result = {
        "source_kind": "authority_evidence_resolution",
        "comparison_status": comparison.get("comparison_status", "not_comparable"),
        "comparison": comparison,
        "as_of": as_of,
        "max_age_seconds": max_age_seconds,
        "freshness_status": direct_freshness,
        "source_freshness": {
            "direct_on_chain": direct_freshness,
            "rugcheck": provider_freshness,
        },
        "fields": {},
        "token_2022_extensions": _resolve_extension_authorities(
            on_chain, as_of, max_age_seconds
        ),
    }
    for field in ("mint_authority", "freeze_authority"):
        direct_field = direct.get(field) if isinstance(direct, dict) else None
        reported = (
            provider_report.get(field) if isinstance(provider_report, dict) else None
        )
        comparison_field = comparison.get("fields", {}).get(field, {})
        conflicted = (
            comparison_field.get("status") == "disagreement"
            or (
                comparison.get("comparison_status")
                == "source_disagreement_unresolved"
                and (
                    field in comparison.get("disagreement_fields", [])
                    or "token_program" in comparison.get("disagreement_fields", [])
                )
            )
        )
        if conflicted:
            status, address = "conflicting", None
        elif direct_valid and isinstance(direct_field, dict) and direct_field.get(
            "status"
        ) in {"present", "absent"}:
            status = direct_field["status"]
            address = direct_field.get("address") if status == "present" else None
        else:
            latest_parse_status = (
                latest_attempt.get("parse_status")
                if isinstance(latest_attempt, dict) else None
            )
            provider_parse_status = (
                provider_report.get("parse_status")
                if isinstance(provider_report, dict) else None
            )
            provider_field_status = (
                reported.get("parse_status") if isinstance(reported, dict) else None
            )
            if latest_parse_status == "unsupported_program_owner":
                status = "unsupported"
            elif (
                isinstance(latest_parse_status, str)
                and latest_parse_status.startswith("invalid")
            ) or provider_parse_status in {
                "invalid_payload", "report_mint_missing_or_mismatched"
            } or provider_field_status == "invalid_authority_address":
                status = "invalid"
            else:
                status = "unknown"
            address = None
        current_status = (
            "conflicting" if status == "conflicting"
            else status if status in {"present", "absent"}
            and direct_freshness == "fresh"
            else "unknown"
        )
        result["fields"][field] = {
            "status": status,
            "current_status": current_status,
            "freshness_status": direct_freshness,
            "provider_freshness_status": provider_freshness,
            "address": address,
            "direct_claim": direct,
            "latest_direct_attempt": (
                {
                    "observed_at": latest_attempt.get("observed_at"),
                    "freshness_status": authority_freshness_status(
                        latest_attempt.get("observed_at"),
                        as_of,
                        max_age_seconds,
                    ),
                    "slot": latest_attempt.get("slot"),
                    "verification_status": latest_attempt.get(
                        "verification_status"
                    ),
                    "parse_status": latest_attempt.get("parse_status"),
                    "error": latest_attempt.get("error"),
                }
                if latest_attempt is not None else None
            ),
            "rugcheck_claim": reported,
            "comparison_status": comparison_field.get("status", "not_comparable"),
            "direct_parse_status": (
                direct.get("parse_status") if isinstance(direct, dict) else None
            ),
            "provider_parse_status": (
                provider_report.get("parse_status")
                if isinstance(provider_report, dict) else None
            ),
        }
    return result


def reconcile_authority_observations(connection, mint):
    """Persist a derived comparison when either source arrives; retain conflicts."""
    direct, provider = latest_authority_claims(connection, mint)
    if direct is None:
        return None
    comparison = compare_authority_evidence(direct, provider)
    conflict_rows = connection.execute(
        """SELECT id,evidence_json FROM mint_authority_observations
        WHERE mint=? ORDER BY datetime(observed_at) DESC,id DESC""",
        (mint,),
    ).fetchall()
    latest_row = connection.execute(
        """SELECT id,evidence_json FROM mint_authority_observations
        WHERE mint=? ORDER BY datetime(observed_at) DESC,id DESC LIMIT 1""",
        (mint,),
    ).fetchone()
    historical_conflicts = []
    for row in conflict_rows:
        if latest_row is not None and row[0] == latest_row[0]:
            continue
        evidence = _parse_evidence_json(row[1])
        previous = normalize_stored_authority_comparison(
            evidence.get("source_comparison") if evidence else None
        )
        if (
            isinstance(previous, dict)
            and previous.get("comparison_status") == "source_disagreement_unresolved"
        ):
            historical_conflicts.append(previous)
    if historical_conflicts:
        comparison["comparison_status"] = "source_disagreement_unresolved"
        comparison["historical_unresolved_conflicts"] = historical_conflicts
        comparison["disagreement_fields"] = sorted({
            field
            for previous in historical_conflicts
            for field in previous.get("disagreement_fields", [])
        })
    row = connection.execute(
        """SELECT id,evidence_json FROM mint_authority_observations
        WHERE mint=? ORDER BY datetime(observed_at) DESC,id DESC LIMIT 1""",
        (mint,),
    ).fetchone()
    if row is not None:
        evidence = _parse_evidence_json(row[1]) or {}
        evidence["source_comparison"] = comparison
        run_write_transaction(
            connection,
            "reconcile_mint_authority_observation",
            lambda: connection.execute(
                "UPDATE mint_authority_observations SET evidence_json=? WHERE id=?",
                (
                    json.dumps(
                        evidence, ensure_ascii=False, separators=(",", ":")
                    ),
                    row[0],
                ),
            ),
            component="mint_authority",
        )
    return comparison
