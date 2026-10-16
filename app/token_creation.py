"""Solana token-program identifiers and public-key validation."""



TOKEN_PROGRAM_ID = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA"
TOKEN_2022_PROGRAM_ID = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb"


def is_solana_public_key(value):
    if not isinstance(value, str) or not value:
        return False
    alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
    try:
        number = 0
        for character in value:
            number = number * 58 + alphabet.index(character)
        decoded = number.to_bytes((number.bit_length() + 7) // 8, "big") if number else b""
    except (ValueError, OverflowError):
        return False
    decoded = b"\0" * (len(value) - len(value.lstrip("1"))) + decoded
    return len(decoded) == 32

