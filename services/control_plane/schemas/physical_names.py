"""Conservative collision keys for the compiler's ASCII PostgreSQL identifiers."""

# Noncanonical metadata may veto a grant, but cannot establish one. PostgreSQL's
# translate() uses the same two alphabets as the in-memory adapter.
NAME_FROM = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ" \t\r\n\f\v'
NAME_TO = "abcdefghijklmnopqrstuvwxyz"
_TRANSLATION = str.maketrans(
    {c: NAME_TO[i] if i < len(NAME_TO) else None for i, c in enumerate(NAME_FROM)}
)


def collision_key(name: str) -> str:
    return name.translate(_TRANSLATION)


# A managed live relation carries its immutable control-plane publication witness.
SHADOW_LIVE_PREFIX = "atlasdh:live:"
