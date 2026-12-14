"""Redis-style glob matching on bytes, used by KEYS.

Supported syntax (same rules as Redis' ``stringmatchlen``):

* ``*``       any sequence of bytes, including none
* ``?``       exactly one byte
* ``[abc]``   one of the listed bytes
* ``[^abc]``  any byte except the listed ones
* ``[a-z]``   a byte in the range (reversed ranges such as ``[z-a]`` work too)
* ``\\x``      the byte ``x`` literally (also inside brackets)

``fnmatch`` is not used because its rules differ (it uses ``!`` for negation,
has no backslash escape and may normalise case on some platforms).
"""

from __future__ import annotations

__all__ = ["glob_match"]

_STAR = 0x2A  # *
_QUESTION = 0x3F  # ?
_LBRACKET = 0x5B  # [
_RBRACKET = 0x5D  # ]
_CARET = 0x5E  # ^
_BACKSLASH = 0x5C  # \
_DASH = 0x2D  # -


def glob_match(pattern: bytes, string: bytes) -> bool:
    """Return True if ``string`` matches the Redis glob ``pattern``."""
    if pattern == b"*":
        return True
    return _match(pattern, 0, string, 0, [False], 0)


def _match(p: bytes, pi: int, s: bytes, si: int, skip_longer: list[bool], nesting: int) -> bool:
    # Same protection against abusive patterns as Redis.
    if nesting > 1000:
        return False
    plen, slen = len(p), len(s)
    while pi < plen and si < slen:
        c = p[pi]
        if c == _STAR:
            while pi + 1 < plen and p[pi + 1] == _STAR:
                pi += 1
            if pi + 1 == plen:
                return True
            while si < slen:
                if _match(p, pi + 1, s, si, skip_longer, nesting + 1):
                    return True
                if skip_longer[0]:
                    return False
                si += 1
            # The rest of the pattern matched nowhere in the rest of the string,
            # so trying longer matches for an earlier '*' cannot help either.
            skip_longer[0] = True
            return False
        elif c == _QUESTION:
            si += 1
        elif c == _LBRACKET:
            pi += 1
            negate = pi < plen and p[pi] == _CARET
            if negate:
                pi += 1
            matched = False
            target = s[si]
            while True:
                if pi < plen and p[pi] == _BACKSLASH and plen - pi >= 2:
                    pi += 1
                    if p[pi] == target:
                        matched = True
                elif pi < plen and p[pi] == _RBRACKET:
                    break
                elif pi >= plen:
                    # Unterminated class: treat the end of the pattern as ']'.
                    pi -= 1
                    break
                elif plen - pi >= 3 and p[pi + 1] == _DASH:
                    start, end = p[pi], p[pi + 2]
                    if start > end:
                        start, end = end, start
                    pi += 2
                    if start <= target <= end:
                        matched = True
                elif p[pi] == target:
                    matched = True
                pi += 1
            if negate:
                matched = not matched
            if not matched:
                return False
            si += 1
        else:
            if c == _BACKSLASH and plen - pi >= 2:
                pi += 1
                c = p[pi]
            if c != s[si]:
                return False
            si += 1
        pi += 1
        if si == slen:
            while pi < plen and p[pi] == _STAR:
                pi += 1
            break
    return pi == plen and si == slen
