"""Key expiry.

Lazy expiry: every key access goes through ``expire_if_needed`` first, so an
expired key is deleted the moment anyone looks at it and is never visible.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .storage import Keyspace

__all__ = ["expire_if_needed"]


def expire_if_needed(ks: Keyspace, key: bytes) -> bool:
    """Delete ``key`` if its TTL has passed. Returns True if it was deleted.

    While the AOF is being replayed (``ks.loading``) nothing is deleted: the
    log must be applied to the same state it was written against. Expired keys
    are purged once loading has finished.
    """
    when = ks.expires.get(key)
    if when is None or when > ks.now() or ks.loading:
        return False
    ks.remove(key)
    ks.expired_keys += 1
    return True
