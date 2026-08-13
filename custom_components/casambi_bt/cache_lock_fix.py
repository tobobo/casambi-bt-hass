"""Stop CasambiBt's global cache lock from leaking on cancellation.

``CasambiBt.Cache.__aenter__`` acquires a *module-global* ``asyncio.Lock`` and
then awaits ``_ensureCacheValid()`` / ``cacheDir.exists()``. Those are
cancellation points, and its cleanup handler catches ``Exception`` -- but
``asyncio.CancelledError`` derives from ``BaseException``, so it does not run
and ``__aexit__`` is never reached.

We wrap ``connect()`` in ``asyncio.timeout(30)``, so one slow BLE connect is
enough to leak that lock. Because it is module-global, it then stays held for
the lifetime of the Home Assistant process: every later cache access blocks
forever, including from the fresh ``Casambi`` object that ``try_reconnect``
builds, and including after a config-entry reload. Only restarting Home
Assistant recovers it. Observed as ~90s of reconnect attempts, each failing
with ``Timed out connecting to Casambi``, repeating indefinitely.

Fixed upstream in lkempf/casambi-bt#72. This shim makes the running install
safe regardless of which library version is present; once the upstream fix is
in, the guard here simply never fires.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
from importlib.metadata import PackageNotFoundError, version as pkg_version
from typing import Any, Final

from CasambiBt import _cache

_LOGGER: Final = logging.getLogger(__name__)

_PATCHED_FLAG: Final = "_casambi_bt_hass_lock_leak_patched"


def describe() -> tuple[bool, str]:
    """Return (library already handles cancellation, library version).

    Reads the library source and its package metadata, so this touches the
    filesystem -- run it in an executor, not on the event loop.
    """
    try:
        handled = "except BaseException" in inspect.getsource(_cache.Cache.__aenter__)
    except (OSError, TypeError):
        # No source (compiled/zipped install): assume the guard is still needed.
        handled = False

    try:
        version = pkg_version("casambi-bt")
    except PackageNotFoundError:
        version = "unknown"

    return handled, version


class _OwnerTrackingLock(asyncio.Lock):
    """An asyncio.Lock that remembers which task holds it.

    asyncio.Lock has no owner concept, so without this we cannot tell "the
    cancelled task leaked the lock" apart from "another task legitimately holds
    it" -- and releasing someone else's lock would be worse than the bug.
    """

    def __init__(self) -> None:
        super().__init__()
        self.owner: asyncio.Task[Any] | None = None

    async def acquire(self) -> bool:
        acquired = await super().acquire()
        self.owner = asyncio.current_task()
        return acquired

    def release(self) -> None:
        self.owner = None
        super().release()


def apply(description: tuple[bool, str]) -> None:
    """Install the guard. Safe to call repeatedly.

    Takes the result of describe() so the caller can compute it off the loop.
    """
    if getattr(_cache, _PATCHED_FLAG, False):
        return

    handled, lib_version = description

    # Say so out loud: an active workaround for someone else's bug should not be
    # invisible, and this line is the only way to confirm from the log that the
    # guard is actually running.
    if handled:
        _LOGGER.info(
            "casambi-bt %s releases the cache lock on cancellation; "
            "installing the guard anyway as a no-op.",
            lib_version,
        )
    else:
        _LOGGER.warning(
            "casambi-bt %s leaks its global cache lock when a connect is "
            "cancelled, which wedges every later reconnect until Home Assistant "
            "restarts. Installing guard (lkempf/casambi-bt#72).",
            lib_version,
        )

    if _cache._cacheLock.locked():  # noqa: SLF001
        # Nothing legitimate holds this at setup time, so this is a lock already
        # leaked by a pre-patch cancellation. Swapping in a fresh lock is what
        # an HA restart would have achieved, without the restart.
        _LOGGER.warning("Discarding a leaked CasambiBt cache lock.")

    _cache._cacheLock = _OwnerTrackingLock()  # noqa: SLF001

    original_aenter = _cache.Cache.__aenter__

    async def _guarded_aenter(self: _cache.Cache) -> Any:
        try:
            return await original_aenter(self)
        except BaseException:
            # No await between the failure and here, so no other task can have
            # taken the lock in the meantime: if we still own it, it leaked.
            lock = _cache._cacheLock  # noqa: SLF001
            if lock.locked() and getattr(lock, "owner", None) is asyncio.current_task():
                _LOGGER.debug("Releasing cache lock leaked by a cancelled __aenter__.")
                lock.release()
            raise

    _cache.Cache.__aenter__ = _guarded_aenter  # type: ignore[method-assign]
    setattr(_cache, _PATCHED_FLAG, True)
