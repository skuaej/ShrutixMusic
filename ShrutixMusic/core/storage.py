import asyncio
import errno
import gc
import os
import shutil
import sqlite3
import time

from ..logging import LOGGER

WORK_DIRS = ("downloads", "cache", "playback")
SESSION_FILES = ("ShrutixMusic.session",)
MEGABYTE = 1024 * 1024


def _int_env(name, default):
    try:
        return int(os.environ.get(name, default))
    except (TypeError, ValueError):
        return default


MIN_FREE_MB = _int_env("MIN_FREE_MB", 250)
MAX_CACHE_MB = _int_env("MAX_CACHE_MB", 350)
FILE_TTL_MIN = _int_env("FILE_TTL_MIN", 90)
JANITOR_INTERVAL = _int_env("JANITOR_INTERVAL", 30)
MAX_DISK_USAGE_PCT = float(os.environ.get("MAX_DISK_USAGE_PCT", "75"))
DISK_TRIM_TO_PCT = float(os.environ.get("DISK_TRIM_TO_PCT", "58"))
RECENT_GUARD = 180
RECENT_GUARD_AGGRESSIVE = 45


def disk_usage_pct(path="."):
    try:
        du = shutil.disk_usage(os.path.abspath(path))
        if du.total <= 0:
            return 0.0
        return ((du.total - du.free) / du.total) * 100.0
    except OSError:
        return 0.0


def free_bytes(path="."):
    try:
        return shutil.disk_usage(os.path.abspath(path)).free
    except OSError:
        return None


def is_enospc(exc):
    if isinstance(exc, OSError) and exc.errno in (errno.ENOSPC, errno.EDQUOT):
        return True
    return "disk is full" in str(exc).lower()


def _silent_remove(path):
    try:
        os.remove(path)
        return True
    except OSError:
        return False


def _inside_work_dirs(path):
    full = os.path.abspath(str(path))
    for name in WORK_DIRS:
        if full.startswith(os.path.abspath(name) + os.sep):
            return True
    return False


def discard_file(path):
    if not path:
        return False
    if not _inside_work_dirs(path):
        return False
    removed = _silent_remove(path)
    _silent_remove(f"{path}.temp")
    return removed


def _iter_files():
    for name in WORK_DIRS:
        base = os.path.abspath(name)
        if not os.path.isdir(base):
            continue
        for root, _dirs, files in os.walk(base):
            for file in files:
                full = os.path.join(root, file)
                try:
                    stat = os.stat(full)
                except OSError:
                    continue
                yield full, stat.st_size, stat.st_mtime


def protected_paths():
    keep = set()
    try:
        from config import autoclean
        from ShrutixMusic import misc

        for entry in list(autoclean):
            keep.add(os.path.abspath(str(entry)))
        dl_dir = os.path.abspath("downloads")
        for queue in list(getattr(misc, "db", {}).values()):
            for item in list(queue or []):
                for key in ("file", "speed_path"):
                    value = item.get(key)
                    if value:
                        keep.add(os.path.abspath(str(value)))
                vid = str(item.get("vidid") or "").strip()
                if vid and os.path.isdir(dl_dir):
                    for fn in os.listdir(dl_dir):
                        if fn.startswith(vid + ".") or fn.startswith(vid + "_"):
                            keep.add(os.path.abspath(os.path.join(dl_dir, fn)))
    except Exception as exc:
        LOGGER(__name__).warning("Could not read active queues: %s", exc)
    return keep


def cleanup(startup=False, aggressive=False):
    now = time.time()
    keep = set() if startup else protected_paths()
    used_pct = disk_usage_pct()
    high_disk = used_pct >= MAX_DISK_USAGE_PCT
    guard = 0 if (startup or high_disk) else (RECENT_GUARD_AGGRESSIVE if aggressive else RECENT_GUARD)
    ttl = 0 if (startup or aggressive or high_disk) else FILE_TTL_MIN * 60
    def _evict_key(entry):
        path, size, mtime = entry
        is_heavy = 0 if path.endswith((".mp4", ".mkv", ".webm", ".part", ".temp")) or "playback" in path else 1
        return (is_heavy, mtime, -size)

    entries = sorted(_iter_files(), key=_evict_key)
    removed = 0
    freed = 0
    candidates = []
    total = 0
    for path, size, mtime in entries:
        total += size
        if path in keep or now - mtime < guard:
            continue
        if now - mtime >= ttl:
            if _silent_remove(path):
                removed += 1
                freed += size
                total -= size
            continue
        candidates.append((path, size))
    limit = MAX_CACHE_MB * MEGABYTE
    floor = MIN_FREE_MB * MEGABYTE
    try:
        du = shutil.disk_usage(os.path.abspath("."))
        disk_total = du.total
        disk_free = du.free
    except OSError:
        disk_total = 0
        disk_free = None
    for path, size in candidates:
        over_cache = total > limit
        low_disk = disk_free is not None and disk_free + freed < floor
        cur_pct = (
            ((disk_total - (disk_free + freed)) / disk_total) * 100.0
            if (disk_total and disk_free is not None)
            else 0.0
        )
        over_pct = cur_pct > DISK_TRIM_TO_PCT and used_pct >= MAX_DISK_USAGE_PCT
        if not over_cache and not low_disk and not over_pct:
            break
        if _silent_remove(path):
            removed += 1
            freed += size
            total -= size
    if removed:
        gc.collect()
        LOGGER(__name__).info(
            "Storage cleanup removed %s file(s), freed %.1f MB (disk=%.1f%%)",
            removed,
            freed / MEGABYTE,
            disk_usage_pct(),
        )
    return removed, freed


def ensure_space(required=0):
    free = free_bytes()
    pct = disk_usage_pct()
    if free is not None and free >= MIN_FREE_MB * MEGABYTE + required and pct < MAX_DISK_USAGE_PCT:
        return True
    cleanup(aggressive=True)
    free = free_bytes()
    if free is None:
        return True
    return free >= required + (MIN_FREE_MB // 4) * MEGABYTE


def reclaim():
    return cleanup(aggressive=True)


def repair_sessions():
    for base in SESSION_FILES:
        path = os.path.abspath(base)
        if not os.path.isfile(path):
            continue
        healthy = False
        try:
            conn = sqlite3.connect(path, timeout=5)
            try:
                row = conn.execute("PRAGMA integrity_check").fetchone()
                healthy = bool(row) and row[0] == "ok"
            finally:
                conn.close()
        except sqlite3.Error:
            healthy = False
        if not healthy:
            for suffix in ("", "-journal", "-wal", "-shm"):
                _silent_remove(path + suffix)
            LOGGER(__name__).warning(
                "Session database %s was corrupted and has been reset.", base
            )


async def janitor():
    loop = asyncio.get_running_loop()
    while True:
        try:
            await asyncio.sleep(JANITOR_INTERVAL)
            await loop.run_in_executor(None, cleanup)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOGGER(__name__).warning("Storage janitor pass failed: %s", exc)
