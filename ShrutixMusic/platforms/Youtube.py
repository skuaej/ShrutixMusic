import asyncio
import os
import re
from typing import Union
import yt_dlp
from pyrogram.enums import MessageEntityType
from pyrogram.types import Message
try:
    from py_yt import VideosSearch, Playlist
except ImportError:
    VideosSearch = None
    Playlist = None
import aiohttp

try:
    from ShrutixMusic.core.error_logger import remember_failure
except Exception:
    remember_failure = None

try:
    from dotenv import load_dotenv
    load_dotenv()
except Exception:
    pass

# =============================================================================
# API CONFIGURATION (.env-friendly)
# Set in .env or environment variables:
#   API_URL / API_KEY (or SHRUTI_API_URL / SHRUTI_API_KEY / API_TOKEN)
#   VC_VIDEO_QUALITY=240p (240p default for /vplay; 360p/480p also supported)
# =============================================================================
API_URL = (
    os.environ.get("API_URL")
    or os.environ.get("SHRUTI_API_URL")
    or "https://apis-vgdq.onrender.com"
).strip().rstrip("/")
API_KEY = (
    os.environ.get("API_KEY")
    or os.environ.get("SHRUTI_API_KEY")
    or os.environ.get("API_TOKEN")
    or ""
).strip()
VC_AUDIO_QUALITY = (os.environ.get("VC_AUDIO_QUALITY") or "low").strip().lower()
AUDIO_SOURCE_QUALITY = (os.environ.get("AUDIO_SOURCE_QUALITY") or "low").strip().lower()
VC_VIDEO_QUALITY = (os.environ.get("VC_VIDEO_QUALITY") or "240p").strip().lower()


def _api_headers() -> dict:
    """Attach optional API key headers only when API_KEY is configured."""
    return {"X-API-Key": API_KEY} if API_KEY else {}


def _with_api_key(params: dict) -> dict:
    """Attach api_key query param only when API_KEY is configured."""
    out = dict(params or {})
    if API_KEY and "api_key" not in out:
        out["api_key"] = API_KEY
    return out


def _extract_direct_url(data: dict) -> Union[str, None]:
    """Support third-party JSON APIs returning direct link/url/stream_url/download_url."""
    if not isinstance(data, dict):
        return None
    for key in ("stream_url", "download_url", "audio_url", "video_url", "link", "url", "direct_url"):
        val = data.get(key)
        if isinstance(val, str) and val.startswith(("http://", "https://")):
            return val
    for nested_key in ("result", "data"):
        nested = data.get(nested_key)
        if isinstance(nested, dict):
            found = _extract_direct_url(nested)
            if found:
                return found
    return None

DOWNLOAD_DIR = "downloads"
RETRYABLE_HTTP_STATUS = (408, 425, 429, 500, 502, 503, 504)
VIDEO_ID_RE = re.compile(r"(?:v=|youtu\.be/|shorts/|live/|embed/|v/)([a-zA-Z0-9_-]{11})")
YOUTUBE_URL_RE = re.compile(r"(?:youtube\.com|youtu\.be)")
_INFLIGHT_DOWNLOADS = {}
_INFLIGHT_LIVE = {}
_INFLIGHT_SEARCH = {}
_LIVE_URL_CACHE = {}
_SEARCH_CACHE = {}
_LIVE_URL_TTL = 600
_SEARCH_CACHE_TTL = 300
_HTTP_SESSIONS = {}
_SEARCH_SEMS = {}
_DOWNLOAD_SEMS = {}
_DISK_FILE_SEMS = {}
_KEEPALIVE_TASKS = {}
_SERVER_LOAD_LEVEL = "normal"
_VIDEOS_SEARCH_FAIL_UNTIL = 0.0


def _prune_ram_caches():
    try:
        now = asyncio.get_running_loop().time()
    except Exception:
        return
    for cache, ttl, cap in ((_LIVE_URL_CACHE, _LIVE_URL_TTL, 500), (_SEARCH_CACHE, _SEARCH_CACHE_TTL, 500)):
        for k in [k for k, (ts, _) in list(cache.items()) if now - ts >= ttl]:
            cache.pop(k, None)
        while len(cache) > cap:
            cache.pop(next(iter(cache)))


async def _render_keepalive_loop():
    """Keep Render API warm while bot runs so idle queries don't hit 60-90s cold starts."""
    while True:
        try:
            await asyncio.sleep(540)
            session = _get_http_session()
            async with session.get(f"{API_URL}/health", timeout=aiohttp.ClientTimeout(total=12)):
                pass
        except asyncio.CancelledError:
            raise
        except Exception:
            pass


def _ensure_keepalive_task():
    try:
        loop = asyncio.get_running_loop()
        key = id(loop)
        task = _KEEPALIVE_TASKS.get(key)
        if task is None or task.done():
            _KEEPALIVE_TASKS[key] = loop.create_task(_render_keepalive_loop())
    except Exception:
        pass


def _loop_sem(bucket: dict, limit: int) -> asyncio.Semaphore:
    loop = asyncio.get_running_loop()
    key = id(loop)
    sem = bucket.get(key)
    if sem is None:
        sem = asyncio.Semaphore(limit)
        bucket[key] = sem
    return sem


def _ensure_disk_space(required_bytes: int = 0):
    try:
        from ShrutixMusic.core.storage import ensure_space
        ensure_space(required_bytes)
    except Exception:
        pass


def _get_http_session() -> aiohttp.ClientSession:
    """Return a keep-alive aiohttp ClientSession bound to the current running event loop."""
    loop = asyncio.get_running_loop()
    key = id(loop)
    sess = _HTTP_SESSIONS.get(key)
    if sess is not None and not sess.closed:
        return sess
    for k in [k for k, s in _HTTP_SESSIONS.items() if s.closed]:
        _HTTP_SESSIONS.pop(k, None)
    connector = aiohttp.TCPConnector(limit=128, limit_per_host=64, ttl_dns_cache=300, keepalive_timeout=60)
    sess = aiohttp.ClientSession(connector=connector)
    _HTTP_SESSIONS[key] = sess
    _ensure_keepalive_task()
    return sess


def _record_failure(video_id: str, stage: str, kind: str, reason: str, **extra):
    if remember_failure is None or not video_id:
        return
    try:
        report = {"stage": stage, "video_id": str(video_id), "type": kind, "reason": str(reason)[:240]}
        report.update({k: v for k, v in extra.items() if v is not None})
        remember_failure(str(video_id), report)
    except Exception:
        pass


def _env_dir(name: str) -> str:
    value = os.environ.get(name, "").strip()
    return os.path.abspath(os.path.expanduser(value)) if value else ""


AUDIO_DOWNLOAD_PATH = _env_dir("AUDIO_DOWNLOAD_PATH")
VIDEO_DOWNLOAD_PATH = _env_dir("VIDEO_DOWNLOAD_PATH")
AUDIO_EXTENSIONS = ("webm", "m4a", "mp3", "ogg")
VIDEO_EXTENSIONS = ("mp4", "mkv", "webm")


def is_external_path(path) -> bool:
    if not path:
        return False
    full = os.path.abspath(str(path))
    for base in (AUDIO_DOWNLOAD_PATH, VIDEO_DOWNLOAD_PATH):
        if base and full.startswith(base + os.sep):
            return True
    return False


def _find_external(directory: str, video_id: str, extensions, resp=None):
    names = []
    if resp is not None:
        disposition = resp.content_disposition
        if disposition and disposition.filename:
            name = os.path.basename(disposition.filename)
            if name.startswith(video_id + "."):
                names.append(name)
    names.extend(f"{video_id}.{ext}" for ext in extensions)
    for name in names:
        path = os.path.join(directory, name)
        if os.path.isfile(path) and os.path.getsize(path) > 0:
            return path
    return None


def time_to_seconds(time):
    stringt = str(time or "").strip()
    if not stringt or not re.fullmatch(r"\d+(?::\d+)*", stringt):
        return 0
    try:
        return sum(int(x) * 60 ** i for i, x in enumerate(reversed(stringt.split(":"))))
    except Exception:
        return 0


def _extract_video_id(link: str) -> str:
    raw = (link or "").strip()
    if re.fullmatch(r"[a-zA-Z0-9_-]{11}", raw):
        return raw
    match = VIDEO_ID_RE.search(raw)
    if match:
        return match.group(1)
    if "v=" in raw:
        return raw.split("v=")[-1].split("&")[0]
    return raw.rstrip("/").split("/")[-1].split("?")[0]


def _pick_best_audio_format_id(details_data: dict) -> Union[str, None]:
    """Select highest load-capable audio stream (prefers non-DRC, highest bitrate, m4a on ties)."""
    formats = details_data.get("audio_formats") or []
    if not formats:
        return None
    best = max(
        formats,
        key=lambda f: (
            0 if "drc" in str(f.get("format_id") or "").lower() else 1,
            round(float(f.get("abr_kbps") or 0), 1),
            1 if (f.get("ext") or "").lower() == "m4a" else 0,
        ),
    )
    fid = str(best.get("format_id") or "").strip()
    return fid or None


def _pick_480p_video_format_id(details_data: dict) -> Union[str, None]:
    """Select 480p video only (falls back below 480p if 480p is unavailable; never above 480p)."""
    formats = [f for f in (details_data.get("video_formats") or []) if f.get("format_id")]
    if not formats:
        return None
    eligible = [f for f in formats if 0 < int(f.get("height") or 0) <= 480]
    if not eligible:
        eligible = formats

    exact_480 = [f for f in eligible if int(f.get("height") or 0) == 480]
    pool = exact_480 or eligible

    def _codec_rank(vcodec: str) -> int:
        vc = (vcodec or "").lower()
        if vc.startswith(("avc", "h264")):
            return 3
        if vc.startswith(("vp9", "vp8")):
            return 2
        if vc.startswith("av01"):
            return 1
        return 0

    best = max(
        pool,
        key=lambda f: (
            int(f.get("height") or 0),
            _codec_rank(f.get("vcodec") or ""),
            1 if (f.get("ext") or "").lower() == "mp4" else 0,
            float(f.get("tbr_kbps") or 0),
        ),
    )
    return str(best.get("format_id") or "").strip() or None


async def _get_json_with_wakeup(
    session: aiohttp.ClientSession,
    url: str,
    params: dict = None,
    timeout: int = 35,
    max_attempts: int = 4,
) -> dict:
    """GET JSON while tolerating Render Free cold-start HTML/502/503/504 responses within a tight budget."""
    _ensure_keepalive_task()
    deadline = asyncio.get_running_loop().time() + min(max(timeout, 12), 45)
    per_req = aiohttp.ClientTimeout(total=min(max(timeout, 10), 22))
    last_err = ""
    for attempt in range(max_attempts):
        if asyncio.get_running_loop().time() >= deadline:
            break
        try:
            async with session.get(url, params=_with_api_key(params), headers=_api_headers(), timeout=per_req) as resp:
                ctype = (resp.headers.get("Content-Type") or "").lower()
                if resp.status == 200 and "json" in ctype:
                    data = await resp.json(content_type=None)
                    return data if isinstance(data, dict) else {}
                if resp.status == 200 and any(t in ctype for t in ("audio/", "video/", "octet-stream")):
                    # Some external APIs (e.g. Shruti-style endpoints) return direct media bytes from /download.
                    return {"_direct_endpoint": str(resp.url), "status": "success"}
                body_preview = (await resp.text())[:160].replace("\n", " ")
                last_err = f"HTTP {resp.status} ({ctype}): {body_preview}"
                # Render waking interstitial serves 200 text/html or 502/503/504 temporarily.
                if (resp.status in RETRYABLE_HTTP_STATUS or "html" in ctype) and attempt < max_attempts - 1:
                    await asyncio.sleep(min(4, 1.5 + attempt))
                    continue
                print(f"[Youtube] JSON request failed {url}: {last_err}", flush=True)
                return {}
        except Exception as exc:
            last_err = f"{type(exc).__name__}: {exc}"
            if attempt < max_attempts - 1 and asyncio.get_running_loop().time() + 2 < deadline:
                await asyncio.sleep(1.5)
                continue
            print(f"[Youtube] JSON request error {url}: {last_err}", flush=True)
            return {}
    return {}


async def _fetch_details_json(session: aiohttp.ClientSession, video_id: str, timeout: int) -> dict:
    data = await _get_json_with_wakeup(
        session,
        f"{API_URL}/details/{video_id}",
        timeout=timeout,
        max_attempts=4,
    )
    return data if data.get("success") else {}


async def _api_search_tracks(query: str, limit: int = 1, prewarm: str = "audio") -> list:
    """Resolve metadata for a query or YouTube URL via Render API (/info or /search)."""
    raw = (query or "").strip()
    if not raw:
        return []
    vid = _extract_video_id(raw) if (YOUTUBE_URL_RE.search(raw) or re.fullmatch(r"[a-zA-Z0-9_-]{11}", raw)) else ""
    session = _get_http_session()
    if vid and re.fullmatch(r"[a-zA-Z0-9_-]{11}", vid):
        data = await _get_json_with_wakeup(session, f"{API_URL}/info/{vid}", timeout=25, max_attempts=3)
        if data.get("success"):
            return [{
                "id": data.get("video_id") or vid,
                "title": data.get("title") or "Unknown",
                "duration": data.get("duration") or "0:00",
                "duration_seconds": int(data.get("duration_seconds") or 0),
                "thumbnail": (data.get("thumbnail") or "").split("?")[0],
                "link": f"https://www.youtube.com/watch?v={data.get('video_id') or vid}",
            }]
    s_params = {"q": raw, "limit": max(1, min(20, int(limit)))}
    if int(limit) == 1 and prewarm and (not API_KEY or "onrender.com" in API_URL):
        s_params["prewarm"] = prewarm
        if prewarm == "audio" and AUDIO_SOURCE_QUALITY in ("low", "lowest", "eco"):
            s_params["prewarm_fmt"] = AUDIO_SOURCE_QUALITY
        elif prewarm == "video":
            s_params["prewarm_fmt"] = VC_VIDEO_QUALITY or "240p"
    data = await _get_json_with_wakeup(
        session,
        f"{API_URL}/search",
        params=s_params,
        timeout=25,
        max_attempts=3,
    )
    out = []
    for item in data.get("results") or []:
        ivid = item.get("video_id")
        if not ivid:
            continue
        out.append({
            "id": ivid,
            "title": item.get("title") or "Unknown",
            "duration": item.get("duration") or "0:00",
            "duration_seconds": int(item.get("duration_seconds") or 0),
            "thumbnail": (item.get("thumbnail") or "").split("?")[0],
            "link": f"https://www.youtube.com/watch?v={ivid}",
        })
    return out


def _find_cached_media(video_id: str, kind: str) -> Union[str, None]:
    is_audio = kind == "audio"
    external = AUDIO_DOWNLOAD_PATH if is_audio else VIDEO_DOWNLOAD_PATH
    extensions = AUDIO_EXTENSIONS if is_audio else VIDEO_EXTENSIONS
    if external:
        found = _find_external(external, video_id, extensions)
        if found:
            return found
    os.makedirs(DOWNLOAD_DIR, exist_ok=True)
    local_extensions = tuple(e for e in extensions if e != "webm")
    for name in (f"{video_id}_{kind}.webm", *(f"{video_id}.{ext}" for ext in local_extensions)):
        cand = os.path.join(DOWNLOAD_DIR, name)
        if os.path.isfile(cand) and os.path.getsize(cand) > 0:
            return cand
    return None


def _build_download_params(video_id: str, kind: str, wait: bool = False, wait_timeout: int = 15) -> dict:
    params = {"url": video_id, "type": kind}
    is_render_api = (not API_KEY) or ("onrender.com" in API_URL)
    if kind == "video":
        params["format_id"] = VC_VIDEO_QUALITY or "240p"
    elif is_render_api and AUDIO_SOURCE_QUALITY in ("low", "lowest", "eco"):
        params["format_id"] = AUDIO_SOURCE_QUALITY
    if wait:
        params["wait"] = "1"
        params["wait_timeout"] = str(wait_timeout)
    return _with_api_key(params)


async def _live_url_impl(video_id: str, kind: str, timeout: int = 75) -> Union[str, None]:
    global _SERVER_LOAD_LEVEL
    cached = _find_cached_media(video_id, kind)
    if cached:
        return cached

    cache_key = (video_id, kind)
    cached_url_entry = _LIVE_URL_CACHE.get(cache_key)
    if cached_url_entry:
        ts, saved_url = cached_url_entry
        if asyncio.get_running_loop().time() - ts < _LIVE_URL_TTL:
            return saved_url
        _LIVE_URL_CACHE.pop(cache_key, None)

    async with _loop_sem(_DOWNLOAD_SEMS, 32):
        session = _get_http_session()
        dl_params = _build_download_params(video_id, kind, wait=True, wait_timeout=16)
        dl_data = await _get_json_with_wakeup(
            session,
            f"{API_URL}/download",
            params=dl_params,
            timeout=min(timeout, 45),
            max_attempts=4,
        )
        load_info = (dl_data or {}).get("load") or {}
        if load_info.get("level"):
            _SERVER_LOAD_LEVEL = load_info["level"]

        # 1) External API direct media URL / direct /download binary stream
        direct_url = (dl_data or {}).get("_direct_endpoint") or _extract_direct_url(dl_data)
        if direct_url:
            _LIVE_URL_CACHE[cache_key] = (asyncio.get_running_loop().time(), direct_url)
            _prune_ram_caches()
            return direct_url

        # 2) Render token API (/download -> /stream/{video_id}?type=...&token=...)
        token = (dl_data or {}).get("token")
        if not token:
            return None

        key_q = f"&api_key={API_KEY}" if API_KEY else ""
        stream_url = f"{API_URL}/stream/{video_id}?type={kind}&token={token}{key_q}"
        if dl_data.get("ready"):
            _LIVE_URL_CACHE[cache_key] = (asyncio.get_running_loop().time(), stream_url)
            _prune_ram_caches()
            return stream_url

        status_params = {"type": kind}
        if dl_data.get("format_id"):
            status_params["format_id"] = dl_data["format_id"]
        elif dl_params.get("format_id"):
            status_params["format_id"] = dl_params["format_id"]

        deadline = asyncio.get_running_loop().time() + timeout
        while asyncio.get_running_loop().time() < deadline:
            st = await _get_json_with_wakeup(
                session,
                f"{API_URL}/status/{video_id}",
                params=status_params,
                timeout=15,
                max_attempts=2,
            )
            state = st.get("status")
            if state in ("ready", "idle"):
                _LIVE_URL_CACHE[cache_key] = (asyncio.get_running_loop().time(), stream_url)
                if len(_LIVE_URL_CACHE) > 200:
                    _LIVE_URL_CACHE.pop(next(iter(_LIVE_URL_CACHE)))
                return stream_url
            if state == "failed":
                return None
            await asyncio.sleep(0.35)
        return None


def _ensure_live_task(video_id: str, kind: str, timeout: int = 75):
    key = (video_id, kind)
    existing = _INFLIGHT_LIVE.get(key)
    if existing and not existing.done():
        return existing
    task = asyncio.ensure_future(_live_url_impl(video_id, kind, timeout))
    _INFLIGHT_LIVE[key] = task
    task.add_done_callback(
        lambda t, k=key: _INFLIGHT_LIVE.pop(k, None)
        if _INFLIGHT_LIVE.get(k) is t
        else None
    )
    return task


async def _download_media_impl(video_id: str, kind: str, timeout: int) -> str:
    global _SERVER_LOAD_LEVEL
    cached_local = _find_cached_media(video_id, kind)
    if cached_local:
        return cached_local
    _ensure_disk_space(20 * 1024 * 1024)

    is_audio = kind == "audio"
    external = AUDIO_DOWNLOAD_PATH if is_audio else VIDEO_DOWNLOAD_PATH
    extensions = AUDIO_EXTENSIONS if is_audio else VIDEO_EXTENSIONS
    default_ext = "m4a" if is_audio else "mp4"
    temp_path = os.path.join(DOWNLOAD_DIR, f"{video_id}.{kind}.part")

    try:
        async with _loop_sem(_DISK_FILE_SEMS, 3):
            session = _get_http_session()
            dl_params = _build_download_params(video_id, kind, wait=True, wait_timeout=15)
            dl_data = await _get_json_with_wakeup(
                session,
                f"{API_URL}/download",
                params=dl_params,
                timeout=min(timeout, 60),
                max_attempts=4,
            )
            load_info = (dl_data or {}).get("load") or {}
            if load_info.get("level"):
                _SERVER_LOAD_LEVEL = load_info["level"]

        direct_url = (dl_data or {}).get("_direct_endpoint") or _extract_direct_url(dl_data)
        token = (dl_data or {}).get("token")
        if direct_url:
            stream_url = direct_url
            stream_params = {}
        elif token:
            stream_url = f"{API_URL}/stream/{video_id}"
            stream_params = _with_api_key({"type": kind, "token": token})
        else:
            reason = f"Missing download token/url: {dl_data}"
            _record_failure(video_id, "download", kind, reason, request=f"GET {API_URL}/download")
            print(f"[Youtube] {reason} ({video_id})", flush=True)
            return None

        for attempt in range(6):
            try:
                async with session.get(
                    stream_url,
                    params=stream_params or None,
                    headers=_api_headers(),
                    timeout=aiohttp.ClientTimeout(total=timeout),
                ) as resp:
                    if resp.status == 503 and attempt < 5:
                        retry_after = resp.headers.get("Retry-After", "4")
                        try:
                            wait_s = max(2.0, min(10.0, float(retry_after)))
                        except ValueError:
                            wait_s = 4.0
                        await asyncio.sleep(wait_s)
                        continue
                    if resp.status in (502, 504) and attempt < 4:
                        await asyncio.sleep(3)
                        continue
                    if resp.status != 200:
                        err_body = (await resp.text())[:200].replace("\n", " ")
                        _record_failure(
                            video_id,
                            "stream",
                            kind,
                            err_body or f"HTTP {resp.status}",
                            request=f"GET {stream_url}",
                            http_status=resp.status,
                        )
                        print(f"[Youtube] Stream HTTP {resp.status} for {video_id} ({kind}): {err_body}", flush=True)
                        return None

                    if external:
                        found = _find_external(external, video_id, extensions, resp)
                        if found:
                            return found

                    ext = default_ext
                    disposition = resp.content_disposition
                    if disposition and disposition.filename and "." in disposition.filename:
                        ext = os.path.splitext(disposition.filename)[1].lstrip(".").lower() or default_ext

                    target_name = f"{video_id}_{kind}.webm" if ext == "webm" else f"{video_id}.{ext}"
                    final_path = os.path.join(DOWNLOAD_DIR, target_name)
                    with open(temp_path, "wb") as f:
                        async for chunk in resp.content.iter_chunked(131072):
                            f.write(chunk)

                    if os.path.exists(temp_path) and os.path.getsize(temp_path) >= 4096:
                        if os.path.exists(final_path):
                            os.remove(final_path)
                        os.replace(temp_path, final_path)
                        return final_path
                    if os.path.exists(temp_path):
                        try:
                            os.remove(temp_path)
                        except Exception:
                            pass
                    if attempt < 4:
                        await asyncio.sleep(2)
                        continue
                    _record_failure(video_id, "stream", kind, "Downloaded file was empty or truncated (<4KB)")
                    print(f"[Youtube] Empty/truncated downloaded file for {video_id} ({kind})", flush=True)
                    return None
            except Exception as stream_exc:
                if attempt < 4:
                    await asyncio.sleep(3)
                    continue
                reason = f"{type(stream_exc).__name__}: {stream_exc}"
                _record_failure(video_id, "stream", kind, reason, request=f"GET {stream_url}")
                print(f"[Youtube] Stream error for {video_id} ({kind}): {reason}", flush=True)
                return None
        return None
    except Exception as exc:
        reason = f"{type(exc).__name__}: {exc}"
        _record_failure(video_id, "download", kind, reason)
        print(f"[Youtube] Download exception for {video_id} ({kind}): {reason}", flush=True)
        if os.path.exists(temp_path):
            try:
                os.remove(temp_path)
            except Exception:
                pass
        return None


def _ensure_download_task(video_id: str, kind: str, timeout: int):
    key = (video_id, kind)
    existing = _INFLIGHT_DOWNLOADS.get(key)
    if existing and not existing.done():
        return existing
    task = asyncio.ensure_future(_download_media_impl(video_id, kind, timeout))
    _INFLIGHT_DOWNLOADS[key] = task
    task.add_done_callback(
        lambda t, k=key: _INFLIGHT_DOWNLOADS.pop(k, None)
        if _INFLIGHT_DOWNLOADS.get(k) is t
        else None
    )
    return task


async def _download_media(link: str, kind: str, timeout: int) -> str:
    video_id = _extract_video_id(link)
    if not video_id or len(video_id) < 3:
        return None
    return await asyncio.shield(_ensure_download_task(video_id, kind, timeout))


async def download_song(link: str) -> str:
    return await _download_media(link, "audio", 300)


async def download_video(link: str) -> str:
    return await _download_media(link, "video", 600)


AUTOPLAY_REQUEST_TIMEOUT = 20
AUTOPLAY_MAX_RETRIES = 3
AUTOPLAY_RETRY_DELAY = 1
AUTOPLAY_RETRYABLE_STATUS = (408, 425, 429, 500, 502, 503, 504)


async def get_autoplay(
    video_id: str,
    timeout: int = AUTOPLAY_REQUEST_TIMEOUT,
    retries: int = AUTOPLAY_MAX_RETRIES,
    seed_id: str = None,
) -> list:
    video_id = _extract_video_id(video_id)
    if not video_id or len(video_id) < 3:
        return []

    params = {"video_id": video_id}
    if seed_id and seed_id != video_id:
        params["seed_id"] = seed_id

    attempt = 0
    while attempt < retries:
        attempt += 1
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(
                    f"{API_URL}/autoplay",
                    params=params,
                    timeout=aiohttp.ClientTimeout(total=timeout),
                ) as resp:
                    if resp.status == 200:
                        data = await resp.json()
                        return data.get("tracks", [])
                    if resp.status in AUTOPLAY_RETRYABLE_STATUS and attempt < retries:
                        await asyncio.sleep(AUTOPLAY_RETRY_DELAY)
                        continue
                    return []
        except (asyncio.TimeoutError, aiohttp.ClientError):
            if attempt < retries:
                await asyncio.sleep(AUTOPLAY_RETRY_DELAY)
                continue
            return []
        except Exception:
            return []

    return []


class YouTubeAPI:
    def __init__(self):
        self.base = "https://www.youtube.com/watch?v="
        self.regex = r"(?:youtube\.com|youtu\.be)"
        self.status = "https://www.youtube.com/oembed?url="
        self.listbase = "https://youtube.com/playlist?list="
        self.reg = re.compile(r"\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])")

    async def exists(self, link: str, videoid: Union[bool, str] = None):
        if videoid:
            link = self.base + link
        return bool(re.search(self.regex, link))

    async def url(self, message_1: Message) -> Union[str, None]:
        messages = [message_1]
        if message_1.reply_to_message:
            messages.append(message_1.reply_to_message)
        for message in messages:
            if message.entities:
                for entity in message.entities:
                    if entity.type == MessageEntityType.URL:
                        text = message.text or message.caption
                        return text[entity.offset: entity.offset + entity.length]
            elif message.caption_entities:
                for entity in message.caption_entities:
                    if entity.type == MessageEntityType.TEXT_LINK:
                        return entity.url
        return None

    def _clean_query(self, link: str, videoid: Union[bool, str] = None) -> str:
        if videoid:
            link = self.base + link
        if YOUTUBE_URL_RE.search(link) and "&" in link:
            link = link.split("&")[0]
        return link.strip()

    async def _search_results(self, link: str, limit: int = 1) -> list:
        global _VIDEOS_SEARCH_FAIL_UNTIL
        cache_key = (link.strip().lower(), int(limit))
        now = asyncio.get_running_loop().time()
        cached = _SEARCH_CACHE.get(cache_key)
        if cached and now - cached[0] < _SEARCH_CACHE_TTL:
            return cached[1]

        inflight = _INFLIGHT_SEARCH.get(cache_key)
        if inflight and not inflight.done():
            return await asyncio.shield(inflight)

        async def _run():
            global _VIDEOS_SEARCH_FAIL_UNTIL
            items = []
            async with _loop_sem(_SEARCH_SEMS, 32):
                prefer_api_first = (int(limit) == 1) and ((not API_KEY) or ("onrender.com" in API_URL))
                if prefer_api_first:
                    items = await _api_search_tracks(link, limit=limit, prewarm="audio")
                if not items and VideosSearch is not None and asyncio.get_running_loop().time() >= _VIDEOS_SEARCH_FAIL_UNTIL:
                    try:
                        results = VideosSearch(link, limit=limit)
                        raw = (await asyncio.wait_for(results.next(), timeout=1.0)).get("result") or []
                        for r in raw:
                            if not r or not r.get("id"):
                                continue
                            dur = r.get("duration") or "0:00"
                            thumbs = r.get("thumbnails") or []
                            thumb = (thumbs[0].get("url") if thumbs else "").split("?")[0]
                            items.append({
                                "id": r["id"],
                                "title": r.get("title") or "Unknown",
                                "duration": dur,
                                "duration_seconds": int(time_to_seconds(dur)) if dur else 0,
                                "thumbnail": thumb,
                                "link": r.get("link") or f"https://www.youtube.com/watch?v={r['id']}",
                            })
                    except Exception:
                        _VIDEOS_SEARCH_FAIL_UNTIL = asyncio.get_running_loop().time() + 180.0
                        items = []
                if not items and not prefer_api_first:
                    items = await _api_search_tracks(link, limit=limit)
            if items:
                _SEARCH_CACHE[cache_key] = (asyncio.get_running_loop().time(), items)
                if len(_SEARCH_CACHE) > 200:
                    _SEARCH_CACHE.pop(next(iter(_SEARCH_CACHE)))
            return items

        task = asyncio.ensure_future(_run())
        _INFLIGHT_SEARCH[cache_key] = task
        task.add_done_callback(lambda t, k=cache_key: _INFLIGHT_SEARCH.pop(k, None) if _INFLIGHT_SEARCH.get(k) is t else None)
        return await asyncio.shield(task)

    async def details(self, link: str, videoid: Union[bool, str] = None):
        link = self._clean_query(link, videoid)
        items = await self._search_results(link, limit=1)
        if not items:
            raise ValueError(f"No YouTube results found for {link}")
        r = items[0]
        return r["title"], r["duration"], r["duration_seconds"], r["thumbnail"], r["id"]

    async def title(self, link: str, videoid: Union[bool, str] = None):
        link = self._clean_query(link, videoid)
        items = await self._search_results(link, limit=1)
        return items[0]["title"] if items else None

    async def duration(self, link: str, videoid: Union[bool, str] = None):
        link = self._clean_query(link, videoid)
        items = await self._search_results(link, limit=1)
        return items[0]["duration"] if items else None

    async def thumbnail(self, link: str, videoid: Union[bool, str] = None):
        link = self._clean_query(link, videoid)
        items = await self._search_results(link, limit=1)
        return items[0]["thumbnail"] if items else None

    async def video(self, link: str, videoid: Union[bool, str] = None):
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]
        try:
            downloaded_file = await download_video(link)
            if downloaded_file:
                return 1, downloaded_file
            return 0, "Video download failed"
        except Exception as e:
            return 0, f"Video download error: {e}"

    async def playlist(self, link, limit, user_id, videoid: Union[bool, str] = None):
        if Playlist is None:
            return []
        if videoid:
            link = self.listbase + link
        if "&" in link:
            link = link.split("&")[0]
        try:
            plist = await Playlist.get(link)
        except Exception:
            return []
        videos = plist.get("videos") or []
        ids = []
        for data in videos[:limit]:
            if not data:
                continue
            vid = data.get("id")
            if not vid:
                continue
            ids.append(vid)
        return ids

    async def track(self, link: str, videoid: Union[bool, str] = None):
        link = self._clean_query(link, videoid)
        items = await self._search_results(link, limit=1)
        if not items:
            raise ValueError(f"No YouTube results found for {link}")
        r = items[0]
        track_details = {
            "title": r["title"],
            "link": r["link"],
            "vidid": r["id"],
            "duration_min": r["duration"],
            "thumb": r["thumbnail"],
        }
        return track_details, r["id"]

    async def formats(self, link: str, videoid: Union[bool, str] = None):
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]
        vid = _extract_video_id(link)
        if vid and re.fullmatch(r"[a-zA-Z0-9_-]{11}", vid):
            details_data = await _fetch_details_json(_get_http_session(), vid, 60)
            if details_data:
                formats_available = []
                for f in details_data.get("audio_formats") or []:
                    formats_available.append({
                        "format": f.get("label") or f.get("format_id"),
                        "filesize": f.get("filesize"),
                        "format_id": str(f.get("format_id")),
                        "ext": f.get("ext") or "m4a",
                        "format_note": f.get("quality_note") or "audio",
                        "yturl": link,
                    })
                for f in details_data.get("video_formats") or []:
                    if int(f.get("height") or 0) <= 480:
                        formats_available.append({
                            "format": f.get("label") or f.get("format_id"),
                            "filesize": f.get("filesize"),
                            "format_id": str(f.get("format_id")),
                            "ext": f.get("ext") or "mp4",
                            "format_note": f.get("quality_note") or "480p",
                            "yturl": link,
                        })
                if formats_available:
                    return formats_available, link
        ytdl_opts = {"quiet": True}
        ydl = yt_dlp.YoutubeDL(ytdl_opts)
        with ydl:
            formats_available = []
            r = ydl.extract_info(link, download=False)
            for format in r["formats"]:
                try:
                    if "dash" not in str(format["format"]).lower():
                        formats_available.append(
                            {
                                "format": format["format"],
                                "filesize": format.get("filesize"),
                                "format_id": format["format_id"],
                                "ext": format["ext"],
                                "format_note": format["format_note"],
                                "yturl": link,
                            }
                        )
                except Exception:
                    continue
        return formats_available, link

    async def slider(self, link: str, query_type: int, videoid: Union[bool, str] = None):
        link = self._clean_query(link, videoid)
        items = await self._search_results(link, limit=10)
        if not items or query_type >= len(items):
            raise IndexError(f"No slider result at index {query_type} for {link}")
        r = items[query_type]
        return r["title"], r["duration"], r["thumbnail"], r["id"]

    def prefetch(self, link: str, video: Union[bool, str] = False):
        """Pre-resolve a live stream URL immediately in background during PlayWrapper."""
        try:
            video_id = _extract_video_id(str(link or ""))
            if not re.fullmatch(r"[a-zA-Z0-9_-]{11}", video_id):
                return None
            kind = "video" if video else "audio"
            task = _ensure_live_task(video_id, kind)
            task.add_done_callback(lambda t: None if t.cancelled() else t.exception())
            return task
        except Exception:
            return None

    async def local(self, vidid: str, video: bool = False):
        link = self.base + vidid if not str(vidid).startswith("http") else vidid
        if video:
            return await download_video(link)
        return await download_song(link)

    async def download(
        self,
        link: str,
        mystic,
        video: Union[bool, str] = None,
        videoid: Union[bool, str] = None,
        songaudio: Union[bool, str] = None,
        songvideo: Union[bool, str] = None,
        format_id: Union[bool, str] = None,
        title: Union[bool, str] = None,
        live: Union[bool, str] = None,
        **kwargs,
    ):
        if videoid:
            link = self.base + link
        is_video = bool(video or songvideo)
        kind = "video" if is_video else "audio"
        allow_live = bool(live) if live is not None else (mystic is not None and not songaudio and not songvideo)
        try:
            if allow_live:
                vid = _extract_video_id(link)
                if re.fullmatch(r"[a-zA-Z0-9_-]{11}", vid):
                    live_url = await asyncio.shield(_ensure_live_task(vid, kind))
                    if live_url:
                        return live_url, True
            downloaded_file = await (download_video(link) if is_video else download_song(link))
            if downloaded_file:
                return downloaded_file, True
            return None, False
        except Exception as exc:
            _record_failure(_extract_video_id(link), "download", kind, f"{type(exc).__name__}: {exc}")
            return None, False


YouTube = YouTubeAPI()
