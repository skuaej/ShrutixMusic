import asyncio
import os
import re
from typing import Union
import yt_dlp
from pyrogram.enums import MessageEntityType
from pyrogram.types import Message
from py_yt import VideosSearch, Playlist
import aiohttp

API_URL = os.environ.get("API_URL", "https://apis-vgdq.onrender.com").rstrip("/")

DOWNLOAD_DIR = "downloads"
RETRYABLE_HTTP_STATUS = (408, 425, 429, 500, 502, 503, 504)
VIDEO_ID_RE = re.compile(r"(?:v=|youtu\.be/|shorts/|live/|embed/|v/)([a-zA-Z0-9_-]{11})")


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
    stringt = str(time)
    return sum(int(x) * 60 ** i for i, x in enumerate(reversed(stringt.split(":"))))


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


async def _fetch_details_json(session: aiohttp.ClientSession, video_id: str, timeout: int) -> dict:
    req_timeout = aiohttp.ClientTimeout(total=min(timeout, 90))
    for attempt in range(3):
        try:
            async with session.get(f"{API_URL}/details/{video_id}", timeout=req_timeout) as resp:
                if resp.status == 200:
                    data = await resp.json()
                    if isinstance(data, dict) and data.get("success"):
                        return data
                    return {}
                if resp.status in RETRYABLE_HTTP_STATUS and attempt < 2:
                    await asyncio.sleep(2)
                    continue
                return {}
        except Exception:
            if attempt < 2:
                await asyncio.sleep(2)
                continue
            return {}
    return {}


async def _download_media(link: str, kind: str, timeout: int) -> str:
    video_id = _extract_video_id(link)
    if not video_id or len(video_id) < 3:
        return None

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

    default_ext = "m4a" if is_audio else "mp4"
    temp_path = os.path.join(DOWNLOAD_DIR, f"{video_id}.{kind}.part")

    try:
        async with aiohttp.ClientSession() as session:
            details_data = await _fetch_details_json(session, video_id, timeout)
            fmt_id = (
                _pick_best_audio_format_id(details_data)
                if is_audio
                else _pick_480p_video_format_id(details_data)
            )

            dl_params = {"url": video_id, "type": kind}
            if fmt_id:
                dl_params["format_id"] = fmt_id

            dl_data = None
            for attempt in range(3):
                async with session.get(
                    f"{API_URL}/download",
                    params=dl_params,
                    timeout=aiohttp.ClientTimeout(total=min(timeout, 60)),
                ) as dl_resp:
                    if dl_resp.status == 200:
                        dl_data = await dl_resp.json()
                        break
                    if dl_resp.status in RETRYABLE_HTTP_STATUS and attempt < 2:
                        await asyncio.sleep(2)
                        continue
                    return None

            token = (dl_data or {}).get("token")
            if not token:
                return None

            stream_url = f"{API_URL}/stream/{video_id}"
            stream_params = {"type": kind, "token": token}

            for attempt in range(6):
                async with session.get(
                    stream_url,
                    params=stream_params,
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
                    if resp.status in (502, 504) and attempt < 2:
                        await asyncio.sleep(2)
                        continue
                    if resp.status != 200:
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

                    if os.path.exists(temp_path) and os.path.getsize(temp_path) > 0:
                        if os.path.exists(final_path):
                            os.remove(final_path)
                        os.replace(temp_path, final_path)
                        return final_path
                    return None
        return None
    except Exception:
        if os.path.exists(temp_path):
            try:
                os.remove(temp_path)
            except Exception:
                pass
        return None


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

    async def details(self, link: str, videoid: Union[bool, str] = None):
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]
        results = VideosSearch(link, limit=1)
        for result in (await results.next())["result"]:
            title = result["title"]
            duration_min = result["duration"]
            thumbnail = result["thumbnails"][0]["url"].split("?")[0]
            vidid = result["id"]
            duration_sec = int(time_to_seconds(duration_min)) if duration_min else 0
        return title, duration_min, duration_sec, thumbnail, vidid

    async def title(self, link: str, videoid: Union[bool, str] = None):
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]
        results = VideosSearch(link, limit=1)
        for result in (await results.next())["result"]:
            return result["title"]

    async def duration(self, link: str, videoid: Union[bool, str] = None):
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]
        results = VideosSearch(link, limit=1)
        for result in (await results.next())["result"]:
            return result["duration"]

    async def thumbnail(self, link: str, videoid: Union[bool, str] = None):
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]
        results = VideosSearch(link, limit=1)
        for result in (await results.next())["result"]:
            return result["thumbnails"][0]["url"].split("?")[0]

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
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]
        results = VideosSearch(link, limit=1)
        for result in (await results.next())["result"]:
            title = result["title"]
            duration_min = result["duration"]
            vidid = result["id"]
            yturl = result["link"]
            thumbnail = result["thumbnails"][0]["url"].split("?")[0]
        track_details = {
            "title": title,
            "link": yturl,
            "vidid": vidid,
            "duration_min": duration_min,
            "thumb": thumbnail,
        }
        return track_details, vidid

    async def formats(self, link: str, videoid: Union[bool, str] = None):
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]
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
        if videoid:
            link = self.base + link
        if "&" in link:
            link = link.split("&")[0]
        a = VideosSearch(link, limit=10)
        result = (await a.next()).get("result")
        title = result[query_type]["title"]
        duration_min = result[query_type]["duration"]
        vidid = result[query_type]["id"]
        thumbnail = result[query_type]["thumbnails"][0]["url"].split("?")[0]
        return title, duration_min, thumbnail, vidid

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
    ) -> str:
        if videoid:
            link = self.base + link
        try:
            if video or songvideo:
                downloaded_file = await download_video(link)
            else:
                downloaded_file = await download_song(link)
            if downloaded_file:
                return downloaded_file, True
            return None, False
        except Exception:
            return None, False


YouTube = YouTubeAPI()
