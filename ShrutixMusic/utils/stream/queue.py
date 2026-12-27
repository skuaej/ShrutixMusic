import asyncio
import re
from typing import Union

from ShrutixMusic.misc import db
from ShrutixMusic.utils.formatters import check_duration, seconds_to_min
from ShrutixMusic.utils.stream.seed import set_seed
from config import autoclean, time_to_seconds

_YOUTUBE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{11}$")
_QUEUE_BG_TASKS = {}
_QUEUE_BG_SEMS = {}


def _get_bg_sem():
    loop = asyncio.get_running_loop()
    sem = _QUEUE_BG_SEMS.get(loop)
    if sem is None:
        sem = asyncio.Semaphore(3)
        _QUEUE_BG_SEMS[loop] = sem
    return sem


def _sync_queued_file(vidid: str, file_path: str, video: bool = False):
    """Replace vid_<id> placeholder in db queues with downloaded file_path and sync autoclean."""
    if not file_path or "vid_" in str(file_path):
        return
    target_type = "video" if video else "audio"
    placeholder = f"vid_{vidid}"
    updated = False
    for tracks in list(db.values()):
        if not tracks:
            continue
        for item in tracks:
            if (
                str(item.get("vidid") or "") == str(vidid)
                and str(item.get("streamtype") or "") == target_type
                and str(item.get("file") or "").startswith("vid_")
            ):
                item["file"] = file_path
                updated = True
                try:
                    autoclean.remove(placeholder)
                except ValueError:
                    pass
                autoclean.append(file_path)
    if not updated and file_path not in autoclean:
        autoclean.append(file_path)


def start_queue_bg_download(vidid: str, video: bool = False):
    """Pre-download queued track in background and attach file_path to the queue entry."""
    if not vidid or len(str(vidid)) < 3:
        return None
    kind = "video" if video else "audio"
    key = (str(vidid), kind)
    existing = _QUEUE_BG_TASKS.get(key)
    if existing and not existing.done():
        return existing

    async def _worker():
        try:
            from ShrutixMusic import YouTube
            from ShrutixMusic.core.mediacheck import validate_local_media

            async with _get_bg_sem():
                file_path, _direct = await YouTube.download(
                    vidid,
                    None,
                    videoid=True,
                    video=True if video else None,
                    live=False,
                )
            if file_path and await validate_local_media(file_path):
                _sync_queued_file(str(vidid), file_path, video=bool(video))
                return file_path
        except Exception:
            pass
        return None

    task = asyncio.ensure_future(_worker())
    _QUEUE_BG_TASKS[key] = task

    def _done(t, k=key):
        if _QUEUE_BG_TASKS.get(k) is t:
            _QUEUE_BG_TASKS.pop(k, None)
        if not t.cancelled():
            try:
                t.exception()
            except Exception:
                pass

    task.add_done_callback(_done)
    return task


async def resolve_queued_track(chat_id: int, vidid: str, video: bool = False, mystic=None):
    """Await in-flight queue pre-download or download track if not ready yet."""
    tracks = db.get(chat_id) or []
    if tracks:
        current_file = str(tracks[0].get("file") or "")
        if current_file and not current_file.startswith(("vid_", "live_", "index_")):
            return current_file, True

    kind = "video" if video else "audio"
    key = (str(vidid), kind)
    task = _QUEUE_BG_TASKS.get(key)
    if task is not None and not task.done():
        try:
            file_path = await asyncio.shield(task)
            if file_path:
                _sync_queued_file(str(vidid), file_path, video=bool(video))
                return file_path, True
        except Exception:
            pass

    from ShrutixMusic import YouTube
    from ShrutixMusic.core.mediacheck import validate_local_media

    file_path, direct = await YouTube.download(
        vidid,
        mystic,
        videoid=True,
        video=True if video else None,
        live=False,
    )
    if file_path and await validate_local_media(file_path):
        _sync_queued_file(str(vidid), file_path, video=bool(video))
        return file_path, direct
    return None, False


async def put_queue(
    chat_id,
    original_chat_id,
    file,
    title,
    duration,
    user,
    vidid,
    user_id,
    stream,
    forceplay: Union[bool, str] = None,
):
    title = title.title()
    if user != "Autoplay" and vidid and _YOUTUBE_ID_RE.match(str(vidid)):
        set_seed(chat_id, vidid)
    try:
        duration_in_seconds = time_to_seconds(duration) - 3
    except:
        duration_in_seconds = 0
    put = {
        "title": title,
        "dur": duration,
        "streamtype": stream,
        "by": user,
        "user_id": user_id,
        "chat_id": original_chat_id,
        "file": file,
        "vidid": vidid,
        "seconds": duration_in_seconds,
        "played": 0,
    }
    if forceplay:
        check = db.get(chat_id)
        if check:
            check.insert(0, put)
        else:
            db[chat_id] = []
            db[chat_id].append(put)
    else:
        db[chat_id].append(put)
    autoclean.append(file)


async def put_queue_index(
    chat_id,
    original_chat_id,
    file,
    title,
    duration,
    user,
    vidid,
    stream,
    forceplay: Union[bool, str] = None,
):
    if "20.212.146.162" in vidid:
        try:
            dur = await asyncio.get_event_loop().run_in_executor(
                None, check_duration, vidid
            )
            duration = seconds_to_min(dur)
        except:
            duration = "ᴜʀʟ sᴛʀᴇᴀᴍ"
            dur = 0
    else:
        dur = 0
    put = {
        "title": title,
        "dur": duration,
        "streamtype": stream,
        "by": user,
        "chat_id": original_chat_id,
        "file": file,
        "vidid": vidid,
        "seconds": dur,
        "played": 0,
    }
    if forceplay:
        check = db.get(chat_id)
        if check:
            check.insert(0, put)
        else:
            db[chat_id] = []
            db[chat_id].append(put)
    else:
        db[chat_id].append(put)
