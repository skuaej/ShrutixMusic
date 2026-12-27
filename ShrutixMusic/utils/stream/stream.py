import asyncio
import html
import os
from random import randint
from typing import Union
from uuid import uuid4

import config
from ShrutixMusic import Carbon, YouTube, nand
from ShrutixMusic.core.call import Shruti
from ShrutixMusic.core.error_logger import format_report, pop_failure, send_log
from ShrutixMusic.misc import db
from ShrutixMusic.utils.database import (
    add_active_video_chat,
    is_active_chat,
    is_thumb_enabled,
)
from ShrutixMusic.utils.exceptions import AssistantErr
from ShrutixMusic.utils.inline import close_markup
from ShrutixMusic.utils.pastebin import ShrutiBin
from ShrutixMusic.utils.rich_stream import (
    release_mystic,
    send_now_playing_rich,
    send_queue_rich,
)
from ShrutixMusic.utils.stream.queue import (
    put_queue,
    put_queue_index,
    start_queue_bg_download,
)
from ShrutixMusic.utils.thumbnails import get_thumb


def _start_queue_bg_download(vidid: str, video: bool = False):
    """Backward-compatible wrapper around queue pre-downloader."""
    return start_queue_bg_download(vidid, bool(video))


def _queue_limit() -> int:
    raw = (
        getattr(config, "MAX_QUEUE_LIMIT", None)
        or getattr(config, "QUEUE_LIMIT", None)
        or getattr(config, "PLAYLIST_FETCH_LIMIT", 6)
    )
    try:
        return max(1, int(raw or 6))
    except (TypeError, ValueError):
        return 6


def _queued_count(chat_id: int) -> int:
    tracks = db.get(chat_id) or []
    return max(len(tracks) - 1, 0)


def _ensure_queue_space(chat_id: int, forceplay=None):
    if forceplay:
        return
    q_limit = _queue_limit()
    if _queued_count(chat_id) >= q_limit:
        raise AssistantErr(
            f"» ǫᴜᴇᴜᴇ ɪs ғᴜʟʟ (ᴍᴀxɪᴍᴜᴍ <b>{q_limit}</b> ᴛʀᴀᴄᴋs ᴀʟʟᴏᴡᴇᴅ).\n"
            f"ᴡᴀɪᴛ ғᴏʀ ᴀ sᴏɴɢ ᴛᴏ ғɪɴɪsʜ ᴏʀ ᴜsᴇ /skip."
        )


async def _fetch(_, chat_id, vidid, mystic, video, live=True):
    status = True if video else None
    task = asyncio.ensure_future(
        YouTube.download(vidid, mystic, videoid=True, video=status, live=live)
    )
    task_error = None
    try:
        file_path, direct = await task
    except Exception as e:
        file_path, direct = None, False
        task_error = e
    if not file_path:
        fields = pop_failure(str(vidid)) or {
            "stage": "download",
            "video_id": vidid,
            "reason": "No download report was recorded",
        }
        fields["chat_id"] = chat_id
        fields["video"] = bool(video)
        await send_log(format_report("Failed to fetch track (download)", fields, task_error))
        raise AssistantErr(_["play_14"])
    return file_path, direct


async def _announce_queue(_, chat_id, original_chat_id, mystic, title, duration_min, user_name):
    position = len(db.get(chat_id)) - 1
    qid = uuid4().hex[:8]
    db[chat_id][-1]["qid"] = qid
    await send_queue_rich(
        nand,
        chat_id,
        original_chat_id,
        _["queue_4"].format(position, title[:27], duration_min, user_name),
        qid,
        replace=mystic,
    )
    return position


async def stream(
    _,
    mystic,
    user_id,
    result,
    chat_id,
    user_name,
    original_chat_id,
    video: Union[bool, str] = None,
    streamtype: Union[bool, str] = None,
    spotify: Union[bool, str] = None,
    forceplay: Union[bool, str] = None,
):
    outcome = await _stream(
        _,
        mystic,
        user_id,
        result,
        chat_id,
        user_name,
        original_chat_id,
        video,
        streamtype,
        spotify,
        forceplay,
    )
    await release_mystic(mystic)
    return outcome


async def _stream(
    _,
    mystic,
    user_id,
    result,
    chat_id,
    user_name,
    original_chat_id,
    video: Union[bool, str] = None,
    streamtype: Union[bool, str] = None,
    spotify: Union[bool, str] = None,
    forceplay: Union[bool, str] = None,
):
    if not result:
        return
    if forceplay:
        await Shruti.force_stop_stream(chat_id)
    if streamtype == "playlist":
        msg = f"{_['play_19']}\n\n"
        limit = max(1, int(getattr(config, "PLAYLIST_FETCH_LIMIT", 6) or 6))
        q_limit = _queue_limit()
        if await is_active_chat(chat_id):
            _ensure_queue_space(chat_id, forceplay)
        added = 0
        count = 0
        position = 0
        queue_capped = False
        for search in result:
            if added >= limit:
                break
            try:
                is_url = str(search).startswith(("http://", "https://"))
                (
                    title,
                    duration_min,
                    duration_sec,
                    thumbnail,
                    vidid,
                ) = await YouTube.details(search, False if (spotify or is_url) else True)
            except Exception:
                continue
            if str(duration_min) == "None":
                continue
            if duration_sec > config.DURATION_LIMIT:
                continue
            if await is_active_chat(chat_id):
                if not forceplay and _queued_count(chat_id) >= q_limit:
                    queue_capped = True
                    break
                await put_queue(
                    chat_id,
                    original_chat_id,
                    f"vid_{vidid}",
                    title,
                    duration_min,
                    user_name,
                    vidid,
                    user_id,
                    "video" if video else "audio",
                )
                position = len(db.get(chat_id)) - 1
                count += 1
                added += 1
                _start_queue_bg_download(vidid, bool(video))
                msg += f"{count}. {title[:70]}\n"
                msg += f"{_['play_20']} {position}\n\n"
            else:
                if not forceplay:
                    db[chat_id] = []
                status = True if video else None
                thumb_task = asyncio.ensure_future(get_thumb(vidid))
                file_path, direct = await _fetch(_, chat_id, vidid, mystic, video)
                await Shruti.join_call(
                    chat_id,
                    original_chat_id,
                    file_path,
                    video=status,
                    image=thumbnail,
                )
                await put_queue(
                    chat_id,
                    original_chat_id,
                    file_path if direct else f"vid_{vidid}",
                    title,
                    duration_min,
                    user_name,
                    vidid,
                    user_id,
                    "video" if video else "audio",
                    forceplay=forceplay,
                )
                added += 1
                img = await thumb_task
                run = await send_now_playing_rich(
                    nand,
                    chat_id,
                    original_chat_id,
                    img,
                    _["stream_1"].format(
                        f"https://t.me/{nand.username}?start=info_{vidid}",
                        title,
                        duration_min,
                        user_name,
                    ),
                    replace=mystic,
                )
                db[chat_id][0]["mystic"] = run
                db[chat_id][0]["markup"] = "stream"
        if count == 0:
            if added == 0 and mystic is not None:
                try:
                    await mystic.edit_text(_["play_3"])
                except Exception:
                    pass
            return
        else:
            if mystic is not None:
                try:
                    await mystic.delete()
                except Exception:
                    pass
            link = await ShrutiBin(msg)
            lines = msg.count("\n")
            if lines >= 17:
                car = os.linesep.join(msg.split(os.linesep)[:17])
            else:
                car = msg
            upl = close_markup(_)
            requester_mention = f'<a href="tg://user?id={user_id}">{html.escape(str(user_name))}</a>'
            queue_caption = f"{_['play_21'].format(position, link)}\n<b>👤 Rᴇǫᴜᴇsᴛᴇᴅ Bʏ :</b> {requester_mention}"
            if queue_capped:
                queue_caption += f"\n⚠️ ǫᴜᴇᴜᴇ ʟɪᴍɪᴛ ({q_limit}) ʀᴇᴀᴄʜᴇᴅ."
            try:
                carbon = await Carbon.generate(car, randint(100, 10000000))
                return await nand.send_photo(
                    original_chat_id,
                    photo=carbon,
                    caption=queue_caption,
                    reply_markup=upl,
                )
            except Exception:
                return await nand.send_message(
                    original_chat_id,
                    queue_caption,
                    reply_markup=upl,
                    disable_web_page_preview=True,
                )
    elif streamtype == "youtube":
        link = result["link"]
        vidid = result["vidid"]
        title = (result["title"]).title()
        duration_min = result["duration_min"]
        thumbnail = result["thumb"]
        status = True if video else None
        already_active = await is_active_chat(chat_id)
        thumb_on = await is_thumb_enabled(original_chat_id)
        thumb_task = None
        if already_active and not forceplay:
            queued_immediately = False
            async with Shruti.chat_lock(chat_id):
                if await is_active_chat(chat_id):
                    _ensure_queue_space(chat_id, forceplay)
                    await put_queue(
                        chat_id,
                        original_chat_id,
                        f"vid_{vidid}",
                        title,
                        duration_min,
                        user_name,
                        vidid,
                        user_id,
                        "video" if video else "audio",
                    )
                    await _announce_queue(
                        _, chat_id, original_chat_id, mystic, title, duration_min, user_name
                    )
                    queued_immediately = True
            if queued_immediately:
                _start_queue_bg_download(vidid, bool(video))
                return

        if thumb_on:
            thumb_task = asyncio.ensure_future(get_thumb(vidid))
        file_path, direct = await _fetch(
            _, chat_id, vidid, mystic, video, live=True
        )
        async with Shruti.chat_lock(chat_id):
            if await is_active_chat(chat_id):
                _ensure_queue_space(chat_id, forceplay)
                await put_queue(
                    chat_id,
                    original_chat_id,
                    file_path if direct else f"vid_{vidid}",
                    title,
                    duration_min,
                    user_name,
                    vidid,
                    user_id,
                    "video" if video else "audio",
                )
                await _announce_queue(
                    _, chat_id, original_chat_id, mystic, title, duration_min, user_name
                )
            else:
                if not forceplay:
                    db[chat_id] = []
                await Shruti.join_call(
                    chat_id,
                    original_chat_id,
                    file_path,
                    video=status,
                    image=thumbnail,
                )
                await put_queue(
                    chat_id,
                    original_chat_id,
                    file_path if direct else f"vid_{vidid}",
                    title,
                    duration_min,
                    user_name,
                    vidid,
                    user_id,
                    "video" if video else "audio",
                    forceplay=forceplay,
                )
                img = (
                    await (thumb_task if thumb_task else get_thumb(vidid))
                    if thumb_on
                    else None
                )
                run = await send_now_playing_rich(
                    nand,
                    chat_id,
                    original_chat_id,
                    img,
                    _["stream_1"].format(
                        f"https://t.me/{nand.username}?start=info_{vidid}",
                        title,
                        duration_min,
                        user_name,
                    ),
                    replace=mystic,
                )
                db[chat_id][0]["mystic"] = run
                db[chat_id][0]["markup"] = "stream"
    elif streamtype == "soundcloud":
        file_path = result["filepath"]
        title = result["title"]
        duration_min = result["duration_min"]
        if await is_active_chat(chat_id):
            _ensure_queue_space(chat_id, forceplay)
            await put_queue(
                chat_id,
                original_chat_id,
                file_path,
                title,
                duration_min,
                user_name,
                streamtype,
                user_id,
                "audio",
            )
            await _announce_queue(
                _, chat_id, original_chat_id, mystic, title, duration_min, user_name
            )
        else:
            if not forceplay:
                db[chat_id] = []
            await Shruti.join_call(chat_id, original_chat_id, file_path, video=None)
            await put_queue(
                chat_id,
                original_chat_id,
                file_path,
                title,
                duration_min,
                user_name,
                streamtype,
                user_id,
                "audio",
                forceplay=forceplay,
            )
            run = await send_now_playing_rich(
                nand,
                chat_id,
                original_chat_id,
                config.SOUNCLOUD_IMG_URL,
                _["stream_1"].format(
                    config.SUPPORT_CHAT, title, duration_min, user_name
                ),
                replace=mystic,
            )
            db[chat_id][0]["mystic"] = run
            db[chat_id][0]["markup"] = "tg"
    elif streamtype == "telegram":
        file_path = result["path"]
        link = result["link"]
        title = (result["title"]).title()
        duration_min = result["dur"]
        status = True if video else None
        if await is_active_chat(chat_id):
            _ensure_queue_space(chat_id, forceplay)
            await put_queue(
                chat_id,
                original_chat_id,
                file_path,
                title,
                duration_min,
                user_name,
                streamtype,
                user_id,
                "video" if video else "audio",
            )
            await _announce_queue(
                _, chat_id, original_chat_id, mystic, title, duration_min, user_name
            )
        else:
            if not forceplay:
                db[chat_id] = []
            await Shruti.join_call(chat_id, original_chat_id, file_path, video=status)
            await put_queue(
                chat_id,
                original_chat_id,
                file_path,
                title,
                duration_min,
                user_name,
                streamtype,
                user_id,
                "video" if video else "audio",
                forceplay=forceplay,
            )
            if video:
                await add_active_video_chat(chat_id)
            run = await send_now_playing_rich(
                nand,
                chat_id,
                original_chat_id,
                config.TELEGRAM_VIDEO_URL if video else config.TELEGRAM_AUDIO_URL,
                _["stream_1"].format(link, title, duration_min, user_name),
                replace=mystic,
            )
            db[chat_id][0]["mystic"] = run
            db[chat_id][0]["markup"] = "tg"
    elif streamtype == "live":
        link = result["link"]
        vidid = result["vidid"]
        title = (result["title"]).title()
        thumbnail = result["thumb"]
        duration_min = "Live Track"
        status = True if video else None
        if await is_active_chat(chat_id):
            _ensure_queue_space(chat_id, forceplay)
            await put_queue(
                chat_id,
                original_chat_id,
                f"live_{vidid}",
                title,
                duration_min,
                user_name,
                vidid,
                user_id,
                "video" if video else "audio",
            )
            await _announce_queue(
                _, chat_id, original_chat_id, mystic, title, duration_min, user_name
            )
        else:
            if not forceplay:
                db[chat_id] = []
            n, file_path = await YouTube.video(link)
            if n == 0:
                raise AssistantErr(_["str_3"])
            await Shruti.join_call(
                chat_id,
                original_chat_id,
                file_path,
                video=status,
                image=thumbnail if thumbnail else None,
            )
            await put_queue(
                chat_id,
                original_chat_id,
                f"live_{vidid}",
                title,
                duration_min,
                user_name,
                vidid,
                user_id,
                "video" if video else "audio",
                forceplay=forceplay,
            )
            img = await get_thumb(vidid)
            run = await send_now_playing_rich(
                nand,
                chat_id,
                original_chat_id,
                img,
                _["stream_1"].format(
                    f"https://t.me/{nand.username}?start=info_{vidid}",
                    title,
                    duration_min,
                    user_name,
                ),
                replace=mystic,
            )
            db[chat_id][0]["mystic"] = run
            db[chat_id][0]["markup"] = "tg"
    elif streamtype == "index":
        link = result
        title = "ɪɴᴅᴇx ᴏʀ ᴍ3ᴜ8 ʟɪɴᴋ"
        duration_min = "00:00"
        if await is_active_chat(chat_id):
            _ensure_queue_space(chat_id, forceplay)
            await put_queue_index(
                chat_id,
                original_chat_id,
                "index_url",
                title,
                duration_min,
                user_name,
                link,
                "video" if video else "audio",
            )
            await _announce_queue(
                _, chat_id, original_chat_id, mystic, title, duration_min, user_name
            )
        else:
            if not forceplay:
                db[chat_id] = []
            await Shruti.join_call(
                chat_id,
                original_chat_id,
                link,
                video=True if video else None,
            )
            await put_queue_index(
                chat_id,
                original_chat_id,
                "index_url",
                title,
                duration_min,
                user_name,
                link,
                "video" if video else "audio",
                forceplay=forceplay,
            )
            run = await send_now_playing_rich(
                nand,
                chat_id,
                original_chat_id,
                config.STREAM_IMG_URL,
                _["stream_2"].format(user_name),
                replace=mystic,
            )
            db[chat_id][0]["mystic"] = run
            db[chat_id][0]["markup"] = "tg"
