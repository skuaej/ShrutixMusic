import asyncio
import os
import re
from urllib.parse import parse_qs, urlparse

from pyrogram import filters
from pyrogram.enums import ChatMemberStatus
from pyrogram.errors import (
    ChatAdminRequired,
    InviteRequestSent,
    RPCError,
    UserAlreadyParticipant,
    UserNotParticipant,
)
from pyrogram.types import InlineKeyboardButton, InlineKeyboardMarkup, Message

import config
from ShrutixMusic import LOGGER, Spotify, YouTube, nand
from ShrutixMusic.core.error_logger import report_play_error
from ShrutixMusic.misc import SUDOERS
from ShrutixMusic.utils.database import (
    get_assistant,
    get_cmode,
    get_lang,
    get_playtype,
    is_active_chat,
    is_maintenance,
)
from ShrutixMusic.utils.decorators.play import (
    _assistant_member,
    _write_forbidden,
    links,
)
from ShrutixMusic.utils.logger import play_logs
from ShrutixMusic.utils.stream.stream import stream
from config import BANNED_USERS, SUPPORT_CHAT, adminlist
from strings import get_string

_MAX_PLAYLIST_FILE_BYTES = 2 * 1024 * 1024


def _playlist_limit(limit: int | None = None) -> int:
    """Return configured PLAYLIST_FETCH_LIMIT (default 6)."""
    raw = limit if limit is not None else getattr(config, "PLAYLIST_FETCH_LIMIT", 6)
    try:
        return max(1, int(raw or 6))
    except (TypeError, ValueError):
        return 6


def parse_playlist_entries(raw_text: str, limit: int | None = None) -> list[str]:
    """Parse newline/comma-separated song queries or links, capped at PLAYLIST_FETCH_LIMIT."""
    if not raw_text:
        return []
    cap = _playlist_limit(limit)
    cleaned = re.sub(r"(?:^|\s)-v(?=\s|$)", " ", raw_text)
    entries: list[str] = []
    for line in cleaned.splitlines():
        stripped_line = line.strip()
        if not stripped_line or stripped_line.startswith("#"):
            continue
        for part in stripped_line.split(","):
            item = part.strip()
            if not item:
                continue
            entries.append(item)
            if len(entries) >= cap:
                return entries
    return entries


def _normalize_yt_playlist_url(url: str) -> str:
    """Convert watch URLs carrying &list=... into direct playlist URLs for YouTube.playlist."""
    parsed = urlparse(url.strip())
    qs = parse_qs(parsed.query)
    list_id = (qs.get("list") or [None])[0]
    if list_id:
        return f"https://www.youtube.com/playlist?list={list_id}"
    return url.strip()


def _is_youtube_playlist_url(url: str) -> bool:
    if not url or not url.startswith(("http://", "https://")):
        return False
    lower = url.lower()
    return ("youtube.com" in lower or "youtu.be" in lower) and (
        "playlist" in lower or "list=" in lower
    )


async def _extract_reply_text(message: Message) -> tuple[str | None, str | None]:
    """Extract raw playlist text from a replied document or text message."""
    reply = message.reply_to_message
    if not reply:
        return None, None
    if reply.document:
        size = getattr(reply.document, "file_size", 0) or 0
        if size > _MAX_PLAYLIST_FILE_BYTES:
            return None, "File too large (max 2 MB text playlist)."
        file_path = None
        try:
            file_path = await nand.download_media(reply)
            if not file_path or not os.path.isfile(file_path):
                return None, "Failed to read the replied file."
            with open(file_path, "rb") as fh:
                raw_bytes = fh.read(_MAX_PLAYLIST_FILE_BYTES)
            return raw_bytes.decode("utf-8", errors="ignore"), None
        finally:
            if file_path and os.path.isfile(file_path):
                try:
                    os.remove(file_path)
                except OSError:
                    pass
    text = reply.text or reply.caption
    if text:
        return text, None
    return None, None


async def _ensure_assistant(_, message: Message, chat_id: int) -> bool:
    """Ensure the assistant userbot is present and unbanned in chat_id."""
    if await is_active_chat(chat_id):
        return True
    userbot = await get_assistant(chat_id)
    try:
        try:
            get = await _assistant_member(userbot, chat_id)
        except ChatAdminRequired:
            await message.reply_text(_["call_1"])
            return False
        if get.status in (ChatMemberStatus.BANNED, ChatMemberStatus.RESTRICTED):
            await message.reply_text(
                _["call_2"].format(
                    nand.mention, userbot.id, userbot.name, userbot.username
                )
            )
            return False
        return True
    except UserNotParticipant:
        if chat_id in links:
            invitelink = links[chat_id]
        elif message.chat.username:
            invitelink = message.chat.username
            try:
                await userbot.resolve_peer(invitelink)
            except Exception:
                pass
        else:
            try:
                invitelink = await nand.export_chat_invite_link(chat_id)
            except ChatAdminRequired:
                await message.reply_text(_["call_1"])
                return False
            except Exception as e:
                await message.reply_text(_["call_3"].format(nand.mention, type(e).__name__))
                return False

        if invitelink.startswith("https://t.me/+"):
            invitelink = invitelink.replace("https://t.me/+", "https://t.me/joinchat/")
        myu = await message.reply_text(_["call_4"].format(nand.mention))
        try:
            await asyncio.sleep(1)
            await userbot.join_chat(invitelink)
        except InviteRequestSent:
            try:
                await nand.approve_chat_join_request(chat_id, userbot.id)
            except Exception as e:
                await message.reply_text(_["call_3"].format(nand.mention, type(e).__name__))
                return False
            await asyncio.sleep(3)
            await myu.edit(_["call_5"].format(nand.mention))
        except UserAlreadyParticipant:
            pass
        except Exception as e:
            await message.reply_text(_["call_3"].format(nand.mention, type(e).__name__))
            return False

        links[chat_id] = invitelink
        try:
            await userbot.get_chat(chat_id)
            await userbot.resolve_peer(chat_id)
        except Exception:
            pass
        return True


async def _resolve_playlist_items(
    entries: list[str], limit: int, user_id: int
) -> tuple[list[str], bool, str]:
    """Resolve user entries (names, YT links, YT playlist, or Spotify URL) up to limit."""
    if len(entries) == 1:
        single = entries[0]
        if _is_youtube_playlist_url(single) and await YouTube.exists(single):
            normalized = _normalize_yt_playlist_url(single)
            yt_ids = await YouTube.playlist(normalized, limit, user_id)
            return yt_ids[:limit], False, "YouTube Playlist"

        if await Spotify.valid(single):
            if "playlist" in single:
                tracks, _ = await Spotify.playlist(single)
                return tracks[:limit], True, "Spotify Playlist"
            if "album" in single:
                tracks, _ = await Spotify.album(single)
                return tracks[:limit], True, "Spotify Album"
            if "artist" in single:
                tracks, _ = await Spotify.artist(single)
                return tracks[:limit], True, "Spotify Artist"
            if "track" in single:
                details, _ = await Spotify.track(single)
                return [details["link"]], True, "Spotify Track"

    resolved: list[str] = []
    for item in entries[:limit]:
        if await Spotify.valid(item):
            if "track" in item:
                details, _ = await Spotify.track(item)
                resolved.append(details["link"])
                continue
            if "playlist" in item or "album" in item or "artist" in item:
                sub_items, _, _ = await _resolve_playlist_items(
                    [item], limit - len(resolved), user_id
                )
                resolved.extend(sub_items)
                if len(resolved) >= limit:
                    break
                continue
        if _is_youtube_playlist_url(item) and await YouTube.exists(item):
            yt_ids = await YouTube.playlist(
                _normalize_yt_playlist_url(item), limit - len(resolved), user_id
            )
            for vid in yt_ids:
                resolved.append(f"https://www.youtube.com/watch?v={vid}")
                if len(resolved) >= limit:
                    break
            if len(resolved) >= limit:
                break
            continue
        resolved.append(item)
        if len(resolved) >= limit:
            break
    return resolved[:limit], True, "Custom Playlist"


def _usage_text(limit: int) -> str:
    return (
        f"» <b>Usage:</b>\n"
        f"• <code>/playlist song one , song two , https://youtu.be/...</code>\n"
        f"• Reply to a <code>.txt</code> playlist file with <code>/playlist</code>\n"
        f"• <code>/playlist &lt;YouTube or Spotify playlist link&gt;</code>\n\n"
        f"Use <code>/vplaylist</code> for video · Stream <code>-</code> / <code>+</code> seek buttons are admin-only.\n"
        f"Current limit: <b>{limit}</b> songs."
    )


@nand.on_message(
    filters.command(
        [
            "playlist",
            "vplaylist",
            "cplaylist",
            "cvplaylist",
            "plalist",
            "vplalist",
            "cplalist",
            "cvplalist",
        ]
    )
    & filters.group
    & ~BANNED_USERS
)
async def custom_playlist_command(client, message: Message):
    try:
        language = await get_lang(message.chat.id)
        _ = get_string(language)

        if message.sender_chat:
            upl = InlineKeyboardMarkup(
                [[InlineKeyboardButton(text="ʜᴏᴡ ᴛᴏ ғɪx ?", callback_data="AnonymousAdmin")]]
            )
            return await message.reply_text(_["general_3"], reply_markup=upl)

        if await is_maintenance() is False:
            if message.from_user.id not in SUDOERS:
                return await message.reply_text(
                    text=(
                        f"{nand.mention} ɪs ᴜɴᴅᴇʀ ᴍᴀɪɴᴛᴇɴᴀɴᴄᴇ, ᴠɪsɪᴛ "
                        f"<a href={SUPPORT_CHAT}>sᴜᴘᴘᴏʀᴛ ᴄʜᴀᴛ</a> ғᴏʀ ᴋɴᴏᴡɪɴɢ ᴛʜᴇ ʀᴇᴀsᴏɴ."
                    )
                )

        cmd = message.command[0].lower()
        channel = cmd.startswith("c")
        if channel:
            chat_id = await get_cmode(message.chat.id)
            if chat_id is None:
                return await message.reply_text(_["setting_7"])
            try:
                await nand.get_chat(chat_id)
            except Exception:
                return await message.reply_text(_["cplay_4"])
        else:
            chat_id = message.chat.id

        playty = await get_playtype(message.chat.id)
        if playty != "Everyone" and message.from_user.id not in SUDOERS:
            admins = adminlist.get(message.chat.id)
            if not admins:
                return await message.reply_text(_["admin_13"])
            if message.from_user.id not in admins:
                return await message.reply_text(_["play_4"])

        raw_msg = message.text or ""
        video = cmd.startswith("v") or cmd.startswith("cv") or bool(
            re.search(r"(?:^|\s)-v(?=\s|$)", raw_msg)
        )
        limit = _playlist_limit()

        arg_text = raw_msg.split(None, 1)[1] if len(raw_msg.split(None, 1)) > 1 else ""
        if arg_text.strip():
            raw_input = arg_text
        else:
            raw_input, reply_err = await _extract_reply_text(message)
            if reply_err:
                return await message.reply_text(reply_err)

        entries = parse_playlist_entries(raw_input or "", limit=limit)
        if not entries:
            return await message.reply_text(_usage_text(limit))

        if not await _ensure_assistant(_, message, chat_id):
            return

        mystic = await message.reply_text(_["play_1"])
        try:
            items, spotify_flag, log_kind = await _resolve_playlist_items(
                entries, limit, message.from_user.id
            )
            if not items:
                return await mystic.edit_text(_["play_3"])

            await stream(
                _,
                mystic,
                message.from_user.id,
                items,
                chat_id,
                message.from_user.first_name,
                message.chat.id,
                video=video,
                streamtype="playlist",
                spotify=spotify_flag,
                forceplay=None,
            )
        except Exception as e:
            err_type = type(e).__name__
            if err_type == "AssistantErr":
                return await mystic.edit_text(str(e))
            LOGGER(__name__).error(
                "Playlist command failed: %s: %s", err_type, e, exc_info=e
            )
            await report_play_error("Playlist command failed", mystic, e)
            return await mystic.edit_text(_["general_2"].format(f"{err_type}: {e}"))

        return await play_logs(message, streamtype=log_kind)
    except RPCError as e:
        if not _write_forbidden(e, message.chat.id):
            raise
