import html
import json
import re

import aiohttp
import spotipy
from spotipy.oauth2 import SpotifyClientCredentials
from py_yt import VideosSearch

import config


def _playlist_limit() -> int:
    try:
        return max(1, int(getattr(config, "PLAYLIST_FETCH_LIMIT", 6) or 6))
    except (TypeError, ValueError):
        return 6


class SpotifyAPI:
    def __init__(self):
        self.regex = r"^(https:\/\/open\.spotify\.com\/)(.*)$"
        self.client_id = config.SPOTIFY_CLIENT_ID
        self.client_secret = config.SPOTIFY_CLIENT_SECRET
        if config.SPOTIFY_CLIENT_ID and config.SPOTIFY_CLIENT_SECRET:
            self.client_credentials_manager = SpotifyClientCredentials(
                self.client_id, self.client_secret
            )
            self.spotify = spotipy.Spotify(
                client_credentials_manager=self.client_credentials_manager
            )
        else:
            self.spotify = None

    async def valid(self, link: str):
        if re.search(self.regex, link or ""):
            return True
        return False

    @staticmethod
    def _extract_id(url: str) -> tuple[str, str]:
        match = re.search(
            r"open\.spotify\.com/(?:intl-[^/]+/)?(track|playlist|album|artist)/([A-Za-z0-9]+)",
            url,
        )
        if not match:
            raise ValueError(f"Unsupported Spotify URL: {url}")
        return match.group(1), match.group(2)

    async def _fetch_embed_entity(self, kind: str, item_id: str) -> dict:
        embed_url = f"https://open.spotify.com/embed/{kind}/{item_id}"
        headers = {
            "User-Agent": (
                "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
            )
        }
        timeout = aiohttp.ClientTimeout(total=15)
        async with aiohttp.ClientSession(timeout=timeout) as session:
            async with session.get(embed_url, headers=headers) as resp:
                if resp.status != 200:
                    raise RuntimeError(f"Spotify embed HTTP {resp.status}")
                page = await resp.text()
        next_match = re.search(
            r'<script[^>]*id="__NEXT_DATA__"[^>]*>(.*?)</script>', page, re.S
        )
        if not next_match:
            raise RuntimeError("Spotify embed payload missing __NEXT_DATA__")
        payload = json.loads(html.unescape(next_match.group(1)))
        entity = (
            payload.get("props", {})
            .get("pageProps", {})
            .get("state", {})
            .get("data", {})
            .get("entity", {})
        )
        if not entity:
            raise RuntimeError("Spotify embed entity missing")
        return entity

    @staticmethod
    def _format_embed_track(item: dict) -> str:
        title = (item.get("title") or item.get("name") or "").strip()
        subtitle = (item.get("subtitle") or "").strip()
        if not title:
            return ""
        if subtitle and "Various Artists" not in subtitle:
            return f"{title} {subtitle}"
        return title

    async def track(self, link: str):
        info = ""
        if self.spotify is not None:
            track = self.spotify.track(link)
            info = track["name"]
            for artist in track["artists"]:
                fetched = f' {artist["name"]}'
                if "Various Artists" not in fetched:
                    info += fetched
        else:
            kind, item_id = self._extract_id(link)
            entity = await self._fetch_embed_entity(kind, item_id)
            info = self._format_embed_track(entity)
        results = VideosSearch(info, limit=1)
        ytlink = title = vidid = duration_min = thumbnail = ""
        for result in (await results.next())["result"]:
            ytlink = result["link"]
            title = result["title"]
            vidid = result["id"]
            duration_min = result["duration"]
            thumbnail = result["thumbnails"][0]["url"].split("?")[0]
        track_details = {
            "title": title,
            "link": ytlink,
            "vidid": vidid,
            "duration_min": duration_min,
            "thumb": thumbnail,
        }
        return track_details, vidid

    async def playlist(self, url):
        limit = _playlist_limit()
        if self.spotify is not None:
            playlist = self.spotify.playlist(url)
            playlist_id = playlist["id"]
            results = []
            for item in playlist["tracks"]["items"]:
                if len(results) >= limit:
                    break
                music_track = item.get("track")
                if not music_track:
                    continue
                info = music_track["name"]
                for artist in music_track["artists"]:
                    fetched = f' {artist["name"]}'
                    if "Various Artists" not in fetched:
                        info += fetched
                results.append(info)
            return results, playlist_id

        kind, item_id = self._extract_id(url)
        entity = await self._fetch_embed_entity(kind, item_id)
        results = []
        for item in entity.get("trackList") or []:
            if len(results) >= limit:
                break
            formatted = self._format_embed_track(item)
            if formatted:
                results.append(formatted)
        return results, item_id

    async def album(self, url):
        limit = _playlist_limit()
        if self.spotify is not None:
            album = self.spotify.album(url)
            album_id = album["id"]
            results = []
            for item in album["tracks"]["items"]:
                if len(results) >= limit:
                    break
                info = item["name"]
                for artist in item["artists"]:
                    fetched = f' {artist["name"]}'
                    if "Various Artists" not in fetched:
                        info += fetched
                results.append(info)
            return results, album_id

        kind, item_id = self._extract_id(url)
        entity = await self._fetch_embed_entity(kind, item_id)
        results = []
        for item in entity.get("trackList") or []:
            if len(results) >= limit:
                break
            formatted = self._format_embed_track(item)
            if formatted:
                results.append(formatted)
        return results, item_id

    async def artist(self, url):
        limit = _playlist_limit()
        if self.spotify is not None:
            artistinfo = self.spotify.artist(url)
            artist_id = artistinfo["id"]
            results = []
            artisttoptracks = self.spotify.artist_top_tracks(url)
            for item in artisttoptracks["tracks"]:
                if len(results) >= limit:
                    break
                info = item["name"]
                for artist in item["artists"]:
                    fetched = f' {artist["name"]}'
                    if "Various Artists" not in fetched:
                        info += fetched
                results.append(info)
            return results, artist_id

        kind, item_id = self._extract_id(url)
        entity = await self._fetch_embed_entity(kind, item_id)
        results = []
        for item in entity.get("trackList") or []:
            if len(results) >= limit:
                break
            formatted = self._format_embed_track(item)
            if formatted:
                results.append(formatted)
        return results, item_id
