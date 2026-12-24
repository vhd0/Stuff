#!/usr/bin/env python3
# -*- coding: utf-8 -*-
from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime
import json
import logging
import os
from pathlib import Path
import re
import sys
import time
import unicodedata
from typing import Any
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import aiohttp

SOURCES: dict[str, str] = {
    "dltivi": "https://raw.githubusercontent.com/DinhLap96/ListTivi/refs/heads/main/ListTiVi/dltivi_v2.ndl",
    "vietng": "https://raw.githubusercontent.com/vietng228/m3u/refs/heads/main/test.m3u",
    "iptv_org": "https://raw.githubusercontent.com/iptv-org/iptv/refs/heads/master/streams/vn.m3u",
    "vmttv": "https://raw.githubusercontent.com/vuminhthanh12/vuminhthanh12/refs/heads/main/vmttv",
}

DEFAULT_EPG_XML_URLS = [
    "https://epg.io.vn/epg.xml",
    "http://lichphatsong.xyz/schedule/epg.xml",
    "https://lichphatsong.io.vn/epg.xml",
]
EPG_XML_URLS = [
    item.strip()
    for item in os.getenv("EPG_XML_URLS", ",".join(DEFAULT_EPG_XML_URLS)).split(",")
    if item.strip()
]
EPG_CACHE_PATH = Path(os.getenv("EPG_CACHE_PATH", "m3u/epgiovn.json"))
OUTPUT_PATH = Path(os.getenv("OUTPUT_PATH", "m3u/listtivi.m3u"))

SOURCE_TIMEOUT = float(os.getenv("SOURCE_TIMEOUT", "25"))
CHECK_TIMEOUT = float(os.getenv("CHECK_TIMEOUT", "10"))
CHECK_CONCURRENCY = max(1, int(os.getenv("CHECK_CONCURRENCY", "40")))
STREAM_CHECK = os.getenv("STREAM_CHECK", "true").strip().lower() not in {"0", "false", "no", "off"}
MAX_RETRIES = max(0, int(os.getenv("MAX_RETRIES", "2")))

USER_AGENT = "Mozilla/5.0 (compatible; IPTVPlaylistBuilder/2.0)"
DEFAULT_CHECK_USER_AGENTS = [
    "OTT Navigator/1.7.5.2 (Linux;Android 14) ExoPlayerLib/2.19.1",
    "ExoPlayerLib/2.19.1 (Linux;Android 14)",
    "VLC/3.0.21 LibVLC/3.0.21",
    "Mozilla/5.0 (Linux; Android 14; Android TV) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
]
CHECK_USER_AGENTS = [
    value.strip()
    for value in os.getenv("CHECK_USER_AGENTS", "||".join(DEFAULT_CHECK_USER_AGENTS)).split("||")
    if value.strip()
]

SOURCE_PRIORITY = {"dltivi": 1, "vietng": 2, "iptv_org": 3, "vmttv": 4}
OTT_HOST_MARKERS = (
    "fptplay", "fptplaybox", "vtvprime", "tv360", "viettel", "vieon",
    "mytv", "vtvcab", "sctv", "cliptv", "kplus", "k-plus", "onplus",
    "vtvdigital.vn", "vtvgolive", "sctvdrm", "seenow.vn",
    "mytvnet.vn", "fptplay.net", "fptplay53.net",
)

GROUP_ORDER = [
    "VTV", "VTVCab ON", "HTV", "HTVC", "SCTV",
    "Đặc biệt", "Địa phương", "Quốc Tế", "Khác",
]
GROUP_TITLE_PREFIX = {
    "VTV": "📺 | VTV",
    "VTVCab ON": "🎬 | VTVCab ON",
    "HTV": "📺 | HTV",
    "HTVC": "🎞️ | HTVC",
    "SCTV": "📡 | SCTV",
    "Đặc biệt": "🇻🇳 | Đặc biệt",
    "Địa phương": "🏙️ | Địa phương",
    "Quốc Tế": "🌍 | Quốc Tế",
    "Khác": "📂 | Khác",
}
GENERIC_GROUPS = {"", "truyenhinh", "television", "general", "other", "khac", "unknown"}

LOCAL_MARKERS = (
    "angiang", "bacgiang", "baclieu", "bacninh", "bentre", "binhdinh",
    "binhduong", "binhphuoc", "binhthuan", "camau", "cantho", "caobang",
    "daklak", "daknong", "danang", "dienbien", "dongnai", "dongthap",
    "gialai", "hagiang", "haiduong", "haiphong", "hanoi", "hatinh",
    "haugiang", "hue", "hungyen", "khanhhoa", "kiengiang", "kontum",
    "laichau", "lamdong", "laocai", "langson", "longan", "namdinh",
    "nghean", "ninhbinh", "ninhthuan", "phutho", "phuyen", "quangbinh",
    "quangnam", "quangngai", "quangninh", "quangtri", "soctrang", "sonla",
    "thaibinh", "thainguyen", "thanhhoa", "tayninh", "tiengiang", "travinh",
    "tuyenquang", "vinhlong", "yenbai",
)
SPECIAL_MARKERS = (
    "boxhits", "musicbox", "hitv", "youtv", "tvb", "vietnamtoday",
    "vtvgo phim", "vtvgophim", "bibi", "cine", "golf", "infotv",
    "kids", "onlife", "onmovies", "onmusic", "o2tv", "phimviet",
    "sports", "style", "trending", "vfamily", "viedramas", "giaitri",
)
JUNK_PATTERNS = (
    "test", "backup", "demo", "offline", "undefined", "null",
    "sample", "xxx", "error", "placeholder",
)

_SPACE_RE = re.compile(r"\s+")
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_EPG_SUFFIX_RE = re.compile(r"\.vn@(?:hd|sd|fhd|uhd)$", re.I)
_EPG_ANY_SUFFIX_RE = re.compile(r"\.vn@.*$", re.I)
_ID_QUAL_RE = re.compile(r"(?:[_-](?:hd|sd|fhd|uhd|720p|1080p))$", re.I)
_ATTR_RE = re.compile(r'([\w-]+)="([^"]*)"')
_FM_RE = re.compile(r"(?:^|\b)fm(?:$|\b)|\b\d{2,3}(?:[.,]\d)?\s*fm\b", re.I)
_PAREN_QUAL_RE = re.compile(r"\s*\([^)]*(?:\d{3,4}\s*p|\d{3,4}i|geo.?blocked|not 24/7|backup)[^)]*\)\s*", re.I)
_BRACKET_QUAL_RE = re.compile(r"\s*\[[^]]*(?:geo.?blocked|not 24/7|backup|\d{3,4}\s*p)[^]]*\]\s*", re.I)
_GEO_RE = re.compile(r"\b(?:geo.?blocked|not 24/7|backup)\b", re.I)
_TRAIL_QUAL_RE = re.compile(r"\s+(?:HD|SD|FHD|UHD|4K|2K)$", re.I)
_NUM_SPLIT_RE = re.compile(r"(\d+)")


@dataclass(slots=True)
class Channel:
    name: str
    url: str
    source: str
    tvg_id: str = ""
    logo: str = ""
    group: str = "Khác"
    canon_key: str = ""
    latency_ms: float = 1e9
    epg_name: str = ""
    epg_key: str = ""
    stream_options: list[str] | None = None
    health_status: int = 1


def clean_text(value: Any) -> str:
    if value is None:
        return ""
    return _SPACE_RE.sub(" ", str(value)).strip()


def strip_accents_key(value: Any) -> str:
    text = unicodedata.normalize("NFKD", clean_text(value).casefold()).replace("đ", "d")
    text = "".join(c for c in text if not unicodedata.combining(c))
    return _NON_ALNUM_RE.sub("", text)


def valid_http_url(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        parsed = urlparse(value.strip())
        return parsed.scheme in {"http", "https"} and bool(parsed.netloc)
    except Exception:
        return False


def is_junk_channel(name: str, url: str) -> bool:
    key = strip_accents_key(name)
    return not key or not valid_http_url(url) or any(t in key for t in JUNK_PATTERNS)


def is_radio_channel(name: str, group: str = "") -> bool:
    name_key = strip_accents_key(name)
    group_key = strip_accents_key(group)
    if group_key in {"fm", "radio", "radiofm", "radiostation"} or "radio" in name_key:
        return True
    if re.fullmatch(r"vov[1-5]|vovgiaothong|vovgt|voh(?:fm)?|xonefm", name_key):
        return True
    return bool(_FM_RE.search(clean_text(name)))


def _strip_quality_suffix(value: str) -> str:
    text = _PAREN_QUAL_RE.sub(" ", clean_text(value))
    text = _BRACKET_QUAL_RE.sub(" ", text)
    text = _GEO_RE.sub(" ", text)
    return clean_text(_TRAIL_QUAL_RE.sub("", text))


def normalize_channel_key(name: str, tvg_id: str = "") -> str:
    clean_name = _strip_quality_suffix(name)
    name_key = strip_accents_key(clean_name)
    id_base = _ID_QUAL_RE.sub("", _EPG_ANY_SUFFIX_RE.sub("", clean_text(tvg_id)))
    id_key = strip_accents_key(id_base)

    if name_key:
        for pat in (r"(vtv\d{1,2})(?:hd|sd|fhd|uhd|4k|2k)?", r"(sctv\d{1,2})(?:hd|sd|fhd|uhd)?", r"(htv\d{1,2})(?:hd|sd|fhd|uhd)?"):
            m = re.fullmatch(pat, name_key)
            if m:
                return m.group(1)
        local = re.fullmatch(r"(.+?)(?:tv)?(\d+)", name_key)
        if local and local.group(2) == "1":
            base = local.group(1)
            if any(marker in base for marker in LOCAL_MARKERS):
                return base
        local_tv = re.fullmatch(r"(.+?)tv(\d+)", name_key)
        if local_tv and any(marker in local_tv.group(1) for marker in LOCAL_MARKERS):
            return local_tv.group(1) + local_tv.group(2)
        return name_key
    return id_key


def infer_group(name: str, tvg_id: str = "", explicit: str = "") -> str:
    name_key = strip_accents_key(_strip_quality_suffix(name))
    id_key = strip_accents_key(_EPG_ANY_SUFFIX_RE.sub("", clean_text(tvg_id)))
    combined = f"{id_key} {name_key}".strip()
    supplied_key = strip_accents_key(explicit)

    direct = {
        "vtvcab": "VTVCab ON", "vtvcabon": "VTVCab ON", "vtvcabtv": "VTVCab ON",
        "quocte": "Quốc Tế", "international": "Quốc Tế",
        "internationaltv": "Quốc Tế", "internationalchannels": "Quốc Tế",
        "diaphuong": "Địa phương", "local": "Địa phương", "localtv": "Địa phương",
        "sctv": "SCTV",
        "fm": "FM", "radio": "FM", "radiofm": "FM",
    }
    if supplied_key in direct:
        return direct[supplied_key]
    if "radio" in combined:
        return "FM"
    if (
        id_key in {"antv", "antvhd", "qpvn", "qpvnhd"}
        or name_key in {"antv", "anninhtv", "anninhtruyenhinh", "qpvn", "quocphongvietnam"}
        or name_key.startswith(("anninhtv", "qpvn"))
    ):
        return "Đặc biệt"
    if re.search(r"\bvtv\s*\d", name_key) or re.search(r"vtv\d", combined) or name_key.startswith("vtvgo"):
        return "VTV"
    if "vtvcab" in combined or any(
        t in combined for t in (
            "vtvcabon", "onbibi", "oncine", "ongolf", "oninfotv", "onkids",
            "onlife", "onmovies", "onmusic", "ono2tv", "onphimviet", "onsports",
            "onstyletv", "ontrending", "onvfamily", "onviedramas", "onviegiaitri", "onechannel",
        )
    ):
        return "VTVCab ON"
    if name_key.startswith("htvc") or id_key.startswith("htvc"):
        return "HTVC"
    if name_key.startswith("htv") or id_key.startswith("htv"):
        return "HTV"
    if name_key.startswith("sctv") or id_key.startswith("sctv"):
        return "SCTV"
    if any(marker in combined for marker in LOCAL_MARKERS):
        return "Địa phương"
    if any(marker in combined for marker in SPECIAL_MARKERS) or supplied_key in GENERIC_GROUPS:
        return "Đặc biệt"
    canonical = {strip_accents_key(g): g for g in GROUP_ORDER}
    return canonical.get(supplied_key, "Đặc biệt")


def is_ott_stream_url(url: str) -> bool:
    try:
        parsed = urlparse(url.strip())
        host = (parsed.hostname or "").casefold().rstrip(".")
        full = f"{host}{parsed.path}".casefold()
    except (AttributeError, ValueError):
        full = url.casefold()
    return any(marker in full for marker in OTT_HOST_MARKERS)


def stream_priority(channel: Channel) -> tuple[int, int, int, float]:
    return (
        channel.health_status,
        0 if is_ott_stream_url(channel.url) else 1,
        SOURCE_PRIORITY.get(channel.source, 99),
        channel.latency_ms,
    )


def request_headers() -> dict[str, str]:
    return {
        "User-Agent": USER_AGENT,
        "Accept": "*/*",
        "Accept-Language": "vi-VN,vi;q=0.9,en;q=0.8",
    }


async def fetch_text(session: aiohttp.ClientSession, url: str) -> str:
    last_error: Exception | None = None
    timeout = aiohttp.ClientTimeout(total=SOURCE_TIMEOUT)
    for attempt in range(MAX_RETRIES + 1):
        try:
            async with session.get(url, headers=request_headers(), timeout=timeout, allow_redirects=True) as resp:
                resp.raise_for_status()
                raw = await resp.read()
                return raw.decode("utf-8-sig", errors="replace")
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            last_error = exc
            if attempt < MAX_RETRIES:
                await asyncio.sleep(0.5 * (attempt + 1))
    raise RuntimeError(f"Không tải được {url}: {last_error}")


def parse_m3u(text: str, source: str, allowed_group_keys: set[str] | None = None) -> list[Channel]:
    channels: list[Channel] = []
    pending: dict[str, str] | None = None
    pending_options: list[str] = []

    for raw_line in text.splitlines():
        line = raw_line.strip().lstrip("\ufeff")
        if not line:
            continue
        if line.upper().startswith("#EXTINF"):
            attrs = dict(_ATTR_RE.findall(line))
            display = line.split(",", 1)[1].strip() if "," in line else ""
            pending = {
                "name": display or attrs.get("tvg-name", ""),
                "tvg_id": attrs.get("tvg-id", ""),
                "logo": attrs.get("tvg-logo", ""),
                "group": attrs.get("group-title", ""),
            }
            pending_options = []
        elif pending is not None and line.startswith(("#EXTVLCOPT:", "#KODIPROP:")):
            if line not in pending_options:
                pending_options.append(line)
        elif not line.startswith("#") and pending is not None:
            name = clean_text(pending["name"])
            url = line.strip()
            raw_group = clean_text(pending["group"])
            if allowed_group_keys is not None and strip_accents_key(raw_group) not in allowed_group_keys:
                pending, pending_options = None, []
                continue
            if not is_junk_channel(name, url) and not is_radio_channel(name, raw_group):
                tvg_id = clean_text(pending["tvg_id"])
                channels.append(Channel(
                    name=name,
                    url=url,
                    source=source,
                    tvg_id=tvg_id,
                    logo=clean_text(pending["logo"]),
                    group=infer_group(name, tvg_id, raw_group),
                    stream_options=list(pending_options),
                ))
            pending, pending_options = None, []
    return channels


def parse_ndl(text: str, source: str) -> list[Channel]:
    stripped = text.lstrip("\ufeff \r\n")
    if stripped.startswith("#EXTM3U") or "#EXTINF" in stripped[:500]:
        return parse_m3u(text, source)

    try:
        obj = json.loads(text)
        rows = obj if isinstance(obj, list) else (
            obj.get("channels", obj.get("data", [])) if isinstance(obj, dict) else []
        )
        if isinstance(rows, list):
            out: list[Channel] = []
            for row in rows:
                if not isinstance(row, dict):
                    continue
                name = clean_text(row.get("name") or row.get("title"))
                url = clean_text(row.get("url") or row.get("link") or row.get("stream"))
                raw_group = clean_text(row.get("group", ""))
                if not is_junk_channel(name, url) and not is_radio_channel(name, raw_group):
                    tvg_id = clean_text(row.get("tvg_id") or row.get("tvg-id") or row.get("id"))
                    out.append(Channel(
                        name=name,
                        url=url,
                        source=source,
                        tvg_id=tvg_id,
                        logo=clean_text(row.get("logo") or row.get("tvg-logo")),
                        group=infer_group(name, tvg_id, raw_group),
                    ))
            return out
    except (json.JSONDecodeError, AttributeError):
        pass

    out = []
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith(("#", "//")):
            continue
        parts = [p.strip() for p in re.split(r"\s*\|\s*", line, maxsplit=1)]
        if len(parts) != 2:
            parts = [p.strip() for p in line.split(",", 1)]
        if len(parts) != 2:
            continue
        url, name = parts if (valid_http_url(parts[0]) and not valid_http_url(parts[1])) else (parts[1], parts[0])
        if not is_junk_channel(name, url) and not is_radio_channel(name):
            out.append(Channel(name=clean_text(name), url=url, source=source, group=infer_group(name)))
    return out


def _rows_from_json(obj: Any) -> list[dict[str, Any]]:
    if isinstance(obj, list):
        return [x for x in obj if isinstance(x, dict)]
    if isinstance(obj, dict):
        for key in ("data", "channels", "results", "items"):
            value = obj.get(key)
            if isinstance(value, list):
                return [x for x in value if isinstance(x, dict)]
            if isinstance(value, dict):
                nested = _rows_from_json(value)
                if nested:
                    return nested
    return []


def epg_alias_key(value: Any) -> str:
    text = _ID_QUAL_RE.sub("", _EPG_SUFFIX_RE.sub("", clean_text(value).casefold()))
    return strip_accents_key(_strip_quality_suffix(text))


def epg_alias_keys(value: Any) -> set[str]:
    key = epg_alias_key(value)
    if not key:
        return set()
    keys = {key}
    raw = clean_text(value).casefold()
    if (
        key in {"antv", "anninhtv", "anninhtruyenhinh", "antvaninhtv", "antvanninhtv"}
        or re.search(r"(?<![a-z0-9])antv(?![a-z0-9])", raw)
        or "an ninh tv" in raw
    ):
        keys.add("antv")
    for marker in LOCAL_MARKERS:
        if key in {f"{marker}tv", f"{marker}tv1", f"{marker}1tv", f"{marker}1"}:
            keys.add(marker)
    return keys


def index_epg(obj: Any) -> dict[str, dict[str, str]]:
    index: dict[str, dict[str, str]] = {}
    for row in _rows_from_json(obj):
        ident = clean_text(row.get("id"))
        name = clean_text(row.get("name"))
        logo = clean_text(row.get("logo"))
        group = clean_text(row.get("group"))
        record = {"id": ident, "name": name, "logo": logo, "group": group}
        aliases = {ident, name}
        metadata = row.get("metadata_sources") or []
        if isinstance(metadata, list):
            for item in metadata:
                if isinstance(item, dict):
                    provider_channel = clean_text(item.get("channel"))
                    if provider_channel and not provider_channel.isdigit():
                        aliases.add(provider_channel)
        for candidate in aliases:
            keys = epg_alias_keys(candidate)
            semantic_key = normalize_channel_key(candidate, "")
            if semantic_key:
                keys.add(semantic_key)
            for key in keys:
                prev = index.get(key)
                if prev is None or (not prev.get("logo") and logo):
                    index[key] = record
    return index


def load_epg_cache() -> dict[str, dict[str, str]]:
    if not EPG_CACHE_PATH.exists():
        logging.warning("Không tìm thấy EPG JSON: %s", EPG_CACHE_PATH)
        return {}
    try:
        obj = json.loads(EPG_CACHE_PATH.read_text(encoding="utf-8-sig"))
        idx = index_epg(obj)
        if not idx:
            raise ValueError("JSON rỗng")
        logging.info("Đọc EPG JSON: %s (%d alias)", EPG_CACHE_PATH, len(idx))
        return idx
    except Exception as exc:
        logging.warning("Lỗi đọc EPG JSON %s: %s", EPG_CACHE_PATH, exc)
        return {}


def normalize_channel(
    channel: Channel,
    epg_index: dict[str, dict[str, str]],
    dltivi_logo_index: dict[str, str],
) -> Channel:
    raw_id = clean_text(channel.tvg_id)
    lookup_keys: list[str] = []
    for candidate in (raw_id, channel.name):
        for key in epg_alias_keys(candidate):
            if key not in lookup_keys:
                lookup_keys.append(key)
    semantic_key = normalize_channel_key(channel.name, "")
    if semantic_key and semantic_key not in lookup_keys:
        lookup_keys.append(semantic_key)

    epg = next((epg_index[key] for key in lookup_keys if key in epg_index), None)
    epg_logo = ""
    if epg:
        channel.epg_key = epg_alias_key(epg.get("id", ""))
        channel.epg_name = epg.get("name", "")
        if channel.epg_name:
            channel.name = channel.epg_name
        if not raw_id and epg.get("id"):
            channel.tvg_id = epg["id"]
        if epg.get("group"):
            channel.group = infer_group(channel.name, channel.tvg_id, epg["group"])
        epg_logo = epg.get("logo", "")

    dltivi_logo = ""
    for candidate in (raw_id, channel.name, channel.epg_key, channel.epg_name):
        key = epg_alias_key(candidate)
        if key and valid_http_url(dltivi_logo_index.get(key, "")):
            dltivi_logo = dltivi_logo_index[key]
            break
    if channel.source == "dltivi" and valid_http_url(channel.logo):
        dltivi_logo = channel.logo
    channel.logo = dltivi_logo or (epg_logo if valid_http_url(epg_logo) else "")

    channel.group = infer_group(channel.name, channel.tvg_id, channel.group)
    channel.canon_key = normalize_channel_key(channel.epg_name or channel.name, channel.epg_key or channel.tvg_id)
    return channel


def stream_check_headers(channel: Channel, default_ua: str | None = None) -> dict[str, str]:
    headers = request_headers()
    if default_ua:
        headers["User-Agent"] = default_ua
    for option in channel.stream_options or ():
        if option.startswith("#EXTVLCOPT:"):
            setting = option[10:].strip()
            key, sep, value = setting.partition("=")
            if not sep:
                continue
            key = key.strip().casefold().replace("_", "-")
            value = value.strip().strip('"')
            header_map = {
                "http-user-agent": "User-Agent",
                "http-referrer": "Referer",
                "http-referer": "Referer",
                "http-origin": "Origin",
            }
            if key in header_map and value:
                headers[header_map[key]] = value
        elif option.startswith("#KODIPROP:"):
            setting = option[10:].strip()
            key, sep, value = setting.partition("=")
            if not sep or not key.strip().casefold().endswith(("manifest_headers", "stream_headers")):
                continue
            for pair in re.split(r"[&|]", value):
                hname, hsep, hvalue = pair.partition("=")
                hkey = hname.strip().casefold()
                hmap = {"user-agent": "User-Agent", "referer": "Referer", "origin": "Origin", "cookie": "Cookie"}
                if hsep and hkey in hmap:
                    headers[hmap[hkey]] = hvalue.strip()
    return headers


def is_probable_mpd(url: str, content_type: str, chunk: bytes) -> bool:
    path = urlparse(url).path.casefold()
    sample = chunk[:8192].lstrip(b"\xef\xbb\xbf\x00\t\r\n ").lower()
    mpd_xml = b"<mpd" in sample or b":mpd" in sample
    return (
        "dash+xml" in content_type.casefold()
        or (path.endswith(".mpd") and (mpd_xml or bool(chunk)))
        or mpd_xml
    )


async def check_stream(session: aiohttp.ClientSession, channel: Channel, sem: asyncio.Semaphore) -> bool:
    timeout = aiohttp.ClientTimeout(total=CHECK_TIMEOUT, connect=min(5.0, CHECK_TIMEOUT))
    async with sem:
        declared_ua = stream_check_headers(channel).get("User-Agent", "")
        user_agents = [declared_ua] if declared_ua and declared_ua != USER_AGENT else CHECK_USER_AGENTS
        saw_uncertain = False
        saw_dead = False

        for ua in user_agents:
            headers = stream_check_headers(channel, ua)
            headers["Range"] = "bytes=0-8191"
            try:
                async with session.get(channel.url, headers=headers, timeout=timeout, allow_redirects=True) as resp:
                    status = resp.status
                    if status in (404, 410):
                        saw_dead = True
                        continue
                    if status in (401, 403, 407, 429) or status >= 500 or status not in (200, 206):
                        saw_uncertain = True
                        continue

                    content_type = resp.headers.get("Content-Type", "").lower().split(";", 1)[0].strip()
                    chunk = await resp.content.read(8192)
                    if not chunk:
                        saw_uncertain = True
                        continue
                    if is_probable_mpd(str(resp.url), content_type, chunk):
                        channel.health_status = 0
                        return True

                    prefix = chunk.lstrip(b"\xef\xbb\xbf\x00\t\r\n ").lower()
                    if content_type in {"text/html", "application/xhtml+xml"} or prefix.startswith(
                        (b"<!doctype html", b"<html", b"<head", b"<body")
                    ):
                        saw_uncertain = True
                        continue

                    if prefix[:2048].startswith((b"{", b"[")):
                        try:
                            payload = json.loads(chunk.decode("utf-8-sig", errors="strict"))
                            if isinstance(payload, dict):
                                status_text = str(payload.get("status", "")).casefold()
                                msg = str(payload.get("message", payload.get("error", ""))).casefold()
                                if status_text in {"error", "failed", "fail"} or any(
                                    t in msg for t in (
                                        "not found", "unauthorized", "forbidden", "expired",
                                        "invalid token", "channel unavailable", "stream offline",
                                    )
                                ):
                                    saw_dead = True
                                    continue
                        except (UnicodeDecodeError, json.JSONDecodeError):
                            pass

                    channel.health_status = 0
                    return True
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
                saw_uncertain = True

        channel.health_status = 1
        return True if saw_uncertain or not saw_dead else False


async def validate_streams(session: aiohttp.ClientSession, channels: list[Channel]) -> list[Channel]:
    sem = asyncio.Semaphore(CHECK_CONCURRENCY)

    async def run_one(ch: Channel) -> tuple[Channel, bool]:
        start = time.perf_counter()
        ok = await check_stream(session, ch, sem)
        if ok and ch.health_status == 0:
            ch.latency_ms = (time.perf_counter() - start) * 1000
        return ch, ok

    results = await asyncio.gather(*(run_one(ch) for ch in channels))
    kept = [ch for ch, ok in results if ok]
    confirmed = sum(ch.health_status == 0 for ch in kept)
    logging.info("Stream: giữ %d/%d (xác nhận %d, dự phòng %d)", len(kept), len(channels), confirmed, len(kept) - confirmed)
    return kept


def canonical_stream_url(value: str) -> str:
    parsed = urlparse(value.strip())
    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    port = parsed.port
    if port and not ((scheme == "http" and port == 80) or (scheme == "https" and port == 443)):
        host = f"{host}:{port}"
    if parsed.username or parsed.password:
        auth = parsed.username or ""
        if parsed.password:
            auth += f":{parsed.password}"
        host = f"{auth}@{host}"
    path = parsed.path or "/"
    return f"{scheme}://{host}{path}?{parsed.query}" if parsed.query else f"{scheme}://{host}{path}"


def _prefer_channel_record(old: Channel, new: Channel) -> Channel:
    old_logo = old.logo if old.source == "dltivi" and valid_http_url(old.logo) else ""
    new_logo = new.logo if new.source == "dltivi" and valid_http_url(new.logo) else ""
    winner, other = (new, old) if stream_priority(new) < stream_priority(old) else (old, new)
    winner.tvg_id = winner.tvg_id or other.tvg_id
    winner.epg_key = winner.epg_key or other.epg_key
    winner.epg_name = winner.epg_name or other.epg_name
    winner.canon_key = winner.canon_key or other.canon_key
    winner.group = winner.group if winner.group != "Khác" else other.group
    winner.logo = old_logo or new_logo or winner.logo or other.logo
    winner.stream_options = list(winner.stream_options or [])
    return winner


def deduplicate_urls(channels: list[Channel]) -> list[Channel]:
    by_url: dict[str, Channel] = {}
    order: list[str] = []
    for ch in channels:
        key = canonical_stream_url(ch.url)
        if key not in by_url:
            by_url[key] = ch
            order.append(key)
        else:
            by_url[key] = _prefer_channel_record(by_url[key], ch)
    return [by_url[key] for key in order]


def _channel_identity_aliases(ch: Channel) -> set[str]:
    aliases = {"url:" + canonical_stream_url(ch.url)}
    name_key = normalize_channel_key(ch.epg_name or ch.name, "")
    if name_key:
        aliases.add("name:" + name_key)
    if ch.epg_key:
        aliases.add("epg:" + ch.epg_key)
    if ch.tvg_id:
        id_key = epg_alias_key(ch.tvg_id)
        if id_key:
            aliases.add("id:" + id_key)
    return aliases


def deduplicate_channels(channels: list[Channel]) -> list[Channel]:
    if not channels:
        return []
    parent = list(range(len(channels)))

    def find(i: int) -> int:
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]
        return i

    def union(a: int, b: int) -> None:
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[rb] = ra

    alias_owner: dict[str, int] = {}
    for i, ch in enumerate(channels):
        for alias in _channel_identity_aliases(ch):
            prev = alias_owner.get(alias)
            if prev is None:
                alias_owner[alias] = i
            else:
                union(i, prev)

    components: dict[int, list[Channel]] = {}
    for i, ch in enumerate(channels):
        components.setdefault(find(i), []).append(ch)

    selected: list[Channel] = []
    for records in components.values():
        ranked = sorted(records, key=stream_priority)
        winner = ranked[0]
        for other in ranked[1:]:
            winner = _prefer_channel_record(winner, other)
        selected.append(winner)
    return selected


def natural_channel_sort_key(value: str) -> tuple[Any, ...]:
    text = strip_accents_key(_strip_quality_suffix(value))
    return tuple(int(p) if p.isdigit() else p for p in _NUM_SPLIT_RE.split(text))


def sort_channels(channels: list[Channel]) -> list[Channel]:
    group_rank = {strip_accents_key(group): i for i, group in enumerate(GROUP_ORDER)}
    return sorted(
        channels,
        key=lambda ch: (
            group_rank.get(strip_accents_key(ch.group), len(GROUP_ORDER)),
            natural_channel_sort_key(ch.name),
            ch.canon_key,
        ),
    )


def m3u_quote(value: str) -> str:
    return clean_text(value).replace('"', "'")


def write_m3u(channels: list[Channel], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    epg_value = ",".join(url for url in EPG_XML_URLS if valid_http_url(url))
    header = "#EXTM3U" + (f' url-tvg="{m3u_quote(epg_value)}"' if epg_value else "")
    updated_at = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh")).strftime("%Y-%m-%d %H:%M:%S")
    lines = [header, f"# Vietnam IPTV Playlist by @vhd0. Update at {updated_at} (Asia/Ho_Chi_Minh)"]

    for ch in sort_channels(channels):
        attrs = [f'tvg-id="{m3u_quote(ch.tvg_id)}"']
        if ch.logo:
            attrs.append(f'tvg-logo="{m3u_quote(ch.logo)}"')
        group_name = ch.group or "Khác"
        group_title = GROUP_TITLE_PREFIX.get(group_name, f"📂 | {group_name}")
        attrs.append(f'group-title="{m3u_quote(group_title)}"')
        lines.append(f'#EXTINF:-1 {" ".join(attrs)},{m3u_quote(_strip_quality_suffix(ch.name))}')
        for option in (ch.stream_options or ()):
            if option.startswith(("#EXTVLCOPT:", "#KODIPROP:")):
                lines.append(option)
        lines.append(ch.url)

    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text("\n".join(lines) + "\n", encoding="utf-8")
    temp.replace(path)


async def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s", datefmt="%H:%M:%S")
    epg_index = load_epg_cache()

    connector = aiohttp.TCPConnector(limit=100, ttl_dns_cache=300)
    timeout = aiohttp.ClientTimeout(total=SOURCE_TIMEOUT)
    async with aiohttp.ClientSession(connector=connector, timeout=timeout) as session:
        async def load_source(name: str, url: str) -> list[Channel]:
            try:
                text = await fetch_text(session, url)
                if name == "dltivi":
                    parsed = parse_ndl(text, name)
                elif name == "vmttv":
                    parsed = parse_m3u(text, name, allowed_group_keys={"vtvcab", "sctv", "diaphuong", "quocte"})
                else:
                    parsed = parse_m3u(text, name)
                logging.info("%s: nhận %d kênh", name, len(parsed))
                return parsed
            except Exception as exc:
                logging.error("%s: lỗi tải nguồn: %s", name, exc)
                return []

        channels = [ch for group in await asyncio.gather(*(load_source(k, v) for k, v in SOURCES.items())) for ch in group]
        logging.info("Tổng kênh thô: %d", len(channels))

        dltivi_logo_index: dict[str, str] = {}
        for ch in channels:
            if ch.source == "dltivi" and valid_http_url(ch.logo):
                for alias in (ch.tvg_id, ch.name):
                    key = epg_alias_key(alias)
                    if key:
                        dltivi_logo_index.setdefault(key, ch.logo)

        channels = [
            normalize_channel(ch, epg_index, dltivi_logo_index)
            for ch in channels
            if not is_junk_channel(ch.name, ch.url) and not is_radio_channel(ch.name, ch.group)
        ]
        channels = deduplicate_urls(channels)
        logging.info("Sau khi loại URL trùng: %d", len(channels))

        if STREAM_CHECK:
            channels = await validate_streams(session, channels)
        else:
            logging.warning("Đã tắt kiểm tra stream (STREAM_CHECK=false)")

        channels = sort_channels(deduplicate_channels(channels))
        write_m3u(channels, OUTPUT_PATH)
        logging.info("Hoàn tất: %d kênh -> %s", len(channels), OUTPUT_PATH)
        if not channels:
            logging.error("Playlist rỗng.")
            return 2
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except KeyboardInterrupt:
        print("Đã dừng theo yêu cầu.", file=sys.stderr)
        raise SystemExit(130)
