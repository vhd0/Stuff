
#!/usr/bin/env python3
# -*- coding: utf-8 -*-

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
import logging
import os
from pathlib import Path
import re
import sys
import time
import unicodedata
import xml.etree.ElementTree as ET
from typing import Any
from urllib.parse import urljoin, urlparse
from zoneinfo import ZoneInfo

import aiohttp


SOURCES = {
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
    x.strip()
    for x in os.getenv(
        "EPG_XML_URLS",
        ",".join(DEFAULT_EPG_XML_URLS),
    ).split(",")
    if x.strip()
]

EPG_CACHE_PATH = Path(
    os.getenv("EPG_CACHE_PATH", "m3u/epgiovn.json")
)
STREAM_CACHE_PATH = Path(
    os.getenv("STREAM_CACHE_PATH", "m3u/stream_cache.json")
)
OUTPUT_PATH = Path(
    os.getenv("OUTPUT_PATH", "m3u/listtivi.m3u")
)

SOURCE_TIMEOUT = float(os.getenv("SOURCE_TIMEOUT", "25"))
CHECK_TIMEOUT = float(os.getenv("CHECK_TIMEOUT", "12"))
CHECK_CONCURRENCY = max(1, int(os.getenv("CHECK_CONCURRENCY", "40")))
MAX_RETRIES = max(0, int(os.getenv("MAX_RETRIES", "2")))
CACHE_TTL = max(0, int(os.getenv("CACHE_TTL", "1800")))

STREAM_CHECK = os.getenv(
    "STREAM_CHECK", "true"
).strip().lower() not in {"0", "false", "no", "off"}

USER_AGENT = "Mozilla/5.0 (compatible; IPTVPlaylistBuilder/3.0)"

DEFAULT_CHECK_USER_AGENTS = [
    "OTT Navigator/1.7.5.2 (Linux;Android 14) ExoPlayerLib/2.19.1",
    "ExoPlayerLib/2.19.1 (Linux;Android 14)",
    "VLC/3.0.21 LibVLC/3.0.21",
    "Mozilla/5.0 (Linux; Android 14; Android TV) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
]

CHECK_USER_AGENTS = [
    x.strip()
    for x in os.getenv(
        "CHECK_USER_AGENTS",
        "||".join(DEFAULT_CHECK_USER_AGENTS),
    ).split("||")
    if x.strip()
]

OTT_HOST_MARKERS = (
    "fptplay",
    "fptplaybox",
    "vtvprime",
    "vtvgo",
    "tv360",
    "viettel",
    "vieon",
    "mytv",
    "vtvcab",
    "sctv",
    "cliptv",
    "kplus",
    "k-plus",
    "onplus",
    "vtvdigital.vn",
    "vtvgolive",
    "sctvdrm",
    "seenow.vn",
    "mytvnet.vn",
    "fptplay.net",
    "fptplay53.net",
)

GROUP_ORDER = [
    "VTV",
    "VTVCab ON",
    "HTV",
    "HTVC",
    "SCTV",
    "Đặc biệt",
    "Địa phương",
    "Quốc Tế",
    "Khác",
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

GENERIC_GROUPS = {
    "",
    "truyenhinh",
    "television",
    "general",
    "other",
    "khac",
    "unknown",
}

LOCAL_MARKERS = (
    "angiang", "bacgiang", "baclieu", "bacninh", "bentre",
    "binhdinh", "binhduong", "binhphuoc", "binhthuan",
    "camau", "cantho", "caobang", "daklak", "daknong",
    "danang", "dienbien", "dongnai", "dongthap", "gialai",
    "hagiang", "haiduong", "haiphong", "hanoi", "hatinh",
    "haugiang", "hue", "hungyen", "khanhhoa", "kiengiang",
    "kontum", "laichau", "lamdong", "laocai", "langson",
    "longan", "namdinh", "nghean", "ninhbinh", "ninhthuan",
    "phutho", "phuyen", "quangbinh", "quangnam",
    "quangngai", "quangninh", "quangtri", "soctrang",
    "sonla", "thaibinh", "thainguyen", "thanhhoa",
    "tayninh", "tiengiang", "travinh", "tuyenquang",
    "vinhlong", "yenbai",
)

SPECIAL_MARKERS = (
    "boxhits", "musicbox", "hitv", "youtv", "tvb",
    "vietnamtoday", "vtvgo phim", "vtvgophim", "bibi",
    "cine", "golf", "infotv", "kids", "onlife",
    "onmovies", "onmusic", "o2tv", "phimviet",
    "sports", "style", "trending", "vfamily",
    "viedramas", "giaitri",
)

JUNK_PATTERNS = (
    "test", "backup", "demo", "offline", "undefined",
    "null", "sample", "xxx", "error", "placeholder",
)

QUALITY_PATTERNS = [
    (5, r"(?<![a-z0-9])(?:4k|uhd|2160p|2160i)(?![a-z0-9])|3840\s*x\s*2160"),
    (4, r"(?<![a-z0-9])(?:2k|qhd|1440p)(?![a-z0-9])|2560\s*x\s*1440"),
    (3, r"(?<![a-z0-9])(?:fhd|full[\s._-]*hd|1080p|1080i)(?![a-z0-9])|1920\s*x\s*1080"),
    (2, r"(?<![a-z0-9])(?:720p|720i)(?![a-z0-9])|1280\s*x\s*720"),
    (1, r"(?<![a-z0-9])(?:sd|576p|576i|480p|480i|360p)(?![a-z0-9])"),
]

QUALITY_NAMES = {
    5: "4K",
    4: "2K",
    3: "Full HD",
    2: "HD",
    1: "SD",
    0: "Unknown",
}

_SPACE_RE = re.compile(r"\s+")
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_ATTR_RE = re.compile(r'([\w-]+)="([^"]*)"')
_ID_QUAL_RE = re.compile(
    r"(?:[_-](?:hd|sd|fhd|uhd|720p|1080p|2160p))$",
    re.I,
)
_EPG_SUFFIX_RE = re.compile(r"\.vn@(?:hd|sd|fhd|uhd)$", re.I)
_EPG_ANY_SUFFIX_RE = re.compile(r"\.vn@.*$", re.I)
_FM_RE = re.compile(
    r"(?:^|\b)fm(?:$|\b)|\b\d{2,3}(?:[.,]\d)?\s*fm\b",
    re.I,
)
_PAREN_QUAL_RE = re.compile(
    r"\s*\([^)]*(?:\d{3,4}\s*p|\d{3,4}i|geo.?blocked|not 24/7|backup)[^)]*\)\s*",
    re.I,
)
_BRACKET_QUAL_RE = re.compile(
    r"\s*\[[^]]*(?:geo.?blocked|not 24/7|backup|\d{3,4}\s*p)[^]]*\]\s*",
    re.I,
)
_GEO_RE = re.compile(r"\b(?:geo.?blocked|not 24/7|backup)\b", re.I)
_TRAIL_QUAL_RE = re.compile(
    r"\s+(?:HD|SD|FHD|UHD|4K|2K)$",
    re.I,
)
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
    quality_rank: int = 0
    resolved_url: str = ""


STREAM_CACHE: dict[str, dict[str, Any]] = {}


def clean_text(value: Any) -> str:
    if value is None:
        return ""
    return _SPACE_RE.sub(" ", str(value)).strip()


def strip_accents_key(value: Any) -> str:
    text = unicodedata.normalize(
        "NFKD",
        clean_text(value).casefold(),
    ).replace("đ", "d")

    text = "".join(
        c for c in text
        if not unicodedata.combining(c)
    )

    return _NON_ALNUM_RE.sub("", text)


def valid_http_url(value: Any) -> bool:
    if not isinstance(value, str):
        return False

    try:
        parsed = urlparse(value.strip())
        return (
            parsed.scheme in {"http", "https"}
            and bool(parsed.netloc)
        )
    except (ValueError, AttributeError):
        return False


def canonical_stream_url(value: str) -> str:
    try:
        parsed = urlparse(value.strip())

        scheme = parsed.scheme.lower()
        host = (parsed.hostname or "").lower()
        port = parsed.port

        if port and not (
            (scheme == "http" and port == 80)
            or (scheme == "https" and port == 443)
        ):
            host = f"{host}:{port}"

        if parsed.username or parsed.password:
            auth = parsed.username or ""
            if parsed.password:
                auth += f":{parsed.password}"
            host = f"{auth}@{host}"

        path = parsed.path or "/"

        return (
            f"{scheme}://{host}{path}?{parsed.query}"
            if parsed.query
            else f"{scheme}://{host}{path}"
        )

    except (ValueError, AttributeError):
        return value.strip()


def is_junk_channel(name: str, url: str) -> bool:
    key = strip_accents_key(name)

    return (
        not key
        or not valid_http_url(url)
        or any(word in key for word in JUNK_PATTERNS)
    )


def is_radio_channel(name: str, group: str = "") -> bool:
    name_key = strip_accents_key(name)
    group_key = strip_accents_key(group)

    if group_key in {
        "fm", "radio", "radiofm", "radiostation",
    } or "radio" in name_key:
        return True

    if re.fullmatch(
        r"vov[1-5]|vovgiaothong|vovgt|voh(?:fm)?|xonefm",
        name_key,
    ):
        return True

    return bool(_FM_RE.search(clean_text(name)))


def _strip_quality_suffix(value: str) -> str:
    text = _PAREN_QUAL_RE.sub(" ", clean_text(value))
    text = _BRACKET_QUAL_RE.sub(" ", text)
    text = _GEO_RE.sub(" ", text)
    return clean_text(_TRAIL_QUAL_RE.sub("", text))


def quality_from_text(value: str) -> int:
    text = clean_text(value).casefold()

    for rank, pattern in QUALITY_PATTERNS:
        if re.search(pattern, text, re.I):
            return rank

    return 0


def quality_from_resolution(width: int, height: int) -> int:
    if height >= 2000 or width >= 3500:
        return 5
    if height >= 1400 or width >= 2500:
        return 4
    if height >= 1000 or width >= 1800:
        return 3
    if height >= 650 or width >= 1200:
        return 2
    if height > 0 or width > 0:
        return 1
    return 0


def detect_channel_quality(channel: Channel) -> int:
    return max(
        quality_from_text(channel.name),
        quality_from_text(channel.url),
    )


def normalize_channel_key(name: str, tvg_id: str = "") -> str:
    clean_name = _strip_quality_suffix(name)
    name_key = strip_accents_key(clean_name)

    id_base = _ID_QUAL_RE.sub(
        "",
        _EPG_ANY_SUFFIX_RE.sub("", clean_text(tvg_id)),
    )
    id_key = strip_accents_key(id_base)

    if name_key:
        patterns = (
            r"(vtv\d{1,2})(?:hd|sd|fhd|uhd|4k|2k)?",
            r"(sctv\d{1,2})(?:hd|sd|fhd|uhd)?",
            r"(htv\d{1,2})(?:hd|sd|fhd|uhd)?",
        )

        for pattern in patterns:
            match = re.fullmatch(pattern, name_key)
            if match:
                return match.group(1)

        local = re.fullmatch(r"(.+?)(?:tv)?(\d+)", name_key)

        if local and local.group(2) == "1":
            base = local.group(1)
            if any(marker in base for marker in LOCAL_MARKERS):
                return base

        local_tv = re.fullmatch(r"(.+?)tv(\d+)", name_key)

        if local_tv and any(
            marker in local_tv.group(1)
            for marker in LOCAL_MARKERS
        ):
            return local_tv.group(1) + local_tv.group(2)

        return name_key

    return id_key


def infer_group(
    name: str,
    tvg_id: str = "",
    explicit: str = "",
) -> str:
    name_key = strip_accents_key(
        _strip_quality_suffix(name)
    )
    id_key = strip_accents_key(
        _EPG_ANY_SUFFIX_RE.sub("", clean_text(tvg_id))
    )

    combined = f"{id_key} {name_key}".strip()
    supplied_key = strip_accents_key(explicit)

    direct = {
        "vtvcab": "VTVCab ON",
        "vtvcabon": "VTVCab ON",
        "vtvcabtv": "VTVCab ON",
        "quocte": "Quốc Tế",
        "international": "Quốc Tế",
        "internationaltv": "Quốc Tế",
        "internationalchannels": "Quốc Tế",
        "diaphuong": "Địa phương",
        "local": "Địa phương",
        "localtv": "Địa phương",
        "sctv": "SCTV",
        "fm": "FM",
        "radio": "FM",
        "radiofm": "FM",
    }

    if supplied_key in direct:
        return direct[supplied_key]

    if "radio" in combined:
        return "FM"

    if (
        id_key in {"antv", "antvhd", "qpvn", "qpvnhd"}
        or name_key in {
            "antv", "anninhtv",
            "anninhtruyenhinh",
            "qpvn", "quocphongvietnam",
        }
        or name_key.startswith(("anninhtv", "qpvn"))
    ):
        return "Đặc biệt"

    if (
        re.search(r"vtv\d", name_key)
        or re.search(r"vtv\d", combined)
        or name_key.startswith("vtvgo")
    ):
        return "VTV"

    if "vtvcab" in combined or any(
        x in combined
        for x in (
            "vtvcabon", "onbibi", "oncine", "ongolf",
            "oninfotv", "onkids", "onlife", "onmovies",
            "onmusic", "ono2tv", "onphimviet",
            "onsports", "onstyletv", "ontrending",
            "onvfamily", "onviedramas",
            "onviegiaitri", "onechannel",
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

    if (
        any(marker in combined for marker in SPECIAL_MARKERS)
        or supplied_key in GENERIC_GROUPS
    ):
        return "Đặc biệt"

    canonical = {
        strip_accents_key(group): group
        for group in GROUP_ORDER
    }

    return canonical.get(supplied_key, "Đặc biệt")


def is_ott_stream_url(url: str) -> bool:
    if not url:
        return False

    try:
        parsed = urlparse(url.strip())
        host = (parsed.hostname or "").casefold().rstrip(".")
        full = f"{host}{parsed.path}".casefold()
    except (AttributeError, ValueError):
        full = url.casefold()

    return any(marker in full for marker in OTT_HOST_MARKERS)


def is_ott_channel(channel: Channel) -> bool:
    return (
        is_ott_stream_url(channel.url)
        or is_ott_stream_url(channel.resolved_url)
    )


def stream_priority(channel: Channel) -> tuple:
    return (
        -channel.quality_rank,
        0 if is_ott_channel(channel) else 1,
        channel.health_status,
        channel.latency_ms,
    )


def request_headers() -> dict[str, str]:
    return {
        "User-Agent": USER_AGENT,
        "Accept": "*/*",
        "Accept-Language": "vi-VN,vi;q=0.9,en;q=0.8",
    }


async def fetch_text(
    session: aiohttp.ClientSession,
    url: str,
) -> str:
    last_error: Exception | None = None
    timeout = aiohttp.ClientTimeout(total=SOURCE_TIMEOUT)

    for attempt in range(MAX_RETRIES + 1):
        try:
            async with session.get(
                url,
                headers=request_headers(),
                timeout=timeout,
                allow_redirects=True,
                max_redirects=10,
            ) as resp:
                resp.raise_for_status()
                raw = await resp.read()
                return raw.decode(
                    "utf-8-sig",
                    errors="replace",
                )

        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            last_error = exc

            if attempt < MAX_RETRIES:
                await asyncio.sleep(0.5 * (attempt + 1))

    raise RuntimeError(
        f"Không tải được {url}: {last_error}"
    )


def parse_m3u(
    text: str,
    source: str,
    allowed_group_keys: set[str] | None = None,
) -> list[Channel]:
    channels: list[Channel] = []
    pending: dict[str, str] | None = None
    pending_options: list[str] = []

    for raw_line in text.splitlines():
        line = raw_line.strip().lstrip("\ufeff")

        if not line:
            continue

        if line.upper().startswith("#EXTINF"):
            attrs = dict(_ATTR_RE.findall(line))
            display = (
                line.split(",", 1)[1].strip()
                if "," in line else ""
            )

            pending = {
                "name": display or attrs.get("tvg-name", ""),
                "tvg_id": attrs.get("tvg-id", ""),
                "logo": attrs.get("tvg-logo", ""),
                "group": attrs.get("group-title", ""),
            }

            pending_options = []

        elif pending is not None and line.startswith(
            ("#EXTVLCOPT:", "#KODIPROP:")
        ):
            if line not in pending_options:
                pending_options.append(line)

        elif not line.startswith("#") and pending is not None:
            name = clean_text(pending["name"])
            url = line
            raw_group = clean_text(pending["group"])

            if (
                allowed_group_keys is not None
                and strip_accents_key(raw_group) not in allowed_group_keys
            ):
                pending = None
                pending_options = []
                continue

            if (
                not is_junk_channel(name, url)
                and not is_radio_channel(name, raw_group)
            ):
                tvg_id = clean_text(pending["tvg_id"])

                channels.append(
                    Channel(
                        name=name,
                        url=url,
                        source=source,
                        tvg_id=tvg_id,
                        logo=clean_text(pending["logo"]),
                        group=infer_group(
                            name,
                            tvg_id,
                            raw_group,
                        ),
                        stream_options=list(pending_options),
                    )
                )

            pending = None
            pending_options = []

    return channels


def parse_ndl(text: str, source: str) -> list[Channel]:
    stripped = text.lstrip("\ufeff \r\n")

    if (
        stripped.startswith("#EXTM3U")
        or "#EXTINF" in stripped[:500]
    ):
        return parse_m3u(text, source)

    try:
        obj = json.loads(text)

        rows = (
            obj
            if isinstance(obj, list)
            else obj.get(
                "channels",
                obj.get("data", []),
            )
            if isinstance(obj, dict)
            else []
        )

        if isinstance(rows, list):
            out: list[Channel] = []

            for row in rows:
                if not isinstance(row, dict):
                    continue

                name = clean_text(
                    row.get("name") or row.get("title")
                )
                url = clean_text(
                    row.get("url")
                    or row.get("link")
                    or row.get("stream")
                )
                raw_group = clean_text(row.get("group", ""))

                if (
                    is_junk_channel(name, url)
                    or is_radio_channel(name, raw_group)
                ):
                    continue

                tvg_id = clean_text(
                    row.get("tvg_id")
                    or row.get("tvg-id")
                    or row.get("id")
                )

                out.append(
                    Channel(
                        name=name,
                        url=url,
                        source=source,
                        tvg_id=tvg_id,
                        logo=clean_text(
                            row.get("logo")
                            or row.get("tvg-logo")
                        ),
                        group=infer_group(
                            name,
                            tvg_id,
                            raw_group,
                        ),
                    )
                )

            return out

    except (json.JSONDecodeError, AttributeError):
        pass

    out = []

    for raw in text.splitlines():
        line = raw.strip()

        if not line or line.startswith(("#", "//")):
            continue

        parts = [
            p.strip()
            for p in re.split(r"\s*\|\s*", line, maxsplit=1)
        ]

        if len(parts) != 2:
            parts = [
                p.strip()
                for p in line.split(",", 1)
            ]

        if len(parts) != 2:
            continue

        if valid_http_url(parts[0]) and not valid_http_url(parts[1]):
            url, name = parts
        else:
            name, url = parts

        if (
            not is_junk_channel(name, url)
            and not is_radio_channel(name)
        ):
            out.append(
                Channel(
                    name=clean_text(name),
                    url=url,
                    source=source,
                    group=infer_group(name),
                )
            )

    return out


def _rows_from_json(obj: Any) -> list[dict[str, Any]]:
    if isinstance(obj, list):
        return [x for x in obj if isinstance(x, dict)]

    if isinstance(obj, dict):
        for key in ("data", "channels", "results", "items"):
            value = obj.get(key)

            if isinstance(value, list):
                return [
                    x for x in value
                    if isinstance(x, dict)
                ]

            if isinstance(value, dict):
                nested = _rows_from_json(value)
                if nested:
                    return nested

    return []


def epg_alias_key(value: Any) -> str:
    text = _ID_QUAL_RE.sub(
        "",
        _EPG_SUFFIX_RE.sub(
            "",
            clean_text(value).casefold(),
        ),
    )

    return strip_accents_key(
        _strip_quality_suffix(text)
    )


def epg_alias_keys(value: Any) -> set[str]:
    key = epg_alias_key(value)

    if not key:
        return set()

    keys = {key}
    raw = clean_text(value).casefold()

    if (
        key in {
            "antv", "anninhtv", "anninhtruyenhinh",
            "antvaninhtv", "antvanninhtv",
        }
        or re.search(
            r"(?<![a-z0-9])antv(?![a-z0-9])",
            raw,
        )
        or "an ninh tv" in raw
    ):
        keys.add("antv")

    for marker in LOCAL_MARKERS:
        if key in {
            f"{marker}tv",
            f"{marker}tv1",
            f"{marker}1tv",
            f"{marker}1",
        }:
            keys.add(marker)

    return keys


def index_epg(obj: Any) -> dict[str, dict[str, str]]:
    index: dict[str, dict[str, str]] = {}

    for row in _rows_from_json(obj):
        ident = clean_text(row.get("id"))
        name = clean_text(row.get("name"))
        logo = clean_text(row.get("logo"))
        group = clean_text(row.get("group"))

        record = {
            "id": ident,
            "name": name,
            "logo": logo,
            "group": group,
        }

        aliases = {ident, name}
        metadata = row.get("metadata_sources") or []

        if isinstance(metadata, list):
            for item in metadata:
                if isinstance(item, dict):
                    provider_channel = clean_text(
                        item.get("channel")
                    )

                    if provider_channel and not provider_channel.isdigit():
                        aliases.add(provider_channel)

        for candidate in aliases:
            keys = epg_alias_keys(candidate)
            semantic_key = normalize_channel_key(candidate)

            if semantic_key:
                keys.add(semantic_key)

            for key in keys:
                prev = index.get(key)

                if prev is None or (
                    not prev.get("logo") and logo
                ):
                    index[key] = record

    return index


def load_epg_cache() -> dict[str, dict[str, str]]:
    if not EPG_CACHE_PATH.exists():
        logging.warning(
            "Không tìm thấy EPG JSON: %s",
            EPG_CACHE_PATH,
        )
        return {}

    try:
        obj = json.loads(
            EPG_CACHE_PATH.read_text(encoding="utf-8-sig")
        )

        idx = index_epg(obj)

        if not idx:
            raise ValueError("JSON rỗng")

        logging.info(
            "Đọc EPG JSON: %s (%d alias)",
            EPG_CACHE_PATH,
            len(idx),
        )

        return idx

    except Exception as exc:
        logging.warning(
            "Lỗi đọc EPG JSON %s: %s",
            EPG_CACHE_PATH,
            exc,
        )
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

    semantic_key = normalize_channel_key(channel.name)

    if semantic_key and semantic_key not in lookup_keys:
        lookup_keys.append(semantic_key)

    epg = next(
        (
            epg_index[key]
            for key in lookup_keys
            if key in epg_index
        ),
        None,
    )

    epg_logo = ""

    if epg:
        channel.epg_key = epg_alias_key(
            epg.get("id", "")
        )
        channel.epg_name = epg.get("name", "")

        if channel.epg_name:
            channel.name = channel.epg_name

        if not raw_id and epg.get("id"):
            channel.tvg_id = epg["id"]

        if epg.get("group"):
            channel.group = infer_group(
                channel.name,
                channel.tvg_id,
                epg["group"],
            )

        epg_logo = epg.get("logo", "")

    dltivi_logo = ""

    for candidate in (
        raw_id,
        channel.name,
        channel.epg_key,
        channel.epg_name,
    ):
        key = epg_alias_key(candidate)

        if key and valid_http_url(
            dltivi_logo_index.get(key, "")
        ):
            dltivi_logo = dltivi_logo_index[key]
            break

    if (
        channel.source == "dltivi"
        and valid_http_url(channel.logo)
    ):
        dltivi_logo = channel.logo

    channel.logo = (
        dltivi_logo
        or (
            epg_logo
            if valid_http_url(epg_logo)
            else ""
        )
    )

    channel.group = infer_group(
        channel.name,
        channel.tvg_id,
        channel.group,
    )

    channel.canon_key = normalize_channel_key(
        channel.epg_name or channel.name,
        channel.epg_key or channel.tvg_id,
    )

    return channel


def stream_check_headers(
    channel: Channel,
    default_ua: str | None = None,
) -> dict[str, str]:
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

            if (
                not sep
                or not key.strip().casefold().endswith(
                    ("manifest_headers", "stream_headers")
                )
            ):
                continue

            for pair in re.split(r"[&|]", value):
                hname, hsep, hvalue = pair.partition("=")
                hkey = hname.strip().casefold()

                hmap = {
                    "user-agent": "User-Agent",
                    "referer": "Referer",
                    "origin": "Origin",
                    "cookie": "Cookie",
                }

                if hsep and hkey in hmap:
                    headers[hmap[hkey]] = hvalue.strip()

    return headers


def cache_key(channel: Channel) -> str:
    headers = stream_check_headers(channel)

    # Không lưu thông tin xác thực vào cache.
    fingerprint = json.dumps(
        headers,
        sort_keys=True,
        ensure_ascii=False,
    )

    raw = (
        canonical_stream_url(channel.url)
        + "|"
        + fingerprint
    )

    return hashlib.sha256(
        raw.encode("utf-8")
    ).hexdigest()


def load_stream_cache() -> None:
    global STREAM_CACHE

    if not STREAM_CACHE_PATH.exists():
        STREAM_CACHE = {}
        return

    try:
        obj = json.loads(
            STREAM_CACHE_PATH.read_text(
                encoding="utf-8-sig"
            )
        )

        STREAM_CACHE = (
            obj if isinstance(obj, dict) else {}
        )

        logging.info(
            "Đọc stream cache: %d bản ghi",
            len(STREAM_CACHE),
        )

    except Exception as exc:
        logging.warning(
            "Không đọc được stream cache: %s",
            exc,
        )
        STREAM_CACHE = {}


def save_stream_cache() -> None:
    STREAM_CACHE_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    now = time.time()

    cleaned = {
        key: value
        for key, value in STREAM_CACHE.items()
        if isinstance(value, dict)
        and now - float(value.get("checked_at", 0))
        <= max(CACHE_TTL, 86400)
    }

    temp = STREAM_CACHE_PATH.with_suffix(
        STREAM_CACHE_PATH.suffix + ".tmp"
    )

    temp.write_text(
        json.dumps(
            cleaned,
            ensure_ascii=False,
            separators=(",", ":"),
        ),
        encoding="utf-8",
    )

    temp.replace(STREAM_CACHE_PATH)


def get_cached_stream(
    channel: Channel,
) -> dict[str, Any] | None:
    if CACHE_TTL <= 0:
        return None

    item = STREAM_CACHE.get(cache_key(channel))

    if not isinstance(item, dict):
        return None

    age = time.time() - float(
        item.get("checked_at", 0)
    )

    if age > CACHE_TTL:
        return None

    if not item.get("valid"):
        return None

    return item


def update_stream_cache(
    channel: Channel,
) -> None:
    STREAM_CACHE[cache_key(channel)] = {
        "valid": channel.health_status == 0,
        "quality": channel.quality_rank,
        "resolved_url": channel.resolved_url,
        "latency_ms": channel.latency_ms,
        "checked_at": time.time(),
    }


async def request_bytes(
    session: aiohttp.ClientSession,
    url: str,
    headers: dict[str, str],
    timeout: aiohttp.ClientTimeout,
    limit: int = 262144,
) -> tuple[int, str, str, str, bytes]:
    async with session.get(
        url,
        headers=headers,
        timeout=timeout,
        allow_redirects=True,
        max_redirects=10,
    ) as resp:
        chunk = await resp.content.read(limit)

        return (
            resp.status,
            resp.headers.get("Content-Type", ""),
            str(resp.url),
            resp.headers.get("Content-Range", ""),
            chunk,
        )


def is_html_or_error(
    content_type: str,
    chunk: bytes,
) -> bool:
    ct = content_type.casefold()
    prefix = chunk.lstrip(
        b"\xef\xbb\xbf\x00\t\r\n "
    ).lower()

    if any(
        x in ct
        for x in (
            "text/html",
            "application/xhtml+xml",
            "application/json",
        )
    ):
        return True

    if prefix.startswith(
        (
            b"<!doctype html",
            b"<html",
            b"<head",
            b"<body",
            b"{",
            b"[",
        )
    ):
        return True

    return False


def is_video_payload(
    content_type: str,
    chunk: bytes,
) -> bool:
    if not chunk or is_html_or_error(content_type, chunk):
        return False

    ct = content_type.casefold()
    prefix = chunk.lstrip(
        b"\xef\xbb\xbf\x00\t\r\n "
    )

    if b"#EXTM3U" in prefix[:100]:
        return True

    if (
        b"<MPD" in prefix[:8192]
        or b":MPD" in prefix[:8192]
    ):
        return True

    if (
        "video/" in ct
        or "audio/" in ct
        or "application/vnd.apple.mpegurl" in ct
        or "application/x-mpegurl" in ct
        or "application/dash+xml" in ct
    ):
        return True

    if chunk.startswith(b"\x47"):
        return True

    if (
        b"ftyp" in chunk[:32]
        or b"moof" in chunk[:64]
        or b"styp" in chunk[:64]
    ):
        return True

    if chunk.startswith(
        (
            b"ID3",
            b"\x00\x00\x01\xba",
            b"\x00\x00\x01\xb3",
        )
    ):
        return True

    return False


def hls_attributes(line: str) -> dict[str, str]:
    value = line.split(":", 1)[-1]
    result: dict[str, str] = {}

    pattern = re.compile(
        r'([A-Z0-9-]+)=("[^"]*"|[^,]*)',
        re.I,
    )

    for match in pattern.finditer(value):
        result[match.group(1).upper()] = (
            match.group(2).strip('"')
        )

    return result


def parse_hls_master(
    data: bytes,
    base_url: str,
) -> tuple[int, str] | None:
    text = data.decode(
        "utf-8-sig",
        errors="ignore",
    )

    lines = [
        line.strip()
        for line in text.splitlines()
        if line.strip()
    ]

    if not any(
        line.startswith("#EXT-X-STREAM-INF")
        for line in lines
    ):
        return None

    variants: list[tuple[int, int, str]] = []

    for i, line in enumerate(lines):
        if not line.startswith("#EXT-X-STREAM-INF"):
            continue

        attrs = hls_attributes(line)

        resolution = attrs.get("RESOLUTION", "")
        width = height = 0

        match = re.search(
            r"(\d+)\s*x\s*(\d+)",
            resolution,
            re.I,
        )

        if match:
            width = int(match.group(1))
            height = int(match.group(2))

        quality = quality_from_resolution(
            width,
            height,
        )

        try:
            bandwidth = int(
                attrs.get(
                    "AVERAGE-BANDWIDTH",
                    attrs.get("BANDWIDTH", "0"),
                )
            )
        except ValueError:
            bandwidth = 0

        variant_url = ""

        for next_line in lines[i + 1:]:
            if next_line.startswith("#"):
                continue

            variant_url = urljoin(
                base_url,
                next_line,
            )
            break

        if variant_url:
            variants.append(
                (quality, bandwidth, variant_url)
            )

    if not variants:
        return None

    quality, _, url = max(
        variants,
        key=lambda x: (x[0], x[1]),
    )

    return quality, url


def parse_hls_segment(
    data: bytes,
    base_url: str,
) -> str:
    text = data.decode(
        "utf-8-sig",
        errors="ignore",
    )

    map_match = re.search(
        r'#EXT-X-MAP:[^\n]*URI="([^"]+)"',
        text,
        re.I,
    )

    if map_match:
        return urljoin(
            base_url,
            map_match.group(1),
        )

    for raw_line in text.splitlines():
        line = raw_line.strip()

        if not line or line.startswith("#"):
            continue

        if valid_http_url(urljoin(base_url, line)):
            return urljoin(base_url, line)

    return ""


def _local_tag(element: ET.Element) -> str:
    return element.tag.rsplit("}", 1)[-1]


def parse_mpd(
    data: bytes,
    base_url: str,
) -> tuple[int, str]:
    try:
        root = ET.fromstring(data)
    except ET.ParseError:
        return 0, ""

    candidates: list[
        tuple[int, int, str, str]
    ] = []

    def walk(
        element: ET.Element,
        current_base: str,
        inherited_template: dict[str, str],
        inherited_segments: list[str],
    ) -> None:
        nonlocal candidates

        local_base = current_base
        template = dict(inherited_template)
        segments = list(inherited_segments)

        for child in element:
            tag = _local_tag(child)

            if tag == "BaseURL" and child.text:
                local_base = urljoin(
                    current_base,
                    child.text.strip(),
                )

            elif tag == "SegmentTemplate":
                template.update(child.attrib)

            elif tag == "SegmentURL":
                media = child.get("media")
                if media:
                    segments.append(media)

        if _local_tag(element) == "Representation":
            try:
                width = int(element.get("width", 0))
                height = int(element.get("height", 0))
                bandwidth = int(
                    element.get("bandwidth", 0)
                )
            except (TypeError, ValueError):
                width = height = bandwidth = 0

            quality = quality_from_resolution(
                width,
                height,
            )

            segment_url = ""

            for segment in segments:
                segment_url = urljoin(
                    local_base,
                    segment,
                )
                break

            if not segment_url and template.get("media"):
                media = template["media"]
                number = int(
                    template.get("startNumber", "1")
                )

                media = media.replace(
                    "$RepresentationID$",
                    element.get("id", ""),
                )
                media = media.replace(
                    "$Bandwidth$",
                    str(bandwidth),
                )
                media = re.sub(
                    r"\$Number(?:%0(\d+)d)?\$",
                    lambda m: (
                        str(number).zfill(int(m.group(1)))
                        if m.group(1)
                        else str(number)
                    ),
                    media,
                )
                media = media.replace("$$", "$")

                if "$" not in media:
                    segment_url = urljoin(
                        local_base,
                        media,
                    )

            candidates.append(
                (
                    quality,
                    bandwidth,
                    segment_url,
                    local_base,
                )
            )

            return

        for child in element:
            if _local_tag(child) in {
                "Period",
                "AdaptationSet",
                "Representation",
            }:
                walk(
                    child,
                    local_base,
                    template,
                    segments,
                )

    walk(root, base_url, {}, [])

    if not candidates:
        return 0, ""

    quality, _, segment_url, fallback_url = max(
        candidates,
        key=lambda x: (x[0], x[1]),
    )

    return quality, segment_url or fallback_url


async def verify_segment(
    session: aiohttp.ClientSession,
    segment_url: str,
    headers: dict[str, str],
    timeout: aiohttp.ClientTimeout,
) -> tuple[bool, str]:
    if not segment_url or not valid_http_url(segment_url):
        return False, ""

    segment_headers = dict(headers)
    segment_headers["Range"] = "bytes=0-1023"

    try:
        status, content_type, final_url, _, chunk = (
            await request_bytes(
                session,
                segment_url,
                segment_headers,
                timeout,
                limit=4096,
            )
        )

        if status not in (200, 206):
            return False, ""

        if not chunk or is_html_or_error(content_type, chunk):
            return False, ""

        return True, final_url

    except (
        aiohttp.ClientError,
        asyncio.TimeoutError,
        ValueError,
    ):
        return False, ""


async def inspect_hls(
    session: aiohttp.ClientSession,
    data: bytes,
    manifest_url: str,
    headers: dict[str, str],
    timeout: aiohttp.ClientTimeout,
) -> tuple[bool, int, str]:
    master = parse_hls_master(
        data,
        manifest_url,
    )

    quality = 0
    playlist_url = manifest_url
    playlist_data = data

    if master:
        quality, variant_url = master

        try:
            status, content_type, final_url, _, chunk = (
                await request_bytes(
                    session,
                    variant_url,
                    headers,
                    timeout,
                    limit=1048576,
                )
            )

            if status not in (200, 206):
                return False, 0, ""

            if is_html_or_error(content_type, chunk):
                return False, 0, ""

            if b"#EXTM3U" not in chunk[:100]:
                return False, 0, ""

            playlist_url = final_url
            playlist_data = chunk

        except (
            aiohttp.ClientError,
            asyncio.TimeoutError,
            ValueError,
        ):
            return False, 0, ""

    else:
        if b"#EXTM3U" not in data[:100]:
            return False, 0, ""

    segment_url = parse_hls_segment(
        playlist_data,
        playlist_url,
    )

    if not segment_url:
        return False, 0, ""

    ok, final_segment_url = await verify_segment(
        session,
        segment_url,
        headers,
        timeout,
    )

    if not ok:
        return False, 0, ""

    return True, quality, final_segment_url


async def inspect_dash(
    session: aiohttp.ClientSession,
    data: bytes,
    manifest_url: str,
    headers: dict[str, str],
    timeout: aiohttp.ClientTimeout,
) -> tuple[bool, int, str]:
    quality, segment_url = parse_mpd(
        data,
        manifest_url,
    )

    if not segment_url:
        return False, 0, ""

    ok, final_segment_url = await verify_segment(
        session,
        segment_url,
        headers,
        timeout,
    )

    if not ok:
        return False, 0, ""

    return True, quality, final_segment_url


async def inspect_direct_stream(
    session: aiohttp.ClientSession,
    channel: Channel,
    headers: dict[str, str],
    timeout: aiohttp.ClientTimeout,
) -> tuple[bool, int, str]:
    direct_headers = dict(headers)
    direct_headers["Range"] = "bytes=0-4095"

    try:
        (
            status,
            content_type,
            final_url,
            _,
            chunk,
        ) = await request_bytes(
            session,
            channel.url,
            direct_headers,
            timeout,
            limit=8192,
        )

        if status not in (200, 206):
            return False, 0, ""

        if not is_video_payload(content_type, chunk):
            return False, 0, ""

        return True, 0, final_url

    except (
        aiohttp.ClientError,
        asyncio.TimeoutError,
        ValueError,
    ):
        return False, 0, ""


async def inspect_stream(
    session: aiohttp.ClientSession,
    channel: Channel,
    headers: dict[str, str],
    timeout: aiohttp.ClientTimeout,
) -> tuple[bool, int, str]:
    request_headers_copy = dict(headers)
    request_headers_copy["Range"] = "bytes=0-262143"

    try:
        (
            status,
            content_type,
            final_url,
            _,
            chunk,
        ) = await request_bytes(
            session,
            channel.url,
            request_headers_copy,
            timeout,
            limit=1048576,
        )

        if status not in (200, 206):
            return False, 0, ""

        if not chunk or is_html_or_error(content_type, chunk):
            return False, 0, ""

        prefix = chunk.lstrip(
            b"\xef\xbb\xbf\x00\t\r\n "
        )

        if b"#EXTM3U" in prefix[:100]:
            return await inspect_hls(
                session,
                chunk,
                final_url,
                headers,
                timeout,
            )

        if (
            b"<MPD" in prefix[:8192]
            or b":MPD" in prefix[:8192]
            or "dash+xml" in content_type.casefold()
        ):
            return await inspect_dash(
                session,
                chunk,
                final_url,
                headers,
                timeout,
            )

        if is_video_payload(content_type, chunk):
            return True, 0, final_url

        return False, 0, ""

    except (
        aiohttp.ClientError,
        asyncio.TimeoutError,
        ValueError,
    ):
        return False, 0, ""


async def check_stream(
    session: aiohttp.ClientSession,
    channel: Channel,
    sem: asyncio.Semaphore,
) -> bool:
    timeout = aiohttp.ClientTimeout(
        total=CHECK_TIMEOUT,
        connect=min(5.0, CHECK_TIMEOUT),
    )

    async with sem:
        cached = get_cached_stream(channel)

        if cached:
            channel.quality_rank = int(
                cached.get("quality", 0)
            )
            channel.resolved_url = clean_text(
                cached.get("resolved_url", "")
            )
            channel.latency_ms = float(
                cached.get("latency_ms", 1e9)
            )
            channel.health_status = 0

            return True

        text_quality = detect_channel_quality(channel)

        declared_ua = stream_check_headers(
            channel
        ).get("User-Agent", "")

        user_agents = (
            [declared_ua]
            if declared_ua and declared_ua != USER_AGENT
            else CHECK_USER_AGENTS
        )

        for ua in user_agents:
            headers = stream_check_headers(
                channel,
                ua,
            )

            start = time.perf_counter()

            ok = False
            manifest_quality = 0
            resolved_url = ""

            try:
                ok, manifest_quality, resolved_url = (
                    await inspect_stream(
                        session,
                        channel,
                        headers,
                        timeout,
                    )
                )

            except Exception as exc:
                logging.debug(
                    "Lỗi kiểm tra %s: %s",
                    channel.name,
                    exc,
                )

            if not ok:
                continue

            channel.quality_rank = (
                manifest_quality
                if manifest_quality > 0
                else text_quality
            )

            channel.resolved_url = resolved_url
            channel.latency_ms = (
                time.perf_counter() - start
            ) * 1000

            channel.health_status = 0

            update_stream_cache(channel)

            return True

        channel.health_status = 1
        return False


async def validate_streams(
    session: aiohttp.ClientSession,
    channels: list[Channel],
) -> list[Channel]:
    sem = asyncio.Semaphore(CHECK_CONCURRENCY)

    cached_before = sum(
        1
        for channel in channels
        if get_cached_stream(channel)
    )

    results = await asyncio.gather(
        *(
            check_stream(session, channel, sem)
            for channel in channels
        )
    )

    kept = [
        channel
        for channel, ok in zip(channels, results)
        if ok
    ]

    confirmed = sum(
        channel.health_status == 0
        for channel in kept
    )

    logging.info(
        "Stream: giữ %d/%d | cache %d | xác nhận %d",
        len(kept),
        len(channels),
        cached_before,
        confirmed,
    )

    return kept


def _prefer_channel_record(
    old: Channel,
    new: Channel,
) -> Channel:
    old_logo = (
        old.logo
        if old.source == "dltivi"
        and valid_http_url(old.logo)
        else ""
    )

    new_logo = (
        new.logo
        if new.source == "dltivi"
        and valid_http_url(new.logo)
        else ""
    )

    winner, other = (
        (new, old)
        if stream_priority(new) < stream_priority(old)
        else (old, new)
    )

    winner.tvg_id = winner.tvg_id or other.tvg_id
    winner.epg_key = winner.epg_key or other.epg_key
    winner.epg_name = winner.epg_name or other.epg_name
    winner.canon_key = winner.canon_key or other.canon_key

    if winner.group == "Khác":
        winner.group = other.group

    winner.logo = (
        old_logo
        or new_logo
        or winner.logo
        or other.logo
    )

    if not winner.stream_options:
        winner.stream_options = list(
            other.stream_options or []
        )

    return winner


def deduplicate_urls(
    channels: list[Channel],
) -> list[Channel]:
    by_url: dict[str, Channel] = {}
    order: list[str] = []

    for channel in channels:
        key = canonical_stream_url(channel.url)

        if key not in by_url:
            by_url[key] = channel
            order.append(key)
        else:
            by_url[key] = _prefer_channel_record(
                by_url[key],
                channel,
            )

    return [
        by_url[key]
        for key in order
    ]


def _channel_identity_aliases(
    channel: Channel,
) -> set[str]:
    aliases = {
        "url:" + canonical_stream_url(channel.url)
    }

    name_key = normalize_channel_key(
        channel.epg_name or channel.name
    )

    if name_key:
        aliases.add("name:" + name_key)

    if channel.epg_key:
        aliases.add("epg:" + channel.epg_key)

    if channel.tvg_id:
        id_key = epg_alias_key(channel.tvg_id)

        if id_key:
            aliases.add("id:" + id_key)

    return aliases


def deduplicate_channels(
    channels: list[Channel],
) -> list[Channel]:
    if not channels:
        return []

    parent = list(range(len(channels)))

    def find(i: int) -> int:
        while parent[i] != i:
            parent[i] = parent[parent[i]]
            i = parent[i]

        return i

    def union(a: int, b: int) -> None:
        ra = find(a)
        rb = find(b)

        if ra != rb:
            parent[rb] = ra

    alias_owner: dict[str, int] = {}

    for i, channel in enumerate(channels):
        for alias in _channel_identity_aliases(channel):
            prev = alias_owner.get(alias)

            if prev is None:
                alias_owner[alias] = i
            else:
                union(i, prev)

    components: dict[int, list[Channel]] = {}

    for i, channel in enumerate(channels):
        components.setdefault(
            find(i),
            [],
        ).append(channel)

    selected: list[Channel] = []

    for records in components.values():
        ranked = sorted(
            records,
            key=stream_priority,
        )

        winner = ranked[0]

        for other in ranked[1:]:
            winner = _prefer_channel_record(
                winner,
                other,
            )

        selected.append(winner)

    return selected


def natural_channel_sort_key(
    value: str,
) -> tuple[Any, ...]:
    text = strip_accents_key(
        _strip_quality_suffix(value)
    )

    return tuple(
        int(part) if part.isdigit() else part
        for part in _NUM_SPLIT_RE.split(text)
    )


def sort_channels(
    channels: list[Channel],
) -> list[Channel]:
    group_rank = {
        strip_accents_key(group): i
        for i, group in enumerate(GROUP_ORDER)
    }

    return sorted(
        channels,
        key=lambda channel: (
            group_rank.get(
                strip_accents_key(channel.group),
                len(GROUP_ORDER),
            ),
            natural_channel_sort_key(channel.name),
            channel.canon_key,
        ),
    )


def m3u_quote(value: str) -> str:
    return clean_text(value).replace('"', "'")


def write_m3u(
    channels: list[Channel],
    path: Path,
) -> None:
    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    epg_value = ",".join(
        url
        for url in EPG_XML_URLS
        if valid_http_url(url)
    )

    header = "#EXTM3U"

    if epg_value:
        header += (
            f' url-tvg="{m3u_quote(epg_value)}"'
        )

    updated_at = datetime.now(
        ZoneInfo("Asia/Ho_Chi_Minh")
    ).strftime("%Y-%m-%d %H:%M:%S")

    lines = [
        header,
        (
            "# Vietnam IPTV Playlist by @vhd0. "
            f"Update at {updated_at} (Asia/Ho_Chi_Minh)"
        ),
    ]

    for channel in sort_channels(channels):
        attrs = [
            f'tvg-id="{m3u_quote(channel.tvg_id)}"'
        ]

        if channel.logo:
            attrs.append(
                f'tvg-logo="{m3u_quote(channel.logo)}"'
            )

        group_name = channel.group or "Khác"

        group_title = GROUP_TITLE_PREFIX.get(
            group_name,
            f"📂 | {group_name}",
        )

        attrs.append(
            f'group-title="{m3u_quote(group_title)}"'
        )

        name = _strip_quality_suffix(channel.name)

        lines.append(
            f'#EXTINF:-1 {" ".join(attrs)},{m3u_quote(name)}'
        )

        for option in channel.stream_options or ():
            if option.startswith(
                ("#EXTVLCOPT:", "#KODIPROP:")
            ):
                lines.append(option)

        lines.append(channel.url)

    temp = path.with_suffix(
        path.suffix + ".tmp"
    )

    temp.write_text(
        "\n".join(lines) + "\n",
        encoding="utf-8",
    )

    temp.replace(path)


async def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%H:%M:%S",
    )

    epg_index = load_epg_cache()
    load_stream_cache()

    connector = aiohttp.TCPConnector(
        limit=100,
        ttl_dns_cache=300,
    )

    timeout = aiohttp.ClientTimeout(
        total=SOURCE_TIMEOUT
    )

    async with aiohttp.ClientSession(
        connector=connector,
        timeout=timeout,
    ) as session:

        async def load_source(
            name: str,
            url: str,
        ) -> list[Channel]:
            try:
                text = await fetch_text(
                    session,
                    url,
                )

                if name == "dltivi":
                    parsed = parse_ndl(text, name)

                elif name == "vmttv":
                    parsed = parse_m3u(
                        text,
                        name,
                        allowed_group_keys={
                            "vtvcab",
                            "sctv",
                            "diaphuong",
                            "quocte",
                        },
                    )

                else:
                    parsed = parse_m3u(text, name)

                logging.info(
                    "%s: nhận %d kênh",
                    name,
                    len(parsed),
                )

                return parsed

            except Exception as exc:
                logging.error(
                    "%s: lỗi tải nguồn: %s",
                    name,
                    exc,
                )

                return []

        source_results = await asyncio.gather(
            *(
                load_source(name, url)
                for name, url in SOURCES.items()
            )
        )

        channels = [
            channel
            for group in source_results
            for channel in group
        ]

        logging.info(
            "Tổng kênh thô: %d",
            len(channels),
        )

        dltivi_logo_index: dict[str, str] = {}

        for channel in channels:
            if (
                channel.source == "dltivi"
                and valid_http_url(channel.logo)
            ):
                for alias in (
                    channel.tvg_id,
                    channel.name,
                ):
                    key = epg_alias_key(alias)

                    if key:
                        dltivi_logo_index.setdefault(
                            key,
                            channel.logo,
                        )

        channels = [
            channel
            for channel in channels
            if (
                not is_junk_channel(
                    channel.name,
                    channel.url,
                )
                and not is_radio_channel(
                    channel.name,
                    channel.group,
                )
            )
        ]

        # Ghi nhận chất lượng trước khi EPG chuẩn hóa tên.
        for channel in channels:
            channel.quality_rank = detect_channel_quality(
                channel
            )

        channels = [
            normalize_channel(
                channel,
                epg_index,
                dltivi_logo_index,
            )
            for channel in channels
        ]

        channels = deduplicate_urls(channels)

        logging.info(
            "Sau khi loại URL trùng: %d",
            len(channels),
        )

        if STREAM_CHECK:
            channels = await validate_streams(
                session,
                channels,
            )
        else:
            logging.warning(
                "Đã tắt kiểm tra stream. "
                "Không thể xác nhận stream còn hoạt động."
            )

        save_stream_cache()

        channels = deduplicate_channels(channels)
        channels = sort_channels(channels)

        write_m3u(
            channels,
            OUTPUT_PATH,
        )

        logging.info(
            "Hoàn tất: %d kênh -> %s",
            len(channels),
            OUTPUT_PATH,
        )

        if not channels:
            logging.error("Playlist rỗng.")
            return 2

    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(
            asyncio.run(main())
        )

    except KeyboardInterrupt:
        print(
            "Đã dừng theo yêu cầu.",
            file=sys.stderr,
        )
        raise SystemExit(130)
