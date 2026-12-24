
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
import xml.etree.ElementTree as ET
from typing import Any
from urllib.parse import urljoin, urlparse
from zoneinfo import ZoneInfo

import aiohttp


# ============================================================
# CONFIGURATION
# ============================================================

SOURCES: dict[str, str] = {
    "dltivi": "https://raw.githubusercontent.com/DinhLap96/ListTivi/refs/heads/main/ListTiVi/dltivi_v2.ndl",
    "vietng": "https://raw.githubusercontent.com/vietng228/m3u/refs/heads/main/test.m3u",
    "iptv_org": "https://raw.githubusercontent.com/iptv-org/iptv/refs/heads/master/streams/vn.m3u",
    "vmttv": "https://raw.githubusercontent.com/vuminhthanh12/vuminhthanh12/refs/heads/main/vmttv",
}

SOURCE_PRIORITY = {
    "dltivi": 1,
    "vietng": 2,
    "vmttv": 3,
    "iptv_org": 4,
}

DEFAULT_EPG_XML_URLS = [
    "https://epg.io.vn/epg.xml",
    "http://lichphatsong.xyz/schedule/epg.xml",
    "https://lichphatsong.io.vn/epg.xml",
]

# EPG XML chỉ được ghi vào header M3U.
# EPG JSON là dữ liệu cục bộ, chỉ đọc để chuẩn hóa thông tin kênh.
EPG_XML_URLS = [
    item.strip()
    for item in os.getenv(
        "EPG_XML_URLS",
        ",".join(DEFAULT_EPG_XML_URLS),
    ).split(",")
    if item.strip()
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
CHECK_TIMEOUT = float(os.getenv("CHECK_TIMEOUT", "10"))

CHECK_CONCURRENCY = max(
    1,
    int(os.getenv("CHECK_CONCURRENCY", "40")),
)

STREAM_CHECK = os.getenv(
    "STREAM_CHECK", "true"
).strip().lower() not in {"0", "false", "no", "off"}

STREAM_CACHE_TTL_SEC = max(
    0,
    int(os.getenv("STREAM_CACHE_TTL_SEC", "21600")),
)

MAX_RETRIES = max(0, int(os.getenv("MAX_RETRIES", "2")))
MAX_REDIRECTS = 10

# TTL riêng cho từng kết quả kiểm tra stream.
CACHE_TTL_ALIVE = STREAM_CACHE_TTL_SEC
CACHE_TTL_NOT_FOUND = 1800
CACHE_TTL_FORBIDDEN = 900
CACHE_TTL_TIMEOUT = 300
CACHE_TTL_ERROR = 600

USER_AGENT = "Mozilla/5.0 (compatible; IPTVPlaylistBuilder/4.0)"

DEFAULT_CHECK_USER_AGENTS = [
    "OTT Navigator/1.7.5.2 (Linux;Android 14) ExoPlayerLib/2.19.1",
    "ExoPlayerLib/2.19.1 (Linux;Android 14)",
    "VLC/3.0.21 LibVLC/3.0.21",
    "Mozilla/5.0 (Linux; Android 14; Android TV) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
]

CHECK_USER_AGENTS = [
    value.strip()
    for value in os.getenv(
        "CHECK_USER_AGENTS",
        "||".join(DEFAULT_CHECK_USER_AGENTS),
    ).split("||")
    if value.strip()
]

OTT_HOST_MARKERS = (
    "fptplay",
    "fptplaybox",
    "vtvprime",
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
    "angiang",
    "bacgiang",
    "baclieu",
    "bacninh",
    "bentre",
    "binhdinh",
    "binhduong",
    "binhphuoc",
    "binhthuan",
    "camau",
    "cantho",
    "caobang",
    "daklak",
    "daknong",
    "danang",
    "dienbien",
    "dongnai",
    "dongthap",
    "gialai",
    "hagiang",
    "haiduong",
    "haiphong",
    "hanoi",
    "hatinh",
    "haugiang",
    "hue",
    "hungyen",
    "khanhhoa",
    "kiengiang",
    "kontum",
    "laichau",
    "lamdong",
    "laocai",
    "langson",
    "longan",
    "namdinh",
    "nghean",
    "ninhbinh",
    "ninhthuan",
    "phutho",
    "phuyen",
    "quangbinh",
    "quangnam",
    "quangngai",
    "quangninh",
    "quangtri",
    "soctrang",
    "sonla",
    "thaibinh",
    "thainguyen",
    "thanhhoa",
    "tayninh",
    "tiengiang",
    "travinh",
    "tuyenquang",
    "vinhlong",
    "yenbai",
)

SPECIAL_MARKERS = (
    "boxhits",
    "musicbox",
    "hitv",
    "youtv",
    "tvb",
    "vietnamtoday",
    "vtvgo phim",
    "vtvgophim",
    "bibi",
    "cine",
    "golf",
    "infotv",
    "kids",
    "onlife",
    "onmovies",
    "onmusic",
    "o2tv",
    "phimviet",
    "sports",
    "style",
    "trending",
    "vfamily",
    "viedramas",
    "giaitri",
)

JUNK_PATTERNS = (
    "test",
    "backup",
    "demo",
    "offline",
    "undefined",
    "null",
    "sample",
    "xxx",
    "error",
    "placeholder",
)

QUALITY_RANK_UNKNOWN = 5


# ============================================================
# REGEX AND NORMALIZATION DATA
# ============================================================

_SPACE_RE = re.compile(r"\s+")
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_NUM_SPLIT_RE = re.compile(r"(\d+)")

_EPG_SUFFIX_RE = re.compile(r"\.vn@(?:hd|sd|fhd|uhd)$", re.I)
_EPG_ANY_SUFFIX_RE = re.compile(r"\.vn@.*$", re.I)

_ID_QUAL_RE = re.compile(
    r"(?:[_-](?:hd|sd|fhd|uhd|720p|1080p))$",
    re.I,
)

_ATTR_RE = re.compile(r'([\w-]+)="([^"]*)"')

_PAREN_QUAL_RE = re.compile(
    r"\s*\([^)]*(?:\d{3,4}\s*p|\d{3,4}i|geo.?blocked|not 24/7|backup)[^)]*\)\s*",
    re.I,
)

_BRACKET_QUAL_RE = re.compile(
    r"\s*\[[^]]*(?:geo.?blocked|not 24/7|backup|\d{3,4}\s*p)[^]]*\]\s*",
    re.I,
)

_GEO_RE = re.compile(
    r"\b(?:geo.?blocked|not 24/7|backup)\b",
    re.I,
)

_TRAIL_QUAL_RE = re.compile(
    r"\s+(?:HD|SD|FHD|UHD|4K|2K)$",
    re.I,
)

_RES_RE = re.compile(r"(\d{3,4})\s*[x×]\s*(\d{3,4})")

_HEIGHT_RE = re.compile(
    r"(?<!\d)(2160|1440|1080|720|576|540|480|360)[pi]?(?!\d)",
    re.I,
)

_STREAM_INF_RES_RE = re.compile(
    r"RESOLUTION=(\d+)x(\d+)",
    re.I,
)

_STREAM_INF_BW_RE = re.compile(
    r"(?:AVERAGE-BANDWIDTH|BANDWIDTH)=(\d+)",
    re.I,
)

_URI_ATTR_RE = re.compile(
    r'URI="([^"]+)"',
    re.I,
)

# Tên chuẩn luôn ưu tiên tiếng Việt.
CHANNEL_CANONICAL_NAMES = {
    "htvsports": ("HTV Thể Thao", "HTV"),
    "htvthethao": ("HTV Thể Thao", "HTV"),
    "htvthểthao": ("HTV Thể Thao", "HTV"),

    "htvcfamily": ("HTVC Gia Đình", "HTVC"),
    "htvcgiadinh": ("HTVC Gia Đình", "HTVC"),

    "htvcmovies": ("HTVC Phim", "HTVC"),
    "htvcphim": ("HTVC Phim", "HTVC"),

    "htvcwomen": ("HTVC Phụ Nữ", "HTVC"),
    "htvcpn": ("HTVC Phụ Nữ", "HTVC"),
    "htvcpnphunu": ("HTVC Phụ Nữ", "HTVC"),
    "htvcp̣hunu": ("HTVC Phụ Nữ", "HTVC"),
    "htvcphunu": ("HTVC Phụ Nữ", "HTVC"),
}


# ============================================================
# DATA MODEL
# ============================================================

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
    quality_rank: int = QUALITY_RANK_UNKNOWN
    final_url: str = ""


# ============================================================
# TEXT AND URL HELPERS
# ============================================================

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
        char for char in text
        if not unicodedata.combining(char)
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
        or any(marker in key for marker in JUNK_PATTERNS)
    )


# ============================================================
# CHANNEL NAME NORMALIZATION
# ============================================================

def _strip_quality_suffix(value: str) -> str:
    text = _PAREN_QUAL_RE.sub(" ", clean_text(value))
    text = _BRACKET_QUAL_RE.sub(" ", text)
    text = _GEO_RE.sub(" ", text)
    return clean_text(_TRAIL_QUAL_RE.sub("", text))


def canonical_channel_name(name: str) -> tuple[str, str]:
    cleaned = _strip_quality_suffix(name)
    key = strip_accents_key(cleaned)

    result = CHANNEL_CANONICAL_NAMES.get(key)

    if result:
        return result

    return cleaned, ""


def normalize_channel_key(
    name: str,
    tvg_id: str = "",
) -> str:
    clean_name = _strip_quality_suffix(name)
    name_key = strip_accents_key(clean_name)

    if name_key in CHANNEL_CANONICAL_NAMES:
        return strip_accents_key(
            CHANNEL_CANONICAL_NAMES[name_key][0]
        )

    id_base = _ID_QUAL_RE.sub(
        "",
        _EPG_ANY_SUFFIX_RE.sub("", clean_text(tvg_id)),
    )

    id_key = strip_accents_key(id_base)

    if name_key:
        for pattern in (
            r"(vtv\d{1,2})(?:hd|sd|fhd|uhd|4k|2k)?",
            r"(sctv\d{1,2})(?:hd|sd|fhd|uhd)?",
            r"(htv\d{1,2})(?:hd|sd|fhd|uhd)?",
        ):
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


def apply_canonical_name(channel: Channel) -> None:
    name, group = canonical_channel_name(channel.name)

    channel.name = name

    if group:
        channel.group = group

    channel.canon_key = normalize_channel_key(
        channel.name,
        channel.tvg_id,
    )


# ============================================================
# QUALITY DETECTION
# ============================================================

def quality_rank_from_height(height: int) -> int:
    if height >= 2160:
        return 0
    if height >= 1440:
        return 1
    if height >= 1080:
        return 2
    if height >= 720:
        return 3
    if height > 0:
        return 4

    return QUALITY_RANK_UNKNOWN


def infer_quality_rank(*texts: str) -> int:
    joined = " ".join(
        text for text in texts if text
    ).casefold()

    if not joined:
        return QUALITY_RANK_UNKNOWN

    # Kiểm tra độ phân giải cụ thể trước nhãn chất lượng.
    resolution = _RES_RE.search(joined)

    if resolution:
        return quality_rank_from_height(
            max(
                int(resolution.group(1)),
                int(resolution.group(2)),
            )
        )

    height = _HEIGHT_RE.search(joined)

    if height:
        return quality_rank_from_height(
            int(height.group(1))
        )

    if re.search(r"\b(?:4k|uhd)\b", joined):
        return 0

    if re.search(r"\b(?:2k|qhd)\b", joined):
        return 1

    if re.search(r"\b(?:fhd|full\s*hd)\b", joined):
        return 2

    if re.search(r"\bhd\b", joined):
        return 3

    if re.search(r"\b(?:sd)\b", joined):
        return 4

    return QUALITY_RANK_UNKNOWN


# ============================================================
# GROUP DETECTION
# ============================================================

def infer_group(
    name: str,
    tvg_id: str = "",
    explicit: str = "",
) -> str:
    name_key = strip_accents_key(
        _strip_quality_suffix(name)
    )

    id_key = strip_accents_key(
        _EPG_ANY_SUFFIX_RE.sub(
            "",
            clean_text(tvg_id),
        )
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
        "vtv": "VTV",
        "htv": "HTV",
        "htvc": "HTVC",
    }

    if supplied_key in direct:
        return direct[supplied_key]

    if (
        id_key in {"antv", "antvhd", "qpvn", "qpvnhd"}
        or name_key in {
            "antv",
            "anninhtv",
            "anninhtruyenhinh",
            "qpvn",
            "quocphongvietnam",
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
        marker in combined
        for marker in (
            "vtvcabon",
            "onbibi",
            "oncine",
            "ongolf",
            "oninfotv",
            "onkids",
            "onlife",
            "onmovies",
            "onmusic",
            "ono2tv",
            "onphimviet",
            "onsports",
            "onstyletv",
            "ontrending",
            "onvfamily",
            "onviedramas",
            "onviegiaitri",
            "onechannel",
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


# ============================================================
# STREAM RANKING
# ============================================================

def is_ott_stream_url(*urls: str) -> bool:
    for url in urls:
        if not url:
            continue

        try:
            parsed = urlparse(url.strip())

            host = (
                parsed.hostname or ""
            ).casefold().rstrip(".")

            full = f"{host}{parsed.path}".casefold()

        except (AttributeError, ValueError):
            full = url.casefold()

        if any(
            marker in full
            for marker in OTT_HOST_MARKERS
        ):
            return True

    return False


def channel_rank(
    channel: Channel,
) -> tuple[int, int, int, float, int]:
    """
    Thứ tự ưu tiên:
    1. Chất lượng stream.
    2. Nguồn OTT.
    3. Trạng thái kiểm tra.
    4. Độ trễ.
    5. Độ ưu tiên nguồn.
    """

    ott_rank = (
        0
        if is_ott_stream_url(
            channel.final_url,
            channel.url,
        )
        else 1
    )

    return (
        channel.quality_rank,
        ott_rank,
        channel.health_status,
        channel.latency_ms,
        SOURCE_PRIORITY.get(channel.source, 99),
    )


# ============================================================
# HTTP
# ============================================================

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

    timeout = aiohttp.ClientTimeout(
        total=SOURCE_TIMEOUT
    )

    for attempt in range(MAX_RETRIES + 1):
        try:
            async with session.get(
                url,
                headers=request_headers(),
                timeout=timeout,
                allow_redirects=True,
                max_redirects=MAX_REDIRECTS,
            ) as resp:
                resp.raise_for_status()

                raw = await resp.read()

                return raw.decode(
                    "utf-8-sig",
                    errors="replace",
                )

        except (
            aiohttp.ClientError,
            asyncio.TimeoutError,
        ) as exc:
            last_error = exc

            if attempt < MAX_RETRIES:
                await asyncio.sleep(
                    0.5 * (attempt + 1)
                )

    raise RuntimeError(
        f"Không tải được {url}: {last_error}"
    )


# ============================================================
# M3U AND NDL PARSING
# ============================================================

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
                if "," in line
                else ""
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
            url = line.strip()
            raw_group = clean_text(pending["group"])

            if (
                allowed_group_keys is not None
                and strip_accents_key(raw_group)
                not in allowed_group_keys
            ):
                pending = None
                pending_options = []
                continue

            if not is_junk_channel(name, url):
                tvg_id = clean_text(
                    pending["tvg_id"]
                )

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
                        stream_options=list(
                            pending_options
                        ),
                        quality_rank=infer_quality_rank(
                            name,
                            url,
                            raw_group,
                        ),
                    )
                )

            pending = None
            pending_options = []

    return channels


def parse_ndl(
    text: str,
    source: str,
) -> list[Channel]:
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

                raw_group = clean_text(
                    row.get("group", "")
                )

                if is_junk_channel(name, url):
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
                        quality_rank=infer_quality_rank(
                            name,
                            url,
                            raw_group,
                        ),
                    )
                )

            return out

    except (json.JSONDecodeError, AttributeError):
        pass

    out: list[Channel] = []

    for raw in text.splitlines():
        line = raw.strip()

        if not line or line.startswith(("#", "//")):
            continue

        parts = [
            part.strip()
            for part in re.split(
                r"\s*\|\s*",
                line,
                maxsplit=1,
            )
        ]

        if len(parts) != 2:
            parts = [
                part.strip()
                for part in line.split(",", 1)
            ]

        if len(parts) != 2:
            continue

        if (
            valid_http_url(parts[0])
            and not valid_http_url(parts[1])
        ):
            url, name = parts
        else:
            name, url = parts

        if is_junk_channel(name, url):
            continue

        out.append(
            Channel(
                name=clean_text(name),
                url=url,
                source=source,
                group=infer_group(name),
                quality_rank=infer_quality_rank(
                    name,
                    url,
                ),
            )
        )

    return out


# ============================================================
# EPG JSON: READ ONLY
# ============================================================

def _rows_from_json(
    obj: Any,
) -> list[dict[str, Any]]:
    if isinstance(obj, list):
        return [
            item
            for item in obj
            if isinstance(item, dict)
        ]

    if isinstance(obj, dict):
        for key in (
            "data",
            "channels",
            "results",
            "items",
        ):
            value = obj.get(key)

            if isinstance(value, list):
                return [
                    item
                    for item in value
                    if isinstance(item, dict)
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

    key = strip_accents_key(
        _strip_quality_suffix(text)
    )

    if key in CHANNEL_CANONICAL_NAMES:
        return strip_accents_key(
            CHANNEL_CANONICAL_NAMES[key][0]
        )

    return key


def epg_alias_keys(value: Any) -> set[str]:
    key = epg_alias_key(value)

    if not key:
        return set()

    keys = {key}

    raw = clean_text(value).casefold()

    if (
        key in {
            "antv",
            "anninhtv",
            "anninhtruyenhinh",
            "antvaninhtv",
            "antvanninhtv",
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


def index_epg(
    obj: Any,
) -> dict[str, dict[str, str]]:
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
                if not isinstance(item, dict):
                    continue

                provider_channel = clean_text(
                    item.get("channel")
                )

                if (
                    provider_channel
                    and not provider_channel.isdigit()
                ):
                    aliases.add(provider_channel)

        for candidate in aliases:
            keys = epg_alias_keys(candidate)

            semantic_key = normalize_channel_key(
                candidate,
                "",
            )

            if semantic_key:
                keys.add(semantic_key)

            for key in keys:
                previous = index.get(key)

                if (
                    previous is None
                    or (
                        not previous.get("logo")
                        and logo
                    )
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
            EPG_CACHE_PATH.read_text(
                encoding="utf-8-sig"
            )
        )

        index = index_epg(obj)

        if not index:
            raise ValueError("JSON rỗng")

        logging.info(
            "Đọc EPG JSON: %s (%d alias)",
            EPG_CACHE_PATH,
            len(index),
        )

        return index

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

    semantic_key = normalize_channel_key(
        channel.name,
        "",
    )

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

    # Chuẩn hóa tên tiếng Việt sau khi đối chiếu EPG.
    apply_canonical_name(channel)

    dltivi_logo = ""

    for candidate in (
        raw_id,
        channel.name,
        channel.epg_key,
        channel.epg_name,
    ):
        key = epg_alias_key(candidate)

        if (
            key
            and valid_http_url(
                dltivi_logo_index.get(key, "")
            )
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

    # Không để EPG ghi đè nhóm đã xác định theo tên chuẩn.
    channel.group = infer_group(
        channel.name,
        channel.tvg_id,
        channel.group,
    )

    channel.canon_key = normalize_channel_key(
        channel.name,
        channel.epg_key or channel.tvg_id,
    )

    return channel


# ============================================================
# STREAM REQUEST HEADERS
# ============================================================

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


# ============================================================
# STREAM CACHE
# ============================================================

def load_stream_cache(
    now: float,
) -> dict[str, dict[str, Any]]:
    if (
        STREAM_CACHE_TTL_SEC <= 0
        or not STREAM_CACHE_PATH.exists()
    ):
        return {}

    try:
        raw = json.loads(
            STREAM_CACHE_PATH.read_text(
                encoding="utf-8"
            )
        )

        if not isinstance(raw, dict):
            return {}

        valid: dict[str, dict[str, Any]] = {}

        for key, entry in raw.items():
            if not isinstance(entry, dict):
                continue

            try:
                timestamp = float(entry.get("ts", 0))
                ttl = int(
                    entry.get(
                        "ttl",
                        STREAM_CACHE_TTL_SEC,
                    )
                )
            except (TypeError, ValueError):
                continue

            age = now - timestamp

            if (
                timestamp <= 0
                or age < 0
                or ttl <= 0
                or age > ttl
            ):
                continue

            valid[key] = entry

        return valid

    except Exception as exc:
        logging.warning(
            "Lỗi đọc stream cache %s: %s",
            STREAM_CACHE_PATH,
            exc,
        )
        return {}


def save_stream_cache(
    cache: dict[str, dict[str, Any]],
) -> None:
    if STREAM_CACHE_TTL_SEC <= 0:
        return

    try:
        STREAM_CACHE_PATH.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        temp = STREAM_CACHE_PATH.with_suffix(
            STREAM_CACHE_PATH.suffix + ".tmp"
        )

        temp.write_text(
            json.dumps(
                cache,
                ensure_ascii=False,
                indent=2,
            ),
            encoding="utf-8",
        )

        temp.replace(STREAM_CACHE_PATH)

    except Exception as exc:
        logging.warning(
            "Lỗi ghi stream cache %s: %s",
            STREAM_CACHE_PATH,
            exc,
        )


def cache_ttl_for_result(
    alive: bool,
    status: int,
    failure: str,
) -> int:
    if alive:
        return CACHE_TTL_ALIVE

    if status in (404, 410):
        return CACHE_TTL_NOT_FOUND

    if status in (401, 403):
        return CACHE_TTL_FORBIDDEN

    if failure == "timeout":
        return CACHE_TTL_TIMEOUT

    return CACHE_TTL_ERROR


# ============================================================
# STREAM RESPONSE VALIDATION
# ============================================================

def _is_html_payload(
    content_type: str,
    chunk: bytes,
) -> bool:
    prefix = chunk.lstrip(
        b"\xef\xbb\xbf\x00\t\r\n "
    ).lower()

    return (
        content_type in {
            "text/html",
            "application/xhtml+xml",
        }
        or prefix.startswith(
            (
                b"<!doctype html",
                b"<html",
                b"<head",
                b"<body",
            )
        )
    )


def _is_json_error_payload(
    chunk: bytes,
) -> bool:
    prefix = chunk.lstrip(
        b"\xef\xbb\xbf\x00\t\r\n "
    ).lower()

    if not prefix.startswith((b"{", b"[")):
        return False

    try:
        payload = json.loads(
            chunk.decode(
                "utf-8-sig",
                errors="strict",
            )
        )

    except (
        UnicodeDecodeError,
        json.JSONDecodeError,
    ):
        return False

    if isinstance(payload, dict):
        status_text = str(
            payload.get("status", "")
        ).casefold()

        message = str(
            payload.get(
                "message",
                payload.get("error", ""),
            )
        ).casefold()

        if (
            status_text in {
                "error",
                "failed",
                "fail",
            }
            or any(
                marker in message
                for marker in (
                    "not found",
                    "unauthorized",
                    "forbidden",
                    "expired",
                    "invalid token",
                    "channel unavailable",
                    "stream offline",
                )
            )
        ):
            return True

    return False


def _valid_stream_payload(
    content_type: str,
    chunk: bytes,
) -> bool:
    return bool(chunk) and not (
        _is_html_payload(content_type, chunk)
        or _is_json_error_payload(chunk)
    )


# ============================================================
# HLS PARSING
# ============================================================

def _pick_best_hls_variant(
    master_text: str,
    base_url: str,
) -> tuple[str, int]:
    lines = [
        line.strip()
        for line in master_text.splitlines()
        if line.strip()
    ]

    variants: list[
        tuple[int, int, int, str]
    ] = []

    pending_quality = QUALITY_RANK_UNKNOWN
    pending_bandwidth = 0

    for line in lines:
        if line.startswith("#EXT-X-STREAM-INF:"):
            resolution = _STREAM_INF_RES_RE.search(
                line
            )

            bandwidth = _STREAM_INF_BW_RE.search(
                line
            )

            height = (
                max(
                    int(resolution.group(1)),
                    int(resolution.group(2)),
                )
                if resolution
                else 0
            )

            pending_quality = (
                quality_rank_from_height(height)
                if height
                else QUALITY_RANK_UNKNOWN
            )

            pending_bandwidth = (
                int(bandwidth.group(1))
                if bandwidth
                else 0
            )

        elif not line.startswith("#"):
            target = urljoin(base_url, line)

            variants.append(
                (
                    pending_quality,
                    -pending_bandwidth,
                    len(variants),
                    target,
                )
            )

            pending_quality = QUALITY_RANK_UNKNOWN
            pending_bandwidth = 0

    if not variants:
        return base_url, QUALITY_RANK_UNKNOWN

    variants.sort(
        key=lambda item: (
            item[0],
            item[1],
            item[2],
        )
    )

    best = variants[0]

    return best[3], best[0]


def _extract_hls_segment_urls(
    media_text: str,
    base_url: str,
) -> list[str]:
    """
    Lấy cả init segment và media segment.
    Không chỉ kiểm tra EXT-X-MAP vì init segment
    không chứng minh media segment còn hoạt động.
    """

    urls: list[str] = []

    for line in media_text.splitlines():
        line = line.strip()

        if not line:
            continue

        if line.startswith("#EXT-X-MAP:"):
            match = _URI_ATTR_RE.search(line)

            if match:
                target = urljoin(
                    base_url,
                    match.group(1),
                )

                if target not in urls:
                    urls.append(target)

        elif not line.startswith("#"):
            target = urljoin(base_url, line)

            if target not in urls:
                urls.append(target)

                # Chỉ cần một media segment đầu tiên.
                if len(urls) >= 2:
                    break

    return urls


# ============================================================
# DASH MPD PARSING
# ============================================================

def _xml_local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _find_child(
    element: ET.Element,
    name: str,
) -> ET.Element | None:
    for child in element:
        if _xml_local_name(child.tag) == name:
            return child

    return None


def _find_descendant(
    element: ET.Element,
    name: str,
) -> ET.Element | None:
    for child in element.iter():
        if _xml_local_name(child.tag) == name:
            return child

    return None


def _resolve_dash_base_url(
    element: ET.Element,
    parent_url: str,
) -> str:
    child = _find_child(element, "BaseURL")

    if child is not None and clean_text(child.text):
        return urljoin(
            parent_url,
            clean_text(child.text),
        )

    return parent_url


def _replace_dash_template(
    template: str,
    representation_id: str,
    bandwidth: str,
) -> str:
    result = template

    result = re.sub(
        r"\$RepresentationID\$",
        representation_id,
        result,
    )

    result = re.sub(
        r"\$Bandwidth\$",
        bandwidth,
        result,
    )

    result = re.sub(
        r"\$Number(?:%0\d+d)?\$",
        "1",
        result,
    )

    result = re.sub(
        r"\$Time\$",
        "0",
        result,
    )

    result = re.sub(
        r"\$\$",
        "$",
        result,
    )

    return result


def _pick_best_dash_variant(
    mpd_text: str,
    base_url: str,
) -> tuple[str, int]:
    """
    Đọc MPD bằng XML.
    Chọn Representation có độ phân giải cao nhất.
    Ưu tiên kiểm tra initialization segment nếu có.
    """

    try:
        root = ET.fromstring(mpd_text)

    except ET.ParseError:
        return base_url, QUALITY_RANK_UNKNOWN

    mpd_base = _resolve_dash_base_url(
        root,
        base_url,
    )

    candidates: list[
        tuple[int, int, ET.Element, ET.Element]
    ] = []

    for adaptation in root.iter():
        if _xml_local_name(adaptation.tag) != "AdaptationSet":
            continue

        adaptation_base = _resolve_dash_base_url(
            adaptation,
            mpd_base,
        )

        for representation in adaptation:
            if (
                _xml_local_name(representation.tag)
                != "Representation"
            ):
                continue

            height = int(
                representation.attrib.get(
                    "height",
                    "0",
                )
                or 0
            )

            bandwidth = int(
                representation.attrib.get(
                    "bandwidth",
                    "0",
                )
                or 0
            )

            candidates.append(
                (
                    height,
                    bandwidth,
                    adaptation,
                    representation,
                )
            )

    if not candidates:
        return mpd_base, QUALITY_RANK_UNKNOWN

    candidates.sort(
        key=lambda item: (
            item[0],
            item[1],
        ),
        reverse=True,
    )

    height, _, adaptation, representation = candidates[0]

    quality = quality_rank_from_height(height)

    representation_id = representation.attrib.get(
        "id",
        "0",
    )

    bandwidth = representation.attrib.get(
        "bandwidth",
        "0",
    )

    adaptation_base = _resolve_dash_base_url(
        adaptation,
        mpd_base,
    )

    representation_base = _resolve_dash_base_url(
        representation,
        adaptation_base,
    )

    # Representation có thể ghi đè SegmentTemplate.
    template = _find_child(
        representation,
        "SegmentTemplate",
    )

    if template is None:
        template = _find_child(
            adaptation,
            "SegmentTemplate",
        )

    if template is not None:
        initialization = template.attrib.get(
            "initialization",
            "",
        )

        media = template.attrib.get(
            "media",
            "",
        )

        if initialization:
            path = _replace_dash_template(
                initialization,
                representation_id,
                bandwidth,
            )

            return (
                urljoin(representation_base, path),
                quality,
            )

        if media:
            path = _replace_dash_template(
                media,
                representation_id,
                bandwidth,
            )

            return (
                urljoin(representation_base, path),
                quality,
            )

    # Nếu không có SegmentTemplate, thử SegmentList.
    segment_list = (
        _find_child(representation, "SegmentList")
        or _find_child(adaptation, "SegmentList")
    )

    if segment_list is not None:
        initialization = _find_child(
            segment_list,
            "Initialization",
        )

        if initialization is not None:
            source_url = initialization.attrib.get(
                "sourceURL",
                "",
            )

            if source_url:
                return (
                    urljoin(
                        representation_base,
                        source_url,
                    ),
                    quality,
                )

        segment_url = _find_child(
            segment_list,
            "SegmentURL",
        )

        if segment_url is not None:
            media = segment_url.attrib.get(
                "media",
                "",
            )

            if media:
                return (
                    urljoin(
                        representation_base,
                        media,
                    ),
                    quality,
                )

    # SegmentBase thường dùng trực tiếp BaseURL.
    return representation_base, quality


# ============================================================
# RANGE REQUEST
# ============================================================

async def _fetch_range(
    session: aiohttp.ClientSession,
    url: str,
    headers: dict[str, str],
    timeout: aiohttp.ClientTimeout,
    range_bytes: str = "0-65535",
) -> tuple[int, str, str, bytes]:
    req_headers = dict(headers)

    req_headers["Range"] = (
        f"bytes={range_bytes}"
    )

    async with session.get(
        url,
        headers=req_headers,
        timeout=timeout,
        allow_redirects=True,
        max_redirects=MAX_REDIRECTS,
    ) as resp:
        content_type = (
            resp.headers.get(
                "Content-Type",
                "",
            )
            .lower()
            .split(";", 1)[0]
            .strip()
        )

        body = await resp.content.read(65536)

        return (
            resp.status,
            str(resp.url),
            content_type,
            body,
        )


# ============================================================
# STREAM PROBING
# ============================================================

async def probe_stream(
    session: aiohttp.ClientSession,
    channel: Channel,
    sem: asyncio.Semaphore,
) -> tuple[bool, int, str, float, int, str]:
    timeout = aiohttp.ClientTimeout(
        total=CHECK_TIMEOUT,
        connect=min(5.0, CHECK_TIMEOUT),
    )

    async with sem:
        declared_ua = stream_check_headers(
            channel
        ).get("User-Agent", "")

        user_agents = (
            [declared_ua]
            if declared_ua and declared_ua != USER_AGENT
            else CHECK_USER_AGENTS
        )

        last_status = 0
        last_failure = "error"

        for ua in user_agents:
            headers = stream_check_headers(
                channel,
                ua,
            )

            start = time.perf_counter()

            try:
                status, final_url, content_type, chunk = (
                    await _fetch_range(
                        session,
                        channel.url,
                        headers,
                        timeout,
                    )
                )

                last_status = status

                if status in (401, 403):
                    last_failure = "forbidden"
                    continue

                if status in (404, 410):
                    last_failure = "not_found"
                    continue

                if status not in (200, 206):
                    last_failure = "error"
                    continue

                if not _valid_stream_payload(
                    content_type,
                    chunk,
                ):
                    last_failure = "invalid_payload"
                    continue

                text_sample = chunk.decode(
                    "utf-8-sig",
                    errors="ignore",
                )

                best_quality = channel.quality_rank

                # ----------------------------
                # HLS MASTER PLAYLIST
                # ----------------------------

                if (
                    "#EXTM3U" in text_sample
                    and "#EXT-X-STREAM-INF" in text_sample
                ):
                    variant_url, variant_quality = (
                        _pick_best_hls_variant(
                            text_sample,
                            final_url,
                        )
                    )

                    if variant_quality != QUALITY_RANK_UNKNOWN:
                        best_quality = variant_quality

                    v_status, v_final, v_ct, v_chunk = (
                        await _fetch_range(
                            session,
                            variant_url,
                            headers,
                            timeout,
                        )
                    )

                    last_status = v_status

                    if (
                        v_status not in (200, 206)
                        or not _valid_stream_payload(
                            v_ct,
                            v_chunk,
                        )
                    ):
                        last_failure = "invalid_hls_variant"
                        continue

                    variant_text = v_chunk.decode(
                        "utf-8-sig",
                        errors="ignore",
                    )

                    # Xử lý thêm một cấp master playlist.
                    if "#EXT-X-STREAM-INF" in variant_text:
                        nested_url, nested_quality = (
                            _pick_best_hls_variant(
                                variant_text,
                                v_final,
                            )
                        )

                        if (
                            nested_quality
                            != QUALITY_RANK_UNKNOWN
                        ):
                            best_quality = min(
                                best_quality,
                                nested_quality,
                            )

                        v_status, v_final, v_ct, v_chunk = (
                            await _fetch_range(
                                session,
                                nested_url,
                                headers,
                                timeout,
                            )
                        )

                        last_status = v_status

                        if (
                            v_status not in (200, 206)
                            or not _valid_stream_payload(
                                v_ct,
                                v_chunk,
                            )
                        ):
                            last_failure = "invalid_hls_variant"
                            continue

                        variant_text = v_chunk.decode(
                            "utf-8-sig",
                            errors="ignore",
                        )

                    segment_urls = _extract_hls_segment_urls(
                        variant_text,
                        v_final,
                    )

                    if not segment_urls:
                        last_failure = "missing_hls_segment"
                        continue

                    segments_ok = True

                    # Kiểm tra init segment và media segment.
                    for segment_url in segment_urls:
                        s_status, _, s_ct, s_chunk = (
                            await _fetch_range(
                                session,
                                segment_url,
                                headers,
                                timeout,
                                "0-8191",
                            )
                        )

                        last_status = s_status

                        if (
                            s_status not in (200, 206)
                            or not _valid_stream_payload(
                                s_ct,
                                s_chunk,
                            )
                        ):
                            segments_ok = False
                            break

                    if not segments_ok:
                        last_failure = "invalid_hls_segment"
                        continue

                    latency = (
                        time.perf_counter() - start
                    ) * 1000

                    return (
                        True,
                        best_quality,
                        final_url,
                        latency,
                        200,
                        "",
                    )

                # ----------------------------
                # HLS MEDIA PLAYLIST
                # ----------------------------

                if "#EXTM3U" in text_sample:
                    segment_urls = _extract_hls_segment_urls(
                        text_sample,
                        final_url,
                    )

                    if not segment_urls:
                        last_failure = "missing_hls_segment"
                        continue

                    segments_ok = True

                    for segment_url in segment_urls:
                        s_status, _, s_ct, s_chunk = (
                            await _fetch_range(
                                session,
                                segment_url,
                                headers,
                                timeout,
                                "0-8191",
                            )
                        )

                        last_status = s_status

                        if (
                            s_status not in (200, 206)
                            or not _valid_stream_payload(
                                s_ct,
                                s_chunk,
                            )
                        ):
                            segments_ok = False
                            break

                    if not segments_ok:
                        last_failure = "invalid_hls_segment"
                        continue

                    latency = (
                        time.perf_counter() - start
                    ) * 1000

                    return (
                        True,
                        best_quality,
                        final_url,
                        latency,
                        200,
                        "",
                    )

                # ----------------------------
                # DASH MPD
                # ----------------------------

                if (
                    "dash+xml" in content_type
                    or "<mpd" in text_sample.lower()
                    or final_url.casefold().endswith(".mpd")
                ):
                    segment_url, dash_quality = (
                        _pick_best_dash_variant(
                            text_sample,
                            final_url,
                        )
                    )

                    if dash_quality != QUALITY_RANK_UNKNOWN:
                        best_quality = dash_quality

                    # Nếu MPD chỉ có BaseURL trùng URL manifest,
                    # vẫn kiểm tra manifest hợp lệ.
                    if segment_url != final_url:
                        s_status, _, s_ct, s_chunk = (
                            await _fetch_range(
                                session,
                                segment_url,
                                headers,
                                timeout,
                                "0-8191",
                            )
                        )

                        last_status = s_status

                        if (
                            s_status not in (200, 206)
                            or not _valid_stream_payload(
                                s_ct,
                                s_chunk,
                            )
                        ):
                            last_failure = "invalid_dash_segment"
                            continue

                    latency = (
                        time.perf_counter() - start
                    ) * 1000

                    return (
                        True,
                        best_quality,
                        final_url,
                        latency,
                        200,
                        "",
                    )

                # ----------------------------
                # DIRECT STREAM
                # ----------------------------

                latency = (
                    time.perf_counter() - start
                ) * 1000

                return (
                    True,
                    best_quality,
                    final_url,
                    latency,
                    200,
                    "",
                )

            except asyncio.TimeoutError:
                last_failure = "timeout"

            except (
                aiohttp.ClientError,
                aiohttp.TooManyRedirects,
                ValueError,
                ET.ParseError,
            ):
                last_failure = "error"

        return (
            False,
            channel.quality_rank,
            channel.url,
            1e9,
            last_status,
            last_failure,
        )


# ============================================================
# STREAM VALIDATION
# ============================================================

async def validate_streams(
    session: aiohttp.ClientSession,
    channels: list[Channel],
) -> list[Channel]:
    now = time.time()

    cache = load_stream_cache(now)

    sem = asyncio.Semaphore(
        CHECK_CONCURRENCY
    )

    to_check: list[Channel] = []
    kept: list[Channel] = []

    cache_hits = 0

    for channel in channels:
        key = canonical_stream_url(
            channel.url
        )

        entry = cache.get(key)

        if entry is None:
            to_check.append(channel)
            continue

        cache_hits += 1

        if not entry.get("alive"):
            continue

        channel.health_status = 0

        channel.quality_rank = int(
            entry.get(
                "quality_rank",
                channel.quality_rank,
            )
        )

        channel.final_url = str(
            entry.get("final_url")
            or channel.url
        )

        channel.latency_ms = float(
            entry.get("latency_ms", 1e9)
        )

        kept.append(channel)

    if to_check:
        results = await asyncio.gather(
            *(
                probe_stream(
                    session,
                    channel,
                    sem,
                )
                for channel in to_check
            )
        )

        for channel, result in zip(
            to_check,
            results,
        ):
            (
                alive,
                quality_rank,
                final_url,
                latency,
                status,
                failure,
            ) = result

            key = canonical_stream_url(
                channel.url
            )

            ttl = cache_ttl_for_result(
                alive,
                status,
                failure,
            )

            cache[key] = {
                "ts": now,
                "ttl": ttl,
                "alive": alive,
                "quality_rank": quality_rank,
                "final_url": final_url,
                "latency_ms": latency,
                "status": status,
                "failure": failure,
            }

            if alive:
                channel.health_status = 0
                channel.quality_rank = quality_rank
                channel.final_url = final_url
                channel.latency_ms = latency

                kept.append(channel)

        save_stream_cache(cache)

    logging.info(
        "Stream hợp lệ: giữ %d/%d "
        "(cache hit: %d, kiểm tra mới: %d)",
        len(kept),
        len(channels),
        cache_hits,
        len(to_check),
    )

    return kept


# ============================================================
# DEDUPLICATION
# ============================================================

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

    if channel_rank(new) < channel_rank(old):
        winner, other = new, old
    else:
        winner, other = old, new

    winner.tvg_id = (
        winner.tvg_id or other.tvg_id
    )

    winner.epg_key = (
        winner.epg_key or other.epg_key
    )

    winner.epg_name = (
        winner.epg_name or other.epg_name
    )

    winner.canon_key = (
        winner.canon_key or other.canon_key
    )

    if winner.group == "Khác":
        winner.group = other.group

    winner.logo = (
        old_logo
        or new_logo
        or winner.logo
        or other.logo
    )

    winner.stream_options = list(
        winner.stream_options or []
    )

    apply_canonical_name(winner)

    return winner


def deduplicate_urls(
    channels: list[Channel],
) -> list[Channel]:
    by_url: dict[str, Channel] = {}
    order: list[str] = []

    for channel in channels:
        key = canonical_stream_url(
            channel.final_url or channel.url
        )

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
    aliases: set[str] = set()

    if channel.epg_key:
        key = epg_alias_key(channel.epg_key)

        if key:
            aliases.add("epg:" + key)

    if channel.tvg_id:
        key = epg_alias_key(channel.tvg_id)

        if key:
            aliases.add("id:" + key)

    return aliases


def _same_channel_identity(
    first: Channel,
    second: Channel,
) -> bool:
    """
    Chỉ gộp khi có định danh EPG/tvg-id chung
    và tên chuẩn cũng tương thích.

    Không sử dụng tên giống nhau làm điều kiện
    gộp độc lập.
    """

    first_name = normalize_channel_key(
        first.name,
        "",
    )

    second_name = normalize_channel_key(
        second.name,
        "",
    )

    if not first_name or not second_name:
        return False

    if first_name != second_name:
        return False

    first_aliases = _channel_identity_aliases(
        first
    )

    second_aliases = _channel_identity_aliases(
        second
    )

    return bool(
        first_aliases.intersection(
            second_aliases
        )
    )


def deduplicate_channels(
    channels: list[Channel],
) -> list[Channel]:
    if not channels:
        return []

    # Không gộp chỉ dựa vào tên.
    # URL trùng đã được xử lý ở deduplicate_urls().
    parent = list(range(len(channels)))

    def find(index: int) -> int:
        while parent[index] != index:
            parent[index] = parent[
                parent[index]
            ]

            index = parent[index]

        return index

    def union(first: int, second: int) -> None:
        root_first = find(first)
        root_second = find(second)

        if root_first != root_second:
            parent[root_second] = root_first

    alias_owner: dict[str, list[int]] = {}

    for index, channel in enumerate(channels):
        for alias in _channel_identity_aliases(
            channel
        ):
            alias_owner.setdefault(
                alias,
                [],
            ).append(index)

    checked_pairs: set[tuple[int, int]] = set()

    for indexes in alias_owner.values():
        for pos, first_index in enumerate(indexes):
            for second_index in indexes[pos + 1:]:
                pair = (
                    min(first_index, second_index),
                    max(first_index, second_index),
                )

                if pair in checked_pairs:
                    continue

                checked_pairs.add(pair)

                if _same_channel_identity(
                    channels[first_index],
                    channels[second_index],
                ):
                    union(
                        first_index,
                        second_index,
                    )

    components: dict[int, list[Channel]] = {}

    for index, channel in enumerate(channels):
        components.setdefault(
            find(index),
            [],
        ).append(channel)

    selected: list[Channel] = []

    for records in components.values():
        winner = sorted(
            records,
            key=channel_rank,
        )[0]

        for other in records:
            if other is winner:
                continue

            winner = _prefer_channel_record(
                winner,
                other,
            )

        selected.append(winner)

    return selected


# ============================================================
# SORTING
# ============================================================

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
        strip_accents_key(group): index
        for index, group in enumerate(GROUP_ORDER)
    }

    return sorted(
        channels,
        key=lambda channel: (
            group_rank.get(
                strip_accents_key(channel.group),
                len(GROUP_ORDER),
            ),
            natural_channel_sort_key(
                channel.name
            ),
            channel.canon_key,
        ),
    )


# ============================================================
# M3U OUTPUT
# ============================================================

def m3u_quote(value: str) -> str:
    return clean_text(value).replace(
        '"',
        "'",
    )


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
            f"Update at {updated_at} "
            "(Asia/Ho_Chi_Minh)"
        ),
    ]

    for channel in sort_channels(channels):
        apply_canonical_name(channel)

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

        display_name = _strip_quality_suffix(
            channel.name
        )

        lines.append(
            f'#EXTINF:-1 {" ".join(attrs)},{m3u_quote(display_name)}'
        )

        for option in channel.stream_options or ():
            if option.startswith(
                ("#EXTVLCOPT:", "#KODIPROP:")
            ):
                lines.append(option)

        # Giữ URL gốc để không làm mất token,
        # query hoặc cơ chế xác thực của nguồn.
        lines.append(channel.url)

    temp = path.with_suffix(
        path.suffix + ".tmp"
    )

    temp.write_text(
        "\n".join(lines) + "\n",
        encoding="utf-8",
    )

    temp.replace(path)


# ============================================================
# MAIN
# ============================================================

async def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%H:%M:%S",
    )

    # EPG JSON chỉ đọc, không tải hoặc cập nhật tự động.
    epg_index = load_epg_cache()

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
                    parsed = parse_ndl(
                        text,
                        name,
                    )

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
                    parsed = parse_m3u(
                        text,
                        name,
                    )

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

        # Thu thập logo từ nguồn dltivi trước khi chuẩn hóa.
        dltivi_logo_index: dict[str, str] = {}

        for channel in channels:
            if (
                channel.source != "dltivi"
                or not valid_http_url(channel.logo)
            ):
                continue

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

        # Chuẩn hóa tên, EPG, logo và nhóm.
        normalized: list[Channel] = []

        for channel in channels:
            if is_junk_channel(
                channel.name,
                channel.url,
            ):
                continue

            normalized.append(
                normalize_channel(
                    channel,
                    epg_index,
                    dltivi_logo_index,
                )
            )

        channels = normalized

        logging.info(
            "Sau chuẩn hóa: %d kênh",
            len(channels),
        )

        # Loại URL trùng trước khi kiểm tra stream.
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
                "Đã tắt kiểm tra stream (STREAM_CHECK=false)"
            )

        # Loại các bản ghi trùng định danh an toàn.
        channels = deduplicate_channels(
            channels
        )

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
