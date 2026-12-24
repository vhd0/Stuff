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
from urllib.parse import urljoin, urlparse
from zoneinfo import ZoneInfo

import aiohttp

SOURCES: dict[str, str] = {
    "dltivi": "https://raw.githubusercontent.com/DinhLap96/ListTivi/refs/heads/main/ListTiVi/dltivi_v2.ndl",
    "vietng": "https://raw.githubusercontent.com/vietng228/m3u/refs/heads/main/test.m3u",
    "iptv_org": "https://raw.githubusercontent.com/iptv-org/iptv/refs/heads/master/streams/vn.m3u",
    "vmttv": "https://raw.githubusercontent.com/vuminhthanh12/vuminhthanh12/refs/heads/main/vmttv",
}

EPG_XML_URLS = [
    u.strip()
    for u in os.getenv(
        "EPG_XML_URLS",
        "https://epg.io.vn/epg.xml,http://lichphatsong.xyz/schedule/epg.xml,https://lichphatsong.io.vn/epg.xml",
    ).split(",")
    if u.strip()
]
EPG_CACHE_PATH = Path(os.getenv("EPG_CACHE_PATH", "m3u/epgiovn.json"))
STREAM_CACHE_PATH = Path(os.getenv("STREAM_CACHE_PATH", "m3u/stream_cache.json"))
OUTPUT_PATH = Path(os.getenv("OUTPUT_PATH", "m3u/listtivi.m3u"))

SOURCE_TIMEOUT = float(os.getenv("SOURCE_TIMEOUT", "25"))
CHECK_TIMEOUT = float(os.getenv("CHECK_TIMEOUT", "10"))
CHECK_CONCURRENCY = max(1, int(os.getenv("CHECK_CONCURRENCY", "40")))
STREAM_CHECK = os.getenv("STREAM_CHECK", "true").strip().lower() not in {"0", "false", "no", "off"}
STREAM_CACHE_TTL_SEC = max(0, int(os.getenv("STREAM_CACHE_TTL_SEC", "21600")))
STREAM_CACHE_NEG_TTL_SEC = max(0, int(os.getenv("STREAM_CACHE_NEG_TTL_SEC", "900")))
MAX_RETRIES = max(0, int(os.getenv("MAX_RETRIES", "2")))
MAX_REDIRECTS = 10

USER_AGENT = "Mozilla/5.0 (compatible; IPTVPlaylistBuilder/3.2)"
CHECK_USER_AGENTS = [
    v.strip()
    for v in os.getenv(
        "CHECK_USER_AGENTS",
        "||".join([
            "OTT Navigator/1.7.5.2 (Linux;Android 14) ExoPlayerLib/2.19.1",
            "ExoPlayerLib/2.19.1 (Linux;Android 14)",
            "VLC/3.0.21 LibVLC/3.0.21",
            "Mozilla/5.0 (Linux; Android 14; Android TV) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
        ]),
    ).split("||")
    if v.strip()
]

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

# Bảng sáp nhập 34 tỉnh/thành: old_key -> (new_key, new_display_name)
PROVINCE_MERGE_MAP: dict[str, tuple[str, str]] = {
    "hagiang": ("tuyenquang", "Tuyên Quang"),
    "tuyenquang": ("tuyenquang", "Tuyên Quang"),
    "laocai": ("laocai", "Lào Cai"),
    "yenbai": ("laocai", "Lào Cai"),
    "backan": ("thainguyen", "Thái Nguyên"),
    "thainguyen": ("thainguyen", "Thái Nguyên"),
    "vinhphuc": ("phutho", "Phú Thọ"),
    "hoabinh": ("phutho", "Phú Thọ"),
    "phutho": ("phutho", "Phú Thọ"),
    "bacgiang": ("bacninh", "Bắc Ninh"),
    "bacninh": ("bacninh", "Bắc Ninh"),
    "thaibinh": ("hungyen", "Hưng Yên"),
    "hungyen": ("hungyen", "Hưng Yên"),
    "haiduong": ("haiphong", "Hải Phòng"),
    "haiphong": ("haiphong", "Hải Phòng"),
    "hanam": ("ninhbinh", "Ninh Bình"),
    "namdinh": ("ninhbinh", "Ninh Bình"),
    "ninhbinh": ("ninhbinh", "Ninh Bình"),
    "quangbinh": ("quangtri", "Quảng Trị"),
    "quangtri": ("quangtri", "Quảng Trị"),
    "quangnam": ("danang", "Đà Nẵng"),
    "danang": ("danang", "Đà Nẵng"),
    "kontum": ("quangngai", "Quảng Ngãi"),
    "quangngai": ("quangngai", "Quảng Ngãi"),
    "binhdinh": ("gialai", "Gia Lai"),
    "gialai": ("gialai", "Gia Lai"),
    "ninhthuan": ("khanhhoa", "Khánh Hòa"),
    "khanhhoa": ("khanhhoa", "Khánh Hòa"),
    "daknong": ("lamdong", "Lâm Đồng"),
    "binhthuan": ("lamdong", "Lâm Đồng"),
    "lamdong": ("lamdong", "Lâm Đồng"),
    "phuyen": ("daklak", "Đắk Lắk"),
    "daklak": ("daklak", "Đắk Lắk"),
    "bariavungtau": ("hochiminh", "TP. Hồ Chí Minh"),
    "binhduong": ("hochiminh", "TP. Hồ Chí Minh"),
    "tphcm": ("hochiminh", "TP. Hồ Chí Minh"),
    "hochiminh": ("hochiminh", "TP. Hồ Chí Minh"),
    "binhphuoc": ("dongnai", "Đồng Nai"),
    "dongnai": ("dongnai", "Đồng Nai"),
    "longan": ("tayninh", "Tây Ninh"),
    "tayninh": ("tayninh", "Tây Ninh"),
    "soctrang": ("cantho", "Cần Thơ"),
    "haugiang": ("cantho", "Cần Thơ"),
    "cantho": ("cantho", "Cần Thơ"),
    "bentre": ("vinhlong", "Vĩnh Long"),
    "travinh": ("vinhlong", "Vĩnh Long"),
    "vinhlong": ("vinhlong", "Vĩnh Long"),
    "tiengiang": ("dongthap", "Đồng Tháp"),
    "dongthap": ("dongthap", "Đồng Tháp"),
    "baclieu": ("camau", "Cà Mau"),
    "camau": ("camau", "Cà Mau"),
    "kiengiang": ("angiang", "An Giang"),
    "angiang": ("angiang", "An Giang"),
    "hanoi": ("hanoi", "Hà Nội"),
    "hue": ("hue", "Huế"),
    "caobang": ("caobang", "Cao Bằng"),
    "dienbien": ("dienbien", "Điện Biên"),
    "laichau": ("laichau", "Lai Châu"),
    "sonla": ("sonla", "Sơn La"),
    "langson": ("langson", "Lạng Sơn"),
    "quangninh": ("quangninh", "Quảng Ninh"),
    "thanhhoa": ("thanhhoa", "Thanh Hóa"),
    "nghean": ("nghean", "Nghệ An"),
    "hatinh": ("hatinh", "Hà Tĩnh"),
}

LOCAL_MARKERS = tuple(PROVINCE_MERGE_MAP.keys())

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

CHANNEL_NAME_ALIASES: dict[str, str] = {
    "htvsport": "HTV Thể Thao",
    "htvsports": "HTV Thể Thao",
    "htvthethao": "HTV Thể Thao",
    "htvthethaohd": "HTV Thể Thao",
    "htvcfamily": "HTVC Gia Đình",
    "htvcfamilyhd": "HTVC Gia Đình",
    "htvcgiadinh": "HTVC Gia Đình",
    "htvcgiadinhhd": "HTVC Gia Đình",
    "htvcmovies": "HTVC Phim",
    "htvcmovieshd": "HTVC Phim",
    "htvcphim": "HTVC Phim",
    "htvcphimhd": "HTVC Phim",
    "htvcwomen": "HTVC Phụ Nữ",
    "htvcwomenhd": "HTVC Phụ Nữ",
    "htvcphunu": "HTVC Phụ Nữ",
    "htvcphunuhd": "HTVC Phụ Nữ",
}

QUALITY_RANK_UNKNOWN = 5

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
_RES_RE = re.compile(r"(\d{3,4})\s*[x×]\s*(\d{3,4})")
_HEIGHT_RE = re.compile(r"(?<!\d)(2160|1440|1080|720|576|540|480|360)[pi]?(?!\d)", re.I)
_STREAM_INF_RES_RE = re.compile(r"RESOLUTION=(\d+)x(\d+)", re.I)
_STREAM_INF_BW_RE = re.compile(r"(?:AVERAGE-BANDWIDTH|BANDWIDTH)=(\d+)", re.I)
_URI_ATTR_RE = re.compile(r'URI="([^"]+)"', re.I)
_MPD_BASE_URL_RE = re.compile(r"<BaseURL[^>]*>([^<]+)</BaseURL>", re.I)
_MPD_SEG_TEMPLATE_RE = re.compile(
    r'<SegmentTemplate[^>]*?(?:initialization="([^"]+)")?[^>]*?(?:media="([^"]+)")?[^>]*?>',
    re.I,
)
_MPD_REP_HEIGHT_RE = re.compile(r'<Representation[^>]*?height="(\d+)"[^>]*?>', re.I)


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


def clean_text(value: Any) -> str:
    if value is None:
        return ""
    return _SPACE_RE.sub(" ", str(value)).strip()


def strip_accents_key(value: Any) -> str:
    text = unicodedata.normalize("NFKD", clean_text(value).casefold()).replace("đ", "d")
    text = "".join(c for c in text if not unicodedata.combining(c))
    return _NON_ALNUM_RE.sub("", text)


def _match_merged_province(key: str) -> tuple[str, str, str] | None:
    """Trả (new_key, new_display_name, suffix_num) nếu khớp tỉnh cũ/mới."""
    base = re.sub(r"(?:tv)?\d+$", "", key)
    suffix = re.search(r"(\d+)$", key)
    num = suffix.group(1) if suffix else ""
    for candidate in (key, base):
        if candidate in PROVINCE_MERGE_MAP:
            new_key, new_name = PROVINCE_MERGE_MAP[candidate]
            return new_key, new_name, num
    return None


def resolve_channel_alias(name: str, tvg_id: str = "") -> str | None:
    for candidate in (name, tvg_id):
        key = strip_accents_key(_strip_quality_suffix(candidate))
        if key in CHANNEL_NAME_ALIASES:
            return CHANNEL_NAME_ALIASES[key]
        merged = _match_merged_province(key)
        if merged:
            _, new_name, num = merged
            return f"{new_name} {num}" if num and num != "1" else new_name
    return None


def valid_http_url(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        parsed = urlparse(value.strip())
        return parsed.scheme in {"http", "https"} and bool(parsed.netloc)
    except Exception:
        return False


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
    joined = " ".join(t for t in texts if t).casefold()
    if not joined:
        return QUALITY_RANK_UNKNOWN
    if re.search(r"\b(?:4k|uhd|2160p?)\b", joined):
        return 0
    if re.search(r"\b(?:2k|qhd|1440p?)\b", joined):
        return 1
    if re.search(r"\b(?:fhd|full\s*hd|1080p?)\b", joined):
        return 2
    if re.search(r"\b(?:hd|720p?)\b", joined):
        return 3
    if re.search(r"\b(?:sd|576p?|540p?|480p?|360p?)\b", joined):
        return 4
    m = _RES_RE.search(joined)
    if m:
        return quality_rank_from_height(max(int(m.group(1)), int(m.group(2))))
    m_h = _HEIGHT_RE.search(joined)
    if m_h:
        return quality_rank_from_height(int(m_h.group(1)))
    return QUALITY_RANK_UNKNOWN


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
    alias = resolve_channel_alias(name, tvg_id)
    if alias:
        return strip_accents_key(alias)

    clean_name = _strip_quality_suffix(name)
    name_key = strip_accents_key(clean_name)
    id_base = _ID_QUAL_RE.sub("", _EPG_ANY_SUFFIX_RE.sub("", clean_text(tvg_id)))
    id_key = strip_accents_key(id_base)

    if name_key:
        for pat in (
            r"(vtv\d{1,2})(?:hd|sd|fhd|uhd|4k|2k)?",
            r"(sctv\d{1,2})(?:hd|sd|fhd|uhd)?",
            r"(htv\d{1,2})(?:hd|sd|fhd|uhd)?",
        ):
            m = re.fullmatch(pat, name_key)
            if m:
                return m.group(1)
        merged = _match_merged_province(name_key)
        if merged:
            new_key, _, num = merged
            return f"{new_key}{num}" if num and num != "1" else new_key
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
        "sctv": "SCTV", "fm": "FM", "radio": "FM", "radiofm": "FM",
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


def is_ott_stream_url(*urls: str) -> bool:
    for url in urls:
        if not url:
            continue
        try:
            parsed = urlparse(url.strip())
            host = (parsed.hostname or "").casefold().rstrip(".")
            full = f"{host}{parsed.path}".casefold()
        except (AttributeError, ValueError):
            full = url.casefold()
        if any(marker in full for marker in OTT_HOST_MARKERS):
            return True
    return False


def channel_rank(channel: Channel) -> tuple[int, int, int, float]:
    return (
        channel.quality_rank,
        0 if is_ott_stream_url(channel.final_url, channel.url) else 1,
        channel.health_status,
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
            async with session.get(
                url,
                headers=request_headers(),
                timeout=timeout,
                allow_redirects=True,
                max_redirects=MAX_REDIRECTS,
            ) as resp:
                resp.raise_for_status()
                return (await resp.read()).decode("utf-8-sig", errors="replace")
        except (aiohttp.ClientError, asyncio.TimeoutError, aiohttp.TooManyRedirects) as exc:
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
                    quality_rank=infer_quality_rank(name, url, raw_group),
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
                        quality_rank=infer_quality_rank(name, url, raw_group),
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
            out.append(Channel(
                name=clean_text(name),
                url=url,
                source=source,
                group=infer_group(name),
                quality_rank=infer_quality_rank(name, url),
            ))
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
    merged = _match_merged_province(key)
    if merged:
        new_key, _, num = merged
        keys.add(new_key)
        if num:
            keys.add(f"{new_key}{num}")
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

    alias_name = resolve_channel_alias(channel.name, channel.tvg_id)
    if alias_name:
        channel.name = alias_name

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


def load_stream_cache(now: float) -> dict[str, dict[str, Any]]:
    if (STREAM_CACHE_TTL_SEC <= 0 and STREAM_CACHE_NEG_TTL_SEC <= 0) or not STREAM_CACHE_PATH.exists():
        return {}
    try:
        raw = json.loads(STREAM_CACHE_PATH.read_text(encoding="utf-8"))
        if not isinstance(raw, dict):
            return {}
        valid: dict[str, dict[str, Any]] = {}
        for k, entry in raw.items():
            if not isinstance(entry, dict):
                continue
            ts = float(entry.get("ts", 0))
            ttl = STREAM_CACHE_TTL_SEC if entry.get("alive") else STREAM_CACHE_NEG_TTL_SEC
            if ttl > 0 and (now - ts) <= ttl:
                valid[k] = entry
        return valid
    except Exception as exc:
        logging.warning("Lỗi đọc stream cache %s: %s", STREAM_CACHE_PATH, exc)
        return {}


def save_stream_cache(cache: dict[str, dict[str, Any]]) -> None:
    if STREAM_CACHE_TTL_SEC <= 0 and STREAM_CACHE_NEG_TTL_SEC <= 0:
        return
    try:
        STREAM_CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
        temp = STREAM_CACHE_PATH.with_suffix(STREAM_CACHE_PATH.suffix + ".tmp")
        temp.write_text(json.dumps(cache, ensure_ascii=False, indent=2), encoding="utf-8")
        temp.replace(STREAM_CACHE_PATH)
    except Exception as exc:
        logging.warning("Lỗi ghi stream cache %s: %s", STREAM_CACHE_PATH, exc)


def _is_html_payload(content_type: str, chunk: bytes) -> bool:
    prefix = chunk.lstrip(b"\xef\xbb\xbf\x00\t\r\n ").lower()
    return content_type in {"text/html", "application/xhtml+xml"} or prefix.startswith(
        (b"<!doctype html", b"<html", b"<head", b"<body")
    )


def _is_json_error_payload(chunk: bytes) -> bool:
    prefix = chunk.lstrip(b"\xef\xbb\xbf\x00\t\r\n ").lower()
    if not prefix.startswith((b"{", b"[")):
        return False
    try:
        payload = json.loads(chunk.decode("utf-8-sig", errors="strict"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        return False
    if isinstance(payload, dict):
        status_text = str(payload.get("status", "")).casefold()
        msg = str(payload.get("message", payload.get("error", ""))).casefold()
        if status_text in {"error", "failed", "fail"} or any(
            t in msg for t in (
                "not found", "unauthorized", "forbidden", "expired",
                "invalid token", "channel unavailable", "stream offline",
            )
        ):
            return True
    return False


def _rank_hls_variants(master_text: str, base_url: str) -> list[tuple[int, str]]:
    lines = [ln.strip() for ln in master_text.splitlines() if ln.strip()]
    variants: list[tuple[int, int, int, str]] = []
    pending_q = QUALITY_RANK_UNKNOWN
    pending_bw = 0

    for line in lines:
        if line.startswith("#EXT-X-STREAM-INF:"):
            res = _STREAM_INF_RES_RE.search(line)
            bw = _STREAM_INF_BW_RE.search(line)
            height = max(int(res.group(1)), int(res.group(2))) if res else 0
            pending_q = quality_rank_from_height(height) if height else QUALITY_RANK_UNKNOWN
            pending_bw = int(bw.group(1)) if bw else 0
        elif not line.startswith("#"):
            variants.append((pending_q, -pending_bw, len(variants), urljoin(base_url, line)))
            pending_q = QUALITY_RANK_UNKNOWN
            pending_bw = 0

    variants.sort(key=lambda item: (item[0], item[1], item[2]))
    return [(q, u) for q, _, _, u in variants]


def _extract_hls_segment_url(media_text: str, base_url: str) -> str | None:
    for line in media_text.splitlines():
        s = line.strip()
        if s.startswith("#EXT-X-MAP:"):
            m = _URI_ATTR_RE.search(s)
            if m:
                return urljoin(base_url, m.group(1))
    for line in media_text.splitlines():
        s = line.strip()
        if s and not s.startswith("#"):
            return urljoin(base_url, s)
    return None


def _pick_best_dash_variant(mpd_text: str, base_url: str) -> tuple[str, int]:
    heights = [int(h) for h in _MPD_REP_HEIGHT_RE.findall(mpd_text)]
    best_q = quality_rank_from_height(max(heights)) if heights else QUALITY_RANK_UNKNOWN
    base_match = _MPD_BASE_URL_RE.search(mpd_text)
    base_target = urljoin(base_url, base_match.group(1).strip()) if base_match else base_url
    seg_match = _MPD_SEG_TEMPLATE_RE.search(mpd_text)
    if seg_match:
        init_tpl = seg_match.group(1) or seg_match.group(2)
        if init_tpl:
            init_path = init_tpl.replace("$RepresentationID$", "0").replace("$Bandwidth$", "0").replace("$Number$", "1")
            return urljoin(base_target, init_path), best_q
    return base_target, best_q


async def _fetch_payload(
    session: aiohttp.ClientSession,
    url: str,
    headers: dict[str, str],
    timeout: aiohttp.ClientTimeout,
    range_bytes: str | None = "0-65535",
) -> tuple[int, str, str, bytes]:
    req_headers = dict(headers)
    if range_bytes:
        req_headers["Range"] = f"bytes={range_bytes}"
    async with session.get(
        url,
        headers=req_headers,
        timeout=timeout,
        allow_redirects=True,
        max_redirects=MAX_REDIRECTS,
    ) as resp:
        ct = resp.headers.get("Content-Type", "").lower().split(";", 1)[0].strip()
        body = await resp.content.read(65536)
        return resp.status, str(resp.url), ct, body


async def _fetch_with_range_fallback(
    session: aiohttp.ClientSession,
    url: str,
    headers: dict[str, str],
    timeout: aiohttp.ClientTimeout,
    range_bytes: str = "0-65535",
) -> tuple[int, str, str, bytes]:
    status, final_url, ct, body = await _fetch_payload(session, url, headers, timeout, range_bytes)
    if status in (403, 416) or (status in (200, 206) and not body):
        status2, final_url2, ct2, body2 = await _fetch_payload(session, url, headers, timeout, None)
        if status2 in (200, 206) and body2:
            return status2, final_url2, ct2, body2
    return status, final_url, ct, body


async def probe_stream(
    session: aiohttp.ClientSession,
    channel: Channel,
    sem: asyncio.Semaphore,
) -> tuple[bool, int, str, float]:
    timeout = aiohttp.ClientTimeout(total=CHECK_TIMEOUT, connect=min(5.0, CHECK_TIMEOUT))
    async with sem:
        declared_ua = stream_check_headers(channel).get("User-Agent", "")
        user_agents = [declared_ua] if declared_ua and declared_ua != USER_AGENT else CHECK_USER_AGENTS

        for ua in user_agents:
            headers = stream_check_headers(channel, ua)
            start = time.perf_counter()
            try:
                status, final_url, ct, chunk = await _fetch_with_range_fallback(session, channel.url, headers, timeout)
                if status in (404, 410) or status not in (200, 206):
                    continue
                if not chunk or _is_html_payload(ct, chunk) or _is_json_error_payload(chunk):
                    continue

                text_sample = chunk.decode("utf-8-sig", errors="ignore")
                best_q = channel.quality_rank

                if "#EXTM3U" in text_sample and "#EXT-X-STREAM-INF" in text_sample:
                    for var_q, variant_url in _rank_hls_variants(text_sample, final_url):
                        v_status, v_final, v_ct, v_chunk = await _fetch_with_range_fallback(session, variant_url, headers, timeout)
                        if v_status not in (200, 206) or not v_chunk or _is_html_payload(v_ct, v_chunk):
                            continue
                        seg_url = _extract_hls_segment_url(v_chunk.decode("utf-8-sig", errors="ignore"), v_final)
                        if not seg_url:
                            continue
                        s_status, _, s_ct, s_chunk = await _fetch_with_range_fallback(session, seg_url, headers, timeout, "0-8191")
                        if s_status not in (200, 206) or not s_chunk or _is_html_payload(s_ct, s_chunk):
                            continue
                        q = var_q if var_q != QUALITY_RANK_UNKNOWN else best_q
                        return True, q, final_url, (time.perf_counter() - start) * 1000
                    continue

                if "#EXTM3U" in text_sample:
                    seg_url = _extract_hls_segment_url(text_sample, final_url)
                    if not seg_url:
                        continue
                    s_status, _, s_ct, s_chunk = await _fetch_with_range_fallback(session, seg_url, headers, timeout, "0-8191")
                    if s_status not in (200, 206) or not s_chunk or _is_html_payload(s_ct, s_chunk):
                        continue
                    return True, best_q, final_url, (time.perf_counter() - start) * 1000

                if "dash+xml" in ct or "<mpd" in text_sample.lower() or final_url.casefold().endswith(".mpd"):
                    seg_url, mpd_q = _pick_best_dash_variant(text_sample, final_url)
                    if mpd_q != QUALITY_RANK_UNKNOWN:
                        best_q = mpd_q
                    if seg_url != final_url:
                        s_status, _, s_ct, s_chunk = await _fetch_with_range_fallback(session, seg_url, headers, timeout, "0-8191")
                        if s_status not in (200, 206) or not s_chunk or _is_html_payload(s_ct, s_chunk):
                            continue
                    return True, best_q, final_url, (time.perf_counter() - start) * 1000

                return True, best_q, final_url, (time.perf_counter() - start) * 1000
            except (aiohttp.ClientError, asyncio.TimeoutError, aiohttp.TooManyRedirects, ValueError):
                continue

        return False, channel.quality_rank, channel.url, 1e9


async def validate_streams(session: aiohttp.ClientSession, channels: list[Channel]) -> list[Channel]:
    now = time.time()
    cache = load_stream_cache(now)
    sem = asyncio.Semaphore(CHECK_CONCURRENCY)
    to_check: list[Channel] = []
    kept: list[Channel] = []

    for ch in channels:
        key = canonical_stream_url(ch.url)
        entry = cache.get(key)
        if entry is not None:
            if not entry.get("alive"):
                continue
            ch.health_status = 0
            ch.quality_rank = int(entry.get("quality_rank", ch.quality_rank))
            ch.final_url = str(entry.get("final_url") or ch.url)
            ch.latency_ms = float(entry.get("latency_ms", 1e9))
            kept.append(ch)
        else:
            to_check.append(ch)

    if to_check:
        results = await asyncio.gather(*(probe_stream(session, ch, sem) for ch in to_check))
        for ch, (alive, q_rank, final_url, latency) in zip(to_check, results):
            key = canonical_stream_url(ch.url)
            cache[key] = {
                "ts": now,
                "alive": alive,
                "quality_rank": q_rank,
                "final_url": final_url,
                "latency_ms": latency,
            }
            if alive:
                ch.health_status = 0
                ch.quality_rank = q_rank
                ch.final_url = final_url
                ch.latency_ms = latency
                kept.append(ch)
        save_stream_cache(cache)

    logging.info("Stream hợp lệ: giữ %d/%d (cache hit: %d)", len(kept), len(channels), len(channels) - len(to_check))
    return kept


def _prefer_channel_record(old: Channel, new: Channel) -> Channel:
    old_logo = old.logo if old.source == "dltivi" and valid_http_url(old.logo) else ""
    new_logo = new.logo if new.source == "dltivi" and valid_http_url(new.logo) else ""
    winner, other = (new, old) if channel_rank(new) < channel_rank(old) else (old, new)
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
        key = canonical_stream_url(ch.final_url or ch.url)
        if key not in by_url:
            by_url[key] = ch
            order.append(key)
        else:
            by_url[key] = _prefer_channel_record(by_url[key], ch)
    return [by_url[key] for key in order]


def _channel_identity_aliases(ch: Channel) -> set[str]:
    aliases = {"url:" + canonical_stream_url(ch.final_url or ch.url)}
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
        ranked = sorted(records, key=channel_rank)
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
