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
from typing import Any, Final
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

USER_AGENT = "Mozilla/5.0 (compatible; IPTVPlaylistBuilder/4.1)"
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

INTERNATIONAL_IDS: Final[frozenset[str]] = frozenset({
    "boxhits", "musicbox", "tvb", "tvbvietnam",
})

_CHANNEL_DATA: Final[dict[str, tuple[str, str]]] = {
    # VTV
    "vtv1hd": ("VTV1", "VTV"),
    "vtv2hd": ("VTV2", "VTV"),
    "vtv3hd": ("VTV3", "VTV"),
    "vtv4hd": ("VTV4", "VTV"),
    "vtv5hd": ("VTV5", "VTV"),
    "vtv5hdtnb": ("VTV5 Tây Nam Bộ", "VTV"),
    "vtv5hdtn": ("VTV5 Tây Nguyên", "VTV"),
    "vtv6hd": ("VTV6", "VTV"),
    "vtv7hd": ("VTV7", "VTV"),
    "vtv8hd": ("VTV8", "VTV"),
    "vtv9hd": ("VTV9", "VTV"),
    "vtv10hd": ("VTV10", "VTV"),
    # HTV / HTVC
    "htv1hd": ("HTV1", "HTV"),
    "htv2hd": ("HTV2", "HTV"),
    "htv3hd": ("HTV3", "HTV"),
    "htv4hd": ("HTV4", "HTV"),
    "htv5": ("HTV5", "HTV"),
    "htv7hd": ("HTV7", "HTV"),
    "htv9hd": ("HTV9", "HTV"),
    "htvthethaohd": ("HTVC Thể Thao", "HTV"),
    "htvccanachd": ("HTVC Ca Nhạc", "HTV"),
    "htvcdulichhd": ("HTVC Du Lịch", "HTV"),
    "htvcgiadinhhd": ("HTVC Gia Đình", "HTV"),
    "htvcphimhd": ("HTVC Phim", "HTV"),
    "htvcphunuhd": ("HTVC Phụ Nữ", "HTV"),
    "htvcthuanviethd": ("HTVC Thuần Việt", "HTV"),
    "htvcplushd": ("HTVC+", "HTV"),
    # Quốc phòng / An ninh / Đặc biệt
    "antv": ("ANTV", "QDVN"),
    "qpvn": ("QPVN", "QDVN"),
    "vietnamtoday": ("Vietnam Today", "QDVN"),
    # Địa phương — Miền Bắc
    "hagiang": ("Hà Giang", "Hà Giang"),
    "tuyenquang": ("Tuyên Quang", "Tuyên Quang"),
    "caobang": ("Cao Bằng", "Cao Bằng"),
    "langson": ("Lạng Sơn", "Lạng Sơn"),
    "backan": ("Bắc Kạn", "Bắc Kạn"),
    "thainguyen": ("Thái Nguyên", "Thái Nguyên"),
    "quangninh1": ("Quảng Ninh 1", "Quảng Ninh"),
    "quangninh3": ("Quảng Ninh 3", "Quảng Ninh"),
    "bacgiang": ("Bắc Giang", "Bắc Giang"),
    "bacninh": ("Bắc Ninh", "Bắc Ninh"),
    "laocai": ("Lào Cai", "Lào Cai"),
    "yenbai": ("Yên Bái", "Yên Bái"),
    "phutho": ("Phú Thọ", "Phú Thọ"),
    "vinhphuc": ("Vĩnh Phúc", "Vĩnh Phúc"),
    "hanoi1": ("Hà Nội 1", "Hà Nội"),
    "hanoi2": ("Hà Nội 2", "Hà Nội"),
    "hoabinh": ("Hòa Bình", "Hòa Bình"),
    "sonla": ("Sơn La", "Sơn La"),
    "dienbien": ("Điện Biên", "Điện Biên"),
    "laichau": ("Lai Châu", "Lai Châu"),
    "haiphong": ("Hải Phòng", "Hải Phòng"),
    "haiphong3": ("Hải Phòng 3", "Hải Phòng"),
    "haiphongplus": ("Hải Phòng +", "Hải Phòng"),
    "haiduong": ("Hải Dương", "Hải Dương"),
    "hungyen": ("Hưng Yên", "Hưng Yên"),
    "thaibinh": ("Thái Bình", "Thái Bình"),
    "namdinh": ("Nam Định", "Nam Định"),
    "hanam": ("Hà Nam", "Hà Nam"),
    "ninhbinh": ("Ninh Bình", "Ninh Bình"),
    # Địa phương — Miền Trung
    "thanhhoa": ("Thanh Hóa", "Thanh Hóa"),
    "nghean": ("Nghệ An", "Nghệ An"),
    "hatinh": ("Hà Tĩnh", "Hà Tĩnh"),
    "quangbinh": ("Quảng Bình", "Quảng Bình"),
    "quangtri": ("Quảng Trị", "Quảng Trị"),
    "hue": ("Huế", "Thừa Thiên Huế"),
    "danang1": ("Đà Nẵng 1", "Đà Nẵng"),
    "danang2": ("Đà Nẵng 2", "Đà Nẵng"),
    "quangnam": ("Quảng Nam", "Quảng Nam"),
    "quangngai": ("Quảng Ngãi 1", "Quảng Ngãi"),
    "quangngai2": ("Quảng Ngãi 2", "Quảng Ngãi"),
    "binhdinh": ("Bình Định", "Bình Định"),
    "phuyen": ("Phú Yên", "Phú Yên"),
    "khanhhoa": ("Khánh Hòa", "Khánh Hòa"),
    "khanhhoa1": ("Khánh Hòa 1", "Khánh Hòa"),
    "khanhhoa2": ("Khánh Hòa 2", "Khánh Hòa"),
    "ninhthuan": ("Ninh Thuận", "Ninh Thuận"),
    "binhthuan": ("Bình Thuận", "Bình Thuận"),
    # Địa phương — Tây Nguyên
    "kontum": ("Kon Tum", "Kon Tum"),
    "gialai": ("Gia Lai", "Gia Lai"),
    "daklak": ("Đắk Lắk", "Đắk Lắk"),
    "daknong": ("Đắk Nông", "Đắk Nông"),
    "lamdong1": ("Lâm Đồng 1", "Lâm Đồng"),
    "lamdong2": ("Lâm Đồng 2", "Lâm Đồng"),
    # Địa phương — Miền Nam
    "binhphuoc": ("Bình Phước", "Bình Phước"),
    "tayninh1": ("Tây Ninh", "Tây Ninh"),
    "binhduong": ("Bình Dương", "Bình Dương"),
    "dongnai1": ("Đồng Nai 1", "Đồng Nai"),
    "dongnai2": ("Đồng Nai 2", "Đồng Nai"),
    "baria": ("Bà Rịa - Vũng Tàu", "Bà Rịa - Vũng Tàu"),
    "longan": ("Long An", "Long An"),
    "tiengiang": ("Tiền Giang", "Tiền Giang"),
    "bentre": ("Bến Tre", "Bến Tre"),
    "dongthap1": ("Đồng Tháp 1", "Đồng Tháp"),
    "dongthap2": ("Đồng Tháp 2", "Đồng Tháp"),
    "vinhlong1hd": ("Vĩnh Long 1", "Vĩnh Long"),
    "vinhlong2hd": ("Vĩnh Long 2", "Vĩnh Long"),
    "vinhlong3hd": ("Vĩnh Long 3", "Vĩnh Long"),
    "vinhlong4hd": ("Vĩnh Long 4", "Vĩnh Long"),
    "vinhlong5hd": ("Vĩnh Long 5", "Vĩnh Long"),
    "travinh": ("Trà Vinh", "Trà Vinh"),
    "angiang1": ("An Giang 1", "An Giang"),
    "angiang2": ("An Giang 2", "An Giang"),
    "angiang3": ("An Giang 3", "An Giang"),
    "kiengiang": ("Kiên Giang", "Kiên Giang"),
    "cantho1": ("Cần Thơ 1", "Cần Thơ"),
    "cantho2": ("Cần Thơ 2", "Cần Thơ"),
    "cantho3": ("Cần Thơ 3", "Cần Thơ"),
    "haugiang": ("Hậu Giang", "Hậu Giang"),
    "soctrang": ("Sóc Trăng", "Sóc Trăng"),
    "baclieu": ("Bạc Liêu", "Bạc Liêu"),
    "camau": ("Cà Mau", "Cà Mau"),
}

TVG_ID_MAP: Final[dict[str, str]] = {
    "vtv5taynambo": "vtv5hdtnb",
    "vtv5taynguyen": "vtv5hdtn",
    "vtv6": "vtv6hd",
    "vtv10": "vtv10hd",
    "htv1": "htv1hd",
    "htv2": "htv2hd",
    "htv3": "htv3hd",
    "htv4": "htv4hd",
    "htv7": "htv7hd",
    "htv9": "htv9hd",
    "htvsport": "htvthethaohd",
    "htvsports": "htvthethaohd",
    "htvthethao": "htvthethaohd",
    "htvccanhachd": "htvccanachd",
    "htvcfamily": "htvcgiadinhhd",
    "htvcfamilyhd": "htvcgiadinhhd",
    "htvcmovies": "htvcphimhd",
    "htvcmovieshd": "htvcphimhd",
    "htvcwomen": "htvcphunuhd",
    "htvcwomenhd": "htvcphunuhd",
    "htvcthuanviet": "htvcthuanviethd",
    "antvhd": "antv",
    "qpvnhd": "qpvn",
    "tayninhtv": "tayninh1",
    "dongthap": "dongthap1",
    "cantho": "cantho1",
    "lamdong": "lamdong1",
    "ltv": "laichau",
    "binhthuantv": "lamdong2",
    "camautv": "camau",
    "canthotv": "cantho1",
    "canthotv2": "cantho2",
    "canthotv3": "cantho3",
    "daklaktv": "daklak",
    "dienbientv": "dienbien",
    "langsontv": "langson",
    "laocaitv": "laocai",
    "ngheantv": "nghean",
    "thainguyentv": "thainguyen",
    "vinhlongtv1": "vinhlong1hd",
    "vinhlongtv2": "vinhlong2hd",
    "vinhlongtv3": "vinhlong3hd",
    "vinhlongtv4": "vinhlong4hd",
    "vinhlongtv5": "vinhlong5hd",
    "thvl1hd": "vinhlong1hd",
    "thvl1": "vinhlong1hd",
    "thvl2hd": "vinhlong2hd",
    "thvl2": "vinhlong2hd",
    "thvl3hd": "vinhlong3hd",
    "thvl3": "vinhlong3hd",
    "thvl4hd": "vinhlong4hd",
    "thvl4": "vinhlong4hd",
    "thvl5hd": "vinhlong5hd",
    "thvl5": "vinhlong5hd",
}

PROVINCE_MERGE_MAP: Final[dict[str, tuple[str, str]]] = {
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
    "vtvgo phim", "vtvgophim", "bibi", "cine", "golf", "infotv",
    "kids", "onlife", "onmovies", "onmusic", "o2tv", "phimviet",
    "sports", "style", "trending", "vfamily", "viedramas", "giaitri",
)
JUNK_PATTERNS = (
    "test", "backup", "demo", "offline", "undefined", "null",
    "sample", "xxx", "error", "placeholder",
)

QUALITY_RANK_UNKNOWN = 5

_SPACE_RE = re.compile(r"\s+")
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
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


def _strip_quality_suffix(value: str) -> str:
    text = _PAREN_QUAL_RE.sub(" ", clean_text(value))
    text = _BRACKET_QUAL_RE.sub(" ", text)
    text = _GEO_RE.sub(" ", text)
    return clean_text(_TRAIL_QUAL_RE.sub("", text))


def normalize_tvg_id(raw_id: str) -> str:
    clean = _ID_QUAL_RE.sub("", _EPG_ANY_SUFFIX_RE.sub("", clean_text(raw_id).casefold())).replace("-", "")
    clean = strip_accents_key(clean)
    clean = clean.replace("taynambo", "tnb").replace("taynguyen", "tn")
    return TVG_ID_MAP.get(clean, clean)


def _lookup_channel_catalog(name: str, tvg_id: str = "") -> tuple[str, str, str] | None:
    candidates: list[str] = []
    if tvg_id:
        norm_id = normalize_tvg_id(tvg_id)
        if norm_id:
            candidates.append(norm_id)
    if name:
        name_key = normalize_tvg_id(_strip_quality_suffix(name))
        if name_key and name_key not in candidates:
            candidates.append(name_key)

    for key in candidates:
        entry = _CHANNEL_DATA.get(key)
        if entry:
            display_name, tag = entry
            if tag == "VTV":
                group = "VTV"
            elif tag == "HTV":
                group = "HTVC" if display_name.startswith("HTVC") else "HTV"
            elif tag == "QDVN":
                group = "Đặc biệt"
            else:
                group = "Địa phương"
            return key, display_name, group
    return None


def _match_merged_province(key: str) -> tuple[str, str] | None:
    base = re.sub(r"(?:tv)?\d+$", "", key)
    suffix = re.search(r"(\d+)$", key)
    num = suffix.group(1) if suffix else ""
    for candidate in (key, base):
        if candidate in PROVINCE_MERGE_MAP:
            new_key, _ = PROVINCE_MERGE_MAP[candidate]
            return (f"{new_key}{num}" if num and num != "1" else new_key), new_key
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


def _semantic_dedup_key(name: str, tvg_id: str = "") -> str:
    key = normalize_channel_key(name, tvg_id)
    key = re.sub(r"(?:hd|sd|fhd|uhd|4k|2k)$", "", key)
    key = re.sub(r"tv(?=\d|$)", "", key)
    key = key.replace("taynambo", "tnb").replace("taynguyen", "tn")
    return key


def normalize_channel_key(name: str, tvg_id: str = "") -> str:
    catalog = _lookup_channel_catalog(name, tvg_id)
    if catalog:
        canon_id, _, _ = catalog
        merged = _match_merged_province(canon_id)
        return merged[0] if merged else canon_id

    name_key = normalize_tvg_id(_strip_quality_suffix(name))
    id_key = normalize_tvg_id(tvg_id)
    for key in (name_key, id_key):
        if not key:
            continue
        for pat in (
            r"(vtv\d{1,2})(?:hd|sd|fhd|uhd|4k|2k)?",
            r"(sctv\d{1,2})(?:hd|sd|fhd|uhd)?",
            r"(htv\d{1,2})(?:hd|sd|fhd|uhd)?",
        ):
            m = re.fullmatch(pat, key)
            if m:
                return m.group(1)
        merged = _match_merged_province(key)
        if merged:
            return merged[0]
        return key
    return ""


def infer_group(name: str, tvg_id: str = "", explicit: str = "") -> str:
    catalog = _lookup_channel_catalog(name, tvg_id)
    if catalog:
        return catalog[2]

    name_key = normalize_tvg_id(_strip_quality_suffix(name))
    id_key = normalize_tvg_id(tvg_id)
    combined = f"{id_key} {name_key}".strip()
    supplied_key = strip_accents_key(explicit)

    if id_key in INTERNATIONAL_IDS or any(
        m in combined for m in ("boxhits", "musicbox", "tvb", "tvbvietnam")
    ):
        return "Quốc Tế"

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
        id_key in {"antv", "qpvn", "vietnamtoday"}
        or name_key in {"antv", "anninhtv", "anninhtruyenhinh", "qpvn", "quocphongvietnam", "vietnamtoday"}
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


def normalize_channel(channel: Channel, dltivi_logo_index: dict[str, str]) -> Channel:
    raw_id = normalize_tvg_id(channel.tvg_id)
    catalog = _lookup_channel_catalog(channel.name, raw_id)
    if catalog:
        canon_id, display_name, group_label = catalog
        channel.tvg_id = canon_id
        channel.name = display_name
        channel.group = group_label
    else:
        channel.tvg_id = raw_id or channel.tvg_id
        channel.group = infer_group(channel.name, channel.tvg_id, channel.group)

    dltivi_logo = ""
    for candidate in (channel.tvg_id, raw_id, channel.name):
        key = normalize_tvg_id(candidate)
        if key and valid_http_url(dltivi_logo_index.get(key, "")):
            dltivi_logo = dltivi_logo_index[key]
            break
    if channel.source == "dltivi" and valid_http_url(channel.logo):
        dltivi_logo = channel.logo
    if dltivi_logo:
        channel.logo = dltivi_logo
    elif not valid_http_url(channel.logo):
        channel.logo = ""

    channel.canon_key = normalize_channel_key(channel.name, channel.tvg_id)
    return channel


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
    semantic = _semantic_dedup_key(ch.name, ch.tvg_id)
    if semantic:
        aliases.add("sem:" + semantic)
    if ch.canon_key:
        aliases.add("canon:" + _semantic_dedup_key(ch.canon_key, ""))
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
                    key = normalize_tvg_id(alias)
                    if key:
                        dltivi_logo_index.setdefault(key, ch.logo)

        channels = [
            normalize_channel(ch, dltivi_logo_index)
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
