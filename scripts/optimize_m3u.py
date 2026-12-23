#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
Vietnam IPTV playlist builder
- Fetches multiple M3U/NDL sources
- Reads the saved EPG JSON at m3u/epgiovn.json (no EPG API request)
- Uses the saved JSON as the canonical channel catalog and logo fallback
- Normalizes, validates and deduplicates streams
- Writes m3u/listtivi.m3u

Python 3.10+
Install: pip install aiohttp
Optional environment variables:
  VN_PROXY=http://user:pass@host:port
  OUTPUT_PATH=m3u/listtivi.m3u
  STREAM_CHECK=true|false
  CHECK_CONCURRENCY=40
  CHECK_TIMEOUT=10
  CHECK_USER_AGENTS='ua1||ua2'  # tùy chọn, phân cách bằng ||
  SOURCE_TIMEOUT=25
"""

from __future__ import annotations

import asyncio
from datetime import datetime
import json
import logging
import os
import re
import sys
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse
from zoneinfo import ZoneInfo

import aiohttp

# ---------------------------------------------------------------------------
# Configuration
# ---------------------------------------------------------------------------

SOURCES: dict[str, str] = {
    "dltivi": "https://raw.githubusercontent.com/DinhLap96/ListTivi/refs/heads/main/ListTiVi/dltivi_v2.ndl",
    "vietng": "https://raw.githubusercontent.com/vietng228/m3u/refs/heads/main/test.m3u",
    "iptv_org": "https://raw.githubusercontent.com/iptv-org/iptv/refs/heads/master/streams/vn.m3u",
    "vmttv": "https://raw.githubusercontent.com/vuminhthanh12/vuminhthanh12/refs/heads/main/vmttv",
}

# Metadata chỉ đọc từ JSON đã lưu sẵn; không gọi EPG API trong lúc chạy.
# Các XML EPG này vẫn được công bố trong header playlist.

DEFAULT_EPG_XML_URLS = [
    "https://epg.io.vn/epg.xml",
    "http://lichphatsong.xyz/schedule/epg.xml",
    "https://lichphatsong.io.vn/epg.xml",
]
EPG_XML_URLS = [
    item.strip() for item in os.getenv("EPG_XML_URLS", ",".join(DEFAULT_EPG_XML_URLS)).split(",")
    if item.strip()
]
EPG_CACHE_PATH = Path(os.getenv("EPG_CACHE_PATH", "m3u/epgiovn.json"))

OUTPUT_PATH = Path(os.getenv("OUTPUT_PATH", "m3u/listtivi.m3u"))
VN_PROXY = os.getenv("VN_PROXY", "").strip() or None
SOURCE_TIMEOUT = float(os.getenv("SOURCE_TIMEOUT", "25"))
CHECK_TIMEOUT = float(os.getenv("CHECK_TIMEOUT", "10"))
CHECK_CONCURRENCY = max(1, int(os.getenv("CHECK_CONCURRENCY", "40")))
STREAM_CHECK = os.getenv("STREAM_CHECK", "true").strip().lower() not in {
    "0", "false", "no", "off"
}
MAX_RETRIES = max(0, int(os.getenv("MAX_RETRIES", "2")))
USER_AGENT = "Mozilla/5.0 (compatible; IPTVPlaylistBuilder/2.0)"
# Healthcheck thử nhiều kiểu player phổ biến trên Android TV. Không thể biết chính xác
# User-Agent riêng của mọi OTT app; nếu nguồn có #EXTVLCOPT/#KODIPROP khai báo UA,
# ưu tiên dùng đúng UA đó thay vì giả lập UA khác.
DEFAULT_CHECK_USER_AGENTS = [
    # OTT Navigator documents this app/player-style request format.
    "OTT Navigator/1.7.5.2 (Linux;Android 14) ExoPlayerLib/2.19.1",
    # Common native Android player and VLC-compatible probes.
    "ExoPlayerLib/2.19.1 (Linux;Android 14)",
    "VLC/3.0.21 LibVLC/3.0.21",
    "Mozilla/5.0 (Linux; Android 14; Android TV) AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36",
]
CHECK_USER_AGENTS = [
    value.strip() for value in os.getenv("CHECK_USER_AGENTS", "||".join(DEFAULT_CHECK_USER_AGENTS)).split("||")
    if value.strip()
]

# URL từ nền tảng OTT/CDN của nhà cung cấp được ưu tiên hơn playlist tổng hợp.
# Đây chỉ là điểm xếp hạng, KHÔNG phải whitelist: URL nguồn nào cũng có thể được chọn
# nếu qua healthcheck. Nhận diện theo hostname và các dấu hiệu CDN thực tế.
SOURCE_PRIORITY = {"dltivi": 1, "vietng": 2, "iptv_org": 3, "vmttv": 4}
OTT_HOST_MARKERS = (
    "fptplay", "fptplaybox", "vtvprime", "tv360", "viettel", "vieon",
    "mytv", "vtvcab", "sctv", "cliptv", "kplus", "k-plus", "onplus",
    "vtvdigital.vn", "vtvgolive", "sctvdrm", "seenow.vn",
    "mytvnet.vn", "fptplay.net", "fptplay53.net",
)


def is_ott_stream_url(url: str) -> bool:
    try:
        parsed = urlparse(url.strip())
        host = (parsed.hostname or "").casefold().rstrip(".")
        full = f"{host}{parsed.path}".casefold()
    except (AttributeError, ValueError):
        full = url.casefold()
    return any(marker in full for marker in OTT_HOST_MARKERS)


def stream_priority(channel: "Channel") -> tuple[int, int, int, float]:
    # URL đã xác nhận hoạt động thắng URL chưa kết luận; trong cùng trạng thái,
    # OTT đứng trước nguồn tổng hợp. URL không rõ trạng thái vẫn được giữ làm fallback.
    return (channel.health_status,
            0 if is_ott_stream_url(channel.url) else 1,
            SOURCE_PRIORITY.get(channel.source, 99), channel.latency_ms)
# Thứ tự nhóm theo giao diện OTT mà người dùng yêu cầu.
GROUP_ORDER = [
    "VTV", "VTVCab ON", "HTV", "HTVC", "SCTV",
    "Đặc biệt", "Địa phương", "Quốc Tế", "Khác",
]

# Emoji chỉ dùng ở group-title khi xuất M3U; tên nhóm nội bộ vẫn giữ nguyên
# để việc phân loại, sắp xếp và chống duplicate không bị ảnh hưởng.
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

# Các tên nhóm đầu vào chung chung không được giữ nguyên vì sẽ làm sai thứ tự OTT.
GENERIC_GROUPS = {
    "", "truyenhinh", "television", "general", "other", "khac", "unknown",
}

LOCAL_MARKERS = (
    "angiang", "bacninh", "camau", "cantho", "caobang", "daklak",
    "danang", "dienbien", "dongnai", "dongthap", "gialai", "haiphong",
    "hanoi", "hatinh", "hungyen", "khanhhoa", "laichau", "lamdong",
    "laocai", "langson", "nghean", "ninhbinh", "phutho", "quangnam",
    "quangngai", "quangninh", "quangtri", "sonla", "tayninh",
    "thainguyen", "thanhhoa", "tuyenquang", "vinhlong", "yenbai",
    "haiduong", "binhdinh", "quangbinh", "hue", "kontum", "daknong",
    "binhthuan", "hagiang", "bacgiang", "baclieu", "bentre", "binhduong",
    "binhphuoc", "caobang", "daknong", "haugiang", "kiengiang",
    "longan", "namdinh", "ninhthuan", "soctrang", "thaibinh", "tiengiang",
    "travinh", "tuyenquang", "phuyen", "quangbinh", "quangnam",
)

SPECIAL_MARKERS = (
    "boxhits", "musicbox", "hitv", "youtv", "tvb", "vietnamtoday",
    "vtvgo phim", "vtvgophim", "bibi", "cine", "golf", "infotv",
    "kids", "onlife", "onmovies", "onmusic", "o2tv", "phimviet",
    "sports", "style", "trending", "vfamily", "viedramas", "giaitri",
)


# Small, deliberately conservative manual group catalog; EPG is the metadata authority.
MANUAL_CATALOG: dict[str, dict[str, str]] = {
    "vtv1": {"group": "VTV"},
    "vtv2": {"group": "VTV"},
    "vtv3": {"group": "VTV"},
    "vtv4": {"group": "VTV"},
    "vtv5": {"group": "VTV"},
    "vtv5taynguyen": {"group": "VTV"},
    "vtv5taynambo": {"group": "VTV"},
    "vtv6": {"group": "VTV"},
    "vtv7": {"group": "VTV"},
    "vtv8": {"group": "VTV"},
    "vtv9": {"group": "VTV"},
    "htv1": {"group": "HTV"},
    "htv7": {"group": "HTV"},
    "htv9": {"group": "HTV"},
    "htvcgiadinh": {"group": "HTVC"},
    "htvcdulich": {"group": "HTVC"},
    "htvcthuanviet": {"group": "HTVC"},
    "sctv1": {"group": "SCTV"},
    "sctv2": {"group": "SCTV"},
    "sctv3": {"group": "SCTV"},
    "sctv4": {"group": "SCTV"},
    "sctv6": {"group": "SCTV"},
    "sctv9": {"group": "SCTV"},
    "sctv11": {"group": "SCTV"},
    "sctv14": {"group": "SCTV"},
    "sctv15": {"group": "SCTV"},
    "sctv16": {"group": "SCTV"},
    "sctv17": {"group": "SCTV"},
    "sctv18": {"group": "SCTV"},
    "sctv19": {"group": "SCTV"},
    "sctv20": {"group": "SCTV"},
}

JUNK_PATTERNS = (
    "test", "backup", "demo", "offline", "undefined", "null",
    "sample", "xxx", "error", "placeholder",
)

# ---------------------------------------------------------------------------
# Data model and normalization
# ---------------------------------------------------------------------------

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
    health_status: int = 1  # 0=đã xác nhận phản hồi stream; 1=chưa kết luận, vẫn giữ làm dự phòng


def clean_text(value: Any) -> str:
    if value is None:
        return ""
    return re.sub(r"\s+", " ", str(value)).strip()


def strip_accents_key(value: Any) -> str:
    text = unicodedata.normalize("NFKD", clean_text(value).casefold())
    # Chữ Đ/đ không tự phân rã bằng NFKD.
    text = text.replace("đ", "d")
    text = "".join(c for c in text if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]+", "", text)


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
    if not key or not valid_http_url(url):
        return True
    return any(token in key for token in JUNK_PATTERNS)


def is_radio_channel(name: str, group: str = "") -> bool:
    """Loại kênh Radio/FM theo tên hoặc group-title ở mọi nguồn."""
    name_key = strip_accents_key(name)
    group_key = strip_accents_key(group)
    if group_key in {"fm", "radio", "radiofm", "radiostation"}:
        return True
    if "radio" in name_key:
        return True
    # Tên các đài phát thanh thường không ghi chữ Radio trong tên hiển thị.
    if re.fullmatch(r"vov[1-5]|vovgiaothong|vovgt|voh(?:fm)?|xonefm", name_key):
        return True
    # FM là nhãn độc lập/hậu tố hoặc tần số phát thanh, tránh match nhầm chuỗi con.
    if re.search(r"(?:^|\b)fm(?:$|\b)|\b\d{2,3}(?:[.,]\d)?\s*fm\b", clean_text(name), re.I):
        return True
    return False


def canonical_key(name: str, tvg_id: str = "") -> str:
    # Prefer stable provider ID; fall back to normalized display name.
    ident = strip_accents_key(tvg_id)
    return ident or strip_accents_key(name)


def _strip_quality_suffix(value: str) -> str:
    """Bỏ nhãn chất lượng/biến thể kỹ thuật, không làm mất số kênh."""
    text = clean_text(value)
    text = re.sub(r"\s*\([^)]*(?:\d{3,4}\s*p|\d{3,4}i|geo.?blocked|not 24/7|backup)[^)]*\)\s*", " ", text, flags=re.I)
    text = re.sub(r"\s*\[[^]]*(?:geo.?blocked|not 24/7|backup|\d{3,4}\s*p)[^]]*\]\s*", " ", text, flags=re.I)
    text = re.sub(r"\b(?:geo.?blocked|not 24/7|backup)\b", " ", text, flags=re.I)
    # HD/SD/FHD/UHD là hậu tố chất lượng, không phải một kênh khác.
    text = re.sub(r"\s+(?:HD|SD|FHD|UHD|4K|2K)$", "", text, flags=re.I)
    return clean_text(text)


def normalize_channel_key(name: str, tvg_id: str = "") -> str:
    """Khóa nhận diện kênh ổn định, bỏ hậu tố EPG và chất lượng."""
    clean_name = _strip_quality_suffix(name)
    name_key = strip_accents_key(clean_name)
    raw_id = clean_text(tvg_id)
    # EPG IDs thường có dạng VTV1.vn@HD, SCTV11.vn@SD.
    id_base = re.sub(r"\.vn@.*$", "", raw_id, flags=re.I)
    id_base = re.sub(r"(?:[_-](?:hd|sd|fhd|uhd|720p|1080p))$", "", id_base, flags=re.I)
    id_key = strip_accents_key(id_base)

    # Tên kênh có dạng rõ ràng được ưu tiên hơn ID kỹ thuật (vtv1hd).
    # Các biến thể VTV1 HD / VTV1 720p / VTV1 Geo-blocked đều về vtv1.
    if name_key:
        m = re.fullmatch(r"(vtv\d{1,2})(?:hd|sd|fhd|uhd|4k|2k)?", name_key)
        if m:
            return m.group(1)
        m = re.fullmatch(r"(sctv\d{1,2})(?:hd|sd|fhd|uhd)?", name_key)
        if m:
            return m.group(1)
        m = re.fullmatch(r"(htv\d{1,2})(?:hd|sd|fhd|uhd)?", name_key)
        if m:
            return m.group(1)
        # Local station variants: "Da Nang TV1" == "Đà Nẵng";
        # "Vinh Long 1" == "Vinh Long TV1".
        local = re.fullmatch(r"(.+?)(?:tv)?(\d+)", name_key)
        if local and local.group(2) == "1":
            base = local.group(1)
            if any(marker in base for marker in LOCAL_MARKERS):
                return base
        local_tv = re.fullmatch(r"(.+?)tv(\d+)", name_key)
        if local_tv and any(marker in local_tv.group(1) for marker in LOCAL_MARKERS):
            return local_tv.group(1) + local_tv.group(2)
        if name_key:
            return name_key
    return id_key


def infer_group(name: str, tvg_id: str = "", explicit: str = "") -> str:
    name_key = strip_accents_key(_strip_quality_suffix(name))
    id_key = strip_accents_key(re.sub(r"\.vn@.*$", "", clean_text(tvg_id), flags=re.I))
    combined = f"{id_key} {name_key}".strip()
    supplied = clean_text(explicit)
    supplied_key = strip_accents_key(supplied)

    # Chuẩn hóa trực tiếp tên nhóm do nguồn cung cấp.
    if supplied_key in {"vtvcab", "vtvcabon", "vtvcabtv"}:
        return "VTVCab ON"
    if supplied_key in {"quocte", "international", "internationaltv", "internationalchannels"}:
        return "Quốc Tế"
    if supplied_key in {"diaphuong", "local", "localtv"}:
        return "Địa phương"
    if supplied_key == "sctv":
        return "SCTV"

    # FM/radio luôn ở cuối danh sách OTT.
    if supplied_key in {"fm", "radio", "radiofm"} or "radio" in combined:
        return "FM"

    # ANTV và QPVN thuộc nhóm Đặc biệt, không phải thương hiệu VTV.
    # Việc giữ hai kênh này trong playlist còn phụ thuộc kiểm tra stream thực tế.
    if (
        id_key in {"antv", "antvhd", "qpvn", "qpvnhd"}
        or name_key in {"antv", "anninhtv", "anninhtruyenhinh", "qpvn", "quocphongvietnam"}
        or name_key.startswith(("anninhtv", "qpvn"))
    ):
        return "Đặc biệt"

    # Nhà cung cấp cần được xét theo thứ tự cụ thể trước tổng quát.
    if re.search(r"\bvtv\s*\d", name_key) or re.search(r"vtv\d", combined) or name_key.startswith("vtvgo"):
        return "VTV"
    if any(token in combined for token in ("vtvcabon", "onbibi", "oncine", "ongolf", "oninfotv", "onkids", "onlife", "onmovies", "onmusic", "ono2tv", "onphimviet", "onsports", "onstyletv", "ontrending", "onvfamily", "onviedramas", "onviegiaitri", "onechannel")):
        return "VTVCab ON"
    if name_key.startswith("htvc") or id_key.startswith("htvc"):
        return "HTVC"
    if name_key.startswith("htv") or id_key.startswith("htv"):
        return "HTV"
    if name_key.startswith("sctv") or id_key.startswith("sctv"):
        return "SCTV"
    if "vtvcab" in combined or re.search(r"\bon\s*(?:sports|channel|golf|kids|cine|movies|music)", name_key):
        return "VTVCab ON"

    # Nhóm địa phương nhận diện theo ID/tên đài hoặc tỉnh/thành.
    if any(marker in combined for marker in LOCAL_MARKERS):
        return "Địa phương"
    if supplied_key in {"dialuong", "local", "localtv", "dia phuong"}:
        return "Địa phương"

    if any(marker in combined for marker in SPECIAL_MARKERS):
        return "Đặc biệt"
    # Những nhóm chung chung như "Truyền Hình" không được phép chen lên đầu.
    if supplied_key in GENERIC_GROUPS:
        return "Đặc biệt"
    # Các tên nhóm OTT đã chuẩn hóa được giữ lại.
    canonical = {strip_accents_key(g): g for g in GROUP_ORDER}
    if supplied_key in canonical:
        return canonical[supplied_key]
    return "Đặc biệt"


# ---------------------------------------------------------------------------
# Network helpers
# ---------------------------------------------------------------------------

def request_headers() -> dict[str, str]:
    return {
        "User-Agent": USER_AGENT,
        "Accept": "*/*",
        "Accept-Language": "vi-VN,vi;q=0.9,en;q=0.8",
    }


async def fetch_bytes(
    session: aiohttp.ClientSession,
    url: str,
    *,
    timeout: float = SOURCE_TIMEOUT,
    retries: int = MAX_RETRIES,
) -> bytes:
    last_error: Exception | None = None
    for attempt in range(retries + 1):
        try:
            request_timeout = aiohttp.ClientTimeout(total=timeout)
            async with session.get(
                url, headers=request_headers(), proxy=VN_PROXY,
                timeout=request_timeout, allow_redirects=True
            ) as response:
                response.raise_for_status()
                return await response.read()
        except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
            last_error = exc
            if attempt < retries:
                await asyncio.sleep(0.5 * (attempt + 1))
    raise RuntimeError(f"Không tải được {url}: {last_error}")


async def fetch_text(session: aiohttp.ClientSession, url: str) -> str:
    raw = await fetch_bytes(session, url)
    return raw.decode("utf-8-sig", errors="replace")


async def fetch_json(session: aiohttp.ClientSession, url: str) -> Any:
    raw = await fetch_bytes(session, url)
    return json.loads(raw.decode("utf-8-sig", errors="replace"))


# ---------------------------------------------------------------------------
# Playlist parsers
# ---------------------------------------------------------------------------

ATTR_RE = re.compile(r'([\w-]+)="([^"]*)"')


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
            attrs = dict(ATTR_RE.findall(line))
            display = line.split(",", 1)[1].strip() if "," in line else ""
            pending = {
                "name": display or attrs.get("tvg-name", ""),
                "tvg_id": attrs.get("tvg-id", ""),
                "logo": attrs.get("tvg-logo", ""),
                "group": attrs.get("group-title", ""),
            }
            pending_options = []
        elif pending is not None and line.startswith(("#EXTVLCOPT:", "#KODIPROP:")):
            # Keep player-specific directives verbatim and in original order.
            if line not in pending_options:
                pending_options.append(line)
        elif not line.startswith("#") and pending is not None:
            name = clean_text(pending.get("name"))
            url = line.strip()
            raw_group = clean_text(pending.get("group", ""))
            raw_group_key = strip_accents_key(raw_group)
            if allowed_group_keys is not None and raw_group_key not in allowed_group_keys:
                pending = None
                pending_options = []
                continue
            if not is_junk_channel(name, url) and not is_radio_channel(name, raw_group):
                channels.append(Channel(
                    name=name, url=url, source=source,
                    tvg_id=clean_text(pending.get("tvg_id")),
                    logo=clean_text(pending.get("logo")),
                    group=infer_group(name, pending.get("tvg_id", ""),
                                      pending.get("group", "")),
                    stream_options=list(pending_options),
                ))
            pending = None
            pending_options = []
    return channels


def parse_ndl(text: str, source: str) -> list[Channel]:
    """Parse common NDL formats: EXTINF M3U, JSON lines, or name|url rows."""
    stripped = text.lstrip("\ufeff \r\n")
    if stripped.startswith("#EXTM3U") or "#EXTINF" in stripped[:500]:
        return parse_m3u(text, source)

    channels: list[Channel] = []
    # First try a complete JSON document.
    try:
        obj = json.loads(text)
        rows = obj if isinstance(obj, list) else (
            obj.get("channels", obj.get("data", [])) if isinstance(obj, dict) else []
        )
        if isinstance(rows, list):
            for row in rows:
                if not isinstance(row, dict):
                    continue
                name = clean_text(row.get("name") or row.get("title"))
                url = clean_text(row.get("url") or row.get("link") or row.get("stream"))
                raw_group = clean_text(row.get("group", ""))
                if not is_junk_channel(name, url) and not is_radio_channel(name, raw_group):
                    tvg_id = clean_text(row.get("tvg_id") or row.get("tvg-id") or row.get("id"))
                    channels.append(Channel(
                        name, url, source, tvg_id,
                        clean_text(row.get("logo") or row.get("tvg-logo")),
                        infer_group(name, tvg_id, row.get("group", "")),
                    ))
            return channels
    except (json.JSONDecodeError, AttributeError):
        pass

    # Fallback line formats: name|url, name,url, or url|name.
    for raw in text.splitlines():
        line = raw.strip()
        if not line or line.startswith(("#", "//")):
            continue
        parts = [p.strip() for p in re.split(r"\s*\|\s*", line, maxsplit=1)]
        if len(parts) != 2:
            parts = [p.strip() for p in line.split(",", 1)]
        if len(parts) != 2:
            continue
        if valid_http_url(parts[0]) and not valid_http_url(parts[1]):
            url, name = parts
        else:
            name, url = parts
        if not is_junk_channel(name, url) and not is_radio_channel(name):
            channels.append(Channel(
                name=clean_text(name), url=url, source=source,
                group=infer_group(name),
            ))
    return channels


# ---------------------------------------------------------------------------
# EPG and logo catalogs
# ---------------------------------------------------------------------------

def _rows_from_json(obj: Any) -> list[dict[str, Any]]:
    """epgiovn API schema: {"data": [{id,name,group,logo,metadata_sources,...}]}"""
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
    """Normalize EPG IDs, display names and provider channel IDs to lookup keys."""
    text = clean_text(value).casefold()
    text = re.sub(r"\.vn@(?:hd|sd|fhd|uhd)$", "", text, flags=re.I)
    text = re.sub(r"(?:[-_](?:hd|sd|fhd|uhd|720p|1080p))$", "", text, flags=re.I)
    return strip_accents_key(_strip_quality_suffix(text))


def epg_alias_keys(value: Any) -> set[str]:
    """Sinh alias an toàn cho tên EPG, gồm biến thể tên tỉnh có/không hậu tố TV."""
    key = epg_alias_key(value)
    if not key:
        return set()
    keys = {key}
    # ANTV thường được ghi thành ANTV, An Ninh TV hoặc ANTV (An Ninh TV).
    # Dùng ranh giới từ để không nhận nhầm NgheAnTV/NinhThuanTV thành ANTV.
    raw = clean_text(value).casefold()
    if (
        key in {"antv", "anninhtv", "anninhtruyenhinh", "antvaninhtv", "antvanninhtv"}
        or re.search(r"(?<![a-z0-9])antv(?![a-z0-9])", raw)
        or re.search(r"an\s+ninh\s+tv", raw)
    ):
        keys.add("antv")
    # Các playlist hay dùng Dak Lak TV trong khi JSON chuẩn chỉ ghi Đắk Lắk.
    # Chỉ bỏ hậu tố TV với tỉnh/thành đã biết, tránh làm mất tên kênh khác.
    for marker in LOCAL_MARKERS:
        if key in {marker + "tv", marker + "tv1", marker + "1tv"}:
            keys.add(marker)
        if key == marker + "1":
            keys.add(marker)
    return keys


def index_epg(obj: Any) -> dict[str, dict[str, str]]:
    """Index every EPG record by id, name and metadata_sources channel aliases."""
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
                    # Provider channel numbers such as TV360 "2" are not globally
                    # unique; do not let them become ambiguous cross-provider aliases.
                    if provider_channel and not provider_channel.isdigit():
                        aliases.add(provider_channel)
        for candidate in aliases:
            keys = epg_alias_keys(candidate)
            # Also index semantic name keys; exact aliases remain higher priority.
            semantic_key = normalize_channel_key(candidate, "")
            if semantic_key:
                keys.add(semantic_key)
            for key in keys:
                if key:
                    previous = index.get(key)
                    if previous is None or (not previous.get("logo") and logo):
                        index[key] = record
    return index


def atomic_write_json(path: Path, obj: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text(
        json.dumps(obj, ensure_ascii=False, indent=2),
        encoding="utf-8",
    )
    temp.replace(path)


async def load_epg(session: aiohttp.ClientSession) -> tuple[dict[str, dict[str, str]], str]:
    """Chỉ đọc JSON EPG đã lưu trên đĩa; tuyệt đối không gọi API mạng."""
    del session  # Giữ chữ ký hàm để không phải thay đổi luồng khởi tạo session.
    if not EPG_CACHE_PATH.exists():
        logging.warning("Không tìm thấy EPG JSON đã lưu: %s; bỏ qua bổ sung metadata", EPG_CACHE_PATH)
        return {}, ""
    try:
        obj = json.loads(EPG_CACHE_PATH.read_text(encoding="utf-8-sig"))
        idx = index_epg(obj)
        if not idx:
            raise ValueError("JSON không có dữ liệu kênh hợp lệ")
        logging.info("Đọc EPG JSON cục bộ: %s (%d alias)", EPG_CACHE_PATH, len(idx))
        return idx, ""
    except Exception as exc:
        logging.warning("Không đọc được EPG JSON cục bộ %s: %s", EPG_CACHE_PATH, exc)
        return {}, ""


def normalize_channel(
    channel: Channel,
    epg_index: dict[str, dict[str, str]],
    dltivi_logo_index: dict[str, str] | None = None,
) -> Channel:
    """Enrich playlist channel from EPG; DLTivi logo has priority, EPG is fallback."""
    raw_id = clean_text(channel.tvg_id)
    # Tra cứu theo ID trước, sau đó tên gốc và các alias có kiểm soát.
    lookup_keys: list[str] = []
    for candidate in (raw_id, channel.name):
        for key in epg_alias_keys(candidate):
            if key not in lookup_keys:
                lookup_keys.append(key)
    semantic_name_key = normalize_channel_key(channel.name, "")
    if semantic_name_key and semantic_name_key not in lookup_keys:
        lookup_keys.append(semantic_name_key)
    epg = next((epg_index[key] for key in lookup_keys if key in epg_index), None)

    if epg:
        channel.epg_key = epg_alias_key(epg.get("id", ""))
        channel.epg_name = epg.get("name", "")
        # Tên hiển thị xuất ra luôn theo tên chuẩn trong JSON EPG.
        if channel.epg_name:
            channel.name = channel.epg_name
        # EPG id/name provide a stable identity shared by source-specific tvg-id values.
        if not raw_id and epg.get("id"):
            channel.tvg_id = epg["id"]
        epg_group = epg.get("group", "")
        if epg_group:
            channel.group = infer_group(epg.get("name") or channel.name,
                                        epg.get("id") or channel.tvg_id,
                                        epg_group)
        epg_logo = epg.get("logo", "")
    else:
        epg_logo = ""

    # Logo policy: logo catalogued by DLTivi is always highest priority,
    # regardless of which source supplied the stream URL.
    dltivi_logo = ""
    if dltivi_logo_index:
        for candidate in (raw_id, channel.name, channel.epg_key, channel.epg_name):
            key = epg_alias_key(candidate)
            if key and valid_http_url(dltivi_logo_index.get(key, "")):
                dltivi_logo = dltivi_logo_index[key]
                break
    # If this record itself came from DLTivi, its own logo is authoritative.
    if channel.source == "dltivi" and valid_http_url(channel.logo):
        dltivi_logo = channel.logo
    channel.logo = dltivi_logo or (epg_logo if valid_http_url(epg_logo) else "")

    # Group inference still corrects bad source group-title values.
    channel.group = infer_group(channel.name, channel.tvg_id, channel.group)
    channel.canon_key = normalize_channel_key(channel.epg_name or channel.name,
                                               channel.epg_key or channel.tvg_id)
    return channel


# ---------------------------------------------------------------------------
# Stream health checks and deduplication
# ---------------------------------------------------------------------------

def stream_check_headers(channel: Channel, default_user_agent: str | None = None) -> dict[str, str]:
    """Build probe headers from VLC/Kodi directives and an Android player UA profile."""
    headers = request_headers()
    if default_user_agent:
        headers["User-Agent"] = default_user_agent
    for option in channel.stream_options or []:
        if option.startswith("#EXTVLCOPT:"):
            setting = option[len("#EXTVLCOPT:"):].strip()
            key, sep, value = setting.partition("=")
            if not sep:
                continue
            key = key.strip().casefold().replace("_", "-")
            value = value.strip().strip('"')
            if key in {"http-user-agent", "http-referrer", "http-referer", "http-origin"} and value:
                header_name = {
                    "http-user-agent": "User-Agent",
                    "http-referrer": "Referer",
                    "http-referer": "Referer",
                    "http-origin": "Origin",
                }[key]
                headers[header_name] = value
        elif option.startswith("#KODIPROP:"):
            # Kodi manifest_headers/stream_headers commonly use HTTP header pairs.
            setting = option[len("#KODIPROP:"):].strip()
            key, sep, value = setting.partition("=")
            if not sep or not key.strip().casefold().endswith(("manifest_headers", "stream_headers")):
                continue
            for pair in re.split(r"[&|]", value):
                hname, hsep, hvalue = pair.partition("=")
                if hsep and hname.strip().casefold() in {"user-agent", "referer", "origin", "cookie"}:
                    headers[{"user-agent": "User-Agent", "referer": "Referer",
                             "origin": "Origin", "cookie": "Cookie"}[hname.strip().casefold()]] = hvalue.strip()
    return headers


def is_probable_mpd(url: str, content_type: str, chunk: bytes) -> bool:
    """Recognize MPEG-DASH manifests, including encrypted/DRM-protected MPDs."""
    path = urlparse(url).path.casefold()
    sample = chunk[:8192].lstrip(b"\xef\xbb\xbf\x00\t\r\n ").lower()
    mpd_type = "dash+xml" in content_type.casefold()
    mpd_url = path.endswith(".mpd")
    mpd_xml = b"<mpd" in sample or b":mpd" in sample
    drm_markers = (b"contentprotection", b"widevine", b"playready", b"urn:uuid:", b"pssh")
    # DRM metadata confirms a protected manifest; keys/license are intentionally not
    # fetched or validated because that requires app-specific authorization.
    drm_manifest = mpd_xml and any(marker in sample for marker in drm_markers)
    return mpd_type or (mpd_url and (mpd_xml or bool(chunk))) or mpd_xml or drm_manifest


async def check_stream(
    session: aiohttp.ClientSession,
    channel: Channel,
    semaphore: asyncio.Semaphore,
) -> bool:
    """Healthcheck nhiều UA player, theo nguyên tắc không loại nhầm luồng hợp lệ.

    Trả True nếu xác nhận được stream hoặc kết quả không đủ chắc chắn để kết luận.
    Chỉ trả False khi có bằng chứng mạnh URL đã chết (404/410 hoặc payload lỗi rõ ràng).
    """
    timeout = aiohttp.ClientTimeout(total=CHECK_TIMEOUT, connect=min(5, CHECK_TIMEOUT))
    async with semaphore:
        # Nếu nguồn khai báo UA riêng, dùng đúng UA đó. Nếu không, thử các player UA.
        declared_headers = stream_check_headers(channel)
        declared_ua = declared_headers.get("User-Agent", "")
        user_agents = [declared_ua] if declared_ua and declared_ua != USER_AGENT else CHECK_USER_AGENTS
        saw_uncertain = False
        saw_definitive_dead = False

        for user_agent in user_agents:
            headers = stream_check_headers(channel, user_agent)
            headers["Range"] = "bytes=0-8191"
            try:
                async with session.get(
                    channel.url,
                    headers=headers,
                    proxy=VN_PROXY,
                    timeout=timeout,
                    allow_redirects=True,
                ) as response:
                    status = response.status
                    if status in (404, 410):
                        saw_definitive_dead = True
                        continue
                    if status in (401, 403, 407, 429) or status >= 500:
                        # CDN có thể yêu cầu app token, cookie, IP hoặc UA cụ thể.
                        # Không coi các status này là bằng chứng stream chết.
                        saw_uncertain = True
                        continue
                    if status not in (200, 206):
                        saw_uncertain = True
                        continue

                    content_type = response.headers.get("Content-Type", "").lower().split(";", 1)[0].strip()
                    chunk = await response.content.read(8192)
                    if not chunk:
                        saw_uncertain = True
                        continue

                    if is_probable_mpd(str(response.url), content_type, chunk):
                        channel.health_status = 0
                        return True

                    prefix = chunk.lstrip(b"\xef\xbb\xbf\x00\t\r\n ").lower()
                    if content_type in {"text/html", "application/xhtml+xml"} or prefix.startswith(
                        (b"<!doctype html", b"<html", b"<head", b"<body")
                    ):
                        # Có thể là trang chống bot/login do probe UA không trùng app.
                        saw_uncertain = True
                        continue

                    sample = prefix[:2048]
                    if sample.startswith((b"{", b"[")):
                        try:
                            payload = json.loads(chunk.decode("utf-8-sig", errors="strict"))
                            if isinstance(payload, dict):
                                status_text = str(payload.get("status", "")).casefold()
                                message = str(payload.get("message", payload.get("error", ""))).casefold()
                                if status_text in {"error", "failed", "fail"} or any(
                                    token in message for token in (
                                        "not found", "unauthorized", "forbidden", "expired", "invalid token",
                                        "channel unavailable", "stream offline",
                                    )
                                ):
                                    saw_definitive_dead = True
                                    continue
                        except (UnicodeDecodeError, json.JSONDecodeError):
                            pass

                    # 200/206 với body không rỗng, không phải HTML/error: chấp nhận
                    # cả MIME không chuẩn và endpoint không có phần mở rộng .m3u8/.mpd.
                    channel.health_status = 0
                    return True
            except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
                # Timeout/DNS/reset có thể do CDN giới hạn probe; thử UA tiếp theo.
                saw_uncertain = True
                continue

        if saw_uncertain:
            channel.health_status = 1
            return True  # Giữ làm ứng viên dự phòng, nhưng xếp sau stream xác nhận được.
        if saw_definitive_dead:
            return False
        channel.health_status = 1
        return True


async def validate_streams(
    session: aiohttp.ClientSession,
    channels: list[Channel],
) -> list[Channel]:
    semaphore = asyncio.Semaphore(CHECK_CONCURRENCY)

    async def run_one(ch: Channel) -> tuple[Channel, bool]:
        import time
        start = time.perf_counter()
        ok = await check_stream(session, ch, semaphore)
        if ok and ch.health_status == 0:
            ch.latency_ms = (time.perf_counter() - start) * 1000
        return ch, ok

    results = await asyncio.gather(*(run_one(ch) for ch in channels))
    kept = [ch for ch, ok in results if ok]
    confirmed = sum(ch.health_status == 0 for ch in kept)
    uncertain = len(kept) - confirmed
    logging.info(
        "Stream: giữ %d/%d (xác nhận %d, chưa kết luận %d; chỉ loại URL lỗi rõ ràng)",
        len(kept), len(channels), confirmed, uncertain,
    )
    return kept


def canonical_stream_url(value: str) -> str:
    """Canonicalize URL identity without changing the URL emitted to the playlist."""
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
    # Fragments are client-side only and do not identify a different stream.
    return f"{scheme}://{host}{path}?{parsed.query}" if parsed.query else f"{scheme}://{host}{path}"


def _prefer_channel_record(old: Channel, new: Channel) -> Channel:
    """Merge metadata while retaining the best source record and DLTivi logo."""
    old_logo = old.logo if old.source == "dltivi" and valid_http_url(old.logo) else ""
    new_logo = new.logo if new.source == "dltivi" and valid_http_url(new.logo) else ""
    old_rank = stream_priority(old)
    new_rank = stream_priority(new)
    winner, other = (new, old) if new_rank < old_rank else (old, new)
    winner.tvg_id = winner.tvg_id or other.tvg_id
    winner.epg_key = winner.epg_key or other.epg_key
    winner.epg_name = winner.epg_name or other.epg_name
    winner.canon_key = winner.canon_key or other.canon_key
    winner.group = winner.group if winner.group != "Khác" else other.group
    winner.logo = old_logo or new_logo or winner.logo or other.logo
    # Player directives are properties of the selected URL/record, not channel-wide
    # metadata. Never copy options from an unselected fallback stream.
    winner.stream_options = list(winner.stream_options or [])
    return winner


def deduplicate_urls(channels: list[Channel]) -> list[Channel]:
    """Gộp stream trùng URL chuẩn hóa, đồng thời hợp nhất metadata/logo."""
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
    """Aliases join source IDs, EPG IDs, canonical names and URL identity."""
    aliases: set[str] = {"url:" + canonical_stream_url(ch.url)}
    name_key = normalize_channel_key(ch.epg_name or ch.name, "")
    if name_key:
        aliases.add("name:" + name_key)
    if ch.epg_key:
        aliases.add("epg:" + ch.epg_key)
    for raw in (ch.tvg_id,):
        if raw:
            id_key = epg_alias_key(raw)
            if id_key:
                aliases.add("id:" + id_key)
    return aliases


def deduplicate_channels(channels: list[Channel]) -> list[Channel]:
    """Gộp các bản ghi cùng kênh theo connected components của toàn bộ aliases.

    Cách cũ chỉ gộp vào một alias-owner đầu tiên; khi một bản ghi nối hai nhóm alias,
    có thể còn sót bản ghi khác và URL OTT tốt không thắng được URL fallback.
    Ở đây gom đủ component trước, sau đó mới chọn URL theo stream_priority.
    """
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
            previous = alias_owner.get(alias)
            if previous is None:
                alias_owner[alias] = i
            else:
                union(i, previous)

    components: dict[int, list[Channel]] = {}
    for i, ch in enumerate(channels):
        components.setdefault(find(i), []).append(ch)

    selected: list[Channel] = []
    for records in components.values():
        # Chọn URL OTT hoạt động tốt nhất; nếu không có OTT thì chọn fallback tốt nhất.
        ranked = sorted(records, key=stream_priority)
        winner = ranked[0]
        for other in ranked[1:]:
            winner = _prefer_channel_record(winner, other)
        selected.append(winner)
    return selected


def natural_channel_sort_key(value: str) -> tuple[Any, ...]:
    """Sort VTV1, VTV2 ... VTV10 numerically, not lexicographically."""
    text = strip_accents_key(_strip_quality_suffix(value))
    parts = re.split(r"(\d+)", text)
    return tuple(int(part) if part.isdigit() else part for part in parts)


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


# ---------------------------------------------------------------------------
# M3U writer and main workflow
# ---------------------------------------------------------------------------

def m3u_quote(value: str) -> str:
    return clean_text(value).replace('"', "'")


def write_m3u(channels: list[Channel], path: Path, epg_urls: list[str] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    # M3U apps commonly accept multiple EPG XML sources as a comma-separated
    # url-tvg value. Keep all configured defaults in the exported header.
    epg_value = ",".join(url for url in (epg_urls or EPG_XML_URLS) if valid_http_url(url))
    header = "#EXTM3U"
    if epg_value:
        header += f' url-tvg="{m3u_quote(epg_value)}"'
    # A comment is standards-compatible and ignored by ordinary M3U parsers.
    updated_at = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh")).strftime("%Y-%m-%d %H:%M:%S")
    lines = [header, f"# Vietnam IPTV Playlist by @vhd0. Update at {updated_at} (Asia/Ho_Chi_Minh)"]
    for ch in sort_channels(channels):
        attrs = [f'tvg-id="{m3u_quote(ch.tvg_id)}"']
        if ch.logo:
            attrs.append(f'tvg-logo="{m3u_quote(ch.logo)}"')
        group_name = ch.group or "Khác"
        group_title = GROUP_TITLE_PREFIX.get(group_name, f"📂 | {group_name}")
        attrs.append(f'group-title="{m3u_quote(group_title)}"')
        display_name = _strip_quality_suffix(ch.name)
        lines.append(f'#EXTINF:-1 {" ".join(attrs)},{m3u_quote(display_name)}')
        for option in (ch.stream_options or []):
            if option.startswith(("#EXTVLCOPT:", "#KODIPROP:")):
                lines.append(option)
        lines.append(ch.url)
    temp = path.with_suffix(path.suffix + ".tmp")
    temp.write_text("\n".join(lines) + "\n", encoding="utf-8")
    temp.replace(path)


async def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%H:%M:%S",
    )
    connector = aiohttp.TCPConnector(limit=100, ttl_dns_cache=300)
    timeout = aiohttp.ClientTimeout(total=SOURCE_TIMEOUT)
    async with aiohttp.ClientSession(
        connector=connector, timeout=timeout, trust_env=True
    ) as session:
        epg_index, _loaded_epg_url = await load_epg(session)
        # Các XML EPG mặc định được ghi vào header; API JSON riêng dùng enrich metadata.
        epg_urls = EPG_XML_URLS
        # Logo fallback is sourced only from epgiovn.json (DLTivi remains primary).

        async def load_source(name: str, url: str) -> list[Channel]:
            try:
                text = await fetch_text(session, url)
                if name == "dltivi":
                    parsed = parse_ndl(text, name)
                elif name == "vmttv":
                    # Chỉ nhận đúng 4 nhóm yêu cầu từ vmttv; các nhóm phim/sự kiện khác bỏ qua.
                    parsed = parse_m3u(
                        text,
                        name,
                        allowed_group_keys={"vtvcab", "sctv", "diaphuong", "quocte"},
                    )
                else:
                    parsed = parse_m3u(text, name)
                logging.info("%s: nhận %d kênh", name, len(parsed))
                return parsed
            except Exception as exc:
                logging.error("%s: lỗi tải nguồn: %s", name, exc)
                return []

        source_results = await asyncio.gather(
            *(load_source(name, url) for name, url in SOURCES.items())
        )
        channels = [ch for group in source_results for ch in group]
        logging.info("Tổng kênh thô: %d", len(channels))

        # Lập catalog logo DLTivi độc lập với nguồn stream; các playlist khác
        # có thể mượn logo DLTivi khi cùng tvg-id/tên kênh.
        dltivi_logo_index: dict[str, str] = {}
        for dltivi_channel in (ch for ch in channels if ch.source == "dltivi"):
            if not valid_http_url(dltivi_channel.logo):
                continue
            for alias in (dltivi_channel.tvg_id, dltivi_channel.name):
                key = epg_alias_key(alias)
                if key:
                    dltivi_logo_index.setdefault(key, dltivi_channel.logo)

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

        channels = deduplicate_channels(channels)
        channels = sort_channels(channels)
        write_m3u(channels, OUTPUT_PATH, epg_urls)

        logging.info("Hoàn tất: %d kênh -> %s", len(channels), OUTPUT_PATH)
        logging.info("EPG cache: %s", EPG_CACHE_PATH)
        if not channels:
            logging.error("Playlist rỗng. Kiểm tra kết nối hoặc định dạng nguồn.")
            return 2
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(asyncio.run(main()))
    except KeyboardInterrupt:
        print("Đã dừng theo yêu cầu.", file=sys.stderr)
        raise SystemExit(130)
