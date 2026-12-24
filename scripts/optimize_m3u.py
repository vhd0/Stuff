
#!/usr/bin/env python3
# -*- coding: utf-8 -*-
from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import time
import unicodedata
import xml.etree.ElementTree as ET

from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse

import aiohttp


# ============================================================
# CONFIG
# ============================================================

SOURCES = {
    "dltivi": {
        "url": "https://raw.githubusercontent.com/DinhLap96/ListTivi/refs/heads/main/ListTiVi/dltivi_v2.ndl",
        "priority": 1,
    },
    "vietng": {
        "url": "https://raw.githubusercontent.com/vietng228/m3u/refs/heads/main/test.m3u",
        "priority": 2,
    },
    "vmttv": {
        "url": "https://raw.githubusercontent.com/vuminhthanh12/vuminhthanh12/refs/heads/main/vmttv",
        "priority": 3,
    },
    "iptv_org": {
        "url": "https://raw.githubusercontent.com/iptv-org/iptv/refs/heads/master/streams/vn.m3u",
        "priority": 4,
    },
}

EPG_JSON = Path(os.getenv("EPG_JSON", "m3u/epgiovn.json"))
OUTPUT = Path(os.getenv("OUTPUT_PATH", "m3u/listtivi.m3u"))
STREAM_CACHE = Path(os.getenv("STREAM_CACHE", "m3u/stream_cache.json"))

EPG_XML_URLS = [
    x.strip()
    for x in os.getenv(
        "EPG_XML_URLS",
        "https://epg.io.vn/epg.xml,"
        "http://lichphatsong.xyz/schedule/epg.xml,"
        "https://lichphatsong.io.vn/epg.xml",
    ).split(",")
    if x.strip()
]

SOURCE_TIMEOUT = float(os.getenv("SOURCE_TIMEOUT", "25"))
CHECK_TIMEOUT = float(os.getenv("CHECK_TIMEOUT", "12"))
CONCURRENCY = int(os.getenv("CHECK_CONCURRENCY", "35"))
STREAM_CHECK = os.getenv("STREAM_CHECK", "true").lower() not in {
    "0", "false", "no", "off"
}

SUCCESS_TTL = 12 * 60 * 60
FAILURE_TTL = 3 * 60

USER_AGENT = "Mozilla/5.0 (compatible; VietnamIPTVUpdater/3.0)"

GROUP_ORDER = [
    "VTV",
    "HTV",
    "HTVC",
    "SCTV",
    "VTVCab ON",
    "Quốc Tế",
    "Đặc biệt",
    "Địa phương",
    "Khác",
]

GROUP_LABELS = {
    "VTV": "📺 | VTV",
    "HTV": "📡 | HTV",
    "HTVC": "🎬 | HTVC",
    "SCTV": "🎞️ | SCTV",
    "VTVCab ON": "🎞️ | VTVcab ON",
    "Quốc Tế": "🌍 | Quốc Tế",
    "Đặc biệt": "⭐ | Đặc biệt",
    "Địa phương": "🏙️ | Địa phương",
    "Khác": "📂 | Khác",
}

# Chỉ áp dụng cho nguồn vmttv.
VMTTV_ALLOWED_GROUPS = {
    "vtv",
    "vtvcab",
    "vtvcabon",
    "vtvcabon",
    "sctv",
    "quocte",
    "international",
}

OTT_MARKERS = (
    "fptplay", "vtvgo", "vtvprime", "tv360", "viettel",
    "vieon", "mytv", "vtvcab", "sctv", "cliptv",
    "kplus", "onplus", "fptplay.net",
)


# ============================================================
# DATA
# ============================================================

@dataclass
class Stream:
    name: str
    url: str
    source: str
    tvg_id: str = ""
    logo: str = ""
    source_group: str = ""
    group: str = "Khác"
    options: list[str] = field(default_factory=list)
    quality: int = 0
    latency: float = 999999.0
    healthy: bool = False
    drm: bool = False


# ============================================================
# TEXT / URL HELPERS
# ============================================================

def clean(value: Any) -> str:
    return re.sub(r"\s+", " ", str(value or "")).strip()


def key(value: Any) -> str:
    value = unicodedata.normalize("NFKD", clean(value).casefold())
    value = value.replace("đ", "d")
    value = "".join(c for c in value if not unicodedata.combining(c))
    return re.sub(r"[^a-z0-9]+", "", value)


def valid_url(url: str) -> bool:
    try:
        p = urlparse(url.strip())
        return p.scheme in {"http", "https"} and bool(p.netloc)
    except ValueError:
        return False


def url_identity(url: str) -> str:
    """Không bỏ query string vì query có thể chứa ID hoặc token stream."""
    p = urlparse(url.strip())
    host = (p.hostname or "").lower()
    port = p.port

    if port and not (
        (p.scheme.lower() == "http" and port == 80)
        or (p.scheme.lower() == "https" and port == 443)
    ):
        host = f"{host}:{port}"

    return f"{p.scheme.lower()}://{host}{p.path}?{p.query}"


def natural_key(value: str) -> tuple:
    parts = re.split(r"(\d+)", key(value))
    return tuple(int(x) if x.isdigit() else x for x in parts)


def is_ott(url: str) -> bool:
    host = (urlparse(url).hostname or "").lower()
    return any(x in host for x in OTT_MARKERS)


def is_radio(name: str, group: str = "") -> bool:
    n = key(name)
    g = key(group)

    if g in {"radio", "radiofm", "fm"}:
        return True

    if "radio" in n:
        return True

    return bool(re.fullmatch(
        r"vov[1-5]|vovgiaothong|vovgt|voh|vohfm|xonefm",
        n,
    ))


def clean_channel_name(name: str) -> str:
    name = clean(name)

    name = re.sub(
        r"\s*[\[(](?:geo.?blocked|not 24/7|backup|"
        r"\d{3,4}p)[^\])]*[\])]",
        "",
        name,
        flags=re.I,
    )

    name = re.sub(
        r"\s+(?:HD|SD|FHD|UHD|4K|2K)$",
        "",
        name,
        flags=re.I,
    )

    return clean(name)


# ============================================================
# CANONICAL NAME / GROUP
# ============================================================

ALIASES = {
    "htvsports": "HTV Thể Thao",
    "htvthethao": "HTV Thể Thao",
    "htvcthethao": "HTV Thể Thao",

    "htvcfamily": "HTVC Gia Đình",
    "htvcgiadinh": "HTVC Gia Đình",

    "htvcmovies": "HTVC Phim",
    "htvcphim": "HTVC Phim",

    "htvcwomen": "HTVC Phụ Nữ",
    "htvcpn": "HTVC Phụ Nữ",
    "htvcpunu": "HTVC Phụ Nữ",
}


def canonical_name(name: str) -> str:
    cleaned = clean_channel_name(name)
    return ALIASES.get(key(cleaned), cleaned)


def canonical_group(name: str, tvg_id: str = "", source_group: str = "") -> str:
    n = key(canonical_name(name))
    ident = key(tvg_id.split(".", 1)[0])
    supplied = key(source_group)

    # Các kênh đặc biệt phải được xét trước VTV.
    if (
        n in {"antv", "anninhtv", "qpvn", "quocphongvietnam", "vietnamtoday"}
        or ident in {"antv", "antvhd", "qpvn", "qpvnhd", "vietnamtoday"}
    ):
        return "Đặc biệt"

    if n.startswith("vtv") and re.match(r"vtv\d", n):
        return "VTV"

    if n.startswith("htvc") or ident.startswith("htvc"):
        return "HTVC"

    if n.startswith("htv") or ident.startswith("htv"):
        return "HTV"

    if n.startswith("sctv") or ident.startswith("sctv"):
        return "SCTV"

    if (
        n.startswith("on")
        or "vtvcab" in n
        or supplied in {"vtvcab", "vtvcabon"}
    ):
        return "VTVCab ON"

    if supplied in {"quocte", "international"}:
        return "Quốc Tế"

    if supplied in {"vtv", "truyenhinhvtv"}:
        return "VTV"

    if supplied in {"sctv"}:
        return "SCTV"

    if supplied in {"diaphuong", "local", "localtv"}:
        return "Địa phương"

    if any(x in n for x in (
        "angiang", "bacninh", "camau", "cantho", "danang",
        "dongnai", "dongthap", "gialai", "hanoi", "haiphong",
        "hatinh", "khanhhoa", "lamdong", "laocai", "nghean",
        "ninhbinh", "phutho", "quangnam", "quangngai",
        "quangninh", "quangtri", "tayninh", "thanhhoa",
        "vinhlong", "thvl",
    )):
        return "Địa phương"

    return "Khác"


def vmttv_group_allowed(group: str) -> bool:
    return key(group) in VMTTV_ALLOWED_GROUPS


# ============================================================
# M3U PARSER
# ============================================================

ATTR_RE = re.compile(r'([\w-]+)="([^"]*)"')


def parse_m3u(text: str, source: str) -> list[Stream]:
    """
    Mỗi EXTINF có thể chứa nhiều URL liên tiếp.
    Tất cả URL được giữ thành candidate riêng cho đến EXTINF kế tiếp.
    """
    result: list[Stream] = []

    current: dict[str, str] | None = None
    current_options: list[str] = []
    current_urls: list[str] = []
    current_group = ""

    def flush() -> None:
        nonlocal current, current_options, current_urls

        if not current:
            return

        name = clean(current.get("name"))
        raw_group = clean(current.get("group") or current_group)

        if (
            not name
            or is_radio(name, raw_group)
            or (source == "vmttv" and not vmttv_group_allowed(raw_group))
        ):
            current = None
            current_options = []
            current_urls = []
            return

        for url in current_urls:
            url = url.strip()

            if not valid_url(url):
                continue

            if any(x in url.lower() for x in (
                ".mp3", ".aac", "zeno.fm", "zingmp3",
            )):
                continue

            result.append(Stream(
                name=canonical_name(name),
                url=url,
                source=source,
                tvg_id=clean(current.get("tvg_id")),
                logo=clean(current.get("logo")),
                source_group=raw_group,
                group=canonical_group(
                    name,
                    current.get("tvg_id", ""),
                    raw_group,
                ),
                options=list(current_options),
            ))

        current = None
        current_options = []
        current_urls = []

    for raw in text.splitlines():
        line = raw.strip().lstrip("\ufeff")

        if not line:
            continue

        upper = line.upper()

        if upper.startswith("#EXTINF"):
            flush()

            attrs = dict(ATTR_RE.findall(line))
            display = line.split(",", 1)[1].strip() if "," in line else ""

            current = {
                "name": display or attrs.get("tvg-name", ""),
                "tvg_id": attrs.get("tvg-id", ""),
                "logo": attrs.get("tvg-logo", ""),
                "group": attrs.get("group-title", "") or current_group,
            }

        elif upper.startswith("#EXTGRP:"):
            current_group = line.split(":", 1)[1].strip()

            if current is not None and not current.get("group"):
                current["group"] = current_group

        elif line.startswith("#EXTVLCOPT:") or line.startswith("#KODIPROP:"):
            if current is not None and line not in current_options:
                current_options.append(line)

        elif line.startswith("#EXTHTTP:") or line.startswith("#EXTVLCOPT"):
            if current is not None and line not in current_options:
                current_options.append(line)

        elif line.startswith("#"):
            # Bỏ qua URL bị comment, không biến thành candidate.
            continue

        elif current is not None:
            current_urls.append(line)

    flush()
    return result


# ============================================================
# NDL PARSER
# ============================================================

def parse_ndl(text: str, source: str) -> list[Stream]:
    stripped = text.lstrip("\ufeff \r\n")

    if "#EXTINF" in stripped[:2000] or stripped.startswith("#EXTM3U"):
        return parse_m3u(text, source)

    try:
        obj = json.loads(text)
    except json.JSONDecodeError:
        obj = None

    rows = []

    if isinstance(obj, list):
        rows = obj
    elif isinstance(obj, dict):
        rows = obj.get("channels") or obj.get("data") or []

    result: list[Stream] = []

    for row in rows:
        if not isinstance(row, dict):
            continue

        name = clean(row.get("name") or row.get("title"))
        url = clean(row.get("url") or row.get("link") or row.get("stream"))
        group = clean(row.get("group") or row.get("group-title"))

        if not name or not valid_url(url) or is_radio(name, group):
            continue

        result.append(Stream(
            name=canonical_name(name),
            url=url,
            source=source,
            tvg_id=clean(row.get("tvg_id") or row.get("tvg-id")),
            logo=clean(row.get("logo") or row.get("tvg-logo")),
            source_group=group,
            group=canonical_group(
                name,
                clean(row.get("tvg_id") or row.get("tvg-id")),
                group,
            ),
        ))

    if result:
        return result

    # Hỗ trợ định dạng văn bản đơn giản: tên|URL hoặc tên,URL.
    for line in text.splitlines():
        line = line.strip()

        if not line or line.startswith("#"):
            continue

        separator = "|" if "|" in line else ","
        parts = [x.strip() for x in line.split(separator, 1)]

        if len(parts) != 2:
            continue

        name, url = parts

        if not name or not valid_url(url) or is_radio(name):
            continue

        result.append(Stream(
            name=canonical_name(name),
            url=url,
            source=source,
            group=canonical_group(name),
        ))

    return result


# ============================================================
# EPG JSON - READ ONLY
# ============================================================

def epg_rows(obj: Any) -> list[dict]:
    if isinstance(obj, list):
        return [x for x in obj if isinstance(x, dict)]

    if isinstance(obj, dict):
        for field_name in ("channels", "data", "results"):
            value = obj.get(field_name)
            if isinstance(value, list):
                return [x for x in value if isinstance(x, dict)]

    return []


def epg_key(value: str) -> str:
    value = clean(value).split(".", 1)[0]
    value = re.sub(r"[-_](hd|sd|fhd|uhd)$", "", value, flags=re.I)
    return key(value)


def load_epg() -> dict[str, dict]:
    if not EPG_JSON.exists():
        logging.warning("Không tìm thấy EPG JSON: %s", EPG_JSON)
        return {}

    try:
        obj = json.loads(EPG_JSON.read_text(encoding="utf-8-sig"))
    except Exception as exc:
        logging.warning("Không đọc được EPG JSON: %s", exc)
        return {}

    index: dict[str, dict] = {}

    for row in epg_rows(obj):
        ident = clean(row.get("id"))
        name = clean(row.get("name"))
        logo = clean(row.get("logo"))

        record = {
            "id": ident,
            "name": name,
            "logo": logo,
            "group": clean(row.get("group")),
        }

        for alias in (ident, name):
            alias_key = epg_key(alias)

            if alias_key:
                index.setdefault(alias_key, record)

    logging.info("Đã đọc %d khóa EPG từ JSON cục bộ", len(index))
    return index


def enrich_from_epg(
    streams: list[Stream],
    epg_index: dict[str, dict],
) -> None:
    for stream in streams:
        record = (
            epg_index.get(epg_key(stream.tvg_id))
            or epg_index.get(epg_key(stream.name))
        )

        if not record:
            continue

        if not stream.tvg_id:
            stream.tvg_id = record.get("id", "")

        if not stream.logo:
            stream.logo = record.get("logo", "")

        if record.get("name"):
            # Chỉ lấy tên EPG khi khóa ID hoặc tên khớp chính xác.
            stream.name = canonical_name(record["name"])

        stream.group = canonical_group(
            stream.name,
            stream.tvg_id,
            stream.source_group,
        )


# ============================================================
# QUALITY
# ============================================================

def quality_rank(height: int) -> int:
    if height >= 2160:
        return 5
    if height >= 1440:
        return 4
    if height >= 1080:
        return 3
    if height >= 720:
        return 2
    if height > 0:
        return 1
    return 0


def quality_from_text(value: str) -> int:
    """
    Chỉ dùng làm thông tin phụ khi manifest không công bố resolution.
    Không dùng nhãn tên kênh để ghi đè chất lượng đo được.
    """
    text = value.lower()

    if re.search(r"\b(2160p|4k|uhd)\b", text):
        return 5
    if re.search(r"\b(1440p|2k)\b", text):
        return 4
    if re.search(r"\b(1080p|fhd)\b", text):
        return 3
    if re.search(r"\b(720p|hd)\b", text):
        return 2
    if re.search(r"\b(480p|576p|sd)\b", text):
        return 1

    return 0


# ============================================================
# HTTP / STREAM PROBE
# ============================================================

def headers_from_options(stream: Stream) -> dict[str, str]:
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "*/*",
    }

    for option in stream.options:
        match = re.match(
            r"#EXTVLCOPT:http-(user-agent|referrer|referer)=(.*)",
            option,
            flags=re.I,
        )

        if not match:
            continue

        name, value = match.groups()
        header_name = {
            "user-agent": "User-Agent",
            "referrer": "Referer",
            "referer": "Referer",
        }[name.lower()]

        headers[header_name] = value.strip()

    return headers


async def read_response(
    session: aiohttp.ClientSession,
    url: str,
    headers: dict[str, str],
    *,
    max_bytes: int = 65536,
) -> tuple[int, str, bytes, str]:
    timeout = aiohttp.ClientTimeout(
        total=CHECK_TIMEOUT,
        connect=min(5, CHECK_TIMEOUT),
    )

    async with session.get(
        url,
        headers={**headers, "Range": f"bytes=0-{max_bytes - 1}"},
        timeout=timeout,
        allow_redirects=True,
    ) as response:
        body = await response.content.read(max_bytes)

        return (
            response.status,
            response.headers.get("Content-Type", "").lower(),
            body,
            str(response.url),
        )


def is_html(content_type: str, body: bytes) -> bool:
    prefix = body[:1024].lstrip().lower()

    return (
        "text/html" in content_type
        or prefix.startswith(b"<!doctype html")
        or prefix.startswith(b"<html")
        or prefix.startswith(b"<head")
    )


async def probe_hls(
    session: aiohttp.ClientSession,
    url: str,
    headers: dict[str, str],
    depth: int = 0,
) -> tuple[bool, int]:
    if depth > 3:
        return False, 0

    status, content_type, body, final_url = await read_response(
        session, url, headers
    )

    if status not in (200, 206) or not body or is_html(content_type, body):
        return False, 0

    text = body.decode("utf-8", errors="ignore")

    if not text.lstrip().startswith("#EXTM3U"):
        return False, 0

    # Master playlist: chọn variant có độ phân giải cao nhất.
    variants = []

    lines = text.splitlines()

    for i, line in enumerate(lines):
        if not line.startswith("#EXT-X-STREAM-INF:"):
            continue

        resolution = re.search(r"RESOLUTION=\d+x(\d+)", line)
        height = int(resolution.group(1)) if resolution else 0

        for next_line in lines[i + 1:]:
            next_line = next_line.strip()

            if next_line and not next_line.startswith("#"):
                variants.append((height, urljoin(final_url, next_line)))
                break

    if variants:
        variants.sort(key=lambda x: x[0], reverse=True)
        height, variant_url = variants[0]

        ok, measured = await probe_hls(
            session, variant_url, headers, depth + 1
        )

        return ok, max(quality_rank(height), measured)

    # Media playlist: kiểm tra segment hoặc EXT-X-MAP.
    segment_url = None

    for line in lines:
        line = line.strip()

        if line.startswith("#EXT-X-MAP:"):
            match = re.search(r'URI="([^"]+)"', line)
            if match:
                segment_url = urljoin(final_url, match.group(1))
                break

        if line and not line.startswith("#"):
            segment_url = urljoin(final_url, line)
            break

    if not segment_url:
        return False, 0

    seg_status, seg_type, seg_body, _ = await read_response(
        session, segment_url, headers, max_bytes=4096
    )

    if seg_status not in (200, 206) or not seg_body:
        return False, 0

    if is_html(seg_type, seg_body):
        return False, 0

    height = quality_from_text(text)
    return True, height


async def probe_dash(
    session: aiohttp.ClientSession,
    url: str,
    headers: dict[str, str],
) -> tuple[bool, int, bool]:
    status, content_type, body, final_url = await read_response(
        session, url, headers
    )

    if status not in (200, 206) or not body or is_html(content_type, body):
        return False, 0, False

    try:
        root = ET.fromstring(body)
    except ET.ParseError:
        return False, 0, False

    # Không xác nhận stream DRM là phát được chỉ dựa trên HTTP 200.
    if any(
        tag.tag.split("}")[-1] == "ContentProtection"
        for tag in root.iter()
    ):
        return False, 0, True

    heights = []

    for element in root.iter():
        if element.tag.split("}")[-1] == "Representation":
            try:
                height = int(element.attrib.get("height", "0"))
                if height:
                    heights.append(height)
            except ValueError:
                pass

    if not heights:
        return False, 0, False

    # Tìm BaseURL trực tiếp để kiểm tra tài nguyên media.
    base_url = None

    for element in root.iter():
        if element.tag.split("}")[-1] == "BaseURL" and element.text:
            base_url = urljoin(final_url, element.text.strip())
            break

    if base_url:
        seg_status, seg_type, seg_body, _ = await read_response(
            session, base_url, headers, max_bytes=4096
        )

        if seg_status not in (200, 206) or not seg_body:
            return False, 0, False

        if is_html(seg_type, seg_body):
            return False, 0, False

    # Không có BaseURL trực tiếp: manifest có Representation nhưng chưa đủ
    # bằng chứng để khẳng định segment phát được.
    else:
        return False, 0, False

    return True, quality_rank(max(heights)), False


async def probe_stream(
    session: aiohttp.ClientSession,
    stream: Stream,
) -> tuple[bool, int, float, bool]:
    started = time.perf_counter()
    headers = headers_from_options(stream)

    try:
        path = urlparse(stream.url).path.lower()

        if path.endswith(".mpd"):
            ok, quality, drm = await probe_dash(
                session, stream.url, headers
            )
        else:
            status, content_type, body, final_url = await read_response(
                session, stream.url, headers
            )

            if status not in (200, 206) or not body:
                return False, 0, 0, False

            if is_html(content_type, body):
                return False, 0, 0, False

            prefix = body.lstrip().lower()

            if prefix.startswith(b"#extm3u"):
                ok, quality = await probe_hls(
                    session, final_url, headers
                )
                drm = False

            elif (
                body[4:8] == b"ftyp"
                or body[:1] == b"\x47"
                or content_type.startswith(("video/", "audio/"))
            ):
                ok, quality, drm = True, 0, False

            else:
                # Không coi mọi HTTP 200 là stream hợp lệ.
                return False, 0, 0, False

        latency = (time.perf_counter() - started) * 1000
        return ok, quality, latency, drm

    except (aiohttp.ClientError, asyncio.TimeoutError, ValueError):
        return False, 0, 0, False


# ============================================================
# STREAM CACHE
# ============================================================

def load_stream_cache() -> dict:
    try:
        return json.loads(STREAM_CACHE.read_text(encoding="utf-8"))
    except Exception:
        return {}


def save_stream_cache(cache: dict) -> None:
    STREAM_CACHE.parent.mkdir(parents=True, exist_ok=True)
    temp = STREAM_CACHE.with_suffix(".tmp")

    temp.write_text(
        json.dumps(cache, ensure_ascii=False),
        encoding="utf-8",
    )

    temp.replace(STREAM_CACHE)


async def validate_streams(
    session: aiohttp.ClientSession,
    streams: list[Stream],
) -> list[Stream]:
    cache = load_stream_cache()
    semaphore = asyncio.Semaphore(CONCURRENCY)
    now = time.time()

    async def check(stream: Stream) -> Stream | None:
        cache_key = url_identity(stream.url)
        cached = cache.get(cache_key)

        if isinstance(cached, dict):
            age = now - cached.get("time", 0)
            ttl = SUCCESS_TTL if cached.get("ok") else FAILURE_TTL

            if age < ttl:
                if not cached.get("ok"):
                    return None

                stream.healthy = True
                stream.quality = int(cached.get("quality", 0))
                stream.latency = float(cached.get("latency", 999999))
                stream.drm = bool(cached.get("drm", False))
                return stream

        async with semaphore:
            ok, quality, latency, drm = await probe_stream(session, stream)

        cache[cache_key] = {
            "time": now,
            "ok": ok,
            "quality": quality,
            "latency": latency,
            "drm": drm,
        }

        if not ok or drm:
            return None

        stream.healthy = True
        stream.quality = quality
        stream.latency = latency
        stream.drm = drm

        return stream

    checked = await asyncio.gather(*(check(x) for x in streams))
    save_stream_cache(cache)

    return [x for x in checked if x is not None]


# ============================================================
# IDENTITY / DEDUPLICATION / SELECTION
# ============================================================

def channel_identity(stream: Stream) -> str:
    """
    Ưu tiên ID EPG.
    Nếu không có ID, dùng tên đã chuẩn hóa.
    Không dùng URL để suy ra tên kênh.
    """
    if stream.tvg_id:
        return "id:" + epg_key(stream.tvg_id)

    return "name:" + key(stream.name)


def stream_rank(stream: Stream) -> tuple:
    """
    Chất lượng trước, OTT là tiêu chí phụ.
    Sau đó mới xét tình trạng, độ trễ và thứ tự nguồn.
    """
    source_priority = SOURCES.get(stream.source, {}).get("priority", 99)

    return (
        -stream.quality,
        0 if is_ott(stream.url) else 1,
        0 if stream.healthy else 1,
        stream.latency,
        source_priority,
    )


def merge_duplicate_urls(streams: list[Stream]) -> list[Stream]:
    by_url: dict[str, Stream] = {}

    for stream in streams:
        ident = url_identity(stream.url)

        if ident not in by_url:
            by_url[ident] = stream
            continue

        old = by_url[ident]

        # Giữ record có nguồn ưu tiên hơn; bổ sung metadata còn thiếu.
        if SOURCES.get(stream.source, {}).get("priority", 99) < \
           SOURCES.get(old.source, {}).get("priority", 99):
            winner, other = stream, old
        else:
            winner, other = old, stream

        winner.tvg_id = winner.tvg_id or other.tvg_id
        winner.logo = winner.logo or other.logo
        winner.name = winner.name or other.name

        for option in other.options:
            if option not in winner.options:
                winner.options.append(option)

        by_url[ident] = winner

    return list(by_url.values())


def select_best_streams(streams: list[Stream]) -> list[Stream]:
    groups: dict[str, list[Stream]] = {}

    for stream in streams:
        groups.setdefault(channel_identity(stream), []).append(stream)

    selected = []

    for candidates in groups.values():
        candidates.sort(key=stream_rank)
        selected.append(candidates[0])

    return selected


# ============================================================
# OUTPUT
# ============================================================

def quote(value: str) -> str:
    return clean(value).replace('"', "'")


def sort_streams(streams: list[Stream]) -> list[Stream]:
    group_rank = {name: i for i, name in enumerate(GROUP_ORDER)}

    return sorted(
        streams,
        key=lambda stream: (
            group_rank.get(stream.group, len(GROUP_ORDER)),
            natural_key(stream.name),
        ),
    )


def write_playlist(streams: list[Stream]) -> None:
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)

    xml_urls = [x for x in EPG_XML_URLS if valid_url(x)]

    header = "#EXTM3U"

    if xml_urls:
        header += f' url-tvg="{quote(",".join(xml_urls))}"'

    lines = [
        header,
        "# Updated: " + datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S"),
    ]

    for stream in sort_streams(streams):
        attrs = [
            f'tvg-id="{quote(stream.tvg_id)}"',
        ]

        if stream.logo:
            attrs.append(f'tvg-logo="{quote(stream.logo)}"')

        group = GROUP_LABELS.get(stream.group, GROUP_LABELS["Khác"])
        attrs.append(f'group-title="{quote(group)}"')

        lines.append(
            f'#EXTINF:-1 {" ".join(attrs)},{quote(stream.name)}'
        )

        for option in stream.options:
            if option.startswith(("#EXTVLCOPT:", "#KODIPROP:")):
                lines.append(option)

        lines.append(stream.url)

    temp = OUTPUT.with_suffix(OUTPUT.suffix + ".tmp")
    temp.write_text("\n".join(lines) + "\n", encoding="utf-8")
    temp.replace(OUTPUT)


# ============================================================
# MAIN
# ============================================================

async def fetch_source(
    session: aiohttp.ClientSession,
    name: str,
    config: dict,
) -> list[Stream]:
    try:
        timeout = aiohttp.ClientTimeout(total=SOURCE_TIMEOUT)

        async with session.get(
            config["url"],
            timeout=timeout,
            allow_redirects=True,
        ) as response:
            response.raise_for_status()
            text = await response.text(encoding="utf-8-sig")

        if name == "dltivi":
            streams = parse_ndl(text, name)
        else:
            streams = parse_m3u(text, name)

        logging.info("%s: nhận %d stream", name, len(streams))
        return streams

    except Exception as exc:
        logging.error("%s: không tải được nguồn: %s", name, exc)
        return []


async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%H:%M:%S",
    )

    connector = aiohttp.TCPConnector(
        limit=100,
        ttl_dns_cache=300,
    )

    timeout = aiohttp.ClientTimeout(total=SOURCE_TIMEOUT)

    async with aiohttp.ClientSession(
        connector=connector,
        timeout=timeout,
        trust_env=True,
    ) as session:

        # EPG JSON chỉ đọc từ file cục bộ.
        epg_index = load_epg()

        source_results = await asyncio.gather(*(
            fetch_source(session, name, config)
            for name, config in SOURCES.items()
        ))

        streams = [
            stream
            for group in source_results
            for stream in group
        ]

        logging.info("Tổng stream thu thập: %d", len(streams))

        # Chuẩn hóa tên, ID và logo trước khi gom candidate.
        enrich_from_epg(streams, epg_index)

        # Loại trùng URL chính xác; query string vẫn được giữ nguyên.
        streams = merge_duplicate_urls(streams)

        logging.info("Sau khi loại URL trùng: %d", len(streams))

        if STREAM_CHECK:
            streams = await validate_streams(session, streams)
            logging.info("Stream hợp lệ: %d", len(streams))
        else:
            logging.warning("Đã tắt kiểm tra stream")

        # Chọn một stream tốt nhất cho mỗi kênh.
        selected = select_best_streams(streams)

        write_playlist(selected)

        logging.info(
            "Hoàn tất: %d kênh được ghi vào %s",
            len(selected),
            OUTPUT,
        )


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logging.warning("Đã dừng theo yêu cầu người dùng")
