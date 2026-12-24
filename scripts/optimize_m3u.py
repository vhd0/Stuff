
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
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse

import aiohttp


# ============================================================
# CONFIG
# ============================================================

SOURCES = [
    {
        "name": "dltivi",
        "url": "https://raw.githubusercontent.com/DinhLap96/ListTivi/refs/heads/main/ListTiVi/dltivi_v2.ndl",
        "priority": 1,
    },
    {
        "name": "vietng",
        "url": "https://raw.githubusercontent.com/vietng228/m3u/refs/heads/main/test.m3u",
        "priority": 2,
    },
    {
        "name": "vmttv",
        "url": "https://raw.githubusercontent.com/vuminhthanh12/vuminhthanh12/refs/heads/main/vmttv",
        "priority": 3,
    },
    {
        "name": "iptv_org",
        "url": "https://raw.githubusercontent.com/iptv-org/iptv/refs/heads/master/streams/vn.m3u",
        "priority": 4,
    },
]

OUTPUT_PATH = Path(os.getenv("OUTPUT_PATH", "m3u/listtivi.m3u"))
EPG_JSON_PATH = Path(os.getenv("EPG_JSON_PATH", "m3u/epgiovn.json"))
PROBE_CACHE_PATH = Path(os.getenv("PROBE_CACHE_PATH", "m3u/probe_cache.json"))

EPG_XML_URLS = [
    "https://epg.io.vn/epg.xml",
    "http://lichphatsong.xyz/schedule/epg.xml",
    "https://lichphatsong.io.vn/epg.xml",
]

TIMEOUT = aiohttp.ClientTimeout(total=20, connect=8, sock_read=12)
SOURCE_CONCURRENCY = 8
PROBE_CONCURRENCY = 24
PROBE_CACHE_TTL = 6 * 60 * 60
PROBE_FAILURE_TTL = 5 * 60

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 Chrome/131.0.0.0 Safari/537.36"
)

QUALITY_ORDER = {
    "4K": 5,
    "2K": 4,
    "FHD": 3,
    "HD": 2,
    "SD": 1,
    "UNKNOWN": 0,
}

GROUP_ORDER = [
    "📺 VTV",
    "📡 HTV",
    "🎬 HTVC",
    "🎞️ SCTV",
    "🎞️ VTVcab ON",
    "⭐ Đặc biệt",
    "🏙️ Địa phương",
    "⚽ Thể thao",
    "📰 Tin tức",
]

GROUP_LABELS = {
    "VTV": "📺 VTV",
    "HTV": "📡 HTV",
    "HTVC": "🎬 HTVC",
    "SCTV": "🎞️ SCTV",
    "VTVCAB": "🎞️ VTVcab ON",
    "SPECIAL": "⭐ Đặc biệt",
    "LOCAL": "🏙️ Địa phương",
    "SPORTS": "⚽ Thể thao",
    "NEWS": "📰 Tin tức",
}


# ============================================================
# LOGGING
# ============================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("iptv")


# ============================================================
# NORMALIZATION
# ============================================================

def normalize_key(value: str) -> str:
    value = unicodedata.normalize("NFD", value.lower())
    value = "".join(c for c in value if not unicodedata.combining(c))
    value = value.replace("đ", "d")
    return re.sub(r"[^a-z0-9]", "", value)


def clean_name(value: str) -> str:
    value = re.sub(r"\s*\([^)]*\)\s*", " ", value)
    value = re.sub(r"\s*\[(?:geo-blocked|not 24/7)\]\s*", " ", value, flags=re.I)
    value = re.sub(r"\s+", " ", value)
    return value.strip(" -_")


def is_radio(name: str, tvg_id: str, group: str, url: str) -> bool:
    text = " ".join((name, tvg_id, group, url)).lower()

    if "zeno.fm" in text or "zingmp3" in text:
        return True

    if re.search(r"\b(fm|radio|radio station)\b", name.lower()):
        return True

    if re.search(r"\b(radio|phat thanh)\b", group.lower()):
        return True

    if tvg_id.lower().endswith("fm"):
        return True

    return False


def quality_from_text(text: str) -> str:
    text = text.lower()

    if re.search(r"\b(2160p|2160i|4k|uhd)\b", text):
        return "4K"
    if re.search(r"\b(1440p|1440i|2k|qhd)\b", text):
        return "2K"
    if re.search(r"\b(1080p|1080i|fhd)\b", text):
        return "FHD"
    if re.search(r"\b(720p|720i|hd)\b", text):
        return "HD"
    if re.search(r"\b(480p|576p|576i|360p|sd)\b", text):
        return "SD"

    return "UNKNOWN"


def quality_from_resolution(width: int, height: int) -> str:
    pixels = max(width, height)

    if pixels >= 2000:
        return "4K"
    if pixels >= 1300:
        return "2K"
    if pixels >= 1000:
        return "FHD"
    if pixels >= 650:
        return "HD"
    if pixels > 0:
        return "SD"

    return "UNKNOWN"


# ============================================================
# CHANNEL CATALOG
# ============================================================

@dataclass(frozen=True)
class ChannelInfo:
    name: str
    group: str


def build_catalog() -> dict[str, ChannelInfo]:
    data: dict[str, ChannelInfo] = {}

    def add(group: str, names: list[str]) -> None:
        for name in names:
            data[normalize_key(name)] = ChannelInfo(name, group)

    add("VTV", [
        "VTV1 HD", "VTV2 HD", "VTV3 HD", "VTV4 HD", "VTV5 HD",
        "VTV5 Tây Nam Bộ", "VTV5 Tây Nguyên",
        "VTV6 HD", "VTV7 HD", "VTV8 HD", "VTV9 HD", "VTV10",
    ])

    add("HTV", [
        "HTV1 HD", "HTV2 HD", "HTV3 HD", "HTV4 HD",
        "HTV5 HD", "HTV7 HD", "HTV9 HD", "HTV Thể Thao",
    ])

    add("HTVC", [
        "HTVC Thuần Việt", "HTVC Gia Đình", "HTVC Phụ Nữ",
        "HTVC Phim", "HTVC Du Lịch và Cuộc Sống",
        "HTVC Plus",
    ])

    add("SCTV", [f"SCTV{i}" for i in range(1, 23)] + ["SCTV Phim Tổng Hợp"])

    add("VTVCAB", [
        "ON Vie Giải Trí", "ON Phim Việt", "ON Sports",
        "ON Sports Plus", "ON Movies", "ON E Channel",
        "ON O2TV", "ON BiBi", "ON Info TV", "ON Cine",
        "ON Style TV", "ON Music", "ON Football",
        "ON Trending TV", "ON Sports News", "ON Vie Dramas",
        "ON V Family", "ON Kids", "ON Life", "ON Golf",
        "YouTV", "HiTV",
    ])

    add("SPECIAL", ["ANTV", "An Ninh TV", "QPVN", "Vietnam Today"])

    add("LOCAL", [
        "Vĩnh Long 1", "Vĩnh Long 2", "Vĩnh Long 3",
        "Vĩnh Long 4", "Vĩnh Long 5",
        "Đồng Nai 1", "Đồng Nai 2", "Đồng Nai 3",
        "Cần Thơ TV1", "Cần Thơ TV2", "Cần Thơ TV3",
        "Đồng Tháp TV1", "Đồng Tháp TV2",
        "Nghệ An TV", "Quảng Ngãi TV1", "Quảng Nam TV",
        "Bình Thuận TV", "Gia Lai TV", "Hà Tĩnh TV",
        "Hà Nội TV1", "Hưng Yên TV", "Lạng Sơn TV",
        "Lào Cai TV", "Cao Bằng TV", "Đà Nẵng TV1",
        "Đà Nẵng TV2", "Đắk Lắk TV", "Điện Biên TV",
        "An Giang TV1", "Hà Giang TV", "Tây Ninh TV",
        "Thái Nguyên TV", "Cà Mau TV",
    ])

    return data


CATALOG = build_catalog()


ALIASES = {
    "htvsports": "htvthethao",
    "htvthethao": "htvthethao",
    "htvcfamily": "htvcgiadinh",
    "htvcgiadinh": "htvcgiadinh",
    "htvcmovies": "htvcphim",
    "htvcphim": "htvcphim",
    "htvcwomen": "htvcpn",
    "htvcpn": "htvcpn",
    "htvcpurevietnamese": "htvcthuanviet",
    "htvcthuanviet": "htvcthuanviet",
    "htvctravelandlife": "htvcdulichvacuocsong",
    "antv": "anninh",
    "anninhtv": "anninh",
    "qpvn": "qpvn",
    "vietnamtoday": "vietnamtoday",
    "onviegiaitri": "onviegiaitri",
    "onphimviet": "onphimviet",
    "onmovies": "onmovies",
    "onechannel": "onechannel",
    "onechannelhd": "onechannel",
}


def canonical_channel(name: str, tvg_id: str = "") -> ChannelInfo:
    raw = clean_name(name)
    key = normalize_key(raw)
    id_key = normalize_key(tvg_id.split("@")[0])

    key = ALIASES.get(key, key)
    id_key = ALIASES.get(id_key, id_key)

    # Tên hiển thị được ưu tiên hơn ID khi ID nguồn sai.
    info = CATALOG.get(key)
    if info:
        return info

    # Nhận diện kênh VTV.
    match = re.fullmatch(r"vtv(\d+)(?:hd)?", key)
    if match:
        number = match.group(1)
        return ChannelInfo(f"VTV{number}" + (" HD" if number != "10" else ""), "VTV")

    # Nhận diện HTV/HTVC.
    match = re.fullmatch(r"htv(\d+)(?:hd)?", key)
    if match:
        return ChannelInfo(f"HTV{match.group(1)} HD", "HTV")

    match = re.fullmatch(r"sctv(\d+)", key)
    if match:
        return ChannelInfo(f"SCTV{match.group(1)}", "SCTV")

    if key.startswith("on"):
        for catalog_key, catalog_info in CATALOG.items():
            if catalog_key == key:
                return catalog_info

    if key in {"anninh", "antv", "qpvn", "vietnamtoday"}:
        names = {
            "anninh": "ANTV",
            "antv": "ANTV",
            "qpvn": "QPVN",
            "vietnamtoday": "Vietnam Today",
        }
        return ChannelInfo(names[key], "SPECIAL")

    # Tìm theo ID khi tên không nhận diện được.
    info = CATALOG.get(id_key)
    if info:
        return info

    # Mặc định kênh địa phương.
    return ChannelInfo(raw or "Unknown", "LOCAL")


# ============================================================
# EPG JSON - READ ONLY
# ============================================================

def load_epg_json(path: Path) -> dict[str, dict[str, str]]:
    if not path.exists():
        log.warning("Không tìm thấy EPG JSON: %s", path)
        return {}

    try:
        raw = json.loads(path.read_text(encoding="utf-8-sig"))
    except Exception as exc:
        log.warning("Không đọc được EPG JSON: %s", exc)
        return {}

    result: dict[str, dict[str, str]] = {}

    def walk(obj: Any) -> None:
        if isinstance(obj, list):
            for item in obj:
                walk(item)
            return

        if not isinstance(obj, dict):
            return

        name = (
            obj.get("name")
            or obj.get("display-name")
            or obj.get("display_name")
            or obj.get("channel_name")
            or obj.get("title")
        )
        tvg_id = obj.get("id") or obj.get("tvg-id") or obj.get("tvg_id")
        logo = obj.get("logo") or obj.get("icon") or obj.get("tvg-logo")

        if name and tvg_id:
            result[normalize_key(str(name))] = {
                "name": str(name),
                "tvg_id": str(tvg_id),
                "logo": str(logo or ""),
            }
            result[normalize_key(str(tvg_id))] = result[normalize_key(str(name))]

        for value in obj.values():
            if isinstance(value, (dict, list)):
                walk(value)

    walk(raw)
    log.info("Đã đọc %d mục ánh xạ EPG", len(result))
    return result


# ============================================================
# DATA MODEL
# ============================================================

@dataclass
class StreamCandidate:
    name: str
    url: str
    source: str
    source_priority: int
    tvg_id: str = ""
    logo: str = ""
    group: str = ""
    options: list[str] = field(default_factory=list)
    attrs: dict[str, str] = field(default_factory=dict)
    quality_hint: str = "UNKNOWN"
    fps_hint: int = 0
    geo_blocked: bool = False
    not_247: bool = False
    drm: bool = False


@dataclass
class ProbeResult:
    ok: bool
    quality: str = "UNKNOWN"
    width: int = 0
    height: int = 0
    latency_ms: float = 99999.0
    drm: bool = False
    error: str = ""


@dataclass
class Channel:
    name: str
    group: str
    tvg_id: str = ""
    logo: str = ""
    candidates: list[StreamCandidate] = field(default_factory=list)
    best: StreamCandidate | None = None
    probe: ProbeResult | None = None


# ============================================================
# M3U PARSER
# ============================================================

ATTR_RE = re.compile(r'([\w-]+)\s*=\s*"([^"]*)"')


def parse_extinf(line: str) -> tuple[dict[str, str], str]:
    attrs = dict(ATTR_RE.findall(line))
    name = line.rsplit(",", 1)[-1].strip() if "," in line else ""
    return attrs, name


def parse_m3u(text: str, source: dict[str, Any]) -> list[StreamCandidate]:
    lines = [line.strip() for line in text.splitlines() if line.strip()]
    result: list[StreamCandidate] = []

    current: dict[str, Any] | None = None

    def emit(url: str) -> None:
        if not current or not url or url.startswith("#"):
            return

        name = current["name"]
        attrs = current["attrs"]
        options = current["options"]

        if not url.lower().startswith(("http://", "https://")):
            return

        group = attrs.get("group-title", "")
        tvg_id = attrs.get("tvg-id", "")
        logo = attrs.get("tvg-logo", "")

        if is_radio(name, tvg_id, group, url):
            return

        if name.lower().startswith("unknown"):
            return

        result.append(StreamCandidate(
            name=name,
            url=url,
            source=source["name"],
            source_priority=source["priority"],
            tvg_id=tvg_id,
            logo=logo,
            group=group,
            options=list(options),
            attrs=dict(attrs),
            quality_hint=quality_from_text(name),
            fps_hint=50 if "50fps" in name.lower() else 0,
            geo_blocked="geo-blocked" in name.lower(),
            not_247="not 24/7" in name.lower(),
            drm=any("KODIPROP" in x.upper() for x in options),
        ))

    for line in lines:
        if line.startswith("#EXTINF"):
            current = {
                "attrs": {},
                "name": "",
                "options": [],
            }
            attrs, name = parse_extinf(line)
            current["attrs"] = attrs
            current["name"] = name
            continue

        if line.startswith("#PLAYLISTINF"):
            continue

        if line.startswith("#EXTVLCOPT") or line.startswith("#KODIPROP"):
            if current is not None:
                current["options"].append(line)
            continue

        if line.startswith("#"):
            continue

        if current is not None:
            emit(line)

    return result


# ============================================================
# FETCH SOURCES
# ============================================================

async def fetch_source(
    session: aiohttp.ClientSession,
    source: dict[str, Any],
    semaphore: asyncio.Semaphore,
) -> list[StreamCandidate]:
    async with semaphore:
        try:
            async with session.get(source["url"]) as response:
                response.raise_for_status()
                text = await response.text(errors="replace")

            channels = parse_m3u(text, source)
            log.info("%s: nhận %d luồng", source["name"], len(channels))
            return channels

        except Exception as exc:
            log.error("%s: tải thất bại: %s", source["name"], exc)
            return []


# ============================================================
# PROBE CACHE
# ============================================================

def load_probe_cache() -> dict[str, dict[str, Any]]:
    try:
        return json.loads(PROBE_CACHE_PATH.read_text(encoding="utf-8"))
    except Exception:
        return {}


def save_probe_cache(cache: dict[str, dict[str, Any]]) -> None:
    try:
        PROBE_CACHE_PATH.parent.mkdir(parents=True, exist_ok=True)
        temp = PROBE_CACHE_PATH.with_suffix(".tmp")
        temp.write_text(
            json.dumps(cache, ensure_ascii=False),
            encoding="utf-8",
        )
        temp.replace(PROBE_CACHE_PATH)
    except Exception as exc:
        log.warning("Không ghi được probe cache: %s", exc)


# ============================================================
# STREAM PROBING
# ============================================================

def response_quality(headers: Any) -> tuple[int, int]:
    resolution = (
        headers.get("X-Resolution")
        or headers.get("x-resolution")
        or ""
    )
    match = re.search(r"(\d{3,4})\s*[xX]\s*(\d{3,4})", resolution)
    if match:
        return int(match.group(1)), int(match.group(2))
    return 0, 0


async def read_response(
    session: aiohttp.ClientSession,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    byte_range: str | None = None,
    limit: int = 256 * 1024,
) -> tuple[int, bytes, Any]:
    req_headers = dict(headers or {})
    req_headers.setdefault("User-Agent", USER_AGENT)

    if byte_range:
        req_headers["Range"] = byte_range

    async with session.get(
        url,
        headers=req_headers,
        allow_redirects=True,
    ) as response:
        data = await response.content.read(limit)
        return response.status, data, response.headers


async def probe_hls(
    session: aiohttp.ClientSession,
    url: str,
    headers: dict[str, str],
    depth: int = 0,
) -> ProbeResult:
    started = time.perf_counter()

    try:
        status, body, response_headers = await read_response(
            session, url, headers=headers, limit=512 * 1024
        )

        if status not in (200, 206):
            return ProbeResult(False, error=f"HTTP {status}")

        text = body.decode("utf-8", errors="ignore")

        if "#EXTM3U" not in text:
            return ProbeResult(False, error="Không phải HLS playlist")

        latency = (time.perf_counter() - started) * 1000

        # Master playlist: kiểm tra biến thể có băng thông cao nhất.
        if "#EXT-X-STREAM-INF" in text and depth < 3:
            variants: list[tuple[int, str]] = []
            lines = text.splitlines()

            for index, line in enumerate(lines):
                if line.startswith("#EXT-X-STREAM-INF"):
                    resolution = re.search(r"RESOLUTION=(\d+)x(\d+)", line)
                    bandwidth = re.search(r"BANDWIDTH=(\d+)", line)
                    score = int(bandwidth.group(1)) if bandwidth else 0

                    if resolution:
                        score += int(resolution.group(1)) * int(resolution.group(2))

                    for next_line in lines[index + 1:]:
                        next_line = next_line.strip()
                        if next_line and not next_line.startswith("#"):
                            variants.append((score, urljoin(url, next_line)))
                            break

            for _, variant in sorted(variants, reverse=True):
                result = await probe_hls(
                    session, variant, headers, depth + 1
                )
                if result.ok:
                    result.latency_ms = latency
                    return result

            return ProbeResult(False, latency_ms=latency, error="Master không có variant hợp lệ")

        # Media playlist: lấy một segment thực tế để kiểm tra.
        segment_url = None
        byte_range = None

        for line in text.splitlines():
            line = line.strip()

            if line.startswith("#EXT-X-BYTERANGE"):
                match = re.search(r":(\d+)(?:@(\d+))?", line)
                if match:
                    length = int(match.group(1))
                    offset = int(match.group(2) or 0)
                    byte_range = f"bytes={offset}-{offset + length - 1}"

            elif line and not line.startswith("#"):
                segment_url = urljoin(url, line)
                break

        if not segment_url:
            return ProbeResult(False, latency_ms=latency, error="Không tìm thấy media segment")

        seg_status, seg_data, _ = await read_response(
            session,
            segment_url,
            headers=headers,
            byte_range=byte_range,
            limit=64 * 1024,
        )

        if seg_status not in (200, 206) or not seg_data:
            return ProbeResult(False, latency_ms=latency, error="Media segment không truy cập được")

        return ProbeResult(
            True,
            latency_ms=latency,
            quality="UNKNOWN",
        )

    except Exception as exc:
        return ProbeResult(False, error=str(exc))


async def probe_dash(
    session: aiohttp.ClientSession,
    url: str,
    headers: dict[str, str],
) -> ProbeResult:
    started = time.perf_counter()

    try:
        status, body, response_headers = await read_response(
            session, url, headers=headers, limit=1024 * 1024
        )

        if status not in (200, 206):
            return ProbeResult(False, error=f"HTTP {status}")

        root = ET.fromstring(body)
        ns = {"mpd": "urn:mpeg:dash:schema:mpd:2011"}

        representations = root.findall(".//mpd:Representation", ns)
        widths = [
            (int(x.get("width", 0)), int(x.get("height", 0)))
            for x in representations
        ]
        width, height = max(widths, key=lambda x: x[0] * x[1], default=(0, 0))

        drm = bool(
            root.findall(".//{urn:mpeg:dash:schema:mpd:2011}ContentProtection")
            or root.findall(".//{*}ContentProtection")
        )

        latency = (time.perf_counter() - started) * 1000

        # MPD DRM chỉ xác nhận manifest truy cập được, không chứng minh
        # ứng dụng có thể giải mã và phát nội dung.
        if drm:
            return ProbeResult(
                True,
                quality=quality_from_resolution(width, height),
                width=width,
                height=height,
                latency_ms=latency,
                drm=True,
                error="Manifest DRM; chưa xác nhận phát được",
            )

        # Kiểm tra một media URL nếu MPD khai báo SegmentURL.
        segment = root.find(".//mpd:SegmentURL", ns)
        if segment is not None:
            media = segment.get("media")
            if media:
                media_url = urljoin(url, media)
                seg_status, seg_data, _ = await read_response(
                    session, media_url, headers=headers, limit=64 * 1024
                )
                if seg_status not in (200, 206) or not seg_data:
                    return ProbeResult(False, latency_ms=latency, error="DASH segment lỗi")

        return ProbeResult(
            True,
            quality=quality_from_resolution(width, height),
            width=width,
            height=height,
            latency_ms=latency,
        )

    except Exception as exc:
        return ProbeResult(False, error=str(exc))


def extract_headers(candidate: StreamCandidate) -> dict[str, str]:
    headers = {"User-Agent": USER_AGENT}

    for option in candidate.options:
        match = re.search(
            r"#EXTVLCOPT:http-user-agent=(.*)",
            option,
            flags=re.I,
        )
        if match:
            headers["User-Agent"] = match.group(1).strip()

        match = re.search(
            r"#EXTVLCOPT:http-referrer=(.*)",
            option,
            flags=re.I,
        )
        if match:
            headers["Referer"] = match.group(1).strip()

    return headers


async def probe_candidate(
    session: aiohttp.ClientSession,
    candidate: StreamCandidate,
    cache: dict[str, dict[str, Any]],
    semaphore: asyncio.Semaphore,
) -> ProbeResult:
    now = time.time()
    cached = cache.get(candidate.url)

    if cached:
        age = now - cached.get("time", 0)
        ttl = PROBE_CACHE_TTL if cached.get("ok") else PROBE_FAILURE_TTL

        if age < ttl:
            return ProbeResult(
                ok=cached["ok"],
                quality=cached.get("quality", "UNKNOWN"),
                width=cached.get("width", 0),
                height=cached.get("height", 0),
                latency_ms=cached.get("latency_ms", 99999),
                drm=cached.get("drm", False),
                error=cached.get("error", ""),
            )

    async with semaphore:
        headers = extract_headers(candidate)
        path = urlparse(candidate.url).path.lower()

        if path.endswith(".mpd"):
            result = await probe_dash(session, candidate.url, headers)
        else:
            result = await probe_hls(session, candidate.url, headers)

    cache[candidate.url] = {
        "time": now,
        "ok": result.ok,
        "quality": result.quality,
        "width": result.width,
        "height": result.height,
        "latency_ms": result.latency_ms,
        "drm": result.drm,
        "error": result.error,
    }

    return result


# ============================================================
# CHANNEL COLLECTION AND DEDUPLICATION
# ============================================================

def channel_identity(candidate: StreamCandidate) -> str:
    info = canonical_channel(candidate.name, candidate.tvg_id)
    return normalize_key(info.name)


def collect_channels(
    candidates: list[StreamCandidate],
    epg: dict[str, dict[str, str]],
) -> dict[str, Channel]:
    channels: dict[str, Channel] = {}

    for candidate in candidates:
        info = canonical_channel(candidate.name, candidate.tvg_id)
        key = normalize_key(info.name)

        if key not in channels:
            epg_info = (
                epg.get(normalize_key(info.name))
                or epg.get(normalize_key(candidate.tvg_id))
                or {}
            )

            channels[key] = Channel(
                name=info.name,
                group=GROUP_LABELS.get(info.group, GROUP_LABELS["LOCAL"]),
                tvg_id=epg_info.get("tvg_id", candidate.tvg_id),
                logo=epg_info.get("logo", candidate.logo),
            )

        channel = channels[key]

        if not channel.tvg_id and candidate.tvg_id:
            channel.tvg_id = candidate.tvg_id

        if not channel.logo and candidate.logo:
            channel.logo = candidate.logo

        # Chỉ loại URL trùng hoàn toàn; query string được giữ nguyên.
        if not any(x.url == candidate.url for x in channel.candidates):
            channel.candidates.append(candidate)

    return channels


# ============================================================
# RANKING AND SELECTION
# ============================================================

def candidate_score(
    candidate: StreamCandidate,
    probe: ProbeResult,
) -> tuple[int, int, int, float, int]:
    quality = probe.quality

    if quality == "UNKNOWN":
        quality = candidate.quality_hint

    quality_rank = QUALITY_ORDER.get(quality, 0)

    # OTT là tiêu chí phụ, không thể vượt qua chất lượng thực tế.
    host = urlparse(candidate.url).hostname or ""
    ott_rank = 1 if any(x in host for x in (
        "vtvdigital.vn",
        "vtvprime.vn",
        "vtvgo.vn",
        "tv360.vn",
        "fptplay.net",
        "nethubtv.vn",
    )) else 0

    health_rank = 0 if probe.drm else 1
    latency_rank = -probe.latency_ms
    source_rank = -candidate.source_priority

    return (
        quality_rank,
        ott_rank,
        health_rank,
        latency_rank,
        source_rank,
    )


async def select_best_streams(
    channels: dict[str, Channel],
    session: aiohttp.ClientSession,
    cache: dict[str, dict[str, Any]],
) -> None:
    semaphore = asyncio.Semaphore(PROBE_CONCURRENCY)

    tasks = []

    for channel in channels.values():
        for candidate in channel.candidates:
            tasks.append((
                channel,
                candidate,
                asyncio.create_task(
                    probe_candidate(session, candidate, cache, semaphore)
                ),
            ))

    total = len(tasks)
    log.info("Bắt đầu kiểm tra %d luồng", total)

    completed = 0

    for channel, candidate, task in tasks:
        result = await task
        completed += 1

        if not result.ok:
            continue

        if candidate.quality_hint != "UNKNOWN" and result.quality == "UNKNOWN":
            result.quality = candidate.quality_hint

        current = channel.probe

        if current is None:
            channel.best = candidate
            channel.probe = result
        else:
            old_score = candidate_score(channel.best, current)
            new_score = candidate_score(candidate, result)

            if new_score > old_score:
                channel.best = candidate
                channel.probe = result

        if completed % 25 == 0 or completed == total:
            log.info("Đã kiểm tra %d/%d luồng", completed, total)


# ============================================================
# OUTPUT
# ============================================================

def group_sort_key(channel: Channel) -> tuple[int, str]:
    try:
        index = GROUP_ORDER.index(channel.group)
    except ValueError:
        index = len(GROUP_ORDER)

    return index, normalize_key(channel.name)


def quote_attr(value: str) -> str:
    return value.replace('"', "'").replace("\n", " ").strip()


def render_channel(channel: Channel) -> list[str]:
    candidate = channel.best
    if candidate is None:
        return []

    attrs = []

    if channel.tvg_id:
        attrs.append(f'tvg-id="{quote_attr(channel.tvg_id)}"')

    if channel.logo:
        attrs.append(f'tvg-logo="{quote_attr(channel.logo)}"')

    attrs.append(f'group-title="{quote_attr(channel.group)}"')

    lines = [
        f'#EXTINF:-1 {" ".join(attrs)},{channel.name}'
    ]

    # Giữ lại các metadata cần thiết cho ứng dụng IPTV.
    for key in ("catchup", "catchup-days", "catchup-source"):
        value = candidate.attrs.get(key)
        if value is not None:
            lines[0] = lines[0].replace(
                ",",
                f' {key}="{quote_attr(value)}",',
                1,
            )

    # Giữ nguyên User-Agent, KODIPROP và các tùy chọn nguồn.
    lines.extend(candidate.options)
    lines.append(candidate.url)

    return lines


def write_output(channels: dict[str, Channel]) -> int:
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)

    selected = [
        channel for channel in channels.values()
        if channel.best is not None
    ]
    selected.sort(key=group_sort_key)

    lines = [
        "#EXTM3U url-tvg=\"" + ",".join(EPG_XML_URLS) + "\"",
    ]

    current_group = None

    for channel in selected:
        if channel.group != current_group:
            current_group = channel.group
            lines.append("")
        lines.extend(render_channel(channel))

    content = "\n".join(lines) + "\n"

    temp_path = OUTPUT_PATH.with_suffix(OUTPUT_PATH.suffix + ".tmp")
    temp_path.write_text(content, encoding="utf-8")
    temp_path.replace(OUTPUT_PATH)

    return len(selected)


# ============================================================
# MAIN
# ============================================================

async def main() -> None:
    started = time.perf_counter()

    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)

    epg = load_epg_json(EPG_JSON_PATH)
    cache = load_probe_cache()

    connector = aiohttp.TCPConnector(
        limit=SOURCE_CONCURRENCY + PROBE_CONCURRENCY,
        ttl_dns_cache=300,
        enable_cleanup_closed=True,
    )

    async with aiohttp.ClientSession(
        timeout=TIMEOUT,
        connector=connector,
        headers={"User-Agent": USER_AGENT},
    ) as session:

        source_semaphore = asyncio.Semaphore(SOURCE_CONCURRENCY)

        source_results = await asyncio.gather(*[
            fetch_source(session, source, source_semaphore)
            for source in SOURCES
        ])

        all_candidates = [
            candidate
            for source_result in source_results
            for candidate in source_result
        ]

        log.info("Tổng số ứng viên ban đầu: %d", len(all_candidates))

        channels = collect_channels(all_candidates, epg)

        log.info(
            "Số kênh sau chuẩn hóa: %d | Tổng ứng viên: %d",
            len(channels),
            sum(len(x.candidates) for x in channels.values()),
        )

        await select_best_streams(channels, session, cache)

    save_probe_cache(cache)

    output_count = write_output(channels)

    elapsed = time.perf_counter() - started

    log.info("=" * 55)
    log.info("Hoàn thành cập nhật IPTV")
    log.info("Nguồn đã cấu hình: %d", len(SOURCES))
    log.info("Kênh có luồng hợp lệ: %d", output_count)
    log.info("Kênh không có luồng hợp lệ: %d", len(channels) - output_count)
    log.info("File đầu ra: %s", OUTPUT_PATH)
    log.info("Thời gian: %.1f giây", elapsed)
    log.info("=" * 55)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        log.warning("Đã dừng theo yêu cầu người dùng")
