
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

from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from urllib.parse import urlparse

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
    "iptv_org": {
        "url": "https://raw.githubusercontent.com/iptv-org/iptv/refs/heads/master/streams/vn.m3u",
        "priority": 3,
    },
}

OUTPUT = Path(os.getenv("OUTPUT_PATH", "m3u/listtivi.m3u"))
EPG_JSON = Path(os.getenv("EPG_JSON", "m3u/epgiovn.json"))
CACHE_FILE = Path(os.getenv("STREAM_CACHE", "m3u/stream_cache.json"))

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

SOURCE_TIMEOUT = 25
CHECK_TIMEOUT = 10
CONCURRENCY = 40

CHECK_STREAM = os.getenv("STREAM_CHECK", "true").lower() not in {
    "0", "false", "no", "off"
}

SUCCESS_CACHE_TTL = 12 * 60 * 60
FAIL_CACHE_TTL = 3 * 60

USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/131.0 Safari/537.36"

GROUP_ORDER = [
    "VTV",
    "HTV",
    "HTVC",
    "SCTV",
    "VTVCab ON",
    "Đặc biệt",
    "Địa phương",
]

GROUP_LABELS = {
    "VTV": "📺 | VTV",
    "HTV": "📡 | HTV",
    "HTVC": "🎬 | HTVC",
    "SCTV": "🎞️ | SCTV",
    "VTVCab ON": "🎞️ | VTVcab ON",
    "Đặc biệt": "⭐ | Đặc biệt",
    "Địa phương": "🏙️ | Địa phương",
}


# ============================================================
# DATA
# ============================================================

@dataclass
class Channel:
    name: str
    url: str
    source: str
    tvg_id: str = ""
    logo: str = ""
    group: str = "Địa phương"
    source_group: str = ""
    attributes: dict[str, str] = field(default_factory=dict)
    options: list[str] = field(default_factory=list)
    quality: int = 0
    healthy: bool = False
    latency: float = 999999.0


# ============================================================
# TEXT HELPERS
# ============================================================

def clean(value: str | None) -> str:
    return re.sub(r"\s+", " ", str(value or "")).strip()


def normalize(value: str) -> str:
    value = unicodedata.normalize("NFKD", clean(value).casefold())
    value = value.replace("đ", "d")
    value = "".join(
        char for char in value
        if not unicodedata.combining(char)
    )
    return re.sub(r"[^a-z0-9]", "", value)


def epg_key(value: str) -> str:
    value = clean(value).split(".", 1)[0]
    value = re.sub(
        r"[-_](hd|sd|fhd|uhd)$",
        "",
        value,
        flags=re.I,
    )
    return normalize(value)


def natural_key(value: str) -> tuple:
    parts = re.split(r"(\d+)", normalize(value))
    return tuple(
        int(part) if part.isdigit() else part
        for part in parts
    )


def valid_url(url: str) -> bool:
    try:
        parsed = urlparse(url.strip())
        return (
            parsed.scheme in {"http", "https"}
            and bool(parsed.netloc)
        )
    except ValueError:
        return False


def url_key(url: str) -> str:
    # Giữ nguyên query vì mỗi vid/id có thể là một stream khác nhau.
    parsed = urlparse(url.strip())
    host = (parsed.hostname or "").lower()

    if parsed.port:
        default_port = (
            parsed.scheme == "http" and parsed.port == 80
        ) or (
            parsed.scheme == "https" and parsed.port == 443
        )

        if not default_port:
            host += f":{parsed.port}"

    return (
        f"{parsed.scheme.lower()}://{host}"
        f"{parsed.path}?{parsed.query}"
    )


def is_radio(name: str, group: str = "") -> bool:
    n = normalize(name)
    g = normalize(group)

    if g in {"radio", "radiofm", "fm"}:
        return True

    if "radio" in n:
        return True

    return bool(re.fullmatch(
        r"vov[1-5]|vovgt|vovgiaothong|voh|vohfm|xonefm",
        n,
    ))


# ============================================================
# CHANNEL NORMALIZATION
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
    name = clean(name)

    # Chỉ bỏ nhãn chất lượng ở cuối tên.
    name = re.sub(
        r"\s+(?:HD|SD|FHD|UHD|4K|2K)$",
        "",
        name,
        flags=re.I,
    )

    return ALIASES.get(normalize(name), name)


def canonical_group(
    name: str,
    tvg_id: str = "",
    source_group: str = "",
) -> str:
    n = normalize(canonical_name(name))
    ident = epg_key(tvg_id)
    source = normalize(source_group)

    # Nhóm đặc biệt phải xét trước VTV.
    special_names = {
        "antv",
        "anninhtv",
        "qpvn",
        "quocphongvietnam",
        "vietnamtoday",
    }

    special_ids = {
        "antv",
        "qpvn",
        "vietnamtoday",
    }

    if n in special_names or ident in special_ids:
        return "Đặc biệt"

    if n.startswith("htvc") or ident.startswith("htvc"):
        return "HTVC"

    if n.startswith("htv") or ident.startswith("htv"):
        return "HTV"

    if n.startswith("sctv") or ident.startswith("sctv"):
        return "SCTV"

    if (
        n.startswith("on")
        or "vtvcab" in n
        or source in {"vtvcab", "vtvcabon"}
    ):
        return "VTVCab ON"

    if n.startswith("vtv") or ident.startswith("vtv"):
        return "VTV"

    if source in {"vtv"}:
        return "VTV"

    if source in {"htv"}:
        return "HTV"

    if source in {"htvc"}:
        return "HTVC"

    if source in {"sctv"}:
        return "SCTV"

    # Không tạo nhóm Khác: các kênh còn lại vào Địa phương.
    return "Địa phương"


# ============================================================
# M3U PARSER
# ============================================================

ATTRIBUTE_RE = re.compile(r'([\w-]+)="([^"]*)"')


def parse_extinf(line: str) -> dict:
    attrs = dict(ATTRIBUTE_RE.findall(line))

    name = ""
    if "," in line:
        name = line.split(",", 1)[1].strip()

    if not name:
        name = attrs.get("tvg-name", "")

    return {
        "name": clean(name),
        "tvg_id": clean(attrs.get("tvg-id")),
        "logo": clean(attrs.get("tvg-logo")),
        "group": clean(attrs.get("group-title")),
        "attributes": attrs,
    }


def parse_m3u(text: str, source: str) -> list[Channel]:
    channels: list[Channel] = []

    current: dict | None = None
    current_options: list[str] = []
    current_urls: list[str] = []
    current_group = ""

    def flush():
        nonlocal current, current_options, current_urls

        if not current:
            return

        name = canonical_name(current["name"])
        group = current.get("group") or current_group

        if not name or is_radio(name, group):
            current = None
            current_options = []
            current_urls = []
            return

        output_group = canonical_group(
            name,
            current.get("tvg_id", ""),
            group,
        )

        for url in current_urls:
            url = url.strip()

            if not valid_url(url):
                continue

            if url.lower().endswith((".mp3", ".aac")):
                continue

            channels.append(Channel(
                name=name,
                url=url,
                source=source,
                tvg_id=current.get("tvg_id", ""),
                logo=current.get("logo", ""),
                group=output_group,
                source_group=group,
                attributes=dict(current.get("attributes", {})),
                options=list(current_options),
                quality=quality_hint(name, url),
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
            current = parse_extinf(line)

        elif upper.startswith("#EXTGRP:"):
            current_group = line.split(":", 1)[1].strip()

            if current is not None and not current.get("group"):
                current["group"] = current_group

        elif upper.startswith((
            "#EXTVLCOPT:",
            "#KODIPROP:",
            "#EXTHTTP:",
        )):
            if current is not None and line not in current_options:
                current_options.append(line)

        elif line.startswith("#"):
            continue

        elif current is not None:
            current_urls.append(line)

    flush()
    return channels


# ============================================================
# NDL / TEXT SOURCE PARSER
# ============================================================

def parse_ndl(text: str, source: str) -> list[Channel]:
    text = text.lstrip("\ufeff \r\n")

    if "#EXTINF" in text[:3000] or text.startswith("#EXTM3U"):
        return parse_m3u(text, source)

    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        data = None

    if isinstance(data, list):
        rows = data
    elif isinstance(data, dict):
        rows = (
            data.get("channels")
            or data.get("data")
            or data.get("items")
            or []
        )
    else:
        rows = []

    result = []

    for row in rows:
        if not isinstance(row, dict):
            continue

        name = clean(row.get("name") or row.get("title"))
        url = clean(
            row.get("url")
            or row.get("link")
            or row.get("stream")
        )

        group = clean(
            row.get("group")
            or row.get("group-title")
        )

        tvg_id = clean(
            row.get("tvg_id")
            or row.get("tvg-id")
        )

        logo = clean(
            row.get("logo")
            or row.get("tvg-logo")
        )

        if not name or not valid_url(url) or is_radio(name, group):
            continue

        name = canonical_name(name)

        result.append(Channel(
            name=name,
            url=url,
            source=source,
            tvg_id=tvg_id,
            logo=logo,
            group=canonical_group(name, tvg_id, group),
            source_group=group,
            quality=quality_hint(name, url),
        ))

    if result:
        return result

    # Hỗ trợ định dạng đơn giản: tên|URL.
    for line in text.splitlines():
        line = line.strip()

        if not line or line.startswith("#"):
            continue

        separator = "|" if "|" in line else ","
        parts = line.split(separator, 1)

        if len(parts) != 2:
            continue

        name, url = map(str.strip, parts)

        if not name or not valid_url(url) or is_radio(name):
            continue

        name = canonical_name(name)

        result.append(Channel(
            name=name,
            url=url,
            source=source,
            group=canonical_group(name),
            quality=quality_hint(name, url),
        ))

    return result


# ============================================================
# QUALITY HINT
# ============================================================

def quality_hint(name: str, url: str) -> int:
    """
    Đây là chất lượng suy ra từ nhãn tên/URL, không phải
    độ phân giải đã đo trực tiếp từ hình ảnh stream.
    """
    value = f"{name} {url}".lower()

    if re.search(r"\b(2160p|4k|uhd)\b", value):
        return 5

    if re.search(r"\b(1440p|2k)\b", value):
        return 4

    if re.search(r"\b(1080p|fhd)\b", value):
        return 3

    if re.search(r"\b(720p|hd)\b", value):
        return 2

    if re.search(r"\b(480p|576p|sd)\b", value):
        return 1

    return 0


def is_ott(url: str) -> bool:
    host = (urlparse(url).hostname or "").lower()

    markers = (
        "fptplay",
        "vtvgo",
        "vtvprime",
        "tv360",
        "viettel",
        "vieon",
        "mytv",
        "vtvcab",
        "sctv",
        "cliptv",
    )

    return any(marker in host for marker in markers)


# ============================================================
# EPG JSON - READ ONLY
# ============================================================

def get_epg_rows(data) -> list[dict]:
    if isinstance(data, list):
        return [x for x in data if isinstance(x, dict)]

    if isinstance(data, dict):
        for name in ("channels", "data", "results"):
            rows = data.get(name)

            if isinstance(rows, list):
                return [x for x in rows if isinstance(x, dict)]

    return []


def load_epg() -> dict[str, dict]:
    if not EPG_JSON.exists():
        logging.warning("Không tìm thấy EPG JSON: %s", EPG_JSON)
        return {}

    try:
        data = json.loads(
            EPG_JSON.read_text(encoding="utf-8-sig")
        )
    except Exception as exc:
        logging.warning("Không đọc được EPG JSON: %s", exc)
        return {}

    index = {}

    for row in get_epg_rows(data):
        ident = clean(row.get("id"))
        name = clean(row.get("name"))
        logo = clean(row.get("logo"))

        record = {
            "id": ident,
            "name": name,
            "logo": logo,
        }

        for value in (ident, name):
            k = epg_key(value)

            if k:
                index.setdefault(k, record)

    logging.info("Đã đọc %d mục EPG", len(index))
    return index


def enrich_epg(
    channels: list[Channel],
    epg_index: dict[str, dict],
):
    for channel in channels:
        record = (
            epg_index.get(epg_key(channel.tvg_id))
            or epg_index.get(epg_key(channel.name))
        )

        if not record:
            continue

        if not channel.tvg_id:
            channel.tvg_id = record.get("id", "")

        if not channel.logo:
            channel.logo = record.get("logo", "")

        # Chỉ thay tên khi tìm được mục EPG khớp.
        if record.get("name"):
            channel.name = canonical_name(record["name"])

        channel.group = canonical_group(
            channel.name,
            channel.tvg_id,
            channel.source_group,
        )


# ============================================================
# SIMPLE STREAM CHECK
# ============================================================

def headers_for(channel: Channel) -> dict[str, str]:
    headers = {
        "User-Agent": USER_AGENT,
        "Accept": "*/*",
    }

    for option in channel.options:
        match = re.match(
            r"#EXTVLCOPT:http-(user-agent|referrer|referer)=(.*)",
            option,
            flags=re.I,
        )

        if not match:
            continue

        key_name, value = match.groups()

        if key_name.lower() == "user-agent":
            headers["User-Agent"] = value.strip()
        else:
            headers["Referer"] = value.strip()

    return headers


def looks_like_html(content_type: str, body: bytes) -> bool:
    prefix = body[:512].lstrip().lower()

    return (
        "text/html" in content_type
        or prefix.startswith(b"<!doctype html")
        or prefix.startswith(b"<html")
        or prefix.startswith(b"<head")
    )


async def simple_probe(
    session: aiohttp.ClientSession,
    channel: Channel,
) -> tuple[str, float]:
    """
    Trả về:
      alive    : HTTP hợp lệ, có nội dung stream
      dead     : 404/410 hoặc nội dung HTML rõ ràng
      unknown  : lỗi mạng, timeout, 401/403/5xx...

    Unknown vẫn được giữ lại để tránh loại nhầm stream tốt.
    """
    started = time.perf_counter()

    try:
        timeout = aiohttp.ClientTimeout(
            total=CHECK_TIMEOUT,
            connect=5,
        )

        async with session.get(
            channel.url,
            headers={
                **headers_for(channel),
                "Range": "bytes=0-2047",
            },
            timeout=timeout,
            allow_redirects=True,
        ) as response:

            body = await response.content.read(2048)
            content_type = response.headers.get(
                "Content-Type", ""
            ).lower()

            latency = (time.perf_counter() - started) * 1000

            if response.status in (404, 410):
                return "dead", latency

            if not body:
                return "unknown", latency

            if looks_like_html(content_type, body):
                return "dead", latency

            if 200 <= response.status < 300:
                return "alive", latency

            # 401/403/429/5xx không đủ cơ sở kết luận stream chết.
            return "unknown", latency

    except (aiohttp.ClientError, asyncio.TimeoutError, OSError):
        return "unknown", (time.perf_counter() - started) * 1000


# ============================================================
# CACHE
# ============================================================

def load_cache() -> dict:
    try:
        return json.loads(CACHE_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {}


def save_cache(cache: dict):
    CACHE_FILE.parent.mkdir(parents=True, exist_ok=True)

    temp = CACHE_FILE.with_suffix(".tmp")
    temp.write_text(
        json.dumps(cache, ensure_ascii=False),
        encoding="utf-8",
    )
    temp.replace(CACHE_FILE)


async def check_channels(
    session: aiohttp.ClientSession,
    channels: list[Channel],
) -> list[Channel]:
    cache = load_cache()
    semaphore = asyncio.Semaphore(CONCURRENCY)
    now = time.time()

    async def check(channel: Channel) -> Channel | None:
        identity = url_key(channel.url)
        cached = cache.get(identity)

        if isinstance(cached, dict):
            age = now - cached.get("time", 0)
            ttl = (
                SUCCESS_CACHE_TTL
                if cached.get("status") == "alive"
                else FAIL_CACHE_TTL
            )

            if age < ttl:
                status = cached.get("status", "unknown")
                latency = float(cached.get("latency", 999999))

                if status == "dead":
                    return None

                channel.healthy = status == "alive"
                channel.latency = latency
                return channel

        async with semaphore:
            status, latency = await simple_probe(session, channel)

        cache[identity] = {
            "time": now,
            "status": status,
            "latency": latency,
        }

        if status == "dead":
            return None

        channel.healthy = status == "alive"
        channel.latency = latency

        return channel

    results = await asyncio.gather(
        *(check(channel) for channel in channels)
    )

    save_cache(cache)

    return [x for x in results if x is not None]


# ============================================================
# DEDUPLICATION / SELECTION
# ============================================================

def merge_same_url(channels: list[Channel]) -> list[Channel]:
    """
    Chỉ gộp URL giống hệt nhau.
    URL khác query string luôn được giữ riêng.
    """
    result: dict[str, Channel] = {}

    for channel in channels:
        ident = url_key(channel.url)

        if ident not in result:
            result[ident] = channel
            continue

        old = result[ident]

        old_priority = SOURCES.get(old.source, {}).get("priority", 99)
        new_priority = SOURCES.get(channel.source, {}).get("priority", 99)

        if new_priority < old_priority:
            winner, other = channel, old
        else:
            winner, other = old, channel

        winner.tvg_id = winner.tvg_id or other.tvg_id
        winner.logo = winner.logo or other.logo

        if not winner.name:
            winner.name = other.name

        for key_name, value in other.attributes.items():
            winner.attributes.setdefault(key_name, value)

        for option in other.options:
            if option not in winner.options:
                winner.options.append(option)

        result[ident] = winner

    return list(result.values())


def channel_identity(channel: Channel) -> str:
    if channel.tvg_id:
        return "id:" + epg_key(channel.tvg_id)

    return "name:" + normalize(channel.name)


def rank_channel(channel: Channel) -> tuple:
    source_priority = SOURCES.get(
        channel.source, {}
    ).get("priority", 99)

    return (
        -channel.quality,
        0 if is_ott(channel.url) else 1,
        0 if channel.healthy else 1,
        channel.latency,
        source_priority,
    )


def select_best(channels: list[Channel]) -> list[Channel]:
    groups: dict[str, list[Channel]] = {}

    for channel in channels:
        groups.setdefault(
            channel_identity(channel), []
        ).append(channel)

    selected = []

    for candidates in groups.values():
        candidates.sort(key=rank_channel)
        selected.append(candidates[0])

    return selected


# ============================================================
# OUTPUT
# ============================================================

def safe_attribute(value: str) -> str:
    return clean(value).replace('"', "'")


def build_extinf(channel: Channel) -> str:
    attrs = dict(channel.attributes)

    # Cập nhật các trường chuẩn, giữ lại catchup và metadata khác.
    attrs["tvg-id"] = channel.tvg_id
    attrs["tvg-name"] = channel.name

    if channel.logo:
        attrs["tvg-logo"] = channel.logo
    else:
        attrs.pop("tvg-logo", None)

    attrs["group-title"] = GROUP_LABELS[channel.group]

    # Tránh ghi lặp các thuộc tính không có giá trị.
    rendered = []

    for key_name, value in attrs.items():
        if value is None:
            continue

        rendered.append(
            f'{key_name}="{safe_attribute(str(value))}"'
        )

    return (
        f'#EXTINF:-1 {" ".join(rendered)},'
        f'{safe_attribute(channel.name)}'
    )


def sort_channels(channels: list[Channel]) -> list[Channel]:
    group_order = {
        group: index
        for index, group in enumerate(GROUP_ORDER)
    }

    return sorted(
        channels,
        key=lambda channel: (
            group_order.get(channel.group, len(GROUP_ORDER)),
            natural_key(channel.name),
        ),
    )


def write_playlist(channels: list[Channel]):
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)

    epg_urls = list(dict.fromkeys(
        url for url in EPG_XML_URLS if valid_url(url)
    ))

    header = "#EXTM3U"

    if epg_urls:
        header += (
            f' url-tvg="{safe_attribute(",".join(epg_urls))}"'
        )

    lines = [
        header,
        "# Updated: " + datetime.now().astimezone().strftime(
            "%Y-%m-%d %H:%M:%S"
        ),
    ]

    for channel in sort_channels(channels):
        lines.append(build_extinf(channel))

        for option in channel.options:
            if option.startswith((
                "#EXTVLCOPT:",
                "#KODIPROP:",
                "#EXTHTTP:",
            )):
                lines.append(option)

        lines.append(channel.url)

    temp = OUTPUT.with_suffix(OUTPUT.suffix + ".tmp")
    temp.write_text(
        "\n".join(lines) + "\n",
        encoding="utf-8",
    )
    temp.replace(OUTPUT)


# ============================================================
# FETCH SOURCES
# ============================================================

async def fetch_source(
    session: aiohttp.ClientSession,
    name: str,
    config: dict,
) -> list[Channel]:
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
            channels = parse_ndl(text, name)
        else:
            channels = parse_m3u(text, name)

        logging.info(
            "%s: thu thập được %d stream",
            name,
            len(channels),
        )

        return channels

    except Exception as exc:
        logging.error("%s: tải nguồn thất bại: %s", name, exc)
        return []


# ============================================================
# MAIN
# ============================================================

async def main():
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

        epg_index = load_epg()

        # Tải ba nguồn song song.
        source_results = await asyncio.gather(*(
            fetch_source(session, name, config)
            for name, config in SOURCES.items()
        ))

        channels = [
            channel
            for source_channels in source_results
            for channel in source_channels
        ]

        logging.info(
            "Tổng stream ban đầu: %d",
            len(channels),
        )

        enrich_epg(channels, epg_index)

        # Chỉ loại URL trùng hoàn toàn.
        channels = merge_same_url(channels)

        logging.info(
            "Sau khi gộp URL trùng: %d",
            len(channels),
        )

        if CHECK_STREAM:
            channels = await check_channels(session, channels)

            logging.info(
                "Stream còn lại sau kiểm tra: %d",
                len(channels),
            )
        else:
            logging.info("Đã tắt kiểm tra stream")

        selected = select_best(channels)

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
        logging.warning("Đã dừng chương trình")
