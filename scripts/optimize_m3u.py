#!/usr/bin/env python3
# -*- coding: utf-8 -*-

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import unicodedata
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import aiohttp


# ============================================================
# CONFIG
# ============================================================

SOURCES = [
    (
        "vietng",
        "https://raw.githubusercontent.com/vietng228/m3u/refs/heads/main/test.m3u",
    ),
    (
        "dltivi",
        "https://raw.githubusercontent.com/DinhLap96/ListTivi/refs/heads/main/ListTiVi/dltivi_v2.ndl",
    ),
    (
        "iptv_org",
        "https://raw.githubusercontent.com/iptv-org/iptv/refs/heads/master/streams/vn.m3u",
    ),
]

OUTPUT_PATH = Path(os.getenv("OUTPUT_PATH", "m3u/listtivi.m3u"))
EPG_JSON_PATH = Path(os.getenv("EPG_JSON_PATH", "m3u/epgiovn.json"))

EPG_XML_URLS = [
    "https://epg.io.vn/epg.xml",
    "https://epg.io.vn/epgc.xml",
    "http://lichphatsong.xyz/schedule/epg.xml",
    "https://lichphatsong.io.vn/epg.xml",
]

USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) "
    "Chrome/131.0.0.0 Safari/537.36"
)

FETCH_TIMEOUT = 30
HEALTH_TIMEOUT = 75
HEALTH_CONNECT_TIMEOUT = 15
HEALTH_READ_TIMEOUT = 35

HEALTH_RETRIES = 2
HEALTH_RETRY_DELAY = 2

MAX_REDIRECTS = 20
CONCURRENCY = 30

GROUP_ORDER = [
    "📺 VTV",
    "📡 HTV",
    "🎬 HTVC",
    "🎞️ SCTV",
    "🎞️ VTVcab ON",
    "⭐ Đặc biệt",
    "🏙️ Địa phương",
]

SOURCE_PRIORITY = {
    "vietng": 1,
    "dltivi": 2,
    "iptv_org": 3,
}

QUALITY_PRIORITY = {
    "4K": 5,
    "2K": 4,
    "FHD": 3,
    "HD": 2,
    "SD": 1,
}


# ============================================================
# DATA
# ============================================================

@dataclass
class Channel:
    name: str
    url: str
    source: str
    attrs: dict[str, str] = field(default_factory=dict)
    options: list[str] = field(default_factory=list)
    group: str = "🏙️ Địa phương"
    order: int = 0

    @property
    def tvg_id(self) -> str:
        return self.attrs.get("tvg-id", "")

    @property
    def logo(self) -> str:
        return self.attrs.get("tvg-logo", "")


# ============================================================
# NORMALIZATION
# ============================================================

def strip_accents(text: str) -> str:
    text = unicodedata.normalize("NFD", text.lower())
    text = "".join(
        char for char in text
        if unicodedata.category(char) != "Mn"
    )
    return text.replace("đ", "d")


def normalize_key(text: str) -> str:
    text = strip_accents(text)
    text = re.sub(r"\b(uhd|4k|2k|fhd|fullhd|hd|sd)\b", "", text)
    return re.sub(r"[^a-z0-9]", "", text)


def canonical_name(name: str) -> str:
    name = re.sub(r"\s+", " ", name).strip()

    aliases = {
        "htv sports": "HTV Thể Thao",
        "htv the thao": "HTV Thể Thao",
        "htvc family": "HTVC Gia Đình",
        "htvc gia dinh": "HTVC Gia Đình",
        "htvc movies": "HTVC Phim",
        "htvc phim": "HTVC Phim",
        "htvc women": "HTVC Phụ Nữ",
        "htvc phu nu": "HTVC Phụ Nữ",
    }

    alias_key = strip_accents(name).lower()
    if alias_key in aliases:
        return aliases[alias_key]

    return name


def is_radio(name: str, attrs: dict[str, str]) -> bool:
    text = strip_accents(
        " ".join([
            name,
            attrs.get("group-title", ""),
            attrs.get("tvg-name", ""),
        ])
    ).lower()

    return bool(
        re.search(r"\b(radio|fm)\b", text)
        or "phat thanh" in text
    )


def get_group(name: str, attrs: dict[str, str]) -> str:
    key = normalize_key(name)
    source_group = strip_accents(
        attrs.get("group-title", "")
    ).lower()

    if any(word in key for word in ("antv", "qpvn", "vietnamtoday")):
        return "⭐ Đặc biệt"

    if "dacbiet" in normalize_key(source_group):
        return "⭐ Đặc biệt"

    if key.startswith("vtv"):
        return "📺 VTV"

    if key.startswith("htvc"):
        return "🎬 HTVC"

    if key.startswith("htv"):
        return "📡 HTV"

    if key.startswith("sctv"):
        return "🎞️ SCTV"

    if key.startswith("on") or "vtvcab" in key:
        return "🎞️ VTVcab ON"

    # Giữ nhóm Địa phương cho các kênh chưa phân loại.
    return "🏙️ Địa phương"


def get_quality(channel: Channel) -> int:
    text = strip_accents(
        f"{channel.name} {channel.url}"
    ).upper()

    if re.search(r"\b(4K|UHD|2160P|3840X2160)\b", text):
        return QUALITY_PRIORITY["4K"]

    if re.search(r"\b(2K|1440P|2560X1440)\b", text):
        return QUALITY_PRIORITY["2K"]

    if re.search(r"\b(FHD|FULLHD|1080P)\b", text):
        return QUALITY_PRIORITY["FHD"]

    if re.search(r"\b(HD|720P)\b", text):
        return QUALITY_PRIORITY["HD"]

    if re.search(r"\b(SD|480P|360P)\b", text):
        return QUALITY_PRIORITY["SD"]

    return 0


# ============================================================
# M3U PARSER
# ============================================================

ATTR_PATTERN = re.compile(
    r'([\w-]+)\s*=\s*"([^"]*)"|([\w-]+)\s*=\s*([^\s,]+)'
)


def parse_attributes(line: str) -> tuple[str, dict[str, str]]:
    if "," not in line:
        return "", {}

    metadata, name = line.split(",", 1)
    attrs: dict[str, str] = {}

    for match in ATTR_PATTERN.finditer(metadata):
        key = match.group(1) or match.group(3)
        value = match.group(2) or match.group(4)
        attrs[key] = value

    return name.strip(), attrs


def parse_m3u(
    content: str,
    source: str,
    start_order: int = 0,
) -> list[Channel]:
    channels: list[Channel] = []

    current_name = ""
    current_attrs: dict[str, str] = {}
    current_options: list[str] = []
    current_group = ""
    order = start_order

    for raw_line in content.splitlines():
        line = raw_line.strip()

        if not line:
            continue

        if line.startswith("#EXTINF:"):
            current_name, current_attrs = parse_attributes(line)
            current_options = []
            current_group = current_attrs.get("group-title", "")
            continue

        if not current_name:
            continue

        if line.startswith("#EXTGRP:"):
            current_group = line.partition(":")[2].strip()
            current_attrs["group-title"] = current_group
            continue

        if line.startswith((
            "#EXTVLCOPT:",
            "#KODIPROP:",
            "#EXTHTTP:",
        )):
            current_options.append(line)
            continue

        if line.startswith("#"):
            continue

        if not line.lower().startswith(("http://", "https://")):
            continue

        # Mỗi URL là một ứng viên độc lập.
        # Không gộp tùy chọn của các ứng viên khác nhau.
        channels.append(
            Channel(
                name=current_name,
                url=line,
                source=source,
                attrs=dict(current_attrs),
                options=list(current_options),
                order=order,
            )
        )

        order += 1

    return channels


# ============================================================
# NDL / JSON PARSER
# ============================================================

def parse_json_channels(
    data: Any,
    source: str,
) -> list[Channel]:
    channels: list[Channel] = []
    order = 0

    def walk(value: Any) -> None:
        nonlocal order

        if isinstance(value, list):
            for item in value:
                walk(item)
            return

        if not isinstance(value, dict):
            return

        name = (
            value.get("name")
            or value.get("channel_name")
            or value.get("title")
        )

        url = (
            value.get("url")
            or value.get("stream_url")
            or value.get("link")
        )

        if (
            isinstance(name, str)
            and isinstance(url, str)
            and url.lower().startswith(("http://", "https://"))
        ):
            attrs = {}

            field_map = {
                "tvg-id": ("tvg-id", "tvg_id", "id"),
                "tvg-name": ("tvg-name", "tvg_name"),
                "tvg-logo": ("tvg-logo", "tvg_logo", "logo"),
                "group-title": ("group-title", "group", "category"),
            }

            for output_key, input_keys in field_map.items():
                for input_key in input_keys:
                    if value.get(input_key):
                        attrs[output_key] = str(value[input_key])
                        break

            channels.append(
                Channel(
                    name=name.strip(),
                    url=url.strip(),
                    source=source,
                    attrs=attrs,
                    order=order,
                )
            )
            order += 1
            return

        for child in value.values():
            if isinstance(child, (dict, list)):
                walk(child)

    walk(data)
    return channels


def parse_ndl(content: str, source: str) -> list[Channel]:
    content = content.lstrip("\ufeff").strip()

    if not content:
        return []

    if "#EXTINF:" in content:
        return parse_m3u(content, source)

    try:
        data = json.loads(content)
        result = parse_json_channels(data, source)

        if result:
            return result
    except (json.JSONDecodeError, TypeError):
        pass

    channels: list[Channel] = []

    for order, line in enumerate(content.splitlines()):
        line = line.strip()

        if not line or line.startswith("#"):
            continue

        # Hỗ trợ dạng tên|URL hoặc tên,URL.
        separator = "|" if "|" in line else ","

        if separator not in line:
            continue

        name, url = line.split(separator, 1)
        name = name.strip()
        url = url.strip()

        if not name or not url.lower().startswith(("http://", "https://")):
            continue

        channels.append(
            Channel(
                name=name,
                url=url,
                source=source,
                order=order,
            )
        )

    return channels


# ============================================================
# EPG JSON - READ ONLY
# ============================================================

def load_epg_index() -> tuple[dict[str, dict[str, str]], dict[str, dict[str, str]]]:
    by_id: dict[str, dict[str, str]] = {}
    by_name: dict[str, dict[str, str]] = {}

    if not EPG_JSON_PATH.exists():
        logging.info("Không tìm thấy EPG JSON: %s", EPG_JSON_PATH)
        return by_id, by_name

    try:
        data = json.loads(
            EPG_JSON_PATH.read_text(encoding="utf-8-sig")
        )
    except (OSError, json.JSONDecodeError) as exc:
        logging.warning("Không đọc được EPG JSON: %s", exc)
        return by_id, by_name

    def walk(value: Any) -> None:
        if isinstance(value, list):
            for item in value:
                walk(item)
            return

        if not isinstance(value, dict):
            return

        name = (
            value.get("name")
            or value.get("channel_name")
            or value.get("display_name")
        )

        tvg_id = (
            value.get("tvg-id")
            or value.get("tvg_id")
            or value.get("id")
            or value.get("channel_id")
        )

        logo = (
            value.get("tvg-logo")
            or value.get("tvg_logo")
            or value.get("logo")
        )

        if name or tvg_id:
            item = {
                "name": str(name or ""),
                "tvg_id": str(tvg_id or ""),
                "logo": str(logo or ""),
            }

            if tvg_id:
                by_id[normalize_key(str(tvg_id))] = item

            if name:
                by_name[normalize_key(str(name))] = item

        for child in value.values():
            if isinstance(child, (dict, list)):
                walk(child)

    walk(data)

    logging.info(
        "Đã đọc EPG JSON: %d ID, %d tên kênh",
        len(by_id),
        len(by_name),
    )

    return by_id, by_name


def enrich_channel(
    channel: Channel,
    epg_by_id: dict[str, dict[str, str]],
    epg_by_name: dict[str, dict[str, str]],
) -> None:
    epg_item = None

    if channel.tvg_id:
        epg_item = epg_by_id.get(normalize_key(channel.tvg_id))

    if not epg_item:
        epg_item = epg_by_name.get(normalize_key(channel.name))

    channel.name = canonical_name(channel.name)

    if not epg_item:
        return

    if epg_item.get("tvg_id"):
        channel.attrs["tvg-id"] = epg_item["tvg_id"]

    if epg_item.get("logo"):
        channel.attrs["tvg-logo"] = epg_item["logo"]

    if epg_item.get("name"):
        channel.attrs["tvg-name"] = epg_item["name"]


# ============================================================
# SOURCE FETCHING
# ============================================================

async def fetch_source(
    session: aiohttp.ClientSession,
    source: str,
    url: str,
) -> list[Channel]:
    try:
        async with session.get(url) as response:
            if response.status != 200:
                logging.warning(
                    "[%s] Tải danh sách thất bại: HTTP %s",
                    source,
                    response.status,
                )
                return []

            content = await response.text()

        if source == "dltivi":
            channels = parse_ndl(content, source)
        else:
            channels = parse_m3u(content, source)

        logging.info(
            "[%s] Đọc được %d ứng viên",
            source,
            len(channels),
        )

        return channels

    except (aiohttp.ClientError, asyncio.TimeoutError) as exc:
        logging.warning("[%s] Không tải được danh sách: %s", source, exc)
        return []


# ============================================================
# HEALTH CHECK
# ============================================================

@dataclass
class HealthResult:
    alive: bool
    status: str
    final_url: str = ""


def is_html_response(
    content_type: str,
    body: bytes,
) -> bool:
    content_type = content_type.lower()

    if "text/html" in content_type:
        return True

    sample = body[:512].lstrip().lower()

    return (
        sample.startswith(b"<!doctype html")
        or sample.startswith(b"<html")
        or sample.startswith(b"<head")
        or sample.startswith(b"<body")
    )


async def check_stream(
    session: aiohttp.ClientSession,
    channel: Channel,
) -> HealthResult:
    headers = {
        "User-Agent": USER_AGENT,
        "Range": "bytes=0-2047",
        "Accept": "*/*",
    }

    timeout = aiohttp.ClientTimeout(
        total=HEALTH_TIMEOUT,
        connect=HEALTH_CONNECT_TIMEOUT,
        sock_read=HEALTH_READ_TIMEOUT,
    )

    for attempt in range(HEALTH_RETRIES + 1):
        try:
            async with session.get(
                channel.url,
                headers=headers,
                allow_redirects=True,
                max_redirects=MAX_REDIRECTS,
                timeout=timeout,
            ) as response:

                status = response.status
                final_url = str(response.url)

                if status in (404, 410):
                    return HealthResult(
                        False,
                        f"HTTP {status}",
                        final_url,
                    )

                # Các lỗi xác thực hoặc giới hạn truy cập không đủ
                # để khẳng định stream đã chết.
                if status in (401, 403, 429):
                    return HealthResult(
                        True,
                        f"HTTP {status} - chưa xác minh",
                        final_url,
                    )

                if status >= 500:
                    if attempt < HEALTH_RETRIES:
                        await asyncio.sleep(
                            HEALTH_RETRY_DELAY * (attempt + 1)
                        )
                        continue

                    return HealthResult(
                        True,
                        f"HTTP {status} - lỗi tạm thời",
                        final_url,
                    )

                if status < 200 or status >= 400:
                    return HealthResult(
                        True,
                        f"HTTP {status} - chưa xác minh",
                        final_url,
                    )

                body = await response.content.read(2048)
                content_type = response.headers.get(
                    "Content-Type", ""
                )

                if is_html_response(content_type, body):
                    return HealthResult(
                        False,
                        "HTML response",
                        final_url,
                    )

                if status == 204 or not body:
                    return HealthResult(
                        True,
                        f"HTTP {status} - chưa xác minh nội dung",
                        final_url,
                    )

                return HealthResult(
                    True,
                    f"HTTP {status}",
                    final_url,
                )

        except aiohttp.TooManyRedirects:
            return HealthResult(
                False,
                "Redirect vượt giới hạn",
            )

        except asyncio.TimeoutError:
            if attempt < HEALTH_RETRIES:
                await asyncio.sleep(
                    HEALTH_RETRY_DELAY * (attempt + 1)
                )
                continue

            # Timeout không đồng nghĩa stream đã chết.
            return HealthResult(
                True,
                "Timeout - giữ lại, chưa xác minh",
            )

        except aiohttp.ClientResponseError as exc:
            if exc.status in (404, 410):
                return HealthResult(
                    False,
                    f"HTTP {exc.status}",
                )

            return HealthResult(
                True,
                f"HTTP {exc.status} - chưa xác minh",
            )

        except aiohttp.ClientError as exc:
            if attempt < HEALTH_RETRIES:
                await asyncio.sleep(
                    HEALTH_RETRY_DELAY * (attempt + 1)
                )
                continue

            # Lỗi kết nối không đủ bằng chứng để loại bỏ stream.
            return HealthResult(
                True,
                f"Network error - giữ lại: {type(exc).__name__}",
            )

    return HealthResult(True, "Chưa xác minh")


# ============================================================
# CHANNEL IDENTITY AND CANDIDATES
# ============================================================

def channel_identity(channel: Channel) -> str:
    # Ưu tiên tên chuẩn hóa để tránh VTV1 bị tách thành nhiều kênh
    # chỉ vì nguồn cung cấp tvg-id khác nhau.
    return normalize_key(canonical_name(channel.name))


def deduplicate_candidates(
    channels: list[Channel],
) -> dict[str, list[Channel]]:
    grouped: dict[str, list[Channel]] = {}

    seen: set[tuple[str, str]] = set()

    for channel in channels:
        channel.name = canonical_name(channel.name)

        if not channel.name or is_radio(channel.name, channel.attrs):
            continue

        if not channel.url.lower().startswith(("http://", "https://")):
            continue

        identity = channel_identity(channel)

        if not identity:
            continue

        # Không bỏ query string: vid, token, signature... có thể
        # xác định một stream khác.
        candidate_key = (identity, channel.url)

        if candidate_key in seen:
            continue

        seen.add(candidate_key)

        channel.group = get_group(channel.name, channel.attrs)
        grouped.setdefault(identity, []).append(channel)

    return grouped


# ============================================================
# STREAM SELECTION
# ============================================================

def candidate_sort_key(channel: Channel) -> tuple[int, int]:
    return (
        -get_quality(channel),
        channel.order,
    )


async def select_stream(
    session: aiohttp.ClientSession,
    name: str,
    candidates: list[Channel],
    semaphore: asyncio.Semaphore,
) -> Channel | None:
    by_source: dict[str, list[Channel]] = {}

    for candidate in candidates:
        by_source.setdefault(candidate.source, []).append(candidate)

    # Chỉ fallback khi các ứng viên của nguồn ưu tiên đã được
    # xác định là chết. Không chuyển nguồn chỉ vì khác tvg-id.
    for source, _ in SOURCES:
        source_candidates = by_source.get(source, [])

        if not source_candidates:
            continue

        source_candidates.sort(key=candidate_sort_key)

        async def run_check(
            candidate: Channel,
        ) -> tuple[Channel, HealthResult]:
            async with semaphore:
                result = await check_stream(session, candidate)
                return candidate, result

        results = await asyncio.gather(
            *(run_check(candidate) for candidate in source_candidates)
        )

        alive_candidates: list[Channel] = []

        for candidate, result in results:
            host = urlsplit(candidate.url).hostname or "unknown"

            logging.info(
                "[%s] %s | %s | %s",
                source,
                name,
                result.status,
                host,
            )

            if result.alive:
                alive_candidates.append(candidate)

        if alive_candidates:
            selected = min(
                alive_candidates,
                key=candidate_sort_key,
            )

            logging.info(
                "Chọn %s từ %s",
                name,
                source,
            )

            return selected

        logging.warning(
            "%s: các stream từ %s đều không sử dụng được, fallback",
            name,
            source,
        )

    logging.error("Không tìm được stream cho %s", name)
    return None


# ============================================================
# M3U OUTPUT
# ============================================================

def clean_options(options: list[str]) -> list[str]:
    result: list[str] = []
    seen: set[str] = set()
    user_agent: str | None = None

    for option in options:
        if not option.startswith("#"):
            continue

        if option.startswith("#EXTVLCOPT:"):
            key, separator, value = option.partition("=")

            if separator and key.lower().endswith("http-user-agent"):
                # Một stream chỉ xuất một User-Agent.
                # Nếu nguồn có nhiều UA, dùng dòng cuối cùng của
                # chính ứng viên đó, không lấy UA từ nguồn khác.
                user_agent = option
                continue

        if option not in seen:
            seen.add(option)
            result.append(option)

    if user_agent:
        result.append(user_agent)

    return result


def quote_attr(value: str) -> str:
    return value.replace("&", "&amp;").replace('"', "&quot;")


def build_extinf(channel: Channel) -> str:
    attrs = dict(channel.attrs)

    attrs["tvg-name"] = channel.name
    attrs["group-title"] = channel.group

    ordered_keys = [
        "tvg-id",
        "tvg-name",
        "tvg-logo",
        "group-title",
    ]

    output_attrs = []

    for key in ordered_keys:
        value = attrs.pop(key, None)

        if value is not None:
            output_attrs.append(
                f'{key}="{quote_attr(value)}"'
            )

    for key, value in attrs.items():
        output_attrs.append(
            f'{key}="{quote_attr(value)}"'
        )

    suffix = " ".join(output_attrs)

    return f"#EXTINF:-1 {suffix},{channel.name}"


def write_m3u(channels: list[Channel]) -> None:
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)

    header = (
        '#EXTM3U url-tvg="'
        + ",".join(EPG_XML_URLS)
        + '"'
    )

    lines = [header]

    group_index = {
        group: index
        for index, group in enumerate(GROUP_ORDER)
    }

    channels.sort(
        key=lambda channel: (
            group_index.get(channel.group, 999),
            normalize_key(channel.name),
        )
    )

    for channel in channels:
        lines.append(build_extinf(channel))
        lines.extend(clean_options(channel.options))
        lines.append(channel.url)

    temporary_path = OUTPUT_PATH.with_suffix(
        OUTPUT_PATH.suffix + ".tmp"
    )

    temporary_path.write_text(
        "\n".join(lines) + "\n",
        encoding="utf-8",
    )

    temporary_path.replace(OUTPUT_PATH)


# ============================================================
# MAIN
# ============================================================

async def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(message)s",
        datefmt="%H:%M:%S",
    )

    fetch_timeout = aiohttp.ClientTimeout(
        total=FETCH_TIMEOUT,
    )

    connector = aiohttp.TCPConnector(
        limit=CONCURRENCY,
        ttl_dns_cache=300,
    )

    headers = {
        "User-Agent": USER_AGENT,
    }

    async with aiohttp.ClientSession(
        timeout=fetch_timeout,
        connector=connector,
        headers=headers,
    ) as session:

        # 1. Đọc các nguồn đồng thời.
        source_results = await asyncio.gather(
            *(
                fetch_source(session, source, url)
                for source, url in SOURCES
            )
        )

        all_channels = [
            channel
            for source_channels in source_results
            for channel in source_channels
        ]

        logging.info(
            "Tổng số ứng viên từ các nguồn: %d",
            len(all_channels),
        )

        if not all_channels:
            logging.error("Không tải được dữ liệu từ bất kỳ nguồn nào.")
            return

        # 2. Đọc EPG JSON cục bộ, không tải hoặc cập nhật JSON.
        epg_by_id, epg_by_name = load_epg_index()

        for channel in all_channels:
            enrich_channel(
                channel,
                epg_by_id,
                epg_by_name,
            )

        # 3. Chuẩn hóa và gom các ứng viên theo kênh.
        grouped = deduplicate_candidates(all_channels)

        logging.info(
            "Số kênh sau chuẩn hóa: %d",
            len(grouped),
        )

        # 4. Health check và chọn stream theo thứ tự nguồn.
        semaphore = asyncio.Semaphore(CONCURRENCY)

        selected_results = await asyncio.gather(
            *(
                select_stream(
                    session,
                    candidates[0].name,
                    candidates,
                    semaphore,
                )
                for candidates in grouped.values()
            )
        )

        selected_channels = [
            channel
            for channel in selected_results
            if channel is not None
        ]

        # 5. Xuất M3U.
        write_m3u(selected_channels)

        logging.info("=" * 55)
        logging.info("Hoàn tất cập nhật IPTV")
        logging.info("Số kênh đầu ra: %d", len(selected_channels))
        logging.info("File: %s", OUTPUT_PATH)
        logging.info("=" * 55)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nĐã dừng cập nhật.")
