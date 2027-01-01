#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Vietnamese IPTV M3U optimizer."""

from __future__ import annotations

import argparse
import hashlib
import ipaddress
import logging
import re
import sys
import threading
import time
import unicodedata
import xml.etree.ElementTree as ET

from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Optional
from urllib.parse import urljoin, urlsplit, urlunsplit

import requests
import yaml


LOG = logging.getLogger("iptv_optimizer")

DEFAULT_OUTPUT = Path("m3u/listtivi.m3u")
DEFAULT_MAPPING = Path("m3u/canonical_channels.yml")

SOURCE_URLS = {
    "vietng228": (
        "https://raw.githubusercontent.com/"
        "vietng228/m3u/refs/heads/main/test.m3u"
    ),
    "dltivi": (
        "https://raw.githubusercontent.com/"
        "DinhLap96/ListTivi/refs/heads/main/ListTiVi/dltivi_v2.ndl"
    ),
    "iptv-org": (
        "https://raw.githubusercontent.com/"
        "iptv-org/iptv/refs/heads/master/streams/vn.m3u"
    ),
}

IPTV_ORG_CHANNELS_API_URL = "https://iptv-org.github.io/api/channels.json"

HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; VietnameseIPTVOptimizer/2.0)",
    "Accept": "*/*",
}

FETCH_TIMEOUT = (15, 45)
HEALTH_TIMEOUT = (5, 10)
HEALTH_WORKERS = 8
MAX_CHECK_BYTES = 512 * 1024
MAX_REDIRECTS = 5
MAX_PROXY_ATTEMPTS = 3

BLOCKED_HOSTS = frozenset({"freem3u.xyz"})

PROXY_SOURCES = {
    "geonode": (
        "https://proxylist.geonode.com/api/proxy-list"
        "?country=VN&protocols=http%2Chttps&limit=100&page=1"
        "&sort_by=lastChecked&sort_type=desc"
    ),
    "proxyscrape": (
        "https://api.proxyscrape.com/v2/?request=getproxies"
        "&protocol=http&timeout=10000&country=VN"
        "&ssl=all&anonymity=all"
    ),
}

PROXY_GEO_URL = "https://ipapi.co/json/"
PROXY_TIMEOUT = (4, 7)
PROXY_WORKERS = 20

FINAL_GROUPS = {
    "VTV": "📺 VTV",
    "HTV": "📺 HTV",
    "SCTV": "📺 SCTV",
    "VTVCAB": "📡 VTVCab",
    "THIET_YEU": "⭐ Thiết yếu",
    "DIA_PHUONG": "🏙️ Địa phương",
}

ALLOWED_GROUPS = frozenset(FINAL_GROUPS.values())

SOURCE_GROUPS = {
    "vtv": "VTV",
    "htv": "HTV",
    "htvc": "HTV",
    "sctv": "SCTV",
    "vtvcab": "VTVCAB",
    "thietyeu": "THIET_YEU",
    "dacbiet": "THIET_YEU",
    "diaphuong": "DIA_PHUONG",
}

LOCAL_KEYWORDS = (
    "hanoi tv", "ha noi tv", "hanoitv", "hai phong", "da nang",
    "can tho", "quang ninh", "hai duong", "bac ninh", "nam dinh",
    "thai nguyen", "nghe an", "ha tinh", "quang binh", "quang tri",
    "thua thien hue", "hue tv", "hue", "binh dinh", "khanh hoa",
    "dak lak", "lam dong", "dong nai", "binh duong", "ba ria",
    "vung tau", "tay ninh", "long an", "tien giang", "ben tre",
    "vinh long", "dong thap", "an giang", "kien giang", "ca mau",
    "soc trang", "bac lieu", "tra vinh", "binh thuan", "phu yen",
    "gia lai", "kon tum", "dak nong", "ninh thuan", "son la",
    "dien bien", "lai chau", "lao cai", "yen bai", "ha giang",
    "cao bang", "bac kan", "tuyen quang", "thai binh", "hung yen",
    "lang son", "ninh binh", "hoa binh", "vinh phuc", "bac giang",
    "quang ngai", "phu tho", "quang nam", "binh phuoc", "sai gon",
    "tp hcm", "ho chi minh", "dai ptth",
)

RADIO_RE = re.compile(
    r"\b(radio|fm|am|vov[a-z0-9]*|phat\s*thanh)\b",
    re.I,
)

UPDATE_GROUP_RE = re.compile(
    r"^\s*update\s+\d{1,2}:\d{2}\b",
    re.I,
)

GAMBLING_NAME_RE = re.compile(r"^\s*blv\b", re.I)

GAMBLING_DOMAINS = (
    "msdht.app",
    "phaohoa.live",
    "phaohoa1.live",
)

GAMBLING_LOGO_MARKERS = (
    "colatv_logo",
    "phaohoa1.live",
)

GAMBLING_KEYWORDS = ("vsbet",)

SOURCE_EXCLUSIONS = {
    "vietng228": {"radio"},
    "dltivi": {"vov"},
}

ATTR_RE = re.compile(r'([A-Za-z0-9_-]+)="([^"]*)"')
UA_RE = re.compile(r'#EXTVLCOPT:\s*http-user-agent\s*=\s*(.+)', re.I)
REFERER_RE = re.compile(r'#EXTVLCOPT:\s*http-referrer\s*=\s*(.+)', re.I)

PROVINCES = (
    "angiang", "bacgiang", "backan", "baclieu", "bacninh",
    "bariavungtau", "bentre", "binhdinh", "binhduong", "binhphuoc",
    "binhthuan", "camau", "cantho", "caobang", "danang", "daklak",
    "daknong", "dienbien", "dongnai", "dongthap", "gialai", "hagiang",
    "hanam", "hanoi", "hatinh", "haiduong", "haiphong", "haugiang",
    "hoabinh", "hungyen", "khanhhoa", "kiengiang", "kontum", "laichau",
    "lamdong", "langson", "laocai", "longan", "namdinh", "nghean",
    "ninhbinh", "ninhthuan", "phutho", "phuyen", "quangbinh",
    "quangnam", "quangngai", "quangninh", "quangtri", "soctrang",
    "sonla", "tayninh", "thaibinh", "thainguyen", "thanhhoa",
    "tiengiang", "travinh", "tuyenquang", "vinhlong", "vinhphuc",
    "yenbai", "hue", "tphcm", "hochiminh", "saigon",
)

PROVINCE_PATTERN = re.compile(
    r"(?<![a-z])("
    + "|".join(
        re.escape(x)
        for x in sorted(PROVINCES, key=len, reverse=True)
    )
    + r")(?![a-z])"
)


def strip_accents(value: str) -> str:
    value = value.replace("Đ", "D").replace("đ", "d")
    return "".join(
        char
        for char in unicodedata.normalize("NFD", value)
        if unicodedata.category(char) != "Mn"
    )


def normalize_text(value: str) -> str:
    value = strip_accents(str(value or "").strip()).lower()
    value = re.sub(r"[_\-./@|]+", " ", value)
    value = re.sub(
        r"\b(uhd|fhd|fullhd|hd|sd|vn|2k|4k|8k|"
        r"240p|360p|480p|576p|720p|1080p|1440p|2160p)\b",
        " ",
        value,
    )
    return re.sub(r"\s+", " ", value).strip()


def compact(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", normalize_text(value))


def natural_key(value: str):
    return [
        int(part) if part.isdigit() else part.lower()
        for part in re.split(r"(\d+)", value or "")
    ]


def province_number(values: Iterable[str]) -> Optional[str]:
    for value in values:
        text = normalize_text(value)
        match = PROVINCE_PATTERN.search(text)

        if not match:
            continue

        tail = text[match.end():]
        number = re.match(
            r"\s*(\d{1,2})(?:\s*(?:hd|uhd))?\b",
            tail,
        )

        return match.group(1) + (number.group(1) if number else "1")

    return None


@dataclass
class M3UEntry:
    source: str
    extinf: str
    url: str
    extra_lines: list[str] = field(default_factory=list)
    duration: str = "-1"
    original_name: str = ""
    tvg_id: str = ""
    tvg_name: str = ""
    tvg_logo: str = ""
    group_title: str = ""
    canonical_id: str = ""
    canonical_name: str = ""
    epg_id: str = ""
    canonical_group: str = ""
    stream_status: str = "UNKNOWN"
    stream_quality: int = 0
    stream_reason: str = ""


@dataclass(frozen=True)
class HealthResult:
    status: str
    quality: int = 0
    reason: str = ""


def parse_extinf(line: str) -> dict[str, str]:
    return {
        match.group(1).lower(): match.group(2)
        for match in ATTR_RE.finditer(line)
    }


def parse_m3u(text: str, source: str) -> list[M3UEntry]:
    entries: list[M3UEntry] = []
    current: Optional[str] = None
    extras: list[str] = []

    for raw in text.splitlines():
        line = raw.strip()

        if not line:
            continue

        if line.startswith("#EXTINF:"):
            current = line
            extras = []
            continue

        if current is None:
            continue

        if line.startswith("#"):
            extras.append(line)
            continue

        comma = current.find(",")
        attrs = parse_extinf(current)

        duration = (
            current[len("#EXTINF:"):comma].strip()
            if comma >= 0
            else "-1"
        )

        name = (
            current.split(",", 1)[1].strip()
            if comma >= 0
            else ""
        )

        entries.append(
            M3UEntry(
                source=source,
                extinf=current,
                url=line,
                extra_lines=extras.copy(),
                duration=duration,
                original_name=name,
                tvg_id=attrs.get("tvg-id", ""),
                tvg_name=attrs.get("tvg-name", ""),
                tvg_logo=attrs.get("tvg-logo", ""),
                group_title=attrs.get("group-title", ""),
            )
        )

        current = None
        extras = []

    return entries


def entry_headers(entry: M3UEntry) -> dict[str, str]:
    result = {}

    for line in entry.extra_lines:
        match = UA_RE.match(line)

        if match:
            result["User-Agent"] = match.group(1).strip().strip('"')

        match = REFERER_RE.match(line)

        if match:
            result["Referer"] = match.group(1).strip().strip('"')

    return result


class CanonicalResolver:
    def __init__(self, path: Path):
        self.path = path
        self.channels: dict[str, dict] = {}
        self.exact: dict[str, str] = {}
        self.short: dict[str, str] = {}
        self.ambiguous_exact: set[str] = set()
        self.ambiguous_short: set[str] = set()
        self.vtvcab_numbers: dict[int, str] = {}
        self.province_numbers: dict[str, str] = {}
        self._load()

    def _load(self) -> None:
        if not self.path.is_file():
            raise FileNotFoundError(
                f"Canonical mapping not found: {self.path}"
            )

        with self.path.open("r", encoding="utf-8") as handle:
            data = yaml.safe_load(handle) or {}

        if isinstance(data, dict) and "channels" in data:
            data = data["channels"]

        if not isinstance(data, dict):
            raise ValueError(
                "YAML must be a mapping or contain a 'channels' mapping."
            )

        for raw_id, raw_mapping in data.items():
            cid = str(raw_id).strip()
            mapping = raw_mapping if isinstance(raw_mapping, dict) else {}

            self.channels[cid] = mapping

            aliases = mapping.get("aliases", []) or []
            providers = mapping.get("provider_names", []) or []

            if isinstance(aliases, str):
                aliases = [aliases]

            if isinstance(providers, str):
                providers = [providers]

            names = [*aliases, *providers, cid]

            if mapping.get("name"):
                names.append(str(mapping["name"]))

            for alias in names:
                self._register(str(alias), cid)

            number = mapping.get("vtvcab_number")

            if number is not None:
                try:
                    number = int(number)
                    previous = self.vtvcab_numbers.get(number)

                    if previous and previous != cid:
                        raise ValueError(
                            f"Duplicate vtvcab_number {number}: "
                            f"{previous}, {cid}"
                        )

                    self.vtvcab_numbers[number] = cid

                except (TypeError, ValueError) as exc:
                    if isinstance(exc, ValueError) and "Duplicate" in str(exc):
                        raise

                    LOG.warning(
                        "Invalid vtvcab_number for %s: %r",
                        cid,
                        number,
                    )

        if self.ambiguous_exact or self.ambiguous_short:
            LOG.warning(
                "Ambiguous aliases: exact=%d compact=%d",
                len(self.ambiguous_exact),
                len(self.ambiguous_short),
            )

            for alias in sorted(self.ambiguous_exact):
                LOG.warning("  exact alias collision: %s", alias)

            for alias in sorted(self.ambiguous_short):
                LOG.warning("  compact alias collision: %s", alias)

    def _register(self, alias: str, cid: str) -> None:
        exact = normalize_text(alias)
        short = compact(alias)
        province = province_number([alias])

        if province:
            previous = self.province_numbers.get(province)

            if previous and previous != cid:
                LOG.warning(
                    "Province key collision %s: %s / %s",
                    province,
                    previous,
                    cid,
                )
                self.province_numbers.pop(province, None)

            elif province not in self.province_numbers:
                self.province_numbers[province] = cid

        if exact:
            old = self.exact.get(exact)

            if old and old != cid:
                self.ambiguous_exact.add(exact)
                self.exact.pop(exact, None)

            elif exact not in self.ambiguous_exact:
                self.exact[exact] = cid

        if short:
            old = self.short.get(short)

            if old and old != cid:
                self.ambiguous_short.add(short)
                self.short.pop(short, None)

            elif short not in self.ambiguous_short:
                self.short[short] = cid

    def get(self, cid: str) -> dict:
        return self.channels.get(cid, {})

    @staticmethod
    def _vtvcab_number(value: str) -> Optional[int]:
        text = normalize_text(value)
        match = re.search(r"\bvtv\s*cab\s*(\d+)\b", text)

        if not match:
            match = re.fullmatch(r"vtvcab(\d+)", compact(value))

        return int(match.group(1)) if match else None

    def resolve(self, entry: M3UEntry) -> Optional[str]:
        strong = (
            entry.tvg_id,
            entry.tvg_name,
            entry.original_name,
        )

        for value in strong:
            key = normalize_text(value)

            if key and key not in self.ambiguous_exact and key in self.exact:
                return self.exact[key]

        for value in strong:
            key = compact(value)

            if key and key not in self.ambiguous_short and key in self.short:
                return self.short[key]

        for value in strong:
            number = self._vtvcab_number(value)

            if number is not None and number in self.vtvcab_numbers:
                return self.vtvcab_numbers[number]

        combined = " ".join(str(value or "") for value in strong)
        key = compact(combined)

        for family in ("vtv", "htv", "sctv"):
            match = re.search(rf"{family}(\d+)", key)

            if match:
                candidate = family + match.group(1)

                if candidate in self.channels:
                    return candidate

        province = province_number(strong)

        if province:
            return self.province_numbers.get(province)

        return None


def canonicalize(
    entry: M3UEntry,
    resolver: CanonicalResolver,
) -> None:
    cid = resolver.resolve(entry)

    if cid:
        mapping = resolver.get(cid)

        entry.canonical_id = cid
        entry.canonical_name = str(mapping.get("name") or "").strip()
        entry.epg_id = str(mapping.get("epg_id") or "").strip()
        return

    identity = compact(
        entry.tvg_id
        or entry.tvg_name
        or entry.original_name
        or entry.url
    )

    digest = hashlib.sha1(identity.encode("utf-8")).hexdigest()[:12]
    entry.canonical_id = f"unmapped-{digest}"


def blocked_host(url: str) -> bool:
    try:
        host = (urlsplit(url).hostname or "").lower().rstrip(".")
    except ValueError:
        return True

    return any(
        host == domain or host.endswith("." + domain)
        for domain in BLOCKED_HOSTS
    )


def is_radio(entry: M3UEntry) -> bool:
    text = " ".join(
        (
            entry.group_title,
            entry.tvg_id,
            entry.tvg_name,
            entry.original_name,
        )
    )

    return bool(RADIO_RE.search(normalize_text(text)))


def is_gambling(entry: M3UEntry) -> bool:
    name = normalize_text(entry.original_name or entry.tvg_name)

    identity = compact(
        " ".join(
            (
                entry.tvg_id,
                entry.tvg_name,
                entry.original_name,
            )
        )
    )

    return (
        bool(GAMBLING_NAME_RE.match(name))
        or any(
            marker in (entry.url or "").lower()
            for marker in GAMBLING_DOMAINS
        )
        or any(
            marker in (entry.tvg_logo or "").lower()
            for marker in GAMBLING_LOGO_MARKERS
        )
        or any(keyword in identity for keyword in GAMBLING_KEYWORDS)
    )


def should_remove(entry: M3UEntry) -> bool:
    group = normalize_text(entry.group_title)
    excluded = SOURCE_EXCLUSIONS.get(entry.source, set())

    return (
        blocked_host(entry.url)
        or bool(UPDATE_GROUP_RE.match(group))
        or is_radio(entry)
        or group in excluded
        or is_gambling(entry)
    )


def classify_group(
    entry: M3UEntry,
    mapping: dict,
) -> Optional[str]:
    mapped = str(mapping.get("group") or "").strip().upper()

    if mapped in FINAL_GROUPS:
        return FINAL_GROUPS[mapped]

    provider = normalize_text(str(mapping.get("provider") or ""))

    provider_map = {
        "vtv": "VTV",
        "htv": "HTV",
        "htvc": "HTV",
        "sctv": "SCTV",
        "vtvcab": "VTVCAB",
    }

    if provider in provider_map:
        return FINAL_GROUPS[provider_map[provider]]

    source_group = SOURCE_GROUPS.get(compact(entry.group_title))

    if source_group:
        return FINAL_GROUPS[source_group]

    text = normalize_text(
        " ".join(
            (
                entry.tvg_id,
                entry.tvg_name,
                entry.original_name,
                entry.group_title,
                str(mapping.get("name") or ""),
            )
        )
    )

    packed = compact(text)

    if re.search(r"\bvtv\s*\d+\b", text):
        return FINAL_GROUPS["VTV"]

    if "htvc" in packed or re.search(r"\bhtv\s*\d+\b", text):
        return FINAL_GROUPS["HTV"]

    if re.search(r"\bsctv\s*\d*\b", text):
        return FINAL_GROUPS["SCTV"]

    if "vtvcab" in packed:
        return FINAL_GROUPS["VTVCAB"]

    on_names = (
        "on football", "on sports", "on golf", "on phim viet",
        "on movies", "on cine", "on vie giai tri", "on vie dramas",
        "on echannel", "on style", "on kids", "on bibi", "on info tv",
        "on o2tv", "on life", "on music", "on vfamily", "on trending",
        "on homeshopping",
    )

    if any(name in text for name in on_names):
        return FINAL_GROUPS["VTVCAB"]

    essential = (
        r"\bqpvn\b",
        r"\bquoc phong\b",
        r"\bantv\b",
        r"\ban ninh\b",
        r"\bvietnam\s*today\b",
    )

    if any(re.search(pattern, text) for pattern in essential):
        return FINAL_GROUPS["THIET_YEU"]

    if any(keyword in text for keyword in LOCAL_KEYWORDS):
        return FINAL_GROUPS["DIA_PHUONG"]

    return None


def fetch_proxy_candidates(
    session: requests.Session,
) -> list[str]:
    found: set[str] = set()

    try:
        response = session.get(
            PROXY_SOURCES["geonode"],
            headers=HEADERS,
            timeout=(10, 20),
        )

        response.raise_for_status()

        for item in response.json().get("data", []):
            ip = str(item.get("ip", "")).strip()
            port = str(item.get("port", "")).strip()

            if ip and port:
                found.add(f"{ip}:{port}")

    except (
        requests.RequestException,
        ValueError,
        AttributeError,
    ) as exc:
        LOG.warning("GeoNode proxy source failed: %s", exc)

    try:
        response = session.get(
            PROXY_SOURCES["proxyscrape"],
            headers=HEADERS,
            timeout=(10, 20),
        )

        response.raise_for_status()

        for line in response.text.splitlines():
            line = line.strip()

            if re.fullmatch(r"\d{1,3}(?:\.\d{1,3}){3}:\d{2,5}", line):
                found.add(line)

    except requests.RequestException as exc:
        LOG.warning("ProxyScrape source failed: %s", exc)

    return sorted(found)


def validate_vn_proxy(proxy: str) -> Optional[str]:
    proxy_url = f"http://{proxy}"

    try:
        response = requests.get(
            PROXY_GEO_URL,
            proxies={
                "http": proxy_url,
                "https": proxy_url,
            },
            headers=HEADERS,
            timeout=PROXY_TIMEOUT,
        )

        response.raise_for_status()

        if str(response.json().get("country_code", "")).upper() == "VN":
            return proxy

    except (requests.RequestException, ValueError):
        return None

    return None


def build_vn_proxy_pool(
    session: requests.Session,
) -> list[str]:
    candidates = fetch_proxy_candidates(session)

    LOG.info("Vietnam proxy candidates: %d", len(candidates))

    if not candidates:
        return []

    valid: list[str] = []

    with ThreadPoolExecutor(max_workers=PROXY_WORKERS) as executor:
        futures = [
            executor.submit(validate_vn_proxy, item)
            for item in candidates
        ]

        for future in as_completed(futures):
            try:
                result = future.result()

                if result:
                    valid.append(result)

            except Exception as exc:
                LOG.debug("Proxy validation worker failed: %s", exc)

    LOG.info(
        "Validated Vietnam proxies: %d/%d",
        len(valid),
        len(candidates),
    )

    return valid


class ProxyPool:
    def __init__(self, proxies: list[str]):
        self._proxies = list(dict.fromkeys(proxies))
        self._dead: set[str] = set()
        self._index = 0
        self._lock = threading.Lock()

    def __len__(self) -> int:
        with self._lock:
            return len(self._proxies) - len(self._dead)

    def next(self) -> Optional[str]:
        with self._lock:
            if len(self._dead) >= len(self._proxies):
                return None

            for _ in range(len(self._proxies)):
                proxy = self._proxies[
                    self._index % len(self._proxies)
                ]

                self._index += 1

                if proxy not in self._dead:
                    return proxy

        return None

    def mark_dead(self, proxy: str) -> None:
        with self._lock:
            self._dead.add(proxy)


_thread_local = threading.local()


def worker_session() -> requests.Session:
    session = getattr(_thread_local, "session", None)

    if session is None:
        session = requests.Session()
        session.headers.update(HEADERS)
        _thread_local.session = session

    return session


def validate_stream_url(url: str) -> Optional[str]:
    try:
        parsed = urlsplit(url)
        host = (parsed.hostname or "").lower().rstrip(".")
    except ValueError:
        return "invalid URL"

    if parsed.scheme.lower() not in {"http", "https"} or not host:
        return "unsupported URL scheme or missing host"

    if blocked_host(url):
        return "blocked stream host"

    if host == "localhost" or host.endswith(
        (".localhost", ".local", ".internal")
    ):
        return "non-public host"

    try:
        address = ipaddress.ip_address(host)

        if not address.is_global:
            return "non-public IP address"

    except ValueError:
        pass

    return None


def quality_from_text(value: str) -> int:
    heights = [
        int(match.group(1))
        for match in re.finditer(
            r"(?<!\d)(4320|2160|1440|1080|720|576|480|360)p?(?!\d)",
            value or "",
            re.I,
        )
    ]

    for pattern, height in (
        (r"\b8k\b", 4320),
        (r"\b(uhd|4k)\b", 2160),
        (r"\b2k\b", 1440),
        (r"\b(full\s*hd|fhd)\b", 1080),
        (r"\bhd\b", 720),
        (r"\bsd\b", 576),
    ):
        if re.search(pattern, value or "", re.I):
            heights.append(height)

    return max(heights, default=0)


def inspect_response(
    final_url: str,
    body: bytes,
    content_type: str,
    quality_hint: str,
) -> HealthResult:
    parsed = urlsplit(final_url)
    path = parsed.path.lower()
    media = (content_type or "").lower()
    text = body.decode("utf-8-sig", errors="replace")
    stripped = text.lstrip()
    fallback = quality_from_text(f"{quality_hint} {final_url}")

    is_hls = (
        path.endswith(".m3u8")
        or "mpegurl" in media
        or stripped.startswith("#EXTM3U")
    )

    if is_hls:
        if not stripped.startswith("#EXTM3U"):
            return HealthResult("FAILED", 0, "invalid HLS manifest")

        has_entries = re.search(
            r"^#EXT(?:INF:|-X-(?:STREAM-INF|PART|PRELOAD-HINT):)",
            text,
            re.I | re.M,
        )

        if not has_entries:
            return HealthResult(
                "FAILED",
                0,
                "HLS manifest contains no media entries",
            )

        heights = [
            int(match.group(1))
            for match in re.finditer(
                r"RESOLUTION=\d+x(\d+)",
                text,
                re.I,
            )
        ]

        return HealthResult(
            "HEALTHY",
            max(heights, default=fallback),
            "HLS manifest reachable",
        )

    is_dash = (
        path.endswith(".mpd")
        or "dash+xml" in media
        or stripped.startswith(("<?xml", "<MPD"))
    )

    if is_dash:
        try:
            root = ET.fromstring(body)
        except ET.ParseError:
            return HealthResult("FAILED", 0, "invalid DASH XML")

        if root.tag.rsplit("}", 1)[-1].lower() != "mpd":
            return HealthResult(
                "FAILED",
                0,
                "XML is not a DASH manifest",
            )

        heights = []

        for element in root.iter():
            if element.tag.rsplit("}", 1)[-1].lower() == "representation":
                try:
                    heights.append(
                        int(element.attrib.get("height", "0"))
                    )
                except ValueError:
                    pass

        if not heights:
            return HealthResult(
                "UNKNOWN",
                fallback,
                "DASH manifest has no explicit representation height",
            )

        return HealthResult(
            "HEALTHY",
            max(heights),
            "DASH manifest reachable",
        )

    if "text/html" in media or "application/json" in media:
        return HealthResult(
            "FAILED",
            0,
            "server returned HTML/JSON instead of media",
        )

    if stripped[:256].lower().startswith(
        ("<!doctype html", "<html", '{"error"')
    ):
        return HealthResult(
            "FAILED",
            0,
            "server returned an error document",
        )

    return HealthResult(
        "HEALTHY",
        fallback,
        "stream endpoint reachable",
    )


class ProxyTransportError(Exception):
    pass


def _request_once(
    url: str,
    headers: dict[str, str],
    proxy: Optional[str],
) -> HealthResult:
    current = url

    proxies = (
        None
        if proxy is None
        else {
            "http": f"http://{proxy}",
            "https": f"http://{proxy}",
        }
    )

    try:
        for redirect_index in range(MAX_REDIRECTS + 1):
            response = worker_session().get(
                current,
                headers=headers,
                timeout=HEALTH_TIMEOUT,
                allow_redirects=False,
                stream=True,
                proxies=proxies,
            )

            if response.is_redirect:
                location = response.headers.get("Location")
                response.close()

                if not location:
                    return HealthResult(
                        "UNKNOWN",
                        0,
                        "redirect without Location",
                    )

                current = urljoin(current, location)
                rejection = validate_stream_url(current)

                if rejection:
                    return HealthResult(
                        "FAILED",
                        0,
                        f"redirect rejected: {rejection}",
                    )

                if redirect_index == MAX_REDIRECTS:
                    return HealthResult(
                        "UNKNOWN",
                        0,
                        "too many redirects",
                    )

                continue

            break

        with response:
            status = response.status_code

            if status in (401, 403):
                return HealthResult(
                    "UNKNOWN",
                    0,
                    f"HTTP {status}; may be geo/IP restricted",
                )

            if status in (404, 410):
                return HealthResult("FAILED", 0, f"HTTP {status}")

            if status in (408, 425, 429) or status >= 500:
                return HealthResult(
                    "UNKNOWN",
                    0,
                    f"temporary/server HTTP {status}",
                )

            if not 200 <= status < 300:
                return HealthResult(
                    "UNKNOWN",
                    0,
                    f"HTTP {status}; inconclusive",
                )

            body = bytearray()

            for chunk in response.iter_content(
                chunk_size=64 * 1024
            ):
                if chunk:
                    remaining = MAX_CHECK_BYTES - len(body)
                    body.extend(chunk[:remaining])

                    if len(body) >= MAX_CHECK_BYTES:
                        break

            if not body:
                return HealthResult(
                    "UNKNOWN",
                    0,
                    "empty response body",
                )

            return inspect_response(
                current,
                bytes(body),
                response.headers.get("Content-Type", ""),
                "",
            )

    except requests.exceptions.ProxyError as exc:
        raise ProxyTransportError(str(exc)) from exc

    except requests.exceptions.SSLError as exc:
        return HealthResult(
            "UNKNOWN",
            0,
            f"TLS check inconclusive: {exc}",
        )

    except requests.exceptions.Timeout as exc:
        return HealthResult(
            "UNKNOWN",
            0,
            f"timeout; possible network/geo restriction: {exc}",
        )

    except requests.RequestException as exc:
        return HealthResult(
            "UNKNOWN",
            0,
            f"network check inconclusive: {exc}",
        )


def check_stream(
    url: str,
    headers: Optional[dict[str, str]],
    proxy_pool: Optional[ProxyPool],
    max_proxy_attempts: int = MAX_PROXY_ATTEMPTS,
) -> HealthResult:
    rejection = validate_stream_url(url)

    if rejection:
        return HealthResult("FAILED", 0, rejection)

    request_headers = {
        "User-Agent": (
            (headers or {}).get(
                "User-Agent",
                HEADERS["User-Agent"],
            )
        ),
        "Range": f"bytes=0-{MAX_CHECK_BYTES - 1}",
    }

    if headers and headers.get("Referer"):
        request_headers["Referer"] = headers["Referer"]

    direct = _request_once(url, request_headers, None)

    if direct.status in ("HEALTHY", "FAILED"):
        return direct

    last_proxy_result = direct
    attempted: set[str] = set()

    for _ in range(max_proxy_attempts):
        proxy = proxy_pool.next() if proxy_pool else None

        if not proxy or proxy in attempted:
            break

        attempted.add(proxy)

        try:
            result = _request_once(
                url,
                request_headers,
                proxy,
            )

        except ProxyTransportError as exc:
            proxy_pool.mark_dead(proxy)

            LOG.debug(
                "Discarding failed proxy %s: %s",
                proxy,
                exc,
            )

            continue

        last_proxy_result = result

        if result.status == "HEALTHY":
            return result

        if (
            result.status == "FAILED"
            and direct.reason.startswith("HTTP 404")
        ):
            return result

    if direct.status == "UNKNOWN":
        reasons = [direct.reason]

        if last_proxy_result.reason != direct.reason:
            reasons.append(
                "VN proxy: " + last_proxy_result.reason
            )

        return HealthResult(
            "UNKNOWN",
            0,
            "; ".join(reasons),
        )

    return last_proxy_result


def normalize_url_key(url: str) -> str:
    value = re.sub(r"\s+", "", (url or "").strip())

    try:
        parts = urlsplit(value)

        return urlunsplit(
            (
                parts.scheme.lower(),
                parts.netloc.lower(),
                parts.path,
                parts.query,
                "",
            )
        ).rstrip("?")

    except ValueError:
        return value


def check_streams(
    entries: list[M3UEntry],
    workers: int,
    proxy_pool: Optional[ProxyPool],
) -> None:
    if workers < 1:
        raise ValueError("--check-workers must be at least 1")

    url_headers: dict[str, dict[str, str]] = {}
    urls: dict[str, str] = {}

    for entry in entries:
        key = normalize_url_key(entry.url)

        if not key:
            entry.stream_status = "FAILED"
            entry.stream_reason = "empty stream URL"
            continue

        urls.setdefault(key, entry.url)

        if key not in url_headers:
            url_headers[key] = entry_headers(entry)

    results: dict[str, HealthResult] = {}

    with ThreadPoolExecutor(max_workers=workers) as executor:
        future_map = {
            executor.submit(
                check_stream,
                url,
                url_headers.get(key),
                proxy_pool,
            ): key
            for key, url in urls.items()
        }

        for future in as_completed(future_map):
            key = future_map[future]

            try:
                results[key] = future.result()

            except Exception as exc:
                results[key] = HealthResult(
                    "UNKNOWN",
                    0,
                    f"unexpected check error: {exc}",
                )

    for entry in entries:
        result = results.get(normalize_url_key(entry.url))

        if result is None:
            continue

        entry.stream_status = result.status

        entry.stream_quality = result.quality or quality_from_text(
            " ".join(
                (
                    entry.original_name,
                    entry.tvg_name,
                    entry.tvg_id,
                    entry.url,
                )
            )
        )

        entry.stream_reason = result.reason

    counts = defaultdict(int)

    for result in results.values():
        counts[result.status] += 1

    LOG.info(
        "Health checks: checked=%d healthy=%d failed=%d unknown=%d active_vn_proxies=%d",
        len(results),
        counts["HEALTHY"],
        counts["FAILED"],
        counts["UNKNOWN"],
        len(proxy_pool) if proxy_pool else 0,
    )


def metadata_score(entry: M3UEntry) -> int:
    return (
        5 * bool(entry.tvg_logo)
        + 5 * bool(entry.tvg_id)
        + 5 * bool(entry.tvg_name)
        + 2 * bool(entry.group_title)
        + 3 * bool(entry.extra_lines)
    )


def source_score(entry: M3UEntry) -> int:
    return {
        "dltivi": 3,
        "iptv-org": 2,
        "vietng228": 1,
    }.get(entry.source, 0)


def selection_key(
    entry: M3UEntry,
) -> tuple[int, int, int, int]:
    status_rank = {
        "HEALTHY": 2,
        "UNKNOWN": 1,
        "FAILED": 0,
    }.get(entry.stream_status, 0)

    return (
        status_rank,
        entry.stream_quality,
        metadata_score(entry),
        source_score(entry),
    )


def select_streams(
    entries: list[M3UEntry],
    verbose: bool = False,
) -> list[M3UEntry]:
    grouped: dict[str, list[M3UEntry]] = defaultdict(list)

    for entry in entries:
        if entry.stream_status != "FAILED":
            grouped[entry.canonical_id].append(entry)

    selected: list[M3UEntry] = []

    for cid, candidates in sorted(grouped.items()):
        by_url: dict[str, M3UEntry] = {}

        for entry in candidates:
            key = normalize_url_key(entry.url)

            if not key:
                continue

            old = by_url.get(key)

            if old is None or selection_key(entry) > selection_key(old):
                by_url[key] = entry

        unique = list(by_url.values())

        if not unique:
            continue

        winner = max(unique, key=selection_key)
        selected.append(winner)

        if verbose:
            LOG.info(
                "[select] %s -> %s | %s | q=%d | %s",
                cid,
                winner.original_name,
                winner.source,
                winner.stream_quality,
                winner.stream_status,
            )

            for item in candidates:
                if item is not winner:
                    LOG.info(
                        "  rejected candidate: %s | %s | %s | %s",
                        item.original_name,
                        item.source,
                        item.stream_status,
                        item.stream_reason,
                    )

    return selected


def fetch_iptv_org_logos(
    session: requests.Session,
    resolver: CanonicalResolver,
) -> dict[str, str]:
    response = session.get(
        IPTV_ORG_CHANNELS_API_URL,
        headers=HEADERS,
        timeout=(10, 30),
    )

    response.raise_for_status()
    channels = response.json()

    if not isinstance(channels, list):
        raise ValueError(
            "iptv-org channels API returned invalid data"
        )

    logos: dict[str, str] = {}

    for channel in channels:
        if not isinstance(channel, dict):
            continue

        logo = str(channel.get("logo") or "").strip()

        if not logo:
            continue

        channel_id = str(channel.get("id") or "").strip()
        name = str(channel.get("name") or "").strip()
        aliases = channel.get("alt_names") or []

        if isinstance(aliases, str):
            aliases = [aliases]

        if not isinstance(aliases, list):
            aliases = []

        for alias in [channel_id, name, *map(str, aliases)]:
            probe = M3UEntry(
                source="iptv-org-api",
                extinf="",
                url="",
                original_name=alias,
                tvg_id=channel_id if alias == channel_id else "",
                tvg_name=name if alias == name else "",
            )

            cid = resolver.resolve(probe)

            if cid:
                logos.setdefault(cid, logo)
                break

    return logos


def build_logo_map(
    entries: list[M3UEntry],
    resolver: CanonicalResolver,
    api_logos: dict[str, str],
) -> dict[str, str]:
    """Build logo map using the configured source priority."""

    result: dict[str, str] = {}

    # Priority 1: dltivi playlist.
    for entry in entries:
        logo = str(entry.tvg_logo or "").strip()

        if entry.source == "dltivi" and logo:
            result.setdefault(entry.canonical_id, logo)

    # Priority 2: tvg-logo from all other M3U playlists.
    for entry in entries:
        logo = str(entry.tvg_logo or "").strip()

        if entry.source != "dltivi" and logo:
            result.setdefault(entry.canonical_id, logo)

    # Priority 3: canonical_channels.yml.
    for cid, mapping in resolver.channels.items():
        logo = str(mapping.get("logo") or "").strip()

        if logo:
            result.setdefault(cid, logo)

    # Priority 4: iptv-org Channels API.
    for cid, logo in api_logos.items():
        logo = str(logo or "").strip()

        if logo:
            result.setdefault(cid, logo)

    return result


def upsert_attr(
    line: str,
    attr: str,
    value: str,
) -> str:
    pattern = re.compile(
        rf'({re.escape(attr)}=")[^"]*(")',
        re.I,
    )

    if pattern.search(line):
        return pattern.sub(
            lambda match: match.group(1) + value + match.group(2),
            line,
            count=1,
        )

    comma = line.find(",")

    if comma < 0:
        return line

    return (
        line[:comma]
        + f' {attr}="{value}"'
        + line[comma:]
    )


def prepare_output_entry(
    entry: M3UEntry,
    resolver: CanonicalResolver,
    logos: dict[str, str],
) -> bool:
    mapping = resolver.get(entry.canonical_id)

    name = (
        entry.canonical_name
        or str(mapping.get("name") or "").strip()
        or entry.tvg_name
        or entry.original_name
        or entry.tvg_id
        or entry.canonical_id
    )

    name = re.sub(r"\s+", " ", name).strip()

    group = classify_group(entry, mapping)

    if group not in ALLOWED_GROUPS:
        return False

    entry.canonical_group = group

    epg_id = (
        entry.epg_id
        or str(mapping.get("epg_id") or "").strip()
        or entry.tvg_id
    )

    # The logo map already contains the complete priority order.
    logo = logos.get(entry.canonical_id, "")

    line = entry.extinf

    line = upsert_attr(
        line,
        "tvg-id",
        str(epg_id or ""),
    )

    line = upsert_attr(
        line,
        "tvg-name",
        name,
    )

    line = upsert_attr(
        line,
        "group-title",
        group,
    )

    if logo:
        line = upsert_attr(
            line,
            "tvg-logo",
            str(logo),
        )

    if "," in line:
        line = line.split(",", 1)[0] + "," + name

    entry.extinf = line
    entry.canonical_name = name

    return True


def render_m3u(entries: list[M3UEntry]) -> str:
    lines = [
        '#EXTM3U url-tvg="https://lichphatsong.io.vn/epg.xml"'
    ]

    for entry in entries:
        lines.extend(
            (
                entry.extinf,
                *entry.extra_lines,
                entry.url,
            )
        )

    return "\n".join(lines) + "\n"


def sort_entries(
    entries: list[M3UEntry],
) -> list[M3UEntry]:
    group_order = {
        FINAL_GROUPS["VTV"]: 10,
        FINAL_GROUPS["HTV"]: 20,
        FINAL_GROUPS["SCTV"]: 30,
        FINAL_GROUPS["VTVCAB"]: 40,
        FINAL_GROUPS["THIET_YEU"]: 50,
        FINAL_GROUPS["DIA_PHUONG"]: 60,
    }

    return sorted(
        entries,
        key=lambda entry: (
            group_order.get(entry.canonical_group, 999),
            natural_key(
                entry.canonical_name or entry.original_name
            ),
            entry.canonical_id,
        ),
    )


def validate_output(entries: list[M3UEntry]) -> None:
    if not entries:
        raise RuntimeError(
            "No valid Vietnamese TV channels; existing playlist was not changed."
        )

    ids = [
        entry.canonical_id
        for entry in entries
    ]

    if len(ids) != len(set(ids)):
        raise RuntimeError(
            "Duplicate canonical IDs remain after selection."
        )

    for entry in entries:
        if entry.canonical_group not in ALLOWED_GROUPS:
            raise RuntimeError(
                f"Invalid output group: {entry.canonical_group!r}"
            )

        if not entry.url or validate_stream_url(entry.url):
            raise RuntimeError(
                f"Invalid output URL for {entry.canonical_id}: {entry.url!r}"
            )

        if blocked_host(entry.url):
            raise RuntimeError(
                f"Blocked host found in output: {entry.url}"
            )


def atomic_write(
    path: Path,
    content: str,
) -> None:
    path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temp = path.with_suffix(
        path.suffix + ".tmp"
    )

    try:
        temp.write_text(
            content,
            encoding="utf-8",
            newline="\n",
        )

        temp.replace(path)

    finally:
        if temp.exists():
            temp.unlink()


def fetch_source(
    session: requests.Session,
    source: str,
    url: str,
    retries: int = 3,
) -> str:
    last_error: Optional[Exception] = None

    for attempt in range(1, retries + 1):
        try:
            response = session.get(
                url,
                headers=HEADERS,
                timeout=FETCH_TIMEOUT,
            )

            response.raise_for_status()

            text = response.content.decode(
                "utf-8-sig",
                errors="replace",
            )

            if "#EXTINF" not in text.upper():
                raise ValueError(
                    "response does not look like an M3U playlist"
                )

            return text

        except (requests.RequestException, ValueError) as exc:
            last_error = exc

            if attempt < retries:
                time.sleep(min(2 ** attempt, 8))

    raise RuntimeError(
        f"Unable to fetch {source}: {last_error}"
    )


def optimize(
    mapping_path: Path,
    output_path: Path,
    check_workers: int = HEALTH_WORKERS,
    use_vn_proxy: bool = True,
    health_check: bool = True,
    dry_run: bool = False,
    verbose: bool = False,
) -> None:
    resolver = CanonicalResolver(mapping_path)

    session = requests.Session()
    session.headers.update(HEADERS)

    adapter = requests.adapters.HTTPAdapter(
        pool_connections=20,
        pool_maxsize=20,
        max_retries=0,
    )

    session.mount("http://", adapter)
    session.mount("https://", adapter)

    entries: list[M3UEntry] = []
    source_successes = 0

    for source, url in SOURCE_URLS.items():
        try:
            parsed = parse_m3u(
                fetch_source(session, source, url),
                source,
            )

            kept = [
                entry
                for entry in parsed
                if not should_remove(entry)
            ]

            entries.extend(kept)
            source_successes += 1

            LOG.info(
                "[%s] fetched=%d kept=%d",
                source,
                len(parsed),
                len(kept),
            )

        except Exception as exc:
            LOG.error(
                "[%s] source failed: %s",
                source,
                exc,
            )

    if not entries or source_successes == 0:
        raise RuntimeError(
            "All M3U sources failed or returned no usable entries."
        )

    LOG.info(
        "Total candidates: %d",
        len(entries),
    )

    eligible: list[M3UEntry] = []
    unmapped = 0

    for entry in entries:
        canonicalize(entry, resolver)

        if entry.canonical_id.startswith("unmapped-"):
            unmapped += 1

        entry.canonical_group = (
            classify_group(
                entry,
                resolver.get(entry.canonical_id),
            )
            or ""
        )

        if entry.canonical_group in ALLOWED_GROUPS:
            eligible.append(entry)

    LOG.info(
        "Canonical candidates=%d eligible=%d unmapped=%d",
        len(entries),
        len(eligible),
        unmapped,
    )

    if not eligible:
        raise RuntimeError(
            "No entries matched the configured domestic TV groups."
        )

    # Fetch API logos as the final fallback.
    api_logos: dict[str, str] = {}

    try:
        api_logos = fetch_iptv_org_logos(
            session,
            resolver,
        )

    except (requests.RequestException, ValueError) as exc:
        LOG.warning(
            "iptv-org logo API unavailable: %s",
            exc,
        )

    # Logo priority:
    # dltivi -> other M3U sources -> canonical YAML -> iptv-org API.
    logos = build_logo_map(
        entries=entries,
        resolver=resolver,
        api_logos=api_logos,
    )

    LOG.info(
        "Logo mapping: channels=%d",
        len(logos),
    )

    proxy_pool = None

    if use_vn_proxy and health_check:
        try:
            proxies = build_vn_proxy_pool(session)

            if proxies:
                proxy_pool = ProxyPool(proxies)

        except Exception as exc:
            LOG.warning(
                "Vietnam proxy pool unavailable; direct checks only: %s",
                exc,
            )

    if health_check:
        check_streams(
            eligible,
            check_workers,
            proxy_pool,
        )

    else:
        for entry in eligible:
            entry.stream_status = "UNKNOWN"
            entry.stream_reason = "health check disabled"

    selected = select_streams(
        eligible,
        verbose=verbose,
    )

    final_entries = [
        entry
        for entry in selected
        if prepare_output_entry(
            entry,
            resolver,
            logos,
        )
    ]

    final_entries = sort_entries(final_entries)

    validate_output(final_entries)

    content = render_m3u(final_entries)

    if dry_run:
        LOG.info(
            "Dry run: validated %d channels; output not written.",
            len(final_entries),
        )

    else:
        atomic_write(
            output_path,
            content,
        )

        LOG.info(
            "Written: %s",
            output_path,
        )

    counts = defaultdict(int)
    statuses = defaultdict(int)

    for entry in final_entries:
        counts[entry.canonical_group] += 1
        statuses[entry.stream_status] += 1

    LOG.info(
        "Final channels: %d",
        len(final_entries),
    )

    for group in (
        FINAL_GROUPS["VTV"],
        FINAL_GROUPS["HTV"],
        FINAL_GROUPS["SCTV"],
        FINAL_GROUPS["VTVCAB"],
        FINAL_GROUPS["THIET_YEU"],
        FINAL_GROUPS["DIA_PHUONG"],
    ):
        if counts[group]:
            LOG.info(
                "  %s: %d",
                group,
                counts[group],
            )

    LOG.info(
        "Final health status: healthy=%d unknown=%d failed=%d",
        statuses["HEALTHY"],
        statuses["UNKNOWN"],
        statuses["FAILED"],
    )

    if statuses["UNKNOWN"]:
        LOG.warning(
            "%d selected stream(s) are UNKNOWN, not confirmed dead. "
            "They were retained to avoid false removal of geo-restricted streams.",
            statuses["UNKNOWN"],
        )


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Build an optimized Vietnamese domestic TV M3U playlist."
        )
    )

    parser.add_argument(
        "--mapping",
        default=str(DEFAULT_MAPPING),
    )

    parser.add_argument(
        "--output",
        default=str(DEFAULT_OUTPUT),
    )

    parser.add_argument(
        "--check-workers",
        type=int,
        default=HEALTH_WORKERS,
    )

    parser.add_argument(
        "--no-vn-proxy",
        action="store_true",
    )

    parser.add_argument(
        "--no-health-check",
        action="store_true",
    )

    parser.add_argument(
        "--dry-run",
        action="store_true",
    )

    parser.add_argument(
        "--verbose",
        action="store_true",
    )

    parser.add_argument(
        "--debug",
        action="store_true",
    )

    return parser.parse_args()


def main() -> int:
    args = parse_args()

    logging.basicConfig(
        level=(
            logging.DEBUG
            if args.debug
            else logging.INFO
        ),
        format="%(asctime)s %(levelname)s %(message)s",
        datefmt="%H:%M:%S",
    )

    try:
        optimize(
            mapping_path=Path(args.mapping),
            output_path=Path(args.output),
            check_workers=args.check_workers,
            use_vn_proxy=not args.no_vn_proxy,
            health_check=not args.no_health_check,
            dry_run=args.dry_run,
            verbose=args.verbose,
        )

        return 0

    except KeyboardInterrupt:
        LOG.error("Interrupted.")
        return 130

    except Exception as exc:
        LOG.exception(
            "Optimizer failed: %s",
            exc,
        )

        print(
            f"::error title=Optimizer failed::{str(exc).replace(chr(10), ' ')}"
        )

        return 1


if __name__ == "__main__":
    raise SystemExit(main())
