#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""Vietnamese IPTV M3U optimizer.

Pipeline:
  fetch -> parse -> filter -> canonicalize -> health check (optionally via
  validated Vietnam proxies) -> deduplicate/select stream
  -> classify domestic group -> render
"""

from __future__ import annotations

import argparse
import hashlib
import ipaddress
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
from typing import Dict, Iterable, List, Optional, Tuple
from urllib.parse import urljoin, urlsplit

import requests
import yaml


# ---------------------------------------------------------------------
# CONFIG
# ---------------------------------------------------------------------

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

COMMON_HEADERS = {
    "User-Agent": "Mozilla/5.0 (compatible; VietnameseIPTVOptimizer/1.0)",
    "Accept": "*/*",
    "Connection": "keep-alive",
}

STREAM_CHECK_WORKERS = 8
STREAM_CHECK_TIMEOUT = (5, 10)
MAX_STREAM_CHECK_BYTES = 512 * 1024
MAX_STREAM_REDIRECTS = 5

BLOCKED_STREAM_HOSTS = frozenset({"freem3u.xyz"})

# HTVC đã được gộp vào HTV.
# Không còn nhóm HTVC riêng.
FINAL_GROUPS = {
    "VTV": "📺 VTV",
    "HTV": "📺 HTV",
    "SCTV": "📺 SCTV",
    "VTVCAB": "📡 VTVCab",
    "THIET_YEU": "⭐ Thiết yếu",
    "DIA_PHUONG": "🏙️ Địa phương",
}

ALLOWED_FINAL_GROUPS = frozenset(FINAL_GROUPS.values())

GROUP_ORDER = {
    FINAL_GROUPS["VTV"]: 10,
    FINAL_GROUPS["HTV"]: 20,
    FINAL_GROUPS["SCTV"]: 30,
    FINAL_GROUPS["VTVCAB"]: 40,
    FINAL_GROUPS["THIET_YEU"]: 50,
    FINAL_GROUPS["DIA_PHUONG"]: 60,
}

UPDATE_GROUP_RE = re.compile(r"^\s*update\s+\d{1,2}:\d{2}\b", re.I)

RADIO_RE = re.compile(
    r"\b(radio|fm|am|vov[a-z0-9]*|phat\s*thanh)\b",
    re.I,
)

SOURCE_EXCLUSIONS = {
    "vietng228": {"radio"},
    "dltivi": {"vov"},
}

GAMBLING_NAME_RE = re.compile(r"^\s*blv\b", re.I)
GAMBLING_DOMAINS = ("msdht.app", "phaohoa.live", "phaohoa1.live")
GAMBLING_LOGO_MARKERS = ("colatv_logo", "phaohoa1.live")
GAMBLING_KEYWORDS = ("vsbet",)

EXTVLCOPT_UA_RE = re.compile(
    r'#EXTVLCOPT:\s*http-user-agent\s*=\s*(.+)', re.I
)

EXTVLCOPT_REFERRER_RE = re.compile(
    r'#EXTVLCOPT:\s*http-referrer\s*=\s*(.+)', re.I
)

LOCAL_PROVINCE_SLUGS = (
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

PROVINCE_RE = re.compile(
    "|".join(sorted(LOCAL_PROVINCE_SLUGS, key=len, reverse=True))
)

NUMBER_RE = re.compile(r"\d{1,2}")

# Vietnam proxy pool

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

PROXY_GEO_CHECK_URL = "https://ipapi.co/json/"
PROXY_VALIDATE_TIMEOUT = (4, 6)
PROXY_VALIDATE_WORKERS = 20
MAX_PROXY_ATTEMPTS_PER_STREAM = 3


# ---------------------------------------------------------------------
# NORMALIZATION
# ---------------------------------------------------------------------

def strip_accents(value: str) -> str:
    value = value.replace("Đ", "D").replace("đ", "d")
    value = unicodedata.normalize("NFD", value)
    return "".join(
        c for c in value
        if unicodedata.category(c) != "Mn"
    )


def normalize_text(value: str) -> str:
    if not value:
        return ""

    value = str(value).strip()
    value = re.sub(r"[_\-./@|]", " ", value)
    value = strip_accents(value).lower()

    value = re.sub(
        r"(?i)([a-z0-9])(uhd|fullhd|fhd|hd|sd)\b",
        r"\1 \2",
        value,
    )

    value = re.sub(
        r"\b(uhd|fhd|fullhd|hd|sd|vn|2k|4k|8k|"
        r"240p|360p|480p|576p|720p|1080p|1440p|2160p)\b",
        " ",
        value,
        flags=re.I,
    )

    return re.sub(r"\s+", " ", value).strip()


def compact(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", normalize_text(value))


def detect_province_number(
    values: Iterable[str],
) -> Optional[str]:
    combined = compact(" ".join(x for x in values if x))

    match = PROVINCE_RE.search(combined)
    if not match:
        return None

    number = NUMBER_RE.search(combined)

    return match.group(0) + (
        number.group(0) if number else "1"
    )


def natural_key(value: str):
    return [
        int(part) if part.isdigit() else part.lower()
        for part in re.split(r"(\d+)", value)
    ]


def display_label(entry: "M3UEntry") -> str:
    return (
        entry.canonical_name
        or entry.tvg_name
        or entry.original_name
        or entry.tvg_id
        or entry.canonical_id
    )


# ---------------------------------------------------------------------
# M3U DATA AND PARSING
# ---------------------------------------------------------------------

@dataclass
class M3UEntry:
    source: str
    extinf: str
    url: str
    extra_lines: List[str] = field(default_factory=list)

    duration: str = "-1"
    original_name: str = ""

    tvg_id: str = ""
    tvg_name: str = ""
    tvg_logo: str = ""
    group_title: str = ""

    canonical_id: str = ""
    canonical_name: str = ""
    canonical_group: str = ""

    epg_id: str = ""

    stream_healthy: Optional[bool] = None
    stream_quality: int = 0
    stream_health_reason: str = ""


ATTR_RE = re.compile(r'([A-Za-z0-9_-]+)="([^"]*)"')


def parse_extinf(line: str) -> Dict[str, str]:
    return {
        m.group(1).lower(): m.group(2)
        for m in ATTR_RE.finditer(line)
    }


def parse_m3u(text: str, source: str) -> List[M3UEntry]:
    entries = []
    current_extinf = None
    extra_lines = []

    for raw in text.splitlines():
        line = raw.strip()

        if not line:
            continue

        if line.startswith("#EXTINF:"):
            current_extinf = line
            extra_lines = []
            continue

        if current_extinf is None:
            continue

        if line.startswith("#"):
            extra_lines.append(line)
            continue

        attrs = parse_extinf(current_extinf)

        comma = current_extinf.find(",")

        duration = (
            current_extinf[len("#EXTINF:"):comma].strip()
            if comma >= 0 else "-1"
        )

        display_name = (
            current_extinf.split(",", 1)[1].strip()
            if comma >= 0 else ""
        )

        entries.append(
            M3UEntry(
                source=source,
                extinf=current_extinf,
                url=line,
                extra_lines=list(extra_lines),
                duration=duration,
                original_name=display_name,
                tvg_id=attrs.get("tvg-id", ""),
                tvg_name=attrs.get("tvg-name", ""),
                tvg_logo=attrs.get("tvg-logo", ""),
                group_title=attrs.get("group-title", ""),
            )
        )

        current_extinf = None
        extra_lines = []

    return entries


def extract_extvlcopt_headers(
    extra_lines: List[str],
) -> Dict[str, str]:
    headers = {}

    for line in extra_lines:
        line = line.strip()

        match = EXTVLCOPT_UA_RE.match(line)

        if match:
            headers["User-Agent"] = (
                match.group(1).strip().strip('"')
            )
            continue

        match = EXTVLCOPT_REFERRER_RE.match(line)

        if match:
            headers["Referer"] = (
                match.group(1).strip().strip('"')
            )

    return headers


# ---------------------------------------------------------------------
# CANONICAL CHANNEL MAPPING
# ---------------------------------------------------------------------

class CanonicalResolver:

    def __init__(self, mapping_path: Path):
        self.mapping_path = mapping_path

        self.channels: Dict[str, dict] = {}

        self.alias_exact: Dict[str, str] = {}
        self.alias_compact: Dict[str, str] = {}

        self.ambiguous_exact = set()
        self.ambiguous_compact = set()

        self.vtvcab_number_index: Dict[int, str] = {}
        self.province_number_index: Dict[str, str] = {}
        self.local_auto_index: Dict[str, str] = {}

        self.load()

    def load(self) -> None:
        if not self.mapping_path.exists():
            raise FileNotFoundError(
                f"Canonical mapping not found: {self.mapping_path}"
            )

        with self.mapping_path.open(
            "r", encoding="utf-8"
        ) as file:
            data = yaml.safe_load(file) or {}

        if "channels" in data:
            data = data["channels"]

        if not isinstance(data, dict):
            raise ValueError(
                "canonical_channels.yml must contain "
                "a mapping named 'channels'."
            )

        for raw_id, raw in data.items():
            canonical_id = str(raw_id).strip()

            mapping = raw if isinstance(raw, dict) else {}

            self.channels[canonical_id] = mapping

            aliases = mapping.get("aliases", [])
            provider_names = mapping.get("provider_names", [])

            if isinstance(aliases, str):
                aliases = [aliases]

            if isinstance(provider_names, str):
                provider_names = [provider_names]

            aliases = (
                list(aliases)
                + list(provider_names)
                + [canonical_id]
            )

            if mapping.get("name"):
                aliases.append(str(mapping["name"]))

            for alias in aliases:
                self.register_alias(str(alias), canonical_id)

            number = mapping.get("vtvcab_number")

            if number is not None:
                try:
                    self.vtvcab_number_index[int(number)] = canonical_id
                except (TypeError, ValueError):
                    pass

        if self.ambiguous_exact or self.ambiguous_compact:
            print(
                f"[canonical] CẢNH BÁO: "
                f"{len(self.ambiguous_exact)} alias (exact) và "
                f"{len(self.ambiguous_compact)} alias (compact) "
                f"trùng giữa nhiều canonical_id.",
                file=sys.stderr,
            )

            for key in sorted(self.ambiguous_exact):
                print(
                    f"    exact ambiguous: {key!r}",
                    file=sys.stderr,
                )

            for key in sorted(self.ambiguous_compact):
                print(
                    f"    compact ambiguous: {key!r}",
                    file=sys.stderr,
                )

    def register_alias(
        self,
        alias: str,
        canonical_id: str,
    ) -> None:

        exact = normalize_text(alias)
        short = compact(alias)

        province_key = detect_province_number([alias])

        if province_key:
            self.province_number_index.setdefault(
                province_key,
                canonical_id,
            )

        if exact:
            old = self.alias_exact.get(exact)

            if old is not None and old != canonical_id:
                self.ambiguous_exact.add(exact)

            elif exact not in self.ambiguous_exact:
                self.alias_exact[exact] = canonical_id

        if short:
            old = self.alias_compact.get(short)

            if old is not None and old != canonical_id:
                self.ambiguous_compact.add(short)

            elif short not in self.ambiguous_compact:
                self.alias_compact[short] = canonical_id

    @staticmethod
    def detect_vtvcab_number(
        value: str,
    ) -> Optional[int]:

        normalized = normalize_text(value)

        match = re.search(
            r"\bvtv\s*cab\s*(\d+)\b",
            normalized,
        )

        if not match:
            match = re.fullmatch(
                r"vtvcab(\d+)",
                compact(value),
            )

        return int(match.group(1)) if match else None

    def detect_known_family(
        self,
        values: Iterable[str],
    ) -> Optional[str]:

        for value in values:
            key = compact(value)

            for prefix in ("vtv", "htv", "sctv"):
                match = re.fullmatch(
                    prefix + r"(\d+)(?:hd)?",
                    key,
                )

                if match:
                    candidate = prefix + match.group(1)

                    if candidate in self.channels:
                        return candidate

        return None

    def resolve(
        self,
        entry: M3UEntry,
    ) -> Optional[str]:

        candidates = (
            entry.tvg_id,
            entry.original_name,
            entry.tvg_name,
            entry.group_title,
        )

        for value in candidates:
            key = normalize_text(value)

            if key and key not in self.ambiguous_exact:
                found = self.alias_exact.get(key)

                if found:
                    return found

        for value in candidates:
            key = compact(value)

            if key and key not in self.ambiguous_compact:
                found = self.alias_compact.get(key)

                if found:
                    return found

        for value in candidates:
            number = self.detect_vtvcab_number(value)

            if (
                number is not None
                and number in self.vtvcab_number_index
            ):
                return self.vtvcab_number_index[number]

        family = self.detect_known_family(candidates)

        if family:
            return family

        province_key = detect_province_number(candidates)

        if province_key:
            if province_key in self.province_number_index:
                return self.province_number_index[province_key]

            return self.local_auto_index.setdefault(
                province_key,
                f"local_auto_{province_key}",
            )

        return None

    def get(self, canonical_id: str) -> dict:
        return self.channels.get(canonical_id, {})


def apply_canonical(
    entry: M3UEntry,
    resolver: CanonicalResolver,
) -> None:

    canonical_id = resolver.resolve(entry)

    if canonical_id:
        entry.canonical_id = canonical_id

        mapping = resolver.get(canonical_id)

        entry.canonical_name = str(
            mapping.get("name", "")
        ).strip()

        entry.epg_id = str(
            mapping.get("epg_id", "")
        ).strip()

        return

    identity = compact(
        entry.tvg_id
        or entry.tvg_name
        or entry.original_name
        or entry.url
    )

    digest = hashlib.sha1(
        identity.encode("utf-8")
    ).hexdigest()[:12]

    entry.canonical_id = f"local-{digest}"


def is_unmapped_canonical(canonical_id: str) -> bool:
    return (
        canonical_id.startswith("local-")
        or canonical_id.startswith("local_auto_")
    )


# ---------------------------------------------------------------------
# FILTERING
# ---------------------------------------------------------------------

def is_blocked_stream_host(url: str) -> bool:
    try:
        hostname = (
            urlsplit(url).hostname or ""
        ).lower().rstrip(".")

    except ValueError:
        return True

    return any(
        hostname == domain
        or hostname.endswith("." + domain)
        for domain in BLOCKED_STREAM_HOSTS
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

    return bool(
        RADIO_RE.search(normalize_text(text))
    )


def is_gambling_brand(entry: M3UEntry) -> bool:
    name = normalize_text(
        entry.original_name or entry.tvg_name
    )

    identity = compact(
        " ".join(
            (
                entry.tvg_id,
                entry.tvg_name,
                entry.original_name,
            )
        )
    )

    url = (entry.url or "").lower()
    logo = (entry.tvg_logo or "").lower()

    return (
        bool(GAMBLING_NAME_RE.match(name))
        or any(domain in url for domain in GAMBLING_DOMAINS)
        or any(marker in logo for marker in GAMBLING_LOGO_MARKERS)
        or any(keyword in identity for keyword in GAMBLING_KEYWORDS)
    )


def should_remove(entry: M3UEntry) -> bool:
    group = normalize_text(entry.group_title)

    excluded = SOURCE_EXCLUSIONS.get(
        entry.source,
        set(),
    )

    return (
        is_blocked_stream_host(entry.url)
        or bool(UPDATE_GROUP_RE.match(group))
        or is_radio(entry)
        or group in excluded
        or is_gambling_brand(entry)
    )


# ---------------------------------------------------------------------
# DOMESTIC CHANNEL GROUP CLASSIFICATION
# ---------------------------------------------------------------------

SOURCE_GROUPS = {
    "vtv": "VTV",
    "htv": "HTV",

    # HTVC được chuyển thẳng vào nhóm HTV.
    "htvc": "HTV",

    "sctv": "SCTV",
    "vtvcab": "VTVCAB",
    "thietyeu": "THIET_YEU",
    "dacbiet": "THIET_YEU",
    "diaphuong": "DIA_PHUONG",
}


LOCAL_KEYWORDS = (
    "hanoi tv", "ha noi tv", "hanoitv", "hai phong", "da nang", "can tho",
    "quang ninh", "hai duong", "bac ninh", "nam dinh", "thai nguyen",
    "nghe an", "ha tinh", "quang binh", "quang tri", "thua thien hue",
    "hue tv", "hue", "binh dinh", "khanh hoa", "dak lak", "lam dong",
    "dong nai", "binh duong", "ba ria", "vung tau", "tay ninh", "long an",
    "tien giang", "ben tre", "vinh long", "dong thap", "an giang",
    "kien giang", "ca mau", "soc trang", "bac lieu", "tra vinh",
    "binh thuan", "phu yen", "gia lai", "kon tum", "dak nong", "ninh thuan",
    "son la", "dien bien", "lai chau", "lao cai", "yen bai", "ha giang",
    "cao bang", "bac kan", "tuyen quang", "thai binh", "hung yen",
    "lang son", "ninh binh", "hoa binh", "vinh phuc", "bac giang",
    "quang ngai", "phu tho", "quang nam", "binh phuoc", "sai gon",
    "tp hcm", "ho chi minh", "dai ptth",
)


def classify_group(
    entry: M3UEntry,
    mapping: dict,
) -> Optional[str]:

    mapped_group = str(
        mapping.get("group", "")
    ).strip()

    if mapped_group in FINAL_GROUPS:
        return FINAL_GROUPS[mapped_group]

    # Ưu tiên phân loại theo provider trong YAML.
    # HTVC được gộp vào HTV.
    provider = normalize_text(
        str(mapping.get("provider", ""))
    )

    provider_map = {
        "vtvcab": "VTVCAB",
        "htvc": "HTV",
        "sctv": "SCTV",
        "vtv": "VTV",
        "htv": "HTV",
    }

    if provider in provider_map:
        return FINAL_GROUPS[provider_map[provider]]

    # Phân loại theo group-title của nguồn.
    source_group = SOURCE_GROUPS.get(
        compact(entry.group_title)
    )

    if source_group:
        return FINAL_GROUPS[source_group]

    text = normalize_text(
        " ".join(
            (
                entry.tvg_id,
                entry.tvg_name,
                entry.original_name,
                entry.group_title,
                str(mapping.get("name", "")),
            )
        )
    )

    compact_text = compact(text)

    # Network identity takes precedence over content labels.
    if re.search(r"\bvtv\s*\d+\b", text):
        return FINAL_GROUPS["VTV"]

    # HTV và HTVC cùng một nhóm.
    # Kiểm tra HTVC trước để nhận diện chính xác tên mạng.
    if "htvc" in compact_text:
        return FINAL_GROUPS["HTV"]

    if re.search(r"\bhtv\s*\d+\b", text):
        return FINAL_GROUPS["HTV"]

    if re.search(r"\bsctv\s*\d*\b", text):
        return FINAL_GROUPS["SCTV"]

    if "vtvcab" in compact_text:
        return FINAL_GROUPS["VTVCAB"]

    on_patterns = (
        "on football", "on sports", "on golf", "on phim viet",
        "on movies", "on cine", "on vie giai tri",
        "on vie dramas", "on echannel", "on style",
        "on kids", "on bibi", "on info tv", "on o2tv",
        "on life", "on music", "on vfamily",
        "on trending", "on homeshopping",
    )

    if any(pattern in text for pattern in on_patterns):
        return FINAL_GROUPS["VTVCAB"]

    essential_patterns = (
        r"\bqpvn\b",
        r"\bquoc phong\b",
        r"\bantv\b",
        r"\ban ninh\b",
        r"\bvietnam\s*today\b",
    )

    if any(
        re.search(pattern, text)
        for pattern in essential_patterns
    ):
        return FINAL_GROUPS["THIET_YEU"]

    if any(
        keyword in text
        for keyword in LOCAL_KEYWORDS
    ):
        return FINAL_GROUPS["DIA_PHUONG"]

    return None


# ---------------------------------------------------------------------
# VIETNAM PROXY POOL
# ---------------------------------------------------------------------

def fetch_raw_proxy_candidates(
    session: requests.Session,
) -> List[str]:

    candidates: List[str] = []

    try:
        response = session.get(
            PROXY_SOURCES["geonode"],
            headers=COMMON_HEADERS,
            timeout=(10, 20),
        )

        response.raise_for_status()

        data = response.json()

        for item in data.get("data", []):
            ip = str(item.get("ip", "")).strip()
            port = str(item.get("port", "")).strip()

            if ip and port:
                candidates.append(f"{ip}:{port}")

    except (requests.RequestException, ValueError) as exc:
        print(
            f"[proxy] geonode source failed: {exc}",
            file=sys.stderr,
        )

    try:
        response = session.get(
            PROXY_SOURCES["proxyscrape"],
            headers=COMMON_HEADERS,
            timeout=(10, 20),
        )

        response.raise_for_status()

        for line in response.text.splitlines():
            line = line.strip()

            if re.fullmatch(
                r"\d{1,3}(?:\.\d{1,3}){3}:\d{2,5}",
                line,
            ):
                candidates.append(line)

    except requests.RequestException as exc:
        print(
            f"[proxy] proxyscrape source failed: {exc}",
            file=sys.stderr,
        )

    return sorted(set(candidates))


def validate_proxy(proxy: str) -> Optional[str]:
    proxy_url = f"http://{proxy}"

    try:
        response = requests.get(
            PROXY_GEO_CHECK_URL,
            proxies={
                "http": proxy_url,
                "https": proxy_url,
            },
            timeout=PROXY_VALIDATE_TIMEOUT,
        )

        response.raise_for_status()

        data = response.json()

        if str(
            data.get("country_code", "")
        ).upper() == "VN":
            return proxy

    except (requests.RequestException, ValueError):
        pass

    return None


def build_vn_proxy_pool(
    session: requests.Session,
    workers: int = PROXY_VALIDATE_WORKERS,
) -> List[str]:

    raw_candidates = fetch_raw_proxy_candidates(session)

    print(
        f"[proxy] candidates_scraped={len(raw_candidates):,}"
    )

    if not raw_candidates:
        return []

    validated = []

    with ThreadPoolExecutor(
        max_workers=workers
    ) as executor:

        futures = [
            executor.submit(validate_proxy, proxy)
            for proxy in raw_candidates
        ]

        for future in as_completed(futures):
            result = future.result()

            if result:
                validated.append(result)

    print(
        f"[proxy] validated_vn_proxies="
        f"{len(validated):,}/{len(raw_candidates):,}"
    )

    return validated


class ProxyPool:

    def __init__(self, proxies: List[str]):
        self._proxies = list(proxies)
        self._index = 0
        self._lock = threading.Lock()
        self._dead = set()

    def __len__(self) -> int:
        return len(self._proxies) - len(self._dead)

    def get_next(self) -> Optional[str]:

        with self._lock:

            if len(self._proxies) == len(self._dead):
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


# ---------------------------------------------------------------------
# URL AND STREAM HEALTH
# ---------------------------------------------------------------------

def normalize_url(url: str) -> str:
    return re.sub(r"\s+", "", (url or "").strip())


def url_key(url: str) -> str:

    normalized = normalize_url(url)

    try:
        parts = urlsplit(normalized)

    except ValueError:
        return normalized

    netloc = parts.netloc.lower()

    return (
        f"{parts.scheme.lower()}://"
        f"{netloc}{parts.path}?{parts.query}"
    ).rstrip("?")


def quality_height(value: str) -> int:

    heights = [
        int(match.group(1))
        for match in re.finditer(
            r"(?<!\d)(4320|2160|1440|1080|720|576|480|360)p?(?!\d)",
            value,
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

        if re.search(pattern, value, re.I):
            heights.append(height)

    return max(heights, default=0)


@dataclass(frozen=True)
class StreamHealth:
    healthy: Optional[bool]
    quality: int
    reason: str


def inspect_stream_content(
    url: str,
    content: bytes,
    content_type: str,
    quality_hint: str,
) -> StreamHealth:

    parsed = urlsplit(url)

    path = parsed.path.lower()
    media_type = content_type.lower()

    text = content.decode(
        "utf-8-sig",
        errors="replace",
    )

    stripped = text.lstrip()

    fallback_quality = quality_height(
        f"{quality_hint} {url}"
    )

    is_hls = (
        path.endswith(".m3u8")
        or "mpegurl" in media_type
        or stripped.startswith("#EXTM3U")
    )

    if is_hls:

        if not stripped.startswith("#EXTM3U"):
            return StreamHealth(
                False, 0, "invalid HLS playlist"
            )

        if not re.search(
            r"^#EXT(?:INF:|-X-(?:STREAM-INF|PART|PRELOAD-HINT):)",
            text,
            re.I | re.M,
        ):
            return StreamHealth(
                False, 0, "HLS playlist has no media entries"
            )

        heights = [
            int(m.group(1))
            for m in re.finditer(
                r"RESOLUTION=\d+x(\d+)",
                text,
                re.I,
            )
        ]

        return StreamHealth(
            True,
            max(heights, default=fallback_quality),
            "HLS reachable",
        )

    is_dash = (
        path.endswith(".mpd")
        or "dash+xml" in media_type
        or stripped.startswith("<?xml")
        or stripped.startswith("<MPD")
    )

    if is_dash:

        try:
            root = ET.fromstring(content)

        except ET.ParseError:
            return StreamHealth(
                False, 0, "invalid DASH manifest"
            )

        if root.tag.rsplit("}", 1)[-1].lower() != "mpd":
            return StreamHealth(
                False, 0, "not a DASH manifest"
            )

        heights = []

        for element in root.iter():

            if (
                element.tag.rsplit("}", 1)[-1].lower()
                == "representation"
            ):

                try:
                    heights.append(
                        int(element.attrib.get("height", "0"))
                    )

                except ValueError:
                    pass

        if not heights:
            return StreamHealth(
                False, 0, "DASH has no representations"
            )

        return StreamHealth(
            True,
            max(heights),
            "DASH reachable",
        )

    if (
        "text/html" in media_type
        or "application/json" in media_type
    ):
        return StreamHealth(
            False, 0, "server returned HTML/JSON"
        )

    if stripped[:256].lower().startswith(
        ("<!doctype html", "<html", '{"error"')
    ):
        return StreamHealth(
            False, 0, "server returned an error document"
        )

    return StreamHealth(
        True,
        fallback_quality,
        "stream reachable",
    )


_SESSION_LOCAL = threading.local()


def stream_session() -> requests.Session:

    session = getattr(
        _SESSION_LOCAL,
        "session",
        None,
    )

    if session is None:
        session = requests.Session()
        _SESSION_LOCAL.session = session

    return session


def stream_url_rejection(url: str) -> Optional[str]:

    try:
        parsed = urlsplit(url)

        hostname = (
            parsed.hostname or ""
        ).lower().rstrip(".")

    except ValueError:
        return "invalid stream URL"

    if parsed.scheme.lower() not in {"http", "https"}:
        return "unsupported stream URL"

    if not hostname:
        return "unsupported stream URL"

    if is_blocked_stream_host(url):
        return "blocked stream host: freem3u.xyz"

    if hostname == "localhost" or hostname.endswith(
        (".localhost", ".local", ".internal")
    ):
        return "non-public stream address"

    try:
        address = ipaddress.ip_address(hostname)

        if not address.is_global:
            return "non-public stream address"

    except ValueError:
        pass

    return None


def _check_stream_once(
    url: str,
    headers: Dict[str, str],
    proxies: Optional[Dict[str, str]],
) -> StreamHealth:

    current_url = url

    try:

        for redirect_count in range(
            MAX_STREAM_REDIRECTS + 1
        ):

            response = stream_session().get(
                current_url,
                headers=headers,
                timeout=STREAM_CHECK_TIMEOUT,
                allow_redirects=False,
                stream=True,
                proxies=proxies,
            )

            if not response.is_redirect:
                break

            location = response.headers.get("Location")

            response.close()

            if not location:
                return StreamHealth(
                    False, 0, "redirect has no location"
                )

            current_url = urljoin(
                current_url,
                location,
            )

            rejection = stream_url_rejection(current_url)

            if rejection:
                return StreamHealth(
                    False, 0, rejection
                )

            if redirect_count == MAX_STREAM_REDIRECTS:
                return StreamHealth(
                    False, 0, "too many redirects"
                )

        with response:

            response.raise_for_status()

            if not 200 <= response.status_code < 300:
                return StreamHealth(
                    False,
                    0,
                    f"HTTP {response.status_code}",
                )

            body = bytearray()

            for chunk in response.iter_content(
                chunk_size=64 * 1024
            ):

                if chunk:

                    remaining = (
                        MAX_STREAM_CHECK_BYTES - len(body)
                    )

                    body.extend(chunk[:remaining])

                    if len(body) >= MAX_STREAM_CHECK_BYTES:
                        break

            if not body:
                return StreamHealth(
                    False, 0, "empty stream response"
                )

            return inspect_stream_content(
                current_url,
                bytes(body),
                response.headers.get("Content-Type", ""),
                "",
            )

    except requests.HTTPError as exc:

        status = (
            exc.response.status_code
            if exc.response is not None
            else None
        )

        if status in {404, 410}:
            return StreamHealth(
                False, 0, f"HTTP {status}"
            )

        if status in {401, 403}:
            return StreamHealth(
                None,
                0,
                f"health check inconclusive: HTTP {status} "
                "(possible geo/IP block on checking host)",
            )

        return StreamHealth(
            None,
            0,
            f"health check inconclusive: HTTP {status}",
        )

    except requests.RequestException as exc:

        return StreamHealth(
            None,
            0,
            f"health check inconclusive: {exc}",
        )


def check_stream(
    url: str,
    extra_headers: Optional[Dict[str, str]] = None,
    proxy_pool: Optional[ProxyPool] = None,
    max_proxy_attempts: int = MAX_PROXY_ATTEMPTS_PER_STREAM,
) -> StreamHealth:

    rejection = stream_url_rejection(url)

    if rejection:
        return StreamHealth(False, 0, rejection)

    headers = {
        "User-Agent": (
            (extra_headers or {}).get(
                "User-Agent",
                COMMON_HEADERS["User-Agent"],
            )
        ),
        "Range": (
            f"bytes=0-{MAX_STREAM_CHECK_BYTES - 1}"
        ),
    }

    if extra_headers and extra_headers.get("Referer"):
        headers["Referer"] = extra_headers["Referer"]

    last_result: Optional[StreamHealth] = None

    proxy_attempts = (
        max_proxy_attempts
        if proxy_pool and len(proxy_pool)
        else 0
    )

    tried_proxies = set()

    for _ in range(proxy_attempts):

        proxy = proxy_pool.get_next()

        if proxy is None or proxy in tried_proxies:
            break

        tried_proxies.add(proxy)

        try:
            result = _check_stream_once(
                url,
                headers,
                {
                    "http": f"http://{proxy}",
                    "https": f"http://{proxy}",
                },
            )

        except requests.exceptions.ProxyError:
            proxy_pool.mark_dead(proxy)
            continue

        last_result = result

        if result.healthy is not False:
            return result

    direct_result = _check_stream_once(
        url,
        headers,
        None,
    )

    return (
        direct_result
        if direct_result.healthy is not False
        else (last_result or direct_result)
    )


def check_streams(
    entries: List[M3UEntry],
    workers: int,
    proxy_pool: Optional[ProxyPool] = None,
) -> None:

    if workers < 1:
        raise ValueError(
            "check-workers must be at least 1"
        )

    urls: Dict[str, str] = {}
    url_headers: Dict[str, Dict[str, str]] = {}

    for entry in entries:

        if is_blocked_stream_host(entry.url):
            entry.stream_healthy = False
            entry.stream_quality = 0
            entry.stream_health_reason = (
                "blocked stream host: freem3u.xyz"
            )
            continue

        key = url_key(entry.url)

        if not key:
            continue

        urls.setdefault(key, entry.url)

        if key not in url_headers:
            extracted = extract_extvlcopt_headers(
                entry.extra_lines
            )

            if extracted:
                url_headers[key] = extracted

    results: Dict[str, StreamHealth] = {}

    with ThreadPoolExecutor(
        max_workers=workers
    ) as executor:

        futures = {
            executor.submit(
                check_stream,
                url,
                url_headers.get(key),
                proxy_pool,
            ): key
            for key, url in urls.items()
        }

        for future in as_completed(futures):

            key = futures[future]

            try:
                results[key] = future.result()

            except Exception as exc:
                results[key] = StreamHealth(
                    None,
                    0,
                    f"health check error: {exc}",
                )

    for entry in entries:

        if is_blocked_stream_host(entry.url):
            continue

        result = results.get(
            url_key(entry.url)
        )

        if result is None:
            entry.stream_healthy = False
            entry.stream_quality = 0
            entry.stream_health_reason = "empty stream URL"
            continue

        entry.stream_healthy = result.healthy

        entry.stream_quality = (
            result.quality
            or quality_height(
                " ".join(
                    (
                        entry.original_name,
                        entry.tvg_name,
                        entry.tvg_id,
                        entry.group_title,
                    )
                )
            )
        )

        entry.stream_health_reason = result.reason

    healthy = sum(
        item.healthy is True
        for item in results.values()
    )

    failed = sum(
        item.healthy is False
        for item in results.values()
    )

    unknown = sum(
        item.healthy is None
        for item in results.values()
    )

    blocked = sum(
        is_blocked_stream_host(entry.url)
        for entry in entries
    )

    print(
        f"[health] checked={len(results):,} "
        f"healthy={healthy:,} "
        f"failed={failed:,} "
        f"inconclusive={unknown:,} "
        f"blocked={blocked:,} "
        f"custom_headers={len(url_headers):,} "
        f"proxy_pool_size={len(proxy_pool) if proxy_pool else 0}"
    )


# ---------------------------------------------------------------------
# DEDUPLICATION AND QUALITY SELECTION
# ---------------------------------------------------------------------

def metadata_bonus(entry: M3UEntry) -> int:

    return (
        (5 if entry.tvg_logo else 0)
        + (5 if entry.tvg_id else 0)
        + (5 if entry.tvg_name else 0)
        + (2 if entry.group_title else 0)
        + (3 if entry.extra_lines else 0)
    )


def stream_selection_key(
    entry: M3UEntry,
) -> Tuple[int, int]:

    return (
        entry.stream_quality,
        metadata_bonus(entry),
    )


def health_status_label(entry: M3UEntry) -> str:

    if entry.stream_healthy is True:
        return "HEALTHY"

    if entry.stream_healthy is False:
        return "FAILED"

    return "INCONCLUSIVE"


def log_channel_selection(
    canonical_id: str,
    candidates: List[M3UEntry],
    winner: Optional[M3UEntry],
) -> None:

    label = (
        (winner and display_label(winner))
        or (
            candidates
            and display_label(candidates[0])
        )
        or canonical_id
    )

    print(
        f"[select] {canonical_id} ({label}):"
    )

    for entry in candidates:

        marker = (
            "-> CHỌN"
            if entry is winner
            else "   bỏ  "
        )

        print(
            f"    {marker} [{entry.source}] "
            f"{display_label(entry)!r} "
            f"q={entry.stream_quality} "
            f"status={health_status_label(entry)} "
            f"url={entry.url} "
            f"reason={entry.stream_health_reason}"
        )

    if winner is None:
        print(
            f"    => KHÔNG CÓ stream khả dụng, "
            f"kênh {canonical_id} bị loại"
        )


def deduplicate(
    entries: List[M3UEntry],
    verbose: bool = True,
) -> List[M3UEntry]:

    grouped: Dict[
        str,
        List[M3UEntry],
    ] = defaultdict(list)

    for entry in entries:
        grouped[entry.canonical_id].append(entry)

    winners = []

    for canonical_id, candidates in sorted(
        grouped.items()
    ):

        healthy_candidates = [
            e for e in candidates
            if e.stream_healthy is not False
        ]

        unique_by_url: Dict[
            str,
            M3UEntry,
        ] = {}

        for entry in healthy_candidates:

            key = url_key(entry.url)

            if not key:
                continue

            old = unique_by_url.get(key)

            if (
                old is None
                or stream_selection_key(entry)
                > stream_selection_key(old)
            ):
                unique_by_url[key] = entry

        final_candidates = list(
            unique_by_url.values()
        )

        winner = (
            max(
                final_candidates,
                key=stream_selection_key,
            )
            if final_candidates
            else None
        )

        if winner:
            winners.append(winner)

        if verbose:
            log_channel_selection(
                canonical_id,
                candidates,
                winner,
            )

    return winners


# ---------------------------------------------------------------------
# OUTPUT METADATA AND RENDERING
# ---------------------------------------------------------------------

def upsert_extinf_attr(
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
            lambda m: m.group(1) + value + m.group(2),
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
    logo_map: Dict[str, str],
) -> None:

    mapping = resolver.get(entry.canonical_id)

    display_name = re.sub(
        r"\s+",
        " ",
        (
            entry.canonical_name
            or mapping.get("name")
            or entry.tvg_name
            or entry.original_name
            or entry.tvg_id
            or entry.canonical_id
        ).strip(),
    )

    final_group = classify_group(
        entry,
        mapping,
    )

    if final_group not in ALLOWED_FINAL_GROUPS:
        entry.canonical_group = ""
        return

    entry.canonical_group = final_group

    epg_id = (
        entry.epg_id
        or mapping.get("epg_id")
        or entry.tvg_id
    )

    logo = (
        logo_map.get(entry.canonical_id)
        or mapping.get("logo")
        or entry.tvg_logo
    )

    line = entry.extinf

    line = upsert_extinf_attr(
        line,
        "tvg-id",
        str(epg_id or ""),
    )

    line = upsert_extinf_attr(
        line,
        "tvg-name",
        display_name,
    )

    line = upsert_extinf_attr(
        line,
        "group-title",
        final_group,
    )

    if logo:
        line = upsert_extinf_attr(
            line,
            "tvg-logo",
            str(logo),
        )

    if "," in line:
        line = (
            line.split(",", 1)[0]
            + ","
            + display_name
        )

    entry.extinf = line


def build_header() -> str:
    return (
        '#EXTM3U '
        'url-tvg="https://lichphatsong.io.vn/epg.xml"'
    )


def render_m3u(
    entries: List[M3UEntry],
) -> str:

    lines = [build_header()]

    for entry in entries:
        lines.append(entry.extinf)
        lines.extend(entry.extra_lines)
        lines.append(entry.url)

    return "\n".join(lines) + "\n"


def sort_entries(
    entries: List[M3UEntry],
) -> List[M3UEntry]:

    return sorted(
        entries,
        key=lambda e: (
            GROUP_ORDER.get(
                e.canonical_group,
                999,
            ),
            natural_key(
                e.canonical_name
                or e.tvg_name
                or e.original_name
            ),
            e.canonical_id,
        ),
    )


def validate_output(
    entries: List[M3UEntry],
) -> None:

    if not entries:
        raise RuntimeError(
            "Không tìm thấy kênh truyền hình Việt Nam hợp lệ; "
            "không ghi đè playlist."
        )

    ids = [
        entry.canonical_id
        for entry in entries
    ]

    if len(ids) != len(set(ids)):
        raise RuntimeError(
            "Canonical deduplication failed: duplicate channel IDs."
        )

    invalid_groups = sorted(
        {
            e.canonical_group
            for e in entries
        } - ALLOWED_FINAL_GROUPS
    )

    if invalid_groups:
        raise RuntimeError(
            f"Output contains disallowed groups: {invalid_groups}"
        )

    blocked = [
        e.url
        for e in entries
        if is_blocked_stream_host(e.url)
    ]

    if blocked:
        raise RuntimeError(
            "Blocked stream host found in final output."
        )


# ---------------------------------------------------------------------
# FETCHING AND LOGOS
# ---------------------------------------------------------------------

class FetchError(RuntimeError):
    pass


def fetch_source(
    session: requests.Session,
    source: str,
    url: str,
    retries: int = 3,
    timeout: Tuple[int, int] = (15, 45),
) -> str:

    last_error = None

    for attempt in range(1, retries + 1):

        try:
            response = session.get(
                url,
                headers=COMMON_HEADERS,
                timeout=timeout,
                allow_redirects=True,
            )

            response.raise_for_status()

            content = response.content

            if not content:
                raise FetchError(
                    f"{source}: empty response"
                )

            text = content.decode(
                "utf-8-sig",
                errors="replace",
            )

            if "#EXTINF" not in text.upper():
                raise FetchError(
                    f"{source}: response is not an M3U playlist"
                )

            return text

        except (
            requests.RequestException,
            FetchError,
            UnicodeError,
        ) as exc:

            last_error = exc

            if attempt < retries:
                time.sleep(
                    min(2 ** attempt, 8)
                )

    raise FetchError(
        f"Unable to fetch {source}: {last_error}"
    )


def fetch_iptv_org_logos(
    session: requests.Session,
    resolver: CanonicalResolver,
) -> Dict[str, str]:

    response = session.get(
        IPTV_ORG_CHANNELS_API_URL,
        headers=COMMON_HEADERS,
        timeout=(10, 30),
    )

    response.raise_for_status()

    channels = response.json()

    if not isinstance(channels, list):
        raise ValueError(
            "iptv-org channels API returned an invalid response"
        )

    logos = {}

    for channel in channels:

        if not isinstance(channel, dict):
            continue

        logo = str(
            channel.get("logo") or ""
        ).strip()

        if not logo:
            continue

        channel_id = str(
            channel.get("id") or ""
        ).strip()

        name = str(
            channel.get("name") or ""
        ).strip()

        aliases = channel.get("alt_names") or []

        if isinstance(aliases, str):
            aliases = [aliases]

        if not isinstance(aliases, list):
            aliases = []

        candidate_values = (
            [channel_id, name]
            + [str(x) for x in aliases]
        )

        for alias in candidate_values:

            probe = M3UEntry(
                source="iptv-org-api",
                extinf="",
                url="",
                original_name=alias,
                tvg_id=(
                    channel_id
                    if alias == channel_id
                    else ""
                ),
                tvg_name=(
                    name
                    if alias == name
                    else ""
                ),
            )

            canonical_id = resolver.resolve(probe)

            if canonical_id:
                logos.setdefault(
                    canonical_id,
                    logo,
                )
                break

    return logos


def build_logo_map(
    entries: List[M3UEntry],
    iptv_org_logos: Dict[str, str],
) -> Dict[str, str]:

    logos = {}

    # Prefer dltivi logos.
    for entry in entries:

        if (
            entry.source == "dltivi"
            and entry.tvg_logo
        ):
            logos.setdefault(
                entry.canonical_id,
                entry.tvg_logo,
            )

    # Then iptv-org API.
    for canonical_id, logo in iptv_org_logos.items():

        if logo:
            logos.setdefault(
                canonical_id,
                logo,
            )

    # Finally vietng228.
    for entry in entries:

        if (
            entry.source == "vietng228"
            and entry.tvg_logo
        ):
            logos.setdefault(
                entry.canonical_id,
                entry.tvg_logo,
            )

    return logos


# ---------------------------------------------------------------------
# MAIN PIPELINE
# ---------------------------------------------------------------------

def optimize(
    mapping_path: Path,
    output_path: Path,
    check_workers: int = STREAM_CHECK_WORKERS,
    use_vn_proxy: bool = True,
) -> None:

    resolver = CanonicalResolver(
        mapping_path
    )

    session = requests.Session()

    adapter = requests.adapters.HTTPAdapter(
        pool_connections=10,
        pool_maxsize=10,
        max_retries=0,
    )

    session.mount("http://", adapter)
    session.mount("https://", adapter)

    all_entries = []

    for source, url in SOURCE_URLS.items():

        try:
            text = fetch_source(
                session,
                source,
                url,
            )

            parsed = parse_m3u(
                text,
                source,
            )

            kept = [
                entry
                for entry in parsed
                if not should_remove(entry)
            ]

            print(
                f"[{source}] "
                f"fetched={len(parsed):,} "
                f"kept={len(kept):,}"
            )

            all_entries.extend(kept)

        except Exception as exc:
            print(
                f"[{source}] fetch failed: {exc}",
                file=sys.stderr,
            )

    if not all_entries:
        raise RuntimeError(
            "All remote sources failed or contained no usable entries."
        )

    print(
        f"[list] candidates={len(all_entries):,}"
    )

    for entry in all_entries:
        apply_canonical(
            entry,
            resolver,
        )

    canonical_ids = {
        entry.canonical_id
        for entry in all_entries
    }

    unmapped = sum(
        1
        for entry in all_entries
        if is_unmapped_canonical(entry.canonical_id)
    )

    print(
        f"[canonical] "
        f"unique_ids={len(canonical_ids):,} "
        f"unmapped_fallback={unmapped:,}"
    )

    try:
        iptv_org_logos = fetch_iptv_org_logos(
            session,
            resolver,
        )

    except (
        requests.RequestException,
        ValueError,
    ) as exc:

        iptv_org_logos = {}

        print(
            f"[logos] iptv-org API unavailable: {exc}",
            file=sys.stderr,
        )

    logo_map = build_logo_map(
        all_entries,
        iptv_org_logos,
    )

    print(
        f"[logos] mapped={len(logo_map):,}"
    )

    proxy_pool = None

    if use_vn_proxy:

        try:
            vn_proxies = build_vn_proxy_pool(
                session
            )

            if vn_proxies:
                proxy_pool = ProxyPool(
                    vn_proxies
                )

        except Exception as exc:
            print(
                f"[proxy] pool build failed, "
                f"continuing without proxies: {exc}",
                file=sys.stderr,
            )

    check_streams(
        all_entries,
        workers=check_workers,
        proxy_pool=proxy_pool,
    )

    selected = deduplicate(
        all_entries,
        verbose=True,
    )

    for entry in selected:
        prepare_output_entry(
            entry,
            resolver,
            logo_map,
        )

    final_entries = [
        entry
        for entry in selected
        if entry.canonical_group in ALLOWED_FINAL_GROUPS
    ]

    final_entries = sort_entries(
        final_entries
    )

    validate_output(
        final_entries
    )

    output_text = render_m3u(
        final_entries
    )

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temp_path = output_path.with_suffix(
        output_path.suffix + ".tmp"
    )

    temp_path.write_text(
        output_text,
        encoding="utf-8",
    )

    temp_path.replace(
        output_path
    )

    group_counts = defaultdict(int)

    for entry in final_entries:
        group_counts[entry.canonical_group] += 1

    print(
        f"[final] channels={len(final_entries):,}"
    )

    for group in ALLOWED_FINAL_GROUPS:

        if group_counts[group]:
            print(
                f"  {group}: {group_counts[group]:,}"
            )

    print(
        f"[OK] written {output_path}"
    )


# ---------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------

def parse_args():

    parser = argparse.ArgumentParser(
        description=(
            "Build an optimized Vietnamese domestic TV M3U playlist."
        )
    )

    parser.add_argument(
        "--mapping",
        default=str(DEFAULT_MAPPING),
        help=(
            "Canonical YAML mapping "
            f"(default: {DEFAULT_MAPPING})"
        ),
    )

    parser.add_argument(
        "--output",
        default=str(DEFAULT_OUTPUT),
        help=(
            "Output playlist "
            f"(default: {DEFAULT_OUTPUT})"
        ),
    )

    parser.add_argument(
        "--check-workers",
        type=int,
        default=STREAM_CHECK_WORKERS,
        help=(
            "Concurrent stream checks "
            f"(default: {STREAM_CHECK_WORKERS})"
        ),
    )

    parser.add_argument(
        "--no-vn-proxy",
        action="store_true",
        help=(
            "Skip scraping/using Vietnam proxies "
            "for health checks (default: enabled)."
        ),
    )

    return parser.parse_args()


def main() -> int:

    args = parse_args()

    try:
        optimize(
            mapping_path=Path(args.mapping),
            output_path=Path(args.output),
            check_workers=args.check_workers,
            use_vn_proxy=not args.no_vn_proxy,
        )

        return 0

    except KeyboardInterrupt:
        print(
            "\n[ABORTED] Interrupted.",
            file=sys.stderr,
        )
        return 130

    except Exception as exc:

        print(
            f"\n[FATAL] {exc}",
            file=sys.stderr,
        )

        print(
            f"::error title=Optimizer failed::"
            f"{str(exc).replace(chr(10), ' ')}"
        )

        return 1


if __name__ == "__main__":
    raise SystemExit(main())
