#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
IPTV M3U Optimizer

Sources:
    vmttv
    vietng228
    dltivi
    iptv-org

Pipeline:
    remote sources
        -> fetch
        -> parse
        -> filter
        -> canonical identity
        -> stream health check
        -> deduplicate
        -> priority group lock
        -> event classifier
        -> content classifier
        -> quality selection
        -> render
        -> m3u/listtivi.m3u

IMPORTANT:
    Canonicalize BEFORE deduplicate.

Priority groups are HARD LOCKED:
    VTV
    HTV
    SCTV
    VTVCab
    HTVC
    Thiết yếu
    Địa phương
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

from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple
from urllib.parse import urljoin, urlsplit

import requests
import yaml


# ============================================================
# CONFIG
# ============================================================

DEFAULT_OUTPUT = Path("m3u/listtivi.m3u")
DEFAULT_MAPPING = Path("m3u/canonical_channels.yml")

SOURCE_URLS = {
    "vmttv": (
        "https://raw.githubusercontent.com/"
        "vuminhthanh12/vuminhthanh12/refs/heads/main/vmttv"
    ),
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

COMMON_HEADERS = {
    "Accept": "*/*",
    "Connection": "keep-alive",
    "Accept-Encoding": "gzip, deflate",
}

STREAM_CHECK_WORKERS = 8
STREAM_CHECK_TIMEOUT = (5, 10)
MAX_STREAM_CHECK_BYTES = 512 * 1024
MAX_STREAM_REDIRECTS = 5


# ============================================================
# FINAL GROUPS
# ============================================================

FINAL_GROUPS = {
    "VTV": "📺 VTV",
    "HTV": "📺 HTV",
    "SCTV": "📺 SCTV",
    "VTVCAB": "📡 VTVCab",
    "HTVC": "📡 HTVC",
    "THIET_YEU": "⭐ Thiết yếu",
    "DIA_PHUONG": "🏙️ Địa phương",
    "SU_KIEN": "🎟️ Sự kiện",
    "THE_THAO": "🏆 Thể thao",
    "PHIM": "🎬 Phim",
    "THIEU_NHI": "👧 Thiếu nhi",
    "AM_NHAC": "🎵 Âm nhạc",
    "TIN_TUC": "📰 Tin tức",
    "QUOC_TE": "🌍 Quốc tế",
    "KHAC": "📦 Khác",
}

PRIORITY_GROUPS = {
    "VTV",
    "HTV",
    "SCTV",
    "VTVCAB",
    "HTVC",
    "THIET_YEU",
    "DIA_PHUONG",
}


# ============================================================
# FILTER RULES
# ============================================================

UPDATE_GROUP_RE = re.compile(
    r"^\s*update\s+\d{1,2}:\d{2}\b.*$",
    re.IGNORECASE,
)

RADIO_RE = re.compile(
    r"""
    (
        \bradio\b
        |\bfm\b
        |\bam\b
        |\bvov\b
        |\bvov[0-9a-z]*\b
        |phat\s*thanh
        |phát\s*thanh
    )
    """,
    re.IGNORECASE | re.VERBOSE,
)


# ============================================================
# SOURCE EXCLUSIONS
# ============================================================

VMTTV_EXCLUDED_GROUPS = {
    "live events",
    "radio",
    "uk radio",
    "israel",
    "hàn quốc",
    "trung quốc",
    "thái lan",
    "cola tv",
    "cola tv sv2",
    "pháo hoa tv",
}

VIETNG228_EXCLUDED_GROUPS = {
    "update",
    "dự phòng",
    "fpt",
    "sự kiện 360",
    "rạp phim",
    "radio",
    "socolive",
}

DLTIVI_EXCLUDED_GROUPS = {
    "vov",
}


# ============================================================
# BLOCKED TOKENS
# ============================================================

VMTTV_BLOCKED_TOKENS = {
    "liveevents",
    "colatvsv2",
}


# ============================================================
# TEXT NORMALIZATION
# ============================================================

def strip_accents(value: str) -> str:
    """
    Convert Vietnamese Đ/đ explicitly, then remove combining accents.
    """
    value = value.replace("Đ", "D").replace("đ", "d")
    value = unicodedata.normalize("NFD", value)

    return "".join(
        char
        for char in value
        if unicodedata.category(char) != "Mn"
    )


def normalize_text(value: str) -> str:
    """
    Matching normalization only.

    Does NOT collapse regional VTV channels:
        VTV5 Tây Nam Bộ != VTV5
        VTV5 Tây Nguyên != VTV5
    """
    if not value:
        return ""

    value = str(value).strip()

    for char in ("_", "-", ".", "@", "/", "|"):
        value = value.replace(char, " ")

    value = strip_accents(value).lower()
    value = re.sub(r"\s+", " ", value)

    # Strip quality/domain suffixes only as standalone tokens.
    value = re.sub(
        r"\b(uhd|fhd|fullhd|hd|sd|vn|2k|4k|8k|"
        r"240p|360p|480p|576p|720p|1080p|1440p|2160p)\b",
        " ",
        value,
        flags=re.IGNORECASE,
    )

    return re.sub(r"\s+", " ", value).strip()


def compact(value: str) -> str:
    return re.sub(
        r"[^a-z0-9]+",
        "",
        normalize_text(value),
    )


# ============================================================
# LOCAL PROVINCE + NUMBER
# ============================================================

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

_NUMBER_RE = re.compile(r"\d{1,2}")

_PROVINCE_SLUG_RE = re.compile(
    "|".join(sorted(LOCAL_PROVINCE_SLUGS, key=len, reverse=True))
)


def detect_province_number(texts) -> Optional[str]:
    combined = compact(" ".join(text for text in texts if text))

    if not combined:
        return None

    slug_match = _PROVINCE_SLUG_RE.search(combined)

    if slug_match:
        number_match = _NUMBER_RE.search(combined)
        return slug_match.group(0) + (
            number_match.group(0) if number_match else "1"
        )

    return None


def clean_display_name(name: str) -> str:
    if not name:
        return ""

    return re.sub(r"\s+", " ", name.strip())


# ============================================================
# M3U ENTRY
# ============================================================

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

    stream_healthy: bool = False
    stream_quality: int = 0
    stream_health_reason: str = ""

    @property
    def identity_text(self) -> str:
        return " ".join(
            [
                self.tvg_id,
                self.tvg_name,
                self.original_name,
            ]
        ).strip()


# ============================================================
# EXTINF
# ============================================================

ATTR_RE = re.compile(r'([A-Za-z0-9_-]+)="([^"]*)"')


def parse_extinf(line: str) -> Dict[str, str]:
    return {
        match.group(1).lower(): match.group(2)
        for match in ATTR_RE.finditer(line)
    }


def parse_display_name(line: str) -> str:
    if "," not in line:
        return ""

    return line.split(",", 1)[1].strip()


def parse_m3u(text: str, source: str) -> List[M3UEntry]:
    entries: List[M3UEntry] = []

    current_extinf: Optional[str] = None
    current_extra: List[str] = []

    for raw_line in text.splitlines():
        line = raw_line.strip()

        if not line:
            continue

        if line.startswith("#EXTINF:"):
            current_extinf = line
            current_extra = []
            continue

        if current_extinf is None:
            continue

        if not line.startswith("#"):
            attrs = parse_extinf(current_extinf)
            comma_pos = current_extinf.find(",")
            duration = "-1"

            if comma_pos >= 0:
                duration_part = current_extinf[
                    len("#EXTINF:"):comma_pos
                ]
                duration = duration_part.strip()

            entries.append(
                M3UEntry(
                    source=source,
                    extinf=current_extinf,
                    url=line,
                    extra_lines=list(current_extra),
                    duration=duration,
                    original_name=parse_display_name(current_extinf),
                    tvg_id=attrs.get("tvg-id", ""),
                    tvg_name=attrs.get("tvg-name", ""),
                    tvg_logo=attrs.get("tvg-logo", ""),
                    group_title=attrs.get("group-title", ""),
                )
            )

            current_extinf = None
            current_extra = []
            continue

        # Preserve playback directives.
        current_extra.append(line)

    return entries


# ============================================================
# CANONICAL RESOLVER
# ============================================================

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

        with self.mapping_path.open("r", encoding="utf-8") as mapping_file:
            data = yaml.safe_load(mapping_file) or {}

        if "channels" in data:
            data = data["channels"]

        if not isinstance(data, dict):
            raise ValueError(
                "canonical_channels.yml must contain a 'channels' mapping."
            )

        for canonical_id, raw in data.items():
            if not isinstance(raw, dict):
                raw = {}

            canonical_id = str(canonical_id).strip()
            self.channels[canonical_id] = raw

            aliases = raw.get("aliases", [])
            if isinstance(aliases, str):
                aliases = [aliases]
            aliases = list(aliases)
            aliases.append(canonical_id)

            if raw.get("name"):
                aliases.append(str(raw["name"]))

            provider_names = raw.get("provider_names", [])
            if isinstance(provider_names, str):
                provider_names = [provider_names]

            aliases.extend(str(value) for value in provider_names)

            for alias in aliases:
                self._register_alias(str(alias), canonical_id)

            number = raw.get("vtvcab_number")
            if number is not None:
                try:
                    self.vtvcab_number_index[int(number)] = canonical_id
                except (TypeError, ValueError):
                    pass

    def _register_alias(self, alias: str, canonical_id: str) -> None:
        exact = normalize_text(alias)
        short = compact(alias)
        province_key = detect_province_number([alias])

        if province_key and province_key not in self.province_number_index:
            self.province_number_index[province_key] = canonical_id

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
    def detect_vtvcab_number(value: str) -> Optional[int]:
        if not value:
            return None

        normalized = normalize_text(value)
        compact_value = compact(value)

        patterns = (
            r"\bvtv\s*cab\s*(\d+)\b",
            r"\bvtvcab\s*(\d+)\b",
        )

        for pattern in patterns:
            match = re.search(pattern, normalized, flags=re.IGNORECASE)
            if match:
                return int(match.group(1))

        match = re.fullmatch(r"vtvcab(\d+)", compact_value)
        if match:
            return int(match.group(1))

        return None

    def detect_known_family(self, values: Iterable[str]) -> Optional[str]:
        for value in values:
            key = compact(value)

            if not key:
                continue

            for family in ("vtv", "htv", "sctv"):
                match = re.fullmatch(rf"{family}(\d+)(?:hd)?", key)
                if match:
                    candidate = f"{family}{match.group(1)}"
                    if candidate in self.channels:
                        return candidate

        return None

    def resolve(self, entry: M3UEntry) -> Optional[str]:
        candidates = (
            entry.tvg_id,
            entry.original_name,
            entry.tvg_name,
            entry.group_title,
        )

        for value in candidates:
            key = normalize_text(value)

            if not key or key in self.ambiguous_exact:
                continue

            canonical_id = self.alias_exact.get(key)
            if canonical_id:
                return canonical_id

        for value in candidates:
            key = compact(value)

            if not key or key in self.ambiguous_compact:
                continue

            canonical_id = self.alias_compact.get(key)
            if canonical_id:
                return canonical_id

        for value in candidates:
            number = self.detect_vtvcab_number(value)

            if number is None:
                continue

            canonical_id = self.vtvcab_number_index.get(number)
            if canonical_id:
                return canonical_id

        family = self.detect_known_family(candidates)
        if family:
            return family

        province_key = detect_province_number(candidates)

        if province_key:
            existing = self.province_number_index.get(province_key)
            if existing:
                return existing

            auto_id = self.local_auto_index.get(province_key)
            if not auto_id:
                auto_id = f"local_auto_{province_key}"
                self.local_auto_index[province_key] = auto_id

            return auto_id

        return None

    def get(self, canonical_id: str) -> dict:
        return self.channels.get(canonical_id, {})


# ============================================================
# FILTER HELPERS
# ============================================================

def normalized_group(group: str) -> str:
    return normalize_text(group)


VMTTV_EXCLUDED = {
    normalized_group(value)
    for value in VMTTV_EXCLUDED_GROUPS
}

VIETANHTV_EXCLUDED = {
    normalized_group(value)
    for value in VIETNG228_EXCLUDED_GROUPS
}

DLTIVI_EXCLUDED = {
    normalized_group(value)
    for value in DLTIVI_EXCLUDED_GROUPS
}


def is_update_group(group: str) -> bool:
    return bool(UPDATE_GROUP_RE.match(group or ""))


def is_global_radio(entry: M3UEntry) -> bool:
    text = " ".join(
        [
            entry.group_title,
            entry.tvg_id,
            entry.tvg_name,
            entry.original_name,
        ]
    )
    return bool(RADIO_RE.search(text))


def entry_filter_text(entry: M3UEntry) -> str:
    return normalize_text(
        " ".join(
            [
                entry.group_title,
                entry.tvg_id,
                entry.tvg_name,
                entry.original_name,
                entry.url,
            ]
        )
    )


def is_vmttv_blocked_content(entry: M3UEntry) -> Optional[str]:
    if entry.source != "vmttv":
        return None

    group = normalized_group(entry.group_title)
    compact_text = compact(entry_filter_text(entry))

    if group == "live events" or "liveevents" in compact_text:
        return "LIVE EVENTS"

    if group == "cola tv sv2" or "colatvsv2" in compact_text:
        return "COLA TV SV2"

    return None


def group_is_excluded(entry: M3UEntry) -> bool:
    group = normalized_group(entry.group_title)

    if is_update_group(group) or is_global_radio(entry):
        return True

    if is_vmttv_blocked_content(entry):
        return True

    excluded = {
        "vmttv": VMTTV_EXCLUDED,
        "vietng228": VIETANHTV_EXCLUDED,
        "dltivi": DLTIVI_EXCLUDED,
    }.get(entry.source, set())

    return group in excluded


def is_vsbet(entry: M3UEntry) -> bool:
    text = " ".join(
        [
            entry.tvg_id,
            entry.tvg_name,
            entry.original_name,
        ]
    )
    return "vsbet" in compact(text)


GAMBLING_BRAND_NAME_RE = re.compile(r"^\s*blv\b", re.IGNORECASE)
GAMBLING_BRAND_DOMAINS = (
    "msdht.app",
    "phaohoa.live",
    "phaohoa1.live",
)
GAMBLING_BRAND_LOGO_MARKERS = (
    "colatv_logo",
    "phaohoa1.live",
)


def is_gambling_brand(entry: M3UEntry) -> bool:
    name = normalize_text(entry.original_name or entry.tvg_name)

    if GAMBLING_BRAND_NAME_RE.match(name):
        return True

    url_lower = (entry.url or "").lower()
    if any(domain in url_lower for domain in GAMBLING_BRAND_DOMAINS):
        return True

    logo_lower = (entry.tvg_logo or "").lower()
    return any(marker in logo_lower for marker in GAMBLING_BRAND_LOGO_MARKERS)


def should_remove(entry: M3UEntry) -> bool:
    return (
        group_is_excluded(entry)
        or is_vsbet(entry)
        or is_gambling_brand(entry)
    )


def filter_reason(entry: M3UEntry) -> str:
    blocked = is_vmttv_blocked_content(entry)
    if blocked:
        return blocked

    group = normalized_group(entry.group_title)

    if is_update_group(group):
        return "UPDATE"
    if is_global_radio(entry):
        return "RADIO"
    if is_vsbet(entry):
        return "VSBET"
    if is_gambling_brand(entry):
        return "GAMBLING_BRAND"

    if entry.source == "vmttv" and group in VMTTV_EXCLUDED:
        return entry.group_title or "VMTTV_EXCLUDED"
    if entry.source == "vietng228" and group in VIETANHTV_EXCLUDED:
        return entry.group_title or "VIETNG228_EXCLUDED"
    if entry.source == "dltivi" and group in DLTIVI_EXCLUDED:
        return entry.group_title or "DLTIVI_EXCLUDED"

    return "FILTERED"


# ============================================================
# CANONICAL APPLY
# ============================================================

def apply_canonical(entry: M3UEntry, resolver: CanonicalResolver) -> None:
    canonical_id = resolver.resolve(entry)

    if canonical_id:
        entry.canonical_id = canonical_id
        mapping = resolver.get(canonical_id)
        entry.canonical_name = str(mapping.get("name", "")).strip()
        entry.canonical_group = str(mapping.get("group", "")).strip()
        entry.epg_id = str(mapping.get("epg_id", "")).strip()
        return

    identity = compact(
        entry.tvg_id
        or entry.tvg_name
        or entry.original_name
    )

    if not identity:
        identity = compact(entry.url)

    digest = hashlib.sha1(identity.encode("utf-8")).hexdigest()[:12]
    entry.canonical_id = f"local-{digest}"


# ============================================================
# GROUP HELPERS
# ============================================================

def group_label(group_key: str) -> str:
    key = str(group_key or "").strip()

    if key in FINAL_GROUPS:
        return FINAL_GROUPS[key]
    if key in FINAL_GROUPS.values():
        return key

    return ""


def priority_group_from_mapping(mapping: dict) -> Optional[str]:
    group_key = str(mapping.get("group", "")).strip()

    if group_key in PRIORITY_GROUPS:
        return FINAL_GROUPS[group_key]

    return None


def mapping_provider(mapping: dict) -> str:
    return normalize_text(str(mapping.get("provider", "")))


# ============================================================
# EVENT CLASSIFIER
# ============================================================

EVENT_PATTERNS = (
    "tv360 su kien",
    "tv360 event",
    "tv360 events",
    "fpt su kien",
    "fpt play su kien",
    "fpt event",
    "fpt events",
    "vtvprime",
    "vtv prime",
)


def is_event_channel(entry: M3UEntry, mapping: dict) -> bool:
    if priority_group_from_mapping(mapping):
        return False

    text = normalize_text(
        " ".join(
            [
                entry.source,
                entry.group_title,
                entry.tvg_id,
                entry.tvg_name,
                entry.original_name,
                str(mapping.get("name", "")),
                str(mapping.get("provider", "")),
            ]
        )
    )
    compact_text = compact(text)

    if str(mapping.get("group", "")).strip() == "SU_KIEN":
        return True

    if "vtvprime" in compact_text or "vtv prime" in text:
        return True

    if any(
        phrase in text
        for phrase in (
            "tv360 su kien",
            "tv360 event",
            "tv360 events",
            "fpt su kien",
            "fpt play su kien",
            "fpt event",
            "fpt events",
        )
    ):
        return True

    if re.search(r"\bsu kien\b", text) or re.search(r"\bevent\b", text):
        return True

    return "home_event" in (entry.tvg_logo or "").lower()


# ============================================================
# GROUP RESOLUTION
# ============================================================

def classify_group(entry: M3UEntry, mapping: dict) -> str:
    locked = priority_group_from_mapping(mapping)
    if locked:
        return locked

    provider = mapping_provider(mapping)

    provider_groups = {
        "vtvcab": "VTVCAB",
        "htvc": "HTVC",
        "sctv": "SCTV",
        "vtv": "VTV",
        "htv": "HTV",
    }
    if provider in provider_groups:
        return FINAL_GROUPS[provider_groups[provider]]

    text = normalize_text(
        " ".join(
            [
                entry.tvg_id,
                entry.tvg_name,
                entry.original_name,
                entry.group_title,
            ]
        )
    )
    compact_text = compact(text)

    if re.search(r"\bvtv\s*\d+\b", text):
        return FINAL_GROUPS["VTV"]
    if re.search(r"\bhtv\s*\d+\b", text):
        return FINAL_GROUPS["HTV"]
    if re.search(r"\bsctv\s*\d+\b", text) or re.search(r"\bsctv\b", text):
        return FINAL_GROUPS["SCTV"]
    if "htvc" in compact_text:
        return FINAL_GROUPS["HTVC"]
    if "vtvcab" in compact_text:
        return FINAL_GROUPS["VTVCAB"]

    on_patterns = (
        "on football",
        "on sports+",
        "on sports plus",
        "on sports news",
        "on sports",
        "on golf",
        "on phim viet",
        "on movies",
        "on cine",
        "on vie giai tri",
        "on vie dramas",
        "on echannel",
        "on style",
        "on kids",
        "on bibi",
        "on info tv",
        "on o2tv",
        "on life",
        "on music",
        "on vfamily",
        "on trending",
        "on homeshopping",
    )
    if any(pattern in text for pattern in on_patterns):
        return FINAL_GROUPS["VTVCAB"]

    essential_patterns = (
        r"\bqpvn\b",
        r"\bquoc phong\b",
        r"\bantv\b",
        r"\ban ninh\b",
    )
    if any(re.search(pattern, text) for pattern in essential_patterns):
        return FINAL_GROUPS["THIET_YEU"]

    local_keywords = (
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
    if any(keyword in text for keyword in local_keywords):
        return FINAL_GROUPS["DIA_PHUONG"]

    if is_event_channel(entry, mapping):
        return FINAL_GROUPS["SU_KIEN"]

    sports_keywords = (
        "the thao", "sport", "sports", "football", "soccer", "basketball",
        "tennis", "volleyball", "boxing", "wrestling", "golf", "racing",
        "motogp", "formula 1", "f1", "ufc", "nba", "nfl", "nhl", "mlb",
    )
    if any(keyword in text for keyword in sports_keywords):
        return FINAL_GROUPS["THE_THAO"]

    movie_keywords = (
        "phim", "movie", "movies", "cinema", "film", "tvb",
        "in the box", "inthebox",
    )
    if any(keyword in text for keyword in movie_keywords):
        return FINAL_GROUPS["PHIM"]

    kids_keywords = (
        "thieu nhi", "kids", "kid", "children", "cartoon",
        "animation", "baby",
    )
    if any(keyword in text for keyword in kids_keywords):
        return FINAL_GROUPS["THIEU_NHI"]

    music_keywords = ("am nhac", "music", "mtv", "karaoke")
    if any(keyword in text for keyword in music_keywords):
        return FINAL_GROUPS["AM_NHAC"]

    news_keywords = (
        "tin tuc", "news", "newsasia", "bbc news", "cnn",
        "al jazeera", "bloomberg",
    )
    if any(keyword in text for keyword in news_keywords):
        return FINAL_GROUPS["TIN_TUC"]

    international_keywords = (
        "quoc te", "international", "world", "korea", "japan",
        "china", "thai", "uk", "usa", "france", "germany",
        "italy", "spain", "portugal",
    )
    if any(keyword in text for keyword in international_keywords):
        return FINAL_GROUPS["QUOC_TE"]

    return FINAL_GROUPS["KHAC"]


# ============================================================
# URL / QUALITY / HEALTH CHECKS
# ============================================================

def normalize_url(url: str) -> str:
    return re.sub(r"\s+", "", url.strip())


def url_key(url: str) -> str:
    normalized = normalize_url(url)

    try:
        parts = urlsplit(normalized)
    except ValueError:
        return normalized

    netloc = parts.netloc
    if "@" in netloc:
        userinfo, host = netloc.rsplit("@", 1)
        netloc = f"{userinfo}@{host.lower()}"
    else:
        netloc = netloc.lower()

    return (
        f"{parts.scheme.lower()}://{netloc}"
        f"{parts.path}?{parts.query}"
    ).rstrip("?")


def metadata_bonus(entry: M3UEntry) -> int:
    score = 0

    if entry.tvg_logo:
        score += 5
    if entry.tvg_id:
        score += 5
    if entry.tvg_name:
        score += 5
    if entry.group_title:
        score += 2
    if entry.extra_lines:
        score += 3

    return score


def stream_selection_key(entry: M3UEntry) -> Tuple[int, int]:
    return entry.stream_quality, metadata_bonus(entry)


@dataclass(frozen=True)
class StreamHealth:
    healthy: bool
    quality: int
    reason: str


def quality_height(value: str) -> int:
    heights = [
        int(match.group(1))
        for match in re.finditer(
            r"(?<!\d)(4320|2160|1440|1080|720|576|480|360)p?(?!\d)",
            value,
            flags=re.IGNORECASE,
        )
    ]

    named_qualities = (
        (r"\b8k\b", 4320),
        (r"\b(uhd|4k)\b", 2160),
        (r"\b2k\b", 1440),
        (r"\b(full\s*hd|fhd)\b", 1080),
        (r"\bhd\b", 720),
        (r"\bsd\b", 576),
    )
    for pattern, height in named_qualities:
        if re.search(pattern, value, flags=re.IGNORECASE):
            heights.append(height)

    return max(heights, default=0)


def inspect_stream_content(
    url: str,
    content: bytes,
    content_type: str,
    quality_hint: str,
) -> StreamHealth:
    parsed_url = urlsplit(url)
    path = parsed_url.path.lower()
    media_type = content_type.lower()
    fallback_quality = quality_height(f"{quality_hint} {url}")

    text = content.decode("utf-8-sig", errors="replace")
    stripped = text.lstrip()

    is_hls = (
        path.endswith(".m3u8")
        or "mpegurl" in media_type
        or stripped.startswith("#EXTM3U")
    )

    if is_hls:
        if not stripped.startswith("#EXTM3U"):
            return StreamHealth(False, 0, "invalid HLS playlist")

        if not re.search(
            r"^#EXT(?:INF:|-X-(?:STREAM-INF|PART|PRELOAD-HINT):)",
            text,
            flags=re.IGNORECASE | re.MULTILINE,
        ):
            return StreamHealth(False, 0, "HLS playlist has no media entries")

        variant_heights = [
            int(match.group(1))
            for match in re.finditer(
                r"RESOLUTION=\d+x(\d+)",
                text,
                flags=re.IGNORECASE,
            )
        ]
        return StreamHealth(
            True,
            max(variant_heights, default=fallback_quality),
            "HLS playlist reachable",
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
            return StreamHealth(False, 0, "invalid DASH manifest")

        if root.tag.rsplit("}", 1)[-1].lower() != "mpd":
            return StreamHealth(False, 0, "response is not a DASH manifest")

        heights = []
        for element in root.iter():
            if element.tag.rsplit("}", 1)[-1].lower() == "representation":
                try:
                    heights.append(int(element.attrib.get("height", "0")))
                except ValueError:
                    continue

        if not heights:
            return StreamHealth(False, 0, "DASH manifest has no representations")

        return StreamHealth(
            True,
            max(heights),
            "DASH manifest reachable",
        )

    if (
        "text/html" in media_type
        or "application/json" in media_type
        or stripped[:256].lower().startswith(
            ("<!doctype html", "<html", '{"error"', '{"message"')
        )
    ):
        return StreamHealth(False, 0, "server returned an error document")

    return StreamHealth(True, fallback_quality, "stream reachable")


_STREAM_SESSION_LOCAL = threading.local()


def stream_session() -> requests.Session:
    session = getattr(_STREAM_SESSION_LOCAL, "session", None)

    if session is None:
        session = requests.Session()
        _STREAM_SESSION_LOCAL.session = session

    return session


def stream_url_rejection(url: str) -> Optional[str]:
    try:
        parsed_url = urlsplit(url)
    except ValueError:
        return "invalid stream URL"

    if parsed_url.scheme.lower() not in {"http", "https"} or not parsed_url.hostname:
        return "unsupported stream URL"

    hostname = parsed_url.hostname.rstrip(".").lower()
    if hostname == "localhost" or hostname.endswith(
        (".localhost", ".local", ".internal")
    ):
        return "non-public stream address"

    try:
        address = ipaddress.ip_address(parsed_url.hostname)
        if not address.is_global:
            return "non-public stream address"
    except ValueError:
        pass

    return None


def check_stream(url: str, quality_hint: str = "") -> StreamHealth:
    rejection = stream_url_rejection(url)
    if rejection:
        return StreamHealth(False, 0, rejection)

    try:
        current_url = url

        for redirect_count in range(MAX_STREAM_REDIRECTS + 1):
            response = stream_session().get(
                current_url,
                headers={"Range": f"bytes=0-{MAX_STREAM_CHECK_BYTES - 1}"},
                timeout=STREAM_CHECK_TIMEOUT,
                allow_redirects=False,
                stream=True,
            )

            if not response.is_redirect:
                break

            location = response.headers.get("Location")
            response.close()

            if not location:
                return StreamHealth(False, 0, "redirect has no location")

            current_url = urljoin(current_url, location)
            rejection = stream_url_rejection(current_url)

            if rejection:
                return StreamHealth(False, 0, rejection)

            if redirect_count == MAX_STREAM_REDIRECTS:
                return StreamHealth(False, 0, "too many redirects")

        with response:
            response.raise_for_status()

            if not 200 <= response.status_code < 300:
                return StreamHealth(
                    False,
                    0,
                    f"unexpected HTTP status {response.status_code}",
                )

            body = bytearray()

            for chunk in response.iter_content(chunk_size=64 * 1024):
                if chunk:
                    remaining = MAX_STREAM_CHECK_BYTES - len(body)
                    body.extend(chunk[:remaining])

                    if len(body) >= MAX_STREAM_CHECK_BYTES:
                        break

            if not body:
                return StreamHealth(False, 0, "empty stream response")

            return inspect_stream_content(
                url,
                bytes(body),
                response.headers.get("Content-Type", ""),
                quality_hint,
            )

    except requests.RequestException as exc:
        return StreamHealth(False, 0, f"request failed: {exc}")


def check_streams(
    entries: List[M3UEntry],
    workers: int = STREAM_CHECK_WORKERS,
) -> None:
    if workers < 1:
        raise ValueError("Stream check workers must be at least 1.")

    urls: Dict[str, str] = {}

    for entry in entries:
        key = url_key(entry.url)
        if key and key not in urls:
            urls[key] = entry.url

    results: Dict[str, StreamHealth] = {}

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = {
            executor.submit(check_stream, url): key
            for key, url in urls.items()
        }

        for future in as_completed(futures):
            results[futures[future]] = future.result()

    for entry in entries:
        result = results.get(url_key(entry.url))

        if result is None:
            entry.stream_healthy = False
            entry.stream_quality = 0
            entry.stream_health_reason = "empty stream URL"
            continue

        entry.stream_healthy = result.healthy
        entry.stream_quality = result.quality or quality_height(
            " ".join(
                (
                    entry.original_name,
                    entry.tvg_name,
                    entry.tvg_id,
                    entry.group_title,
                )
            )
        )
        entry.stream_health_reason = result.reason

    healthy_count = sum(result.healthy for result in results.values())

    print(
        f"[health] checked={len(results):,} "
        f"healthy={healthy_count:,} "
        f"failed={len(results) - healthy_count:,}"
    )


# ============================================================
# DEDUPE
# ============================================================

def deduplicate(
    entries: List[M3UEntry],
) -> Tuple[List[M3UEntry], Dict[str, List[M3UEntry]]]:
    grouped: Dict[str, List[M3UEntry]] = defaultdict(list)

    for entry in entries:
        grouped[entry.canonical_id].append(entry)

    winners: List[M3UEntry] = []

    for candidates in grouped.values():
        candidates = [
            entry for entry in candidates if entry.stream_healthy
        ]

        if not candidates:
            continue

        unique_by_url: Dict[str, M3UEntry] = {}

        for entry in candidates:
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

        candidates = list(unique_by_url.values())

        if not candidates:
            continue

        candidates.sort(
            key=stream_selection_key,
            reverse=True,
        )
        winners.append(candidates[0])

    # Different canonical channels may legitimately share one stream URL.
    return winners, grouped


# ============================================================
# EXTINF ATTRIBUTES
# ============================================================

def upsert_extinf_attr(line: str, attr: str, value: str) -> str:
    pattern = re.compile(
        rf'({re.escape(attr)}=")[^"]*(")',
        re.IGNORECASE,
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

    prefix = line[:comma]
    suffix = line[comma:]

    return prefix + f' {attr}="{value}"' + suffix


def remove_extinf_attr(line: str, attr: str) -> str:
    pattern = re.compile(
        rf'\s+{re.escape(attr)}="[^"]*"',
        re.IGNORECASE,
    )
    return pattern.sub("", line, count=1)


# ============================================================
# OUTPUT METADATA
# ============================================================

def prepare_output_entry(
    entry: M3UEntry,
    resolver: CanonicalResolver,
) -> None:
    mapping = resolver.get(entry.canonical_id)

    display_name = clean_display_name(
        entry.canonical_name
        or entry.tvg_name
        or entry.original_name
        or entry.tvg_id
        or entry.canonical_id
    )

    locked_group = priority_group_from_mapping(mapping)

    if locked_group:
        final_group = locked_group
    else:
        final_group = classify_group(entry, mapping)

    entry.canonical_group = final_group

    epg_id = (
        entry.epg_id
        or mapping.get("epg_id")
        or entry.tvg_id
    )

    logo = (
        entry.tvg_logo
        or str(mapping.get("logo", "")).strip()
    )

    line = entry.extinf
    line = upsert_extinf_attr(line, "tvg-id", str(epg_id or ""))
    line = upsert_extinf_attr(line, "tvg-name", display_name)
    line = upsert_extinf_attr(line, "group-title", final_group)

    if logo:
        line = upsert_extinf_attr(line, "tvg-logo", logo)

    if "," in line:
        prefix = line.split(",", 1)[0]
        line = prefix + "," + display_name

    entry.extinf = line


# ============================================================
# GITHUB ACTIONS LOGGING
# ============================================================

def github_notice(title: str, message: str) -> None:
    print(
        "::notice title="
        + str(title).replace("\n", " ")
        + "::"
        + str(message).replace("\n", " ")
    )


def github_warning(title: str, message: str) -> None:
    print(
        "::warning title="
        + str(title).replace("\n", " ")
        + "::"
        + str(message).replace("\n", " ")
    )


def github_error(title: str, message: str) -> None:
    print(
        "::error title="
        + str(title).replace("\n", " ")
        + "::"
        + str(message).replace("\n", " ")
    )


# ============================================================
# FETCH
# ============================================================

class FetchError(RuntimeError):
    pass


def build_headers() -> Dict[str, str]:
    return dict(COMMON_HEADERS)


_VN_PROXY_CACHE: List[str] = []


def fetch_vn_proxies(limit: int = 8) -> List[str]:
    """Fetch free Vietnamese proxies as a last-resort source fallback."""
    global _VN_PROXY_CACHE

    if _VN_PROXY_CACHE:
        return _VN_PROXY_CACHE[:limit]

    try:
        response = requests.get(
            "https://api.proxyscrape.com/v4/free-proxy-list/get"
            "?request=display_proxies&proxy_format=protocolipport"
            "&format=text&country=vn",
            timeout=10,
        )
        _VN_PROXY_CACHE = [
            line.strip()
            for line in response.text.splitlines()
            if line.strip()
        ]
        return _VN_PROXY_CACHE[:limit]
    except Exception:
        return []


def fetch_source(
    session: requests.Session,
    source: str,
    url: str,
    retries: int = 3,
    timeout: Tuple[int, int] = (15, 45),
) -> str:
    last_error: Optional[Exception] = None

    for attempt in range(1, retries + 1):
        try:
            response = session.get(
                url,
                headers=build_headers(),
                timeout=timeout,
                allow_redirects=True,
            )
            response.raise_for_status()
            content = response.content

            if not content:
                raise FetchError(f"{source}: empty response")

            try:
                text = content.decode("utf-8-sig")
            except UnicodeDecodeError:
                text = content.decode("utf-8", errors="replace")

            if "#EXTINF" not in text.upper():
                preview = text[:300].replace("\n", " ")
                raise FetchError(
                    f"{source}: response does not look like M3U: {preview}"
                )

            return text

        except Exception as exc:
            last_error = exc

            if attempt < retries:
                time.sleep(min(2 ** attempt, 8))

    # Last-resort proxy fallback for sources blocked from the current region.
    for proxy in fetch_vn_proxies():
        try:
            response = requests.get(
                url,
                headers=build_headers(),
                timeout=timeout,
                allow_redirects=True,
                proxies={
                    "http": proxy,
                    "https": proxy,
                },
            )
            response.raise_for_status()
            text = response.content.decode("utf-8-sig", errors="replace")

            if "#EXTINF" in text.upper():
                return text

        except Exception:
            continue

    raise FetchError(f"Unable to fetch {source}: {last_error}")


# ============================================================
# RENDER
# ============================================================

def build_header() -> str:
    return (
        '#EXTM3U '
        'url-tvg='
        '"https://lichphatsong.io.vn/epg.xml"'
    )


def render_m3u(entries: List[M3UEntry]) -> str:
    lines = [build_header()]

    for entry in entries:
        lines.append(entry.extinf)
        lines.extend(entry.extra_lines)
        lines.append(entry.url)

    return "\n".join(lines) + "\n"


# ============================================================
# SORT
# ============================================================

GROUP_ORDER = {
    FINAL_GROUPS["VTV"]: 10,
    FINAL_GROUPS["HTV"]: 20,
    FINAL_GROUPS["SCTV"]: 30,
    FINAL_GROUPS["VTVCAB"]: 40,
    FINAL_GROUPS["HTVC"]: 50,
    FINAL_GROUPS["THIET_YEU"]: 60,
    FINAL_GROUPS["DIA_PHUONG"]: 70,
    FINAL_GROUPS["SU_KIEN"]: 80,
    FINAL_GROUPS["THE_THAO"]: 90,
    FINAL_GROUPS["PHIM"]: 100,
    FINAL_GROUPS["THIEU_NHI"]: 110,
    FINAL_GROUPS["AM_NHAC"]: 120,
    FINAL_GROUPS["TIN_TUC"]: 130,
    FINAL_GROUPS["QUOC_TE"]: 140,
    FINAL_GROUPS["KHAC"]: 900,
}


def natural_key(value: str):
    return [
        int(part) if part.isdigit() else part.lower()
        for part in re.split(r"(\d+)", value)
    ]


def sort_entries(entries: List[M3UEntry]) -> List[M3UEntry]:
    return sorted(
        entries,
        key=lambda entry: (
            GROUP_ORDER.get(entry.canonical_group, 999),
            natural_key(
                entry.canonical_name
                or entry.tvg_name
                or entry.original_name
            ),
            entry.canonical_id,
        ),
    )


# ============================================================
# VALIDATION
# ============================================================

def validate_output(entries: List[M3UEntry]) -> None:
    if not entries:
        raise RuntimeError(
            "Optimizer produced ZERO channels. Refusing to overwrite output."
        )

    ids = [entry.canonical_id for entry in entries]
    duplicates = [
        item
        for item, count in Counter(ids).items()
        if count > 1
    ]

    if duplicates:
        raise RuntimeError(
            "Canonical deduplication failed. "
            f"Duplicate IDs: {duplicates[:20]}"
        )


# ============================================================
# DIAGNOSTICS
# ============================================================

def print_statistics(
    raw_counts: Dict[str, int],
    after_filter: Dict[str, int],
    entries: List[M3UEntry],
    grouped: Dict[str, List[M3UEntry]],
    removed_counts: Dict[str, Counter],
) -> None:
    print(f"[final] channels={len(entries):,}")


# ============================================================
# MAIN OPTIMIZE
# ============================================================

def optimize(
    mapping_path: Path,
    output_path: Path,
    check_workers: int = STREAM_CHECK_WORKERS,
) -> None:
    resolver = CanonicalResolver(mapping_path)

    session = requests.Session()
    adapter = requests.adapters.HTTPAdapter(
        pool_connections=10,
        pool_maxsize=10,
        max_retries=0,
    )
    session.mount("http://", adapter)
    session.mount("https://", adapter)

    all_entries: List[M3UEntry] = []
    raw_counts: Dict[str, int] = {}
    after_filter: Dict[str, int] = {}
    removed_counts: Dict[str, Counter] = defaultdict(Counter)

    # FETCH + PARSE + FILTER
    for source, url in SOURCE_URLS.items():
        try:
            text = fetch_source(session, source, url)
            entries = parse_m3u(text, source)
            raw_counts[source] = len(entries)

            kept: List[M3UEntry] = []

            for entry in entries:
                if should_remove(entry):
                    reason = filter_reason(entry)
                    removed_counts[source][reason] += 1
                    continue

                kept.append(entry)

            after_filter[source] = len(kept)

            print(
                f"[{source}] fetch=ok "
                f"list={len(kept):,}"
            )

            all_entries.extend(kept)

        except Exception as exc:
            print(
                f"[{source}] fetch=FAILED: {exc}",
                file=sys.stderr,
            )
            raw_counts[source] = 0
            after_filter[source] = 0

    if not all_entries:
        raise RuntimeError("All remote sources failed or were empty.")

    print(f"[list] total={len(all_entries):,}")

    # CANONICALIZE BEFORE DEDUPE
    for entry in all_entries:
        apply_canonical(entry, resolver)

    canonical_sources = defaultdict(set)

    for entry in all_entries:
        canonical_sources[entry.canonical_id].add(entry.source)

    collisions = {
        canonical_id: sources
        for canonical_id, sources in canonical_sources.items()
        if len(sources) > 1
    }

    print(
        f"[canonical] merged={len(collisions):,} "
        f"total={len(canonical_sources):,}"
    )

    # Check every unique candidate URL before choosing a channel stream.
    check_streams(all_entries, workers=check_workers)

    # Keep one healthy, highest-quality stream per canonical channel.
    final_entries, grouped = deduplicate(all_entries)

    # OUTPUT METADATA / GROUP LOCK
    for entry in final_entries:
        prepare_output_entry(entry, resolver)

    # SORT + VALIDATE
    final_entries = sort_entries(final_entries)
    validate_output(final_entries)

    # STATISTICS
    print_statistics(
        raw_counts,
        after_filter,
        final_entries,
        grouped,
        removed_counts,
    )

    # RENDER
    output_text = render_m3u(final_entries)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_suffix(output_path.suffix + ".tmp")
    tmp_path.write_text(output_text, encoding="utf-8")
    tmp_path.replace(output_path)

    print(f"[OK] written {output_path}")


# ============================================================
# CLI
# ============================================================

def parse_args():
    parser = argparse.ArgumentParser(
        description=(
            "Fetch remote IPTV M3U sources, canonicalize, "
            "deduplicate and generate final playlist."
        )
    )

    parser.add_argument(
        "--mapping",
        default=str(DEFAULT_MAPPING),
        help=f"Canonical mapping. Default: {DEFAULT_MAPPING}",
    )

    parser.add_argument(
        "--output",
        default=str(DEFAULT_OUTPUT),
        help=f"M3U output. Default: {DEFAULT_OUTPUT}",
    )

    parser.add_argument(
        "--check-workers",
        type=int,
        default=STREAM_CHECK_WORKERS,
        help=(
            "Maximum concurrent stream health checks. "
            f"Default: {STREAM_CHECK_WORKERS}"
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
        )
        return 0

    except KeyboardInterrupt:
        print("\n[ABORTED] Interrupted.", file=sys.stderr)
        return 130

    except Exception as exc:
        print(f"\n[FATAL] {exc}", file=sys.stderr)
        github_error("Optimizer failed", str(exc))
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
