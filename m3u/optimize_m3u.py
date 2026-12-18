#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
IPTV M3U Optimizer (Minimal & Clean)

Pipeline:
    fetch -> parse -> filter (radio/update/pirate/BLV/fixtures)
    -> health check -> canonicalize -> dedupe
    -> priority group lock -> event/content classify -> sort -> validate -> render
"""

from __future__ import annotations

import argparse
import concurrent.futures
from collections import Counter, defaultdict
from dataclasses import dataclass, field
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
import hashlib
from pathlib import Path
import re
import sys
import time
import unicodedata
from typing import Dict, Iterable, List, Optional, Set, Tuple
from urllib.parse import quote, urlparse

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
    "vietmitv": (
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
    "easport": "https://livesport.s.gy/easport",
}

SOURCE_PRIORITY = {
    "vmttv": 500,
    "vietmitv": 400,
    "dltivi": 300,
    "iptv-org": 200,
    "easport": 100,
}

SOURCE_UPDATED_AT: Dict[str, float] = {}

DALVIK_UA = "Dalvik/2.1.0 (Linux; U; Android 10; K)"
EASPORT_UA_CANDIDATES = (
    "okhttp/4.9.3",
    "ExoPlayerLib/2.18.1 (Linux;Android 12) ExoPlayerLib/2.18.1",
    "Mozilla/5.0 (Linux; Android 12; Android TV; Build/RTKS1.220523.001) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 TV Safari/537.36",
    DALVIK_UA,
)
COMMON_HEADERS = {
    "Accept": "*/*",
    "Connection": "keep-alive",
    "Accept-Encoding": "gzip, deflate",
}


# ============================================================
# GROUPS (Priority groups are HARD LOCKED)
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


# ============================================================
# FILTER RULES
# Keep: Official TV channels, Event channels, Sports group channels.
# Block: Radio, Update lines, Pirate HLS / BLV / Gambling / Fixtures.
# ============================================================

UPDATE_GROUP_RE = re.compile(r"^\s*update\s+\d{1,2}:\d{2}\b.*$", re.IGNORECASE)
UPDATE_ENTRY_RE = re.compile(
    r"^\s*(?:updated?|update)\s+(?:\d{1,2}:\d{2}|\d{1,2}[/-]\d{1,2})\b",
    re.IGNORECASE,
)
RADIO_RE = re.compile(
    r"(\bradio\b|\bfm\b|\bam\b|\bvov\d*[a-z0-9]*\b|phat\s*thanh|phát\s*thanh)",
    re.IGNORECASE,
)

EXCLUDED_GROUPS_BY_SOURCE = {
    "vmttv": {
        "live events",
        "radio",
        "uk radio",
        "israel",
        "han quoc",
        "trung quoc",
        "thai lan",
        "cola tv",
        "cola tv sv2",
        "phao hoa tv",
    },
    "vietmitv": set(),
    "dltivi": {"vov"},
    "easport": {"info", "live", "matches", "fixtures"},
}

PIRATE_BRAND_TOKENS = (
    "vsbet",
    "colatv",
    "colatvsv2",
    "liveevents",
    "socolive",
    "xoilac",
    "vebo",
    "cakhiatv",
    "cakhia",
    "mitom",
    "rakhoi",
    "thapcam",
    "banthang",
    "90phut",
    "vaoroi",
    "ibongda",
    "doxe",
    "ngoac",
    "luongson",
    "okchoi",
    "bongda66",
    "kpluslau",
)

PIRATE_DOMAINS = (
    "msdht.app",
    "phaohoa.live",
    "phaohoa1.live",
    "xoilac",
    "vebo",
    "cakhia",
    "mitom",
    "rakhoi",
    "thapcam",
    "socolive",
    "luongson",
    "okchoi",
)

PIRATE_LOGO_MARKERS = (
    "colatv_logo",
    "phaohoa1.live",
    "socolive",
    "xoilac",
)

BLV_NAME_RE = re.compile(
    r"(?:^|\b)(?:blv|binh\s*luan\s*vien|bình\s*luận\s*viên|"
    r"soi\s*keo|soi\s*kèo|nhan\s*dinh|nhận\s*định|keo\s*nha\s*cai|kèo\s*nhà\s*cái)\b",
    re.IGNORECASE,
)

SPORT_FIXTURE_RE = re.compile(
    r"(?:\bvs\.?\b|\bv\b|\bft\b|\bht\b|\blive\s*match\b|"
    r"\btruc\s*tiep\s*bong\s*da\b|\btrực\s*tiếp\s*bóng\s*đá\b)"
    r".*(?:\bfc\b|\bunited\b|\bcity\b|\bclub\b|\bcup\b|\bleague\b|\bchampionship\b|[⚽🏀🏐🏈⚾🎾🏉🥊🏆])",
    re.IGNORECASE,
)

ILLEGAL_HLS_PATH_RE = re.compile(
    r"/(?:match|fixture|stream-?blv|blv|bet|odds|promo)(?:/|$|[?#])",
    re.IGNORECASE,
)


# ============================================================
# TEXT NORMALIZATION
# ============================================================

def strip_accents(value: str) -> str:
    value = value.replace("Đ", "D").replace("đ", "d")
    return "".join(
        c for c in unicodedata.normalize("NFD", value) if unicodedata.category(c) != "Mn"
    )


def normalize_text(value: str) -> str:
    if not value:
        return ""
    value = str(value).strip()
    for ch in ("_", "-", ".", "@", "/", "|"):
        value = value.replace(ch, " ")
    value = strip_accents(value).lower()
    value = re.sub(r"\[[^\]]*\]", " ", value)
    value = re.sub(
        r"\b(uhd|fhd|fullhd|hd|sd|2k|4k|8k|240p|360p|480p|576p|720p|1080p|1440p|2160p|geo\s*blocked)\b",
        " ",
        value,
        flags=re.IGNORECASE,
    )
    return re.sub(r"\s+", " ", value).strip()


def compact(value: str) -> str:
    return re.sub(r"[^a-z0-9]+", "", normalize_text(value))


def clean_display_name(name: str) -> str:
    return re.sub(r"\s+", " ", (name or "").strip())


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


def detect_province_number(texts: Iterable[str]) -> Optional[str]:
    combined = compact(" ".join(t for t in texts if t))
    if not combined:
        return None
    slug_match = _PROVINCE_SLUG_RE.search(combined)
    if not slug_match:
        return None
    number_match = _NUMBER_RE.search(combined)
    return slug_match.group(0) + (number_match.group(0) if number_match else "1")


# ============================================================
# DATA MODEL & PARSER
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
    canonical_score: int = 0
    canonical_reason: str = ""
    canonical_name: str = ""
    canonical_group: str = ""
    epg_id: str = ""
    source_score: int = 0


ATTR_RE = re.compile(r'([A-Za-z0-9_-]+)="([^"]*)"')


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
            attrs = {m.group(1).lower(): m.group(2) for m in ATTR_RE.finditer(current_extinf)}
            comma_pos = current_extinf.find(",")
            duration = current_extinf[len("#EXTINF:"):comma_pos].strip() if comma_pos >= 0 else "-1"
            display = current_extinf.split(",", 1)[1].strip() if comma_pos >= 0 else ""
            entries.append(
                M3UEntry(
                    source=source,
                    extinf=current_extinf,
                    url=line,
                    extra_lines=list(current_extra),
                    duration=duration,
                    original_name=display,
                    tvg_id=attrs.get("tvg-id", ""),
                    tvg_name=attrs.get("tvg-name", ""),
                    tvg_logo=attrs.get("tvg-logo", ""),
                    group_title=attrs.get("group-title", ""),
                    source_score=SOURCE_PRIORITY.get(source, 0),
                )
            )
            current_extinf = None
            current_extra = []
        else:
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
        self.ambiguous_exact: Set[str] = set()
        self.ambiguous_compact: Set[str] = set()
        self.vtvcab_number_index: Dict[int, str] = {}
        self.province_number_index: Dict[str, str] = {}
        self.local_auto_index: Dict[str, str] = {}
        self.load()

    def load(self) -> None:
        if not self.mapping_path.exists():
            raise FileNotFoundError(f"Canonical mapping not found: {self.mapping_path}")
        with self.mapping_path.open("r", encoding="utf-8") as f:
            data = yaml.safe_load(f) or {}
        if "channels" in data:
            data = data["channels"]
        if not isinstance(data, dict):
            raise ValueError("canonical_channels.yml must contain a 'channels' mapping.")

        for canonical_id, raw in data.items():
            raw = raw if isinstance(raw, dict) else {}
            cid = str(canonical_id).strip()
            self.channels[cid] = raw

            aliases: List[str] = [cid]
            if raw.get("name"):
                aliases.append(str(raw["name"]))
            for field_name in ("aliases", "provider_names"):
                val = raw.get(field_name, [])
                if isinstance(val, str):
                    aliases.append(val)
                elif isinstance(val, list):
                    aliases.extend(str(x) for x in val)

            for alias in aliases:
                self._register_alias(str(alias), cid)

            if raw.get("vtvcab_number") is not None:
                try:
                    self.vtvcab_number_index[int(raw["vtvcab_number"])] = cid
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
        match = re.search(r"\bvtv\s*cab\s*(\d+)\b", normalize_text(value), re.I)
        if match:
            return int(match.group(1))
        match = re.fullmatch(r"vtvcab(\d+)", compact(value))
        return int(match.group(1)) if match else None

    def detect_known_family(self, values: Iterable[str]) -> Optional[str]:
        for value in values:
            key = compact(value)
            if not key:
                continue
            for prefix in ("vtv", "htv", "sctv"):
                match = re.fullmatch(rf"{prefix}(\d+)", key)
                if match and f"{prefix}{match.group(1)}" in self.channels:
                    return f"{prefix}{match.group(1)}"
        return None

    def resolve(self, entry: M3UEntry) -> Tuple[Optional[str], int, str]:
        candidates = (
            ("tvg-id", entry.tvg_id, 100),
            ("name", entry.original_name, 90),
            ("tvg-name", entry.tvg_name, 90),
            ("group-title", entry.group_title, 80),
        )
        for reason, value, score in candidates:
            key = normalize_text(value)
            if key and key not in self.ambiguous_exact and key in self.alias_exact:
                return self.alias_exact[key], score, f"{reason}:exact"

        for reason, value, score in candidates:
            key = compact(value)
            if key and key not in self.ambiguous_compact and key in self.alias_compact:
                return self.alias_compact[key], score - 5, f"{reason}:compact"

        for reason, value, _ in candidates:
            number = self.detect_vtvcab_number(value)
            if number is not None and number in self.vtvcab_number_index:
                return self.vtvcab_number_index[number], 95, f"{reason}:vtvcab_number:{number}"

        family = self.detect_known_family(v for _, v, _ in candidates)
        if family:
            return family, 70, "known_family"

        province_key = detect_province_number(v for _, v, _ in candidates)
        if province_key:
            if province_key in self.province_number_index:
                return self.province_number_index[province_key], 65, f"province_number:{province_key}"
            auto_id = self.local_auto_index.setdefault(province_key, f"local_auto_{province_key}")
            return auto_id, 60, f"province_number_auto:{province_key}"

        return None, 0, "unknown"

    def get(self, canonical_id: str) -> dict:
        return self.channels.get(canonical_id, {})


# ============================================================
# FILTERING (Keep Events & Sports Group; Block Pirate / BLV / Fixtures)
# ============================================================

def detect_filter_reason(entry: M3UEntry) -> Optional[str]:
    group = normalize_text(entry.group_title)
    text = " ".join([entry.group_title, entry.tvg_id, entry.tvg_name, entry.original_name])
    norm_text = normalize_text(text)
    compact_text = compact(text)
    url_lower = (entry.url or "").strip().lower()
    logo_lower = (entry.tvg_logo or "").lower()

    if UPDATE_GROUP_RE.match(entry.group_title or "") or any(
        UPDATE_ENTRY_RE.match(v or "")
        for v in (entry.group_title, entry.tvg_id, entry.tvg_name, entry.original_name)
    ):
        return "UPDATE"

    if RADIO_RE.search(text):
        return "RADIO"

    if entry.source == "vmttv" and ("liveevents" in compact_text or "colatvsv2" in compact_text):
        return "VMTTV_BLOCKED"

    if any(tok in compact_text for tok in PIRATE_BRAND_TOKENS):
        return "PIRATE_BRAND"

    if BLV_NAME_RE.search(norm_text):
        return "BLV_STREAM"

    if SPORT_FIXTURE_RE.search(text):
        return "SPORT_FIXTURE"

    parsed = urlparse(url_lower)
    if any(dom in (parsed.netloc or "") or dom in url_lower for dom in PIRATE_DOMAINS):
        return "PIRATE_DOMAIN"

    if any(marker in logo_lower for marker in PIRATE_LOGO_MARKERS):
        return "PIRATE_LOGO"

    if ILLEGAL_HLS_PATH_RE.search(parsed.path or ""):
        return "PIRATE_HLS_PATH"

    if group in EXCLUDED_GROUPS_BY_SOURCE.get(entry.source, set()):
        return f"EXCLUDED_GROUP:{group}"

    return None


# ============================================================
# CLASSIFICATION (Priority Lock + Events + Sports + Content)
# ============================================================

def apply_canonical(entry: M3UEntry, resolver: CanonicalResolver) -> None:
    cid, score, reason = resolver.resolve(entry)
    if cid:
        mapping = resolver.get(cid)
        entry.canonical_id = cid
        entry.canonical_score = score
        entry.canonical_reason = reason
        entry.canonical_name = str(mapping.get("name", "")).strip()
        entry.canonical_group = str(mapping.get("group", "")).strip()
        entry.epg_id = str(mapping.get("epg_id", "")).strip()
        return

    identity = compact(entry.tvg_id or entry.tvg_name or entry.original_name or entry.url)
    entry.canonical_id = f"local-{hashlib.sha1(identity.encode('utf-8')).hexdigest()[:12]}"
    entry.canonical_score = 10
    entry.canonical_reason = "local_identity"


def priority_group_from_mapping(mapping: dict) -> Optional[str]:
    group_key = str(mapping.get("group", "")).strip()
    return FINAL_GROUPS[group_key] if group_key in PRIORITY_GROUPS else None


def is_event_channel(entry: M3UEntry, mapping: dict) -> bool:
    if priority_group_from_mapping(mapping):
        return False
    if str(mapping.get("group", "")).strip() == "SU_KIEN":
        return True
    text = normalize_text(" ".join([
        entry.group_title, entry.tvg_id, entry.tvg_name, entry.original_name,
        str(mapping.get("name", "")), str(mapping.get("provider", "")),
    ]))
    if "vtvprime" in compact(text) or "vtv prime" in text:
        return True
    if any(p in text for p in ("tv360 su kien", "tv360 event", "fpt su kien", "fpt play su kien", "fpt event")):
        return True
    if re.search(r"\b(su kien|event)\b", text):
        return True
    return "home_event" in (entry.tvg_logo or "").lower()


def classify_group(entry: M3UEntry, mapping: dict) -> str:
    locked = priority_group_from_mapping(mapping)
    if locked:
        return locked

    provider = normalize_text(str(mapping.get("provider", "")))
    if provider.upper() in PRIORITY_GROUPS:
        return FINAL_GROUPS[provider.upper()]

    text = normalize_text(" ".join([entry.tvg_id, entry.tvg_name, entry.original_name, entry.group_title]))
    compact_text = compact(text)

    if re.search(r"\bvtv\s*\d+\b", text):
        return FINAL_GROUPS["VTV"]
    if re.search(r"\bhtv\s*\d+\b", text):
        return FINAL_GROUPS["HTV"]
    if re.search(r"\bsctv\b", text):
        return FINAL_GROUPS["SCTV"]
    if "htvc" in compact_text:
        return FINAL_GROUPS["HTVC"]
    if "vtvcab" in compact_text:
        return FINAL_GROUPS["VTVCAB"]

    on_patterns = (
        "on football", "on sports+", "on sports plus", "on sports news", "on sports",
        "on golf", "on phim viet", "on movies", "on cine", "on vie giai tri",
        "on vie dramas", "on echannel", "on style", "on kids", "on bibi",
        "on info tv", "on o2tv", "on life", "on music", "on vfamily",
        "on trending", "on homeshopping",
    )
    if any(p in text for p in on_patterns):
        return FINAL_GROUPS["VTVCAB"]

    if any(re.search(p, text) for p in (r"\bqpvn\b", r"\bquoc phong\b", r"\bantv\b", r"\ban ninh\b")):
        return FINAL_GROUPS["THIET_YEU"]

    if is_event_channel(entry, mapping):
        return FINAL_GROUPS["SU_KIEN"]

    local_identity = normalize_text(" ".join([entry.tvg_id, entry.tvg_name, entry.original_name]))
    if any(slug in compact(local_identity) for slug in LOCAL_PROVINCE_SLUGS) or "dai ptth" in local_identity:
        return FINAL_GROUPS["DIA_PHUONG"]

    for group_key, keywords in (
        ("THE_THAO", ("the thao", "sport", "sports", "football", "soccer", "basketball", "tennis", "volleyball", "golf", "racing", "motogp", "formula 1", "f1")),
        ("PHIM", ("phim", "movie", "movies", "cinema", "film", "tvb", "in the box")),
        ("THIEU_NHI", ("thieu nhi", "kids", "kid", "children", "cartoon", "animation", "baby")),
        ("AM_NHAC", ("am nhac", "music", "mtv", "karaoke", "box hits")),
        ("TIN_TUC", ("tin tuc", "news", "bbc news", "cnn", "al jazeera", "bloomberg", "cctv", "sbs", "mbc", "tvn")),
        ("QUOC_TE", ("quoc te", "international", "world", "korea", "japan", "china", "thai", "uk", "usa", "france")),
    ):
        if any(k in text for k in keywords):
            return FINAL_GROUPS[group_key]

    return FINAL_GROUPS["KHAC"]


# ============================================================
# DEDUPE, FETCH, HEALTH, RENDER
# ============================================================

def normalize_url(url: str) -> str:
    return re.sub(r"\s+", "", url.strip())


def metadata_bonus(entry: M3UEntry) -> int:
    return (
        (5 if entry.tvg_logo else 0)
        + (5 if entry.tvg_id else 0)
        + (5 if entry.tvg_name else 0)
        + (2 if entry.group_title else 0)
        + (3 if entry.extra_lines else 0)
    )


def winner_score(entry: M3UEntry) -> Tuple[int, int, float, int, int]:
    updated_at = SOURCE_UPDATED_AT.get(entry.source)
    return (
        entry.canonical_score,
        1 if updated_at is not None else 0,
        float(updated_at or 0.0),
        entry.source_score or SOURCE_PRIORITY.get(entry.source, 0),
        metadata_bonus(entry),
    )


def deduplicate(entries: List[M3UEntry]) -> List[M3UEntry]:
    grouped: Dict[str, List[M3UEntry]] = defaultdict(list)
    for entry in entries:
        grouped[entry.canonical_id].append(entry)

    winners: List[M3UEntry] = []
    for candidates in grouped.values():
        by_url: Dict[str, M3UEntry] = {}
        for entry in candidates:
            key = normalize_url(entry.url).lower()
            if key and (key not in by_url or winner_score(entry) > winner_score(by_url[key])):
                by_url[key] = entry
        if by_url:
            winners.append(max(by_url.values(), key=winner_score))
    return winners


def upsert_extinf_attr(line: str, attr: str, value: str) -> str:
    pattern = re.compile(rf'({re.escape(attr)}=")[^"]*(")', re.IGNORECASE)
    if pattern.search(line):
        return pattern.sub(lambda m: m.group(1) + value + m.group(2), line, count=1)
    comma = line.find(",")
    return line if comma < 0 else f'{line[:comma]} {attr}="{value}"{line[comma:]}'


def prepare_output_entry(entry: M3UEntry, resolver: CanonicalResolver) -> None:
    mapping = resolver.get(entry.canonical_id)
    display_name = clean_display_name(
        entry.canonical_name or entry.tvg_name or entry.original_name or entry.tvg_id or entry.canonical_id
    )
    entry.canonical_group = classify_group(entry, mapping)
    epg_id = entry.epg_id or mapping.get("epg_id") or entry.tvg_id
    logo = entry.tvg_logo or str(mapping.get("logo", "")).strip()

    line = upsert_extinf_attr(entry.extinf, "tvg-id", str(epg_id or ""))
    line = upsert_extinf_attr(line, "tvg-name", display_name)
    line = upsert_extinf_attr(line, "group-title", entry.canonical_group)
    if logo:
        line = upsert_extinf_attr(line, "tvg-logo", logo)
    if "," in line:
        line = f"{line.split(',', 1)[0]},{display_name}"
    entry.extinf = line


def github_file_last_commit(raw_url: str, session: requests.Session) -> Optional[float]:
    try:
        match = re.match(r"^https?://raw\.githubusercontent\.com/([^/]+)/([^/]+)/(.+)$", raw_url.strip(), re.I)
        if not match:
            return None
        owner, repo, remainder = match.groups()
        for prefix in ("refs/heads/", "refs/tags/"):
            if remainder.startswith(prefix):
                remainder = remainder[len(prefix):]
        branch, file_path = remainder.split("/", 1)
        api_url = (
            f"https://api.github.com/repos/{owner}/{repo}/commits"
            f"?path={quote(file_path, safe='/')}&sha={quote(branch, safe='')}&per_page=1"
        )
        resp = session.get(
            api_url,
            headers={"Accept": "application/vnd.github+json", "User-Agent": "IPTV-M3U-Optimizer"},
            timeout=(5, 10),
        )
        resp.raise_for_status()
        payload = resp.json()
        if not payload:
            return None
        commit = payload[0].get("commit", {})
        date_text = (commit.get("committer") or commit.get("author") or {}).get("date")
        if not date_text:
            return None
        parsed = datetime.fromisoformat(date_text.replace("Z", "+00:00"))
        return (parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)).timestamp()
    except Exception:
        return None


def fetch_source(session: requests.Session, source: str, url: str, retries: int = 3) -> str:
    last_error: Optional[Exception] = None
    attempts = max(retries, len(EASPORT_UA_CANDIDATES)) if source == "easport" else retries
    for attempt in range(1, attempts + 1):
        ua = EASPORT_UA_CANDIDATES[(attempt - 1) % len(EASPORT_UA_CANDIDATES)] if source == "easport" else DALVIK_UA
        headers = dict(COMMON_HEADERS)
        headers["User-Agent"] = ua
        if source == "easport":
            headers.update({"Referer": "https://livesport.s.gy/", "Origin": "https://livesport.s.gy"})
        try:
            resp = session.get(url, headers=headers, timeout=(15, 45), allow_redirects=True)
            resp.raise_for_status()
            last_modified = resp.headers.get("Last-Modified")
            if last_modified:
                try:
                    SOURCE_UPDATED_AT[source] = parsedate_to_datetime(last_modified).timestamp()
                except Exception:
                    pass
            text = resp.content.decode("utf-8-sig", errors="replace")
            if "#EXTINF" not in text.upper():
                raise RuntimeError(f"{source}: invalid M3U response")
            if source not in SOURCE_UPDATED_AT:
                updated = github_file_last_commit(url, session)
                if updated:
                    SOURCE_UPDATED_AT[source] = updated
            return text
        except Exception as exc:
            last_error = exc
            if attempt < attempts:
                time.sleep(min(2 ** attempt, 8))
    raise RuntimeError(f"Unable to fetch {source}: {last_error}")


_HEALTH_CACHE: Dict[str, Optional[bool]] = {}


def stream_is_alive(url: str, timeout: Tuple[int, int] = (3, 5)) -> Optional[bool]:
    url = normalize_url(url)
    if not url:
        return False
    if not url.lower().startswith(("http://", "https://")):
        return None
    if url in _HEALTH_CACHE:
        return _HEALTH_CACHE[url]

    headers = {"User-Agent": DALVIK_UA, "Accept": "*/*", "Connection": "close"}
    result: Optional[bool] = None
    try:
        resp = requests.head(url, headers=headers, timeout=timeout, allow_redirects=True)
        code = resp.status_code
        resp.close()
        if 200 <= code < 400:
            result = True
        elif code not in (401, 403, 405, 501):
            result = False
    except requests.RequestException:
        result = None

    if result is not True:
        try:
            get_headers = dict(headers)
            get_headers["Range"] = "bytes=0-0"
            resp = requests.get(url, headers=get_headers, timeout=timeout, allow_redirects=True, stream=True)
            code = resp.status_code
            resp.close()
            if 200 <= code < 400:
                result = True
            elif code in (401, 403, 429):
                result = None
            else:
                result = False
        except requests.RequestException:
            result = False

    _HEALTH_CACHE[url] = result
    return result


def filter_dead_streams(entries: List[M3UEntry], max_workers: int = 16) -> List[M3UEntry]:
    urls = list(dict.fromkeys(normalize_url(e.url) for e in entries if e.url))
    if not urls:
        return []
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
        results = list(pool.map(stream_is_alive, urls))
    status = dict(zip(urls, results))
    return [e for e in entries if status.get(normalize_url(e.url)) is not False]


def natural_key(value: str):
    return [int(p) if p.isdigit() else p.lower() for p in re.split(r"(\d+)", value)]


def sort_entries(entries: List[M3UEntry]) -> List[M3UEntry]:
    return sorted(
        entries,
        key=lambda e: (
            GROUP_ORDER.get(e.canonical_group, 999),
            natural_key(e.canonical_name or e.tvg_name or e.original_name),
            e.canonical_id,
        ),
    )


def validate_output(entries: List[M3UEntry]) -> None:
    if not entries:
        raise RuntimeError("Optimizer produced ZERO channels.")
    dupes = [k for k, c in Counter(e.canonical_id for e in entries).items() if c > 1]
    if dupes:
        raise RuntimeError(f"Duplicate canonical IDs: {dupes[:20]}")


def render_m3u(entries: List[M3UEntry]) -> str:
    lines = ['#EXTM3U url-tvg="https://lichphatsong.io.vn/epg.xml"']
    for entry in entries:
        lines.append(entry.extinf)
        lines.extend(entry.extra_lines)
        lines.append(entry.url)
    return "\n".join(lines) + "\n"


def optimize(mapping_path: Path, output_path: Path, skip_health: bool = False) -> None:
    resolver = CanonicalResolver(mapping_path)
    session = requests.Session()
    adapter = requests.adapters.HTTPAdapter(pool_connections=10, pool_maxsize=10, max_retries=0)
    session.mount("http://", adapter)
    session.mount("https://", adapter)

    all_entries: List[M3UEntry] = []
    removed: Counter = Counter()

    for source, url in SOURCE_URLS.items():
        try:
            text = fetch_source(session, source, url)
            for entry in parse_m3u(text, source):
                reason = detect_filter_reason(entry)
                if reason:
                    removed[reason] += 1
                    continue
                all_entries.append(entry)
        except Exception as exc:
            print(f"[{source}] fetch=FAILED: {exc}", file=sys.stderr)

    if not all_entries:
        raise RuntimeError("All remote sources failed or were empty.")

    if not skip_health:
        all_entries = filter_dead_streams(all_entries)
        if not all_entries:
            raise RuntimeError("All fetched stream URLs failed health check.")

    for entry in all_entries:
        apply_canonical(entry, resolver)

    final_entries = deduplicate(all_entries)
    for entry in final_entries:
        prepare_output_entry(entry, resolver)

    final_entries = sort_entries(final_entries)
    validate_output(final_entries)

    output_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = output_path.with_suffix(output_path.suffix + ".tmp")
    tmp_path.write_text(render_m3u(final_entries), encoding="utf-8")
    tmp_path.replace(output_path)
    print(f"[OK] written {output_path} channels={len(final_entries)} removed={dict(removed)}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Minimal IPTV M3U optimizer.")
    parser.add_argument("--mapping", default=str(DEFAULT_MAPPING))
    parser.add_argument("--output", default=str(DEFAULT_OUTPUT))
    parser.add_argument("--skip-health", action="store_true")
    args = parser.parse_args()
    try:
        optimize(Path(args.mapping), Path(args.output), skip_health=args.skip_health)
        return 0
    except Exception as exc:
        print(f"[FATAL] {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
