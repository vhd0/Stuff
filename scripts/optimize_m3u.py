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
    Đặc Biệt
    Địa phương
    Quốc tế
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

IPTV_ORG_CHANNELS_API_URL = "https://iptv-org.github.io/api/channels.json"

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
    "THIET_YEU": "⭐ Đặc Biệt",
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
    "QUOC_TE",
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
    "tv360",
    "fptplay",
    "fpt play",
    "vtvprime",
    "vtv prime",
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
# TEXT NORMALIZATION
# ============================================================

def strip_accents(value: str) -> str:
    """
    BUG DA SUA:

    Chu "Đ"/"đ" (U+0110/U+0111) la 1 CHU CAI RIENG BIET trong bang chu
    cai tieng Viet, KHONG phai "D" ghep dau nhu a/à/á... Python's
    unicodedata.normalize("NFD", ...) KHONG the tach duoc chu nay ra
    thanh "D" + dau (vi no khong co compatibility decomposition), nen
    "Đà Nẵng" truoc day bi strip thanh "đa nang" (con nguyen chu "đ")
    thay vi "da nang" nhu mong doi.

    Hau qua thuc te: TAT CA cac tinh/thanh bat dau bang "Đ" (Đà Nẵng,
    Đồng Nai, Đồng Tháp, Điện Biên, Đắk Lắk, Đắk Nông...) VA moi cum tu
    "Đài PTTH" deu KHONG khop duoc voi local_keywords (viet bang "d"
    thuong), khien hang loat kenh dia phuong that bi roi nham vao
    "📦 Khac". Day la nguyen nhan goc gay ra phan lon loi phan loai dia
    phuong sai trong ban build truoc.

    Fix: thay "Đ"/"đ" -> "D"/"d" TRUOC khi chay NFD, vi day la 2 ky tu
    DUY NHAT trong bang chu cai tieng Viet co van de nay (moi nguyen am
    co dau khac deu duoc NFD tach dung).
    """
    value = value.replace("Đ", "D").replace("đ", "d")

    value = unicodedata.normalize("NFD", value)

    return "".join(
        c
        for c in value
        if unicodedata.category(c) != "Mn"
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

    value = value.replace("_", " ")
    value = value.replace("-", " ")
    value = value.replace(".", " ")
    value = value.replace("@", " ")
    value = value.replace("/", " ")
    value = value.replace("|", " ")

    value = strip_accents(value)
    value = value.lower()

    value = re.sub(r"\s+", " ", value)

    # Remove quality suffixes only as standalone tokens.
    #
    # BUG DA SUA (1): danh sach cu thieu "480p" (va vai do phan giai
    # khac) khien so "48" tu "(480p)" bi LOT vao ket qua
    # detect_province_number() nhu la "so kenh" gia.
    #
    # BUG DA SUA (2): hau to domain ".vn" xuat hien RAT PHO BIEN trong
    # tvg-id kieu nguon dltivi/iptv-org (vd "SCTV6.vn@SD",
    # "AnNinhTV.vn@HD") nhung KHONG duoc loai bo, khien chuoi da nen con
    # dinh them "vn" o cuoi (vd "sctv6vn" thay vi "sctv6"), lam
    # detect_known_family() (dung re.fullmatch, doi hoi khop CHINH XAC
    # toan bo chuoi) va so khop alias compact deu THAT BAI mot cach am
    # tham. Coi "vn" nhu 1 quality-token de loai bo, cung 1 cho voi
    # hd/sd/1080p... - don gian hon la them 1 buoc xu ly rieng.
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


VMTTV_FOCUSED_GROUPS = {
    "vtv",
    "htv",
    "sctv",
    "vtvcab",
    "htvc",
    "thietyeu",
    "dacbiet",
    "diaphuong",
    "quocte",
    "international",
}


# ============================================================
# LOCAL PROVINCE + NUMBER (general fallback merge)
#
# VAN DE TONG QUAT: nhieu nguon dat ten kenh dia phuong theo 2 QUY UOC
# HOAN TOAN KHAC NHAU cho CUNG 1 kenh thuc te, vi du:
#   "AnGiangTV1.vn@SD"        (tvg-id kieu nguon A)
#   "angiang1" / "ATV1 - Báo và PTTH An Giang"  (tvg-id/ten kieu nguon B)
# Ca 2 deu la "An Giang 1" nhung KHONG CO alias chung nao ket noi
# chung lai neu chi dua vao so khop ten/tvg-id nguyen van - phai lam
# rieng tung tinh thi khong bao gio het (co ~63 tinh, moi tinh 1-5 kenh).
#
# GIAI PHAP TONG QUAT: trich xuat TEN TINH + SO KENH tu chuoi da nen
# (compact - da bo dau, khong phan biet hoa/thuong, khong con khoang
# trang) lam 1 KHOA GOP DUNG CHUNG cho ca 2 quy uoc dat ten, BAT KE
# chung noi lien hay co dau cach. Khoa nay duoc dung 2 lan:
#   1. Lap 1 LAN khi nap canonical_channels.yml: voi MOI alias da khai
#      bao san (vd "angiang1", "ATV1 - Báo và PTTH An Giang"), neu trich
#      duoc khoa "angiang1" -> ghi nho no TRO VE DUNG canonical_id da co
#      (vd "angiang1"). Nho vay, khi gap 1 kenh KHONG khop alias nao ca
#      (vd "AnGiangTV1.vn@SD") nhung trich ra CUNG khoa "angiang1", no
#      se duoc gop THANG vao canonical da co - khong con la 1 kenh rieng.
#   2. Neu khoa chua tung xuat hien o buoc 1 (tinh do CHUA duoc khai bao
#      trong YAML), tao 1 canonical_id TAM ("local_auto_<khoa>") ngay
#      luc chay, dam bao it nhat cac bien the CUNG 1 khoa nay tu gop lai
#      VOI NHAU (du chua co ten hien thi "dep" trong YAML).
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

# Toi uu: gop toan bo slug thanh 1 regex alternation, quet 1 LAN thay vi
# lap tuan tu qua tung slug (60 lan "in" check moi entry truoc day).
# Sap xep slug DAI truoc de tranh khop nham 1 phan cua slug dai hon (vd
# neu co 2 slug long nhau) - hien khong con truong hop nao nhu vay sau
# khi bo "thuathienhue" du thua, nhung giu thu tu nay de an toan neu bo
# sung slug moi sau nay.
_PROVINCE_SLUG_RE = re.compile(
    "|".join(
        sorted(LOCAL_PROVINCE_SLUGS, key=len, reverse=True)
    )
)


def detect_province_number(
    texts,
) -> Optional[str]:

    combined = compact(
        " ".join(t for t in texts if t)
    )

    if not combined:
        return None

    slug_match = _PROVINCE_SLUG_RE.search(combined)

    if slug_match:

        number_match = _NUMBER_RE.search(combined)

        # Kenh dia phuong KHONG danh so ngam dinh la kenh so 1 (quy uoc
        # thuc te: kenh chinh cua tinh thuong duoc goi tron khong kem so,
        # vd "Lâm Đồng" == "LTV1"/"Lâm Đồng 1", "Tây Ninh" ==
        # "Tây Ninh TV" == "tayninh1"). Neu khong mac dinh "1", 2 kieu
        # dat ten nay se tao 2 canonical_id khac nhau va khong gop lai.
        return slug_match.group(0) + (
            number_match.group(0) if number_match else "1"
            )

    return None


def clean_display_name(name: str) -> str:
    if not name:
        return ""

    return re.sub(
        r"\s+",
        " ",
        name.strip(),
    )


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

    stream_healthy: Optional[bool] = None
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

ATTR_RE = re.compile(
    r'([A-Za-z0-9_-]+)="([^"]*)"'
)


def parse_extinf(line: str) -> Dict[str, str]:
    return {
        m.group(1).lower(): m.group(2)
        for m in ATTR_RE.finditer(line)
    }


def parse_display_name(line: str) -> str:
    if "," not in line:
        return ""

    return line.split(",", 1)[1].strip()


def parse_m3u(
    text: str,
    source: str,
) -> List[M3UEntry]:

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

            attrs = parse_extinf(
                current_extinf
            )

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
                    original_name=parse_display_name(
                        current_extinf
                    ),
                    tvg_id=attrs.get(
                        "tvg-id",
                        "",
                    ),
                    tvg_name=attrs.get(
                        "tvg-name",
                        "",
                    ),
                    tvg_logo=attrs.get(
                        "tvg-logo",
                        "",
                    ),
                    group_title=attrs.get(
                        "group-title",
                        "",
                    ),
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

    def __init__(
        self,
        mapping_path: Path,
    ):
        self.mapping_path = mapping_path

        self.channels: Dict[str, dict] = {}

        self.alias_exact: Dict[str, str] = {}
        self.alias_compact: Dict[str, str] = {}

        self.ambiguous_exact = set()
        self.ambiguous_compact = set()

        self.vtvcab_number_index: Dict[
            int,
            str,
        ] = {}

        # Xem detect_province_number() o tren: index nay gop cac kenh
        # dia phuong theo khoa "ten_tinh+so_kenh", giai quyet TONG QUAT
        # van de 1 kenh co 2 quy uoc dat ten khac nhau tu 2 nguon.
        self.province_number_index: Dict[str, str] = {}
        self.local_auto_index: Dict[str, str] = {}

        self.load()

    # --------------------------------------------------------
    # LOAD YAML
    # --------------------------------------------------------

    def load(self) -> None:

        if not self.mapping_path.exists():
            raise FileNotFoundError(
                "Canonical mapping not found: "
                f"{self.mapping_path}"
            )

        with self.mapping_path.open(
            "r",
            encoding="utf-8",
        ) as f:

            data = yaml.safe_load(f) or {}

        if "channels" in data:
            data = data["channels"]

        if not isinstance(data, dict):
            raise ValueError(
                "canonical_channels.yml must contain "
                "a 'channels' mapping."
            )

        for canonical_id, raw in data.items():

            if not isinstance(raw, dict):
                raw = {}

            canonical_id = str(
                canonical_id
            ).strip()

            self.channels[
                canonical_id
            ] = raw

            aliases = raw.get(
                "aliases",
                [],
            )

            if isinstance(
                aliases,
                str,
            ):
                aliases = [
                    aliases
                ]

            aliases = list(aliases)

            aliases.append(
                canonical_id
            )

            if raw.get("name"):
                aliases.append(
                    str(raw["name"])
                )

            # Optional provider names.
            provider_names = raw.get(
                "provider_names",
                [],
            )

            if isinstance(
                provider_names,
                str,
            ):
                provider_names = [
                    provider_names
                ]

            aliases.extend(
                str(x)
                for x in provider_names
            )

            for alias in aliases:

                self._register_alias(
                    str(alias),
                    canonical_id,
                )

            number = raw.get(
                "vtvcab_number"
            )

            if number is not None:

                try:

                    self.vtvcab_number_index[
                        int(number)
                    ] = canonical_id

                except (
                    TypeError,
                    ValueError,
                ):
                    pass

    # --------------------------------------------------------
    # REGISTER ALIAS
    # --------------------------------------------------------

    def _register_alias(
        self,
        alias: str,
        canonical_id: str,
    ) -> None:

        exact = normalize_text(alias)
        short = compact(alias)

        province_key = detect_province_number([alias])

        if (
            province_key
            and province_key not in self.province_number_index
        ):
            self.province_number_index[
                province_key
            ] = canonical_id

        if exact:

            old = self.alias_exact.get(
                exact
            )

            if (
                old is not None
                and old != canonical_id
            ):

                self.ambiguous_exact.add(
                    exact
                )

            elif exact not in self.ambiguous_exact:

                self.alias_exact[
                    exact
                ] = canonical_id

        if short:

            old = self.alias_compact.get(
                short
            )

            if (
                old is not None
                and old != canonical_id
            ):

                self.ambiguous_compact.add(
                    short
                )

            elif short not in self.ambiguous_compact:

                self.alias_compact[
                    short
                ] = canonical_id

    # --------------------------------------------------------
    # VTVCAB NUMBER
    # --------------------------------------------------------

    @staticmethod
    def detect_vtvcab_number(
        value: str,
    ) -> Optional[int]:

        if not value:
            return None

        normalized = normalize_text(
            value
        )

        compact_value = compact(
            value
        )

        patterns = (
            r"\bvtv\s*cab\s*(\d+)\b",
            r"\bvtvcab\s*(\d+)\b",
        )

        for pattern in patterns:

            match = re.search(
                pattern,
                normalized,
                flags=re.IGNORECASE,
            )

            if match:
                return int(
                    match.group(1)
                )

        match = re.fullmatch(
            r"vtvcab(\d+)",
            compact_value,
        )

        if match:
            return int(
                match.group(1)
            )

        return None

    # --------------------------------------------------------
    # KNOWN FAMILY
    # --------------------------------------------------------

    def detect_known_family(
        self,
        values: Iterable[str],
    ) -> Optional[str]:

        for value in values:

            key = compact(
                value
            )

            if not key:
                continue

            # VTV1 ... VTV9 etc.
            match = re.fullmatch(
                r"vtv(\d+)(?:hd)?",
                key,
            )

            if match:

                candidate = (
                    f"vtv{match.group(1)}"
                )

                if candidate in self.channels:
                    return candidate

            # HTV1 ...
            match = re.fullmatch(
                r"htv(\d+)(?:hd)?",
                key,
            )

            if match:

                candidate = (
                    f"htv{match.group(1)}"
                )

                if candidate in self.channels:
                    return candidate

            # SCTV1 ...
            match = re.fullmatch(
                r"sctv(\d+)(?:hd)?",
                key,
            )

            if match:

                candidate = (
                    f"sctv{match.group(1)}"
                )

                if candidate in self.channels:
                    return candidate

        return None

    # --------------------------------------------------------
    # RESOLVE
    # --------------------------------------------------------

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

        # ----------------------------------------------------
        # 1. Exact normalized alias
        # ----------------------------------------------------

        for value in candidates:

            key = normalize_text(
                value
            )

            if (
                not key
                or key in self.ambiguous_exact
            ):
                continue

            canonical_id = (
                self.alias_exact.get(key)
            )

            if canonical_id:
                return canonical_id

        # ----------------------------------------------------
        # 2. Compact alias
        # ----------------------------------------------------

        for value in candidates:

            key = compact(
                value
            )

            if (
                not key
                or key in self.ambiguous_compact
            ):
                continue

            canonical_id = (
                self.alias_compact.get(key)
            )

            if canonical_id:
                return canonical_id

        # ----------------------------------------------------
        # 3. VTVCab channel number
        # ----------------------------------------------------

        for value in candidates:

            number = (
                self.detect_vtvcab_number(
                    value
                )
            )

            if number is None:
                continue

            canonical_id = (
                self.vtvcab_number_index.get(
                    number
                )
            )

            if canonical_id:
                return canonical_id

        # ----------------------------------------------------
        # 4. Conservative numbered family
        # ----------------------------------------------------

        family = (
            self.detect_known_family(
                candidates
            )
        )

        if family:
            return family

        # ----------------------------------------------------
        # 5. Local province + number (general fallback merge)
        #
        # Xem detect_province_number() o dau file. Buoc nay CHI chay
        # khi 4 buoc tren khong khop gi ca - danh cho dung truong hop
        # kenh dia phuong dat ten theo quy uoc "la" (vd tvg-id kieu
        # "AnGiangTV1.vn@SD") ma YAML chua co alias truc tiep nao khop.
        # ----------------------------------------------------

        province_key = detect_province_number(
            candidates
        )

        if province_key:

            existing = self.province_number_index.get(
                province_key
            )

            if existing:
                return existing

            auto_id = self.local_auto_index.get(
                province_key
            )

            if not auto_id:
                auto_id = f"local_auto_{province_key}"
                self.local_auto_index[province_key] = auto_id

            return auto_id

        return None

    # --------------------------------------------------------
    # GET
    # --------------------------------------------------------

    def get(
        self,
        canonical_id: str,
    ) -> dict:

        return self.channels.get(
            canonical_id,
            {},
        )


# ============================================================
# FILTER HELPERS
# ============================================================

def normalized_group(
    group: str,
) -> str:

    return normalize_text(
        group
    )


VMTTV_EXCLUDED = {
    normalized_group(x)
    for x in VMTTV_EXCLUDED_GROUPS
}

VIETNG228_EXCLUDED = {
    normalized_group(x)
    for x in VIETNG228_EXCLUDED_GROUPS
}

DLTIVI_EXCLUDED = {
    normalized_group(x)
    for x in DLTIVI_EXCLUDED_GROUPS
}


def is_vmttv_focused_group(group_title: str) -> bool:
    return compact(group_title) in VMTTV_FOCUSED_GROUPS


def is_update_group(
    group: str,
) -> bool:

    return bool(
        UPDATE_GROUP_RE.match(
            group or ""
        )
    )


def is_global_radio(
    entry: M3UEntry,
) -> bool:

    text = " ".join(
        [
            entry.group_title,
            entry.tvg_id,
            entry.tvg_name,
            entry.original_name,
        ]
    )

    return bool(
        RADIO_RE.search(text)
    )


def entry_filter_text(
    entry: M3UEntry,
) -> str:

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


def is_vmttv_blocked_content(
    entry: M3UEntry,
) -> Optional[str]:

    if entry.source != "vmttv":
        return None

    group = normalized_group(
        entry.group_title
    )

    text = entry_filter_text(
        entry
    )

    compact_text = compact(
        text
    )

    # --------------------------------------------------------
    # Explicit group: LIVE EVENTS
    # --------------------------------------------------------

    if group == "live events":

        return "LIVE EVENTS"

    # Handle variations:
    # LIVE-EVENTS
    # LIVE_EVENTS
    # LIVE EVENTS HD
    if (
        "liveevents" in compact_text
    ):

        return "LIVE EVENTS"

    # --------------------------------------------------------
    # Explicit group/name: COLA TV SV2
    # --------------------------------------------------------

    if (
        group == "cola tv sv2"
    ):

        return "COLA TV SV2"

    if (
        "colatvsv2" in compact_text
    ):

        return "COLA TV SV2"

    return None


def group_is_excluded(
    entry: M3UEntry,
) -> bool:

    group = normalized_group(
        entry.group_title
    )

    if is_update_group(group):
        return True

    if is_global_radio(entry):
        return True

    vmttv_blocked = (
        is_vmttv_blocked_content(
            entry
        )
    )

    if vmttv_blocked:
        return True

    excluded = {
        "vmttv": VMTTV_EXCLUDED,
        "vietng228": VIETNG228_EXCLUDED,
        "dltivi": DLTIVI_EXCLUDED,
    }.get(
        entry.source,
        set(),
    )

    return group in excluded


def is_vsbet(
    entry: M3UEntry,
) -> bool:

    text = " ".join(
        [
            entry.tvg_id,
            entry.tvg_name,
            entry.original_name,
        ]
    )

    return (
        "vsbet" in compact(text)
    )


# ------------------------------------------------------------
# GAMBLING BRAND FILTER
#
# Da xac minh thuc te: 35 kenh "BLV <biet danh>" (BLV Coca, BLV Pepsi,
# BLV Rồng Đỏ...) lot vao "📦 Khac" khong bi loc. Day la dac trung web
# lau bong da/ca do da biet tai VN: hang tram URL trung 1 tran dau, chi
# khac nhau bang biet danh binh luan vien gia. group_is_excluded()
# truoc day KHONG bat duoc vi group-title cua cac kenh nay da bi "phang"
# ve "📦 Khac" (khong con giu ten nhom goc "Socolive"/"Cola TV" nua), nen
# phai loc theo TEN KENH + DOMAIN cu the da xac minh, khong phu thuoc
# group-title.
# ------------------------------------------------------------

GAMBLING_BRAND_NAME_RE = re.compile(
    r"^\s*blv\b",
    re.IGNORECASE,
)

# Domain/logo cu the DA XAC MINH gan voi cac kenh BLV nay (khong phai tu
# khoa chung chung nhu "sport"/"live" - chi chan dung brand da biet).
GAMBLING_BRAND_DOMAINS = (
    "msdht.app",
    "phaohoa.live",
    "phaohoa1.live",
)
GAMBLING_BRAND_LOGO_MARKERS = (
    "colatv_logo",
    "phaohoa1.live",
)


def is_gambling_brand(
    entry: M3UEntry,
) -> bool:

    name = normalize_text(
        entry.original_name
        or entry.tvg_name
    )

    if GAMBLING_BRAND_NAME_RE.match(
        name
    ):
        return True

    url_lower = (entry.url or "").lower()

    if any(
        domain in url_lower
        for domain in GAMBLING_BRAND_DOMAINS
    ):
        return True

    logo_lower = (
        entry.tvg_logo or ""
    ).lower()

    if any(
        marker in logo_lower
        for marker in GAMBLING_BRAND_LOGO_MARKERS
    ):
        return True

    return False


def should_remove(
    entry: M3UEntry,
) -> bool:

    return (
        group_is_excluded(entry)
        or is_vsbet(entry)
        or is_gambling_brand(entry)
    )


def filter_reason(
    entry: M3UEntry,
) -> str:

    blocked = (
        is_vmttv_blocked_content(
            entry
        )
    )

    if blocked:
        return blocked

    group = normalized_group(
        entry.group_title
    )

    if is_update_group(group):
        return "UPDATE"

    if is_global_radio(entry):
        return "RADIO"

    if is_vsbet(entry):
        return "VSBET"

    if is_gambling_brand(entry):
        return "GAMBLING_BRAND"

    if (
        entry.source == "vmttv"
        and group in VMTTV_EXCLUDED
    ):
        return entry.group_title or "VMTTV_EXCLUDED"

    if (
        entry.source == "vietng228"
        and group in VIETNG228_EXCLUDED
    ):
        return entry.group_title or "VIETNG228_EXCLUDED"

    if (
        entry.source == "dltivi"
        and group in DLTIVI_EXCLUDED
    ):
        return entry.group_title or "DLTIVI_EXCLUDED"

    return "FILTERED"


# ============================================================
# CANONICAL APPLY
# ============================================================

def apply_canonical(
    entry: M3UEntry,
    resolver: CanonicalResolver,
) -> None:

    canonical_id = resolver.resolve(entry)

    if canonical_id:

        entry.canonical_id = (
            canonical_id
        )

        mapping = resolver.get(
            canonical_id
        )

        entry.canonical_name = str(
            mapping.get(
                "name",
                "",
            )
        ).strip()

        entry.canonical_group = str(
            mapping.get(
                "group",
                "",
            )
        ).strip()

        entry.epg_id = str(
            mapping.get(
                "epg_id",
                "",
            )
        ).strip()

        return

    # --------------------------------------------------------
    # Unknown channel:
    # deterministic local identity.
    #
    # NOTE:
    # We intentionally do NOT use URL as the first identity.
    # Name/tvg-id is preferred because several channels can
    # legitimately share a relay URL.
    # --------------------------------------------------------

    identity = compact(
        entry.tvg_id
        or entry.tvg_name
        or entry.original_name
    )

    if not identity:
        identity = compact(
            entry.url
        )

    digest = hashlib.sha1(
        identity.encode("utf-8")
    ).hexdigest()[:12]

    entry.canonical_id = (
        f"local-{digest}"
    )


def priority_group_from_mapping(
    mapping: dict,
) -> Optional[str]:

    group_key = str(
        mapping.get(
            "group",
            "",
        )
    ).strip()

    # --------------------------------------------------------
    # HARD LOCK
    # --------------------------------------------------------

    if group_key in PRIORITY_GROUPS:
        return FINAL_GROUPS[
            group_key
        ]

    return None


SOURCE_GROUP_TO_FINAL = {
    "vtv": "VTV",
    "htv": "HTV",
    "sctv": "SCTV",
    "vtvcab": "VTVCAB",
    "htvc": "HTVC",
    "thietyeu": "THIET_YEU",
    "dacbiet": "THIET_YEU",
    "diaphuong": "DIA_PHUONG",
    "quocte": "QUOC_TE",
    "international": "QUOC_TE",
}


def mapping_provider(
    mapping: dict,
) -> str:

    return normalize_text(
        str(
            mapping.get(
                "provider",
                "",
            )
        )
    )


# ============================================================
# EVENT CLASSIFIER
# ============================================================

def is_event_channel(
    entry: M3UEntry,
    mapping: dict,
) -> bool:

    # --------------------------------------------------------
    # Priority group ALWAYS wins.
    # --------------------------------------------------------

    if priority_group_from_mapping(
        mapping
    ):
        return False

    text = normalize_text(
        " ".join(
            [
                entry.source,
                entry.group_title,
                entry.tvg_id,
                entry.tvg_name,
                entry.original_name,
                str(
                    mapping.get(
                        "name",
                        "",
                    )
                ),
                str(
                    mapping.get(
                        "provider",
                        "",
                    )
                ),
            ]
        )
    )

    compact_text = compact(
        text
    )

    # Explicit canonical YAML event group.
    mapped_group = str(
        mapping.get(
            "group",
            "",
        )
    ).strip()

    if mapped_group == "SU_KIEN":
        return True

    # VTVPrime.
    if (
        "vtvprime" in compact_text
        or "vtv prime" in text
    ):
        return True

    # TV360 event.
    if (
        "tv360 su kien" in text
        or "tv360 event" in text
        or "tv360 events" in text
    ):
        return True

    # FPT event.
    if (
        "fpt su kien" in text
        or "fpt play su kien" in text
        or "fpt event" in text
        or "fpt events" in text
    ):
        return True

    # BO SUNG: "Sự Kiện N" / "Event N" TRAN (khong can tien to TV360/
    # FPT truoc no) - vi du thuc te: FPT tu dat ten cac kenh su kien
    # thoi vu (World Cup, Pickleball...) don gian la "Sự Kiện 1", "Event
    # 1", "Event 2"... ma khong co tu "FPT"/"TV360" nao trong ten. Dung
    # regex co ranh gioi tu de tranh khop nham vao tu khac (vd "eventide"
    # neu co).
    if re.search(r"\bsu kien\b", text) or re.search(r"\bevent\b", text):
        return True

    # BO SUNG: tvg-logo tro toi thu muc "home_event" cua FPT Play - day
    # la dau hieu KY THUAT (khong phai tu khoa doan) cho biet day chac
    # chan la 1 luong su kien cua FPT, du ten kenh khong chua tu
    # "event"/"sự kiện" nao ca.
    if "home_event" in (entry.tvg_logo or "").lower():
        return True

    return False


# ============================================================
# GROUP RESOLUTION
# ============================================================

def classify_group(
    entry: M3UEntry,
    mapping: dict,
) -> str:

    # ========================================================
    # 1. PRIORITY GROUP LOCK
    #
    # THIS MUST BE THE FIRST DECISION.
    # ========================================================

    locked = (
        priority_group_from_mapping(
            mapping
        )
    )

    if locked:
        return locked

    # --------------------------------------------------------
    # Provider-level lock.
    #
    # Useful when a mapping explicitly declares provider
    # but group metadata is missing.
    # --------------------------------------------------------

    provider = mapping_provider(
        mapping
    )

    if provider == "vtvcab":
        return FINAL_GROUPS[
            "VTVCAB"
        ]

    if provider == "htvc":
        return FINAL_GROUPS[
            "HTVC"
        ]

    if provider == "sctv":
        return FINAL_GROUPS[
            "SCTV"
        ]

    if provider == "vtv":
        return FINAL_GROUPS[
            "VTV"
        ]

    if provider == "htv":
        return FINAL_GROUPS[
            "HTV"
        ]

    source_group_key = SOURCE_GROUP_TO_FINAL.get(
        compact(entry.group_title)
    )
    if source_group_key:
        return FINAL_GROUPS[source_group_key]

    # ========================================================
    # 2. CONTROLLED FALLBACK RECOGNITION
    # ========================================================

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

    compact_text = compact(
        text
    )

    # --------------------------------------------------------
    # VTV
    #
    # Supports:
    #   VTV1
    #   VTV 1
    #   VTV1 HD
    #   VTV5 Tây Nguyên
    #   VTV5 Tây Nam Bộ
    #
    # Mapping should provide canonical IDs for known channels,
    # but fallback still protects the group.
    # --------------------------------------------------------

    if re.search(
        r"\bvtv\s*\d+\b",
        text,
    ):
        return FINAL_GROUPS[
            "VTV"
        ]

    # --------------------------------------------------------
    # HTV
    # --------------------------------------------------------

    if re.search(
        r"\bhtv\s*\d+\b",
        text,
    ):
        return FINAL_GROUPS[
            "HTV"
        ]

    # --------------------------------------------------------
    # SCTV
    #
    # FIX:
    # SCTV is a priority group and must never fall to KHAC.
    # --------------------------------------------------------

    if re.search(
        r"\bsctv\s*\d+\b",
        text,
    ):
        return FINAL_GROUPS[
            "SCTV"
        ]

    if re.search(
        r"\bsctv\b",
        text,
    ):
        return FINAL_GROUPS[
            "SCTV"
        ]

    # --------------------------------------------------------
    # HTVC
    # --------------------------------------------------------

    if (
        "htvc" in compact_text
    ):
        return FINAL_GROUPS[
            "HTVC"
        ]

    # --------------------------------------------------------
    # VTVCab / ON
    #
    # Do NOT classify ON channels by content.
    # They must remain under VTVCab.
    # --------------------------------------------------------

    if (
        "vtvcab" in compact_text
    ):
        return FINAL_GROUPS[
            "VTVCAB"
        ]

    # Known ON channel names.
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

    if any(
        pattern in text
        for pattern in on_patterns
    ):
        return FINAL_GROUPS[
            "VTVCAB"
        ]

    # ========================================================
    # 3. THIẾT YẾU
    #
    # BUG DA SUA: essential_patterns truoc day dung substring THO
    # (pattern in text), khien "NgheAnTV" (Nghe+An+TV noi lien, khong
    # dau cach) va "NinhThuanTV" (...Thu-an-TV) bi bat NHAM vi chua
    # chuoi con "antv" o giua ten (Nghe-[antv], Thu-[antv]) - hoan toan
    # KHONG lien quan gi den kenh ANTV (An Ninh TV) that. Fix: dung
    # regex CO RANH GIOI TU (\b...\b) de chi khop dung tu "antv" doc
    # lap, khong khop khi no la 1 phan cua tu dai hon.
    # ========================================================

    essential_patterns = (
        r"\bqpvn\b",
        r"\bquoc phong\b",
        r"\bantv\b",
        r"\ban ninh\b",
        r"\bvietnam\s*today\b",
        r"\bvietnamtoday\b",
    )

    if any(
        re.search(pattern, text)
        for pattern in essential_patterns
    ):
        return FINAL_GROUPS[
            "THIET_YEU"
        ]

    # ========================================================
    # 4. ĐỊA PHƯƠNG
    # ========================================================

    local_keywords = (
        # BO SUNG DAY DU 63 TINH/THANH (danh sach cu thieu ~20 tinh,
        # dac biet la cac tinh mien nui phia Bac va vai tinh mien Tay).
        "hanoi tv",
        "ha noi tv",
        "hanoitv",
        "hai phong",
        "da nang",
        "can tho",
        "quang ninh",
        "hai duong",
        "bac ninh",
        "nam dinh",
        "thai nguyen",
        "nghe an",
        "ha tinh",
        "quang binh",
        "quang tri",
        "thua thien hue",
        "hue tv",
        "hue",
        "binh dinh",
        "khanh hoa",
        "dak lak",
        "lam dong",
        "dong nai",
        "binh duong",
        "ba ria",
        "vung tau",
        "tay ninh",
        "long an",
        "tien giang",
        "ben tre",
        "vinh long",
        "dong thap",
        "an giang",
        "kien giang",
        "ca mau",
        "soc trang",
        "bac lieu",
        "tra vinh",
        "binh thuan",
        "phu yen",
        "gia lai",
        "kon tum",
        "dak nong",
        "ninh thuan",
        # --- Bo sung moi ---
        "son la",
        "dien bien",
        "lai chau",
        "lao cai",
        "yen bai",
        "ha giang",
        "cao bang",
        "bac kan",
        "tuyen quang",
        "thai binh",
        "hung yen",
        "lang son",
        "ninh binh",
        "hoa binh",
        "vinh phuc",
        "bac giang",
        "quang ngai",
        "phu tho",
        "quang nam",
        "binh phuoc",
        "sai gon",
        "tp hcm",
        "ho chi minh",
        "dai ptth",  # tien to dinh danh dai dia phuong pho bien
    )

    if any(
        keyword in text
        for keyword in local_keywords
    ):
        return FINAL_GROUPS[
            "DIA_PHUONG"
        ]

    # ========================================================
    # 5. SỰ KIỆN
    # ========================================================

    if is_event_channel(
        entry,
        mapping,
    ):
        return FINAL_GROUPS[
            "SU_KIEN"
        ]

    # ========================================================
    # 6. CONTENT CLASSIFICATION
    # ========================================================

    sports_keywords = (
        "the thao",
        "sport",
        "sports",
        "football",
        "soccer",
        "basketball",
        "tennis",
        "volleyball",
        "boxing",
        "wrestling",
        "golf",
        "racing",
        "motogp",
        "formula 1",
        "f1",
        "ufc",
        "nba",
        "nfl",
        "nhl",
        "mlb",
    )

    if any(
        keyword in text
        for keyword in sports_keywords
    ):
        return FINAL_GROUPS[
            "THE_THAO"
        ]

    movie_keywords = (
        "phim",
        "movie",
        "movies",
        "cinema",
        "film",
        "tvb",
        "in the box",
        "inthebox",
    )

    if any(
        keyword in text
        for keyword in movie_keywords
    ):
        return FINAL_GROUPS[
            "PHIM"
        ]

    kids_keywords = (
        "thieu nhi",
        "kids",
        "kid",
        "children",
        "cartoon",
        "animation",
        "baby",
    )

    if any(
        keyword in text
        for keyword in kids_keywords
    ):
        return FINAL_GROUPS[
            "THIEU_NHI"
        ]

    music_keywords = (
        "am nhac",
        "music",
        "mtv",
        "karaoke",
    )

    if any(
        keyword in text
        for keyword in music_keywords
    ):
        return FINAL_GROUPS[
            "AM_NHAC"
        ]

    news_keywords = (
        "tin tuc",
        "news",
        "newsasia",
        "bbc news",
        "cnn",
        "al jazeera",
        "bloomberg",
    )

    if any(
        keyword in text
        for keyword in news_keywords
    ):
        return FINAL_GROUPS[
            "TIN_TUC"
        ]

    return FINAL_GROUPS[
        "KHAC"
    ]


# ============================================================
# URL / SCORING
# ============================================================

def normalize_url(
    url: str,
) -> str:

    return re.sub(
        r"\s+",
        "",
        url.strip(),
    )


def url_key(
    url: str,
) -> str:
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


def metadata_bonus(
    entry: M3UEntry,
) -> int:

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


def stream_selection_key(
    entry: M3UEntry,
) -> Tuple[int, int]:
    return entry.stream_quality, metadata_bonus(entry)


@dataclass(frozen=True)
class StreamHealth:
    healthy: Optional[bool]
    quality: int
    reason: str


def quality_height(value: str) -> int:
    """Return a comparable video height from a label or URL."""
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


def check_stream(
    url: str,
    quality_hint: str = "",
) -> StreamHealth:
    """Check one HTTP stream without downloading the full media body."""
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
                current_url,
                bytes(body),
                response.headers.get("Content-Type", ""),
                quality_hint,
            )
    except requests.HTTPError as exc:
        status = exc.response.status_code if exc.response is not None else None
        if status in {404, 410}:
            return StreamHealth(False, 0, f"HTTP {status}")
        return StreamHealth(None, 0, f"health check inconclusive: {exc}")
    except requests.RequestException as exc:
        return StreamHealth(None, 0, f"health check inconclusive: {exc}")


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

    healthy_count = sum(result.healthy is True for result in results.values())
    failed_count = sum(result.healthy is False for result in results.values())
    inconclusive_count = sum(result.healthy is None for result in results.values())
    print(
        f"[health] checked={len(results):,} "
        f"healthy={healthy_count:,} failed={failed_count:,} "
        f"inconclusive={inconclusive_count:,}"
    )
    if inconclusive_count:
        reasons = Counter(
            result.reason
            for result in results.values()
            if result.healthy is None
        )
        for reason, count in reasons.most_common(5):
            print(f"[health] inconclusive={count:,}: {reason}")


# ============================================================
# DEDUPE
# ============================================================

def deduplicate(
    entries: List[M3UEntry],
) -> Tuple[
    List[M3UEntry],
    Dict[str, List[M3UEntry]],
]:

    grouped: Dict[
        str,
        List[M3UEntry],
    ] = defaultdict(list)

    for entry in entries:
        grouped[entry.canonical_id].append(entry)

    winners: List[M3UEntry] = []

    for candidates in grouped.values():
        candidates = [
            entry for entry in candidates if entry.stream_healthy is not False
        ]
        if not candidates:
            continue

        # Same canonical ID + same URL: keep the best quality/metadata.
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

        # ONE best stream for ONE canonical channel.
        candidates.sort(
            key=stream_selection_key,
            reverse=True,
        )
        winners.append(candidates[0])

    # Different canonical channels may legitimately share the same URL.
    return winners, grouped


# ============================================================
# EXTINF ATTRIBUTES
# ============================================================

def upsert_extinf_attr(
    line: str,
    attr: str,
    value: str,
) -> str:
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


# ============================================================
# OUTPUT METADATA
# ============================================================

def prepare_output_entry(
    entry: M3UEntry,
    resolver: CanonicalResolver,
    logo_map: Optional[Dict[str, str]] = None,
) -> None:
    mapping = resolver.get(entry.canonical_id)

    display_name = clean_display_name(
        entry.canonical_name
        or entry.tvg_name
        or entry.original_name
        or entry.tvg_id
        or entry.canonical_id
    )

    # HARD PRIORITY GROUP LOCK.
    locked_group = priority_group_from_mapping(mapping)
    if locked_group:
        final_group = locked_group
    else:
        final_group = classify_group(entry, mapping)

    entry.canonical_group = final_group

    # Explicit mapping EPG -> source tvg-id.
    epg_id = (
        entry.epg_id
        or mapping.get("epg_id")
        or entry.tvg_id
    )

    # dltivi logo -> iptv-org API -> vietng228 -> YAML -> selected stream.
    logo = (
        (logo_map or {}).get(entry.canonical_id, "")
        or str(mapping.get("logo", "")).strip()
        or entry.tvg_logo
    )

    line = entry.extinf
    line = upsert_extinf_attr(line, "tvg-id", str(epg_id or ""))
    line = upsert_extinf_attr(line, "tvg-name", display_name)
    line = upsert_extinf_attr(line, "group-title", final_group)

    if logo:
        line = upsert_extinf_attr(line, "tvg-logo", logo)

    # Make display name after comma canonical.
    if "," in line:
        prefix = line.split(",", 1)[0]
        line = prefix + "," + display_name

    entry.extinf = line


# ============================================================
# GITHUB ACTIONS LOGGING
# ============================================================

def github_error(
    title: str,
    message: str,
) -> None:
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


def fetch_iptv_org_logos(
    session: requests.Session,
    resolver: CanonicalResolver,
) -> Dict[str, str]:
    response = session.get(
        IPTV_ORG_CHANNELS_API_URL,
        headers=build_headers(),
        timeout=(10, 30),
    )
    response.raise_for_status()
    channels = response.json()

    if not isinstance(channels, list):
        raise ValueError("iptv-org channels API must return a JSON list")

    logos: Dict[str, str] = {}

    for channel in channels:
        if not isinstance(channel, dict):
            continue

        logo = str(channel.get("logo") or "").strip()
        if not logo:
            continue

        channel_id = str(channel.get("id") or "").strip()
        channel_name = str(channel.get("name") or "").strip()
        alt_names = channel.get("alt_names") or []
        if isinstance(alt_names, str):
            alt_names = [alt_names]
        if not isinstance(alt_names, list):
            alt_names = []

        aliases = [
            str(alias).strip()
            for alias in (channel_id, channel_name, *alt_names)
            if str(alias).strip()
        ]

        for alias in aliases:
            candidate = M3UEntry(
                source="iptv-org-api",
                extinf="",
                url="",
                original_name=alias,
                tvg_id=channel_id if alias == channel_id else "",
                tvg_name=channel_name if alias == channel_name else "",
            )
            canonical_id = resolver.resolve(candidate)

            if canonical_id:
                logos.setdefault(canonical_id, logo)
                break

    return logos


def build_logo_map(
    entries: List[M3UEntry],
    iptv_org_logos: Dict[str, str],
) -> Dict[str, str]:
    """Choose logos in order: dltivi, iptv-org API, then vietng228."""
    logos: Dict[str, str] = {}

    for entry in entries:
        if entry.source == "dltivi" and entry.tvg_logo:
            logos.setdefault(entry.canonical_id, entry.tvg_logo)

    for canonical_id, logo in iptv_org_logos.items():
        if logo:
            logos.setdefault(canonical_id, logo)

    for entry in entries:
        if entry.source == "vietng228" and entry.tvg_logo:
            logos.setdefault(entry.canonical_id, entry.tvg_logo)

    return logos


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
        proxies = [
            line.strip()
            for line in response.text.splitlines()
            if line.strip()
        ]
        _VN_PROXY_CACHE = proxies
        return proxies[:limit]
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
    # Priority groups
    FINAL_GROUPS["VTV"]: 10,
    FINAL_GROUPS["HTV"]: 20,
    FINAL_GROUPS["SCTV"]: 30,
    FINAL_GROUPS["VTVCAB"]: 40,
    FINAL_GROUPS["HTVC"]: 50,
    FINAL_GROUPS["THIET_YEU"]: 60,
    FINAL_GROUPS["DIA_PHUONG"]: 70,

    # Other groups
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
            (
                1
                if entry.canonical_group == FINAL_GROUPS["VTV"]
                and any(
                    compact(value) == "vietnamtoday"
                    for value in (
                        entry.canonical_id,
                        entry.canonical_name,
                        entry.tvg_id,
                        entry.tvg_name,
                        entry.original_name,
                    )
                )
                else 0
            ),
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
                if (
                    source == "vmttv"
                    and not is_vmttv_focused_group(entry.group_title)
                ):
                    removed_counts[source]["UNFOCUSED_GROUP"] += 1
                    continue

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

    try:
        iptv_org_logos = fetch_iptv_org_logos(session, resolver)
    except (requests.RequestException, ValueError) as exc:
        iptv_org_logos = {}
        print(
            f"[iptv-org-logo-api] unavailable: {exc}",
            file=sys.stderr,
        )

    logo_map = build_logo_map(all_entries, iptv_org_logos)
    print(f"[logos] mapped={len(logo_map):,}")

    # Check every unique candidate URL before choosing a channel stream.
    check_streams(all_entries, workers=check_workers)

    # HEALTHY STREAM DEDUPE + QUALITY SELECTION
    final_entries, grouped = deduplicate(all_entries)

    # OUTPUT METADATA / GROUP LOCK
    for entry in final_entries:
        prepare_output_entry(entry, resolver, logo_map)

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
        help=f"Output M3U. Default: {DEFAULT_OUTPUT}",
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
