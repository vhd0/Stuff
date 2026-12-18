import asyncio
import json
import os
import re
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import aiohttp

SOURCES = [
    (
        "dltivi",
        "https://raw.githubusercontent.com/DinhLap96/ListTivi/refs/heads/main/ListTiVi/dltivi_v2.ndl",
    ),
    (
        "vietng",
        "https://raw.githubusercontent.com/vietng228/m3u/refs/heads/main/test.m3u",
    ),
    (
        "iptv_org",
        "https://raw.githubusercontent.com/iptv-org/iptv/refs/heads/master/streams/vn.m3u",
    ),
]

EPG_API_URL = "https://epg.io.vn/api/v1/channels"
EPG_FALLBACK_PATH = Path(os.getenv("EPG_FALLBACK_PATH", "m3u/epg_fallback.json"))
EPG_FALLBACK_URL = os.getenv("EPG_FALLBACK_URL", "").strip()
OUTPUT_PATH = Path(os.getenv("OUTPUT_PATH", "m3u/listtivi.m3u"))

SOURCE_PRIORITY = {"dltivi": 1, "vietng": 2, "iptv_org": 3}

# VTV > HTV > HTVC > SCTV > VTVcab ON > Đặc biệt > Địa phương > Thể thao > Tin tức > Radio
GROUP_ORDER: dict[str, int] = {
    "📺 VTV": 1,
    "📡 HTV": 2,
    "🎬 HTVC": 3,
    "🎞️ SCTV": 4,
    "🎞️ VTVcab ON": 5,
    "⭐ Đặc biệt": 6,
    "🏙️ Địa phương": 7,
    "⚽ Thể thao": 8,
    "📰 Tin tức": 9,
    "📻 Radio": 10,
}

FALLBACK_LOGOS: dict[str, str] = {
    "vtv1": "https://raw.githubusercontent.com/DinhLap96/ListTivi/main/ListTiVi/Logo/VTV1_logo.png",
    "vtv2": "https://raw.githubusercontent.com/DinhLap96/ListTivi/main/ListTiVi/Logo/VTV2_logo.png",
    "vtv3": "https://raw.githubusercontent.com/DinhLap96/ListTivi/main/ListTiVi/Logo/VTV3_logo.png",
    "vtv4": "https://raw.githubusercontent.com/DinhLap96/ListTivi/main/ListTiVi/Logo/VTV4_logo.png",
    "vtv5": "https://raw.githubusercontent.com/DinhLap96/ListTivi/main/ListTiVi/Logo/VTV5_logo.png",
    "vtv7": "https://raw.githubusercontent.com/DinhLap96/ListTivi/main/ListTiVi/Logo/VTV7_logo.png",
    "vtv8": "https://raw.githubusercontent.com/DinhLap96/ListTivi/main/ListTiVi/Logo/VTV8_logo.png",
    "vtv9": "https://raw.githubusercontent.com/DinhLap96/ListTivi/main/ListTiVi/Logo/VTV9_logo.png",
}

VTV_MAP: dict[str, tuple[str, str]] = {
    "vtv1": ("VTV1 HD", "📺 VTV"),
    "vtv2": ("VTV2 HD", "📺 VTV"),
    "vtv3": ("VTV3 HD", "📺 VTV"),
    "vtv4": ("VTV4 HD", "📺 VTV"),
    "vtv5": ("VTV5 HD", "📺 VTV"),
    "vtv5taynguyen": ("VTV5 Tây Nguyên", "📺 VTV"),
    "vtv5tn": ("VTV5 Tây Nguyên", "📺 VTV"),
    "vtv5taynambo": ("VTV5 Tây Nam Bộ", "📺 VTV"),
    "vtv5tnb": ("VTV5 Tây Nam Bộ", "📺 VTV"),
    "vtv6": ("VTV6", "📺 VTV"),
    "vtv7": ("VTV7 HD", "📺 VTV"),
    "vtv8": ("VTV8 HD", "📺 VTV"),
    "vtv9": ("VTV9 HD", "📺 VTV"),
    "vtv10": ("VTV10", "📺 VTV"),
    "vtvcantho": ("VTV Cần Thơ", "📺 VTV"),
    "vietnamtoday": ("Vietnam Today", "📺 VTV"),
}

SCTV_MAP: dict[str, tuple[str, str]] = {
    **{f"sctv{i}": (f"SCTV{i} HD", "🎞️ SCTV") for i in range(1, 23)},
    "sctv4k": ("SCTV 4K", "🎞️ SCTV"),
    "sctvphimtonghop": ("SCTV16 HD", "🎞️ SCTV"),
    "sctvssport": ("SCTV Thể Thao", "⚽ Thể thao"),
    "sctvssport1": ("SCTV Thể Thao", "⚽ Thể thao"),
    "sctvssport2": ("SCTV Thể Thao 2", "⚽ Thể thao"),
}

HTVC_MAP: dict[str, tuple[str, str]] = {
    "htvcfamily": ("HTVC Gia Đình", "🎬 HTVC"),
    "htvcgiadinh": ("HTVC Gia Đình", "🎬 HTVC"),
    "htvcmovies": ("HTVC Phim", "🎬 HTVC"),
    "htvcphim": ("HTVC Phim", "🎬 HTVC"),
    "htvcwomen": ("HTVC Phụ Nữ", "🎬 HTVC"),
    "htvcphunu": ("HTVC Phụ Nữ", "🎬 HTVC"),
    "htvcplus": ("HTVC Plus", "🎬 HTVC"),
    "htvcpurevietnamese": ("HTVC Thuần Việt", "🎬 HTVC"),
    "htvcthuanviet": ("HTVC Thuần Việt", "🎬 HTVC"),
    "htvctravelandlife": ("HTVC Du Lịch & Cuộc Sống", "🎬 HTVC"),
    "htvcdulich": ("HTVC Du Lịch & Cuộc Sống", "🎬 HTVC"),
    "htvcca": ("HTVC CA", "🎬 HTVC"),
}

VTVCAB_ON_MAP: dict[str, tuple[str, str]] = {
    "onbibi": ("ON BiBi HD", "🎞️ VTVcab ON"),
    "oncine": ("ON Cine HD", "🎞️ VTVcab ON"),
    "onechannel": ("ON E Channel HD", "🎞️ VTVcab ON"),
    "oninfotv": ("ON Info TV HD", "🎞️ VTVcab ON"),
    "onkids": ("ON Kids HD", "🎞️ VTVcab ON"),
    "onlife": ("ON Life HD", "🎞️ VTVcab ON"),
    "onmovies": ("ON Movies HD", "🎞️ VTVcab ON"),
    "onmusic": ("ON Music HD", "🎞️ VTVcab ON"),
    "ono2tv": ("ON O2TV HD", "🎞️ VTVcab ON"),
    "onphimviet": ("ON Phim Việt HD", "🎞️ VTVcab ON"),
    "onstyletv": ("ON Style TV HD", "🎞️ VTVcab ON"),
    "ontrendingtv": ("ON Trending TV HD", "🎞️ VTVcab ON"),
    "onvfamily": ("ON V Family", "🎞️ VTVcab ON"),
    "onviedramas": ("ON Vie Dramas HD", "🎞️ VTVcab ON"),
    "onviegiaitri": ("ON Vie Giải Trí HD", "🎞️ VTVcab ON"),
    "onsports": ("ON Sports HD", "🎞️ VTVcab ON"),
    "onsportsplus": ("ON Sports+ HD", "🎞️ VTVcab ON"),
    "ongolf": ("ON Golf HD", "🎞️ VTVcab ON"),
    "vtvcab23golfchannel": ("ON Golf HD", "🎞️ VTVcab ON"),
}

SPECIAL_MAP: dict[str, tuple[str, str]] = {
    "vtc1": ("VTC1 HD", "⭐ Đặc biệt"),
    "vtc2": ("VTC2 HD", "⭐ Đặc biệt"),
    "vtc3": ("VTC3 HD", "⭐ Đặc biệt"),
    "antv": ("ANTV", "⭐ Đặc biệt"),
    "anninh": ("ANTV", "⭐ Đặc biệt"),
    "qpvn": ("QPVN", "⭐ Đặc biệt"),
    "quochoitv": ("Quốc Hội TV", "⭐ Đặc biệt"),
    "nhandantv": ("Nhân Dân TV", "⭐ Đặc biệt"),
}

LOCAL_MAP: dict[str, tuple[str, str]] = {
    "hanoi1": ("Hà Nội 1 HD", "🏙️ Địa phương"),
    "hanoitv1": ("Hà Nội 1 HD", "🏙️ Địa phương"),
    "hanoi2": ("Hà Nội 2 HD", "🏙️ Địa phương"),
    "hanoitv2": ("Hà Nội 2 HD", "🏙️ Địa phương"),
    "trt1": ("Huế 1 HD", "🏙️ Địa phương"),
    "thuhueth": ("Huế 1 HD", "🏙️ Địa phương"),
    "htv1": ("HTV1 HD", "📡 HTV"),
    "htv2": ("HTV2 Vie Channel", "📡 HTV"),
    "htv3": ("HTV3 HD", "📡 HTV"),
    "htv4": ("HTV4 HD", "📡 HTV"),
    "htv5": ("HTV5 HD", "📡 HTV"),
    "htv7": ("HTV7 HD", "📡 HTV"),
    "htv9": ("HTV9 HD", "📡 HTV"),
    "htvthethao": ("HTV Thể Thao", "📡 HTV"),
    "htvsports": ("HTV Thể Thao", "📡 HTV"),
    "btv1": ("TP.HCM (Bình Dương 1)", "🏙️ Địa phương"),
    "brt": ("TP.HCM (Vũng Tàu)", "🏙️ Địa phương"),
    "thp": ("Hải Phòng 1 HD", "🏙️ Địa phương"),
    "haiphong": ("Hải Phòng 1 HD", "🏙️ Địa phương"),
    "haiphong1": ("Hải Phòng 1 HD", "🏙️ Địa phương"),
    "haiphong3": ("Hải Phòng 3 HD", "🏙️ Địa phương"),
    "thd": ("Hải Phòng (Hải Dương)", "🏙️ Địa phương"),
    "cantho1": ("Cần Thơ 1 HD", "🏙️ Địa phương"),
    "canthotv": ("Cần Thơ 1 HD", "🏙️ Địa phương"),
    "canthotv1": ("Cần Thơ 1 HD", "🏙️ Địa phương"),
    "cantho2": ("Cần Thơ 2 HD", "🏙️ Địa phương"),
    "canthotv2": ("Cần Thơ 2 HD", "🏙️ Địa phương"),
    "cantho3": ("Cần Thơ 3 HD", "🏙️ Địa phương"),
    "canthotv3": ("Cần Thơ 3 HD", "🏙️ Địa phương"),
    "thst": ("Cần Thơ (Sóc Trăng)", "🏙️ Địa phương"),
    "hgtv": ("Cần Thơ (Hậu Giang)", "🏙️ Địa phương"),
    "danang1": ("Đà Nẵng 1 HD", "🏙️ Địa phương"),
    "danangtv1": ("Đà Nẵng 1 HD", "🏙️ Địa phương"),
    "danang2": ("Đà Nẵng 2 HD", "🏙️ Địa phương"),
    "danangtv2": ("Đà Nẵng 2 HD", "🏙️ Địa phương"),
    "qrt": ("Đà Nẵng (Quảng Nam)", "🏙️ Địa phương"),
    "quangnamtv": ("Đà Nẵng (Quảng Nam)", "🏙️ Địa phương"),
    "thvl1": ("Vĩnh Long 1 HD", "🏙️ Địa phương"),
    "vinhlongtv1": ("Vĩnh Long 1 HD", "🏙️ Địa phương"),
    "thvl2": ("Vĩnh Long 2 HD", "🏙️ Địa phương"),
    "vinhlongtv2": ("Vĩnh Long 2 HD", "🏙️ Địa phương"),
    "thvl3": ("Vĩnh Long 3 HD", "🏙️ Địa phương"),
    "vinhlongtv3": ("Vĩnh Long 3 HD", "🏙️ Địa phương"),
    "thvl4": ("Vĩnh Long 4 HD", "🏙️ Địa phương"),
    "vinhlongtv4": ("Vĩnh Long 4 HD", "🏙️ Địa phương"),
    "thbt": ("Vĩnh Long (Bến Tre)", "🏙️ Địa phương"),
    "thtv": ("Vĩnh Long (Trà Vinh)", "🏙️ Địa phương"),
    "angiang1": ("An Giang 1 HD", "🏙️ Địa phương"),
    "angiangtv1": ("An Giang 1 HD", "🏙️ Địa phương"),
    "angiang2": ("An Giang 2 HD", "🏙️ Địa phương"),
    "angiang3": ("An Giang 3 HD", "🏙️ Địa phương"),
    "kgtv": ("An Giang (Kiên Giang)", "🏙️ Địa phương"),
    "dongthap1": ("Đồng Tháp 1 HD", "🏙️ Địa phương"),
    "dongthaptv": ("Đồng Tháp 1 HD", "🏙️ Địa phương"),
    "dongthap2": ("Đồng Tháp 2 HD", "🏙️ Địa phương"),
    "thtg": ("Đồng Tháp (Tiền Giang)", "🏙️ Địa phương"),
    "tiengiangtv": ("Đồng Tháp (Tiền Giang)", "🏙️ Địa phương"),
    "dongnai1": ("Đồng Nai 1 HD", "🏙️ Địa phương"),
    "dongnaitv1": ("Đồng Nai 1 HD", "🏙️ Địa phương"),
    "dongnai2": ("Đồng Nai 2 HD", "🏙️ Địa phương"),
    "dongnaitv2": ("Đồng Nai 2 HD", "🏙️ Địa phương"),
    "dongnai3": ("Đồng Nai 3 HD", "🏙️ Địa phương"),
    "dongnaitv3": ("Đồng Nai 3 HD", "🏙️ Địa phương"),
    "bptv": ("Đồng Nai (Bình Phước)", "🏙️ Địa phương"),
    "tayninh": ("Tây Ninh HD", "🏙️ Địa phương"),
    "tayninhv": ("Tây Ninh HD", "🏙️ Địa phương"),
    "la34": ("Tây Ninh (Long An)", "🏙️ Địa phương"),
    "lamdong1": ("Lâm Đồng 1 HD", "🏙️ Địa phương"),
    "thlamdong2": ("Lâm Đồng 2 HD", "🏙️ Địa phương"),
    "binhthuantv": ("Lâm Đồng (Bình Thuận)", "🏙️ Địa phương"),
    "ptd": ("Lâm Đồng (Đắk Nông)", "🏙️ Địa phương"),
    "gialai": ("Gia Lai HD", "🏙️ Địa phương"),
    "gialaitv": ("Gia Lai HD", "🏙️ Địa phương"),
    "btv": ("Gia Lai (Bình Định)", "🏙️ Địa phương"),
    "daklak": ("Đắk Lắk HD", "🏙️ Địa phương"),
    "daklaktv": ("Đắk Lắk HD", "🏙️ Địa phương"),
    "ptp": ("Đắk Lắk (Phú Yên)", "🏙️ Địa phương"),
    "khanhhoa": ("Khánh Hòa HD", "🏙️ Địa phương"),
    "khanhhoa1": ("Khánh Hòa 1 HD", "🏙️ Địa phương"),
    "ntv": ("Khánh Hòa (Ninh Thuận)", "🏙️ Địa phương"),
    "quangngai": ("Quảng Ngãi HD", "🏙️ Địa phương"),
    "quangngaitv1": ("Quảng Ngãi HD", "🏙️ Địa phương"),
    "krt": ("Quảng Ngãi (Kon Tum)", "🏙️ Địa phương"),
    "quangtri": ("Quảng Trị HD", "🏙️ Địa phương"),
    "qbtv": ("Quảng Trị (Quảng Bình)", "🏙️ Địa phương"),
    "ninhbinh": ("Ninh Bình HD", "🏙️ Địa phương"),
    "thn": ("Ninh Bình (Nam Định)", "🏙️ Địa phương"),
    "hanamtv": ("Ninh Bình (Hà Nam)", "🏙️ Địa phương"),
    "hungyen": ("Hưng Yên HD", "🏙️ Địa phương"),
    "tbtv": ("Hưng Yên (Thái Bình)", "🏙️ Địa phương"),
    "bacninh": ("Bắc Ninh HD", "🏙️ Địa phương"),
    "bgtv": ("Bắc Ninh (Bắc Giang)", "🏙️ Địa phương"),
    "phutho": ("Phú Thọ HD", "🏙️ Địa phương"),
    "vtvp": ("Phú Thọ (Vĩnh Phúc)", "🏙️ Địa phương"),
    "hbtv": ("Phú Thọ (Hòa Bình)", "🏙️ Địa phương"),
    "thainguyen": ("Thái Nguyên HD", "🏙️ Địa phương"),
    "thainguyentv": ("Thái Nguyên HD", "🏙️ Địa phương"),
    "backantv": ("Thái Nguyên (Bắc Kạn)", "🏙️ Địa phương"),
    "laocai": ("Lào Cai HD", "🏙️ Địa phương"),
    "laocaitv": ("Lào Cai HD", "🏙️ Địa phương"),
    "yenbaitv": ("Lào Cai (Yên Bái)", "🏙️ Địa phương"),
    "tuyenquang": ("Tuyên Quang HD", "🏙️ Địa phương"),
    "hagiangtv": ("Tuyên Quang (Hà Giang)", "🏙️ Địa phương"),
    "camau": ("Cà Mau HD", "🏙️ Địa phương"),
    "camautv": ("Cà Mau HD", "🏙️ Địa phương"),
    "thbl": ("Cà Mau (Bạc Liêu)", "🏙️ Địa phương"),
    "caobang": ("Cao Bằng HD", "🏙️ Địa phương"),
    "caobangtv": ("Cao Bằng HD", "🏙️ Địa phương"),
    "dienbien": ("Điện Biên HD", "🏙️ Địa phương"),
    "dienbientv": ("Điện Biên HD", "🏙️ Địa phương"),
    "hatinh": ("Hà Tĩnh HD", "🏙️ Địa phương"),
    "laichau": ("Lai Châu HD", "🏙️ Địa phương"),
    "langson": ("Lạng Sơn HD", "🏙️ Địa phương"),
    "langsontv": ("Lạng Sơn HD", "🏙️ Địa phương"),
    "nghean": ("Nghệ An HD", "🏙️ Địa phương"),
    "ngheantv": ("Nghệ An HD", "🏙️ Địa phương"),
    "quangninh1": ("Quảng Ninh 1 HD", "🏙️ Địa phương"),
    "quangninh3": ("Quảng Ninh 3 HD", "🏙️ Địa phương"),
    "sonla": ("Sơn La HD", "🏙️ Địa phương"),
    "thanhhoa": ("Thanh Hóa HD", "🏙️ Địa phương"),
}

OTT_CATALOG: dict[str, tuple[str, str]] = {
    **VTV_MAP,
    **SCTV_MAP,
    **HTVC_MAP,
    **VTVCAB_ON_MAP,
    **SPECIAL_MAP,
    **LOCAL_MAP,
}


@dataclass
class Channel:
    name: str
    url: str
    source: str
    tvg_id: str = ""
    logo: str = ""
    group: str = "🏙️ Địa phương"
    canon_key: str = ""
    latency_ms: float = 9999.0


def strip_accents_key(text: str) -> str:
    normalized = unicodedata.normalize("NFD", text.lower())
    no_marks = "".join(ch for ch in normalized if unicodedata.category(ch) != "Mn")
    return re.sub(r"[^a-z0-9]", "", no_marks.replace("đ", "d"))


def is_junk_channel(name: str, url: str) -> bool:
    low = name.strip().lower()
    if not low or low.startswith("unknown"):
        return True
    if "geo-blocked" in low and "tv360" not in url.lower():
        return True
    return False


def canonical_key_from_meta(name: str, tvg_id: str) -> str:
    base = re.sub(r"\.vn@(?:hd|sd|fhd)$", "", tvg_id.lower().strip())
    raw = f"{base} {name}".lower()
    raw = re.sub(r"\b(backup\s*\d+|fhd|hd|sd|4k|\d{3,4}[pi]|hls|abr)\b", " ", raw)
    raw = re.sub(r"\[[^\]]*\]|\([^\)]*\)", " ", raw)
    key = strip_accents_key(raw)
    if key.endswith(("tv", "channel")) and len(key) > 6:
        key = re.sub(r"(tv|channel)$", "", key)
    m_vtv = re.fullmatch(r"vtv(\d+)(?:hd|sd)?", key)
    if m_vtv:
        return f"vtv{m_vtv.group(1)}"
    if key == "vtv6tt":
        return "vtv6"
    return key


def parse_m3u(content: str, source: str) -> list[Channel]:
    channels: list[Channel] = []
    lines = [line.strip() for line in content.splitlines() if line.strip()]
    current_meta: dict[str, str] = {}

    for line in lines:
        if line.startswith("#EXTINF:"):
            attrs = dict(re.findall(r'([\w-]+)="([^"]*)"', line))
            name_match = re.search(r",([^,]+)$", line)
            current_meta = {
                "tvg_id": attrs.get("tvg-id", ""),
                "logo": attrs.get("tvg-logo", ""),
                "group": attrs.get("group-title", ""),
                "name": name_match.group(1).strip() if name_match else "Unknown",
            }
        elif not line.startswith("#") and line.startswith(("http://", "https://")):
            channels.append(
                Channel(
                    name=current_meta.get("name", "Unknown"),
                    url=line,
                    source=source,
                    tvg_id=current_meta.get("tvg_id", ""),
                    logo=current_meta.get("logo", ""),
                    group=current_meta.get("group", ""),
                )
            )
            current_meta = {}
    return channels


def parse_ndl(content: str, source: str) -> list[Channel]:
    text = content.strip()
    if text.startswith("#EXTM3U"):
        return parse_m3u(text, source)

    channels: list[Channel] = []
    try:
        data = json.loads(text)
    except json.JSONDecodeError:
        return parse_m3u(text, source)

    items = data if isinstance(data, list) else data.get("channels") or data.get("data") or []
    for item in items:
        if not isinstance(item, dict):
            continue
        url = item.get("url") or item.get("stream") or item.get("link") or ""
        if not str(url).startswith(("http://", "https://")):
            continue
        channels.append(
            Channel(
                name=str(item.get("name") or item.get("title") or "Unknown").strip(),
                url=str(url).strip(),
                source=source,
                tvg_id=str(item.get("tvg_id") or item.get("id") or "").strip(),
                logo=str(item.get("logo") or item.get("tvg_logo") or "").strip(),
                group=str(item.get("group") or item.get("category") or "").strip(),
            )
        )
    return channels


def build_vn_headers() -> dict[str, str]:
    fake_ip = os.getenv("FAKE_VN_IP", "113.160.1.1")
    return {
        "User-Agent": "Mozilla/5.0 (SmartTV; Linux; Tizen 7.0) AppleWebKit/537.36",
        "Accept": "*/*",
        "Accept-Language": "vi-VN,vi;q=0.9,en-US;q=0.8",
        "X-Forwarded-For": fake_ip,
        "X-Real-IP": fake_ip,
    }


def _index_epg_rows(payload: Any) -> dict[str, dict[str, str]]:
    catalog: dict[str, dict[str, str]] = {}
    if isinstance(payload, dict):
        rows = payload.get("channels") or payload.get("data") or []
    elif isinstance(payload, list):
        rows = payload
    else:
        rows = []

    for row in rows:
        if not isinstance(row, dict):
            continue
        raw_id = str(row.get("id") or row.get("tvg_id") or "").strip()
        raw_name = str(row.get("name") or row.get("title") or "").strip()
        entry = {
            "tvg_id": raw_id or strip_accents_key(raw_name),
            "logo": str(row.get("icon") or row.get("logo") or "").strip(),
            "group": str(row.get("group") or row.get("category") or "").strip(),
        }
        for candidate in (raw_id, raw_name):
            key = strip_accents_key(candidate)
            if key and key not in catalog:
                catalog[key] = entry
    return catalog


def load_local_epg_fallback(path: Path = EPG_FALLBACK_PATH) -> dict[str, dict[str, str]]:
    if not path.is_file():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        return _index_epg_rows(payload)
    except Exception as exc:
        print(f"[WARN] Lỗi đọc EPG fallback local: {exc}")
        return {}


async def fetch_epg_catalog(
    session: aiohttp.ClientSession,
    proxy: str | None,
) -> tuple[dict[str, dict[str, str]], str]:
    api_headers = {
        "Referer": "https://epg.io.vn/",
        "Accept": "application/json, text/plain, */*",
    }
    try:
        async with session.get(
            EPG_API_URL,
            proxy=proxy,
            headers=api_headers,
            timeout=aiohttp.ClientTimeout(total=20),
        ) as resp:
            resp.raise_for_status()
            payload = await resp.json(content_type=None)
            catalog = _index_epg_rows(payload)
            if catalog:
                return catalog, EPG_API_URL
    except Exception as exc:
        print(f"[WARN] Không lấy được EPG API ({exc}) -> chuyển sang fallback")

    if EPG_FALLBACK_URL:
        try:
            async with session.get(
                EPG_FALLBACK_URL,
                proxy=proxy,
                timeout=aiohttp.ClientTimeout(total=20),
            ) as resp:
                resp.raise_for_status()
                payload = await resp.json(content_type=None)
                catalog = _index_epg_rows(payload)
                if catalog:
                    return catalog, EPG_FALLBACK_URL
        except Exception as exc:
            print(f"[WARN] Không lấy được EPG_FALLBACK_URL ({exc})")

    local_catalog = load_local_epg_fallback()
    fallback_tvg = "https://vhd0.github.io/IPTV/epg_fallback.json"
    return local_catalog, fallback_tvg


def resolve_ott_meta(key: str, raw_name: str, url: str) -> tuple[str, str]:
    if key in OTT_CATALOG:
        canon_name, group = OTT_CATALOG[key]
        return group, canon_name

    if "zmp3" in url and "audio" in url:
        return "📻 Radio", raw_name.strip()

    if key.startswith("vtv") or "vietnamtoday" in key:
        return "📺 VTV", raw_name.strip()

    m_htv = re.fullmatch(r"htv(\d+)", key)
    if m_htv:
        return "📡 HTV", f"HTV{m_htv.group(1)} HD"

    if key.startswith("htvc"):
        return "🎬 HTVC", raw_name.strip()

    m_sctv = re.fullmatch(r"sctv(\d+)", key)
    if m_sctv:
        return "🎞️ SCTV", f"SCTV{m_sctv.group(1)} HD"

    if key.startswith("on") and not key.startswith("onair"):
        return "🎞️ VTVcab ON", raw_name.strip()

    if any(k in key for k in ("tintuc", "news")):
        return "📰 Tin tức", raw_name.strip()

    if any(k in key for k in ("thethao", "sport", "bongda", "golf")):
        return "⚽ Thể thao", raw_name.strip()

    return "🏙️ Địa phương", raw_name.strip()


def normalize_channel(ch: Channel, epg: dict[str, dict[str, str]]) -> Channel | None:
    if is_junk_channel(ch.name, ch.url):
        return None

    key = canonical_key_from_meta(ch.name, ch.tvg_id)
    cleaned = re.sub(
        r"\s*[\[(]?(fhd|hd|sd|4k|\d{3,4}[pi]|geo-blocked|not 24/7|backup\s*\d+)[\])]?\s*",
        " ",
        ch.name,
        flags=re.I,
    )
    cleaned = re.sub(r"\s{2,}", " ", cleaned).strip() or ch.name

    group, canon_name = resolve_ott_meta(key, cleaned, ch.url)
    epg_entry = epg.get(key, {})

    ch.canon_key = key
    ch.name = canon_name
    ch.group = group
    ch.tvg_id = key or ch.tvg_id
    ch.logo = ch.logo or epg_entry.get("logo") or FALLBACK_LOGOS.get(key, "")
    return ch


async def fetch_text(session: aiohttp.ClientSession, url: str, proxy: str | None) -> str:
    async with session.get(url, proxy=proxy, timeout=aiohttp.ClientTimeout(total=25)) as resp:
        resp.raise_for_status()
        return await resp.text(errors="ignore")


async def check_stream(
    session: aiohttp.ClientSession,
    ch: Channel,
    sem: asyncio.Semaphore,
    proxy: str | None,
) -> Channel | None:
    timeout = aiohttp.ClientTimeout(total=8, connect=4)
    async with sem:
        start = asyncio.get_running_loop().time()
        try:
            async with session.get(ch.url, proxy=proxy, timeout=timeout, allow_redirects=True) as resp:
                if resp.status not in (200, 206):
                    return None
                chunk = await resp.content.read(512)
                ctype = resp.headers.get("Content-Type", "").lower()
                text_head = chunk.decode("utf-8", errors="ignore").lower()

                is_playlist = "#extm3u" in text_head or "m3u8" in ctype or ch.url.endswith(".m3u8")
                is_media = (
                    "mpegurl" in ctype
                    or "video/" in ctype
                    or "audio/" in ctype
                    or "octet-stream" in ctype
                    or (len(chunk) > 0 and chunk[0] == 0x47)
                )
                if not (is_playlist or is_media):
                    return None

                ch.latency_ms = round((asyncio.get_running_loop().time() - start) * 1000, 1)
                return ch
        except Exception:
            return None


def deduplicate_one_per_channel(channels: list[Channel]) -> list[Channel]:
    """Mỗi kênh chuẩn hóa (theo group + canon_key) chỉ giữ 1 link alive tốt nhất."""
    best_by_key: dict[tuple[str, str], Channel] = {}
    for ch in channels:
        dedup_key = (ch.group, ch.canon_key or strip_accents_key(ch.name))
        prev = best_by_key.get(dedup_key)
        rank = (SOURCE_PRIORITY.get(ch.source, 99), ch.latency_ms)
        if not prev:
            best_by_key[dedup_key] = ch
        else:
            prev_rank = (SOURCE_PRIORITY.get(prev.source, 99), prev.latency_ms)
            if rank < prev_rank:
                best_by_key[dedup_key] = ch

    result = list(best_by_key.values())
    result.sort(
        key=lambda c: (
            GROUP_ORDER.get(c.group, 99),
            c.group,
            strip_accents_key(c.name),
            c.latency_ms,
        )
    )
    return result


def write_m3u(channels: list[Channel], output_path: Path, url_tvg: str) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    lines = [f'#EXTM3U url-tvg="{url_tvg}"']
    for ch in channels:
        safe_name = ch.name.replace('"', "")
        safe_group = ch.group.replace('"', "")
        lines.append(
            f'#EXTINF:-1 tvg-id="{ch.tvg_id}" tvg-name="{safe_name}" '
            f'tvg-logo="{ch.logo}" group-title="{safe_group}",{safe_name}'
        )
        lines.append(ch.url)
    output_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


async def main() -> None:
    proxy = os.getenv("VN_PROXY") or None
    connector = aiohttp.TCPConnector(limit=100, ssl=False)

    async with aiohttp.ClientSession(connector=connector, headers=build_vn_headers()) as session:
        epg_catalog, url_tvg = await fetch_epg_catalog(session, proxy)
        raw_channels: list[Channel] = []

        for source_name, url in SOURCES:
            try:
                content = await fetch_text(session, url, proxy)
                parsed = parse_ndl(content, source_name) if url.endswith(".ndl") else parse_m3u(content, source_name)
                print(f"[INFO] {source_name}: {len(parsed)} luồng")
                raw_channels.extend(parsed)
            except Exception as exc:
                print(f"[WARN] Lỗi tải {source_name}: {exc}")

        normalized = [
            norm for ch in raw_channels if (norm := normalize_channel(ch, epg_catalog)) is not None
        ]

        unique_urls = list({ch.url: ch for ch in normalized}.values())
        sem = asyncio.Semaphore(40)
        checked = await asyncio.gather(
            *(check_stream(session, ch, sem, proxy) for ch in unique_urls)
        )
        alive = [ch for ch in checked if ch is not None]

    merged = deduplicate_one_per_channel(alive)
    write_m3u(merged, OUTPUT_PATH, url_tvg=url_tvg)
    host_sample = urlparse(merged[0].url).netloc if merged else "N/A"
    print(f"[DONE] Xuất {len(merged)} kênh (1 link/kênh) -> {OUTPUT_PATH} (ví dụ host: {host_sample})")


if __name__ == "__main__":
    asyncio.run(main())
