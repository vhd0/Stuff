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
    ("dltivi", "https://raw.githubusercontent.com/DinhLap96/ListTivi/refs/heads/main/ListTiVi/dltivi_v2.ndl"),
    ("vietng", "https://raw.githubusercontent.com/vietng228/m3u/refs/heads/main/test.m3u"),
    ("iptv_org", "https://raw.githubusercontent.com/iptv-org/iptv/refs/heads/master/streams/vn.m3u"),
]

EPG_API_URL = "https://epg.io.vn/api/v1/channels"
OUTPUT_PATH = Path("m3u/listtivi.m3u")

# Tùy chỉnh thứ tự ưu tiên nguồn (số nhỏ hơn = ưu tiên cao hơn)
SOURCE_PRIORITY = {"dltivi": 1, "vietng": 2, "iptv_org": 3}

# Chuẩn hóa tên kênh kiểu OTT (FPT Play / TV360 / MyTV)
CANONICAL_MAP: dict[str, tuple[str, str]] = {
    "vtv1": ("VTV1 HD", "VTV"),
    "vtv2": ("VTV2 HD", "VTV"),
    "vtv3": ("VTV3 HD", "VTV"),
    "vtv4": ("VTV4 HD", "VTV"),
    "vtv5": ("VTV5 HD", "VTV"),
    "vtv5taynguyen": ("VTV5 Tây Nguyên", "VTV"),
    "vtv5nambo": ("VTV5 Tây Nam Bộ", "VTV"),
    "vtv7": ("VTV7 HD", "VTV"),
    "vtv8": ("VTV8 HD", "VTV"),
    "vtv9": ("VTV9 HD", "VTV"),
    "vtvcantho": ("VTV Cần Thơ", "VTV"),
    "htv7": ("HTV7 HD", "HTV & Địa phương"),
    "htv9": ("HTV9 HD", "HTV & Địa phương"),
    "htvthethao": ("HTV Thể Thao", "Thể thao"),
    "thvl1": ("THVL1 HD", "HTV & Địa phương"),
    "thvl2": ("THVL2 HD", "HTV & Địa phương"),
    "thvl3": ("THVL3 HD", "HTV & Địa phương"),
    "thvl4": ("THVL4 HD", "HTV & Địa phương"),
    "hanoi1": ("HanoiTV1 HD", "HTV & Địa phương"),
    "hanoi2": ("HanoiTV2 HD", "HTV & Địa phương"),
    "vtc1": ("VTC1 HD", "VTC"),
    "vtc2": ("VTC2 HD", "VTC"),
    "vtc3": ("VTC3 HD", "VTC"),
    "antv": ("ANTV", "Tin tức"),
    "qpvn": ("QPVN", "Tin tức"),
    "quochoitv": ("Quốc Hội TV", "Tin tức"),
    "nhandantv": ("Nhân Dân TV", "Tin tức"),
}


@dataclass
class Channel:
    name: str
    url: str
    source: str
    tvg_id: str = ""
    logo: str = ""
    group: str = "Khác"
    latency_ms: float = 9999.0


def strip_accents_key(text: str) -> str:
    normalized = unicodedata.normalize("NFD", text.lower())
    no_marks = "".join(ch for ch in normalized if unicodedata.category(ch) != "Mn")
    return re.sub(r"[^a-z0-9]", "", no_marks.replace("đ", "d"))


def guess_group(canon_name: str, raw_group: str) -> str:
    key = strip_accents_key(canon_name)
    if key.startswith("vtv"):
        return "VTV"
    if key.startswith("vtc"):
        return "VTC"
    if key.startswith("sctv"):
        return "SCTV"
    if any(k in key for k in ("thethao", "sport", "bongda", "golf", "tennis")):
        return "Thể thao"
    if any(k in key for k in ("tintuc", "news", "antv", "qpvn", "nhandan", "quochoi")):
        return "Tin tức"
    if raw_group:
        return raw_group.strip()
    return "Địa phương & Giải trí"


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
    """Hỗ trợ cả định dạng JSON (thường gặp ở .ndl) lẫn M3U fallback."""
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
        "CF-IPCountry": "VN",
    }


async def fetch_text(session: aiohttp.ClientSession, url: str, proxy: str | None) -> str:
    async with session.get(url, proxy=proxy, timeout=aiohttp.ClientTimeout(total=25)) as resp:
        resp.raise_for_status()
        return await resp.text(errors="ignore")


async def fetch_epg_catalog(session: aiohttp.ClientSession, proxy: str | None) -> dict[str, dict[str, str]]:
    catalog: dict[str, dict[str, str]] = {}
    try:
        async with session.get(
            EPG_API_URL, proxy=proxy, timeout=aiohttp.ClientTimeout(total=20)
        ) as resp:
            resp.raise_for_status()
            payload: Any = await resp.json(content_type=None)
    except Exception as exc:
        print(f"[WARN] Không lấy được EPG API: {exc}")
        return catalog

    rows = payload if isinstance(payload, list) else payload.get("data") or payload.get("channels") or []
    for row in rows:
        if not isinstance(row, dict):
            continue
        raw_name = str(row.get("name") or row.get("title") or "").strip()
        key = strip_accents_key(raw_name)
        if not key:
            continue
        catalog[key] = {
            "tvg_id": str(row.get("id") or row.get("tvg_id") or raw_name).strip(),
            "logo": str(row.get("icon") or row.get("logo") or "").strip(),
            "group": str(row.get("group") or row.get("category") or "").strip(),
        }
    return catalog


def normalize_channel(ch: Channel, epg: dict[str, dict[str, str]]) -> Channel:
    clean_name = re.sub(r"\s*[\[(]?(fhd|hd|sd|4k|hls|abr)[\])]?\s*$", "", ch.name, flags=re.I).strip()
    key = strip_accents_key(clean_name or ch.name)

    if key in CANONICAL_MAP:
        canon_name, default_group = CANONICAL_MAP[key]
    else:
        canon_name = clean_name or ch.name
        default_group = ch.group

    epg_entry = epg.get(key) or next(
        (v for k, v in epg.items() if key and (key in k or k in key)),
        {},
    )

    ch.name = canon_name
    ch.tvg_id = ch.tvg_id or epg_entry.get("tvg_id") or key
    ch.logo = ch.logo or epg_entry.get("logo") or ""
    ch.group = guess_group(canon_name, epg_entry.get("group") or default_group)
    return ch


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
                text_head = chunk.decode("utf-8", errors="ignore")

                is_playlist = "#extm3u" in text_head.lower() or "m3u8" in ctype or ch.url.endswith(".m3u8")
                is_media = (
                    "mpegurl" in ctype
                    or "video/" in ctype
                    or "octet-stream" in ctype
                    or (len(chunk) > 0 and chunk[0] == 0x47)  # MPEG-TS sync byte
                )
                if not (is_playlist or is_media):
                    return None

                ch.latency_ms = round((asyncio.get_running_loop().time() - start) * 1000, 1)
                return ch
        except Exception:
            return None


def deduplicate_channels(channels: list[Channel]) -> list[Channel]:
    # 1. Khử trùng URL chính xác, giữ bản có độ trễ thấp hơn / nguồn ưu tiên cao hơn
    by_url: dict[str, Channel] = {}
    for ch in channels:
        prev = by_url.get(ch.url)
        if not prev or (SOURCE_PRIORITY[ch.source], ch.latency_ms) < (
            SOURCE_PRIORITY[prev.source],
            prev.latency_ms,
        ):
            by_url[ch.url] = ch

    # 2. Giới hạn tối đa 3 link dự phòng tốt nhất cho mỗi kênh chuẩn hóa
    grouped: dict[str, list[Channel]] = {}
    for ch in by_url.values():
        key = strip_accents_key(ch.name)
        grouped.setdefault(key, []).append(ch)

    final_list: list[Channel] = []
    for key, items in grouped.items():
        items.sort(key=lambda c: (SOURCE_PRIORITY[c.source], c.latency_ms))
        for idx, ch in enumerate(items[:3], start=1):
            if idx > 1:
                ch.name = f"{ch.name} (Backup {idx})"
            final_list.append(ch)

    final_list.sort(key=lambda c: (c.group, strip_accents_key(c.name), c.latency_ms))
    return final_list


def write_m3u(channels: list[Channel], output_path: Path) -> None:
    output_path.parent.mkdir(parents=True, exist_ok=True)
    lines = ['#EXTM3U url-tvg="https://epg.io.vn/api/v1/channels"']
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
        epg_catalog = await fetch_epg_catalog(session, proxy)
        raw_channels: list[Channel] = []

        for source_name, url in SOURCES:
            try:
                content = await fetch_text(session, url, proxy)
                parsed = parse_ndl(content, source_name) if url.endswith(".ndl") else parse_m3u(content, source_name)
                print(f"[INFO] {source_name}: {len(parsed)} luồng")
                raw_channels.extend(parsed)
            except Exception as exc:
                print(f"[WARN] Lỗi tải {source_name}: {exc}")

        normalized = [normalize_channel(ch, epg_catalog) for ch in raw_channels]

        # Loại trùng URL trước khi health check để tiết kiệm thời gian
        unique_before_check = list({ch.url: ch for ch in normalized}.values())
        sem = asyncio.Semaphore(40)
        checked = await asyncio.gather(
            *(check_stream(session, ch, sem, proxy) for ch in unique_before_check)
        )
        alive = [ch for ch in checked if ch is not None]

    merged = deduplicate_channels(alive)
    write_m3u(merged, OUTPUT_PATH)
    host_sample = urlparse(merged[0].url).netloc if merged else "N/A"
    print(f"[DONE] Xuất {len(merged)} kênh -> {OUTPUT_PATH} (ví dụ host: {host_sample})")


if __name__ == "__main__":
    asyncio.run(main())
