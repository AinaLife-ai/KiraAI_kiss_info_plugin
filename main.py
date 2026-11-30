# -*- coding: utf-8 -*-
"""KISS 官方情报插件（kiss_info_plugin）v2.1.0

- 检测：博客列表页 /kiss/（动态、9 条）+ 四个版本页；diary 翻页只做回补
- 调度：秒数 / 单位 / cron 列表 + 按源节流 + 每天固定日报
- 推送：逐条稳定 ID diff，只推新增；失败重试；重启不重推
- 细查：工具 kiss_info_query 支持 month / source / keyword / detail，命令 /kiss 看
- 不注入 system prompt；工具输出确定性；不改前缀缓存

兼容 KiraAI 2.29.7+（3.1.2 / 3.3.0 / 3.4.0 主测）。
"""
from __future__ import annotations

import asyncio
import html as _html
import inspect
import json
import os
import random
import re
import socket
import sys
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Set, Tuple

try:
    import httpx
except Exception:  # pragma: no cover - httpx 是框架依赖，缺失时回落 urllib
    httpx = None

from core.plugin import BasePlugin, logger, on, Priority, register
from core.chat import MessageChain, User, Group
from core.chat.message_elements import Text
from core.chat.message_utils import KiraMessageEvent, KiraMessageBatchEvent, KiraIMMessage
from core.utils.path_utils import get_config_path

PLUGIN_ID = "kiss_info_plugin"
VERSION = "2.1.0"
STATE_VERSION = 3
USER_AGENT = "Mozilla/5.0 (KISS-Info-Bot; +https://github.com/znq19/KiraAI_kiss_info_plugin)"

DEFAULT_INTERVAL = 300
DEFAULT_SCHEDULE = [str(DEFAULT_INTERVAL)]
PROBE_PORTS = (7890, 7897, 10809)
DEFAULT_SOURCE_POLL = [
    "news=0",
    "cm3d2=15m",
    "com3d2=15m",
    "crc3d=15m",
    "cres=15m",
    "dlc_shop=15m",
]

MAX_ITEMS_BRIEF = 5
MAX_ITEMS_FULL = 12
BODY_ITEMS_FULL = 3
BODY_EXCERPT_CHARS = 400
DEFAULT_DETAIL_CHARS = 1200
HISTORY_MAX_PAGES = 10
RECENT_MAX = 200
KNOWN_MAX = 2000

BLOG_URL = "https://www.kisskiss.tv/kiss/"
DLC_URL = "https://www.kisskiss.tv/kiss/diary.php?category=DLC"
DIARY_URL = "https://www.kisskiss.tv/kiss/diary.php"

SOURCES: Dict[str, Dict[str, str]] = {
    "cm3d2": {"name": "CM3D2", "url": "https://www.kisskiss.tv/cm3d2/update.php", "kind": "version"},
    "com3d2": {"name": "COM3D2&2.5", "url": "https://com3d2.jp/update/", "kind": "version"},
    "crc3d": {"name": "CRC3D", "url": "https://crc3d3.jp/update/", "kind": "version"},
    "cres": {"name": "CR EditSystem", "url": "https://cr-edit.jp/update/", "kind": "version"},
    "news": {"name": "KISS公告", "url": BLOG_URL, "kind": "blog"},
    "dlc_shop": {"name": "DLC商店", "url": DLC_URL, "kind": "blog"},
}

PUSH_PROMPT_CHANGE = (
    "【KISS 官网自动推送】以下是你盯的 KISS 官网刚更新的内容。\n"
    "请用你自己的口吻转述给这个会话：日文标题翻成中文，版本号、日期、链接讲清楚。\n"
    "不要照抄这段说明，也不要把这条当成用户在向你提问；没给的信息不要编。\n\n"
)
PUSH_PROMPT_DIGEST = (
    "【KISS 日报】{clock}：自上次日报以来，官网新增 {count} 条。\n"
    "请用你自己的口吻做一个简短日报：日文标题翻成中文，重点说清楚「更新了什么」，链接附在后面。\n"
    "不要照抄这段说明；没给的信息不要编。\n\n"
)
PUSH_PROMPT_SNAPSHOT_NEW = (
    "【KISS 日报·当前最新】到点例行播报。自上次日报以来新增 {count} 条，下面是当前最新状态。\n"
    "请用你自己的口吻简短播报；没有给的信息不要编。\n\n"
)
PUSH_PROMPT_SNAPSHOT_SAME = (
    "【KISS 日报·当前最新】到点例行播报。自上次日报以来官网没有新内容，以下是当前最新状态。\n"
    "请用你自己的口吻简短播报；没有给的信息不要编。\n\n"
)

ALIASES = {
    "@hourly": "0 * * * *",
    "@daily": "0 0 * * *",
    "@midnight": "0 0 * * *",
    "@weekly": "0 0 * * 0",
    "@monthly": "0 0 1 * *",
    "@yearly": "0 0 1 1 *",
    "@annually": "0 0 1 1 *",
}
UNITS = {"s": 1, "m": 60, "h": 3600, "d": 86400, "w": 604800}


# ============================================================================
# 调度：秒数 / 单位 / cron
# ============================================================================

class ScheduleError(ValueError):
    pass


def _parse_field(text: str, lo: int, hi: int, *, name: str) -> Tuple[Set[int], bool]:
    text = (text or "").strip()
    if not text:
        raise ScheduleError(f"{name} 字段为空")
    if text == "*":
        return set(range(lo, hi + 1)), False
    values: Set[int] = set()
    for part in text.split(","):
        part = part.strip()
        if not part:
            raise ScheduleError(f"{name} 字段有多余逗号")
        step = 1
        if "/" in part:
            base, _, step_s = part.partition("/")
            try:
                step = int(step_s)
            except ValueError:
                raise ScheduleError(f"{name} 步长不是整数: {part}")
            if step <= 0:
                raise ScheduleError(f"{name} 步长必须为正: {part}")
        else:
            base = part
        if base == "*":
            start, end = lo, hi
        elif "-" in base:
            a, _, b = base.partition("-")
            try:
                start, end = int(a), int(b)
            except ValueError:
                raise ScheduleError(f"{name} 范围不是整数: {part}")
        else:
            if step != 1:
                try:
                    start = int(base)
                except ValueError:
                    raise ScheduleError(f"{name} 不是整数: {part}")
                end = hi
            else:
                try:
                    v = int(base)
                except ValueError:
                    raise ScheduleError(f"{name} 不是整数: {part}")
                values.add(v)
                continue
        if start > end:
            raise ScheduleError(f"{name} 范围起点大于终点: {part}")
        values.update(range(start, end + 1, step))
    for v in values:
        if not (lo <= v <= hi):
            raise ScheduleError(f"{name} 取值 {v} 超出 {lo}-{hi}")
    return values, True


@dataclass(frozen=True)
class CronSpec:
    minutes: frozenset
    hours: frozenset
    doms: frozenset
    months: frozenset
    dows: frozenset
    dom_restricted: bool
    dow_restricted: bool
    source: str

    @classmethod
    def parse(cls, text: str) -> "CronSpec":
        raw = (text or "").strip()
        if not raw:
            raise ScheduleError("空表达式")
        raw = ALIASES.get(raw.lower(), raw)
        fields = raw.split()
        if len(fields) == 5:
            m, h, dom, mon, dow = fields
        elif len(fields) == 1 and ":" in fields[0]:
            hh, _, mm = fields[0].partition(":")
            m, h, dom, mon, dow = mm, hh, "*", "*", "*"
        else:
            raise ScheduleError(f"cron 需要 5 段（分 时 日 月 周），或用 HH:MM：{text!r}")
        minutes, _ = _parse_field(m, 0, 59, name="分钟")
        hours, _ = _parse_field(h, 0, 23, name="小时")
        doms, dom_r = _parse_field(dom, 1, 31, name="日")
        months, _ = _parse_field(mon, 1, 12, name="月")
        dows_raw, dow_r = _parse_field(dow, 0, 7, name="星期")
        dows = {0 if d == 7 else d for d in dows_raw}
        return cls(frozenset(minutes), frozenset(hours), frozenset(doms),
                   frozenset(months), frozenset(dows), dom_r, dow_r, raw)

    def _day_matches(self, dt: datetime) -> bool:
        if dt.month not in self.months:
            return False
        dom_ok = dt.day in self.doms
        dow_ok = (dt.weekday() + 1) % 7 in self.dows
        if self.dom_restricted and self.dow_restricted:
            return dom_ok or dow_ok
        if self.dom_restricted:
            return dom_ok
        if self.dow_restricted:
            return dow_ok
        return True

    def next_after(self, ts: float, tz=None, *, max_days: int = 366 * 5) -> float:
        base = datetime.fromtimestamp(ts, tz)
        base = base.replace(second=0, microsecond=0) + timedelta(minutes=1)
        day = base
        hours = sorted(self.hours)
        minutes = sorted(self.minutes)
        for _ in range(max_days):
            if self._day_matches(day):
                for h in hours:
                    if h < day.hour:
                        continue
                    for mi in minutes:
                        if h == day.hour and mi < day.minute:
                            continue
                        cand = day.replace(hour=h, minute=mi, second=0, microsecond=0)
                        if cand >= base:
                            return cand.timestamp()
            day = (day + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)
        raise ScheduleError(f"未来 {max_days} 天内没有触发点：{self.source}")


@dataclass(frozen=True)
class IntervalLine:
    seconds: int
    source: str


def parse_interval(text: str, *, minimum: int = 60) -> int:
    raw = (text or "").strip().lower()
    if not raw:
        raise ScheduleError("空间隔")
    unit = 1
    if raw[-1] in UNITS:
        unit = UNITS[raw[-1]]
        raw = raw[:-1]
    try:
        value = float(raw)
    except ValueError:
        raise ScheduleError(f"不是合法秒数/间隔: {text!r}")
    if value <= 0:
        raise ScheduleError(f"间隔必须为正: {text!r}")
    seconds = int(round(value * unit))
    if seconds < minimum:
        raise ScheduleError(f"间隔 {seconds}s 小于最小 {minimum}s")
    return seconds


def parse_schedule_line(line: str, minimum: int = 60):
    text = (line or "").strip()
    if not text or text.startswith("#"):
        return None
    low = text.lower()
    if low[-1:] in UNITS or low.replace(".", "", 1).isdigit():
        return IntervalLine(parse_interval(text, minimum=minimum), text)
    return CronSpec.parse(text)


def parse_schedule(lines: Iterable[str], minimum: int = 60):
    specs, errors = [], []
    for line in lines:
        try:
            spec = parse_schedule_line(line, minimum=minimum)
        except ScheduleError as exc:
            errors.append(f"{line!r}: {exc}")
            continue
        if spec is not None:
            specs.append(spec)
    return specs, errors


def prev_fire(spec: CronSpec, now: float, tz=None, *, max_iter: int = 64) -> Optional[float]:
    """Last fire at or before now (best-effort, capped)."""
    t = now - 86400 * 2
    last = None
    for _ in range(max_iter):
        try:
            nxt = spec.next_after(t, tz)
        except ScheduleError:
            return last
        if nxt > now:
            break
        last = nxt
        t = nxt
    return last


# ============================================================================
# 文本与解析
# ============================================================================

def _decode(raw: bytes, charset: Optional[str]) -> str:
    for enc in (charset, "utf-8", "cp932"):
        if not enc:
            continue
        try:
            return raw.decode(enc)
        except Exception:
            continue
    return raw.decode("utf-8", errors="ignore")


def _charset(content_type: str) -> Optional[str]:
    m = re.search(r"charset=([\w\-]+)", content_type or "", re.I)
    return m.group(1) if m else None


def strip_tags(raw: str) -> str:
    s = re.sub(r"(?is)<(script|style)[^>]*>.*?</\1>", " ", raw or "")
    s = re.sub(r"(?s)<[^>]+>", " ", s)
    s = _html.unescape(s).replace("\xa0", " ")
    return re.sub(r"\s+", " ", s).strip()


def _abs_url(link: str, base: str = "") -> str:
    link = (link or "").strip()
    if not link:
        return ""
    if link.startswith("http"):
        return link
    if link.startswith("//"):
        return "https:" + link
    return urllib.parse.urljoin(base or DIARY_URL, link)


def _blog_key(link: str, date: str = "", title: str = "") -> str:
    m = re.search(r"[?&]no=(\d+)", link or "")
    if m:
        return f"no:{m.group(1)}"
    if link:
        return f"url:{link}"
    return f"t:{date}|{title}"


def parse_kiss_index(raw: str) -> List[Dict[str, Any]]:
    """Parse https://www.kisskiss.tv/kiss/ (9 cards, dynamic)."""
    if not raw:
        return []
    out: List[Dict[str, Any]] = []
    for block in re.findall(r"<li[^>]*>(.*?)</li>", raw, re.S | re.I):
        m = re.search(r"diary\.php\?no=(\d+)", block)
        if not m:
            continue
        t = re.search(r"<time[^>]*>(.*?)</time>", block, re.S | re.I)
        h = re.search(r"<h1[^>]*>(.*?)</h1>", block, re.S | re.I)
        d = re.search(r'<div class="news_text"[^>]*>(.*?)</div>', block, re.S | re.I)
        date_raw = strip_tags(t.group(1)) if t else ""
        dm = re.search(r"(\d{4})[.\-/年](\d{1,2})[.\-/月](\d{1,2})", date_raw)
        date = (f"{dm.group(1)}-{int(dm.group(2)):02d}-{int(dm.group(3)):02d}"
                if dm else date_raw)
        link = f"{DIARY_URL}?no={m.group(1)}"
        title = _html.unescape(strip_tags(h.group(1))) if h else ""
        if not title:
            continue
        out.append({
            "key": f"no:{m.group(1)}",
            "date": date,
            "title": title,
            "link": link,
            "teaser": _html.unescape(strip_tags(d.group(1))) if d else "",
        })
    return out


def parse_diary_list(raw: str, base: str = DIARY_URL) -> List[Dict[str, Any]]:
    if not raw:
        return []
    out: List[Dict[str, Any]] = []
    for block in re.findall(r'<table class="blog_frame_top">(.*?)</table>', raw, re.S | re.I):
        th = re.search(r"<th[^>]*>(.*?)</th>", block, re.S | re.I)
        a = re.search(r'<a[^>]*href="([^"]*)"[^>]*>(.*?)</a>', block, re.S | re.I)
        if not a:
            continue
        date_raw = strip_tags(th.group(1)) if th else ""
        dm = re.search(r"(\d{4})年(\d{1,2})月(\d{1,2})日", date_raw)
        date = (f"{dm.group(1)}-{int(dm.group(2)):02d}-{int(dm.group(3)):02d}"
                if dm else date_raw)
        title = _html.unescape(strip_tags(a.group(2)))
        link = _abs_url(_html.unescape(a.group(1)), base)
        if not title or not link:
            continue
        out.append({
            "key": _blog_key(link, date, title),
            "date": date,
            "title": title,
            "link": link,
            "teaser": "",
        })
    return out


def parse_article(raw: str, limit: int = DEFAULT_DETAIL_CHARS) -> Dict[str, str]:
    out = {"title": "", "date": "", "body": ""}
    if not raw:
        return out
    m = re.search(r'<meta[^>]+name=["\']twitter:title["\'][^>]+content=["\'](.*?)["\']', raw, re.S | re.I)
    if m:
        title = _html.unescape(m.group(1)).strip()
        out["title"] = re.sub(r"^KISSスタッフブログ\s*-\s*", "", title).strip()
    md = re.search(r"(\d{4})年(\d{1,2})月(\d{1,2})日\s*[（(](\d{1,2}):(\d{2})[)）]", raw)
    if md:
        out["date"] = (f"{md.group(1)}-{int(md.group(2)):02d}-{int(md.group(3)):02d} "
                       f"{int(md.group(4)):02d}:{md.group(5)}")
    tag = raw.find('class="blog_frame_middle"')
    start = raw.find(">", tag) + 1 if tag != -1 else -1
    end = raw.find('class="blog_data"', start if start != -1 else 0)
    if start > 0 and end > start:
        body = strip_tags(raw[start:end])
        if body:
            out["body"] = body if len(body) <= limit else body[:limit].rstrip() + "…"
    if not out["body"]:
        m = re.search(r'<meta[^>]+name=["\']twitter:description["\'][^>]+content=["\'](.*?)["\']',
                      raw, re.S | re.I)
        if m:
            body = _html.unescape(m.group(1)).strip()
            out["body"] = body if len(body) <= limit else body[:limit].rstrip() + "…"
    return out


def parse_version_page(raw: str) -> Dict[str, Any]:
    """Version + date, anchored to the first Ver. block.

    Returns versions (list; COM3D2&2.5 has two) and date.
    """
    if not raw:
        return {}
    mv = re.search(r"Ver\.?\s*(\d+(?:\.\d+){1,3})", raw, re.I)
    if not mv:
        return {}
    md = re.search(r"(\d{4})[/年.](\d{1,2})[/月.](\d{1,2})", raw[mv.start():mv.start() + 2500])
    date = ""
    date_pos = None
    if md:
        date = f"{md.group(1)}-{int(md.group(2)):02d}-{int(md.group(3)):02d}"
        date_pos = mv.start() + md.start()
    versions: List[str] = []
    for m in re.finditer(r"<!--QW_TITLE-->(.*?)<!--/QW_TITLE-->", raw, re.S | re.I):
        if m.start() < mv.start() - 1000:
            continue
        if date_pos is not None and m.start() > date_pos:
            break
        for v in re.findall(r"Ver\.?\s*(\d+(?:\.\d+){1,3})", m.group(1), re.I):
            if v not in versions:
                versions.append(v)
    if not versions:
        versions = [mv.group(1)]
    return {"versions": versions, "version": " / ".join(versions), "date": date}


# ============================================================================
# HTTP
# ============================================================================

def _urllib_get(url: str, max_bytes: int = 0) -> Optional[str]:
    try:
        req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read(max_bytes) if max_bytes else resp.read()
            charset = resp.headers.get_content_charset()
        return _decode(raw, charset)
    except Exception:
        return None


def _normalize_proxy(value: str) -> Optional[str]:
    v = (value or "").strip()
    if not v:
        return None
    # WinINET 形式：http=127.0.0.1:7890;https=127.0.0.1:7890
    if "=" in v and "://" not in v:
        parts: Dict[str, str] = {}
        for seg in v.split(";"):
            k, _, val = seg.partition("=")
            if val:
                parts[k.strip().lower()] = val.strip()
        v = parts.get("https") or parts.get("http") or ""
        if not v:
            return None
    if "://" not in v:
        v = "http://" + v
    return v


def _windows_system_proxy() -> Optional[str]:
    if sys.platform != "win32":
        return None
    try:
        import winreg
        key = winreg.OpenKey(
            winreg.HKEY_CURRENT_USER,
            r"Software\Microsoft\Windows\CurrentVersion\Internet Settings",
        )
        try:
            enabled, _ = winreg.QueryValueEx(key, "ProxyEnable")
            if not enabled:
                return None
            server, _ = winreg.QueryValueEx(key, "ProxyServer")
        finally:
            winreg.CloseKey(key)
        return _normalize_proxy(str(server))
    except Exception:
        return None


def _port_open(host: str, port: int, timeout: float = 0.15) -> bool:
    try:
        with socket.create_connection((host, port), timeout=timeout):
            return True
    except Exception:
        return False


def resolve_proxy(pref: str) -> Tuple[Optional[str], str]:
    """Resolve proxy: explicit > env > Windows system > local ports > direct.

    Runs in a worker thread (socket probes must not block the event loop).
    """
    raw = (pref or "").strip()
    low = raw.lower()
    if low in ("direct", "none", "off"):
        return None, "direct"
    if low and low != "auto":
        return _normalize_proxy(raw), "config"
    # Windows 系统代理优先于环境变量：Clash「系统代理」是用户真实意图
    system = _windows_system_proxy()
    if system:
        return system, "windows-system"
    for key in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"):
        value = os.environ.get(key, "").strip()
        if value:
            return _normalize_proxy(value), f"env:{key}"
    for port in PROBE_PORTS:
        if _port_open("127.0.0.1", port):
            return f"http://127.0.0.1:{port}", f"local:{port}"
    return None, "direct"


class _Http:
    """HTTP client with a sticky active route.

    初始线路：proxy=auto -> direct；显式 proxy -> proxy；proxy=direct -> direct。
    请求：先试 active；失败才试另一条（只一次）；另一条成功则切过去并一直用；
    两条都失败则报错，active 不变。没有冷却、没有定时切回。
    """

    def __init__(self) -> None:
        self._proxy_client = None
        self._direct_client = None
        self._lock = asyncio.Lock()
        self._proxy_url: Optional[str] = None
        self._proxy_source = "direct"
        self._active = "direct"
        self._connect_timeout = 10.0
        self._read_timeout = 30.0
        self._retries = 2
        self._errors: Dict[str, str] = {}

    async def configure(self, proxy: Optional[str], source: str, *,
                        prefer_proxy: bool = False,
                        connect_timeout: float = 10.0, read_timeout: float = 30.0,
                        retries: int = 2) -> None:
        async with self._lock:
            await self._close_locked()
            self._proxy_url = proxy
            self._proxy_source = source
            self._active = "proxy" if (proxy and prefer_proxy) else "direct"
            self._connect_timeout = max(3.0, float(connect_timeout))
            self._read_timeout = max(5.0, float(read_timeout))
            self._retries = max(1, min(3, int(retries)))
            self._errors.clear()

    async def _close_locked(self) -> None:
        for attr in ("_proxy_client", "_direct_client"):
            client = getattr(self, attr)
            if client is not None:
                try:
                    await client.aclose()
                except Exception:
                    pass
                setattr(self, attr, None)

    async def _build_client(self, proxy: Optional[str]):
        return httpx.AsyncClient(
            headers={"User-Agent": USER_AGENT, "Accept-Language": "ja,en;q=0.8,zh;q=0.6"},
            follow_redirects=True,
            proxy=proxy,
            trust_env=False,
            limits=httpx.Limits(max_connections=6, max_keepalive_connections=4),
            timeout=httpx.Timeout(connect=self._connect_timeout, read=self._read_timeout,
                                  write=10.0, pool=5.0),
        )

    async def _get_client(self, route: str):
        if httpx is None:
            return None
        async with self._lock:
            if route == "proxy":
                if not self._proxy_url:
                    return None
                if self._proxy_client is None:
                    try:
                        self._proxy_client = await self._build_client(self._proxy_url)
                    except Exception as exc:
                        logger.warning(f"[kiss-info] 代理客户端初始化失败（{self._proxy_url}）：{exc}")
                        return None
                return self._proxy_client
            if self._direct_client is None:
                self._direct_client = await self._build_client(None)
            return self._direct_client

    def proxy_info(self) -> Tuple[Optional[str], str]:
        return self._proxy_url, self._proxy_source

    def active_route(self) -> str:
        return self._active

    def proxy_state(self) -> str:
        if not self._proxy_url:
            return "直连（未配置代理）"
        return "代理（直连备用）" if self._active == "proxy" else "直连（代理备用）"

    def last_error(self, url: str) -> str:
        return self._errors.get(url, "")

    async def _read_once(self, client, url: str, max_bytes: int) -> Tuple[Optional[str], int]:
        async with client.stream("GET", url) as resp:
            if resp.status_code >= 400:
                return None, resp.status_code
            chunks: List[bytes] = []
            total = 0
            async for chunk in resp.aiter_bytes():
                chunks.append(chunk)
                total += len(chunk)
                if max_bytes and total >= max_bytes:
                    break
            return _decode(b"".join(chunks), _charset(resp.headers.get("content-type", ""))), resp.status_code

    @staticmethod
    def _is_proxy_failure(status: int) -> bool:
        return status in (407, 502, 503, 504)

    async def _try_route(self, route: str, url: str, max_bytes: int,
                         attempts: int) -> Tuple[Optional[str], str, bool]:
        """Returns (text, reason, site_error). site_error=True 表示站点 4xx，不是线路问题。"""
        client = await self._get_client(route)
        if client is None:
            return None, "client unavailable", False
        last_exc = None
        last_status = 0
        for attempt in range(attempts):
            try:
                text, status = await self._read_once(client, url, max_bytes)
                last_status = status
                if text is not None:
                    return text, "", False
                if 400 <= status < 500 and not self._is_proxy_failure(status):
                    return None, f"HTTP {status}", True
                if attempt < attempts - 1:
                    await asyncio.sleep(0.4 + random.random() * 0.4)
                    continue
                break
            except Exception as exc:
                last_exc = exc
                if attempt < attempts - 1:
                    await asyncio.sleep(0.4 + random.random() * 0.4)
                    continue
                break
        reason = f"{type(last_exc).__name__}: {last_exc}" if last_exc is not None else f"HTTP {last_status}"
        return None, reason, False

    async def get_text(self, url: str, *, max_bytes: int = 0) -> Optional[str]:
        if httpx is None:
            text = await asyncio.to_thread(_urllib_get, url, max_bytes)
            if text is None:
                self._errors[url] = "urllib failed"
            return text
        routes = [self._active]
        other = "direct" if self._active == "proxy" else "proxy"
        if other == "proxy" and not self._proxy_url:
            other = ""
        if other:
            routes.append(other)

        errors: List[str] = []
        for idx, route in enumerate(routes):
            text, reason, site_error = await self._try_route(
                route, url, max_bytes, self._retries if idx == 0 else 1)
            if text is not None:
                if route != self._active:
                    logger.info(f"[kiss-info] 线路切换：{self._active} -> {route}（原线路失败）")
                    self._active = route
                self._errors.pop(url, None)
                return text
            label = "代理" if route == "proxy" else "直连"
            errors.append(f"{label}: {reason}")
            if site_error:
                # 站点 4xx：换线路也没用，直接返回
                self._errors[url] = errors[-1]
                return None
        self._errors[url] = " | ".join(errors) or "抓取失败"
        logger.warning(f"[kiss-info] GET failed {url}: {self._errors[url]}")
        return None

    async def probe_route(self, route: str, url: str, timeout: float = 8.0) -> Tuple[bool, str]:
        """只读探测一条线路，不改变 active。"""
        if route == "proxy" and not self._proxy_url:
            return False, "未配置代理"
        client = await self._get_client(route)
        if client is None:
            return False, "无法创建客户端"
        t0 = time.time()
        try:
            text, status = await asyncio.wait_for(self._read_once(client, url, 0), timeout)
            dt = time.time() - t0
            if text is not None:
                return True, f"OK HTTP {status} / {dt:.1f}s"
            if 400 <= status < 500 and not self._is_proxy_failure(status):
                return True, f"HTTP {status}（可达，站点拒绝） / {dt:.1f}s"
            return False, f"HTTP {status} / {dt:.1f}s"
        except Exception as exc:
            return False, f"{type(exc).__name__}: {exc} / {time.time() - t0:.1f}s"

    async def aclose(self) -> None:
        async with self._lock:
            await self._close_locked()

# ============================================================================
# 状态
# ============================================================================

def _default_state() -> Dict[str, Any]:
    return {
        "v": STATE_VERSION,
        "seq": 0,
        "known": {},
        "sources": {},
        "recent": [],
        "targets": {},
        "delivery": {"last_digest_slot": 0, "last_digest_at": 0,
                     "last_push_at": 0, "last_push_seq": 0},
    }


def _safe_int(value, default: int, lo: int, hi: int) -> int:
    try:
        n = int(value)
    except Exception:
        return default
    return max(lo, min(hi, n))


# ============================================================================
# 插件
# ============================================================================

class KissInfoPlugin(BasePlugin):
    def __init__(self, ctx, cfg: dict):
        super().__init__(ctx, cfg)
        self._http = _Http()
        self._proxy_url: Optional[str] = None
        self._proxy_source = "direct"
        self._wake = asyncio.Event()
        self._task: Optional[asyncio.Task] = None
        self._stopped = False
        self._inflight: Dict[str, asyncio.Task] = {}
        self._sem: Optional[asyncio.Semaphore] = None
        self._state: Dict[str, Any] = _default_state()
        self._dirty = False
        self._save_lock: Optional[asyncio.Lock] = None
        self._last_round = 0.0
        self._next_round_at = 0.0
        self._next_digest_at = 0.0
        self._pending_since = 0.0
        self._retry_at = 0.0
        self._detail_cache: Dict[str, Tuple[float, str]] = {}
        self._month_cache: Dict[str, Tuple[float, List[Dict[str, Any]]]] = {}
        self._schedule: List[Any] = []
        self._schedule_errors: List[str] = []
        self._digest_specs: List[CronSpec] = []
        self._digest_errors: List[str] = []
        self._dlc_keys: Set[str] = set()
        self.cache_path: Optional[Path] = None
        self.legacy_cache_path: Optional[Path] = None
        self._parse_config()

    # ---------------- 配置 ----------------

    @staticmethod
    def _as_list(value) -> List[str]:
        if isinstance(value, list):
            return [str(v).strip() for v in value if str(v).strip()]
        return [v.strip() for v in str(value or "").splitlines() if v.strip()]

    def _parse_config(self) -> None:
        sec = self.plugin_cfg.get("section_main", {}) or {}
        sch = self.plugin_cfg.get("section_schedule", {}) or {}
        sch.pop("check_interval", None)  # v1 遗留字段：不再读取，也不再写回
        fwd = self.plugin_cfg.get("section_forward", {}) or {}
        net = self.plugin_cfg.get("section_network", {}) or {}
        srcs = self.plugin_cfg.get("section_sources", {}) or {}

        self.enabled = bool(sec.get("enabled", True))
        self.enable_llm_tool = bool(sec.get("enable_llm_tool", True))
        self.enable_command = bool(sec.get("enable_command", False))
        self.content_depth = str(sec.get("content_depth", "brief") or "brief")
        if self.content_depth not in ("brief", "full"):
            self.content_depth = "brief"
        mode = str(sec.get("push_mode", "bot") or "bot").strip().lower()
        self.push_mode = mode if mode in ("bot", "raw") else "bot"
        self.push_also_raw = bool(sec.get("push_also_raw", False))
        self.push_targets = self._as_list(sec.get("push_targets", []))
        self.max_items_per_push = _safe_int(sec.get("max_items_per_push", 8), 8, 1, 50)
        self.push_debounce = _safe_int(sec.get("push_debounce_sec", 60), 60, 0, 3600)
        self.push_on_first_run = bool(sec.get("push_on_first_run", False))
        self.owner_ids = set(self._as_list(sec.get("owner_ids", [])))
        self.admin_ids = set(self._as_list(sec.get("admin_ids", [])))
        self.detail_max_chars = _safe_int(sec.get("detail_max_chars", DEFAULT_DETAIL_CHARS),
                                          DEFAULT_DETAIL_CHARS, 200, 5000)

        self.auto_check = bool(sch.get("auto_check", False))
        self.check_schedule_raw = self._as_list(sch.get("check_schedule", DEFAULT_SCHEDULE))
        if not isinstance(sch.get("check_schedule"), list):
            sch["check_schedule"] = list(self.check_schedule_raw)
        self.min_check_gap = _safe_int(sch.get("min_check_gap", 60), 60, 30, 3600)
        self.source_poll_raw = self._as_list(sch.get("source_poll", DEFAULT_SOURCE_POLL))
        if not isinstance(sch.get("source_poll"), list):
            sch["source_poll"] = list(self.source_poll_raw)
        self.version_page_max_kb = _safe_int(sch.get("version_page_max_kb", 32), 32, 0, 2048)
        self.tool_cache_ttl = _safe_int(sch.get("tool_cache_ttl", 300), 300, 30, 86400)
        self.daily_push = bool(sch.get("daily_push", False))
        self.daily_push_times = self._as_list(sch.get("daily_push_time", ["09:00"])) or ["09:00"]
        if not isinstance(sch.get("daily_push_time"), list):
            sch["daily_push_time"] = list(self.daily_push_times)
        self.daily_push_always = bool(sch.get("daily_push_always", False))
        self.digest_coalesce = _safe_int(sch.get("digest_coalesce_sec", 300), 300, 0, 86400)

        self.source_keys = [k for k in SOURCES if bool(srcs.get(f"src_{k}", True))]
        self.commands = self._as_list(sec.get("commands", ["/kiss"])) or ["/kiss"]

        # 合并转发
        self.forward_enabled = bool(fwd.get("forward_enabled", True))
        self.forward_threshold = _safe_int(fwd.get("forward_threshold", 0), 0, 0, 100000)
        self.forward_node_max_chars = _safe_int(fwd.get("forward_node_max_chars", 800), 800, 200, 3500)
        self.forward_api_timeout = _safe_int(fwd.get("forward_api_timeout", 60), 60, 10, 180)
        self.forward_fallback_plain = bool(fwd.get("forward_fallback_plain", True))
        self.forward_header = bool(fwd.get("forward_header", True))
        self.forward_append_guide = bool(fwd.get("forward_append_guide", True))
        self.forward_guide_text = self._as_list(fwd.get("forward_guide_text", []))
        if not isinstance(fwd.get("forward_guide_text"), list):
            fwd["forward_guide_text"] = list(self.forward_guide_text)

        # 网络
        self.proxy_pref = str(net.get("proxy", "auto") or "auto").strip()
        self.http_connect_timeout = _safe_int(net.get("http_connect_timeout", 10), 10, 3, 60)
        self.http_read_timeout = _safe_int(net.get("http_read_timeout", 30), 30, 5, 120)
        self.http_retries = _safe_int(net.get("http_retries", 2), 2, 1, 3)

        # 调度
        self._schedule, self._schedule_errors = parse_schedule(
            self.check_schedule_raw, minimum=self.min_check_gap)
        if not self._schedule:
            self._schedule = [IntervalLine(max(DEFAULT_INTERVAL, self.min_check_gap), "default")]
        self._min_interval = min(
            [s.seconds for s in self._schedule if isinstance(s, IntervalLine)] or [DEFAULT_INTERVAL]
        )

        # 按源节流
        self._source_gap: Dict[str, int] = {k: 0 for k in SOURCES}
        for line in self.source_poll_raw:
            key, sep, value = line.partition("=")
            key = key.strip()
            if not sep or not key:
                self._schedule_errors.append(f"source_poll 需要 key=间隔：{line!r}")
                continue
            if key not in SOURCES:
                self._schedule_errors.append(f"source_poll 未知源：{key}")
                continue
            raw_value = value.strip().lower()
            if raw_value in ("0", "0s", "0m", "0h", "0d", "0w"):
                self._source_gap[key] = 0
                continue
            try:
                gap = parse_interval(raw_value, minimum=self.min_check_gap)
            except ScheduleError as exc:
                self._schedule_errors.append(f"source_poll {key}: {exc}")
                continue
            self._source_gap[key] = gap

        # 日报时间
        self._digest_specs = []
        self._digest_errors = []
        for line in self.daily_push_times:
            try:
                self._digest_specs.append(CronSpec.parse(line))
            except ScheduleError as exc:
                self._digest_errors.append(f"daily_push_time {line!r}: {exc}")

    def _tz(self):
        try:
            return self.ctx.get_timezone()
        except Exception:
            return None

    def _dt(self, ts: Optional[float] = None) -> datetime:
        tz = self._tz()
        return datetime.fromtimestamp(ts if ts is not None else time.time(), tz) if tz \
            else datetime.fromtimestamp(ts if ts is not None else time.time())

    def _today(self, ts: Optional[float] = None) -> str:
        return self._dt(ts).strftime("%Y-%m-%d")

    def _stamp(self, ts: Optional[float] = None) -> str:
        return self._dt(ts).strftime("%m-%d %H:%M")

    # ---------------- 生命周期 ----------------

    async def initialize(self) -> None:
        base = self.ctx.get_plugin_data_dir()
        if base is None:
            base = get_config_path().parent / "plugin_data" / PLUGIN_ID
        base = Path(base)
        await asyncio.to_thread(base.mkdir, parents=True, exist_ok=True)
        self.cache_path = base / "kiss_info_state.json"
        self.legacy_cache_path = base / "kiss_info_cache.json"
        self._state = await asyncio.to_thread(self._load_state)
        self._sem = asyncio.Semaphore(4)
        proxy_url, proxy_source = await asyncio.to_thread(resolve_proxy, self.proxy_pref)
        self._proxy_url = proxy_url
        self._proxy_source = proxy_source
        prefer_proxy = self.proxy_pref.strip().lower() not in ("", "auto", "direct", "none", "off")
        await self._http.configure(
            proxy_url, proxy_source, prefer_proxy=prefer_proxy,
            connect_timeout=self.http_connect_timeout,
            read_timeout=self.http_read_timeout,
            retries=self.http_retries,
        )
        self._sync_targets()
        self._recompute_timers(initial=True)
        self._refresh_dlc_keys()
        logger.info(
            "[kiss-info] v%s loaded | llm_tool=%s cmd=%s auto=%s schedule=%s "
            "daily=%s@%s(always=%s) push=%s depth=%s sources=%s targets=%s",
            VERSION, self.enable_llm_tool, self.enable_command, self.auto_check,
            self._schedule_preview(), self.daily_push, "/".join(self.daily_push_times),
            self.daily_push_always, self.push_mode, self.content_depth,
            self.source_keys, self.push_targets,
        )
        logger.info("[kiss-info] proxy=%s (%s) prefer=%s forward=%s threshold=%s",
                    proxy_url or "direct", proxy_source,
                    "proxy" if prefer_proxy else "direct",
                    self.forward_enabled, self.forward_threshold)
        if self._schedule_errors or self._digest_errors:
            for err in (self._schedule_errors + self._digest_errors)[:10]:
                logger.warning(f"[kiss-info] 配置问题: {err}")
        self._sync_task()

    async def terminate(self) -> None:
        self._stopped = True
        self._wake.set()
        task, self._task = self._task, None
        if task and not task.done():
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
            except Exception:
                pass
        await self._http.aclose()
        if self._dirty:
            await self._save_state()

    def _schedule_preview(self) -> str:
        parts = []
        for spec in self._schedule:
            if isinstance(spec, IntervalLine):
                parts.append(f"{spec.seconds}s")
            else:
                parts.append(spec.source)
        return " | ".join(parts) or "-"

    # ---------------- 状态持久化 ----------------

    def _load_state(self) -> Dict[str, Any]:
        if self.cache_path and self.cache_path.exists():
            try:
                data = json.loads(self.cache_path.read_text(encoding="utf-8"))
                if isinstance(data, dict) and data.get("v") == STATE_VERSION:
                    return self._normalize_state(data)
            except Exception:
                logger.warning("[kiss-info] 状态文件损坏，尝试旧缓存/重建")
        state = _default_state()
        legacy = self.legacy_cache_path
        if legacy and legacy.exists():
            try:
                old = json.loads(legacy.read_text(encoding="utf-8"))
            except Exception:
                old = {}
            now = int(time.time())
            if isinstance(old, dict):
                for key, entry in old.items():
                    if key.startswith("_") or key not in SOURCES or not isinstance(entry, dict):
                        continue
                    data = entry.get("data")
                    if not isinstance(data, dict):
                        continue
                    src = state["sources"].setdefault(key, {})
                    src["initialized"] = True
                    src["last_ok"] = int(entry.get("at") or now)
                    src["fails"] = 0
                    src["next_due"] = 0
                    src["items"] = []
                    if "items" in data:
                        items = self._normalize_blog_items(data.get("items") or [], key)
                        src["items"] = items[:30]
                        for item in items:
                            state["known"][item["key"]] = now
                    elif "version" in data:
                        versions = [data.get("version")] if data.get("version") else []
                        src["seen_versions"] = versions
                        src["seen_date"] = data.get("date") or ""
                        src["latest_versions"] = list(versions)
                        src["latest_date"] = data.get("date") or ""
                        src["delivered_versions"] = list(versions)
                        src["delivered_date"] = data.get("date") or ""
                state["delivery"]["last_digest_at"] = now
                logger.info("[kiss-info] 已从 v1 缓存迁移为 v3 状态（不重推历史）")
        return state

    @staticmethod
    def _normalize_blog_items(items: Iterable[dict], source: str) -> List[Dict[str, Any]]:
        out = []
        for raw in items or []:
            if not isinstance(raw, dict):
                continue
            title = str(raw.get("title") or "").strip()
            link = _abs_url(str(raw.get("link") or ""), DIARY_URL)
            date = str(raw.get("date") or "").strip()
            if not title:
                continue
            out.append({
                "key": raw.get("key") or _blog_key(link, date, title),
                "date": date,
                "title": title,
                "link": link,
                "teaser": str(raw.get("teaser") or ""),
                "source": source,
            })
        return out

    def _normalize_state(self, data: Dict[str, Any]) -> Dict[str, Any]:
        state = _default_state()
        state.update({k: data.get(k, state[k]) for k in state})
        if not isinstance(state.get("known"), dict):
            state["known"] = {}
        if not isinstance(state.get("recent"), list):
            state["recent"] = []
        if not isinstance(state.get("targets"), dict):
            state["targets"] = {}
        if not isinstance(state.get("sources"), dict):
            state["sources"] = {}
        if not isinstance(state.get("delivery"), dict):
            state["delivery"] = _default_state()["delivery"]
        state.pop("config_v", None)
        delivery = state["delivery"]
        delivery.setdefault("last_digest_slot", 0)
        delivery.pop("last_digest_date", None)
        for target in state["targets"].values():
            if isinstance(target, dict):
                target.setdefault("last_digest_slot", 0)
                target.pop("last_digest_date", None)
        state["seq"] = int(state.get("seq") or 0)
        state["v"] = STATE_VERSION
        return state

    async def _save_state(self) -> None:
        if not self.cache_path:
            return
        if self._save_lock is None:
            self._save_lock = asyncio.Lock()
        async with self._save_lock:
            self._prune_state()
            data = json.dumps(self._state, ensure_ascii=False, indent=2)
            path = self.cache_path

            def write():
                tmp = path.with_name(f"{path.name}.tmp.{os.getpid()}")
                tmp.write_text(data, encoding="utf-8")
                os.replace(tmp, path)

            try:
                await asyncio.to_thread(write)
                self._dirty = False
            except Exception as exc:
                logger.warning(f"[kiss-info] 状态写入失败: {exc}")

    def _prune_state(self) -> None:
        state = self._state
        known = state.get("known") or {}
        if len(known) > KNOWN_MAX:
            keep = sorted(known.items(), key=lambda kv: kv[1], reverse=True)[:KNOWN_MAX]
            state["known"] = dict(keep)
        targets = state.get("targets") or {}
        min_seq = min([int(t.get("last_seq") or 0) for t in targets.values()] or [0])
        now = int(time.time())
        recent = []
        for item in state.get("recent") or []:
            if int(item.get("seq") or 0) > min_seq or int(item.get("first_seen") or 0) > now - 7 * 86400:
                recent.append(item)
        state["recent"] = recent[-RECENT_MAX:]
        for src in state.get("sources", {}).values():
            if isinstance(src, dict):
                src["items"] = (src.get("items") or [])[:30]

    def _sync_targets(self) -> None:
        targets = self._state.setdefault("targets", {})
        for target in self.push_targets:
            if target not in targets:
                targets[target] = {"last_seq": int(self._state.get("seq") or 0),
                                   "last_digest_slot": 0, "last_ok": 0}
        # drop targets no longer configured? keep them harmless; prune only unknown keys
        for target in list(targets):
            if target not in self.push_targets and not targets[target].get("last_seq"):
                targets.pop(target, None)

    # ---------------- 调度器 ----------------

    def _sync_task(self) -> None:
        should_run = bool(self.enabled and self.push_targets and (self.auto_check or self.daily_push))
        running = self._task is not None and not self._task.done()
        if should_run and not running:
            self._stopped = False
            self._task = asyncio.ensure_future(self._scheduler())
        elif not should_run and running:
            self._stopped = True
            self._wake.set()
            self._task.cancel()
            self._task = None

    def _next_global_fire(self, now: float) -> float:
        cron_times = []
        intervals = []
        for spec in self._schedule:
            if isinstance(spec, CronSpec):
                try:
                    cron_times.append(spec.next_after(now, self._tz()))
                except ScheduleError:
                    continue
            else:
                intervals.append(spec.seconds)
        candidates = []
        if cron_times:
            candidates.append(min(cron_times))
        if intervals:
            candidates.append(now + min(intervals))
        return min(candidates) if candidates else now + max(DEFAULT_INTERVAL, self.min_check_gap)

    def _next_digest_fire(self, now: float) -> float:
        if not self.daily_push or not self._digest_specs:
            return float("inf")
        tz = self._tz()
        times = []
        for spec in self._digest_specs:
            try:
                times.append(spec.next_after(now, tz))
            except ScheduleError:
                continue
        return min(times) if times else float("inf")

    def _latest_digest_slot(self, now: float) -> Optional[float]:
        tz = self._tz()
        latest = None
        for spec in self._digest_specs:
            p = prev_fire(spec, now, tz)
            if p is not None and (latest is None or p > latest):
                latest = p
        return latest

    def _init_digest_timer(self, now: float) -> float:
        if not self.daily_push or not self._digest_specs:
            return float("inf")
        latest = self._latest_digest_slot(now)
        if latest is not None and self._today(latest) == self._today(now):
            slot_key = int(latest)
            delivery = self._state["delivery"]
            targets = self._state.get("targets") or {}
            done_global = int(delivery.get("last_digest_slot") or 0) >= slot_key
            done_targets = all(
                int((targets.get(t) or {}).get("last_digest_slot") or 0) >= slot_key
                for t in self.push_targets
            )
            if not done_global or not done_targets:
                return now
        return self._next_digest_fire(now)

    def _recompute_timers(self, initial: bool = False) -> None:
        now = time.time()
        if initial or self._next_round_at <= 0:
            self._next_round_at = 0.0 if self.auto_check else float("inf")
        else:
            self._next_round_at = self._next_global_fire(now) if self.auto_check else float("inf")
        self._next_digest_at = self._init_digest_timer(now) if self.daily_push else float("inf")
        self._sync_targets()

    def _next_wake(self, now: float) -> float:
        candidates = [now + 3600.0]
        if self.auto_check:
            candidates.append(self._next_round_at)
        if self.daily_push:
            candidates.append(self._next_digest_at)
        if self._pending_since and self._has_pending():
            candidates.append(self._pending_since + self.push_debounce)
        if self._retry_at:
            candidates.append(self._retry_at)
        return max(now + 0.05, min(candidates))

    async def _scheduler(self) -> None:
        while not self._stopped:
            now = time.time()
            wake = self._next_wake(now)
            try:
                await asyncio.wait_for(self._wake.wait(), timeout=max(0.05, wake - now))
                self._wake.clear()
            except asyncio.TimeoutError:
                pass
            except asyncio.CancelledError:
                return
            if self._stopped:
                return
            try:
                await self._tick(time.time())
            except asyncio.CancelledError:
                return
            except Exception:
                logger.exception("[kiss-info] scheduler tick failed")
                self._retry_at = time.time() + 30

    async def _tick(self, now: float) -> None:
        if self.auto_check and now >= self._next_round_at:
            await self._run_round(now)
            self._next_round_at = self._next_global_fire(now)
        if self.daily_push and now >= self._next_digest_at:
            done = await self._run_digest(now)
            self._next_digest_at = self._next_digest_fire(now + 1) if done else now + 60
        flushed = False
        if self._pending_since and self._has_pending() and \
                now >= self._pending_since + self.push_debounce:
            await self._flush_pending(now)
            flushed = True
        if self._retry_at and now >= self._retry_at:
            self._retry_at = 0.0
            if not flushed:
                await self._flush_pending(now)
        if self._dirty:
            await self._save_state()

    # ---------------- 抓取 ----------------

    async def _source_snapshot(self, key: str) -> Dict[str, Any]:
        task = self._inflight.get(key)
        if task is not None and not task.done():
            return await asyncio.shield(task)
        task = asyncio.ensure_future(self._fetch_source(key))
        self._inflight[key] = task
        task.add_done_callback(
            lambda t: self._inflight.pop(key, None) if self._inflight.get(key) is t else None
        )
        return await asyncio.shield(task)

    async def _get(self, url: str, *, max_bytes: int = 0) -> Optional[str]:
        if self._sem is None:
            return await self._http.get_text(url, max_bytes=max_bytes)
        async with self._sem:
            return await self._http.get_text(url, max_bytes=max_bytes)

    async def _fetch_dlc_items(self) -> Tuple[Optional[List[Dict[str, Any]]], int, str]:
        """DLC 分类页翻页：正常 1 页；一批全是新帖就继续翻，直到撞上已知条目或 10 页。

        这样同一轮新增 4 / 7 / 10 条 DLC 帖都能全部归类，不会只取第一页 3 条。
        冷启动（known 为空）取 2 页建基线，不刷更多历史。
        """
        items: List[Dict[str, Any]] = []
        seen: Set[str] = set()
        total_bytes = 0
        cold = not self._state.get("known")
        # 冷启动取 2 页（6 条）建基线，覆盖安装瞬间的突发；正常按需翻到已知或 10 页
        for page in range(1, 3 if cold else 11):
            url = DLC_URL if page == 1 else f"{DLC_URL}&page={page}"
            raw = await self._get(url)
            if raw is None:
                err = self._http.last_error(url)
                return (items, total_bytes, err) if items else (None, total_bytes, err)
            total_bytes += len(raw)
            page_items = await asyncio.to_thread(parse_diary_list, raw)
            if not page_items:
                break
            for item in page_items:
                if item["key"] not in seen:
                    seen.add(item["key"])
                    items.append(item)
            if any(item["key"] in self._state["known"] for item in page_items):
                break
        return items, total_bytes, ""

    async def _fetch_source(self, key: str) -> Dict[str, Any]:
        src = SOURCES[key]
        try:
            if src["kind"] == "version":
                max_kb = self.version_page_max_kb
                raw = await self._get(src["url"], max_bytes=max_kb * 1024 if max_kb else 0)
                if raw is None:
                    return {"key": key, "error": f"抓取失败: {self._http.last_error(src['url'])}"}
                parsed = await asyncio.to_thread(parse_version_page, raw)
                if (not parsed.get("versions") or not parsed.get("date")) and max_kb:
                    raw = await self._get(src["url"])
                    if raw is not None:
                        parsed = await asyncio.to_thread(parse_version_page, raw)
                if not parsed.get("versions"):
                    return {"key": key, "error": "页面解析不到版本号"}
                return {"key": key, "kind": "version", "versions": parsed["versions"],
                        "version": parsed["version"], "date": parsed.get("date", ""),
                        "bytes": len(raw or "")}
            if key == "dlc_shop":
                items, nbytes, err = await self._fetch_dlc_items()
                if items is None:
                    return {"key": key, "error": f"抓取失败: {err}"}
                if not items:
                    return {"key": key, "error": "页面解析为空（可能改版）"}
                for item in items:
                    item["source"] = key
                return {"key": key, "kind": "blog", "items": items, "bytes": nbytes}
            raw = await self._get(src["url"])
            if raw is None:
                return {"key": key, "error": f"抓取失败: {self._http.last_error(src['url'])}"}
            if key == "news":
                items = await asyncio.to_thread(parse_kiss_index, raw)
            else:
                items = await asyncio.to_thread(parse_diary_list, raw)
            if not items:
                return {"key": key, "error": "页面解析为空（可能改版）"}
            for item in items:
                item["source"] = key
            return {"key": key, "kind": "blog", "items": items, "bytes": len(raw)}
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            logger.warning(f"[kiss-info] fetch {key} failed: {exc}")
            return {"key": key, "error": str(exc) or type(exc).__name__}

    def _apply_snapshot(self, snap: Dict[str, Any], now: float, *, detect: bool) -> int:
        key = snap["key"]
        src = self._state["sources"].setdefault(key, {})
        src.setdefault("initialized", False)
        src["last_ok"] = int(now)
        src["fails"] = 0
        src.pop("last_error", None)
        new_count = 0
        if snap.get("kind") == "version":
            versions = list(snap.get("versions") or [])
            date = snap.get("date") or ""
            if versions != (src.get("latest_versions") or []) or date != (src.get("latest_date") or ""):
                self._dirty = True
            src["latest_versions"] = versions
            src["latest_date"] = date
            if not src.get("initialized"):
                src["initialized"] = True
                src["seen_versions"] = list(versions)
                src["seen_date"] = date
                src["delivered_versions"] = list(versions)
                src["delivered_date"] = date
                src["items"] = []
                if self.push_on_first_run:
                    self._state["recent"].append({
                        "seq": self._next_seq(), "kind": "version", "source": key,
                        "name": SOURCES[key]["name"], "old": "-", "new": " / ".join(versions),
                        "new_versions": versions, "date": date, "link": SOURCES[key]["url"],
                        "first_seen": int(now),
                    })
                    self._dirty = True
                    return 1
                self._dirty = True
                return 0
            prev_versions = list(src.get("seen_versions") or [])
            prev_date = src.get("seen_date") or ""
            if detect and (versions != prev_versions or date != prev_date):
                src["seen_versions"] = list(versions)
                src["seen_date"] = date
                item = {
                    "seq": self._next_seq(),
                    "kind": "version",
                    "source": key,
                    "name": SOURCES[key]["name"],
                    "old": " / ".join(prev_versions) or "?",
                    "new": " / ".join(versions),
                    "new_versions": versions,
                    "date": date,
                    "link": SOURCES[key]["url"],
                    "first_seen": int(now),
                }
                self._state["recent"].append(item)
                new_count = 1
                self._dirty = True
            return new_count

        items = self._normalize_blog_items(snap.get("items") or [], key)
        src["items"] = items[:30]
        if key == "dlc_shop":
            self._dlc_keys = {item["key"] for item in items if item.get("key")}
        if not src.get("initialized"):
            src["initialized"] = True
            now_i = int(now)
            for item in items:
                self._state["known"].setdefault(item["key"], now_i)
            if self.push_on_first_run:
                for item in items:
                    item = dict(item)
                    item.update({"seq": self._next_seq(), "kind": "blog",
                                 "first_seen": now_i,
                                 "dlc": key == "dlc_shop" or item["key"] in self._dlc_keys})
                    self._state["recent"].append(item)
                self._dirty = True
                return len(items)
            self._dirty = True
            return 0
        if not detect:
            self._dirty = True
            return 0
        dlc_keys = self._dlc_keys if key == "news" else set()
        for item in items:
            if item["key"] in self._state["known"]:
                continue
            self._state["known"][item["key"]] = int(now)
            item = dict(item)
            item.update({
                "seq": self._next_seq(),
                "kind": "blog",
                "first_seen": int(now),
                "dlc": key == "dlc_shop" or item["key"] in dlc_keys,
            })
            self._state["recent"].append(item)
            new_count += 1
        if new_count:
            self._dirty = True
        return new_count

    def _next_seq(self) -> int:
        self._state["seq"] = int(self._state.get("seq") or 0) + 1
        return self._state["seq"]

    async def _run_round(self, now: float) -> None:
        due = []
        for key in self.source_keys:
            src = self._state["sources"].get(key) or {}
            if now >= float(src.get("next_due") or 0):
                due.append(key)
        if not due:
            return
        t0 = time.time()
        snaps = await asyncio.gather(*(self._source_snapshot(k) for k in due))
        snaps = sorted(snaps, key=lambda s: 0 if s.get("key") == "dlc_shop" else 1)
        # DLC 归类：news 出现新条目时，按需刷一次 DLC 分类页（只在有变化时，81KB）
        news_snap = next((s for s in snaps if s.get("key") == "news" and not s.get("error")), None)
        if news_snap and "dlc_shop" in self.source_keys and "dlc_shop" not in due:
            fresh = [i for i in (news_snap.get("items") or [])
                     if i.get("key") and i["key"] not in self._state["known"]]
            if fresh:
                dlc_snap = await self._source_snapshot("dlc_shop")
                if not dlc_snap.get("error"):
                    snaps.append(dlc_snap)
                    snaps.sort(key=lambda s: 0 if s.get("key") == "dlc_shop" else 1)
        new_total = 0
        ok = err = 0
        first_error = ""
        for snap in snaps:
            key = snap["key"]
            src = self._state["sources"].setdefault(key, {})
            if snap.get("error"):
                err += 1
                if not first_error:
                    first_error = f"{key}: {snap['error']}"
                fails = int(src.get("fails") or 0) + 1
                src["fails"] = fails
                gap = self._source_gap.get(key, 0) or self._min_interval
                backoff = min(gap * (2 ** min(fails - 1, 5)), 3600)
                src["next_due"] = int(now + max(gap, backoff))
                src["last_error"] = str(snap["error"])[:200]
                self._dirty = True
                if fails == 1 or fails % 10 == 0:
                    logger.warning(f"[kiss-info] {key} 抓取失败({fails}): {snap['error']}")
                continue
            ok += 1
            new_total += self._apply_snapshot(snap, now, detect=True)
            gap = self._source_gap.get(key, 0)
            src["next_due"] = int(now + gap) if gap else int(now)
        self._refresh_dlc_keys()
        if new_total:
            if not self._pending_since:
                self._pending_since = now
            self._dirty = True
            logger.info(
                "[kiss-info] round ok=%d err=%d new=%d pending=%d dur=%.1fs",
                ok, err, new_total, self._pending_count(), time.time() - t0,
            )
        else:
            logger.debug("[kiss-info] round ok=%d err=%d new=0 dur=%.1fs", ok, err, time.time() - t0)
        if err:
            logger.warning("[kiss-info] round ok=%d err=%d first=%s dur=%.1fs",
                           ok, err, first_error, time.time() - t0)

    def _refresh_dlc_keys(self) -> None:
        if "dlc_shop" not in self.source_keys:
            self._dlc_keys = set()
            return
        src = self._state["sources"].get("dlc_shop") or {}
        self._dlc_keys = {item["key"] for item in (src.get("items") or []) if item.get("key")}

    async def _refresh(self, force: bool) -> None:
        now = time.time()
        keys = []
        for key in self.source_keys:
            src = self._state["sources"].get(key) or {}
            if force or not src.get("initialized") or now - float(src.get("last_ok") or 0) > self.tool_cache_ttl:
                keys.append(key)
        if not keys:
            return
        snaps = await asyncio.gather(*(self._source_snapshot(k) for k in keys))
        snaps = sorted(snaps, key=lambda s: 0 if s.get("key") == "dlc_shop" else 1)
        for snap in snaps:
            if snap.get("error"):
                logger.debug(f"[kiss-info] tool refresh {snap['key']} failed: {snap['error']}")
                continue
            self._apply_snapshot(snap, now, detect=False)
        self._refresh_dlc_keys()
        if self._dirty:
            await self._save_state()

    # ---------------- 合并转发 ----------------

    def _cmd_prefix(self) -> str:
        return self.commands[0] if self.commands else "/kiss"

    def _guide_text(self) -> str:
        if self.forward_guide_text:
            return "\n".join(self.forward_guide_text)
        p = self._cmd_prefix()
        return "\n".join([
            f"【{p} 用法】",
            f"{p} 查 — 版本 + 最近公告",
            f"{p} 详情 — 强制重抓，完整列表",
            f"{p} 看 2775 — 单篇正文",
            f"{p} 历史 202610 — 某月公告",
            f"{p} 状态 — 运行状态 / 下次检查 / 错误",
            f"{p} 测试 — 网络诊断（默认全部源）",
            f"{p} 推送 123456 — 配置推送目标（需 admin）",
            f"{p} 开 / 关 — 开关自动检查（需 admin）",
        ])

    @staticmethod
    def _split_text(text: str, limit: int) -> List[str]:
        if not text:
            return [""]
        if len(text) <= limit:
            return [text]
        chunks: List[str] = []
        buf = ""
        for line in text.split("\n"):
            if len(buf) + len(line) + 1 <= limit:
                buf = f"{buf}\n{line}" if buf else line
                continue
            if buf:
                chunks.append(buf)
            while len(line) > limit:
                chunks.append(line[:limit])
                line = line[limit:]
            buf = line
        if buf:
            chunks.append(buf)
        return chunks or [""]

    def _card_texts(self, msgs: List[str], title: str, append_guide: bool) -> List[str]:
        texts: List[str] = []
        if title:
            texts.append(title)
        for msg in msgs:
            parts = self._split_text(msg, self.forward_node_max_chars)
            n = len(parts)
            for i, part in enumerate(parts, 1):
                texts.append(f"({i}/{n})\n{part}" if n > 1 else part)
        if append_guide:
            guide = self._guide_text()
            if guide:
                parts = self._split_text(guide, self.forward_node_max_chars)
                n = len(parts)
                for i, part in enumerate(parts, 1):
                    texts.append(f"({i}/{n})\n{part}" if n > 1 else part)
        return texts

    @staticmethod
    def _num(value):
        try:
            return int(value)
        except Exception:
            return value

    def _node(self, text: str, name: str, uin: str, fmt: int = 0) -> dict:
        uin_s = str(uin)
        variants = [
            {"type": "node", "data": {"name": name, "uin": uin_s, "content": text}},
            {"type": "node", "data": {"name": name, "uin": uin_s,
                                      "content": [{"type": "text", "data": {"text": text}}]}},
            {"type": "node", "data": {"user_id": self._num(uin_s), "nickname": name,
                                      "content": [{"type": "text", "data": {"text": text}}]}},
        ]
        return variants[fmt % len(variants)]

    def _forward_target_info(self, target: str, self_id: str = ""):
        parts = (target or "").split(":")
        if len(parts) != 3:
            return None
        ada_name, st, tid = parts
        try:
            adapter = self.ctx.adapter_mgr.get_adapter(ada_name)
        except Exception:
            adapter = None
        if adapter is None:
            return None
        get_client = getattr(adapter, "get_client", None)
        if not callable(get_client):
            return None
        try:
            client = get_client()
        except Exception:
            client = None
        if client is None or not hasattr(client, "send_action"):
            return None
        if not self_id:
            cfg = getattr(adapter, "config", {}) or {}
            try:
                self_id = str(cfg.get("self_id", "") or "")
            except Exception:
                self_id = ""
        if not self_id:
            try:
                self_id = str(getattr(getattr(adapter, "bot", None), "self_id", "") or "")
            except Exception:
                self_id = ""
        if not self_id or self_id == "0":
            return None
        nick = ""
        bot = getattr(adapter, "bot", None)
        if bot is not None:
            try:
                nick = str(getattr(bot, "self_nickname", "") or "")
            except Exception:
                nick = ""
        if not nick:
            cfg = getattr(adapter, "config", {}) or {}
            try:
                nick = str(cfg.get("nickname", "") or "")
            except Exception:
                nick = ""
        if not nick:
            nick = "KISS 情报"
        return client, st == "gm", tid, self_id, nick[:32]

    async def _send_forward(self, target: str, texts: List[str], *, self_id: str = "") -> bool:
        if not texts:
            return False
        info = self._forward_target_info(target, self_id)
        if info is None:
            return False
        client, is_group, tid, self_id, nick = info
        if is_group:
            primary = ("send_group_forward_msg", "group_id")
            fallback = ("send_forward_msg", "group_id")
        else:
            primary = ("send_private_forward_msg", "user_id")
            fallback = ("send_forward_msg", "user_id")
        plan = [(0, primary), (1, primary), (2, primary), (0, fallback)]
        try:
            accepts_timeout = "timeout" in inspect.signature(client.send_action).parameters
        except Exception:
            accepts_timeout = False
        for idx, (fmt, (action, id_key)) in enumerate(plan):
            nodes = [self._node(t, nick, self_id, fmt) for t in texts]
            params = {id_key: self._num(tid), "messages": nodes}
            timeout = self.forward_api_timeout if idx == 0 else min(20, self.forward_api_timeout)
            try:
                if accepts_timeout:
                    resp = await client.send_action(action, params, timeout=timeout)
                else:
                    resp = await client.send_action(action, params)
            except Exception as exc:
                logger.warning(f"[kiss-info] 合并转发 {action} 失败: {exc}")
                if isinstance(exc, (asyncio.TimeoutError, TimeoutError)) or "timeout" in str(exc).lower():
                    return False
                continue
            if isinstance(resp, dict) and resp.get("status") == "failed":
                logger.warning(
                    f"[kiss-info] 合并转发 {action} failed: "
                    f"{resp.get('message') or resp.get('wording') or resp.get('retcode')}"
                )
                continue
            logger.info(f"[kiss-info] 合并转发 OK action={action} fmt={fmt} nodes={len(nodes)}")
            return True
        return False

    def _should_forward(self, msgs: List[str]) -> bool:
        if not self.forward_enabled:
            return False
        total = sum(len(m) for m in msgs)
        if self.forward_threshold > 0 and len(msgs) == 1 and total < self.forward_threshold:
            return False
        return True

    async def _send_command_reply(self, event, msgs: List[str], sub: str) -> None:
        msgs = [m for m in msgs if m]
        if not msgs:
            return
        if self._should_forward(msgs):
            title = f"KISS 情报 · {self._cmd_prefix()} {sub} · {self._stamp()}" if self.forward_header else ""
            append_guide = self.forward_append_guide and sub not in ("帮助", "help")
            texts = self._card_texts(msgs, title, append_guide)
            try:
                target = event.session.sid
            except Exception:
                target = ""
            self_id = str(getattr(getattr(event, "message", None), "self_id", "") or "")
            if target and await self._send_forward(target, texts, self_id=self_id):
                return
            if not self.forward_fallback_plain:
                await self._reply(event, "合并转发失败；可关闭 forward_enabled 或调大 forward_api_timeout")
                return
        for m in msgs:
            await self._reply(event, m)

    async def _send_raw(self, target: str, body: str, *, kind: str) -> bool:
        if self.forward_enabled and body:
            texts = self._card_texts([body], "", False)
            if await self._send_forward(target, texts):
                return True
            # 自动推送绝不因为转发失败而丢情报：一律回退普通消息
            logger.warning("[kiss-info] 自动推送合并转发失败，回退普通消息")
        try:
            await self.ctx.send_message_chain(target, MessageChain([Text(body)]))
            return True
        except Exception as exc:
            logger.warning(f"[kiss-info] 普通投递失败 {target}: {exc}")
            return False

    # ---------------- 推送 ----------------

    def _pending_count(self) -> int:
        targets = self._state.get("targets") or {}
        if not targets:
            return 0
        min_seq = min([int(t.get("last_seq") or 0) for t in targets.values()])
        return len([i for i in self._state.get("recent") or [] if int(i.get("seq") or 0) > min_seq])

    def _has_pending(self) -> bool:
        return self._pending_count() > 0

    async def _flush_pending(self, now: float) -> None:
        targets = [t for t in self.push_targets if t]
        if not targets:
            self._pending_since = 0.0
            return
        self._sync_targets()
        sent_any = False
        sent_max = 0
        failed = False
        for target in targets:
            meta = self._state["targets"].setdefault(
                target, {"last_seq": int(self._state.get("seq") or 0), "last_digest_slot": 0})
            last_seq = int(meta.get("last_seq") or 0)
            items = [i for i in self._state.get("recent") or [] if int(i.get("seq") or 0) > last_seq]
            if not items:
                continue
            items.sort(key=lambda i: int(i.get("seq") or 0))
            dropped = 0
            if len(items) > self.max_items_per_push:
                dropped = len(items) - self.max_items_per_push
                items = items[-self.max_items_per_push:]
            text = self._format_change_text(items, dropped)
            ok = await self._deliver(target, text, kind="change")
            if ok:
                sent_any = True
                max_seq = int(items[-1].get("seq") or 0)
                meta["last_seq"] = max_seq
                meta["last_ok"] = int(now)
                sent_max = max(sent_max, max_seq)
            else:
                failed = True
        if sent_any:
            self._state["delivery"]["last_push_at"] = int(now)
            self._state["delivery"]["last_push_seq"] = sent_max
            self._dirty = True
        if self._has_pending():
            self._pending_since = self._pending_since or now
            self._retry_at = now + (60 if failed else 15)
        else:
            self._pending_since = 0.0
            self._retry_at = 0.0
        if self._dirty:
            await self._save_state()

    def _format_change_text(self, items: List[Dict[str, Any]], dropped: int = 0) -> str:
        lines = [f"【KISS 情报·新增 {self._dt().strftime('%m-%d')}】"]
        for item in items:
            if item.get("kind") == "version":
                lines.append(f"· [版本] {item.get('name')} {item.get('old')} → {item.get('new')}"
                             f"（{item.get('date') or '日期未知'}）")
            else:
                tag = "[DLC]" if item.get("dlc") else "[公告]"
                line = f"· {tag} {item.get('date') or ''} {item.get('title') or ''}".rstrip()
                if item.get("link"):
                    line += f"\n  {item['link']}"
                if self.content_depth == "full" and item.get("teaser"):
                    line += f"\n  {item['teaser']}"
                lines.append(line)
        if dropped:
            lines.append(f"…另有 {dropped} 条较早的更新，用 /kiss 查 看全部")
        return "\n".join(lines)

    async def _deliver(self, target: str, body: str, *, kind: str,
                       prompt: Optional[str] = None) -> bool:
        raw_sent = False
        try:
            if self.push_mode == "raw" or self.push_also_raw:
                raw_sent = await self._send_raw(target, body, kind=kind)
            if self.push_mode == "bot":
                if prompt is None:
                    prompt = PUSH_PROMPT_CHANGE + body if kind == "change" else body
                ok = await self._push_as_event(target, prompt)
                if not ok and not raw_sent:
                    await self._send_raw(target, body, kind=kind)
                    return True
                return bool(ok or raw_sent)
            return raw_sent
        except Exception as exc:
            logger.warning(f"[kiss-info] push {target} failed: {exc}")
            return False

    async def _push_as_event(self, target: str, content: str) -> bool:
        parts = (target or "").split(":")
        if len(parts) != 3:
            logger.warning(f"[kiss-info] 目标格式应为 adapter:gm|dm:id：{target}")
            return False
        ada_name, st, sid = parts
        try:
            ada = self.ctx.adapter_mgr.get_adapter(ada_name)
        except Exception:
            ada = None
        if ada is None:
            return False
        chain = MessageChain([Text(content)])
        now = int(time.time())
        self_id = None
        try:
            cfg = getattr(ada, "config", None)
            self_id = cfg.get("self_id") if hasattr(cfg, "get") else None
        except Exception:
            self_id = None
        msg = KiraIMMessage(
            timestamp=now,
            sender=User(user_id=sid if st == "dm" else "unknown", nickname="system"),
            group=Group(group_id=sid) if st == "gm" else None,
            message_id=f"kiss_push_{int(time.time() * 1000)}",
            self_id=self_id or "",
            is_notice=True,
            is_mentioned=True,
            chain=chain,
        )
        msg.message_str = content
        msg.message_repr = " ".join(str(getattr(e, "repr", "")) for e in chain)
        event = await self._make_event(ada, msg, now)
        event.trigger(force=True)
        await self.ctx.event_bus.publish(event)
        return True

    async def _adapter_elements(self, adapter) -> list:
        try:
            from core.adapter import IMCapability
        except ImportError:
            IMCapability = None
        try:
            get_cap = getattr(adapter, "get_capability", None)
            if IMCapability is not None and get_cap is not None:
                im = get_cap(IMCapability)
                if im is not None:
                    meta = im.get_message_metadata()
                    meta = await meta if inspect.isawaitable(meta) else meta
                    elems = getattr(meta, "supported_elements", None)
                    if elems is not None:
                        return list(elems)
        except Exception:
            pass
        return list(getattr(adapter, "message_types", []) or [])

    async def _make_event(self, adapter, msg, ts) -> KiraMessageEvent:
        elements = await self._adapter_elements(adapter)
        try:
            params = set(inspect.signature(KiraMessageEvent.__init__).parameters)
        except Exception:
            params = {"message_types"}
        kw = ({"supported_elements": elements} if "supported_elements" in params
              else {"message_types": elements})
        return KiraMessageEvent(adapter=adapter.info, message=msg, timestamp=ts, **kw)

    # ---------------- 日报 ----------------

    async def _run_digest(self, now: float) -> bool:
        delivery = self._state["delivery"]
        targets = [t for t in self.push_targets if t]
        slot = self._latest_digest_slot(now)
        if slot is None or self._today(slot) != self._today(now):
            return True
        slot_key = int(slot)
        if not targets:
            delivery["last_digest_slot"] = slot_key
            delivery["last_digest_at"] = int(now)
            self._dirty = True
            return True
        if int(delivery.get("last_digest_slot") or 0) >= slot_key and \
                all(int((self._state["targets"].get(t) or {}).get("last_digest_slot") or 0) >= slot_key
                    for t in targets):
            return True
        self._sync_targets()
        if self.auto_check and not self.daily_push_always:
            pass
        else:
            # forced refresh (always=true) or no background polling at all
            keys = []
            for key in self.source_keys:
                src = self._state["sources"].get(key) or {}
                fails = int(src.get("fails") or 0)
                if fails >= 5 and now < float(src.get("next_due") or 0):
                    continue
                keys.append(key)
            if keys:
                snaps = await asyncio.gather(*(self._source_snapshot(k) for k in keys))
                snaps = sorted(snaps, key=lambda s: 0 if s.get("key") == "dlc_shop" else 1)
                detect = not self.auto_check
                for snap in snaps:
                    if snap.get("error"):
                        logger.warning(f"[kiss-info] digest refresh {snap['key']}: {snap['error']}")
                        continue
                    self._apply_snapshot(snap, now, detect=detect)
                self._refresh_dlc_keys()

        since = int(delivery.get("last_digest_at") or 0)
        recent = [i for i in self._state.get("recent") or [] if int(i.get("first_seen") or 0) >= since]
        if not self.daily_push_always and self.digest_coalesce and delivery.get("last_push_at"):
            if now - int(delivery["last_push_at"]) < self.digest_coalesce:
                last_push_seq = int(delivery.get("last_push_seq") or 0)
                recent = [i for i in recent if int(i.get("seq") or 0) > last_push_seq]
        recent.sort(key=lambda i: int(i.get("first_seen") or 0))
        new_keys = {i["key"] for i in recent if i.get("key")}
        new_version_sources = {i.get("source") for i in recent if i.get("kind") == "version"}
        count = len(recent)
        if self.daily_push_always:
            text = self._format_snapshot(slot, new_keys, new_version_sources)
            prompt = (PUSH_PROMPT_SNAPSHOT_NEW if count else PUSH_PROMPT_SNAPSHOT_SAME).format(count=count) + text
            body = text
            kind = "digest"
        else:
            if not recent:
                delivery["last_digest_slot"] = slot_key
                delivery["last_digest_at"] = int(now)
                for target in targets:
                    meta = self._state["targets"].setdefault(
                        target, {"last_seq": int(self._state.get("seq") or 0), "last_digest_slot": 0})
                    meta["last_digest_slot"] = slot_key
                self._dirty = True
                logger.info("[kiss-info] digest slot %s: no new items, skipped",
                            self._dt(slot).strftime("%m-%d %H:%M"))
                return True
            count = len(recent)
            text = self._format_digest_items(recent, slot)
            prompt = PUSH_PROMPT_DIGEST.format(clock=self._dt(slot).strftime("%H:%M"), count=count) + text
            body = text
            kind = "digest"

        sent_any = False
        failed = False
        for target in targets:
            meta = self._state["targets"].setdefault(
                target, {"last_seq": 0, "last_digest_slot": 0})
            if int(meta.get("last_digest_slot") or 0) >= slot_key:
                continue
            ok = await self._deliver(target, body, kind=kind, prompt=prompt)
            if ok:
                meta["last_digest_slot"] = slot_key
                meta["last_ok"] = int(now)
                # 日报也是投递通道：推进水位，避免之后又当“新增”推一遍
                meta["last_seq"] = max(int(meta.get("last_seq") or 0),
                                       int(self._state.get("seq") or 0))
                sent_any = True
            else:
                failed = True
        if sent_any:
            self._state["delivery"]["last_push_at"] = int(now)
            self._dirty = True
        complete = all(
            int((self._state["targets"].get(t) or {}).get("last_digest_slot") or 0) >= slot_key
            for t in targets
        )
        if complete:
            delivery["last_digest_slot"] = slot_key
            delivery["last_digest_at"] = int(now)
            self._dirty = True
        elif failed:
            logger.warning("[kiss-info] digest partially failed, will retry")
        if self._dirty:
            await self._save_state()
        return complete

    def _format_digest_items(self, items: List[Dict[str, Any]], slot: Optional[float] = None) -> str:
        when = self._dt(slot) if slot else self._dt()
        lines = [f"【KISS 日报 {when.strftime('%m-%d %H:%M')}】自上次日报以来新增 {len(items)} 条："]
        for item in items[:self.max_items_per_push]:
            if item.get("kind") == "version":
                lines.append(f"· [版本] {item.get('name')} {item.get('old')} → {item.get('new')}"
                             f"（{item.get('date') or '日期未知'}）")
            else:
                tag = "[DLC]" if item.get("dlc") else "[公告]"
                line = f"· {tag} {item.get('date') or ''} {item.get('title') or ''}".rstrip()
                if item.get("link"):
                    line += f"\n  {item['link']}"
                lines.append(line)
        if len(items) > self.max_items_per_push:
            lines.append(f"…另有 {len(items) - self.max_items_per_push} 条")
        return "\n".join(lines)

    def _format_snapshot(self, slot: float, new_keys: Set[str],
                         new_version_sources: Optional[Set[str]] = None) -> str:
        new_version_sources = new_version_sources or set()
        lines = [f"【KISS 日报·当前最新 {self._dt(slot).strftime('%m-%d %H:%M')}】"]
        for key in self.source_keys:
            if SOURCES[key]["kind"] != "version":
                continue
            src = self._state["sources"].get(key) or {}
            versions = src.get("latest_versions") or []
            if not versions:
                continue
            mark = " [new]" if key in new_version_sources else ""
            lines.append(f"· {SOURCES[key]['name']} {' / '.join(versions)}"
                         f"（{src.get('latest_date') or '日期未知'}）{mark}")
        blog_items: List[Dict[str, Any]] = []
        for key in ("news", "dlc_shop"):
            if key not in self.source_keys:
                continue
            src = self._state["sources"].get(key) or {}
            blog_items.extend((src.get("items") or [])[:MAX_ITEMS_BRIEF])
        seen, uniq = set(), []
        for item in blog_items:
            if item["key"] in seen:
                continue
            seen.add(item["key"])
            uniq.append(item)
        uniq.sort(key=lambda i: i.get("date") or "", reverse=True)
        if uniq:
            lines.append("最近公告：")
            for item in uniq[:MAX_ITEMS_BRIEF]:
                mark = " [new]" if item["key"] in new_keys else ""
                lines.append(f"· {item.get('date') or ''} {item.get('title') or ''}{mark}")
        return "\n".join(lines)

    # ---------------- 工具 ----------------

    @register.tool(
        name="kiss_info_query",
        description=(
            "查询 KISS 官方情报：COM3D2/CM3D2/CRC3D/CR EditSystem 的最新版本号、更新日期、"
            "官方公告、活动、DLC。默认 brief=版本号 + 最近 5 条公告（每条带日期、标题、原文链接）；"
            "depth=full 给 12 条 + 摘要 + 链接；detail=2775 或文章 URL 抓这一篇正文（最多 1200 字）；"
            "month=YYYYMM 查该月归档；source=数据源（cm3d2/com3d2/crc3d/cres/news/dlc_shop 或中文名）只看一个源；"
            "keyword=标题关键词过滤；force=true 跳过缓存重抓。返回结构化文本，日文标题由你翻译成中文。"
        ),
        params={
            "type": "object",
            "properties": {
                "force": {"type": "boolean", "description": "跳过缓存重新抓取", "default": False},
                "depth": {"type": "string", "enum": ["brief", "full"],
                          "description": "brief=版本/标题；full=更多条目 + 摘要 + 链接"},
                "month": {"type": "string", "description": "查历史归档，格式 YYYYMM，如 202608"},
                "source": {"type": "string", "description": "只看某个源，如 com3d2 / news / dlc_shop，也认中文名"},
                "keyword": {"type": "string", "description": "按标题关键词过滤（日文原文匹配）"},
                "detail": {"type": "string",
                           "description": "帖子编号（2775 / no:2775）或文章 URL；给了它就抓这一篇正文"},
            },
        },
    )
    async def tool_query(self, event: KiraMessageBatchEvent, force: bool = False, depth: str = "",
                         month: str = "", source: str = "", keyword: str = "", detail: str = "") -> str:
        if not self.enabled:
            return "KISS 官方情报插件未启用"
        if not self.enable_llm_tool:
            return "KISS 官方情报的 LLM 工具已关闭（可在插件配置中开启）"
        eff_depth = depth if depth in ("brief", "full") else self.content_depth
        kw = (keyword or "").strip().lower()
        try:
            if (detail or "").strip():
                return await self._tool_detail(detail.strip())
            if (month or "").strip():
                return await self._tool_month(month.strip(), kw, eff_depth)
            await self._refresh(force)
            data = self._current_data()
            if (source or "").strip():
                want = source.strip().lower()
                picked = [d for d in data
                          if want == d["key"].lower() or want == SOURCES[d["key"]]["name"].lower()
                          or want in SOURCES[d["key"]]["name"].lower()]
                if not picked:
                    names = "、".join(f"{k}（{SOURCES[k]['name']}）" for k in self.source_keys)
                    return f"没有叫「{source}」的数据源，可选：{names}"
                data = picked
            if kw:
                filtered = []
                for d in data:
                    if d["kind"] != "blog":
                        continue
                    hit = [i for i in (d.get("items") or []) if kw in (i.get("title") or "").lower()]
                    if hit:
                        filtered.append({**d, "items": hit})
                if not filtered:
                    return f"没有标题包含「{keyword}」的条目（可换关键词，或去掉 keyword 看全部）"
                data = filtered
            if not data:
                return "KISS 各源暂无数据"
            return "\n".join(self._format_source(d, eff_depth) for d in data)
        except Exception as exc:
            logger.exception("[kiss-info] tool failed")
            return f"KISS 官方情报查询失败：{exc}"

    def _current_data(self) -> List[Dict[str, Any]]:
        out = []
        for key in self.source_keys:
            src = self._state["sources"].get(key) or {}
            if SOURCES[key]["kind"] == "version":
                versions = src.get("latest_versions") or []
                if not versions:
                    continue
                out.append({"key": key, "kind": "version", "versions": versions,
                            "version": " / ".join(versions), "date": src.get("latest_date") or ""})
            else:
                items = src.get("items") or []
                if not items:
                    continue
                out.append({"key": key, "kind": "blog", "items": items})
        return out

    def _format_source(self, data: Dict[str, Any], depth: str) -> str:
        key = data["key"]
        name = SOURCES[key]["name"]
        if data["kind"] == "version":
            line = f"[{name}] 最新版本 {data.get('version') or '未知'}"
            if data.get("date"):
                line += f"（{data['date']}更新）"
            line += f"\n  更新页：{SOURCES[key]['url']}"
            return line
        items = data.get("items") or []
        limit = MAX_ITEMS_FULL if depth == "full" else MAX_ITEMS_BRIEF
        lines = [f"[{name}] 最新动态（{len(items)} 条）："]
        for item in items[:limit]:
            line = f"- {item.get('date') or ''} {item.get('title') or ''}".rstrip()
            if item.get("link"):
                line += f" → {item['link']}"
            if depth == "full" and item.get("teaser"):
                line += f"\n  {item['teaser']}"
            lines.append(line)
        if len(items) > limit:
            lines.append(f"…还有 {len(items) - limit} 条，想看更多可以传 month 或 force")
        return "\n".join(lines)

    async def _tool_detail(self, raw: str) -> str:
        m = re.search(r"[?&]no=(\d+)", raw)
        no = m.group(1) if m else raw.strip()
        no = re.sub(r"^no:", "", no)
        if not re.fullmatch(r"\d{1,8}", no):
            return "detail 要帖子编号（如 2775）、no:2775 或文章 URL"
        now = time.time()
        cached = self._detail_cache.get(no)
        if cached and now - cached[0] < 600:
            return cached[1]
        url = f"{DIARY_URL}?no={no}"
        raw_html = await self._get(url)
        if raw_html is None:
            return f"抓取 {url} 失败（网络或页面不可达）"
        parsed = await asyncio.to_thread(parse_article, raw_html, self.detail_max_chars)
        if not parsed.get("body"):
            return f"抓到了 {url}，但解析不到正文（可能页面改版）"
        title = parsed.get("title") or f"帖子 {no}"
        date = parsed.get("date") or ""
        header = f"[KISS公告 {no}] {title}"
        if date:
            header += f"\n{date}"
        header += f"\n{url}"
        body = f"\n正文摘要（{len(parsed['body'])} 字）：\n{parsed['body']}"
        text = header + body
        self._detail_cache[no] = (now, text)
        if len(self._detail_cache) > 50:
            self._detail_cache = dict(sorted(self._detail_cache.items(), key=lambda kv: kv[1][0])[-30:])
        return text

    async def _tool_month(self, month: str, kw: str, depth: str) -> str:
        if not re.fullmatch(r"\d{6}", month):
            return "month 格式要 YYYYMM，例如 202608"
        now = time.time()
        cached = self._month_cache.get(month)
        immutable = month < self._dt().strftime("%Y%m")
        if cached and (immutable or now - cached[0] < 300):
            items = cached[1]
        else:
            url = f"{DIARY_URL}?date={month}"
            raw = await self._get(url)
            if raw is None:
                return f"{month} 抓取失败（网络或页面不可达）"
            items = await asyncio.to_thread(parse_diary_list, raw)
            self._month_cache[month] = (now, items)
        if kw:
            items = [i for i in items if kw in (i.get("title") or "").lower()]
        if not items:
            return f"{month} 没抓到公告（可能月份太早、页面结构变了，或该关键词无匹配）"
        if depth == "full":
            items = [dict(i) for i in items]
            await self._attach_bodies(items)
        lines = [f"[KISS公告 {month}] {len(items)} 条："]
        for item in items[:MAX_ITEMS_FULL if depth == "full" else MAX_ITEMS_BRIEF]:
            line = f"- {item.get('date') or ''} {item.get('title') or ''}".rstrip()
            if item.get("link"):
                line += f" → {item['link']}"
            if depth == "full" and item.get("excerpt"):
                line += f"\n  {item['excerpt']}"
            lines.append(line)
        return "\n".join(lines)

    async def _attach_bodies(self, items: List[Dict[str, Any]]) -> None:
        targets = [i for i in items if i.get("link") and not i.get("excerpt")][:BODY_ITEMS_FULL]
        if not targets:
            return
        sem = asyncio.Semaphore(2)

        async def one(item):
            async with sem:
                try:
                    return await asyncio.wait_for(self._fetch_article_body(item["link"]), 8)
                except Exception:
                    return ""

        texts = await asyncio.gather(*(one(i) for i in targets))
        for item, text in zip(targets, texts):
            if text:
                item["excerpt"] = text

    async def _fetch_article_body(self, link: str) -> str:
        raw = await self._get(link)
        if not raw:
            return ""
        parsed = await asyncio.to_thread(parse_article, raw, BODY_EXCERPT_CHARS)
        return parsed.get("body") or ""

    # ---------------- 命令 ----------------

    @on.im_message(priority=Priority.HIGH)
    async def on_cmd(self, event: KiraMessageEvent, *_):
        if not self.enabled or not self.enable_command:
            return
        try:
            text = "".join(m.text for m in event.message.chain if isinstance(m, Text)).strip()
        except Exception:
            return
        cmd = self._match_command(text)
        if cmd is None:
            return
        sender = self._sender_id(event)
        if not self._command_ok(sender):
            event.discard()
            return
        arg = text[len(cmd):].strip()
        try:
            await self._handle_cmd(event, arg)
        except Exception:
            logger.exception("[kiss-info] command failed")
        event.discard()

    def _match_command(self, text: str) -> Optional[str]:
        if not text:
            return None
        hit = None
        for c in self.commands:
            if text == c or re.match(rf"^{re.escape(c)}(?:\s|$)", text):
                if hit is None or len(c) > len(hit):
                    hit = c
        return hit

    @staticmethod
    def _sender_id(event: KiraMessageEvent) -> str:
        try:
            sender = getattr(getattr(event, "message", None), "sender", None)
            return str(getattr(sender, "user_id", "") or "")
        except Exception:
            return ""

    async def _reply(self, event: KiraMessageEvent, text: str) -> None:
        try:
            await self.ctx.send_message_chain(event.session.sid, MessageChain([Text(text)]))
        except Exception as exc:
            logger.warning(f"[kiss-info] reply failed: {exc}")

    def _command_ok(self, uid: str) -> bool:
        # 指令白名单：为空 = 不限制（所有人可用）；非空 = 只认列表里的 ID
        return not self.owner_ids or str(uid) in self.owner_ids

    def _admin_ok(self, uid: str) -> bool:
        # 控制命令白名单：为空 = 没人可用（只能面板改）；非空 = 只认列表里的 ID
        return bool(self.admin_ids) and str(uid) in self.admin_ids

    async def _handle_cmd(self, event: KiraMessageEvent, arg: str) -> None:
        sender = self._sender_id(event)
        parts = arg.split()
        sub = parts[0] if parts else "查"
        if sub == "查":
            await self._refresh(False)
            data = self._current_data()
            msgs = [self._format_source(d, self.content_depth) for d in data] or ["KISS 各源暂无数据"]
        elif sub == "详情":
            await self._refresh(True)
            data = self._current_data()
            msgs = [self._format_source(d, "full") for d in data] or ["暂无数据"]
        elif sub == "看":
            if len(parts) < 2:
                msgs = ["用法：/kiss 看 2775"]
            else:
                msgs = [await self._tool_detail(parts[1])]
        elif sub == "历史":
            if len(parts) < 2:
                msgs = ["用法：/kiss 历史 YYYYMM（如 202608）"]
            else:
                msgs = [await self._tool_month(parts[1], "", self.content_depth)]
        elif sub == "推送":
            if not self._admin_ok(sender):
                return  # 控制命令白名单：空 = 没人可用；静默忽略
            if len(parts) < 2:
                msgs = ["用法：/kiss 推送 群号 或 QQ号（可多个，空格分隔）"]
            else:
                adapter = getattr(getattr(event, "session", None), "adapter_name", "") or "qq"
                targets = [self._normalize_target(t, adapter) for t in parts[1:]]
                targets = [t for t in targets if t]
                if not targets:
                    msgs = ["没有识别到有效目标"]
                else:
                    await self._update_config({"push_targets": targets, "auto_check": True})
                    msgs = [f"已配置推送目标：{targets}，检测到新增时会推送"]
        elif sub == "开":
            if not self._admin_ok(sender):
                return
            await self._update_config({"auto_check": True})
            msgs = ["已开启自动检查" + ("" if self.push_targets else "（但还没配置推送目标）")]
        elif sub == "关":
            if not self._admin_ok(sender):
                return
            await self._update_config({"auto_check": False})
            msgs = ["已关闭自动检查"]
        elif sub in ("测试", "test"):
            msgs = [await self._network_test(parts[1] if len(parts) > 1 else "")]
        elif sub == "状态":
            msgs = [self._status_text()]
        else:
            sub = "帮助"
            msgs = ["用法：/kiss 查 | 详情 | 看 <编号> | 历史 YYYYMM | 测试 [源] | 推送 <目标> | 开 | 关 | 状态"]
        await self._send_command_reply(event, msgs, sub)

    async def _network_test(self, arg: str) -> str:
        arg = (arg or "").strip()
        if arg and arg.lower() not in ("all", "全部"):
            want = arg.lower()
            keys = [k for k in self.source_keys
                    if want == k.lower()
                    or want == SOURCES[k]["name"].lower()
                    or want in SOURCES[k]["name"].lower()]
            if not keys:
                names = "、".join(f"{k}（{SOURCES[k]['name']}）" for k in self.source_keys)
                return f"没有叫「{arg}」的数据源；可选：{names}"
        else:
            keys = list(self.source_keys)
        probes = [("直连", "direct")]
        proxy_url, proxy_source = self._http.proxy_info()
        if proxy_url:
            probes.append(("代理", "proxy"))
        probe_results = await asyncio.gather(
            *(self._http.probe_route(route, BLOG_URL) for _, route in probes)
        )
        lines = ["网络测试"]
        for (label, _), (ok, detail) in zip(probes, probe_results):
            extra = f"（{proxy_source}）" if label == "代理" else ""
            lines.append(f"{label}探测：{'OK' if ok else '失败'} / {detail}{extra}")
        t0 = time.time()
        results = await asyncio.gather(*(self._probe_source(k) for k in keys))
        for key, (ok, detail) in zip(keys, results):
            lines.append(f"- {SOURCES[key]['name']}：{detail}")
        lines.append(f"线路：{self._http.proxy_state()}（proxy={self.proxy_pref} -> {proxy_url or '无'}）")
        ok_n = sum(1 for ok, _ in results if ok)
        lines.append(f"合计：{ok_n}/{len(keys)} 成功 / {time.time() - t0:.1f}s")
        return "\n".join(lines)

    async def _probe_source(self, key: str):
        t0 = time.time()
        snap = await self._source_snapshot(key)
        dt = time.time() - t0
        if snap.get("error"):
            return False, f"失败 / {dt:.1f}s / {snap['error'][:160]}"
        if snap.get("kind") == "version":
            return True, f"OK / {dt:.1f}s / {snap.get('version')}（{snap.get('date') or '日期未知'}）"
        return True, f"OK / {dt:.1f}s / {len(snap.get('items') or [])} 条 / {snap.get('bytes', 0)}B"

    @staticmethod
    def _normalize_target(raw: str, adapter: str) -> str:
        t = str(raw or "").strip()
        if not t:
            return ""
        if t.isdigit():
            return f"{adapter}:gm:{t}"
        if t.count(":") == 1:
            return f"{adapter}:{t}"
        if t.count(":") == 2:
            return t
        return ""

    def _status_text(self) -> str:
        lines = [f"KISS 情报 v{VERSION}"]
        lines.append(f"启用：{'是' if self.enabled else '否'}｜自动检查：{'是' if self.auto_check else '否'}"
                     f"｜日报：{'每天 ' + ' / '.join(self.daily_push_times) if self.daily_push else '关'}"
                     f"{'（always）' if self.daily_push and self.daily_push_always else ''}")
        purl, psrc = self._http.proxy_info()
        lines.append(f"线路：{self._http.proxy_state()}（proxy={self.proxy_pref} -> {purl or '无'}，来源={psrc}）")
        lines.append(
            f"权限：owner_ids={len(self.owner_ids) if self.owner_ids else '空（所有人）'}"
            f"｜admin_ids={len(self.admin_ids) if self.admin_ids else '空（控制命令关闭）'}"
        )
        lines.append(
            f"转发：{'开' if self.forward_enabled else '关'}"
            f"（threshold={self.forward_threshold}，节点≤{self.forward_node_max_chars}字）"
        )
        now = time.time()
        if self.auto_check and self._task:
            nxt = self._next_round_at if self._next_round_at > now else now
            lines.append(f"下次检查：{self._stamp(nxt)}")
        if self.daily_push and self._digest_specs:
            nxt = self._next_digest_at if self._next_digest_at > now else now
            lines.append(f"下次日报：{self._stamp(nxt)}")
        for key in self.source_keys:
            src = self._state["sources"].get(key) or {}
            name = SOURCES[key]["name"]
            if not src:
                lines.append(f"- {name}：未抓取")
                continue
            ok_at = self._stamp(float(src.get("last_ok") or 0)) if src.get("last_ok") else "-"
            fails = int(src.get("fails") or 0)
            extra = ""
            if SOURCES[key]["kind"] == "version":
                extra = " / ".join(src.get("latest_versions") or []) or "-"
            else:
                extra = f"{len(src.get('items') or [])} 条"
            line = f"- {name}：{ok_at}（{extra}）" + (f" 失败{fails}次" if fails else "")
            if fails and src.get("last_error"):
                line += f"｜最后错误：{str(src['last_error'])[:80]}"
            lines.append(line)
        lines.append(f"待推送：{self._pending_count()}｜目标：{len(self.push_targets)}")
        if self.push_targets:
            for t in self.push_targets:
                meta = self._state["targets"].get(t) or {}
                slot = int(meta.get("last_digest_slot") or 0)
                lines.append(f"- {t}：已送到 seq={meta.get('last_seq', 0)}"
                             f"｜日报 {self._stamp(float(slot)) if slot else '-'}")
        if self._schedule_errors or self._digest_errors:
            lines.append("配置问题：" + "；".join((self._schedule_errors + self._digest_errors)[:5]))
        return "\n".join(lines)

    async def _update_config(self, updates: Dict[str, Any]) -> bool:
        try:
            was_auto = self.auto_check
            main_sec = self.plugin_cfg.setdefault("section_main", {})
            sch_sec = self.plugin_cfg.setdefault("section_schedule", {})
            for key, value in updates.items():
                if key in ("auto_check", "check_schedule", "daily_push"):
                    sch_sec[key] = value
                else:
                    main_sec[key] = value
            path = get_config_path() / "plugins" / f"{PLUGIN_ID}.json"
            await asyncio.to_thread(path.parent.mkdir, parents=True, exist_ok=True)
            data = json.dumps(self.plugin_cfg, ensure_ascii=False, indent=4)

            def write():
                tmp = path.with_suffix(".tmp")
                tmp.write_text(data, encoding="utf-8")
                os.replace(tmp, path)

            await asyncio.to_thread(write)
            try:
                mgr = getattr(self.ctx, "plugin_mgr", None)
                if mgr is not None and isinstance(getattr(mgr, "plugin_configs", None), dict):
                    mgr.plugin_configs[PLUGIN_ID] = self.plugin_cfg
            except Exception:
                pass
            self._parse_config()
            self._sync_targets()
            self._recompute_timers(initial=False)
            if self.auto_check and not was_auto:
                self._next_round_at = 0.0
            self._sync_task()
            self._wake.set()
            return True
        except Exception as exc:
            logger.error(f"[kiss-info] config write failed: {exc}")
            return False
