"""RSS 2.0 / Atom / RDF 解析器与 SSRF 安全抓取模块（零额外 XML 第三方依赖）。"""

from __future__ import annotations

import asyncio
import hashlib
import html
import ipaddress
import re
import socket
import urllib.parse
import xml.etree.ElementTree as ET
from typing import Any

import aiohttp

MAX_FEED_BYTES = 2 * 1024 * 1024
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"\s+")

# 内置精选 RSS 源模板
PRESET_FEEDS: dict[str, dict[str, str]] = {
    "36kr": {
        "name": "36氪快讯",
        "url": "https://36kr.com/feed",
        "desc": "国内科技创投与互联网动态",
    },
    "sspai": {
        "name": "少数派",
        "url": "https://sspai.com/feed",
        "desc": "数字生活、效率工具与精选评测",
    },
    "ruanyifeng": {
        "name": "阮一峰周刊",
        "url": "https://www.ruanyifeng.com/blog/atom.xml",
        "desc": "科技爱好者周刊与前端工程文章",
    },
    "v2ex": {
        "name": "V2EX 热帖",
        "url": "https://www.v2ex.com/index.xml",
        "desc": "创意工作者与开发者社区热门主题",
    },
    "hn": {
        "name": "Hacker News",
        "url": "https://hnrss.org/frontpage",
        "desc": "全球极客与 AI 前沿头条",
    },
    "github_blog": {
        "name": "GitHub Blog",
        "url": "https://github.blog/feed/",
        "desc": "GitHub 官方工程与产品发布",
    },
    "python_insider": {
        "name": "Python Insider",
        "url": "https://blog.python.org/feeds/posts/default",
        "desc": "Python 官方版本发布公告",
    },
}


class UnsafeURLError(ValueError):
    """目标 URL 违反 SSRF 防护策略时抛出。"""


def _is_forbidden_ip(ip_str: str) -> bool:
    try:
        ip = ipaddress.ip_address(ip_str)
    except ValueError:
        return True
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return bool(
        not ip.is_global
        or ip.is_private
        or ip.is_loopback
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
    )


def validate_safe_url(url: str, *, resolve_dns: bool = True) -> str:
    """校验订阅源 URL：仅允许公网 http/https，拒绝内网、回环、元数据地址及内嵌凭据。"""
    u = (url or "").strip()
    if not u:
        raise UnsafeURLError("订阅链接不能为空")
    parsed = urllib.parse.urlparse(u)
    if parsed.scheme.lower() not in ("http", "https"):
        raise UnsafeURLError(f"不支持的协议：{parsed.scheme!r}（仅允许 http / https）")
    if parsed.username or parsed.password:
        raise UnsafeURLError("禁止在订阅链接中携带用户名或密码")
    host = (parsed.hostname or "").strip().lower()
    if not host:
        raise UnsafeURLError("订阅链接缺少有效主机名")
    if host in (
        "localhost",
        "localhost.localdomain",
        "metadata.google.internal",
    ) or host.endswith(".local"):
        raise UnsafeURLError(f"禁止访问本地或内网域名：{host}")
    try:
        ipaddress.ip_address(host)
        is_ip = True
    except ValueError:
        is_ip = False
    if is_ip and _is_forbidden_ip(host):
        raise UnsafeURLError(f"禁止访问非公网 IP 地址：{host}")
    if resolve_dns and not is_ip:
        try:
            infos = socket.getaddrinfo(
                host,
                parsed.port or (443 if parsed.scheme == "https" else 80),
                type=socket.SOCK_STREAM,
            )
        except OSError as exc:
            raise UnsafeURLError(f"域名解析失败（{host}）：{exc}") from exc
        for info in infos:
            ip_addr = info[4][0]
            if _is_forbidden_ip(ip_addr):
                raise UnsafeURLError(f"域名 {host} 解析到非公网地址 {ip_addr}，已拦截")
    return u


def _strip_html(raw: str, max_len: int = 240) -> str:
    if not raw:
        return ""
    txt = html.unescape(_HTML_TAG_RE.sub(" ", raw))
    txt = _WS_RE.sub(" ", txt).strip()
    return txt[:max_len] + ("…" if len(txt) > max_len else "")


def _local_tag(tag: str) -> str:
    if "}" in tag:
        return tag.rsplit("}", 1)[-1].lower()
    return tag.lower()


def _child_text(elem: ET.Element, *names: str) -> str:
    targets = {n.lower() for n in names}
    for ch in elem:
        if _local_tag(ch.tag) in targets:
            txt = "".join(ch.itertext()).strip()
            if txt:
                return txt
    return ""


def parse_feed_xml(
    xml_text: str, *, max_items: int = 30
) -> tuple[str, list[dict[str, str]]]:
    """解析 RSS 2.0 / Atom / RDF XML，返回 (频道标题, 条目列表)。"""
    cleaned = (xml_text or "").lstrip("\ufeff \t\r\n")
    if not cleaned:
        return "", []
    if "<!entity" in cleaned.lower():
        raise ValueError("拒绝包含 XML 实体声明（<!ENTITY）的不安全内容")
    root = ET.fromstring(cleaned)
    root_tag = _local_tag(root.tag)
    entries: list[dict[str, str]] = []
    feed_title = ""

    if root_tag == "feed":
        # Atom
        feed_title = _strip_html(_child_text(root, "title"), 80)
        for ch in root:
            if _local_tag(ch.tag) != "entry":
                continue
            title = _strip_html(_child_text(ch, "title"), 140)
            link = ""
            for sub in ch:
                if _local_tag(sub.tag) == "link":
                    rel = (sub.attrib.get("rel") or "alternate").lower()
                    href = (sub.attrib.get("href") or "").strip()
                    if href and (rel == "alternate" or not link):
                        link = href
            guid = _child_text(ch, "id") or link or title
            summary = _strip_html(_child_text(ch, "summary", "content"), 240)
            pub = _child_text(ch, "updated", "published")
            if not title and not link:
                continue
            entries.append(
                {
                    "guid": hashlib.sha1(guid.encode("utf-8", "ignore")).hexdigest()[
                        :16
                    ],
                    "title": title or "(无标题)",
                    "link": link,
                    "summary": summary,
                    "published": pub[:32],
                }
            )
            if len(entries) >= max_items:
                break
    else:
        # RSS 2.0 / RDF
        channel = None
        for ch in root:
            if _local_tag(ch.tag) == "channel":
                channel = ch
                break
        if channel is not None:
            feed_title = _strip_html(_child_text(channel, "title"), 80)
        item_nodes = list(channel) if channel is not None else list(root)
        # RDF 把 <item> 放在根元素下，合并查找
        items = [n for n in item_nodes if _local_tag(n.tag) == "item"]
        if not items and channel is not None:
            items = [n for n in root if _local_tag(n.tag) == "item"]
        for it in items[:max_items]:
            title = _strip_html(_child_text(it, "title"), 140)
            link = _child_text(it, "link")
            guid = _child_text(it, "guid") or link or title
            summary = _strip_html(
                _child_text(it, "description", "encoded", "content"), 240
            )
            pub = _child_text(it, "pubDate", "date")
            if not title and not link:
                continue
            entries.append(
                {
                    "guid": hashlib.sha1(guid.encode("utf-8", "ignore")).hexdigest()[
                        :16
                    ],
                    "title": title or "(无标题)",
                    "link": link,
                    "summary": summary,
                    "published": pub[:32],
                }
            )

    return feed_title, entries


async def fetch_feed(
    url: str,
    *,
    etag: str = "",
    last_modified: str = "",
    timeout_seconds: int = 15,
    proxy_url: str = "",
) -> dict[str, Any]:
    """异步抓取并解析 RSS/Atom 源，支持条件请求（304）、大小上限与逐跳 SSRF 校验。"""
    cur_url = await asyncio.to_thread(validate_safe_url, url, resolve_dns=True)
    headers: dict[str, str] = {
        "User-Agent": "AstrBot-RSS-Radar/1.0 (+https://github.com/yunxiao258/astrbot_plugin_rss_radar)",
        "Accept": "application/rss+xml, application/atom+xml, application/xml, text/xml;q=0.9, */*;q=0.5",
    }
    if etag:
        headers["If-None-Match"] = etag
    if last_modified:
        headers["If-Modified-Since"] = last_modified

    timeout = aiohttp.ClientTimeout(total=max(5, int(timeout_seconds)))
    proxy = (proxy_url or "").strip() or None

    async with aiohttp.ClientSession(timeout=timeout) as session:
        for _ in range(4):
            async with session.get(
                cur_url, headers=headers, proxy=proxy, allow_redirects=False
            ) as resp:
                if resp.status == 304:
                    return {
                        "not_modified": True,
                        "etag": etag,
                        "last_modified": last_modified,
                        "title": "",
                        "entries": [],
                    }
                if resp.status in (301, 302, 303, 307, 308):
                    loc = resp.headers.get("Location", "").strip()
                    if not loc:
                        raise RuntimeError(f"HTTP {resp.status} 缺少重定向 Location")
                    nxt = urllib.parse.urljoin(cur_url, loc)
                    cur_url = await asyncio.to_thread(
                        validate_safe_url, nxt, resolve_dns=True
                    )
                    continue
                if resp.status >= 400:
                    raise RuntimeError(f"HTTP {resp.status}")
                chunks: list[bytes] = []
                total = 0
                async for chunk in resp.content.iter_chunked(16384):
                    total += len(chunk)
                    if total > MAX_FEED_BYTES:
                        raise RuntimeError("订阅源响应体积超过 2MB 限制")
                    chunks.append(chunk)
                raw_bytes = b"".join(chunks)
                enc = resp.charset or "utf-8"
                try:
                    xml_text = raw_bytes.decode(enc, errors="replace")
                except LookupError:
                    xml_text = raw_bytes.decode("utf-8", errors="replace")
                feed_title, entries = parse_feed_xml(xml_text)
                return {
                    "not_modified": False,
                    "etag": resp.headers.get("ETag", ""),
                    "last_modified": resp.headers.get("Last-Modified", ""),
                    "title": feed_title,
                    "entries": entries,
                }
    raise RuntimeError("重定向次数过多（超过 3 次）")


def match_entry_filters(
    entry: dict[str, str], include_kw: list[str], exclude_kw: list[str]
) -> bool:
    """按正反向关键词过滤条目（大小写不敏感）。"""
    haystack = f"{entry.get('title', '')} {entry.get('summary', '')}".lower()
    if exclude_kw:
        for kw in exclude_kw:
            if kw and kw.lower() in haystack:
                return False
    if include_kw:
        return any(kw and kw.lower() in haystack for kw in include_kw)
    return True
