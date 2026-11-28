"""AstrBot 全网 RSS / Atom 精准订阅雷达插件（astrbot_plugin_rss_radar）。"""

from __future__ import annotations

import asyncio
import os
import re
import time
from datetime import datetime
from typing import Any

from astrbot.api import AstrBotConfig, logger
from astrbot.api.all import MessageChain
from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.message_components import Plain
from astrbot.api.star import Context, Star, StarTools

try:
    from .feed_parser import (
        PRESET_FEEDS,
        UnsafeURLError,
        fetch_feed,
        match_entry_filters,
        validate_safe_url,
    )
    from .hub_bridge import HUB_PROTOCOL_VERSION, emit_hub_event
    from .storage import RadarStorage
except ImportError:
    from feed_parser import (
        PRESET_FEEDS,
        UnsafeURLError,
        fetch_feed,
        match_entry_filters,
        validate_safe_url,
    )
    from hub_bridge import HUB_PROTOCOL_VERSION, emit_hub_event
    from storage import RadarStorage

PLUGIN_NAME = "astrbot_plugin_rss_radar"
PLUGIN_AUTHOR = "云晓"
PLUGIN_DESC = "RSS / Atom 全网精准订阅雷达：精选源模板、正反向关键词过滤、SSRF 防护、AI 要点提炼与生态中枢联动"
PLUGIN_VERSION = "1.0.3"
PLUGIN_REPO = "https://github.com/yunxiao258/astrbot_plugin_rss_radar"

_CMD_RE = re.compile(
    r"^[\\/／]?\s*(?:订阅|rss|雷达)\b\s*(.*)$", re.IGNORECASE | re.DOTALL
)
_INC_FLAG_RE = re.compile(r"--(?:关键词|include|kw)\s*=\s*(\S+)", re.IGNORECASE)
_EXC_FLAG_RE = re.compile(r"--(?:屏蔽|exclude|block)\s*=\s*(\S+)", re.IGNORECASE)


def _split_kw(raw: str) -> list[str]:
    return [x.strip() for x in re.split(r"[,，|｜]+", raw or "") if x.strip()]


def _extract_group_id(umo: str) -> str:
    s = str(umo or "")
    return s.rsplit(":", 1)[-1] if ":GroupMessage:" in s else ""


class RssRadarPlugin(Star):
    """RSS / Atom 订阅雷达插件。"""

    HUB_PROTOCOL_VERSION = HUB_PROTOCOL_VERSION

    def __init__(
        self,
        context: Context,
        config: AstrBotConfig | None = None,
        data_dir: str | None = None,
    ) -> None:
        super().__init__(context)
        self.config: dict[str, Any] = config if isinstance(config, dict) else {}
        if data_dir:
            self.data_dir = os.path.abspath(data_dir)
        else:
            try:
                self.data_dir = os.path.abspath(
                    str(StarTools.get_data_dir(PLUGIN_NAME))
                )
            except Exception:
                base_data = os.path.dirname(
                    os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
                )
                self.data_dir = os.path.join(
                    os.path.abspath(base_data), "plugin_data", PLUGIN_NAME
                )
        self.store = RadarStorage(self.data_dir)
        self._poll_task: asyncio.Task | None = None
        self._running = False
        logger.info(f"【{PLUGIN_NAME}】插件初始化完成，数据目录: {self.data_dir}")

    # ==================== 配置安全读取 ====================

    def _cfg_int(self, key: str, default: int, min_val: int = 0) -> int:
        raw = self.config.get(key, default)
        if raw is None or isinstance(raw, bool):
            return max(min_val, default)
        try:
            return max(min_val, int(raw))
        except (TypeError, ValueError):
            return max(min_val, default)

    def _cfg_bool(self, key: str, default: bool) -> bool:
        val = self.config.get(key, default)
        if isinstance(val, bool):
            return val
        if isinstance(val, (int, float)):
            return bool(val)
        s = str(val or "").strip().lower()
        if s in ("true", "1", "yes", "on"):
            return True
        if s in ("false", "0", "no", "off", ""):
            return False
        return default

    def _cfg_str(self, key: str, default: str = "") -> str:
        raw = self.config.get(key)
        return default if raw is None else str(raw).strip()

    def _is_admin(self, event: AstrMessageEvent) -> bool:
        try:
            if bool(event.is_admin()):
                return True
        except Exception:
            pass
        admins = {
            x.strip()
            for x in self._cfg_str("admin_user_ids", "").split(",")
            if x.strip()
        }
        return str(event.get_sender_id() or "").strip() in admins

    @staticmethod
    def _reply(event: AstrMessageEvent, text: str):
        return event.chain_result([Plain(text)])

    # ==================== 异步生命周期 ====================

    async def initialize(self) -> None:
        if self._poll_task is not None and not self._poll_task.done():
            return
        self._running = True
        self._poll_task = asyncio.create_task(self._poll_loop())

    async def terminate(self) -> None:
        self._running = False
        if self._poll_task is not None:
            self._poll_task.cancel()
            try:
                await self._poll_task
            except asyncio.CancelledError:
                pass
            self._poll_task = None
        self.store.save(do_fsync=True)

    async def _poll_loop(self) -> None:
        while self._running:
            minutes = self._cfg_int("poll_interval_minutes", 15, min_val=3)
            await asyncio.sleep(minutes * 60)
            try:
                await self.poll_all_feeds()
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                logger.warning(f"【{PLUGIN_NAME}】后台轮询 RSS 异常: {exc}")

    # ==================== 拉取、筛选、摘要与推送 ====================

    async def _fetch_wrapper(
        self, url: str, *, etag: str = "", last_modified: str = ""
    ) -> dict[str, Any]:
        """独立包装便于单元测试 mock 替换，且统一应用配置中的超时与代理。"""
        return await fetch_feed(
            url,
            etag=etag,
            last_modified=last_modified,
            timeout_seconds=self._cfg_int("request_timeout_seconds", 15, min_val=5),
            proxy_url=self._cfg_str("proxy_url", ""),
        )

    async def _summarize_entries(
        self, feed_name: str, items: list[dict[str, str]]
    ) -> str:
        if not self._cfg_bool("ai_summary_enabled", False) or not self.context:
            return ""
        try:
            prov = self.context.get_using_provider()
            if prov is None:
                return ""
            digest_lines = [
                f"- {it['title']}：{it.get('summary', '')[:120]}" for it in items[:5]
            ]
            prompt = (
                f"请用简洁中文（不超过 120 字）提炼以下「{feed_name}」最新推送的核心看点：\n"
                + "\n".join(digest_lines)
            )
            resp = await asyncio.wait_for(prov.text_chat(prompt=prompt), timeout=25)
            chain = getattr(resp, "result_chain", None)
            txt = "".join(
                getattr(c, "text", "") for c in (chain.chain if chain else [])
            ).strip()
            if getattr(resp, "role", "") == "err":
                return ""
            return txt[:240]
        except Exception as exc:
            logger.warning(f"【{PLUGIN_NAME}】AI 提炼要点失败，已降级原文展示: {exc}")
            return ""

    async def check_single_feed(
        self, umo: str, feed: dict[str, Any], *, force_latest: bool = False
    ) -> tuple[list[dict[str, str]], str]:
        """拉取单个订阅源，返回 (命中的新条目列表, 错误信息)。"""
        try:
            res = await self._fetch_wrapper(
                feed["url"],
                etag="" if force_latest else str(feed.get("etag", "")),
                last_modified=""
                if force_latest
                else str(feed.get("last_modified", "")),
            )
            first_baseline = (
                (not force_latest)
                and (not float(feed.get("last_checked", 0) or 0))
                and (not feed.get("seen_guids"))
            )
            feed["last_checked"] = time.time()
            feed["last_error"] = ""
            feed["fail_count"] = 0
            if res.get("not_modified"):
                self.store.save()
                return [], ""
            if res.get("etag"):
                feed["etag"] = res["etag"]
            if res.get("last_modified"):
                feed["last_modified"] = res["last_modified"]

            entries = res.get("entries") or []
            if first_baseline:
                # 通过中枢面板等途径添加的订阅源，首次轮询先静默建立历史基线防刷屏
                self.store.mark_seen(feed, [e["guid"] for e in entries])
                self.store.save()
                return [], ""
            seen_set = set(feed.get("seen_guids") or [])
            inc = list(feed.get("include_kw") or [])
            exc = list(feed.get("exclude_kw") or [])
            max_push = self._cfg_int("max_items_per_push", 5, min_val=1)

            matched: list[dict[str, str]] = []
            for e in entries:
                if not force_latest and e["guid"] in seen_set:
                    continue
                if match_entry_filters(e, inc, exc):
                    matched.append(e)
            self.store.mark_seen(feed, [e["guid"] for e in entries])
            matched = matched[:max_push]
            if matched and not force_latest:
                feed["pushed_count"] = int(feed.get("pushed_count", 0)) + len(matched)
            self.store.save()
            return matched, ""
        except Exception as exc_err:
            feed["last_checked"] = time.time()
            feed["last_error"] = str(exc_err)[:160]
            feed["fail_count"] = int(feed.get("fail_count", 0)) + 1
            self.store.save()
            return [], str(exc_err)

    async def _format_push_message(
        self, feed: dict[str, Any], items: list[dict[str, str]]
    ) -> str:
        lines = [
            f"📡 RSS 雷达更新 · {feed['name']}（{len(items)} 条新动态）",
            "━━━━━━━━━━━━━━━━━━━━━━",
        ]
        ai_txt = await self._summarize_entries(feed["name"], items)
        if ai_txt:
            lines.append(f"🤖 AI 速览：{ai_txt}")
            lines.append("──────────────────────")
        for i, it in enumerate(items, 1):
            lines.append(f"{i}. {it['title']}")
            if it.get("summary"):
                lines.append(f"   {it['summary'][:120]}")
            if it.get("link"):
                lines.append(f"   🔗 {it['link']}")
        return "\n".join(lines)

    async def poll_all_feeds(self) -> int:
        """并发轮询所有启用中的订阅源并推送命中条目，返回累计推送条目数。"""
        targets = self.store.all_enabled_feeds()
        if not targets:
            return 0
        sem = asyncio.Semaphore(4)
        pushed_total = 0

        async def _worker(umo: str, feed: dict[str, Any]) -> int:
            async with sem:
                matched, err = await self.check_single_feed(
                    umo, feed, force_latest=False
                )
                if err:
                    logger.warning(f"【{PLUGIN_NAME}】拉取 {feed['name']} 失败: {err}")
                    return 0
                if not matched:
                    return 0
                text = await self._format_push_message(feed, matched)
                try:
                    await self.context.send_message(umo, MessageChain([Plain(text)]))
                except Exception as send_err:
                    logger.warning(f"【{PLUGIN_NAME}】推送到 {umo} 失败: {send_err}")
                    return 0
                top = matched[0]
                emit_hub_event(
                    PLUGIN_NAME,
                    "rss_radar.matched_entry",
                    {
                        "umo": umo,
                        "group_id": _extract_group_id(umo),
                        "feed_name": feed["name"],
                        "count": len(matched),
                        "title": top["title"],
                        "link": top.get("link", ""),
                        "summary": f"[{feed['name']}] {top['title']}"
                        + (f" ({top['link']})" if top.get("link") else ""),
                        "keywords": list(feed.get("include_kw") or []),
                    },
                    self.context,
                )
                return len(matched)

        results = await asyncio.gather(
            *(_worker(u, f) for u, f in targets), return_exceptions=True
        )
        for r in results:
            if isinstance(r, int):
                pushed_total += r
        return pushed_total

    # ==================== 指令处理 ====================

    @filter.command("订阅", alias={"rss", "雷达"}, priority=200)
    async def cmd_rss(self, event: AstrMessageEvent):
        """RSS 精准订阅雷达统一指令入口"""
        raw = str(getattr(event, "message_str", "") or "").strip()
        m = _CMD_RE.match(raw)
        rest = (m.group(1) or "").strip() if m else ""
        umo = str(
            getattr(event, "unified_msg_origin", "")
            or getattr(event, "session", "")
            or "default"
        )

        if not rest or rest in ("帮助", "help", "?"):
            return self._reply(
                event,
                f"📡 RSS 全网精准订阅雷达 v{PLUGIN_VERSION}\n"
                "- /订阅 模板：查看内置精选 RSS 源模板\n"
                "- /订阅 添加 <名称> <URL或模板ID> [--关键词=AI,Python] [--屏蔽=广告]\n"
                "- /订阅 列表：查看本会话订阅源与状态\n"
                "- /订阅 过滤 <编号> [+关键词1,词2 | -屏蔽词1 | 清空]\n"
                "- /订阅 检查 [编号]：立即拉取最新内容预览\n"
                "- /订阅 暂停 <编号> / 恢复 <编号> / 删除 <编号>",
            )

        parts = rest.split(maxsplit=1)
        sub = parts[0].lower()
        tail = parts[1].strip() if len(parts) > 1 else ""

        if sub in ("模板", "预设", "presets", "templates"):
            lines = ["📦 内置精选 RSS 源模板（可直接 /订阅 添加 <模板ID>）："]
            for k, info in PRESET_FEEDS.items():
                lines.append(f"- {k}（{info['name']}）：{info['desc']}")
            return self._reply(event, "\n".join(lines))

        if sub in ("列表", "list"):
            feeds = self.store.list_feeds(umo)
            if not feeds:
                return self._reply(
                    event,
                    "当前会话暂无订阅源。发送 /订阅 模板 查看精选源，或 /订阅 添加 <名称> <URL>。",
                )
            lines = [f"📡 本会话 RSS 订阅列表（共 {len(feeds)} 个）："]
            for f in feeds:
                st = "运行中" if f.get("enabled", True) else "已暂停"
                inc_s = (
                    f" 关注:[{','.join(f['include_kw'])}]"
                    if f.get("include_kw")
                    else ""
                )
                exc_s = (
                    f" 屏蔽:[{','.join(f['exclude_kw'])}]"
                    if f.get("exclude_kw")
                    else ""
                )
                err_s = f" ⚠️{f['last_error'][:36]}" if f.get("last_error") else ""
                last_t = (
                    datetime.fromtimestamp(f["last_checked"]).strftime("%m-%d %H:%M")
                    if f.get("last_checked")
                    else "未检查"
                )
                lines.append(
                    f"#{f['id']} [{st}] {f['name']} · 推送{f.get('pushed_count', 0)}条 · {last_t}{inc_s}{exc_s}{err_s}"
                )
            return self._reply(event, "\n".join(lines))

        if sub in ("添加", "add", "新增"):
            if self._cfg_bool("admin_only_manage", False) and not self._is_admin(event):
                return self._reply(event, "当前配置仅限管理员管理订阅源")
            return await self._handle_add(event, umo, tail)

        if sub in ("删除", "del", "remove", "rm"):
            if self._cfg_bool("admin_only_manage", False) and not self._is_admin(event):
                return self._reply(event, "当前配置仅限管理员管理订阅源")
            if not tail.isdigit():
                return self._reply(event, "用法：/订阅 删除 <编号>")
            removed = self.store.remove_feed(umo, int(tail))
            if not removed:
                return self._reply(event, f"未找到订阅源 #{tail}")
            return self._reply(
                event, f"🗑️ 已删除订阅源 #{removed['id']}「{removed['name']}」"
            )

        if sub in ("暂停", "pause", "恢复", "resume"):
            if self._cfg_bool("admin_only_manage", False) and not self._is_admin(event):
                return self._reply(event, "当前配置仅限管理员管理订阅源")
            if not tail.isdigit():
                return self._reply(event, f"用法：/订阅 {sub} <编号>")
            feed = self.store.get_feed(umo, int(tail))
            if not feed:
                return self._reply(event, f"未找到订阅源 #{tail}")
            feed["enabled"] = sub in ("恢复", "resume")
            self.store.save()
            return self._reply(
                event,
                f"✅ 订阅源 #{feed['id']}「{feed['name']}」已{'恢复轮询' if feed['enabled'] else '暂停轮询'}",
            )

        if sub in ("过滤", "filter"):
            if self._cfg_bool("admin_only_manage", False) and not self._is_admin(event):
                return self._reply(event, "当前配置仅限管理员管理订阅源")
            toks = tail.split(maxsplit=1)
            if len(toks) < 2 or not toks[0].isdigit():
                return self._reply(
                    event, "用法：/订阅 过滤 <编号> +关键词1,词2 ｜ -屏蔽词1 ｜ 清空"
                )
            feed = self.store.get_feed(umo, int(toks[0]))
            if not feed:
                return self._reply(event, f"未找到订阅源 #{toks[0]}")
            expr = toks[1].strip()
            if expr in ("清空", "clear", "reset"):
                feed["include_kw"] = []
                feed["exclude_kw"] = []
            elif expr.startswith("+"):
                feed["include_kw"] = sorted(
                    set(feed.get("include_kw", []) + _split_kw(expr[1:]))
                )
            elif expr.startswith("-"):
                feed["exclude_kw"] = sorted(
                    set(feed.get("exclude_kw", []) + _split_kw(expr[1:]))
                )
            else:
                feed["include_kw"] = _split_kw(expr)
            self.store.save()
            return self._reply(
                event,
                f"✅ 已更新 #{feed['id']}「{feed['name']}」过滤规则\n"
                f"关注关键词：{', '.join(feed['include_kw']) or '无（全部接收）'}\n"
                f"屏蔽关键词：{', '.join(feed['exclude_kw']) or '无'}",
            )

        if sub in ("检查", "立即检查", "check", "刷新"):
            feeds = self.store.list_feeds(umo)
            if not feeds:
                return self._reply(event, "当前会话暂无订阅源")
            if tail.isdigit():
                target = self.store.get_feed(umo, int(tail))
                if not target:
                    return self._reply(event, f"未找到订阅源 #{tail}")
                items, err = await self.check_single_feed(
                    umo, target, force_latest=True
                )
                if err:
                    return self._reply(event, f"❌ 拉取「{target['name']}」失败：{err}")
                if not items:
                    return self._reply(
                        event, f"📭 「{target['name']}」当前没有匹配过滤规则的条目"
                    )
                return self._reply(
                    event, await self._format_push_message(target, items)
                )
            # 批量检查当前会话全部启用的源（仅增量新条目）
            blocks: list[str] = []
            for f in feeds:
                if not f.get("enabled", True):
                    continue
                items, err = await self.check_single_feed(umo, f, force_latest=False)
                if items:
                    blocks.append(await self._format_push_message(f, items))
            if not blocks:
                return self._reply(
                    event,
                    "✅ 已检查全部订阅源，暂无新的匹配更新（如需预览历史最新条目请指定编号：/订阅 检查 1）。",
                )
            return self._reply(event, "\n\n".join(blocks[:3]))

        return self._reply(event, "未识别子指令，请发送 /订阅 帮助 查看用法。")

    async def _handle_add(self, event: AstrMessageEvent, umo: str, spec: str):
        max_feeds = self._cfg_int("max_feeds_per_session", 15, min_val=1)
        if len(self.store.list_feeds(umo)) >= max_feeds:
            return self._reply(
                event, f"本会话订阅源已达上限（{max_feeds} 个），请先删除不用的订阅"
            )

        inc_kw: list[str] = []
        exc_kw: list[str] = []
        m_inc = _INC_FLAG_RE.search(spec)
        if m_inc:
            inc_kw = _split_kw(m_inc.group(1))
            spec = _INC_FLAG_RE.sub("", spec)
        m_exc = _EXC_FLAG_RE.search(spec)
        if m_exc:
            exc_kw = _split_kw(m_exc.group(1))
            spec = _EXC_FLAG_RE.sub("", spec)

        toks = spec.strip().split()
        if not toks:
            return self._reply(
                event,
                "用法：/订阅 添加 <名称> <URL> 或 /订阅 添加 <模板ID> [--关键词=AI] [--屏蔽=广告]",
            )

        if len(toks) == 1 and toks[0].lower() in PRESET_FEEDS:
            preset = PRESET_FEEDS[toks[0].lower()]
            name, url = preset["name"], preset["url"]
        elif len(toks) >= 2 and toks[-1].lower() in PRESET_FEEDS:
            preset = PRESET_FEEDS[toks[-1].lower()]
            name, url = " ".join(toks[:-1]), preset["url"]
        elif len(toks) == 1 and toks[0].startswith(("http://", "https://")):
            url = toks[0]
            name = url.split("//", 1)[-1].split("/", 1)[0]
        elif len(toks) >= 2:
            url = toks[-1]
            name = " ".join(toks[:-1])
        else:
            return self._reply(
                event, "未识别模板名或有效 URL。发送 /订阅 模板 查看内置源。"
            )

        # 查重
        for ex in self.store.list_feeds(umo):
            if ex.get("url") == url:
                return self._reply(
                    event, f"该链接已存在于订阅 #{ex['id']}「{ex['name']}」"
                )

        try:
            res = await self._fetch_wrapper(url)
        except UnsafeURLError as sec_err:
            return self._reply(event, f"🛡️ 安全策略拦截：{sec_err}")
        except Exception as err:
            return self._reply(event, f"❌ 验证订阅源失败（{url}）：{err}")

        entries = res.get("entries") or []
        final_name = (
            name
            if name != url.split("//", 1)[-1].split("/", 1)[0]
            else (res.get("title") or name)
        )
        # 首次添加记录当前已有条目 GUID 作为基线，防止首次轮询刷屏
        feed = self.store.add_feed(
            umo=umo,
            name=final_name,
            url=url,
            include_kw=inc_kw,
            exclude_kw=exc_kw,
            initial_guids=[e["guid"] for e in entries],
            etag=res.get("etag", ""),
            last_modified=res.get("last_modified", ""),
        )
        preview = f"\n最新一条：{entries[0]['title']}" if entries else ""
        return self._reply(
            event,
            f"✅ 订阅添加成功！\n"
            f"编号：#{feed['id']} ｜ 名称：{feed['name']}\n"
            f"已静默归档基线 {len(entries)} 条（仅推送此后新增内容）"
            f"{preview}",
        )

    # ==================== 生态中枢标准接口 ====================

    def hub_status(self) -> dict[str, Any]:
        ov = self.store.stats_overview()
        return {
            "version": PLUGIN_VERSION,
            "status": "online",
            "metrics": {
                "订阅源": ov["feeds_total"],
                "运行中": ov["feeds_enabled"],
                "累计推送": ov["pushed_total"],
            },
            "actions": ["list_feeds", "add_feed", "remove_feed", "check_now"],
        }

    async def hub_action(
        self, action: str, params: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        p = params or {}
        if action == "list_feeds":
            umo = str(p.get("umo", "")).strip()
            if umo:
                return {"ok": True, "data": {"feeds": self.store.list_feeds(umo)}}
            return {
                "ok": True,
                "data": {
                    "overview": self.store.stats_overview(),
                    "presets": list(PRESET_FEEDS.keys()),
                },
            }
        if action == "add_feed":
            umo = str(p.get("umo", "")).strip()
            url = str(p.get("url", "")).strip()
            name = str(p.get("name", "")).strip() or "RSS订阅"
            if url.lower() in PRESET_FEEDS:
                preset = PRESET_FEEDS[url.lower()]
                url = preset["url"]
                if name == "RSS订阅":
                    name = preset["name"]
            if not umo or not url:
                return {"ok": False, "error": "缺少 umo 或 url"}
            max_feeds = self._cfg_int("max_feeds_per_session", 15, min_val=1)
            existing = self.store.list_feeds(umo)
            if len(existing) >= max_feeds:
                return {"ok": False, "error": f"本会话订阅源已达上限（{max_feeds} 个）"}
            for ex in existing:
                if ex.get("url") == url:
                    return {
                        "ok": False,
                        "error": f"该链接已存在于订阅 #{ex['id']}「{ex['name']}」",
                    }
            try:
                await asyncio.to_thread(validate_safe_url, url, resolve_dns=False)
            except UnsafeURLError as exc:
                return {"ok": False, "error": str(exc)}
            feed = self.store.add_feed(
                umo,
                name,
                url,
                include_kw=_split_kw(str(p.get("include_kw", "")))
                if isinstance(p.get("include_kw"), str)
                else list(p.get("include_kw") or []),
                exclude_kw=_split_kw(str(p.get("exclude_kw", "")))
                if isinstance(p.get("exclude_kw"), str)
                else list(p.get("exclude_kw") or []),
            )
            return {
                "ok": True,
                "data": {"id": feed["id"], "name": feed["name"], "url": feed["url"]},
            }
        if action == "remove_feed":
            umo = str(p.get("umo", "")).strip()
            try:
                fid = int(p.get("feed_id", 0) or 0)
            except (TypeError, ValueError):
                return {"ok": False, "error": "feed_id 必须为整数"}
            if not umo or fid <= 0:
                return {"ok": False, "error": "缺少 umo 或 feed_id"}
            rem = self.store.remove_feed(umo, fid)
            return {
                "ok": bool(rem),
                "data": rem or {},
                "error": "" if rem else f"未找到订阅 #{fid}",
            }
        if action == "check_now":
            pushed = await self.poll_all_feeds()
            return {"ok": True, "data": {"pushed": pushed}}
        return {"ok": False, "error": f"不支持的动作：{action}"}
