"""astrbot_plugin_rss_radar 单元测试：RSS/Atom 解析、SSRF 防护、关键词过滤、基线防刷屏与中枢协议。"""

import asyncio
import json
import os
import re
import shutil
import sys
import tempfile
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from astrbot_plugin_rss_radar.feed_parser import (
    UnsafeURLError,
    match_entry_filters,
    parse_feed_xml,
    validate_safe_url,
)
from astrbot_plugin_rss_radar.main import PLUGIN_VERSION, RssRadarPlugin

SAMPLE_RSS = """<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0"><channel><title>极客日报</title>
  <item><guid>id-1</guid><title>Python 3.14 发布新特性</title><link>https://example.com/1</link><description><![CDATA[<p>带来<b>并发加速</b></p>]]></description></item>
  <item><guid>id-2</guid><title>限时广告促销</title><link>https://example.com/2</link><description>点击领取</description></item>
</channel></rss>"""

SAMPLE_ATOM = """<?xml version="1.0" encoding="utf-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Tech Atom</title>
  <entry><id>atom-1</id><title>AI Agent 架构实践</title><link rel="alternate" href="https://example.com/a1"/><summary>深入解析多插件联动</summary><updated>2026-11-28T08:00:00Z</updated></entry>
</feed>"""


class _FakeContext:
    def __init__(self) -> None:
        self.sent = []

    async def send_message(self, umo, chain):
        self.sent.append((umo, chain))

    def get_using_provider(self):
        return None


class _FakeEvent:
    def __init__(
        self,
        text: str,
        uid: str = "u1",
        umo: str = "onebot:GroupMessage:10001",
        admin: bool = True,
    ) -> None:
        self.message_str = text
        self.unified_msg_origin = umo
        self.session = umo
        self._uid = uid
        self._admin = admin

    def get_sender_id(self):
        return self._uid

    def is_admin(self):
        return self._admin

    def chain_result(self, chain):
        return "".join(getattr(c, "text", str(c)) for c in chain)


class TestRssRadar(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.mkdtemp(prefix="rss_test_")
        self.ctx = _FakeContext()
        self.plugin = RssRadarPlugin(self.ctx, config={}, data_dir=self.tmp)

    def tearDown(self) -> None:
        asyncio.run(self.plugin.terminate())
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_schema_covers_all_config_keys(self) -> None:
        pdir = os.path.dirname(os.path.abspath(__file__))
        with open(os.path.join(pdir, "_conf_schema.json"), encoding="utf-8-sig") as f:
            schema = json.load(f)
        with open(os.path.join(pdir, "main.py"), encoding="utf-8-sig") as f:
            src = f.read()
        used = set(re.findall(r'_cfg_(?:int|bool|str)\("([^"]+)"', src))
        self.assertEqual(used, set(schema.keys()))

    def test_parse_rss_and_atom_and_filters(self) -> None:
        title, items = parse_feed_xml(SAMPLE_RSS)
        self.assertEqual(title, "极客日报")
        self.assertEqual(len(items), 2)
        self.assertEqual(items[0]["summary"], "带来 并发加速")
        self.assertTrue(match_entry_filters(items[0], ["python"], ["广告"]))
        self.assertFalse(match_entry_filters(items[1], ["python"], ["广告"]))
        self.assertFalse(match_entry_filters(items[1], [], ["广告"]))

        at_title, at_items = parse_feed_xml(SAMPLE_ATOM)
        self.assertEqual(at_title, "Tech Atom")
        self.assertEqual(at_items[0]["link"], "https://example.com/a1")

        with self.assertRaises(ValueError):
            parse_feed_xml(
                '<!DOCTYPE foo [<!ENTITY xxe "boom">]><rss><channel><title>&xxe;</title></channel></rss>'
            )

    def test_ssrf_protection(self) -> None:
        for bad in (
            "file:///etc/passwd",
            "http://127.0.0.1:8686/api",
            "http://localhost/secret",
            "http://169.254.169.254/latest/meta-data/",
            "http://100.64.0.1/internal",
            "http://[::ffff:127.0.0.1]/feed",
            "http://10.0.0.1/feed.xml",
            "http://192.168.1.1/rss",
            "https://user:pass@example.com/feed",
        ):
            with self.assertRaises(UnsafeURLError):
                validate_safe_url(bad, resolve_dns=False)
        self.assertEqual(
            validate_safe_url("https://example.com/feed.xml", resolve_dns=False),
            "https://example.com/feed.xml",
        )

    def test_add_baseline_and_incremental_poll(self) -> None:
        call_seq = {"n": 0}

        async def _fake_fetch(url, *, etag="", last_modified=""):
            call_seq["n"] += 1
            if call_seq["n"] == 1:
                _, items = parse_feed_xml(SAMPLE_RSS)
                return {
                    "not_modified": False,
                    "etag": "e1",
                    "last_modified": "",
                    "title": "极客日报",
                    "entries": items,
                }
            if call_seq["n"] == 2:
                return {
                    "not_modified": True,
                    "etag": "e1",
                    "last_modified": "",
                    "title": "",
                    "entries": [],
                }
            # 第 3 次出现新文章 + 广告文章
            _, base_items = parse_feed_xml(SAMPLE_RSS)
            new_entries = [
                {
                    "guid": "new-ai-99",
                    "title": "AI 代理框架重大突破",
                    "link": "https://example.com/99",
                    "summary": "支持多插件协同",
                    "published": "",
                },
                {
                    "guid": "new-ad-100",
                    "title": "AI 广告推广特惠",
                    "link": "https://example.com/100",
                    "summary": "广告",
                    "published": "",
                },
            ] + base_items
            return {
                "not_modified": False,
                "etag": "e2",
                "last_modified": "",
                "title": "极客日报",
                "entries": new_entries,
            }

        self.plugin._fetch_wrapper = _fake_fetch

        async def _run():
            # 添加订阅（静默基线，不刷屏）
            r_add = await self.plugin.cmd_rss(
                _FakeEvent(
                    "/订阅 添加 极客源 https://example.com/rss --关键词=AI,Python --屏蔽=广告"
                )
            )
            self.assertIn("订阅添加成功", r_add)
            self.assertIn("基线 2 条", r_add)

            # 第 2 次 304 无新增
            p1 = await self.plugin.poll_all_feeds()
            self.assertEqual(p1, 0)

            # 第 3 次仅推送匹配 AI 且不含“广告”的新条目（1 条）
            p2 = await self.plugin.poll_all_feeds()
            self.assertEqual(p2, 1)
            self.assertEqual(len(self.ctx.sent), 1)
            sent_txt = "".join(c.text for c in self.ctx.sent[0][1].chain)
            self.assertIn("AI 代理框架重大突破", sent_txt)
            self.assertNotIn("广告推广", sent_txt)

        asyncio.run(_run())

    def test_hub_protocol_and_actions(self) -> None:
        st = self.plugin.hub_status()
        self.assertEqual(st["version"], PLUGIN_VERSION)

        async def _run():
            bad = await self.plugin.hub_action(
                "add_feed", {"umo": "g:1", "url": "http://127.0.0.1/feed"}
            )
            self.assertFalse(bad["ok"])
            ok = await self.plugin.hub_action("add_feed", {"umo": "g:1", "url": "36kr"})
            self.assertTrue(ok["ok"])
            dup = await self.plugin.hub_action(
                "add_feed", {"umo": "g:1", "url": "36kr"}
            )
            self.assertFalse(dup["ok"])
            bad_rm = await self.plugin.hub_action(
                "remove_feed", {"umo": "g:1", "feed_id": "abc"}
            )
            self.assertFalse(bad_rm["ok"])
            lst = await self.plugin.hub_action("list_feeds", {"umo": "g:1"})
            self.assertEqual(len(lst["data"]["feeds"]), 1)
            rm = await self.plugin.hub_action(
                "remove_feed", {"umo": "g:1", "feed_id": ok["data"]["id"]}
            )
            self.assertTrue(rm["ok"])

        asyncio.run(_run())


if __name__ == "__main__":
    unittest.main(verbosity=1)
