"""RSS 订阅雷达数据存储（按会话 UMO 隔离、已读去重环形缓冲、条件抓取缓存）。"""

from __future__ import annotations

import json
import os
import tempfile
import time
from typing import Any


def atomic_write_json(path: str, data: Any, *, do_fsync: bool = False) -> None:
    parent = os.path.dirname(os.path.abspath(path))
    os.makedirs(parent, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".tmp_", suffix=".json", dir=parent)
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="\n") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
            if do_fsync:
                f.flush()
                try:
                    os.fsync(f.fileno())
                except OSError:
                    pass
        os.replace(tmp, path)
    except Exception:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except OSError:
            pass
        raise


def safe_read_json(path: str, default: Any) -> Any:
    if not os.path.isfile(path):
        return default
    try:
        with open(path, "r", encoding="utf-8-sig") as f:
            data = json.load(f)
        return data if type(data) is type(default) else default
    except Exception:
        return default


class RadarStorage:
    """管理每个会话的 RSS 订阅列表与已推送去重状态。"""

    MAX_SEEN_GUIDS = 200

    def __init__(self, data_dir: str) -> None:
        self.data_dir = os.path.abspath(data_dir)
        os.makedirs(self.data_dir, exist_ok=True)
        self.feeds_path = os.path.join(self.data_dir, "feeds.json")
        self.feeds: dict[str, list[dict[str, Any]]] = safe_read_json(
            self.feeds_path, {}
        )

    def save(self, *, do_fsync: bool = False) -> None:
        atomic_write_json(self.feeds_path, self.feeds, do_fsync=do_fsync)

    @staticmethod
    def _next_id(items: list[dict[str, Any]]) -> int:
        mx = 0
        for it in items:
            try:
                mx = max(mx, int(it.get("id", 0)))
            except (TypeError, ValueError):
                continue
        return mx + 1

    def list_feeds(self, umo: str) -> list[dict[str, Any]]:
        return list(self.feeds.get(umo, []))

    def get_feed(self, umo: str, feed_id: int) -> dict[str, Any] | None:
        for it in self.feeds.get(umo, []):
            if int(it.get("id", 0)) == int(feed_id):
                return it
        return None

    def add_feed(
        self,
        umo: str,
        name: str,
        url: str,
        *,
        include_kw: list[str] | None = None,
        exclude_kw: list[str] | None = None,
        initial_guids: list[str] | None = None,
        etag: str = "",
        last_modified: str = "",
    ) -> dict[str, Any]:
        lst = self.feeds.setdefault(umo, [])
        item = {
            "id": self._next_id(lst),
            "name": name.strip()[:60],
            "url": url.strip(),
            "include_kw": [k.strip() for k in (include_kw or []) if k.strip()],
            "exclude_kw": [k.strip() for k in (exclude_kw or []) if k.strip()],
            "enabled": True,
            "etag": etag,
            "last_modified": last_modified,
            "seen_guids": list(initial_guids or [])[-self.MAX_SEEN_GUIDS :],
            "created_at": time.time(),
            "last_checked": time.time() if initial_guids is not None else 0.0,
            "last_error": "",
            "fail_count": 0,
            "pushed_count": 0,
        }
        lst.append(item)
        self.save()
        return item

    def remove_feed(self, umo: str, feed_id: int) -> dict[str, Any] | None:
        lst = self.feeds.get(umo, [])
        for i, it in enumerate(lst):
            if int(it.get("id", 0)) == int(feed_id):
                removed = lst.pop(i)
                self.save()
                return removed
        return None

    def mark_seen(self, feed: dict[str, Any], guids: list[str]) -> None:
        seen = list(feed.get("seen_guids") or [])
        seen_set = set(seen)
        for g in guids:
            if g and g not in seen_set:
                seen.append(g)
                seen_set.add(g)
        feed["seen_guids"] = seen[-self.MAX_SEEN_GUIDS :]

    def all_enabled_feeds(self) -> list[tuple[str, dict[str, Any]]]:
        out: list[tuple[str, dict[str, Any]]] = []
        for umo, lst in list(self.feeds.items()):
            for it in lst:
                if it.get("enabled", True):
                    out.append((umo, it))
        return out

    def stats_overview(self) -> dict[str, int]:
        total = sum(len(v) for v in self.feeds.values())
        enabled = sum(
            1 for v in self.feeds.values() for x in v if x.get("enabled", True)
        )
        pushed = sum(
            int(x.get("pushed_count", 0)) for v in self.feeds.values() for x in v
        )
        return {
            "sessions": len([k for k, v in self.feeds.items() if v]),
            "feeds_total": total,
            "feeds_enabled": enabled,
            "pushed_total": pushed,
        }
