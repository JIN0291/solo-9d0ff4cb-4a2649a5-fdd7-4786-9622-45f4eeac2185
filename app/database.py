"""SQLite 连接管理、建表与旧库只读挂载。

写路径统一使用：
  * 进程内可重入写锁 ``write_lock`` 串行化所有写事务（FastAPI 同步端点在线程池执行）；
  * ``BEGIN IMMEDIATE`` 立即拿到保留锁，避免多连接写冲突；
  * WAL + busy_timeout 让读不阻塞写、写不阻塞读。
旧库以 ``mode=ro`` 只读 URI  ATTACH，本服务对旧库不可能产生写操作。

失联容错：
  * 主库（boxes.db）连接与旧库 ATTACH 解耦——已物化运单的请求只开主库连接，
    完全不触碰旧库，因此旧库失联、卡住都不影响已迁单的查询与改箱；
  * 旧库 ATTACH / 查询失败会上报 ``legacy.monitor``，闸门关闭后后续请求快速 503，
    不再排队等待文件系统超时。
"""
from __future__ import annotations

import sqlite3
import threading
from contextlib import contextmanager
from typing import Iterator
from urllib.request import pathname2url

from .config import settings
from .legacy import LegacyUnavailable, monitor

# 串行化进程内所有写事务（可重入，便于 service 与 backfill 嵌套调用同一套写法）
write_lock = threading.RLock()


def connect_main() -> sqlite3.Connection:
    """只打开新库（主库）连接，不 ATTACH 旧库。"""
    # autocommit 模式（isolation_level=None）：事务边界完全由我们手工控制，
    # 避免 Python sqlite3 在 ATTACH/DDL 场景下隐式开启事务带来的混乱。
    conn = sqlite3.connect(
        settings.boxes_db_path,
        isolation_level=None,
        check_same_thread=False,
        timeout=5.0,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA busy_timeout=5000")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def _legacy_uri() -> str:
    # pathname2url 处理空格、中文等特殊字符，mode=ro 保证任何写操作都被 SQLite 拒绝
    return "file:%s?mode=ro" % pathname2url(settings.legacy_db_path)


def attach_legacy(conn: sqlite3.Connection) -> None:
    """把旧库以只读方式挂到当前连接，别名 legacy。

    闸门关闭或 ATTACH 失败时抛 :class:`LegacyUnavailable`，并把故障上报给监控。
    ATTACH 失败不会污染主库连接（ATTACH 是独立语句，失败后无 legacy 别名）。
    """
    monitor.check_gate()
    try:
        conn.execute("ATTACH DATABASE ? AS legacy", (_legacy_uri(),))
    except sqlite3.Error as exc:
        monitor.mark_error(exc)
        raise LegacyUnavailable(f"挂载旧库失败: {exc}") from exc


def probe_legacy() -> bool:
    """真实探测一次旧库可读性（绕过闸门）。成功则标记恢复，失败则记录故障。"""
    conn = connect_main()
    try:
        # 手动 ATTACH 而不走 attach_legacy()：探测必须绕过闸门
        conn.execute("ATTACH DATABASE ? AS legacy", (_legacy_uri(),))
        conn.execute("SELECT 1 FROM legacy.legacy_waybills LIMIT 1").fetchone()
    except sqlite3.Error as exc:
        monitor.mark_error(exc)
        return False
    else:
        monitor.mark_recovered()
        return True
    finally:
        conn.close()


def init_db() -> None:
    """新库建表，并把上次进程崩溃时残留的 processing 回收为 pending。"""
    conn = connect_main()
    try:
        conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS waybills (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                code       TEXT NOT NULL UNIQUE,
                revision   INTEGER NOT NULL DEFAULT 1,
                materialized_at TEXT NOT NULL DEFAULT (datetime('now'))
            );

            CREATE TABLE IF NOT EXISTS waybill_boxes (
                id         INTEGER PRIMARY KEY AUTOINCREMENT,
                waybill_id INTEGER NOT NULL REFERENCES waybills(id) ON DELETE CASCADE,
                box_no     TEXT NOT NULL,
                position   INTEGER NOT NULL,
                UNIQUE(waybill_id, box_no),
                UNIQUE(waybill_id, position)
            );

            CREATE INDEX IF NOT EXISTS idx_waybill_boxes_waybill
                ON waybill_boxes(waybill_id);

            CREATE TABLE IF NOT EXISTS backfill_state (
                waybill_code TEXT PRIMARY KEY,
                state        TEXT NOT NULL CHECK (state IN ('pending','processing','done','failed')),
                error        TEXT,
                updated_at   TEXT NOT NULL DEFAULT (datetime('now'))
            );

            CREATE INDEX IF NOT EXISTS idx_backfill_state_state
                ON backfill_state(state);
            """
        )
        # 重启续跑：没有正常跑完的批次重新回到待处理（物化本身幂等，重做无副作用）
        conn.execute(
            "UPDATE backfill_state SET state='pending', error=NULL, "
            "updated_at=datetime('now') WHERE state='processing'"
        )
    finally:
        conn.close()


@contextmanager
def get_conn(with_legacy: bool = True) -> Iterator[sqlite3.Connection]:
    """打开新库连接；``with_legacy=True`` 时按需只读挂载旧库。

    已物化运单的读写传 ``with_legacy=False``：旧库失联期间也能正常工作。
    """
    conn = connect_main()
    try:
        if with_legacy:
            attach_legacy(conn)
        yield conn
    finally:
        conn.close()


@contextmanager
def transaction(conn: sqlite3.Connection) -> Iterator[sqlite3.Connection]:
    """显式立即事务：拿到写锁后再开始，提交/回滚由上下文负责。"""
    conn.execute("BEGIN IMMEDIATE")
    try:
        yield conn
        conn.execute("COMMIT")
    except Exception:
        conn.execute("ROLLBACK")
        raise
