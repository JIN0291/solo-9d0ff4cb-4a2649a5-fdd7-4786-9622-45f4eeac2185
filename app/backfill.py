"""分批回填。

状态机：pending -> processing -> done / failed
  * 认领与物化分开事务：每张运单独立提交，批内单张失败不影响其他运单；
  * 物化复用 services.materialize_locked，明细已存在则跳过（只补登 done），
    因此在线改箱过的运单不会被旧字符串覆盖；
  * 进度全部落盘在 backfill_state，后台线程只做"不断跑小批次"，进程重启后可继续。

旧库失联：
  * 回填必须读旧库，闸门关闭时 :func:`run_batch` 直接抛 :class:`LegacyUnavailable`
    （路由层转 503），不认领任何新运单；
  * 批次中途失联：已经提交的运单保持 done，没处理完的留在 processing，
    下一次 :func:`run_batch`（或 init_db 重启）统一回收为 pending 重试；
  * 后台线程失联时不退出、不报错刷屏，按退避间隔反复探测，旧库恢复后自动续跑。
"""
from __future__ import annotations

import threading
from typing import Any

from .config import settings
from .database import get_conn, probe_legacy, transaction, write_lock
from .legacy import LegacyUnavailable, monitor
from .services import WaybillNotFound, materialize_locked


def reclaim_processing() -> int:
    """把残留 processing（批次中途失联/崩溃）回收为 pending。返回回收条数。

    物化幂等、已完成的单都是 done 不受影响，回收后重新认领即可安全重试。
    """
    with write_lock, get_conn(with_legacy=False) as conn, transaction(conn):
        cur = conn.execute(
            "UPDATE backfill_state SET state='pending', error=NULL, "
            "updated_at=datetime('now') WHERE state='processing'"
        )
        return cur.rowcount


def seed_pending() -> int:
    """把旧库中尚未登记回填状态的运单登记为 pending。返回新增条数。

    必须读旧库：失联时抛 :class:`LegacyUnavailable`，不做任何改动。
    """
    inserted = 0
    with write_lock, get_conn(with_legacy=True) as conn, transaction(conn):
        try:
            rows = conn.execute(
                "SELECT code FROM legacy.legacy_waybills"
            ).fetchall()
        except Exception as exc:  # ATTACH 已包装过；此处兜底任何旧库读错误
            monitor.mark_error(exc)
            raise LegacyUnavailable(f"读取旧库运单清单失败: {exc}") from exc
        for row in rows:
            code = row["code"]
            cur = conn.execute(
                "INSERT OR IGNORE INTO backfill_state(waybill_code, state) VALUES (?, 'pending')",
                (code,),
            )
            inserted += cur.rowcount
    return inserted


def claim_batch(batch_size: int) -> list[str]:
    """认领一批 pending，置为 processing；返回运单号列表。只访问新库。"""
    with write_lock, get_conn(with_legacy=False) as conn, transaction(conn):
        rows = conn.execute(
            "SELECT waybill_code FROM backfill_state WHERE state='pending' "
            "ORDER BY waybill_code LIMIT ?",
            (batch_size,),
        ).fetchall()
        codes = [r["waybill_code"] for r in rows]
        conn.executemany(
            "UPDATE backfill_state SET state='processing', updated_at=datetime('now') "
            "WHERE waybill_code = ?",
            [(c,) for c in codes],
        )
    return codes


def _mark_failed(code: str, error: str) -> None:
    with write_lock, get_conn(with_legacy=False) as conn, transaction(conn):
        conn.execute(
            "UPDATE backfill_state SET state='failed', error=?, "
            "updated_at=datetime('now') WHERE waybill_code=?",
            (error[:500], code),
        )


def run_batch(batch_size: int) -> dict[str, Any]:
    """跑一批回填。每张运单独立事务，互不拖累。

    旧库失联时抛 :class:`LegacyUnavailable`：
      * 失联前已提交的运单保持 done（计数可查）；
      * 未处理的 processing 保留，等待下次回收重试。
    """
    if batch_size <= 0:
        raise ValueError("batch_size 必须为正整数")

    # 闸门快速失败：旧库不可读时不认领、不回收任何状态，
    # 批次中途断开残留的 processing 原样保留，等恢复后下一批再回收重试
    monitor.check_gate()

    # 闸门打开后，先回收上一轮中途失联/崩溃残留的 processing（纯新库操作）
    reclaim_processing()
    seed_pending()
    codes = claim_batch(batch_size)

    materialized = 0
    skipped = 0
    failed = 0
    for code in codes:
        try:
            # 每张运单独立连接、独立事务：中途失联时已提交的单不受影响
            with write_lock, get_conn(with_legacy=True) as conn, transaction(conn):
                created = materialize_locked(conn, code)
            if created:
                materialized += 1
            else:
                skipped += 1
        except LegacyUnavailable:
            # 本单及后续未处理单都留在 processing，等旧库恢复后回收重试
            raise
        except WaybillNotFound:
            failed += 1
            _mark_failed(code, "旧库与新库均不存在该运单")
        except Exception as exc:  # 单张失败落 failed，批次继续
            failed += 1
            _mark_failed(code, f"{type(exc).__name__}: {exc}")

    return _batch_result(codes, materialized, skipped, failed)


def _batch_result(codes: list[str], materialized: int, skipped: int, failed: int) -> dict[str, Any]:
    status = get_status()
    return {
        "claimed": len(codes),
        "materialized": materialized,
        "skipped_already_materialized": skipped,
        "failed": failed,
        "done_total": status["done"],
        "pending_total": status["pending"],
        "processing_total": status["processing"],
        "processed_codes": codes,
        "finished": status["pending"] == 0 and status["processing"] == 0,
        "legacy_available": status["legacy_available"],
    }


def empty_batch_result() -> dict[str, Any]:
    """失联导致一批都没跑成时的响应体：计数仍可用于核对进度。"""
    status = get_status()
    return {
        "claimed": 0,
        "materialized": 0,
        "skipped_already_materialized": 0,
        "failed": 0,
        "done_total": status["done"],
        "pending_total": status["pending"],
        "processing_total": status["processing"],
        "processed_codes": [],
        "finished": status["pending"] == 0 and status["processing"] == 0,
        "legacy_available": False,
    }


def retry_failed() -> int:
    """把 failed 重新置回 pending，下一批继续尝试。只访问新库。"""
    with write_lock, get_conn(with_legacy=False) as conn, transaction(conn):
        cur = conn.execute(
            "UPDATE backfill_state SET state='pending', error=NULL, "
            "updated_at=datetime('now') WHERE state='failed'"
        )
        return cur.rowcount


def get_status() -> dict[str, Any]:
    """回填进度 + 旧库失联标记。只访问新库，旧库失联时照常可查。"""
    with get_conn(with_legacy=False) as conn:
        counts = {
            r["state"]: r["n"]
            for r in conn.execute(
                "SELECT state, COUNT(*) AS n FROM backfill_state GROUP BY state"
            ).fetchall()
        }
    snap = monitor.snapshot()
    return {
        "pending": counts.get("pending", 0),
        "processing": counts.get("processing", 0),
        "done": counts.get("done", 0),
        "failed": counts.get("failed", 0),
        "total_known": sum(counts.values()),
        # 旧库失联时无法统计旧库总量：置 -1 并以 legacy_available=false 标明
        "legacy_total": _legacy_total() if snap["legacy_available"] else -1,
        "legacy_available": snap["legacy_available"],
        "legacy_force_offline": snap["force_offline"],
        "legacy_last_error": snap["last_error"],
        "background_running": int(_runner.running),
    }


def _legacy_total() -> int:
    try:
        with get_conn(with_legacy=True) as conn:
            return conn.execute(
                "SELECT COUNT(*) AS n FROM legacy.legacy_waybills"
            ).fetchone()["n"]
    except LegacyUnavailable:
        return -1


class BackfillRunner:
    """后台回填线程：循环跑小批次，直到没有 pending 或收到停止信号。

    旧库失联时线程不退出：按 ``backfill_retry_interval_seconds`` 周期探测，
    同一份旧库恢复可读后从上次进度自动续跑。
    """

    def __init__(self) -> None:
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()
        self.running = False
        self._lock = threading.Lock()

    def start(self) -> bool:
        with self._lock:
            if self.running:
                return False
            self._stop.clear()
            self.running = True
            self._thread = threading.Thread(
                target=self._loop, name="backfill-runner", daemon=True
            )
            self._thread.start()
            return True

    def stop(self, timeout: float = 5.0) -> bool:
        with self._lock:
            if not self.running:
                return False
            self._stop.set()
            thread = self._thread
        if thread is not None:
            thread.join(timeout=timeout)
        with self._lock:
            self.running = False
        return True

    def _wait(self, seconds: float) -> bool:
        """可中断等待；返回 True 表示收到停止信号。"""
        return self._stop.wait(seconds)

    def _loop(self) -> None:
        try:
            while not self._stop.is_set():
                # 闸门关闭（含失联中途被标记）：周期性真实探测，恢复后立即续跑
                if not monitor.is_gate_open():
                    if self._wait(retry_interval_seconds()):
                        break
                    probe_legacy()
                    continue
                try:
                    # run_batch 内部会先 seed_pending 补登旧库新运单
                    result = run_batch(settings.backfill_batch_size)
                except LegacyUnavailable:
                    # 批次进行中失联：已提交的单保持 done，未完成留 processing，
                    # 等待下一轮探测确认恢复后回收重试
                    if self._wait(retry_interval_seconds()):
                        break
                    continue
                if result["finished"]:
                    break
                # 分批之间可中断地停顿，给在线改箱让出写窗口
                if self._wait(batch_interval_seconds()):
                    break
        finally:
            self.running = False


_runner = BackfillRunner()


def retry_interval_seconds() -> float:
    """失联探测间隔。做成模块级函数，测试可直接 monkeypatch 本模块属性。"""
    return settings.backfill_retry_interval_seconds


def batch_interval_seconds() -> float:
    """正常批次之间的停顿；模块级函数便于测试替换。"""
    return settings.backfill_interval_seconds


def start_runner() -> bool:
    """启动后台自动回填；已在运行时返回 False。"""
    return _runner.start()


def stop_runner() -> bool:
    """停止后台自动回填；未在运行时返回 False。已落盘批次不受影响。"""
    return _runner.stop()


def runner_is_running() -> bool:
    return _runner.running
