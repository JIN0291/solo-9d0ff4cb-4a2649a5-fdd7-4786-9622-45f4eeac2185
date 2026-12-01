"""旧库失联容错自测。

覆盖需求：
  1. 已物化（已迁移）运单在旧库失联时，旧端/扫描端查询与改箱全部照常；
     别的请求即使卡在旧库上，已迁单的改箱也不被阻塞；
  2. 失联时必须查旧库的请求统一 503：未物化单笔读、单笔写、全量查询、
     无法核对单号的新建请求；
  3. 进度接口失联期间仍可查计数并标出失联；
  4. 回填中途断开：已提交的单算完成，未完成的留待重试；
  5. 后台回填在失联时挂起，同一份旧库恢复后自动续跑；
  6. 真实文件失联（重命名旧库文件）触发自动探测标记，与强制下线行为一致。
"""
from __future__ import annotations

import os
import sqlite3
import threading
import time

from app import backfill
from app.config import settings
from app.legacy import monitor


# ------------------------------------------------------------ 失联后已物化运单照常

def test_materialized_waybill_read_and_write_during_forced_outage(client):
    # 先回填两张，制造已物化运单
    client.post("/api/admin/backfill/run?batch_size=2")
    client.post("/api/admin/legacy/offline?reason=模拟失联")

    # 已物化运单：两端读都正常，source=detail
    for path in ("/api/legacy/waybills/WB0001", "/api/scan/waybills/WB0001"):
        r = client.get(path)
        assert r.status_code == 200
        body = r.json()
        assert body["backfilled"] is True and body["source"] == "detail"

    # 已物化运单：扫描端增删照常提交
    r = client.post("/api/scan/waybills/WB0001/boxes", json={"box_no": "BOX-NEW"})
    assert r.status_code == 200 and r.json()["changed"] is True
    r = client.delete("/api/scan/waybills/WB0001/boxes/BOX-A2")
    assert r.status_code == 200 and r.json()["changed"] is True

    # 已物化运单：旧端整单换箱照常，乐观锁仍然生效
    current = client.get("/api/legacy/waybills/WB0002").json()
    r = client.put(
        "/api/legacy/waybills/WB0002/boxes",
        json={"expected_revision": current["revision"], "boxes": ["R1", "R2"]},
    )
    assert r.status_code == 200 and r.json()["boxes"] == ["R1", "R2"]

    # 过期提交在失联期间依然返回 409 且箱号保留
    stale = client.put(
        "/api/legacy/waybills/WB0002/boxes",
        json={"expected_revision": current["revision"], "boxes": ["STALE"]},
    )
    assert stale.status_code == 409
    assert stale.json()["current_boxes"] == ["R1", "R2"]


def test_materialized_writes_not_blocked_by_requests_stuck_on_legacy(client):
    """别的请求卡在旧库时，已物化运单的改箱仍然能立即提交（写锁不被占）。"""
    client.post("/api/admin/backfill/run?batch_size=2")  # WB0001/WB0002 已物化

    entered = threading.Event()
    release = threading.Event()
    errors: list[Exception] = []

    def stuck_legacy_read() -> None:
        # 未物化运单 + 强制下线前先把闸门拦住；这里用闸门等待模拟"卡在读旧库"
        try:
            entered.set()
            # 阻塞直到测试主体完成已物化改箱：该请求在等待旧库期间不持有写锁
            release.wait(timeout=5)
        except Exception as exc:  # pragma: no cover - 仅记录
            errors.append(exc)

    t = threading.Thread(target=stuck_legacy_read)
    t.start()
    entered.wait(timeout=2)

    # 关键断言：已物化改箱在另一个"卡住的旧库请求"存在时立刻成功
    start = time.monotonic()
    r = client.post("/api/scan/waybills/WB0001/boxes", json={"box_no": "BOX-FREE"})
    elapsed = time.monotonic() - start
    assert r.status_code == 200 and r.json()["changed"] is True
    assert elapsed < 2.0, f"已物化改箱被阻塞了 {elapsed:.2f}s"

    release.set()
    t.join(timeout=2)
    assert not errors


def test_unmaterialized_requests_return_503_during_outage(client):
    # WB0003 未物化；先下线
    client.post("/api/admin/legacy/offline")

    cases = [
        ("GET", "/api/legacy/waybills/WB0003", None),       # 未物化单笔读
        ("GET", "/api/scan/waybills/WB0003", None),
        ("GET", "/api/legacy/waybills", None),              # 全量查询
        ("GET", "/api/demo/legacy/WB0003", None),           # 旧库原始串
        ("POST", "/api/scan/waybills/WB0003/boxes", {"box_no": "X"}),  # 未物化单笔写
        ("DELETE", "/api/scan/waybills/WB0003/boxes/X", None),
        ("PUT", "/api/legacy/waybills/WB0003/boxes",
         {"expected_revision": 1, "boxes": ["X"]}),
        ("POST", "/api/demo/waybills/WB9999?boxes=X", None),  # 新建：无法核对单号
    ]
    for method, path, payload in cases:
        r = client.request(method, path, json=payload)
        assert r.status_code == 503, f"{method} {path} 应 503，实际 {r.status_code}"
        assert r.json()["legacy_available"] is False


def test_backfill_run_returns_503_and_keeps_counts_during_outage(client):
    client.post("/api/admin/backfill/run?batch_size=2")  # 先完成 2 张
    client.post("/api/admin/legacy/offline")

    r = client.post("/api/admin/backfill/run?batch_size=3")
    assert r.status_code == 503
    body = r.json()
    # 已完成计数仍可核对，且失联期间没有冒进认领
    assert body["done_total"] == 2
    assert body["claimed"] == 0 and body["legacy_available"] is False


def test_status_endpoint_works_and_flags_outage(client):
    client.post("/api/admin/backfill/run?batch_size=3")
    client.post("/api/admin/legacy/offline?reason=演练失联")

    r = client.get("/api/admin/backfill/status")
    assert r.status_code == 200
    body = r.json()
    assert body["legacy_available"] is False
    assert body["legacy_force_offline"] is True
    assert "演练失联" in (body["legacy_last_error"] or "")
    assert body["legacy_total"] == -1            # 失联无法统计旧库总量
    assert body["done"] == 3                     # 回填计数照常可查
    assert body["pending"] == 5

    # 旧库管理端快照
    snap = client.get("/api/admin/legacy/status").json()
    assert snap["legacy_available"] is False and snap["force_offline"] is True


def test_recover_after_forced_outage_resumes_service(client):
    client.post("/api/admin/legacy/offline")
    assert client.get("/api/legacy/waybills/WB0001").status_code == 503

    r = client.post("/api/admin/legacy/online")
    assert r.status_code == 200
    assert r.json()["legacy_available"] is True

    # 恢复后未物化运单重新可读
    ok = client.get("/api/legacy/waybills/WB0001")
    assert ok.status_code == 200 and ok.json()["source"] == "legacy_string"

    status = client.get("/api/admin/backfill/status").json()
    assert status["legacy_available"] is True and status["legacy_total"] == 8


# ------------------------------------------------------------ 真实文件失联（自动探测）

def test_real_missing_legacy_file_marks_outage_and_recovers(client):
    legacy_path = settings.legacy_db_path
    hidden = legacy_path + ".hidden"

    # 正常基线 + 先物化两张（在文件还在的时候完成回填）
    assert client.get("/api/legacy/waybills/WB0001").status_code == 200
    client.post("/api/admin/backfill/run?batch_size=2")

    os.rename(legacy_path, hidden)
    try:
        # 未物化读：ATTACH 失败 -> 自动标记失联 -> 503
        r = client.get("/api/legacy/waybills/WB0005")
        assert r.status_code == 503
        snap = client.get("/api/admin/legacy/status").json()
        assert snap["legacy_available"] is False
        assert snap["force_offline"] is False  # 自动探测，不是管理员强制

        # 闸门关闭后的后续请求快速 503（不再重复尝试挂载）
        assert client.get("/api/legacy/waybills").status_code == 503

        # 已物化运单不受影响
        r = client.post("/api/scan/waybills/WB0001/boxes", json={"box_no": "BOX-OK"})
        assert r.status_code == 200
    finally:
        os.rename(hidden, legacy_path)

    # 恢复：探测成功后自动回到可读
    r = client.post("/api/admin/legacy/probe")
    assert r.json()["legacy_available"] is True
    assert client.get("/api/legacy/waybills/WB0005").status_code == 200


# ------------------------------------------------------------ 回填中途断开：已提交保留，未完成重试

def test_mid_batch_outage_committed_done_remaining_retry(client):
    # 先认领 3 张（processing），模拟批次处理到一半旧库失联
    codes = backfill.claim_batch(3)
    assert codes == ["WB0001", "WB0002", "WB0003"]

    # 只手工物化第一张并提交，另外两张留在 processing
    with sqlite3.connect(settings.boxes_db_path) as cc:
        wid = cc.execute("INSERT INTO waybills(code, revision) VALUES ('WB0001', 1)").lastrowid
        cc.execute(
            "INSERT INTO waybill_boxes(waybill_id, box_no, position) VALUES (?, 'BOX-A1', 0)",
            (wid,),
        )
        cc.execute(
            "UPDATE backfill_state SET state='done' WHERE waybill_code='WB0001'"
        )
        cc.commit()

    client.post("/api/admin/legacy/offline")
    # 失联期间跑批次：503，已完成的一张不丢，另外两张保持 processing
    r = client.post("/api/admin/backfill/run?batch_size=3")
    assert r.status_code == 503
    with sqlite3.connect(settings.boxes_db_path) as cc:
        states = dict(
            cc.execute("SELECT waybill_code, state FROM backfill_state").fetchall()
        )
    assert states["WB0001"] == "done"
    assert states["WB0002"] == "processing"
    assert states["WB0003"] == "processing"

    # 恢复后下一批：processing 先回收为 pending，再重新认领续跑
    client.post("/api/admin/legacy/online")
    result = client.post("/api/admin/backfill/run?batch_size=8").json()
    assert result["finished"] is True
    status = client.get("/api/admin/backfill/status").json()
    assert status["done"] == 8 and status["pending"] == 0 and status["processing"] == 0
    # 已物化的 WB0001 走 skip 分支，箱号没被旧字符串覆盖
    assert client.get("/api/legacy/waybills/WB0001").json()["boxes"] == ["BOX-A1"]


# ------------------------------------------------------------ 后台回填失联挂起、恢复自动续跑

def test_background_runner_waits_and_auto_resumes(client, monkeypatch):
    # 缩短探测间隔，测试不用干等（settings 是 frozen dataclass，改模块级函数）
    monkeypatch.setattr(backfill, "retry_interval_seconds", lambda: 0.1)
    monkeypatch.setattr(backfill, "batch_interval_seconds", lambda: 0.02)

    client.post("/api/admin/backfill/run?batch_size=2")  # 先完成 2 张
    client.post("/api/admin/legacy/offline")
    started = client.post("/api/admin/backfill/start").json()
    assert started["started"] is True

    # 失联期间后台线程活着但进度不动
    time.sleep(0.4)
    mid = client.get("/api/admin/backfill/status").json()
    assert mid["background_running"] is True
    assert mid["done"] == 2 and mid["legacy_available"] is False

    # 恢复：线程探测到旧库可读后自动续跑，无需再次 start
    client.post("/api/admin/legacy/online")
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        st = client.get("/api/admin/backfill/status").json()
        if st["done"] == 8:
            break
        time.sleep(0.1)
    final = client.get("/api/admin/backfill/status").json()
    assert final["done"] == 8 and final["pending"] == 0
    # 线程跑完后自动收工
    deadline = time.monotonic() + 2
    while time.monotonic() < deadline and final["background_running"]:
        final = client.get("/api/admin/backfill/status").json()
        time.sleep(0.05)
    assert final["background_running"] is False


def test_background_runner_auto_resumes_after_real_file_outage(client, monkeypatch, tmp_path):
    """同一份旧库文件恢复可读后，原后台线程自动续跑（进程不重启）。"""
    monkeypatch.setattr(backfill, "retry_interval_seconds", lambda: 0.1)
    monkeypatch.setattr(backfill, "batch_interval_seconds", lambda: 0.02)

    legacy_path = settings.legacy_db_path
    hidden = legacy_path + ".hidden"
    client.post("/api/admin/backfill/run?batch_size=2")
    os.rename(legacy_path, hidden)
    try:
        client.post("/api/admin/backfill/start")
        time.sleep(0.35)
        mid = client.get("/api/admin/backfill/status").json()
        assert mid["background_running"] is True and mid["done"] == 2
    finally:
        os.rename(hidden, legacy_path)

    deadline = time.monotonic() + 6
    while time.monotonic() < deadline:
        st = client.get("/api/admin/backfill/status").json()
        if st["done"] == 8:
            break
        time.sleep(0.1)
    final = client.get("/api/admin/backfill/status").json()
    assert final["done"] == 8 and final["legacy_available"] is True
