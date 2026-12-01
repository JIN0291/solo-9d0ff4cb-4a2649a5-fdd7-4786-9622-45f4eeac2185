"""端到端冒烟自测（独立临时数据目录，跑完即弃）。

覆盖需求中的硬场景：
  A. 分批回填 + 两端同修订同箱号
  B. 回填与改箱交错：改箱不等整批、已删箱号不被回填写回
  C. 旧端过期提交：409、当前箱号保留、拿新修订号重试成功
  D. 重启续跑：processing 回收、进度不丢
  E. 后台回填线程与在线改箱并发不冲突
  F. 旧库失联：已物化运单照常查/改，必须读旧库的请求统一 503，进度仍可查并标失联
  G. 回填中途断开：已提交算完成、未完成留 processing；恢复后自动续跑

用法： PYTHONPATH=.pydeps python3 scripts/smoke_test.py
"""
from __future__ import annotations

import os
import sqlite3
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEPS = os.path.join(ROOT, ".pydeps")
for p in (DEPS, ROOT):
    if os.path.isdir(p) and p not in sys.path:
        sys.path.insert(0, p)

PASS, FAIL = "PASS", "FAIL"
results: list[tuple[str, str, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    results.append((PASS if cond else FAIL, name, detail))
    print(f"[{PASS if cond else FAIL}] {name}" + (f" -- {detail}" if detail else ""))
    if not cond:
        raise AssertionError(f"{name}: {detail}")


def main() -> int:
    tmp = tempfile.mkdtemp(prefix="waybill-smoke-")
    legacy_path = os.path.join(tmp, "legacy.db")
    boxes_path = os.path.join(tmp, "boxes.db")

    # ---- 播种旧库样例（含空串、空白、重复） ----
    sample = [
        ("WB0001", "BOX-A1,BOX-A2,BOX-A3", 1),
        ("WB0002", " BOX-B1 ,BOX-B2,BOX-B3", 2),
        ("WB0003", "", 1),
        ("WB0004", "BOX-D1,BOX-D1,BOX-D2", 1),
        ("WB0005", "BOX-E1,BOX-E2,BOX-E3,BOX-E4,BOX-E5", 3),
        ("WB0006", "BOX-F1,BOX-F2", 1),
    ]
    conn = sqlite3.connect(legacy_path)
    conn.execute(
        "CREATE TABLE legacy_waybills (code TEXT PRIMARY KEY, boxes_csv TEXT, revision INTEGER)"
    )
    conn.executemany("INSERT INTO legacy_waybills VALUES (?,?,?)", sample)
    conn.commit()
    conn.close()

    os.environ["LEGACY_DB_PATH"] = legacy_path
    os.environ["BOXES_DB_PATH"] = boxes_path
    os.environ["BACKFILL_BATCH_SIZE"] = "2"
    os.environ["BACKFILL_INTERVAL"] = "0.05"

    from fastapi.testclient import TestClient

    from app.config import settings
    from app.main import app
    from app.database import init_db
    from app import backfill

    # 环境变量在 settings 实例化前已就绪（本进程首次导入）
    check("配置指向临时库", settings.legacy_db_path == legacy_path)

    with TestClient(app) as c:
        # ---- A. 迁移前读视图 + 分批回填 ----
        v = c.get("/api/legacy/waybills/WB0001").json()
        check("A1 迁移前读旧字符串", v["source"] == "legacy_string" and v["boxes"] == ["BOX-A1", "BOX-A2", "BOX-A3"])
        check("A2 空串与重复箱号处理",
              c.get("/api/legacy/waybills/WB0003").json()["boxes"] == []
              and c.get("/api/legacy/waybills/WB0004").json()["boxes"] == ["BOX-D1", "BOX-D2"])

        b = c.post("/api/admin/backfill/run?batch_size=2").json()
        check("A3 首批认领2张", b["claimed"] == 2 and b["materialized"] == 2, str(b["processed_codes"]))

        lv = c.get("/api/legacy/waybills/WB0001").json()
        sv = c.get("/api/scan/waybills/WB0001").json()
        check("A4 两端同修订同箱号", lv == sv and lv["revision"] == 1 and lv["source"] == "detail")

        # ---- B. 回填与改箱交错 ----
        # WB0005 仍 pending，扫描端先删后增（即时物化），不等任何批次结束
        c.delete("/api/scan/waybills/WB0005/boxes/BOX-E3")
        c.post("/api/scan/waybills/WB0005/boxes", json={"box_no": "BOX-E9"})
        w5 = c.get("/api/scan/waybills/WB0005").json()
        check("B1 改箱即时生效（不等整批）",
              w5["boxes"] == ["BOX-E1", "BOX-E2", "BOX-E4", "BOX-E5", "BOX-E9"] and w5["revision"] == 5)

        c.post("/api/admin/backfill/run?batch_size=10")
        w5b = c.get("/api/scan/waybills/WB0005").json()
        check("B2 回填后已删箱号不复活",
              "BOX-E3" not in w5b["boxes"] and "BOX-E9" in w5b["boxes"] and w5b["revision"] == 5)
        st = c.get("/api/admin/backfill/status").json()
        check("B3 全部回填完成", st["done"] == 6 and st["pending"] == 0, str(st))

        # ---- C. 过期提交 ----
        first = c.get("/api/legacy/waybills/WB0002").json()
        c.post("/api/scan/waybills/WB0002/boxes", json={"box_no": "BOX-LATE"})
        r = c.put("/api/legacy/waybills/WB0002/boxes",
                  json={"expected_revision": first["revision"], "boxes": ["STALE"]})
        check("C1 过期提交返回409", r.status_code == 409, str(r.json()))
        body = r.json()
        check("C2 409带回当前修订号与当前箱号",
              body["current_revision"] == 3 and "BOX-LATE" in body["current_boxes"]
              and "STALE" not in body["current_boxes"])
        now = c.get("/api/legacy/waybills/WB0002").json()
        check("C3 当前箱号原样保留", now["revision"] == 3 and "STALE" not in now["boxes"])
        r2 = c.put("/api/legacy/waybills/WB0002/boxes",
                   json={"expected_revision": now["revision"], "boxes": ["FINAL-1", "FINAL-2"]})
        check("C4 新修订号重试成功",
              r2.status_code == 200 and r2.json()["boxes"] == ["FINAL-1", "FINAL-2"]
              and r2.json()["revision"] == 4)

        # ---- D. 重启续跑 ----
        # 造一个全新的部分回填现场：新库只回填 3 张，并把一张置 processing 模拟崩溃
        boxes2 = os.path.join(tmp, "boxes2.db")
        os.environ["BOXES_DB_PATH"] = boxes2
        object.__setattr__(settings, "boxes_db_path", boxes2)
        init_db()
        backfill.seed_pending()
        c.post("/api/admin/backfill/run?batch_size=3")
        with sqlite3.connect(boxes2) as cc:
            cc.execute("UPDATE backfill_state SET state='processing' WHERE waybill_code='WB0004'")
            cc.commit()
        # 模拟进程重启：再跑一次 init_db
        init_db()
        with sqlite3.connect(boxes2) as cc:
            state = cc.execute(
                "SELECT state FROM backfill_state WHERE waybill_code='WB0004'"
            ).fetchone()[0]
        check("D1 残留processing回收为pending", state == "pending")
        rest = c.post("/api/admin/backfill/run?batch_size=10").json()
        check("D2 重启后续跑完成", rest["finished"] and rest["done_total"] == 6, str(rest))
        check("D3 明细与旧端视图一致",
              c.get("/api/legacy/waybills/WB0004").json()["boxes"] == ["BOX-D1", "BOX-D2"])

        # ---- E. 后台线程并发（新数据目录重新演示） ----
        boxes3 = os.path.join(tmp, "boxes3.db")
        os.environ["BOXES_DB_PATH"] = boxes3
        object.__setattr__(settings, "boxes_db_path", boxes3)
        init_db()
        backfill.seed_pending()
        started = c.post("/api/admin/backfill/start").json()
        check("E1 后台回填启动", started["started"] is True)
        # 回填进行中不断发起在线改箱
        for i in range(10):
            c.post("/api/scan/waybills/WB0006/boxes", json={"box_no": f"BOX-LIVE-{i}"})
        c.post("/api/admin/backfill/stop")
        mid_st = c.get("/api/admin/backfill/status").json()
        # stop 是可中断的：剩余 pending 不丢，手动补跑即可续完
        c.post("/api/admin/backfill/run?batch_size=10")
        final_st = c.get("/api/admin/backfill/status").json()
        w6 = c.get("/api/scan/waybills/WB0006").json()
        check("E2 并发无冲突，停止后可续跑且在线箱号全在",
              final_st["done"] == 6 and final_st["pending"] == 0
              and all(f"BOX-LIVE-{i}" in w6["boxes"] for i in range(10)),
              f"mid={mid_st}, final={final_st}, w6_rev={w6['revision']}")

        # ---- F. 旧库失联：已物化照常、依赖旧库的请求 503、进度可查 ----
        # 新数据目录，先回填一半再制造失联
        boxes4 = os.path.join(tmp, "boxes4.db")
        os.environ["BOXES_DB_PATH"] = boxes4
        object.__setattr__(settings, "boxes_db_path", boxes4)
        init_db()
        backfill.seed_pending()
        c.post("/api/admin/backfill/run?batch_size=2")  # WB0001/WB0002 已物化
        c.post("/api/admin/legacy/offline?reason=冒烟模拟失联")

        # F1 已物化运单：两端读 + 扫描端增删 + 旧端整单换箱全部正常
        rv = c.get("/api/legacy/waybills/WB0001").json()
        check("F1 失联时已物化运单仍可查", rv["source"] == "detail" and rv["boxes"] == ["BOX-A1", "BOX-A2", "BOX-A3"])
        r = c.post("/api/scan/waybills/WB0001/boxes", json={"box_no": "BOX-OUTAGE"})
        check("F2 失联时已物化运单扫描端改箱成功", r.status_code == 200 and r.json()["changed"] is True)
        cur = c.get("/api/scan/waybills/WB0002").json()
        r = c.put("/api/legacy/waybills/WB0002/boxes",
                  json={"expected_revision": cur["revision"], "boxes": ["OUT-1"]})
        check("F3 失联时已物化运单旧端换箱成功", r.status_code == 200 and r.json()["boxes"] == ["OUT-1"])

        # F2 必须读旧库的请求全部 503
        must_503 = [
            ("GET", "/api/legacy/waybills/WB0003", None),                 # 未物化单笔读
            ("GET", "/api/legacy/waybills", None),                        # 全量查询
            ("POST", "/api/scan/waybills/WB0003/boxes", {"box_no": "X"}),  # 未物化单笔写
            ("PUT", "/api/legacy/waybills/WB0003/boxes",
             {"expected_revision": 1, "boxes": ["X"]}),
            ("POST", "/api/demo/waybills/WB9999?boxes=X", None),          # 新建无法核对单号
        ]
        all_503 = all(c.request(m, p, json=body).status_code == 503 for m, p, body in must_503)
        check("F4 失联时依赖旧库的请求统一 503", all_503)

        # F3 进度仍可查且标出失联
        st = c.get("/api/admin/backfill/status").json()
        check("F5 失联时进度接口仍返回计数并标记失联",
              st["done"] == 2 and st["legacy_available"] is False and st["legacy_total"] == -1, str(st))
        r = c.post("/api/admin/backfill/run?batch_size=3")
        check("F6 失联时回填批次返回 503 且不认领",
              r.status_code == 503 and r.json()["claimed"] == 0 and r.json()["done_total"] == 2)

        # ---- G. 中途断开已提交保留、恢复后后台自动续跑 ----
        # 认领 3 张，只完成 1 张，另两张停在 processing 模拟批次中途断开
        codes = backfill.claim_batch(3)
        with sqlite3.connect(boxes4) as cc:
            wid = cc.execute("INSERT INTO waybills(code, revision) VALUES ('WB0003', 1)").lastrowid
            cc.execute("INSERT INTO waybill_boxes(waybill_id, box_no, position) VALUES (?, 'C1', 0)", (wid,))
            cc.execute("UPDATE backfill_state SET state='done' WHERE waybill_code='WB0003'")
            cc.commit()
        left = [x for x in codes if x != "WB0003"]
        with sqlite3.connect(boxes4) as cc:
            held = [r[0] for r in cc.execute(
                "SELECT waybill_code FROM backfill_state WHERE state='processing'").fetchall()]
        check("G1 中途断开：未完成单停在 processing", sorted(held) == sorted(left), str(held))

        # 恢复并启动后台线程，自动回收 processing 并续跑完全部
        c.post("/api/admin/legacy/online")
        backfill.retry_interval_seconds = lambda: 0.05  # type: ignore[attr-defined]
        backfill.batch_interval_seconds = lambda: 0.01  # type: ignore[attr-defined]
        c.post("/api/admin/backfill/start")
        deadline = time.time() + 8
        final_st = c.get("/api/admin/backfill/status").json()
        while time.time() < deadline and final_st["done"] != 6:
            time.sleep(0.1)
            final_st = c.get("/api/admin/backfill/status").json()
        check("G2 恢复后后台自动续跑完成",
              final_st["done"] == 6 and final_st["pending"] == 0
              and final_st["processing"] == 0 and final_st["legacy_available"] is True,
              str(final_st))
        check("G3 断开前已提交的明细没有被覆盖",
              c.get("/api/legacy/waybills/WB0003").json()["boxes"] == ["C1"])
        check("G4 失联期间在线改箱在恢复后仍然保留",
              "BOX-OUTAGE" in c.get("/api/legacy/waybills/WB0001").json()["boxes"])

    n_fail = sum(1 for r in results if r[0] == FAIL)
    print(f"\n冒烟自测结束: {len(results) - n_fail}/{len(results)} 通过"
          + (f"，失败 {n_fail}" if n_fail else "，全部通过"))
    return 1 if n_fail else 0


if __name__ == "__main__":
    raise SystemExit(main())
