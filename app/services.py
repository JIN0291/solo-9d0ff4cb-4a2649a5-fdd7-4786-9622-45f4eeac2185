"""业务逻辑层：统一读视图、物化（迁移）、整单换箱、逐箱增删。

一致性约定：
  * 所有写路径先拿 ``write_lock`` 再 ``BEGIN IMMEDIATE``；
  * 物化（materialize）是把旧字符串变成明细行的唯一入口，回填与在线接口共用；
  * 任何真实变更都让 revision + 1，无变化（幂等增删）不动修订号。

失联约定：
  * 已物化（新库明细已存在）的运单，读视图与改箱只开主库连接、不 ATTACH 旧库，
    因此旧库失联甚至挂载超时时，已迁单照常查询、照常提交改箱；
  * 只有未物化运单与全量/新建这类无法在新库单独核对的请求才需要旧库，
    旧库不可读时抛 :class:`LegacyUnavailable`，由路由层统一返回 503。
"""
from __future__ import annotations

import sqlite3

from .database import get_conn, transaction, write_lock
from .legacy import LegacyUnavailable, monitor


class WaybillNotFound(Exception):
    def __init__(self, code: str):
        self.code = code
        super().__init__(f"运单不存在: {code}")


class StaleRevision(Exception):
    """旧端携带的修订号已过期。"""

    def __init__(self, code: str, expected: int, current: int, current_boxes: list[str]):
        self.code = code
        self.expected = expected
        self.current = current
        self.current_boxes = current_boxes
        super().__init__(f"运单 {code} 修订号过期: 提交={expected}, 当前={current}")


def _validate_code(code: str) -> str:
    code = (code or "").strip()
    if not code:
        raise ValueError("运单号不能为空")
    if "," in code or len(code) > 64:
        raise ValueError("运单号非法")
    return code


def parse_legacy_boxes(csv_text: str | None) -> list[str]:
    """旧库逗号串 -> 去空白、去空项、保序去重后的箱号列表。"""
    if not csv_text:
        return []
    seen: set[str] = set()
    result: list[str] = []
    for raw in csv_text.split(","):
        box = raw.strip()
        if box and box not in seen:
            seen.add(box)
            result.append(box)
    return result


# ------------------------------------------------------------ 旧库访问（统一故障转换）

def _legacy_row(conn: sqlite3.Connection, code: str) -> sqlite3.Row | None:
    try:
        return conn.execute(
            "SELECT code, boxes_csv, revision FROM legacy.legacy_waybills WHERE code = ?",
            (code,),
        ).fetchone()
    except sqlite3.Error as exc:
        monitor.mark_error(exc)
        raise LegacyUnavailable(f"查询旧库失败: {exc}") from exc


def _legacy_all_rows(conn: sqlite3.Connection) -> list[sqlite3.Row]:
    try:
        return conn.execute(
            "SELECT code, boxes_csv, revision FROM legacy.legacy_waybills ORDER BY code"
        ).fetchall()
    except sqlite3.Error as exc:
        monitor.mark_error(exc)
        raise LegacyUnavailable(f"查询旧库失败: {exc}") from exc


def _detail_row(conn: sqlite3.Connection, code: str) -> sqlite3.Row | None:
    return conn.execute(
        "SELECT id, code, revision FROM waybills WHERE code = ?", (code,)
    ).fetchone()


def _detail_boxes(conn: sqlite3.Connection, waybill_id: int) -> list[str]:
    return [
        r["box_no"]
        for r in conn.execute(
            "SELECT box_no FROM waybill_boxes WHERE waybill_id = ? ORDER BY position",
            (waybill_id,),
        ).fetchall()
    ]


def _upsert_state_done(conn: sqlite3.Connection, code: str) -> None:
    conn.execute(
        "INSERT INTO backfill_state(waybill_code, state, updated_at) "
        "VALUES (?, 'done', datetime('now')) "
        "ON CONFLICT(waybill_code) DO UPDATE SET state='done', error=NULL, "
        "updated_at=datetime('now')",
        (code,),
    )


def materialize_locked(conn: sqlite3.Connection, code: str) -> bool:
    """在已持锁、已开事务的连接上把运单物化为明细行。

    返回 True 表示本次新物化；False 表示明细已存在（在线改箱抢先物化、或重复回填）。
    已存在时绝不重写明细——这是"回填不能把已移除箱号写回来"的关键保证。
    调用方必须保证该连接已 ATTACH 旧库（未物化运单本来就依赖旧库）。
    """
    existing = _detail_row(conn, code)
    if existing is not None:
        # 明细为准：只补登回填状态，箱号一个都不动
        _upsert_state_done(conn, code)
        return False

    legacy = _legacy_row(conn, code)
    if legacy is None:
        raise WaybillNotFound(code)

    boxes = parse_legacy_boxes(legacy["boxes_csv"])
    cur = conn.execute(
        "INSERT INTO waybills(code, revision) VALUES (?, ?)",
        (code, int(legacy["revision"])),
    )
    waybill_id = cur.lastrowid
    conn.executemany(
        "INSERT INTO waybill_boxes(waybill_id, box_no, position) VALUES (?, ?, ?)",
        [(waybill_id, box, idx) for idx, box in enumerate(boxes)],
    )
    _upsert_state_done(conn, code)
    return True


def _detail_view(conn: sqlite3.Connection, code: str, detail: sqlite3.Row) -> dict:
    return {
        "code": code,
        "revision": int(detail["revision"]),
        "boxes": _detail_boxes(conn, detail["id"]),
        "backfilled": True,
        "source": "detail",
    }


def _legacy_view(conn: sqlite3.Connection, code: str) -> dict:
    legacy = _legacy_row(conn, code)
    if legacy is None:
        raise WaybillNotFound(code)
    return {
        "code": code,
        "revision": int(legacy["revision"]),
        "boxes": parse_legacy_boxes(legacy["boxes_csv"]),
        "backfilled": False,
        "source": "legacy_string",
    }


def _view_from_conn(conn: sqlite3.Connection, code: str) -> dict:
    """同一连接上的读视图（调用方负责按需 ATTACH）。"""
    detail = _detail_row(conn, code)
    if detail is not None:
        return _detail_view(conn, code, detail)
    return _legacy_view(conn, code)


def get_waybill(code: str) -> dict:
    """统一读视图：两端在同一修订下必然查到同一组箱号。

    已物化运单只查新库，旧库失联也能读；未物化运单才回退旧库，失联时 503。
    """
    code = _validate_code(code)
    # 快速路径：纯主库连接，不触碰旧库
    with get_conn(with_legacy=False) as conn:
        detail = _detail_row(conn, code)
        if detail is not None:
            return _detail_view(conn, code, detail)
    # 慢路径：新库没有明细，必须核对旧库（ATTACH 失败即 503）
    with get_conn(with_legacy=True) as conn:
        return _legacy_view(conn, code)


def list_waybills() -> list[dict]:
    """全量查询必须读旧库（未物化运单只存在于旧库），失联时整体 503。"""
    with get_conn(with_legacy=True) as conn:
        views: dict[str, dict] = {}
        for row in _legacy_all_rows(conn):
            code = row["code"]
            views[code] = {
                "code": code,
                "revision": int(row["revision"]),
                "boxes": parse_legacy_boxes(row["boxes_csv"]),
                "backfilled": False,
                "source": "legacy_string",
            }
        # 新库明细（含旧库已不存在、只在演示接口新建的运单）覆盖为明细视图
        for detail in conn.execute("SELECT id, code, revision FROM waybills").fetchall():
            views[detail["code"]] = _detail_view(conn, detail["code"], detail)
        return [views[c] for c in sorted(views)]


def _detail_exists(code: str) -> bool:
    """纯主库探测：该运单是否已物化。不 ATTACH 旧库、不拿写锁。"""
    with get_conn(with_legacy=False) as conn:
        return _detail_row(conn, code) is not None


def replace_boxes(code: str, expected_revision: int, boxes: list[str]) -> dict:
    """旧端整单换箱：乐观锁校验修订号，过期则整体回滚、当前箱号原样保留。

    已物化运单全程不碰旧库，旧库失联/卡住时改箱照常提交。
    """
    code = _validate_code(code)
    with_legacy = not _detail_exists(code)
    # 连接在写锁之外获取：未物化运单若在 ATTACH 处卡住/失败，不会占着写锁，
    # 其他线程对已物化运单的改箱不受任何影响。
    with get_conn(with_legacy=with_legacy) as conn, write_lock, transaction(conn):
        materialize_locked(conn, code)
        row = _detail_row(conn, code)
        current_boxes = _detail_boxes(conn, row["id"])
        if int(row["revision"]) != expected_revision:
            # 抛异常触发 ROLLBACK：本事务内的物化（若有）也一并回滚，
            # 保证过期提交不会留下任何副作用
            raise StaleRevision(code, expected_revision, int(row["revision"]), current_boxes)
        conn.execute("DELETE FROM waybill_boxes WHERE waybill_id = ?", (row["id"],))
        conn.executemany(
            "INSERT INTO waybill_boxes(waybill_id, box_no, position) VALUES (?, ?, ?)",
            [(row["id"], box, idx) for idx, box in enumerate(boxes)],
        )
        conn.execute(
            "UPDATE waybills SET revision = revision + 1 WHERE id = ?", (row["id"],)
        )
        view = _view_from_conn(conn, code)
    return view


def _mutate_box(code: str, box_no: str, action: str) -> dict:
    """扫描端逐箱增删的共同实现；幂等，无实际变更时不推进修订号。"""
    code = _validate_code(code)
    with_legacy = not _detail_exists(code)
    with get_conn(with_legacy=with_legacy) as conn, write_lock, transaction(conn):
        materialize_locked(conn, code)
        row = _detail_row(conn, code)
        existing = set(_detail_boxes(conn, row["id"]))
        changed = False
        if action == "add":
            if box_no not in existing:
                # 用 MAX(position)+1 而不是列表长度：中间箱号被删后，
                # 长度会与历史 position 碰撞唯一约束
                next_pos = conn.execute(
                    "SELECT COALESCE(MAX(position) + 1, 0) FROM waybill_boxes "
                    "WHERE waybill_id = ?",
                    (row["id"],),
                ).fetchone()[0]
                conn.execute(
                    "INSERT INTO waybill_boxes(waybill_id, box_no, position) "
                    "VALUES (?, ?, ?)",
                    (row["id"], box_no, next_pos),
                )
                changed = True
        else:  # remove
            if box_no in existing:
                conn.execute(
                    "DELETE FROM waybill_boxes WHERE waybill_id = ? AND box_no = ?",
                    (row["id"], box_no),
                )
                changed = True
        if changed:
            conn.execute(
                "UPDATE waybills SET revision = revision + 1 WHERE id = ?", (row["id"],)
            )
        view = _view_from_conn(conn, code)
    return {"waybill": view, "changed": changed, "action": action}


def add_box(code: str, box_no: str) -> dict:
    return _mutate_box(code, box_no, "add")


def remove_box(code: str, box_no: str) -> dict:
    return _mutate_box(code, box_no, "remove")


def create_waybill(code: str, boxes: list[str]) -> dict:
    """演示用：直接登记一张以明细为准的运单。

    必须核对旧库确认单号不与旧运单重名，旧库不可读时无法核对，按约定返回 503。
    """
    code = _validate_code(code)
    with get_conn(with_legacy=True) as conn, write_lock, transaction(conn):
        if _detail_row(conn, code) is not None or _legacy_row(conn, code) is not None:
            raise ValueError(f"运单已存在: {code}")
        cur = conn.execute(
            "INSERT INTO waybills(code, revision) VALUES (?, 1)", (code,)
        )
        waybill_id = cur.lastrowid
        conn.executemany(
            "INSERT INTO waybill_boxes(waybill_id, box_no, position) VALUES (?, ?, ?)",
            [(waybill_id, box, idx) for idx, box in enumerate(boxes)],
        )
        _upsert_state_done(conn, code)
        view = _view_from_conn(conn, code)
    return view


def get_legacy_raw(code: str) -> dict:
    """直接读旧库原始串：旧库不可读即 503。"""
    code = _validate_code(code)
    with get_conn(with_legacy=True) as conn:
        row = _legacy_row(conn, code)
        if row is None:
            raise WaybillNotFound(code)
        return {"code": row["code"], "boxes_csv": row["boxes_csv"], "revision": row["revision"]}
