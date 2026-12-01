"""FastAPI 入口：旧端、扫描端、回填管理端三组读写入口。"""
from __future__ import annotations

from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse

from . import backfill, services
from .database import init_db, probe_legacy
from .legacy import LegacyUnavailable, monitor
from .models import (
    BackfillBatchResult,
    BackfillStatus,
    BoxOperation,
    LegacyHealth,
    LegacyReplaceRequest,
    LegacyWaybillPayload,
    ScanResult,
    WaybillView,
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    # 启动时旧库可能还没挂载回来：不阻断启动，后台回填线程会持续探测并自动续跑
    try:
        backfill.seed_pending()
    except LegacyUnavailable:
        pass
    yield
    backfill.stop_runner()


app = FastAPI(
    title="运单箱号迁移服务",
    description=(
        "旧库逗号分隔箱号串 → SQLite 明细行。\n\n"
        "- 旧端：整单读 / 凭修订号整单换箱（乐观锁，过期退回并保留当前箱号）\n"
        "- 扫描端：逐箱增删\n"
        "- 管理端：分批回填，可与在线改箱交错，重启续跑\n"
        "- 旧库失联容错：已物化运单不依赖旧库照常读写；必须读旧库的请求快速返回 503；\n"
        "  回填进度仍可查询，旧库恢复后后台回填自动续跑"
    ),
    version="1.1.0",
    lifespan=lifespan,
)


@app.exception_handler(LegacyUnavailable)
async def legacy_unavailable_handler(request: Request, exc: LegacyUnavailable) -> JSONResponse:
    """所有"必须读旧库而旧库失联"的请求统一 503。"""
    return JSONResponse(
        status_code=503,
        content={
            "detail": f"旧库当前不可读，请求依赖旧库无法完成: {exc.reason}",
            "legacy_available": False,
            "backfill_status_hint": "/api/admin/backfill/status",
        },
    )


def _not_found(code: str) -> HTTPException:
    return HTTPException(status_code=404, detail=f"运单不存在: {code}")


# ---------------------------------------------------------------- 旧端

@app.get(
    "/api/legacy/waybills/{code}",
    response_model=WaybillView,
    summary="旧端：读取运单当前箱号与修订号（已物化运单旧库失联仍可读）",
    tags=["旧端（整单）"],
)
def legacy_get_waybill(code: str) -> dict:
    try:
        return services.get_waybill(code)
    except services.WaybillNotFound:
        raise _not_found(code)


@app.get(
    "/api/legacy/waybills",
    response_model=list[WaybillView],
    summary="旧端：列出全部运单（必须读旧库，失联返回 503）",
    tags=["旧端（整单）"],
)
def legacy_list_waybills() -> list[dict]:
    return services.list_waybills()


@app.put(
    "/api/legacy/waybills/{code}/boxes",
    response_model=WaybillView,
    summary="旧端：凭修订号整单换箱（修订号过期返回 409，当前箱号保留；已物化单失联也可提交）",
    tags=["旧端（整单）"],
)
def legacy_replace_boxes(code: str, payload: LegacyReplaceRequest) -> dict:
    try:
        return services.replace_boxes(code, payload.expected_revision, payload.boxes)
    except services.WaybillNotFound:
        raise _not_found(code)
    except services.StaleRevision as exc:
        return JSONResponse(
            status_code=409,
            content={
                "detail": "修订号已过期，请重新读取最新修订号后再提交",
                "code": exc.code,
                "submitted_revision": exc.expected,
                "current_revision": exc.current,
                "current_boxes": exc.current_boxes,
            },
        )


# ---------------------------------------------------------------- 扫描端

@app.get(
    "/api/scan/waybills/{code}",
    response_model=WaybillView,
    summary="扫描端：读取运单箱号（与旧端同一读视图；已物化单失联仍可读）",
    tags=["扫描端（逐箱）"],
)
def scan_get_waybill(code: str) -> dict:
    try:
        return services.get_waybill(code)
    except services.WaybillNotFound:
        raise _not_found(code)


@app.post(
    "/api/scan/waybills/{code}/boxes",
    response_model=ScanResult,
    summary="扫描端：逐箱加入（已存在则幂等，不推进修订号；已物化单失联也可提交）",
    tags=["扫描端（逐箱）"],
)
def scan_add_box(code: str, op: BoxOperation) -> dict:
    try:
        return services.add_box(code, op.box_no)
    except services.WaybillNotFound:
        raise _not_found(code)


@app.delete(
    "/api/scan/waybills/{code}/boxes/{box_no}",
    response_model=ScanResult,
    summary="扫描端：逐箱移除（不存在则幂等，不推进修订号；已物化单失联也可提交）",
    tags=["扫描端（逐箱）"],
)
def scan_remove_box(code: str, box_no: str) -> dict:
    try:
        return services.remove_box(code, box_no)
    except services.WaybillNotFound:
        raise _not_found(code)


# ---------------------------------------------------------------- 回填管理端

@app.post(
    "/api/admin/backfill/run",
    response_model=BackfillBatchResult,
    summary="同步跑一批回填（旧库失联时 503；已提交的单保持 done，未完成留待重试）",
    tags=["回填管理"],
)
def admin_run_batch(batch_size: int = Query(3, ge=1, le=500)) -> dict:
    try:
        return backfill.run_batch(batch_size)
    except LegacyUnavailable as exc:
        # 503 同时带回当前进度计数，调用方可核对已完成量
        return JSONResponse(
            status_code=503,
            content={**backfill.empty_batch_result(), "detail": exc.reason},
        )


@app.post(
    "/api/admin/backfill/start",
    summary="启动后台自动回填（分批循环直到完成；失联时挂起探测，恢复自动续跑）",
    tags=["回填管理"],
)
def admin_start_backfill() -> dict:
    started = backfill.start_runner()
    return {"started": started, "running": backfill.runner_is_running()}


@app.post(
    "/api/admin/backfill/stop",
    summary="停止后台自动回填（已处理批次不回滚，重启/再次 start 可继续）",
    tags=["回填管理"],
)
def admin_stop_backfill() -> dict:
    stopped = backfill.stop_runner()
    return {"stopped": stopped, "running": backfill.runner_is_running()}


@app.get(
    "/api/admin/backfill/status",
    response_model=BackfillStatus,
    summary="回填进度（含旧库失联标记；旧库失联时仍可查，legacy_total 为 -1）",
    tags=["回填管理"],
)
def admin_backfill_status() -> dict:
    return backfill.get_status()


@app.post(
    "/api/admin/backfill/retry-failed",
    summary="把失败运单重新置为待处理",
    tags=["回填管理"],
)
def admin_retry_failed() -> dict:
    n = backfill.retry_failed()
    return {"reset": n}


# ------------------------------------------------------- 旧库失联管理端

@app.get(
    "/api/admin/legacy/status",
    response_model=LegacyHealth,
    summary="旧库可用性快照（自动探测状态 + 管理员强制开关 + 最近故障原因）",
    tags=["旧库失联管理"],
)
def admin_legacy_status() -> dict:
    return monitor.snapshot()


@app.post(
    "/api/admin/legacy/offline",
    response_model=LegacyHealth,
    summary="模拟/宣告旧库失联：关闭闸门，之后必须读旧库的请求快速 503",
    tags=["旧库失联管理"],
)
def admin_legacy_offline(reason: str = Query("管理员强制下线", max_length=300)) -> dict:
    monitor.force_offline(reason)
    return monitor.snapshot()


@app.post(
    "/api/admin/legacy/online",
    response_model=LegacyHealth,
    summary="解除强制下线并真实探测一次旧库（探测成功才标记可读）",
    tags=["旧库失联管理"],
)
def admin_legacy_online() -> dict:
    monitor.force_online()
    probe_legacy()
    return monitor.snapshot()


@app.post(
    "/api/admin/legacy/probe",
    response_model=LegacyHealth,
    summary="立即探测一次旧库可读性（不改变强制下线状态；真实失联会自动标记）",
    tags=["旧库失联管理"],
)
def admin_legacy_probe() -> dict:
    if not monitor.snapshot()["force_offline"]:
        probe_legacy()
    return monitor.snapshot()


# ---------------------------------------------------------------- 演示辅助

@app.post(
    "/api/demo/waybills/{code}",
    response_model=WaybillView,
    summary="演示：新建一张以明细为准的运单（需核对旧库单号，失联返回 503）",
    tags=["演示辅助"],
)
def demo_create_waybill(code: str, boxes: list[str] = Query(default_factory=list)) -> dict:
    try:
        cleaned: list[str] = []
        for b in boxes:
            b = b.strip()
            if not b:
                raise HTTPException(status_code=422, detail="箱号不能为空")
            if "," in b:
                raise HTTPException(status_code=422, detail="单个箱号不能包含逗号")
            cleaned.append(b)
        if len(set(cleaned)) != len(cleaned):
            raise HTTPException(status_code=422, detail="箱号列表存在重复项")
        return services.create_waybill(code, cleaned)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))


@app.get(
    "/api/demo/legacy/{code}",
    response_model=LegacyWaybillPayload,
    summary="演示：查看旧库原始逗号串（失联返回 503）",
    tags=["演示辅助"],
)
def demo_legacy_raw(code: str) -> dict:
    try:
        return services.get_legacy_raw(code)
    except services.WaybillNotFound:
        raise _not_found(code)


@app.get("/health", tags=["演示辅助"])
def health() -> dict:
    return {"status": "ok", "legacy_available": monitor.is_gate_open()}
