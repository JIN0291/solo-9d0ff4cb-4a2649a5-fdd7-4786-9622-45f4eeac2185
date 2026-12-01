"""旧库（legacy.db）可用性管理。

旧库在发货途中可能临时失联（文件被卸载、网络盘抖动、被运维置为只读维护等）。
本模块提供两类状态：

  * **自动探测状态** ``available``：每次 ATTACH / 查询旧库出错时自动置为不可用，
    下一次成功探测自动恢复；
  * **管理员强制开关** ``force_offline``：用于演示与运维割接，优先级高于自动状态，
    强制下线后只有管理员手动恢复才会重新尝试读旧库。

闸门 ``is_gate_open`` 关闭时，所有"必须读旧库"的请求在打开连接前就快速失败（503），
不必等待文件系统超时；而已物化运单的请求根本不会走到这道闸门。
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass


class LegacyUnavailable(Exception):
    """旧库当前不可读，而当前请求必须依赖旧库才能完成。"""

    def __init__(self, reason: str = "旧库失联"):
        self.reason = reason
        super().__init__(f"旧库当前不可读: {reason}")


@dataclass
class _State:
    available: bool = True
    force_offline: bool = False
    last_error: str | None = None
    updated_at: str = ""


class LegacyMonitor:
    """进程内单例，记录旧库最近一次探测结果与管理员开关。"""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._state = _State(updated_at=_now())

    # ------------------------------------------------------------ 状态读取
    def snapshot(self) -> dict:
        with self._lock:
            return {
                "legacy_available": self._state.available and not self._state.force_offline,
                "auto_available": self._state.available,
                "force_offline": self._state.force_offline,
                "last_error": self._state.last_error,
                "updated_at": self._state.updated_at,
            }

    def is_gate_open(self) -> bool:
        """闸门打开才允许尝试 ATTACH/读旧库。"""
        with self._lock:
            return self._state.available and not self._state.force_offline

    def check_gate(self) -> None:
        with self._lock:
            if self._state.force_offline:
                raise LegacyUnavailable("旧库已被管理员标记为失联（强制下线）")
            if not self._state.available:
                raise LegacyUnavailable(
                    self._state.last_error or "旧库最近一次探测失败"
                )

    # ------------------------------------------------------------ 状态写入
    def mark_error(self, exc: BaseException | str) -> None:
        reason = exc if isinstance(exc, str) else f"{type(exc).__name__}: {exc}"
        with self._lock:
            self._state.available = False
            self._state.last_error = str(reason)[:500]
            self._state.updated_at = _now()

    def mark_recovered(self) -> None:
        with self._lock:
            if not self._state.available or self._state.last_error is not None:
                self._state.available = True
                self._state.last_error = None
                self._state.updated_at = _now()

    def force_offline(self, reason: str = "管理员强制下线") -> None:
        with self._lock:
            self._state.force_offline = True
            self._state.last_error = reason
            self._state.updated_at = _now()

    def force_online(self) -> None:
        """解除强制下线；真实可读性由随后的探测决定。"""
        with self._lock:
            self._state.force_offline = False
            self._state.updated_at = _now()

    def reset(self) -> None:
        """测试用：恢复初始态。"""
        with self._lock:
            self._state = _State(updated_at=_now())


def _now() -> str:
    return time.strftime("%Y-%m-%d %H:%M:%S", time.localtime())


monitor = LegacyMonitor()
