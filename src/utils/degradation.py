"""自动降级工具 - 系统资源保护与优雅降级."""

from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any

from src.config.logging_config import get_logger

logger = get_logger(__name__)


class DegradationLevel(Enum):
    """降级等级."""

    NORMAL = "normal"          # 正常运行
    DEGRADED = "degraded"      # 部分降级（减少并发、简化输出）
    MINIMAL = "minimal"        # 最低限度（只返回基本结果）
    UNAVAILABLE = "unavailable"  # 不可用


@dataclass
class CircuitBreaker:
    """熔断器 - 防止级联故障."""

    failure_threshold: int = 5
    recovery_timeout_seconds: float = 30.0
    half_open_max_requests: int = 2

    failure_count: int = 0
    last_failure_time: float = 0.0
    state: str = "closed"  # closed | open | half-open
    half_open_requests: int = 0
    _lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def call(self, fn, *args, **kwargs) -> Any:
        """通过熔断器调用函数."""
        async with self._lock:
            if self.state == "open":
                if time.monotonic() - self.last_failure_time > self.recovery_timeout_seconds:
                    self.state = "half-open"
                    self.half_open_requests = 0
                    logger.info("Circuit breaker: open → half-open")
                else:
                    raise CircuitBreakerOpenError("Circuit breaker is open")

            if self.state == "half-open" and self.half_open_requests >= self.half_open_max_requests:
                raise CircuitBreakerOpenError("Circuit breaker half-open, max requests reached")

        if self.state == "half-open":
            async with self._lock:
                self.half_open_requests += 1

        try:
            result = await fn(*args, **kwargs)
            # 成功 → 关闭熔断器
            async with self._lock:
                self.failure_count = 0
                if self.state == "half-open":
                    self.state = "closed"
                    logger.info("Circuit breaker: half-open → closed")
            return result
        except Exception as e:
            async with self._lock:
                self.failure_count += 1
                self.last_failure_time = time.monotonic()
                if self.failure_count >= self.failure_threshold:
                    self.state = "open"
                    logger.warning(
                        "Circuit breaker opened",
                        failures=self.failure_count,
                        threshold=self.failure_threshold,
                    )
            raise e


class CircuitBreakerOpenError(Exception):
    """熔断器打开异常."""
    pass


class DegradationManager:
    """降级管理器 - 根据系统状态动态调整服务质量."""

    def __init__(self) -> None:
        self._level = DegradationLevel.NORMAL
        self._llm_circuit = CircuitBreaker(failure_threshold=5)
        self._mcp_circuit = CircuitBreaker(failure_threshold=3)
        self._lock = asyncio.Lock()

    @property
    def level(self) -> DegradationLevel:
        return self._level

    async def assess_and_update(self) -> DegradationLevel:
        """评估系统状态并更新降级等级."""
        async with self._lock:
            previous = self._level

            # 根据熔断器状态判断
            if self._llm_circuit.state == "open" and self._mcp_circuit.state == "open":
                self._level = DegradationLevel.UNAVAILABLE
            elif self._llm_circuit.state == "open":
                self._level = DegradationLevel.MINIMAL
            elif self._mcp_circuit.state == "open":
                self._level = DegradationLevel.DEGRADED
            else:
                self._level = DegradationLevel.NORMAL

            if previous != self._level:
                logger.info(
                    "Degradation level changed",
                    previous=previous.value,
                    current=self._level.value,
                )
            return self._level

    async def llm_call(self, fn, *args, **kwargs) -> Any:
        """带熔断保护的 LLM 调用."""
        return await self._llm_circuit.call(fn, *args, **kwargs)

    async def mcp_call(self, fn, *args, **kwargs) -> Any:
        """带熔断保护的 MCP 工具调用."""
        return await self._mcp_circuit.call(fn, *args, **kwargs)


# 全局降级管理器
_degradation_manager: DegradationManager | None = None


def get_degradation_manager() -> DegradationManager:
    global _degradation_manager
    if _degradation_manager is None:
        _degradation_manager = DegradationManager()
    return _degradation_manager
