"""超时管理工具 - 为异步操作提供超时保护."""

from __future__ import annotations

import asyncio
from typing import TypeVar, Callable, Awaitable

from src.config.logging_config import get_logger
from src.config.settings import get_settings

logger = get_logger(__name__)

T = TypeVar("T")


async def with_timeout(
    coro: Awaitable[T],
    timeout_seconds: int | None = None,
    operation_name: str = "operation",
    default: T | None = None,
) -> T:
    """为异步操作添加超时保护.

    Args:
        coro: 要执行的协程
        timeout_seconds: 超时秒数，None 使用默认配置
        operation_name: 操作名称，用于日志
        default: 超时时的默认返回值，若为 None 则抛出异常

    Returns:
        协程结果或默认值

    Raises:
        asyncio.TimeoutError: 超时且无默认值时
    """
    settings = get_settings()
    timeout = timeout_seconds or settings.worker_task_timeout_seconds

    try:
        return await asyncio.wait_for(coro, timeout=timeout)
    except asyncio.TimeoutError:
        logger.warning(
            "Operation timed out",
            operation=operation_name,
            timeout_seconds=timeout,
        )
        if default is not None:
            return default
        raise


async def run_with_timeout_and_fallback(
    primary: Awaitable[T],
    fallback: Callable[[], Awaitable[T]],
    timeout_seconds: int | None = None,
    operation_name: str = "operation",
) -> T:
    """执行主操作，超时后执行降级操作.

    Args:
        primary: 主操作协程
        fallback: 降级操作（异步函数）
        timeout_seconds: 超时秒数
        operation_name: 操作名称
    """
    try:
        return await with_timeout(primary, timeout_seconds, operation_name)
    except (asyncio.TimeoutError, Exception) as e:
        logger.warning(
            "Primary failed, executing fallback",
            operation=operation_name,
            error=str(e),
        )
        return await fallback()
