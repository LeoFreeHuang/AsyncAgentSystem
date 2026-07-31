"""
================================================================
中间件模块 - middleware.py
功能: 提供请求限流、日志记录、CORS等中间件

中间件列表:
  1. RateLimitMiddleware     - 请求速率限制
  2. RequestLoggingMiddleware - 请求日志记录
  3. CORSMiddleware          - 跨域支持
  4. TimeoutMiddleware       - 请求超时控制

并发安全:
  使用 asyncio 锁和原子操作保证中间件的并发安全。
================================================================
"""

import asyncio
import time
from collections import defaultdict
from typing import Callable, Optional

from fastapi import Request, Response
from fastapi.middleware.cors import CORSMiddleware
from starlette.middleware.base import BaseHTTPMiddleware
from starlette.types import ASGIApp, Receive, Scope, Send
from loguru import logger

from config.settings import settings


class RateLimitMiddleware(BaseHTTPMiddleware):
    """请求速率限制中间件
    
    使用滑动窗口算法限制每个用户的请求频率。
    支持按用户IP和用户ID进行限流。
    
    并发控制:
    - 每个用户最大并发请求数 (max_requests_per_user)
    - 系统总最大并发数 (max_concurrent_users)
    
    实现细节:
    - 使用 asyncio.Semaphore 控制并发度
    - 使用时间戳滑动窗口跟踪请求频率
    - 超过限制返回 429 Too Many Requests
    """
    
    def __init__(self, app: ASGIApp):
        """初始化限流中间件
        
        Args:
            app: ASGI应用实例
        """
        super().__init__(app)
        # 每用户的请求时间戳记录 (滑动窗口)
        self._user_requests: dict[str, list[float]] = defaultdict(list)
        self._lock = asyncio.Lock()  # 保护 _user_requests
        
        # 全局并发控制的信号量
        self._global_semaphore = asyncio.Semaphore(
            settings.max_concurrent_users
        )
        # 每用户并发控制的信号量
        self._user_semaphores: dict[str, asyncio.Semaphore] = {}
        self._semaphore_lock = asyncio.Lock()
        
        # 限流参数
        self.window_size: float = 60.0  # 滑动窗口大小(秒)
        self.max_requests_per_window: int = 30  # 每窗口最大请求数
        
        logger.info(f"RateLimitMiddleware 已初始化: "
                   f"global_concurrency={settings.max_concurrent_users}, "
                   f"window={self.window_size}s, max_requests={self.max_requests_per_window}")

    async def _get_user_semaphore(self, user_id: str) -> asyncio.Semaphore:
        """获取或创建用户级别的信号量
        
        Args:
            user_id: 用户标识
            
        Returns:
            该用户的Semaphore实例
        """
        if user_id not in self._user_semaphores:
            async with self._semaphore_lock:
                if user_id not in self._user_semaphores:
                    self._user_semaphores[user_id] = asyncio.Semaphore(
                        settings.max_requests_per_user
                    )
        return self._user_semaphores[user_id]

    async def _check_rate_limit(self, user_id: str) -> bool:
        """检查速率限制
        
        使用滑动窗口算法:
        1. 清理窗口外的旧记录
        2. 统计窗口内的请求数
        3. 与阈值比较
        
        Args:
            user_id: 用户标识
            
        Returns:
            True表示允许请求，False表示被限流
        """
        now = time.monotonic()
        
        async with self._lock:
            requests = self._user_requests[user_id]
            
            # 清理窗口外的记录
            window_start = now - self.window_size
            self._user_requests[user_id] = [
                t for t in requests if t > window_start
            ]
            
            # 检查是否超过限制
            if len(self._user_requests[user_id]) >= self.max_requests_per_window:
                return False
            
            # 记录本次请求
            self._user_requests[user_id].append(now)
            return True

    async def dispatch(
        self,
        request: Request,
        call_next: Callable,
    ) -> Response:
        """处理请求
        
        1. 提取用户标识
        2. 检查速率限制
        3. 获取并发信号量
        4. 执行请求处理
        
        Args:
            request: HTTP请求
            call_next: 下一个处理函数
            
        Returns:
            HTTP响应
        """
        # 提取用户标识 (优先使用Header中的user_id，其次使用IP)
        user_id = (
            request.headers.get("X-User-ID") or
            request.headers.get("X-Forwarded-For") or
            request.client.host if request.client else "unknown"
        )
        
        # 检查速率限制
        if not await self._check_rate_limit(user_id):
            logger.warning(f"速率限制触发: user={user_id}")
            return Response(
                content='{"error":"请求过于频繁，请稍后重试","code":429}',
                status_code=429,
                media_type="application/json",
            )
        
        # 获取用户并发信号量
        user_sem = await self._get_user_semaphore(user_id)
        
        # 尝试获取用户并发槽位
        try:
            acquired_user = await asyncio.wait_for(
                user_sem.acquire(),
                timeout=5.0,
            )
        except asyncio.TimeoutError:
            logger.warning(f"用户并发限制: user={user_id}")
            return Response(
                content='{"error":"您的并发请求过多，请稍后重试","code":429}',
                status_code=429,
                media_type="application/json",
            )
        
        try:
            # 尝试获取全局并发槽位
            try:
                acquired_global = await asyncio.wait_for(
                    self._global_semaphore.acquire(),
                    timeout=30.0,
                )
            except asyncio.TimeoutError:
                logger.warning(f"全局并发限制触发: user={user_id}")
                return Response(
                    content='{"error":"系统繁忙，请稍后重试","code":503}',
                    status_code=503,
                    media_type="application/json",
                )
            
            try:
                # 执行实际请求处理
                response = await call_next(request)
                return response
            finally:
                self._global_semaphore.release()
        finally:
            user_sem.release()


class RequestLoggingMiddleware(BaseHTTPMiddleware):
    """请求日志记录中间件
    
    记录每个请求的处理时间、状态码和基本信息。
    用于监控和调试。
    """
    
    async def dispatch(
        self,
        request: Request,
        call_next: Callable,
    ) -> Response:
        """处理并记录请求日志"""
        start_time = time.monotonic()
        
        # 生成请求ID
        request_id = request.headers.get("X-Request-ID", f"req_{int(start_time * 1000)}")
        
        # 记录请求
        logger.info(
            f"请求开始: {request.method} {request.url.path} "
            f"[{request_id}] "
            f"client={request.client.host if request.client else 'unknown'}"
        )
        
        try:
            response = await call_next(request)
            elapsed = time.monotonic() - start_time
            
            logger.info(
                f"请求完成: {request.method} {request.url.path} "
                f"[{request_id}] "
                f"status={response.status_code} "
                f"elapsed={elapsed:.3f}s"
            )
            
            # 添加请求ID到响应头
            response.headers["X-Request-ID"] = request_id
            response.headers["X-Response-Time"] = f"{elapsed:.3f}"
            
            return response
            
        except Exception as e:
            elapsed = time.monotonic() - start_time
            logger.error(
                f"请求异常: {request.method} {request.url.path} "
                f"[{request_id}] "
                f"error={e} "
                f"elapsed={elapsed:.3f}s"
            )
            raise


class TimeoutMiddleware(BaseHTTPMiddleware):
    """请求超时控制中间件
    
    使用 asyncio.wait_for 对请求处理设置超时时间。
    超时后返回 504 Gateway Timeout。
    """
    
    def __init__(self, app: ASGIApp, timeout: float = None):
        """初始化超时中间件
        
        Args:
            app: ASGI应用
            timeout: 超时时间(秒)
        """
        super().__init__(app)
        self.timeout = timeout or settings.request_timeout
    
    async def dispatch(
        self,
        request: Request,
        call_next: Callable,
    ) -> Response:
        """带超时的请求处理"""
        try:
            response = await asyncio.wait_for(
                call_next(request),
                timeout=self.timeout,
            )
            return response
        except asyncio.TimeoutError:
            logger.warning(
                f"请求超时: {request.method} {request.url.path} "
                f"(timeout={self.timeout}s)"
            )
            return Response(
                content=f'{{"error":"请求处理超时({self.timeout}秒)","code":504}}',
                status_code=504,
                media_type="application/json",
            )
