"""Worker 进程池 - 管理并发 Agent 执行.

关键设计:
- 全局 asyncio.Semaphore(2) 限制 LLM 并发调用 (12GB 显存限制)
- 每个 Worker 从 Redis Streams 消费任务
- 执行 Supervisor Graph 完成任务
- 超时保护和错误处理
"""

from __future__ import annotations

import asyncio
import signal
import traceback
from typing import Any

from src.config.logging_config import get_logger
from src.config.settings import get_settings
from src.queue.redis_streams import get_queue, TaskStatus
from src.orchestration.supervisor import get_compiled_supervisor
from src.orchestration.state import create_initial_main_state
from src.memory.chroma_manager import get_memory_manager
from src.utils.degradation import get_degradation_manager, DegradationLevel

logger = get_logger(__name__)


class WorkerPool:
    """Worker 池管理器.

    特性:
    - 可配置 Worker 数量
    - 全局信号量限制并发 LLM 调用
    - 每个任务独立执行，隔离故障
    - 优雅关闭
    """

    def __init__(self) -> None:
        settings = get_settings()
        self._pool_size = settings.worker_pool_size
        self._semaphore = asyncio.Semaphore(settings.worker_semaphore_limit)
        self._task_timeout = settings.worker_task_timeout_seconds
        self._workers: list[asyncio.Task] = []
        self._running = False
        self._shutdown_event = asyncio.Event()

    async def start(self) -> None:
        """启动 Worker 池."""
        logger.info("Starting worker pool", pool_size=self._pool_size)

        # 初始化基础设施
        queue = get_queue()
        await queue.connect()

        memory = get_memory_manager()
        await memory.initialize()

        self._running = True

        # 启动 Workers
        for i in range(self._pool_size):
            task = asyncio.create_task(self._worker_loop(i), name=f"worker-{i}")
            self._workers.append(task)

        logger.info(f"Worker pool started with {self._pool_size} workers")

        # 启动超时任务回收器
        asyncio.create_task(self._reclaim_loop(), name="reclaimer")

    async def stop(self) -> None:
        """优雅关闭 Worker 池."""
        logger.info("Stopping worker pool...")
        self._running = False
        self._shutdown_event.set()

        # 等待所有 Worker 完成当前任务
        if self._workers:
            await asyncio.gather(*self._workers, return_exceptions=True)
            self._workers.clear()

        # 断开连接
        queue = get_queue()
        await queue.disconnect()

        logger.info("Worker pool stopped")

    async def _worker_loop(self, worker_id: int) -> None:
        """Worker 主循环 - 消费任务队列."""
        queue = get_queue()
        logger.info("Worker started", worker_id=worker_id)

        while self._running:
            try:
                # 获取任务（阻塞等待）
                tasks = await queue.dequeue(block_ms=2000, count=1)
                if not tasks:
                    continue

                for task in tasks:
                    await self._process_task(worker_id, task)

            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Worker loop error", worker_id=worker_id, error=str(e))
                await asyncio.sleep(1)

        logger.info("Worker stopped", worker_id=worker_id)

    async def _process_task(self, worker_id: int, task: dict[str, Any]) -> None:
        """处理单个任务（带信号量控制）."""
        task_id = task.get("task_id", "unknown")
        msg_id = task.get("_msg_id", "")
        queue = get_queue()

        logger.info("Processing task", worker_id=worker_id, task_id=task_id)

        # 获取信号量（限制并发 LLM 调用）
        async with self._semaphore:
            try:
                await queue.update_task_status(task_id, TaskStatus.PROCESSING)

                # 构建初始状态
                task_type = task.get("task_type", "codegen")
                description = task.get("task_description", "")
                session_id = task.get("session_id", task_id)
                user_id = task.get("user_id", "")

                state = create_initial_main_state(
                    session_id=session_id,
                    task_description=description,
                    task_type=task_type,
                    user_id=user_id,
                )

                # 执行 Supervisor 图
                supervisor = get_compiled_supervisor()

                # 配置执行（支持 HITL 中断）
                config = {
                    "configurable": {
                        "thread_id": session_id,
                        "user_id": user_id,
                    },
                    "recursion_limit": 50,
                }

                try:
                    result = await asyncio.wait_for(
                        supervisor.ainvoke(state, config),
                        timeout=self._task_timeout,
                    )

                    final_output = result.get("final_output", "No output")
                    await queue.update_task_status(
                        task_id, TaskStatus.COMPLETED, result=final_output
                    )
                    logger.info("Task completed", task_id=task_id)

                except asyncio.TimeoutError:
                    logger.warning("Task timeout", task_id=task_id)
                    await queue.update_task_status(
                        task_id, TaskStatus.TIMEOUT, error="Task execution timed out"
                    )

            except Exception as e:
                logger.error(
                    "Task failed",
                    task_id=task_id,
                    error=str(e),
                    traceback=traceback.format_exc(),
                )
                await queue.update_task_status(
                    task_id, TaskStatus.FAILED, error=str(e)
                )

            finally:
                # 确认消息
                if msg_id:
                    await queue.ack(msg_id)

    async def _reclaim_loop(self) -> None:
        """超时任务回收循环."""
        queue = get_queue()

        while self._running:
            try:
                await asyncio.sleep(30)  # 每 30 秒检查一次
                if not self._running:
                    break

                claimed = await queue.claim_pending(min_idle_ms=120_000, count=5)
                for task in claimed:
                    task_id = task.get("task_id", "unknown")
                    logger.warning("Reclaiming timed-out task", task_id=task_id)
                    # 重新入队
                    await queue.enqueue(
                        {
                            "task_type": task.get("task_type", ""),
                            "task_description": task.get("task_description", ""),
                            "session_id": task.get("session_id", ""),
                            "user_id": task.get("user_id", ""),
                            "retry": task.get("retry", 0) + 1,
                        },
                        task_id=task_id,
                    )
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Reclaim loop error", error=str(e))


# ─── 独立运行入口 ──────────────────────────────

async def run_worker_pool() -> None:
    """启动 Worker 池（独立进程入口）."""
    pool = WorkerPool()

    # 注册信号处理
    loop = asyncio.get_event_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, lambda: asyncio.create_task(pool.stop()))
        except NotImplementedError:
            # Windows 不支持 add_signal_handler
            pass

    await pool.start()

    # 保持运行直到收到关闭信号
    try:
        while pool._running:
            await asyncio.sleep(1)
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received")
    finally:
        await pool.stop()


if __name__ == "__main__":
    asyncio.run(run_worker_pool())
