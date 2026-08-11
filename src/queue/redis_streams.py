"""Redis Streams 任务队列.

功能:
- 50 并发用户的任务入队/出队
- 消费者组负载均衡
- 任务状态追踪
- 超时任务回收
"""

from __future__ import annotations

import asyncio
import json
import uuid
from datetime import datetime, timezone
from typing import Any, AsyncIterator

import redis.asyncio as redis

from src.config.logging_config import get_logger
from src.config.settings import get_settings

logger = get_logger(__name__)


class TaskStatus:
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    TIMEOUT = "timeout"
    WAITING_APPROVAL = "waiting_approval"


class RedisStreamQueue:
    """基于 Redis Streams 的任务队列.

    使用消费者组模式:
    - 每个 Worker 作为消费者组中的一个消费者
    - 支持消息确认 (XACK)
    - 支持未确认消息重分配 (XCLAIM)
    """

    def __init__(self) -> None:
        settings = get_settings()
        self._stream_key = settings.redis_stream_key
        self._group_name = settings.redis_consumer_group
        self._max_len = settings.redis_max_stream_length
        self._client: redis.Redis | None = None
        self._consumer_id: str = ""

    async def connect(self) -> None:
        """连接 Redis."""
        settings = get_settings()
        self._client = redis.Redis(
            host=settings.redis_host,
            port=settings.redis_port,
            db=settings.redis_db,
            decode_responses=True,
        )
        self._consumer_id = f"worker-{uuid.uuid4().hex[:8]}"
        await self._client.ping()

        # 创建消费者组（如果不存在）
        try:
            await self._client.xgroup_create(
                self._stream_key,
                self._group_name,
                id="0",
                mkstream=True,
            )
            logger.info("Consumer group created", group=self._group_name)
        except redis.ResponseError as e:
            if "BUSYGROUP" in str(e):
                logger.debug("Consumer group already exists")
            else:
                raise

        logger.info("Redis connected", consumer_id=self._consumer_id)

    async def disconnect(self) -> None:
        """断开 Redis 连接."""
        if self._client:
            await self._client.close()
            self._client = None

    async def enqueue(
        self,
        task_data: dict[str, Any],
        task_id: str | None = None,
    ) -> str:
        """将任务加入队列.

        Returns:
            task_id: 任务唯一标识
        """
        if self._client is None:
            raise RuntimeError("Redis not connected")

        tid = task_id or str(uuid.uuid4())
        data = {
            "task_id": tid,
            "status": TaskStatus.PENDING,
            "created_at": datetime.now(timezone.utc).isoformat(),
            **task_data,
        }

        await self._client.xadd(
            self._stream_key,
            {tid: json.dumps(data, ensure_ascii=False)},
            maxlen=self._max_len,
        )
        logger.debug("Task enqueued", task_id=tid)
        return tid

    async def dequeue(
        self,
        block_ms: int = 5000,
        count: int = 1,
    ) -> list[dict[str, Any]]:
        """从队列获取任务（消费者组模式）.

        Args:
            block_ms: 阻塞等待时间 (ms)，0 表示不阻塞
            count: 每次获取的任务数
        """
        if self._client is None:
            raise RuntimeError("Redis not connected")

        try:
            results = await self._client.xreadgroup(
                groupname=self._group_name,
                consumername=self._consumer_id,
                streams={self._stream_key: ">"},
                block=block_ms if block_ms > 0 else None,
                count=count,
            )

            tasks = []
            for stream_name, messages in results:
                for msg_id, fields in messages:
                    for _, value in fields.items():
                        try:
                            task = json.loads(value)
                            task["_msg_id"] = msg_id
                            tasks.append(task)
                        except json.JSONDecodeError:
                            logger.warning("Invalid task JSON", msg_id=msg_id)

            return tasks
        except Exception as e:
            logger.error("Dequeue failed", error=str(e))
            return []

    async def ack(self, msg_id: str) -> None:
        """确认消息已处理."""
        if self._client is None:
            return
        await self._client.xack(self._stream_key, self._group_name, msg_id)

    async def update_task_status(
        self, task_id: str, status: str, result: str = "", error: str = ""
    ) -> None:
        """更新任务状态（存储到 Redis Hash）."""
        if self._client is None:
            return
        key = f"task:{task_id}"
        await self._client.hset(key, mapping={
            "status": status,
            "result": result[:5000],  # 限制结果大小
            "error": error[:2000],
            "updated_at": datetime.now(timezone.utc).isoformat(),
        })
        await self._client.expire(key, 3600 * 24)  # 24h TTL

    async def get_task_status(self, task_id: str) -> dict[str, str]:
        """获取任务状态."""
        if self._client is None:
            return {}
        key = f"task:{task_id}"
        data = await self._client.hgetall(key)
        return data or {}

    async def claim_pending(
        self, min_idle_ms: int = 60000, count: int = 10
    ) -> list[dict[str, Any]]:
        """回收超时未确认的消息（用于故障恢复）."""
        if self._client is None:
            return []

        try:
            # 获取待处理消息
            pending = await self._client.xpending_range(
                self._stream_key,
                self._group_name,
                min="-",
                max="+",
                count=count,
            )

            if not pending:
                return []

            # 回收超时消息
            msg_ids = [p["message_id"] for p in pending if p.get("idle", 0) > min_idle_ms]
            if not msg_ids:
                return []

            claimed = await self._client.xclaim(
                self._stream_key,
                self._group_name,
                self._consumer_id,
                min_idle_time=min_idle_ms,
                message_ids=msg_ids,
            )

            tasks = []
            for msg_id, fields in claimed:
                for _, value in fields.items():
                    try:
                        task = json.loads(value)
                        task["_msg_id"] = msg_id
                        tasks.append(task)
                    except json.JSONDecodeError:
                        pass
            return tasks
        except Exception as e:
            logger.error("Claim pending failed", error=str(e))
            return []

    @property
    def client(self) -> redis.Redis | None:
        return self._client


# 全局实例
_queue: RedisStreamQueue | None = None


def get_queue() -> RedisStreamQueue:
    global _queue
    if _queue is None:
        _queue = RedisStreamQueue()
    return _queue
