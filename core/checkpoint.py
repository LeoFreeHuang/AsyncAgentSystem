"""
================================================================
持久化检查点管理器 - checkpoint.py (优化版)
功能: 管理LangGraph工作流的检查点持久化

架构改进:
  - 使用 MemorySaver 作为默认检查点后端 (无需额外安装)
  - 可选扩展到 SQLite 持久化 (需安装 langgraph-checkpoint-sqlite)
  - 保留元数据管理表用于审批状态追踪

检查点的作用:
  1. 工作流中断恢复: 当Agent执行中断时（如等待人工审核），可从最近的检查点恢复
  2. 状态持久化: 将图执行状态保存，防止进程重启丢失
  3. 调试追溯: 记录每一步的状态变化，便于调试和审计
================================================================
"""

import asyncio
import json
from datetime import datetime, timedelta
from typing import Any, Optional

import aiosqlite
from langgraph.checkpoint.memory import MemorySaver
from loguru import logger

from config.settings import settings


class CheckpointManager:
    """持久化检查点管理器

    使用 LangGraph MemorySaver 实现检查点存储。
    支持检查点的CRUD操作、过期清理和状态查询。
    """

    def __init__(self, db_path: Optional[str] = None):
        self.db_path: str = db_path or settings.checkpoint_db_path
        # 使用 MemorySaver (内存检查点，进程重启后丢失)
        # 如需持久化，安装 langgraph-checkpoint-sqlite 后替换为 AsyncSqliteSaver
        self._saver: MemorySaver = MemorySaver()
        # 元数据管理使用 SQLite 持久化
        self._meta_db: Optional[aiosqlite.Connection] = None
        self._lock = asyncio.Lock()

    async def init(self) -> None:
        """初始化检查点存储"""
        # MemorySaver 无需 setup
        self._meta_db = await aiosqlite.connect(self.db_path)
        await self._meta_db.execute("PRAGMA journal_mode=WAL")
        await self._create_meta_tables()
        logger.info(f"检查点管理器已初始化: MemorySaver + SQLite元数据")

    async def _create_meta_tables(self) -> None:
        """创建检查点元数据管理表"""
        await self._meta_db.execute("""
            CREATE TABLE IF NOT EXISTS checkpoint_meta (
                thread_id TEXT NOT NULL,
                checkpoint_id TEXT NOT NULL,
                checkpoint_ns TEXT DEFAULT '',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                expires_at TIMESTAMP,
                approval_status TEXT DEFAULT 'none',
                metadata TEXT DEFAULT '{}',
                PRIMARY KEY (thread_id, checkpoint_id, checkpoint_ns)
            )
        """)
        await self._meta_db.execute("""
            CREATE INDEX IF NOT EXISTS idx_checkpoint_meta_thread 
            ON checkpoint_meta(thread_id)
        """)
        await self._meta_db.commit()

    @property
    def saver(self) -> MemorySaver:
        """获取 LangGraph MemorySaver 实例"""
        return self._saver

    async def save_checkpoint_meta(
        self, thread_id: str, checkpoint_id: str,
        checkpoint_ns: str = "", approval_status: str = "none",
        metadata: Optional[dict] = None, ttl_seconds: Optional[int] = None,
    ) -> None:
        """保存检查点元数据"""
        now = datetime.now()
        expires_at = None
        if ttl_seconds or settings.checkpoint_ttl_seconds:
            ttl = ttl_seconds or settings.checkpoint_ttl_seconds
            expires_at = (now + timedelta(seconds=ttl)).isoformat()
        async with self._lock:
            await self._meta_db.execute(
                """INSERT OR REPLACE INTO checkpoint_meta 
                   (thread_id, checkpoint_id, checkpoint_ns, created_at, 
                    expires_at, approval_status, metadata)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (thread_id, checkpoint_id, checkpoint_ns, now.isoformat(),
                 expires_at, approval_status, json.dumps(metadata or {})),
            )
            await self._meta_db.commit()

    async def get_approval_status(self, thread_id: str) -> Optional[str]:
        """获取线程的最新审批状态"""
        cursor = await self._meta_db.execute(
            """SELECT approval_status FROM checkpoint_meta 
               WHERE thread_id = ? ORDER BY created_at DESC LIMIT 1""",
            (thread_id,),
        )
        row = await cursor.fetchone()
        return row[0] if row else None

    async def update_approval_status(self, thread_id: str, status: str) -> None:
        """更新线程的审批状态"""
        async with self._lock:
            await self._meta_db.execute(
                """UPDATE checkpoint_meta SET approval_status = ? 
                   WHERE thread_id = ? AND checkpoint_id = (
                       SELECT checkpoint_id FROM checkpoint_meta 
                       WHERE thread_id = ? ORDER BY created_at DESC LIMIT 1
                   )""",
                (status, thread_id, thread_id),
            )
            await self._meta_db.commit()
            logger.info(f"审批状态更新: thread={thread_id}, status={status}")

    async def cleanup_expired(self) -> int:
        """清理过期的检查点"""
        now = datetime.now().isoformat()
        async with self._lock:
            cursor = await self._meta_db.execute(
                "DELETE FROM checkpoint_meta WHERE expires_at < ?", (now,),
            )
            await self._meta_db.commit()
            count = cursor.rowcount
            if count > 0:
                logger.info(f"过期检查点清理: deleted={count}")
            return count

    async def close(self) -> None:
        """关闭检查点管理器"""
        if self._meta_db:
            await self._meta_db.close()
            self._meta_db = None
        logger.info("检查点管理器已关闭")


# =================================================================
# 全局检查点管理器单例
# =================================================================

_checkpoint_manager: Optional[CheckpointManager] = None
_checkpoint_lock = asyncio.Lock()


async def get_checkpoint_manager() -> CheckpointManager:
    """获取全局检查点管理器单例"""
    global _checkpoint_manager
    if _checkpoint_manager is None:
        async with _checkpoint_lock:
            if _checkpoint_manager is None:
                _checkpoint_manager = CheckpointManager()
                await _checkpoint_manager.init()
    return _checkpoint_manager

    def __init__(self, db_path: Optional[str] = None):
        """初始化检查点管理器
        
        Args:
            db_path: SQLite数据库文件路径
        """
        self.db_path: str = db_path or settings.checkpoint_db_path
        # LangGraph的异步SQLite检查点存储器
        self._saver: Optional[AsyncSqliteSaver] = None
        # 用于自定义检查点元数据管理
        self._meta_db: Optional[aiosqlite.Connection] = None
        self._lock = asyncio.Lock()

    async def init(self) -> None:
        """初始化检查点存储
        
        创建LangGraph AsyncSqliteSaver实例和元数据管理表。
        """
        # 初始化LangGraph检查点存储器
        self._saver = AsyncSqliteSaver.from_conn_string(self.db_path)
        await self._saver.setup()
        
        # 初始化元数据管理数据库
        self._meta_db = await aiosqlite.connect(self.db_path)
        await self._meta_db.execute("PRAGMA journal_mode=WAL")
        await self._create_meta_tables()
        
        logger.info(f"检查点管理器已初始化: db={self.db_path}")

    async def _create_meta_tables(self) -> None:
        """创建检查点元数据管理表
        
        此表存储额外的检查点元数据，如创建时间、过期时间、审批状态等，
        用于辅助检查点的管理和清理。
        """
        await self._meta_db.execute("""
            CREATE TABLE IF NOT EXISTS checkpoint_meta (
                thread_id TEXT NOT NULL,
                checkpoint_id TEXT NOT NULL,
                checkpoint_ns TEXT DEFAULT '',
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                expires_at TIMESTAMP,
                approval_status TEXT DEFAULT 'none',
                metadata TEXT DEFAULT '{}',
                PRIMARY KEY (thread_id, checkpoint_id, checkpoint_ns)
            )
        """)
        await self._meta_db.execute("""
            CREATE INDEX IF NOT EXISTS idx_checkpoint_meta_thread 
            ON checkpoint_meta(thread_id)
        """)
        await self._meta_db.execute("""
            CREATE INDEX IF NOT EXISTS idx_checkpoint_meta_expires 
            ON checkpoint_meta(expires_at)
        """)
        await self._meta_db.commit()

    @property
    def saver(self) -> AsyncSqliteSaver:
        """获取LangGraph AsyncSqliteSaver实例
        
        供LangGraph图编译时使用:
            graph = builder.compile(checkpointer=manager.saver)
        """
        if self._saver is None:
            raise RuntimeError("检查点管理器未初始化，请先调用 init()")
        return self._saver

    async def save_checkpoint_meta(
        self,
        thread_id: str,
        checkpoint_id: str,
        checkpoint_ns: str = "",
        approval_status: str = "none",
        metadata: Optional[dict] = None,
        ttl_seconds: Optional[int] = None,
    ) -> None:
        """保存检查点元数据
        
        Args:
            thread_id: 线程/会话标识
            checkpoint_id: 检查点标识
            checkpoint_ns: 检查点命名空间
            approval_status: 审批状态 (none/pending/approved/rejected)
            metadata: 附加元数据
            ttl_seconds: 生存时间(秒)，超时后自动清理
        """
        now = datetime.now()
        expires_at = None
        if ttl_seconds or settings.checkpoint_ttl_seconds:
            ttl = ttl_seconds or settings.checkpoint_ttl_seconds
            expires_at = (now + timedelta(seconds=ttl)).isoformat()
        
        async with self._lock:
            await self._meta_db.execute(
                """INSERT OR REPLACE INTO checkpoint_meta 
                   (thread_id, checkpoint_id, checkpoint_ns, created_at, 
                    expires_at, approval_status, metadata)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (
                    thread_id, checkpoint_id, checkpoint_ns,
                    now.isoformat(), expires_at, approval_status,
                    json.dumps(metadata or {}),
                ),
            )
            await self._meta_db.commit()

    async def get_state(
        self,
        config: dict[str, Any],
    ) -> Optional[Any]:
        """获取指定配置的最新检查点状态
        
        从LangGraph检查点存储中获取线程的最新状态快照。
        
        Args:
            config: LangGraph配置字典，需包含 thread_id
            
        Returns:
            状态快照对象，如果不存在则返回None
        """
        if self._saver is None:
            raise RuntimeError("检查点管理器未初始化")
        try:
            state = await self._saver.aget(config)
            return state
        except Exception as e:
            logger.error(f"获取检查点状态失败: {e}")
            return None

    async def list_checkpoints(
        self,
        config: dict[str, Any],
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        """列出指定线程的所有检查点
        
        Args:
            config: LangGraph配置字典
            limit: 最大返回数量
            
        Returns:
            检查点信息列表，按时间倒序
        """
        thread_id = config.get("configurable", {}).get("thread_id", "")
        if not thread_id:
            return []
        
        cursor = await self._meta_db.execute(
            """SELECT * FROM checkpoint_meta 
               WHERE thread_id = ? 
               ORDER BY created_at DESC 
               LIMIT ?""",
            (thread_id, limit),
        )
        rows = await cursor.fetchall()
        columns = [desc[0] for desc in cursor.description]
        return [dict(zip(columns, row)) for row in rows]

    async def get_approval_status(
        self,
        thread_id: str,
    ) -> Optional[str]:
        """获取线程的最新审批状态
        
        Args:
            thread_id: 线程标识
            
        Returns:
            审批状态字符串 (none/pending/approved/rejected)
        """
        cursor = await self._meta_db.execute(
            """SELECT approval_status FROM checkpoint_meta 
               WHERE thread_id = ? 
               ORDER BY created_at DESC 
               LIMIT 1""",
            (thread_id,),
        )
        row = await cursor.fetchone()
        return row[0] if row else None

    async def update_approval_status(
        self,
        thread_id: str,
        status: str,
    ) -> None:
        """更新线程的审批状态
        
        Args:
            thread_id: 线程标识
            status: 新的审批状态 (approved/rejected)
        """
        async with self._lock:
            await self._meta_db.execute(
                """UPDATE checkpoint_meta 
                   SET approval_status = ? 
                   WHERE thread_id = ? 
                   AND checkpoint_id = (
                       SELECT checkpoint_id FROM checkpoint_meta 
                       WHERE thread_id = ? 
                       ORDER BY created_at DESC LIMIT 1
                   )""",
                (status, thread_id, thread_id),
            )
            await self._meta_db.commit()
            logger.info(f"审批状态更新: thread={thread_id}, status={status}")

    async def cleanup_expired(self) -> int:
        """清理过期的检查点
        
        删除超过TTL的检查点元数据记录。
        
        Returns:
            清理的记录数
        """
        now = datetime.now().isoformat()
        async with self._lock:
            cursor = await self._meta_db.execute(
                "DELETE FROM checkpoint_meta WHERE expires_at < ?",
                (now,),
            )
            await self._meta_db.commit()
            count = cursor.rowcount
            if count > 0:
                logger.info(f"过期检查点清理: deleted={count}")
            return count

    async def delete_thread_checkpoints(self, thread_id: str) -> int:
        """删除指定线程的所有检查点
        
        Args:
            thread_id: 线程标识
            
        Returns:
            删除的记录数
        """
        async with self._lock:
            cursor = await self._meta_db.execute(
                "DELETE FROM checkpoint_meta WHERE thread_id = ?",
                (thread_id,),
            )
            await self._meta_db.commit()
            count = cursor.rowcount
            logger.info(f"线程检查点已删除: thread={thread_id}, count={count}")
            return count

    async def close(self) -> None:
        """关闭检查点管理器"""
        if self._meta_db:
            await self._meta_db.close()
            self._meta_db = None
        # AsyncSqliteSaver 不需要显式关闭，它会在上下文管理器中自动处理
        logger.info("检查点管理器已关闭")


# =================================================================
# 全局检查点管理器单例
# =================================================================

_checkpoint_manager: Optional[CheckpointManager] = None
_checkpoint_lock = asyncio.Lock()


async def get_checkpoint_manager() -> CheckpointManager:
    """获取全局检查点管理器单例 (异步安全)
    
    Returns:
        已初始化的CheckpointManager实例
    """
    global _checkpoint_manager
    if _checkpoint_manager is None:
        async with _checkpoint_lock:
            if _checkpoint_manager is None:
                _checkpoint_manager = CheckpointManager()
                await _checkpoint_manager.init()
    return _checkpoint_manager
