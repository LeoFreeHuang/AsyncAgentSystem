"""
================================================================
持久化记忆管理器 - memory.py
功能: 管理用户对话记忆的持久化存储和检索

架构设计:
  - 使用 aiosqlite 实现异步SQLite数据库操作
  - 支持按用户ID隔离记忆存储
  - 支持记忆的增删改查操作
  - 支持基于关键词的记忆检索
  - 自动管理记忆容量，超出限制时清理旧记忆

数据库Schema:
  CREATE TABLE memories (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      user_id TEXT NOT NULL,          -- 用户标识
      session_id TEXT NOT NULL,       -- 会话标识
      role TEXT NOT NULL,             -- 消息角色 (user/assistant/system/tool)
      content TEXT NOT NULL,          -- 消息内容
      memory_type TEXT DEFAULT 'conversation',  -- 记忆类型
      metadata TEXT DEFAULT '{}',     -- JSON格式的元数据
      importance REAL DEFAULT 0.5,    -- 记忆重要性权重 (0-1)
      created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
      updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
  )

使用示例:
    manager = MemoryManager()
    await manager.init()
    
    # 保存记忆
    await manager.save_memory("user_001", "session_001", 
                              "user", "请帮我检查代码")
    
    # 检索历史
    history = await manager.get_history("user_001", "session_001", limit=10)
    
    # 搜索记忆
    results = await manager.search_memories("user_001", "代码检查")
================================================================
"""

import asyncio
import json
import time
from datetime import datetime, timedelta
from typing import Any, Optional

import aiosqlite
from loguru import logger

from config.settings import settings


class MemoryManager:
    """持久化记忆管理器
    
    提供异步的对话记忆存储和检索功能，基于SQLite实现持久化。
    每个用户的记忆相互隔离，支持按会话组织。
    """

    def __init__(self, db_path: Optional[str] = None):
        """初始化记忆管理器
        
        Args:
            db_path: SQLite数据库文件路径，默认使用配置中的路径
        """
        self.db_path: str = db_path or settings.memory_db_path
        self._db: Optional[aiosqlite.Connection] = None
        self._write_lock = asyncio.Lock()  # 写操作锁，防止并发写入冲突
        self._max_entries: int = settings.memory_max_entries_per_user

    async def init(self) -> None:
        """初始化数据库连接和表结构"""
        self._db = await aiosqlite.connect(self.db_path)
        # 启用WAL模式提升并发读性能
        await self._db.execute("PRAGMA journal_mode=WAL")
        # 启用外键约束
        await self._db.execute("PRAGMA foreign_keys=ON")
        await self._create_tables()
        logger.info(f"记忆管理器已初始化: db={self.db_path}")

    async def _create_tables(self) -> None:
        """创建数据库表结构"""
        await self._db.execute("""
            CREATE TABLE IF NOT EXISTS memories (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                user_id TEXT NOT NULL,
                session_id TEXT NOT NULL,
                role TEXT NOT NULL,
                content TEXT NOT NULL,
                memory_type TEXT DEFAULT 'conversation',
                metadata TEXT DEFAULT '{}',
                importance REAL DEFAULT 0.5,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        # 创建索引加速查询
        await self._db.execute("""
            CREATE INDEX IF NOT EXISTS idx_memories_user_session 
            ON memories(user_id, session_id)
        """)
        await self._db.execute("""
            CREATE INDEX IF NOT EXISTS idx_memories_created_at 
            ON memories(created_at)
        """)
        await self._db.execute("""
            CREATE INDEX IF NOT EXISTS idx_memories_type 
            ON memories(memory_type)
        """)
        await self._db.commit()

    async def close(self) -> None:
        """关闭数据库连接"""
        if self._db:
            await self._db.close()
            self._db = None
            logger.info("记忆管理器已关闭")

    async def save_memory(
        self,
        user_id: str,
        session_id: str,
        role: str,
        content: str,
        memory_type: str = "conversation",
        metadata: Optional[dict] = None,
        importance: float = 0.5,
    ) -> int:
        """保存一条记忆记录
        
        Args:
            user_id: 用户唯一标识
            session_id: 会话唯一标识
            role: 消息角色 (user/assistant/system/tool)
            content: 消息内容
            memory_type: 记忆类型 (conversation/action/result/system)
            metadata: 附加元数据字典
            importance: 记忆重要性 (0-1), 影响检索优先级
            
        Returns:
            新记忆记录的ID
        """
        async with self._write_lock:
            # 检查并清理超出限制的旧记忆
            await self._enforce_memory_limit(user_id)
            
            now = datetime.now().isoformat()
            cursor = await self._db.execute(
                """INSERT INTO memories 
                   (user_id, session_id, role, content, memory_type, 
                    metadata, importance, created_at, updated_at)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    user_id, session_id, role, content, memory_type,
                    json.dumps(metadata or {}), importance, now, now,
                ),
            )
            await self._db.commit()
            memory_id = cursor.lastrowid
            logger.debug(f"记忆已保存: id={memory_id}, user={user_id}, "
                        f"session={session_id}, type={memory_type}")
            return memory_id

    async def _enforce_memory_limit(self, user_id: str) -> None:
        """强制执行记忆容量限制
        
        当用户的记忆条目超过最大限制时，删除最旧的非重要记忆。
        
        Args:
            user_id: 用户标识
        """
        cursor = await self._db.execute(
            "SELECT COUNT(*) FROM memories WHERE user_id = ?",
            (user_id,),
        )
        count = (await cursor.fetchone())[0]
        
        if count >= self._max_entries:
            # 计算需要删除的条目数 (保留10%的缓冲)
            excess = count - int(self._max_entries * 0.9)
            # 优先删除重要性低的旧记忆
            await self._db.execute(
                """DELETE FROM memories 
                   WHERE id IN (
                       SELECT id FROM memories 
                       WHERE user_id = ? 
                       ORDER BY importance ASC, created_at ASC 
                       LIMIT ?
                   )""",
                (user_id, excess),
            )
            await self._db.commit()
            logger.info(f"记忆清理: user={user_id}, deleted={excess}")

    async def get_history(
        self,
        user_id: str,
        session_id: Optional[str] = None,
        limit: int = 20,
        offset: int = 0,
        memory_type: Optional[str] = None,
    ) -> list[dict[str, Any]]:
        """获取对话历史
        
        Args:
            user_id: 用户标识
            session_id: 会话标识 (None表示获取所有会话)
            limit: 返回记录数上限
            offset: 偏移量，用于分页
            memory_type: 过滤记忆类型
            
        Returns:
            记忆记录列表，按时间倒序排列
        """
        query = "SELECT * FROM memories WHERE user_id = ?"
        params: list[Any] = [user_id]
        
        if session_id:
            query += " AND session_id = ?"
            params.append(session_id)
        if memory_type:
            query += " AND memory_type = ?"
            params.append(memory_type)
            
        query += " ORDER BY created_at DESC LIMIT ? OFFSET ?"
        params.extend([limit, offset])
        
        cursor = await self._db.execute(query, tuple(params))
        rows = await cursor.fetchall()
        
        # 转换为字典列表
        columns = [desc[0] for desc in cursor.description]
        memories = []
        for row in rows:
            mem = dict(zip(columns, row))
            mem["metadata"] = json.loads(mem.get("metadata", "{}"))
            memories.append(mem)
        
        return memories

    async def get_conversation_messages(
        self,
        user_id: str,
        session_id: str,
        limit: int = 50,
    ) -> list[dict[str, str]]:
        """获取格式化的对话消息列表
        
        返回标准化的消息列表，可直接用于LLM的messages参数。
        
        Args:
            user_id: 用户标识
            session_id: 会话标识
            limit: 最近消息数量
            
        Returns:
            格式为 [{"role": "...", "content": "..."}, ...] 的消息列表
        """
        memories = await self.get_history(
            user_id=user_id,
            session_id=session_id,
            limit=limit,
            memory_type="conversation",
        )
        # 按时间正序排列，最新的在最后
        memories.reverse()
        return [
            {"role": m["role"], "content": m["content"]}
            for m in memories
        ]

    async def search_memories(
        self,
        user_id: str,
        query: str,
        limit: int = 10,
        memory_type: Optional[str] = None,
    ) -> list[dict[str, Any]]:
        """基于关键词搜索记忆
        
        使用简单的LIKE匹配进行搜索，适合中小规模记忆检索。
        对于大规模记忆，建议升级为向量检索。
        
        Args:
            user_id: 用户标识
            query: 搜索关键词
            limit: 返回结果数
            memory_type: 过滤记忆类型
            
        Returns:
            匹配的记忆列表，按相关性和重要性排序
        """
        search_query = """
            SELECT * FROM memories 
            WHERE user_id = ? 
              AND content LIKE ?
        """
        params: list[Any] = [user_id, f"%{query}%"]
        
        if memory_type:
            search_query += " AND memory_type = ?"
            params.append(memory_type)
            
        search_query += """
            ORDER BY 
                CASE WHEN content LIKE ? THEN 0 ELSE 1 END,
                importance DESC, 
                created_at DESC 
            LIMIT ?
        """
        params.extend([f"%{query}%", limit])
        
        cursor = await self._db.execute(search_query, tuple(params))
        rows = await cursor.fetchall()
        
        columns = [desc[0] for desc in cursor.description]
        memories = []
        for row in rows:
            mem = dict(zip(columns, row))
            mem["metadata"] = json.loads(mem.get("metadata", "{}"))
            memories.append(mem)
        
        logger.debug(f"记忆搜索: query='{query}', user={user_id}, "
                    f"results={len(memories)}")
        return memories

    async def update_importance(
        self,
        memory_id: int,
        importance: float,
    ) -> None:
        """更新记忆的重要性权重
        
        Args:
            memory_id: 记忆ID
            importance: 新的重要性值 (0-1)
        """
        async with self._write_lock:
            await self._db.execute(
                """UPDATE memories 
                   SET importance = ?, updated_at = ? 
                   WHERE id = ?""",
                (importance, datetime.now().isoformat(), memory_id),
            )
            await self._db.commit()

    async def delete_memory(self, memory_id: int) -> bool:
        """删除指定记忆
        
        Args:
            memory_id: 记忆ID
            
        Returns:
            True表示删除成功，False表示记录不存在
        """
        async with self._write_lock:
            cursor = await self._db.execute(
                "DELETE FROM memories WHERE id = ?", (memory_id,)
            )
            await self._db.commit()
            deleted = cursor.rowcount > 0
            if deleted:
                logger.debug(f"记忆已删除: id={memory_id}")
            return deleted

    async def clear_user_memories(self, user_id: str) -> int:
        """清除用户的所有记忆
        
        Args:
            user_id: 用户标识
            
        Returns:
            删除的记录数
        """
        async with self._write_lock:
            cursor = await self._db.execute(
                "DELETE FROM memories WHERE user_id = ?", (user_id,)
            )
            await self._db.commit()
            count = cursor.rowcount
            logger.info(f"用户记忆已清除: user={user_id}, count={count}")
            return count

    async def cleanup_old_memories(self, days: int = 30) -> int:
        """清理超过指定天数的旧记忆
        
        Args:
            days: 保留天数
            
        Returns:
            删除的记录数
        """
        cutoff = (datetime.now() - timedelta(days=days)).isoformat()
        async with self._write_lock:
            cursor = await self._db.execute(
                """DELETE FROM memories 
                   WHERE created_at < ? AND importance < 0.3""",
                (cutoff,),
            )
            await self._db.commit()
            count = cursor.rowcount
            logger.info(f"过期记忆清理: deleted={count}, cutoff={cutoff}")
            return count

    async def get_stats(self) -> dict[str, Any]:
        """获取记忆系统统计信息
        
        Returns:
            包含各项统计指标的字典
        """
        cursor = await self._db.execute(
            "SELECT COUNT(*) as total, COUNT(DISTINCT user_id) as users FROM memories"
        )
        row = await cursor.fetchone()
        return {
            "total_memories": row[0],
            "unique_users": row[1],
            "db_path": self.db_path,
            "max_entries_per_user": self._max_entries,
        }


# =================================================================
# 全局记忆管理器单例
# =================================================================

_memory_manager: Optional[MemoryManager] = None
_memory_lock = asyncio.Lock()


async def get_memory_manager() -> MemoryManager:
    """获取全局记忆管理器单例 (异步安全)
    
    Returns:
        已初始化的MemoryManager实例
    """
    global _memory_manager
    if _memory_manager is None:
        async with _memory_lock:
            if _memory_manager is None:
                _memory_manager = MemoryManager()
                await _memory_manager.init()
    return _memory_manager
