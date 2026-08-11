"""ChromaDB 长期记忆管理.

功能:
- 存储用户会话摘要
- 代码片段语义检索
- 历史任务经验复用
"""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from typing import Any

from src.config.logging_config import get_logger
from src.config.settings import get_settings

logger = get_logger(__name__)


class ChromaMemoryManager:
    """基于 ChromaDB 的长期记忆管理器."""

    def __init__(self) -> None:
        self._client = None
        self._collection = None
        self._initialized = False

    async def initialize(self) -> None:
        """初始化 ChromaDB 连接."""
        if self._initialized:
            return
        try:
            import chromadb
            settings = get_settings()

            self._client = chromadb.PersistentClient(
                path=settings.chroma_persist_dir
            )
            self._collection = self._client.get_or_create_collection(
                name=settings.chroma_collection_name,
                metadata={"hnsw:space": "cosine"},
            )
            self._initialized = True
            logger.info(
                "ChromaDB memory initialized",
                collection=settings.chroma_collection_name,
            )
        except Exception as e:
            logger.error("ChromaDB initialization failed", error=str(e))
            self._initialized = True  # 标记已尝试

    async def store_memory(
        self,
        content: str,
        memory_type: str = "general",
        metadata: dict[str, Any] | None = None,
    ) -> str:
        """存储一条记忆."""
        await self.initialize()
        if self._collection is None:
            return ""

        memory_id = str(uuid.uuid4())
        meta = {
            "type": memory_type,
            "timestamp": datetime.now(timezone.utc).isoformat(),
            **(metadata or {}),
        }

        try:
            self._collection.add(
                documents=[content],
                metadatas=[meta],
                ids=[memory_id],
            )
            logger.debug("Memory stored", id=memory_id, type=memory_type)
            return memory_id
        except Exception as e:
            logger.error("Failed to store memory", error=str(e))
            return ""

    async def retrieve_memories(
        self,
        query: str,
        n_results: int = 5,
        memory_type: str | None = None,
    ) -> list[dict[str, Any]]:
        """语义检索相关记忆."""
        await self.initialize()
        if self._collection is None:
            return []

        where_filter = None
        if memory_type:
            where_filter = {"type": memory_type}

        try:
            results = self._collection.query(
                query_texts=[query],
                n_results=n_results,
                where=where_filter,
            )
            if not results["documents"] or not results["documents"][0]:
                return []

            memories = []
            for i, doc in enumerate(results["documents"][0]):
                meta = results["metadatas"][0][i] if results["metadatas"] else {}
                dist = results["distances"][0][i] if results["distances"] else 0
                memories.append({
                    "content": doc,
                    "metadata": meta,
                    "score": round(1.0 - dist, 4),
                    "id": results["ids"][0][i],
                })
            return memories
        except Exception as e:
            logger.error("Failed to retrieve memories", error=str(e))
            return []

    async def store_session_summary(
        self, session_id: str, summary: str, task_type: str = ""
    ) -> None:
        """存储会话摘要."""
        await self.store_memory(
            content=summary,
            memory_type="session_summary",
            metadata={
                "session_id": session_id,
                "task_type": task_type,
            },
        )

    async def get_relevant_experience(
        self, task_description: str, n: int = 3
    ) -> list[dict[str, Any]]:
        """获取与当前任务相关的历史经验."""
        return await self.retrieve_memories(
            query=task_description,
            n_results=n,
            memory_type="session_summary",
        )


# 全局实例
_memory_manager: ChromaMemoryManager | None = None


def get_memory_manager() -> ChromaMemoryManager:
    global _memory_manager
    if _memory_manager is None:
        _memory_manager = ChromaMemoryManager()
    return _memory_manager
