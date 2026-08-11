"""MCP 工具定义 - 向量检索.

基于 ChromaDB 的代码语义检索能力。
"""

from __future__ import annotations

from typing import Any

from src.config.logging_config import get_logger

logger = get_logger(__name__)

TOOL_DEFINITIONS = [
    {
        "name": "vecdb_search",
        "description": "在向量数据库中语义搜索相似代码/文档",
        "parameters": {
            "type": "object",
            "properties": {
                "query": {"type": "string", "description": "搜索查询"},
                "top_k": {"type": "integer", "default": 5, "description": "返回结果数"},
                "filter_type": {
                    "type": "string",
                    "enum": ["code", "doc", "test", "all"],
                    "default": "all",
                },
            },
            "required": ["query"],
        },
    },
    {
        "name": "vecdb_index_code",
        "description": "将代码段索引到向量数据库",
        "parameters": {
            "type": "object",
            "properties": {
                "code": {"type": "string", "description": "代码内容"},
                "metadata": {"type": "object", "description": "元数据（文件名、语言等）"},
            },
            "required": ["code"],
        },
    },
]


class VectorSearchTools:
    """向量检索工具集 - 封装 ChromaDB 操作."""

    def __init__(self) -> None:
        self._collection = None
        self._initialized = False

    async def _ensure_initialized(self) -> None:
        """延迟初始化 ChromaDB 连接."""
        if self._initialized:
            return
        try:
            import chromadb
            from src.config.settings import get_settings

            settings = get_settings()
            client = chromadb.PersistentClient(path=settings.chroma_persist_dir)
            self._collection = client.get_or_create_collection(
                name=settings.chroma_collection_name,
                metadata={"hnsw:space": "cosine"},
            )
            self._initialized = True
            logger.info("ChromaDB initialized")
        except Exception as e:
            logger.error("Failed to initialize ChromaDB", error=str(e))
            self._initialized = True  # 标记为已尝试，避免反复重试

    async def execute(self, tool_name: str, params: dict[str, Any]) -> str:
        await self._ensure_initialized()

        if tool_name == "vecdb_search":
            return await self._search(params)
        elif tool_name == "vecdb_index_code":
            return await self._index_code(params)
        else:
            return f"Unknown tool: {tool_name}"

    async def _search(self, params: dict) -> str:
        if self._collection is None:
            return "Error: ChromaDB not available"

        query = params["query"]
        top_k = params.get("top_k", 5)
        filter_type = params.get("filter_type", "all")

        where_filter = None
        if filter_type != "all":
            where_filter = {"type": filter_type}

        try:
            results = self._collection.query(
                query_texts=[query],
                n_results=top_k,
                where=where_filter,
            )
            if not results["documents"] or not results["documents"][0]:
                return f"No results found for: {query}"

            items = []
            for i, doc in enumerate(results["documents"][0]):
                metadata = results["metadatas"][0][i] if results["metadatas"] else {}
                distance = results["distances"][0][i] if results["distances"] else 0
                items.append(
                    f"  [{i+1}] score={1-distance:.3f} | {metadata.get('filename', '?')}\n"
                    f"      {doc[:200]}..."
                )
            return "\n".join(items)
        except Exception as e:
            return f"Search error: {e}"

    async def _index_code(self, params: dict) -> str:
        if self._collection is None:
            return "Error: ChromaDB not available"

        code = params["code"]
        metadata = params.get("metadata", {})
        doc_id = metadata.get("id", str(hash(code)))

        try:
            self._collection.upsert(
                documents=[code],
                metadatas=[{**metadata, "type": metadata.get("type", "code")}],
                ids=[doc_id],
            )
            return f"Indexed code segment: {doc_id}"
        except Exception as e:
            return f"Index error: {e}"


# 全局实例
_vec_tools: VectorSearchTools | None = None


def get_vec_tools() -> VectorSearchTools:
    global _vec_tools
    if _vec_tools is None:
        _vec_tools = VectorSearchTools()
    return _vec_tools
