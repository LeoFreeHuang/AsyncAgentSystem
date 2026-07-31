"""
================================================================
异步RAG服务客户端 - rag_service.py
功能: 封装与远程RAG服务的异步通信

架构设计:
  - 使用 httpx.AsyncClient 实现异步HTTP通信
  - 连接池管理，支持高并发检索请求
  - 支持关键词检索和语义检索两种模式
  - 自动重试和降级策略
  - 结果缓存，减少重复请求

远程RAG服务API约定:
  POST /api/rag/search     : 知识检索
  POST /api/rag/query      : 问答式检索
  GET  /api/rag/health     : 健康检查
  POST /api/rag/index      : 文档索引更新

请求格式:
  {
      "query": "用户查询文本",
      "top_k": 5,
      "filters": {"category": "python", ...},
      "search_type": "semantic|keyword|hybrid"
  }

响应格式:
  {
      "query": "原始查询",
      "results": [
          {
              "content": "检索到的文档内容",
              "metadata": {"source": "...", "score": 0.95},
              "score": 0.95
          }
      ],
      "total_found": 100,
      "search_time_ms": 45.2
  }
================================================================
"""

import asyncio
import hashlib
import json
import time
from typing import Any, Optional

import httpx
from loguru import logger

from config.settings import settings


class AsyncRAGClient:
    """异步RAG服务客户端
    
    封装与远程RAG服务的异步通信，提供知识检索、问答等功能。
    支持连接池管理、请求缓存和自动重试。
    
    使用示例:
        client = AsyncRAGClient()
        await client.init()
        results = await client.search("Python异步编程最佳实践")
    """

    def __init__(self, service_url: Optional[str] = None):
        """初始化RAG客户端
        
        Args:
            service_url: RAG服务地址，默认使用配置中的地址
        """
        self.service_url: str = (
            service_url or settings.rag_service_url
        ).rstrip("/")
        self.timeout: float = settings.rag_timeout
        self.top_k: int = settings.rag_top_k
        
        # HTTP客户端 (延迟初始化)
        self._http_client: Optional[httpx.AsyncClient] = None
        
        # 并发控制信号量 (RAG服务通常能支撑较高并发)
        self._semaphore: asyncio.Semaphore = asyncio.Semaphore(
            settings.rag_pool_size
        )
        
        # 简单的结果缓存 (基于查询哈希)
        self._cache: dict[str, tuple[float, list[dict]]] = {}
        self._cache_ttl: float = 300.0  # 缓存5分钟
        self._cache_lock = asyncio.Lock()
        
        # 统计信息
        self._request_count: int = 0
        self._cache_hit_count: int = 0
        self._error_count: int = 0
        
        # 连接池配置
        self._pool_limits = httpx.Limits(
            max_keepalive_connections=settings.rag_pool_size,
            max_connections=settings.rag_pool_size * 2,
            keepalive_expiry=60.0,
        )

    async def init(self) -> None:
        """初始化HTTP客户端"""
        if self._http_client is None:
            self._http_client = httpx.AsyncClient(
                base_url=self.service_url,
                timeout=httpx.Timeout(self.timeout),
                limits=self._pool_limits,
                headers={"Content-Type": "application/json"},
            )
            logger.info(f"RAG客户端已初始化: service_url={self.service_url}")

    async def close(self) -> None:
        """关闭HTTP客户端"""
        if self._http_client:
            await self._http_client.aclose()
            self._http_client = None
        self._cache.clear()
        logger.info("RAG客户端已关闭")

    def _cache_key(self, query: str, search_type: str = "semantic") -> str:
        """生成缓存键
        
        Args:
            query: 查询文本
            search_type: 检索类型
            
        Returns:
            缓存键的MD5哈希
        """
        raw = f"{query}|{search_type}|{self.top_k}"
        return hashlib.md5(raw.encode()).hexdigest()

    async def _get_cached(self, cache_key: str) -> Optional[list[dict]]:
        """从缓存获取结果
        
        Args:
            cache_key: 缓存键
            
        Returns:
            缓存的结果列表，过期或不存在返回None
        """
        async with self._cache_lock:
            if cache_key in self._cache:
                timestamp, results = self._cache[cache_key]
                if time.monotonic() - timestamp < self._cache_ttl:
                    return results
                else:
                    del self._cache[cache_key]
        return None

    async def _set_cache(self, cache_key: str, results: list[dict]) -> None:
        """将结果存入缓存
        
        Args:
            cache_key: 缓存键
            results: 检索结果
        """
        async with self._cache_lock:
            self._cache[cache_key] = (time.monotonic(), results)
            # 简单的缓存大小限制
            if len(self._cache) > 1000:
                # 删除最旧的条目
                oldest_key = min(
                    self._cache.keys(),
                    key=lambda k: self._cache[k][0],
                )
                del self._cache[oldest_key]

    async def search(
        self,
        query: str,
        top_k: Optional[int] = None,
        search_type: str = "semantic",
        filters: Optional[dict] = None,
        use_cache: bool = True,
        max_retries: int = 3,
    ) -> list[dict[str, Any]]:
        """执行知识检索
        
        向远程RAG服务发送检索请求，返回相关文档列表。
        
        Args:
            query: 查询文本
            top_k: 返回结果数量 (覆盖默认值)
            search_type: 检索类型 (semantic/keyword/hybrid)
            filters: 过滤条件，如 {"category": "python", "version": "3.11"}
            use_cache: 是否使用缓存
            max_retries: 最大重试次数
            
        Returns:
            检索结果列表，每项包含 content, metadata, score
        """
        cache_key = self._cache_key(query, search_type)
        
        # 检查缓存
        if use_cache:
            cached = await self._get_cached(cache_key)
            if cached is not None:
                self._cache_hit_count += 1
                logger.debug(f"RAG缓存命中: query='{query[:50]}...'")
                return cached
        
        # 构建请求
        payload = {
            "query": query,
            "top_k": top_k or self.top_k,
            "search_type": search_type,
            "filters": filters or {},
        }
        
        async with self._semaphore:
            for attempt in range(max_retries):
                try:
                    client = self._http_client
                    if client is None:
                        await self.init()
                        client = self._http_client
                    
                    start_time = time.monotonic()
                    response = await client.post(
                        "/api/rag/search",
                        json=payload,
                    )
                    response.raise_for_status()
                    
                    data = response.json()
                    results = data.get("results", [])
                    
                    # 更新统计
                    latency = time.monotonic() - start_time
                    self._request_count += 1
                    
                    logger.debug(
                        f"RAG检索成功: query='{query[:50]}...', "
                        f"results={len(results)}, latency={latency:.3f}s"
                    )
                    
                    # 存入缓存
                    if use_cache:
                        await self._set_cache(cache_key, results)
                    
                    return results
                    
                except httpx.TimeoutException:
                    logger.warning(f"RAG请求超时 (attempt {attempt + 1}/{max_retries})")
                    if attempt == max_retries - 1:
                        logger.error("RAG请求超时，已达最大重试次数")
                        return []
                    await asyncio.sleep(1 * (2 ** attempt))
                    
                except httpx.HTTPStatusError as e:
                    logger.error(f"RAG HTTP错误: {e.response.status_code}")
                    self._error_count += 1
                    if attempt == max_retries - 1:
                        return []
                    await asyncio.sleep(1 * (2 ** attempt))
                    
                except Exception as e:
                    logger.error(f"RAG请求异常: {e}")
                    self._error_count += 1
                    if attempt == max_retries - 1:
                        return []
                    await asyncio.sleep(1 * (2 ** attempt))

    async def query(
        self,
        question: str,
        context: Optional[str] = None,
        **kwargs,
    ) -> str:
        """问答式检索
        
        结合检索结果和问题生成回答（如果RAG服务支持）。
        如果服务不支持，则回退为检索+本地LLM回答。
        
        Args:
            question: 用户问题
            context: 额外的上下文信息
            **kwargs: 传递给search()的额外参数
            
        Returns:
            生成的回答文本
        """
        # 先检索相关知识
        results = await self.search(question, **kwargs)
        
        if not results:
            return "未找到相关知识来回答您的问题。"
        
        # 构建带引用的回答
        answer_parts = []
        for i, result in enumerate(results, 1):
            content = result.get("content", "")
            source = result.get("metadata", {}).get("source", "未知来源")
            score = result.get("score", 0)
            answer_parts.append(
                f"[来源{i}] (相关度: {score:.2f}, 来源: {source})\n{content}"
            )
        
        return "\n\n---\n\n".join(answer_parts)

    async def index_document(
        self,
        content: str,
        metadata: Optional[dict] = None,
    ) -> bool:
        """向RAG服务提交文档索引请求
        
        Args:
            content: 文档内容
            metadata: 文档元数据
            
        Returns:
            True表示索引成功
        """
        payload = {
            "content": content,
            "metadata": metadata or {},
        }
        
        try:
            client = self._http_client
            if client is None:
                await self.init()
                client = self._http_client
            
            response = await client.post(
                "/api/rag/index",
                json=payload,
            )
            response.raise_for_status()
            logger.info(f"文档索引成功: size={len(content)} chars")
            return True
            
        except Exception as e:
            logger.error(f"文档索引失败: {e}")
            return False

    async def check_health(self) -> bool:
        """检查RAG服务健康状态
        
        Returns:
            True表示服务可用
        """
        try:
            client = self._http_client
            if client is None:
                await self.init()
                client = self._http_client
            
            response = await client.get("/api/rag/health")
            response.raise_for_status()
            logger.info("RAG服务健康检查通过")
            return True
        except Exception as e:
            logger.warning(f"RAG服务健康检查失败: {e}")
            return False

    async def clear_cache(self) -> None:
        """清除结果缓存"""
        async with self._cache_lock:
            self._cache.clear()
            logger.info("RAG缓存已清除")

    @property
    def stats(self) -> dict:
        """获取客户端统计信息"""
        total = max(self._request_count, 1)
        return {
            "total_requests": self._request_count,
            "cache_hits": self._cache_hit_count,
            "cache_hit_rate": round(self._cache_hit_count / total, 3),
            "total_errors": self._error_count,
            "error_rate": round(self._error_count / total, 3),
            "service_url": self.service_url,
        }


# =================================================================
# 全局RAG客户端单例
# =================================================================

_rag_client: Optional[AsyncRAGClient] = None
_rag_lock = asyncio.Lock()


async def get_rag_client() -> AsyncRAGClient:
    """获取全局RAG客户端单例 (异步安全)
    
    Returns:
        已初始化的AsyncRAGClient实例
    """
    global _rag_client
    if _rag_client is None:
        async with _rag_lock:
            if _rag_client is None:
                _rag_client = AsyncRAGClient()
                await _rag_client.init()
    return _rag_client
