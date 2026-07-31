"""
================================================================
RAG检索工具模块 - rag_tools.py
功能: 提供远程知识库检索和查询的工具函数

工具列表:
  1. search_knowledge_base     - 知识库检索
  2. query_technical_docs      - 技术文档查询
  3. retrieve_best_practices   - 最佳实践检索
  4. summarize_search_results  - 搜索结果摘要
================================================================
"""

from typing import Any, Optional

from langchain_core.tools import tool
from loguru import logger


# RAG客户端将在运行时通过依赖注入获取
# 这里定义工具函数的签名和实现


@tool
async def search_knowledge_base(
    query: str,
    top_k: int = 5,
    search_type: str = "semantic",
    category: Optional[str] = None,  # 通过依赖注入传入
) -> str:
    """在知识库中检索相关信息
    
    通用知识库检索工具，支持语义检索和关键词检索。
    检索范围覆盖技术文档、API参考、最佳实践等。
    
    Args:
        query: 检索查询文本
        top_k: 返回结果数量
        search_type: 检索类型 (semantic/keyword/hybrid)
        category: 按类别过滤 (python/javascript/api/best_practice)
        rag_client: RAG客户端实例(依赖注入)
        
    Returns:
        检索结果列表及元信息
    """
    results = []
    
    try:
        if _rag_client is not None:
            # 使用远程RAG服务检索
            filters = {}
            if category:
                filters["category"] = category
            
            results = await _rag_client.search(
                query=query,
                top_k=top_k,
                search_type=search_type,
                filters=filters,
            )
        else:
            # 降级: 返回提示信息
            logger.warning("RAG客户端未初始化，使用本地降级检索")
            results = [{
                "content": "RAG服务当前不可用。请检查远程RAG服务状态或稍后重试。",
                "metadata": {"source": "system", "score": 1.0},
                "score": 1.0,
            }]
    
    except Exception as e:
        logger.error(f"知识库检索失败: {e}")
        results = [{
            "content": f"检索过程中出现错误: {str(e)}",
            "metadata": {"source": "error", "score": 0},
            "score": 0,
        }]
    
    
    return {
        "tool": "search_knowledge_base",
        "query": query,
        "results": results,
        "total_results": len(results),
        "search_type": search_type,
        "summary": f"检索 '{query[:50]}...' 返回 {len(results)} 条结果",
    }


@tool
async def query_technical_docs(
    technology: str,
    topic: str,
    version: Optional[str] = None,
) -> str:
    """查询特定技术的文档
    
    针对特定技术栈查询官方文档和参考资料。
    
    Args:
        technology: 技术名称 (如 python, fastapi, langgraph)
        topic: 查询主题 (如 async, middleware, testing)
        version: 版本号 (可选)
        rag_client: RAG客户端实例
        
    Returns:
        文档检索结果
    """
    # 构建精确的查询语句
    version_str = f" {version}" if version else ""
    query = f"{technology}{version_str} {topic} 官方文档 使用指南"
    
    results = await search_knowledge_base(
        query=query,
        top_k=3,
        search_type="semantic",
        category=technology.lower(),
    )
    
    # 补充返回技术特定的信息
    results["technology"] = technology
    results["topic"] = topic
    results["version"] = version
    
    return results


@tool
async def retrieve_best_practices(
    scenario: str,
    language: str = "python",
) -> str:
    """检索特定场景的最佳实践
    
    查询编码规范、设计模式和架构最佳实践。
    
    Args:
        scenario: 场景描述 (如 async_programming, error_handling, api_design)
        language: 编程语言
        rag_client: RAG客户端实例
        
    Returns:
        最佳实践检索结果
    """
    query = f"{language} {scenario.replace('_', ' ')} 最佳实践 设计模式 编码规范"
    
    results = await search_knowledge_base(
        query=query,
        top_k=5,
        search_type="hybrid",  # 混合检索以获得更全面的结果
        category="best_practice",
    )
    
    # 添加最佳实践摘要
    if results.get("results"):
        practice_summaries = [
            r.get("content", "")[:200] 
            for r in results["results"][:3]
        ]
        results["practice_summaries"] = practice_summaries
    
    results["scenario"] = scenario
    results["language"] = language
    
    return results


@tool
async def summarize_search_results(
    search_results: list[dict],
    max_length: int = 500,
) -> str:
    """对搜索结果进行摘要
    
    将多个检索结果合并浓缩为简洁的摘要。
    帮助LLM在有限的上下文窗口中高效利用检索信息。
    
    Args:
        search_results: 搜索结果列表
        max_length: 摘要最大长度(字符数)
        
    Returns:
        摘要结果
    """
    if not search_results:
        return {
            "tool": "summarize_search_results",
            "summary": "无搜索结果",
            "sources": [],
        }
    
    # 按相关度排序
    sorted_results = sorted(
        search_results,
        key=lambda x: x.get("score", 0),
        reverse=True,
    )
    
    # 提取关键信息
    sources = []
    summary_parts = []
    total_length = 0
    
    for r in sorted_results:
        content = r.get("content", "")
        source = r.get("metadata", {}).get("source", "未知来源")
        score = r.get("score", 0)
        
        if total_length + len(content) > max_length:
            # 截断以符合长度限制
            remaining = max_length - total_length
            if remaining > 50:
                summary_parts.append(content[:remaining] + "...")
            break
        
        summary_parts.append(content)
        total_length += len(content)
        sources.append({
            "source": source,
            "score": score,
        })
    
    
    return {
        "tool": "summarize_search_results",
        "summary": "\n\n".join(summary_parts),
        "original_count": len(search_results),
        "included_count": len(summary_parts),
        "sources": sources,
    }


# =================================================================
# 模块级 RAG 客户端引用 (通过 set_rag_client 注入)
# =================================================================

_rag_client = None

def set_rag_client(client):
    """注入 RAG 客户端实例, 供工具函数使用"""
    global _rag_client
    _rag_client = client

# =================================================================
# 工具列表 - 供 create_react_agent 直接使用
# =================================================================

RAG_AGENT_TOOLS = [
    search_knowledge_base,
    query_technical_docs,
    retrieve_best_practices,
    summarize_search_results,
]
