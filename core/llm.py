"""
================================================================
LLM客户端模块 - llm.py (LangChain优化版)
功能: 基于 langchain_ollama 的 ChatOllama 封装

架构改进:
  - 使用 ChatOllama 替代原始 httpx 客户端
  - LangChain 内置异步支持、连接池、重试机制
  - 统一使用 LangChain 消息类型 (SystemMessage, HumanMessage)
  - 单例模式，并发安全

使用示例:
    client = await get_llm_client()
    from langchain_core.messages import HumanMessage
    response = await client.invoke([HumanMessage(content="Hello")])
================================================================
"""

import asyncio
from typing import Any, Optional

from langchain_ollama import ChatOllama
from langchain_core.messages import BaseMessage, HumanMessage, SystemMessage
from loguru import logger

from config.settings import settings


class LLMClient:
    """LLM客户端 - ChatOllama 封装

    ChatOllama 是 langchain_ollama 提供的官方 Ollama 集成，
    内部使用 httpx 实现异步HTTP通信，自带连接池管理、
    自动重试、流式输出等功能。

    并发安全:
        ChatOllama 内部是线程/协程安全的，多协程可共享同一实例。
    """

    def __init__(self):
        self._model: Optional[ChatOllama] = None
        self._init_lock = asyncio.Lock()

    def _create_model(self) -> ChatOllama:
        """创建 ChatOllama 实例

        ChatOllama 关键参数:
        - model: Ollama模型名称 (qwen3.5:9b)
        - base_url: Ollama服务地址
        - temperature: 生成温度，代码任务建议低温度
        - num_predict: 最大生成token数
        - num_ctx: 上下文窗口大小 (4K适合代码任务)
        - timeout: 请求超时
        """
        return ChatOllama(
            model=settings.ollama_model,
            base_url=settings.ollama_base_url,
            temperature=settings.llm_temperature,
            num_predict=settings.llm_max_tokens,
            timeout=int(settings.ollama_timeout),
            num_ctx=4096,
        )

    @property
    def model(self) -> ChatOllama:
        """获取 ChatOllama 实例（需先 await init()）"""
        if self._model is None:
            self._model = self._create_model()
        return self._model

    async def init(self) -> None:
        """异步初始化LLM客户端"""
        async with self._init_lock:
            if self._model is None:
                self._model = self._create_model()
                logger.info(f"LLM客户端已初始化: model={settings.ollama_model}")

    async def invoke(
        self,
        messages: list[BaseMessage],
        **kwargs,
    ) -> str:
        """调用LLM并返回文本响应

        Args:
            messages: LangChain消息列表 (HumanMessage, SystemMessage, AIMessage等)
            **kwargs: 传递给 ainvoke 的额外参数

        Returns:
            LLM生成的响应文本
        """
        if self._model is None:
            await self.init()
        response = await self._model.ainvoke(messages, **kwargs)
        return response.content

    async def invoke_with_system(
        self,
        prompt: str,
        system_prompt: str = "",
    ) -> str:
        """带系统提示词的单轮调用

        Args:
            prompt: 用户提示
            system_prompt: 系统提示词

        Returns:
            LLM响应文本
        """
        messages = []
        if system_prompt:
            messages.append(SystemMessage(content=system_prompt))
        messages.append(HumanMessage(content=prompt))
        return await self.invoke(messages)

    async def check_health(self) -> bool:
        """检查LLM服务健康状态

        Returns:
            True表示服务可用
        """
        try:
            if self._model is None:
                self._model = self._create_model()
            test_msg = [HumanMessage(content="ping")]
            # ChatOllama 不支持在 ainvoke 时传 max_tokens, 使用默认配置即可
            await self._model.ainvoke(test_msg)
            logger.info("LLM健康检查通过")
            return True
        except Exception as e:
            logger.error(f"LLM健康检查失败: {e}")
            return False

    async def close(self) -> None:
        """关闭LLM客户端 (ChatOllama内部管理连接，通常无需手动关闭)"""
        self._model = None
        logger.info("LLM客户端已关闭")

    @property
    def stats(self) -> dict[str, Any]:
        """获取客户端统计信息"""
        return {
            "model": settings.ollama_model,
            "base_url": settings.ollama_base_url,
            "temperature": settings.llm_temperature,
            "max_tokens": settings.llm_max_tokens,
        }


# =================================================================
# 全局LLM客户端单例
# =================================================================

_llm_client: Optional[LLMClient] = None
_client_lock = asyncio.Lock()


async def get_llm_client() -> LLMClient:
    """获取全局LLM客户端单例 (异步安全)

    Returns:
        已初始化的 LLMClient 实例
    """
    global _llm_client
    if _llm_client is None:
        async with _client_lock:
            if _llm_client is None:
                _llm_client = LLMClient()
                await _llm_client.init()
    return _llm_client

