"""Ollama 客户端封装 - 支持自动降级、重试、超时控制."""

from __future__ import annotations

import asyncio
from typing import Any

from langchain_ollama import ChatOllama
from langchain_core.language_models import BaseChatModel
from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception_type,
    before_sleep_log,
)

from src.config.logging_config import get_logger
from src.config.settings import get_settings

logger = get_logger(__name__)


class OllamaClient:
    """Ollama LLM 客户端，封装重试、降级、超时逻辑."""

    def __init__(self, model: str | None = None) -> None:
        settings = get_settings()
        self._settings = settings
        self._model_name = model or settings.ollama_model
        self._fallback_model = settings.fallback_model
        self._primary: BaseChatModel | None = None
        self._fallback: BaseChatModel | None = None
        self._current_model: str = self._model_name
        self._lock = asyncio.Lock()
        self._primary_healthy = True

    def _build_chat(self, model: str, timeout: int) -> ChatOllama:
        return ChatOllama(
            model=model,
            base_url=self._settings.ollama_base_url,
            temperature=self._settings.ollama_temperature,
            num_predict=self._settings.ollama_max_tokens,
            timeout=timeout,
            streaming=False,
        )

    @property
    def primary(self) -> BaseChatModel:
        if self._primary is None:
            self._primary = self._build_chat(
                self._model_name, self._settings.ollama_timeout_seconds
            )
        return self._primary

    @property
    def fallback(self) -> BaseChatModel:
        if self._fallback is None:
            self._fallback = self._build_chat(
                self._fallback_model, self._settings.ollama_timeout_seconds * 2
            )
        return self._fallback

    @property
    def current_model_name(self) -> str:
        return self._current_model

    async def health_check(self) -> bool:
        """检查主模型是否可用."""
        try:
            await self.primary.ainvoke("ping")
            return True
        except Exception:
            return False

    async def invoke_with_degradation(
        self,
        messages: list[Any],
        **kwargs: Any,
    ) -> Any:
        """带自动降级的推理调用.

        流程:
        1. 尝试主模型 (最多 retry_max 次指数退避重试)
        2. 主模型失败 → 自动降级到 fallback 模型
        3. 降级模型也失败 → 抛出异常
        """
        settings = self._settings

        # 尝试主模型
        for attempt in range(1, settings.llm_retry_max + 1):
            try:
                result = await asyncio.wait_for(
                    self.primary.ainvoke(messages, **kwargs),
                    timeout=settings.ollama_timeout_seconds,
                )
                self._current_model = self._model_name
                return result
            except asyncio.TimeoutError:
                logger.warning(
                    "LLM primary timeout",
                    attempt=attempt,
                    max_retries=settings.llm_retry_max,
                    model=self._model_name,
                )
                if attempt < settings.llm_retry_max:
                    backoff = settings.llm_retry_backoff_seconds * (2 ** (attempt - 1))
                    await asyncio.sleep(backoff)
            except Exception as e:
                logger.warning(
                    "LLM primary error",
                    attempt=attempt,
                    error=str(e),
                    model=self._model_name,
                )
                if attempt < settings.llm_retry_max:
                    backoff = settings.llm_retry_backoff_seconds * (2 ** (attempt - 1))
                    await asyncio.sleep(backoff)

        # 降级到 fallback 模型
        if settings.degradation_enabled:
            logger.warning(
                "Degrading to fallback model",
                fallback_model=self._fallback_model,
            )
            try:
                result = await asyncio.wait_for(
                    self.fallback.ainvoke(messages, **kwargs),
                    timeout=settings.ollama_timeout_seconds * 2,
                )
                self._current_model = self._fallback_model
                return result
            except Exception as e:
                logger.error("Fallback model also failed", error=str(e))
                raise RuntimeError(
                    f"Both primary ({self._model_name}) and fallback "
                    f"({self._fallback_model}) models failed"
                ) from e

        raise RuntimeError(f"LLM {self._model_name} failed after all retries")


# 全局客户端实例
_ollama_client: OllamaClient | None = None


def get_ollama_client(model: str | None = None) -> OllamaClient:
    global _ollama_client
    if _ollama_client is None or model is not None:
        _ollama_client = OllamaClient(model=model)
    return _ollama_client
