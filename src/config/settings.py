"""全局配置管理 - 基于 pydantic-settings，支持 .env 环境变量注入."""

from __future__ import annotations

import os
from pathlib import Path
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """系统全局配置，所有值均可通过环境变量或 .env 文件覆盖."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # ========== Ollama LLM ==========
    ollama_base_url: str = "http://localhost:11434"
    ollama_model: str = "qwen2.5:9b"
    ollama_temperature: float = 0.1
    ollama_max_tokens: int = 4096
    ollama_timeout_seconds: int = 120

    # ========== Redis ==========
    redis_host: str = "localhost"
    redis_port: int = 6379
    redis_db: int = 0
    redis_stream_key: str = "agent:task:stream"
    redis_consumer_group: str = "agent-workers"
    redis_max_stream_length: int = 10000

    # ========== PostgreSQL Checkpointer ==========
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "agent_system"
    postgres_user: str = "agent"
    postgres_password: str = "agent_secret"

    @property
    def postgres_uri(self) -> str:
        return f"postgresql://{self.postgres_user}:{self.postgres_password}@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"

    # ========== ChromaDB 长期记忆 ==========
    chroma_persist_dir: str = "./data/chroma_db"
    chroma_collection_name: str = "agent_memory"

    # ========== Worker Pool ==========
    worker_pool_size: int = 2
    worker_semaphore_limit: int = 2
    worker_task_timeout_seconds: int = 600

    # ========== Rate Limit ==========
    rate_limit_requests: int = 50
    rate_limit_window_seconds: int = 1

    # ========== MCP Server ==========
    mcp_server_host: str = "localhost"
    mcp_server_port: int = 8765
    mcp_transport: Literal["sse", "stdio"] = "sse"

    # ========== HITL 人机协作 ==========
    hitl_enabled: bool = True
    hitl_timeout_seconds: int = 300
    hitl_approval_required_for: str = "sandbox_exec,file_delete,code_deploy"

    @property
    def approval_tools(self) -> list[str]:
        return [t.strip() for t in self.hitl_approval_required_for.split(",") if t.strip()]

    # ========== Degradation ==========
    degradation_enabled: bool = True
    llm_retry_max: int = 3
    llm_retry_backoff_seconds: int = 5
    fallback_model: str = "qwen2.5:3b"

    # ========== Paths ==========
    @property
    def base_dir(self) -> Path:
        return Path(__file__).resolve().parent.parent.parent

    @property
    def data_dir(self) -> Path:
        d = self.base_dir / "data"
        d.mkdir(parents=True, exist_ok=True)
        return d

    @property
    def sandbox_dir(self) -> Path:
        d = self.data_dir / "sandbox"
        d.mkdir(parents=True, exist_ok=True)
        return d


# 全局单例
_settings: Settings | None = None


def get_settings() -> Settings:
    """获取全局配置单例."""
    global _settings
    if _settings is None:
        _settings = Settings()
    return _settings
