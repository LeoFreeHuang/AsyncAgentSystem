"""PostgreSQL Checkpointer - LangGraph 检查点持久化.

支持:
- 图状态检查点恢复
- 多用户会话隔离
- HITL 中断/恢复
"""

from __future__ import annotations

from typing import Any

from langgraph.checkpoint.base import BaseCheckpointSaver
from langgraph.checkpoint.sqlite import SqliteSaver
from langgraph.checkpoint.postgres import PostgresSaver

from src.config.logging_config import get_logger
from src.config.settings import get_settings

logger = get_logger(__name__)


class CheckpointManager:
    """检查点管理器 - 封装 LangGraph checkpointer.

    策略:
    - 生产环境: PostgreSQL (通过 PostgresSaver)
    - 开发/单机: SQLite (通过 SqliteSaver)
    """

    def __init__(self, use_postgres: bool = True) -> None:
        self._use_postgres = use_postgres
        self._checkpointer: BaseCheckpointSaver | None = None

    @property
    def checkpointer(self) -> BaseCheckpointSaver:
        if self._checkpointer is None:
            self._checkpointer = self._create_checkpointer()
        return self._checkpointer

    def _create_checkpointer(self) -> BaseCheckpointSaver:
        settings = get_settings()

        if self._use_postgres:
            try:
                checkpointer = PostgresSaver.from_conn_string(
                    settings.postgres_uri
                )
                checkpointer.setup()
                logger.info(
                    "Postgres checkpointer initialized",
                    host=settings.postgres_host,
                )
                return checkpointer
            except Exception as e:
                logger.warning(
                    "Postgres unavailable, falling back to SQLite",
                    error=str(e),
                )
                # 降级到 SQLite
                pass

        # SQLite 作为 fallback
        db_path = settings.data_dir / "checkpoints.db"
        checkpointer = SqliteSaver.from_conn_string(str(db_path))
        logger.info("SQLite checkpointer initialized", path=str(db_path))
        return checkpointer

    async def close(self) -> None:
        """关闭检查点连接."""
        if self._checkpointer is not None:
            # SqliteSaver/PostgresSaver 的 close 方法
            if hasattr(self._checkpointer, "close"):
                self._checkpointer.close()
            self._checkpointer = None


# 全局管理实例
_checkpoint_manager: CheckpointManager | None = None


def get_checkpoint_manager(use_postgres: bool = True) -> CheckpointManager:
    global _checkpoint_manager
    if _checkpoint_manager is None:
        _checkpoint_manager = CheckpointManager(use_postgres=use_postgres)
    return _checkpoint_manager


def get_checkpointer(use_postgres: bool = True) -> BaseCheckpointSaver:
    """便捷函数: 直接获取 checkpointer 实例."""
    return get_checkpoint_manager(use_postgres).checkpointer
