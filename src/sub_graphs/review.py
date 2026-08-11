"""代码审查 Agent 子图."""

from __future__ import annotations

from langgraph.checkpoint.base import BaseCheckpointSaver

from src.sub_graphs.base import create_review_subgraph

__all__ = ["build_review_graph"]


def build_review_graph(
    checkpointer: BaseCheckpointSaver | None = None,
    max_steps: int = 5,
):
    """构建代码审查 Agent 子图 (ReAct Loop)."""
    return create_review_subgraph(checkpointer, max_steps)
