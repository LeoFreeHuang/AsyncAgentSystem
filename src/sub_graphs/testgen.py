"""测试用例生成 Agent 子图."""

from __future__ import annotations

from langgraph.checkpoint.base import BaseCheckpointSaver

from src.sub_graphs.base import create_testgen_subgraph

__all__ = ["build_testgen_graph"]


def build_testgen_graph(
    checkpointer: BaseCheckpointSaver | None = None,
    max_steps: int = 5,
):
    """构建测试生成 Agent 子图 (ReAct Loop)."""
    return create_testgen_subgraph(checkpointer, max_steps)
