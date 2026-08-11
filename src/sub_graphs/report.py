"""测试报告分析 Agent 子图."""

from __future__ import annotations

from langgraph.checkpoint.base import BaseCheckpointSaver

from src.sub_graphs.base import create_report_subgraph

__all__ = ["build_report_graph"]


def build_report_graph(
    checkpointer: BaseCheckpointSaver | None = None,
    max_steps: int = 5,
):
    """构建报告分析 Agent 子图 (ReAct Loop)."""
    return create_report_subgraph(checkpointer, max_steps)
