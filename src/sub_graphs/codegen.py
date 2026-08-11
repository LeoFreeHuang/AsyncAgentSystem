"""代码生成 Agent 子图.

封装 BaseSubGraphBuilder，提供便捷的构建接口。
"""

from __future__ import annotations

from langgraph.checkpoint.base import BaseCheckpointSaver

from src.sub_graphs.base import create_codegen_subgraph

__all__ = ["build_codegen_graph"]


def build_codegen_graph(
    checkpointer: BaseCheckpointSaver | None = None,
    max_steps: int = 5,
):
    """构建代码生成 Agent 子图 (ReAct Loop).

    Args:
        checkpointer: LangGraph 检查点
        max_steps: ReAct 最大循环步数
    """
    return create_codegen_subgraph(checkpointer, max_steps)
