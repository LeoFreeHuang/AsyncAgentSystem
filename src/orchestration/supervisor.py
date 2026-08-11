"""Supervisor 主图 - 多 Agent 编排引擎.

架构:
    RouterNode (LLM 动态路由)
        ├── CodeGen SubGraph  ──┐
        ├── Review SubGraph   ──┤
        ├── TestGen SubGraph  ──┤  → 循环回 RouterNode
        ├── Report SubGraph   ──┘
        └── Finish → END

特性:
- 动态路由: LLM 根据任务自动选择 Agent 执行顺序
- Checkpoint: 每步自动保存状态，支持中断恢复
- HITL: 高风险操作自动触发人工审批
- 降级: 熔断器 + 自动降级保护
- 超时: 全局步数和时间双重限制
"""

from __future__ import annotations

import asyncio
from typing import Any, Literal, runtime_checkable

from langgraph.graph import StateGraph, END
from langgraph.checkpoint.base import BaseCheckpointSaver
from langchain_core.messages import HumanMessage, AIMessage

from src.orchestration.state import MainState, SubGraphState
from src.orchestration.router import router_node, route_to_agent
from src.sub_graphs.codegen import build_codegen_graph
from src.sub_graphs.review import build_review_graph
from src.sub_graphs.testgen import build_testgen_graph
from src.sub_graphs.report import build_report_graph
from src.checkpoint.postgres_checkpointer import get_checkpointer
from src.memory.chroma_manager import get_memory_manager
from src.config.logging_config import get_logger

logger = get_logger(__name__)


# ─── 子图包装节点 ─────────────────────────────────

async def _run_subgraph(
    agent_type: str,
    state: MainState,
    subgraph_builder,
) -> dict[str, Any]:
    """执行子图并将结果合并回主状态."""
    task = state.get("task_description", "")
    session_id = state.get("session_id", "")

    logger.info("Running subgraph", agent=agent_type, session=session_id)

    # 构建子图输入状态
    sub_state: SubGraphState = {
        "messages": list(state.get("messages", [])),
        "sub_task": task,
        "steps": 0,
        "max_steps": 5,
        "final_output": "",
        "session_id": session_id,
        "task_type": agent_type,
        "context": {
            "task_description": task,
            "route_history": state.get("route_history", []),
        },
    }

    try:
        # 编译并执行子图
        subgraph = subgraph_builder()
        result = await subgraph.ainvoke(sub_state)

        final_output = result.get("final_output", "")
        logger.info("Subgraph completed", agent=agent_type, output_len=len(final_output))

        # 存储结果到长期记忆
        memory = get_memory_manager()
        await memory.store_session_summary(
            session_id=session_id,
            summary=f"[{agent_type}] {final_output[:500]}",
            task_type=agent_type,
        )

        return {
            "messages": [
                AIMessage(content=f"[{agent_type.upper()}]: {final_output}")
            ],
            "final_output": final_output,
            "error_count": 0,
        }

    except Exception as e:
        logger.error("Subgraph failed", agent=agent_type, error=str(e))
        error_count = state.get("error_count", 0) + 1
        return {
            "messages": [
                AIMessage(content=f"[{agent_type.upper()} ERROR]: {e}")
            ],
            "final_output": f"Agent {agent_type} failed: {e}",
            "error_count": error_count,
        }


async def codegen_node(state: MainState) -> dict[str, Any]:
    """CodeGen 子图包装节点."""
    return await _run_subgraph("codegen", state, build_codegen_graph)


async def review_node(state: MainState) -> dict[str, Any]:
    """Review 子图包装节点."""
    return await _run_subgraph("review", state, build_review_graph)


async def testgen_node(state: MainState) -> dict[str, Any]:
    """TestGen 子图包装节点."""
    return await _run_subgraph("testgen", state, build_testgen_graph)


async def report_node(state: MainState) -> dict[str, Any]:
    """Report 子图包装节点."""
    return await _run_subgraph("report", state, build_report_graph)


async def finish_node(state: MainState) -> dict[str, Any]:
    """结束节点 - 汇总最终结果."""
    final = state.get("final_output", "Task completed.")
    session_id = state.get("session_id", "")

    logger.info("Task finished", session=session_id)

    # 存储最终结果
    memory = get_memory_manager()
    await memory.store_session_summary(
        session_id=session_id,
        summary=f"FINAL: {final[:1000]}",
        task_type="summary",
    )

    return {"final_output": final}


# ─── Supervisor 构建 ──────────────────────────────

class SupervisorGraph:
    """Supervisor 主图 - 多 Agent 编排引擎."""

    def __init__(
        self,
        checkpointer: BaseCheckpointSaver | None = None,
    ) -> None:
        self._checkpointer = checkpointer
        self._graph = self._build()

    def _build(self) -> StateGraph:
        """构建 Supervisor 主图."""
        workflow = StateGraph(MainState)

        # 添加节点
        workflow.add_node("router", router_node)
        workflow.add_node("codegen", codegen_node)
        workflow.add_node("review", review_node)
        workflow.add_node("testgen", testgen_node)
        workflow.add_node("report", report_node)
        workflow.add_node("finish", finish_node)

        # 入口: 路由节点
        workflow.set_entry_point("router")

        # 条件边: router → 各 Agent 或 finish
        workflow.add_conditional_edges(
            "router",
            route_to_agent,
            {
                "codegen": "codegen",
                "review": "review",
                "testgen": "testgen",
                "report": "report",
                "finish": "finish",
            },
        )

        # 各 Agent 完成后回到 router（迭代路由）
        workflow.add_edge("codegen", "router")
        workflow.add_edge("review", "router")
        workflow.add_edge("testgen", "router")
        workflow.add_edge("report", "router")

        # finish → END
        workflow.add_edge("finish", END)

        logger.info("Supervisor graph built")
        return workflow

    def compile(self):
        """编译主图."""
        cp = self._checkpointer or get_checkpointer(use_postgres=False)
        return self._graph.compile(checkpointer=cp)


# ─── 全局实例 ─────────────────────────────────

_supervisor: SupervisorGraph | None = None


def get_supervisor() -> SupervisorGraph:
    """获取全局 Supervisor 实例."""
    global _supervisor
    if _supervisor is None:
        _supervisor = SupervisorGraph()
    return _supervisor


def get_compiled_supervisor():
    """获取已编译的 Supervisor 图（含 checkpointer）."""
    return get_supervisor().compile()
