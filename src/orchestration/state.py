"""全局状态 Schema 定义.

定义主图 (Supervisor) 和子图共用的状态结构。
基于 LangGraph StateGraph 的 TypedDict + Annotated 机制。
"""

from __future__ import annotations

import operator
from typing import Annotated, Any, TypedDict, Literal

from langgraph.graph.message import add_messages
from langchain_core.messages import BaseMessage


class MainState(TypedDict, total=False):
    """主图 Supervisor 全局状态.

    字段说明:
    - messages: 全量消息历史（使用 add_messages reducer 自动追加）
    - session_id: 会话唯一标识
    - user_id: 用户标识
    - task_description: 原始任务描述
    - task_type: 任务类型 (codegen/review/testgen/report)
    - current_agent: 当前正在执行的 Agent 名称
    - route_history: 路由历史记录
    - final_output: 最终产出物
    - error_count: 错误计数（用于降级判断）
    - degradation_level: 当前降级等级
    - pending_approval: 是否有待审批项
    - step_count: 全局步数计数
    - max_steps: 最大步数限制
    """

    # 消息历史（自动追加合并）
    messages: Annotated[list[BaseMessage], add_messages]

    # 会话信息
    session_id: str
    user_id: str
    task_description: str
    task_type: str  # codegen | review | testgen | report

    # 调度信息
    current_agent: str
    route_history: list[str]

    # 产出物
    final_output: str

    # 监控与降级
    error_count: int
    degradation_level: str

    # HITL
    pending_approval: bool

    # 步数控制
    step_count: int
    max_steps: int


class SubGraphState(TypedDict, total=False):
    """子图局部状态.

    每个子图 (CodeGen, Review, TestGen, Report) 复用此 Schema。
    通过 messages 在 Agent ↔ Tool 之间传递信息。
    """

    # 消息历史
    messages: Annotated[list[BaseMessage], add_messages]

    # 子任务描述
    sub_task: str

    # 当前步数 (ReAct loop 内部计数)
    steps: int

    # 最大步数
    max_steps: int

    # 最终产出物
    final_output: str

    # 父图传入的上下文
    session_id: str
    task_type: str
    context: dict[str, Any]  # 父图传入的额外上下文


def create_initial_main_state(
    session_id: str,
    task_description: str,
    task_type: str,
    user_id: str = "",
    max_steps: int = 20,
) -> MainState:
    """创建初始主图状态."""
    return MainState(
        messages=[],
        session_id=session_id,
        user_id=user_id,
        task_description=task_description,
        task_type=task_type,
        current_agent="",
        route_history=[],
        final_output="",
        error_count=0,
        degradation_level="normal",
        pending_approval=False,
        step_count=0,
        max_steps=max_steps,
    )
