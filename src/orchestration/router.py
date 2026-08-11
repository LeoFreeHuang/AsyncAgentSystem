"""动态路由节点 - LLM 驱动的任务分发决策.

根据任务描述和上下文，决策应该调用哪个 Agent 子图。
支持: 单 Agent 执行、多 Agent 串行协作、条件路由。
"""

from __future__ import annotations

from typing import Any, Literal

from langchain_core.messages import HumanMessage, SystemMessage, AIMessage

from src.orchestration.state import MainState
from src.llm.ollama_client import get_ollama_client
from src.config.logging_config import get_logger

logger = get_logger(__name__)

# 路由决策提示词
ROUTER_SYSTEM_PROMPT = """你是一个智能任务路由器。根据任务描述，决定下一步应该由哪个 Agent 执行。

可选 Agent:
- codegen: 代码生成 - 编写新代码、修改代码、实现功能
- review: 代码审查 - 审查代码质量、安全性、最佳实践
- testgen: 测试生成 - 编写测试用例、单元测试、集成测试
- report: 报告分析 - 分析测试结果、生成报告、根因分析
- finish: 所有任务完成，输出最终结果

路由原则:
1. 先理解任务全貌，再决定第一步
2. 代码生成完成后通常需要审查和测试
3. 如果任务明确只需要一种能力，直接路由到对应 Agent
4. 复杂任务可能需要多个 Agent 串行协作
5. 任务全部完成时路由到 finish

当前任务: {task_description}
已完成步骤: {route_history}
当前状态: {current_state}

请只输出下一个 Agent 名称 (codegen/review/testgen/report/finish)，不要输出其他内容。"""


async def router_node(state: MainState) -> dict[str, Any]:
    """动态路由节点 - LLM 决策下一步执行哪个子图.

    在 Supervisor 主图中被调用，返回路由目标。
    """
    llm = get_ollama_client()
    task = state.get("task_description", "")
    history = state.get("route_history", [])
    current_agent = state.get("current_agent", "")
    step_count = state.get("step_count", 0)
    max_steps = state.get("max_steps", 20)
    error_count = state.get("error_count", 0)

    # 安全检查: 超过最大步数
    if step_count >= max_steps:
        logger.warning("Max supervisor steps reached", step_count=step_count)
        return {
            "current_agent": "finish",
            "final_output": state.get("final_output", "Task terminated: max steps reached"),
            "route_history": history + ["finish"],
        }

    # 安全检查: 连续错误过多 → 强制结束
    if error_count >= 5:
        logger.error("Too many errors, forcing finish", error_count=error_count)
        return {
            "current_agent": "finish",
            "final_output": f"Task aborted due to {error_count} consecutive errors",
            "route_history": history + ["finish"],
        }

    # 简单场景: 如果任务类型明确且只有一步，直接路由
    task_type = state.get("task_type", "")
    if task_type and not history:
        direct_map = {
            "codegen": "codegen",
            "review": "review",
            "testgen": "testgen",
            "report": "report",
        }
        if task_type in direct_map:
            logger.info("Direct routing", task_type=task_type)
            return {
                "current_agent": task_type,
                "route_history": history + [task_type],
                "step_count": step_count + 1,
            }

    # LLM 路由决策
    prompt = ROUTER_SYSTEM_PROMPT.format(
        task_description=task,
        route_history=history if history else "(无)",
        current_state=f"刚完成: {current_agent}" if current_agent else "初始状态",
    )

    try:
        response = await llm.invoke_with_degradation([
            SystemMessage(content=prompt),
            HumanMessage(content="请决定下一步路由目标。"),
        ])
        decision = response.content.strip().lower() if hasattr(response, "content") else str(response).strip().lower()

        # 规范化决策
        valid_agents = {"codegen", "review", "testgen", "report", "finish"}
        if decision not in valid_agents:
            logger.warning("Invalid router decision, defaulting to finish", decision=decision)
            decision = "finish"

        # 防止循环路由到相同 Agent（除非是有意的迭代）
        if decision == current_agent and decision != "finish":
            # 同一 Agent 连续调用 → 可能是迭代改进
            logger.info("Same agent iteration", agent=decision)

        logger.info("Router decision", decision=decision, step=step_count)

        return {
            "current_agent": decision,
            "route_history": history + [decision],
            "step_count": step_count + 1,
        }

    except Exception as e:
        logger.error("Router LLM error", error=str(e))
        return {
            "current_agent": "finish",
            "error_count": error_count + 1,
            "final_output": f"Router error: {e}",
            "route_history": history + ["finish"],
        }


def route_to_agent(state: MainState) -> Literal["codegen", "review", "testgen", "report", "finish"]:
    """条件边路由函数 - 根据 current_agent 分发."""
    agent = state.get("current_agent", "finish")
    valid = {"codegen", "review", "testgen", "report", "finish"}
    if agent not in valid:
        return "finish"
    return agent  # type: ignore[return-value]
