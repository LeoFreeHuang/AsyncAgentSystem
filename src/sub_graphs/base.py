"""子图基础模板 - ReAct Loop 模式.

所有 Agent 子图 (CodeGen, Review, TestGen, Report) 的通用结构:

    AgentNode (LLM 推理决策) 
        → 输出 tool_calls → ToolExecutor (MCP Client)
        → 返回结果 → AgentNode (循环)
        → 输出 finish → 返回主图

特性:
- 最大步数限制 (防止无限循环)
- HITL 审批中断
- 超时保护
- 自动降级
"""

from __future__ import annotations

import json
from typing import Any, Literal

from langgraph.graph import StateGraph, END
from langgraph.checkpoint.base import BaseCheckpointSaver
from langchain_core.messages import HumanMessage, AIMessage, SystemMessage, ToolMessage

from src.orchestration.state import SubGraphState
from src.llm.ollama_client import get_ollama_client
from src.mcp_layer.client import get_mcp_client, MCPClient
from src.hitl.approval import get_hitl_manager
from src.utils.degradation import get_degradation_manager, DegradationLevel
from src.utils.timeout import with_timeout
from src.config.logging_config import get_logger

logger = get_logger(__name__)

# ─── 各 Agent 的系统提示词 ─────────────────────────────

SYSTEM_PROMPTS: dict[str, str] = {
    "codegen": """你是一个专业的代码生成 Agent。你的任务是：
1. 根据用户需求生成高质量、可运行的代码
2. 使用工具进行文件操作（读写代码文件）
3. 使用 AST 工具验证代码结构
4. 使用沙箱工具验证代码可执行

⚠️ 重要规则:
- 生成代码前先分析需求，明确输入输出
- 代码需包含完整的错误处理
- 使用 fs_write_file 保存代码到文件
- 使用 sandbox_exec_python 验证代码
- 完成后输出 "FINISH" 并附上代码说明
- 若需要删除文件或执行沙箱代码，必须先请求人工审批

工具调用格式（每行一个 JSON）:
{"name": "tool_name", "parameters": {...}}
""",

    "review": """你是一个专业的代码审查 Agent。你的任务是：
1. 审查代码的正确性、安全性、性能、可维护性
2. 使用 AST 工具分析代码结构
3. 使用向量检索查找相关的最佳实践
4. 生成结构化的审查报告

⚠️ 重要规则:
- 从多个维度审查：正确性、安全、性能、风格、测试覆盖
- 对每个问题给出严重级别（critical/high/medium/low）
- 提供具体的改进建议和修复代码
- 完成后输出 "FINISH" 并附上审查报告
- 高风险操作需要审批

工具调用格式（每行一个 JSON）:
{"name": "tool_name", "parameters": {...}}
""",

    "testgen": """你是一个专业的测试用例生成 Agent。你的任务是：
1. 分析被测代码的逻辑和边界条件
2. 生成全面的测试用例（单元测试、集成测试、边界测试）
3. 使用沙箱工具运行测试并验证
4. 确保测试覆盖率和质量

⚠️ 重要规则:
- 覆盖正常路径、异常路径、边界条件
- 使用 pytest 格式编写测试
- 使用 sandbox_run_tests 执行测试
- 关注代码覆盖率
- 完成后输出 "FINISH" 并附上测试报告
- 沙箱执行需要人工审批

工具调用格式（每行一个 JSON）:
{"name": "tool_name", "parameters": {...}}
""",

    "report": """你是一个专业的测试报告分析 Agent。你的任务是：
1. 分析测试执行结果
2. 识别失败原因和模式
3. 生成详细的分析报告和改进建议
4. 使用向量检索查找类似的历史问题

⚠️ 重要规则:
- 分类汇总所有测试结果（通过/失败/跳过）
- 对失败用例进行根因分析
- 提供可操作的改进建议
- 完成后输出 "FINISH" 并附上分析报告

工具调用格式（每行一个 JSON）:
{"name": "tool_name", "parameters": {...}}
""",
}


def _parse_tool_calls_from_text(text: str) -> list[dict[str, Any]]:
    """从 LLM 文本输出中解析工具调用 (JSON 行格式)."""
    tool_calls = []
    for line in text.strip().split("\n"):
        line = line.strip()
        if line.startswith("{") and line.endswith("}"):
            try:
                tc = json.loads(line)
                if "name" in tc and "parameters" in tc:
                    tool_calls.append(tc)
            except json.JSONDecodeError:
                continue
    return tool_calls


def _extract_final_output(text: str) -> str:
    """从 LLM 输出中提取最终产出内容 (FINISH 标记之后)."""
    if "FINISH" in text:
        idx = text.index("FINISH")
        return text[idx + 6:].strip()
    return text


# ─── 子图构建工厂 ────────────────────────────────────

class BaseSubGraphBuilder:
    """子图构建器 - 为每种 Agent 类型创建标准 ReAct Loop 子图."""

    def __init__(
        self,
        agent_type: Literal["codegen", "review", "testgen", "report"],
        checkpointer: BaseCheckpointSaver | None = None,
        max_steps: int = 5,
    ) -> None:
        self.agent_type = agent_type
        self.checkpointer = checkpointer
        self.max_steps = max_steps
        self._graph: StateGraph | None = None

    # ── 节点函数 ─────────────────────────────────

    async def _agent_node(self, state: SubGraphState) -> dict[str, Any]:
        """Agent 节点 - LLM 推理，决策工具调用或输出结果."""
        llm = get_ollama_client()
        mcp = get_mcp_client()
        hitl = get_hitl_manager()
        deg = get_degradation_manager()
        steps = state.get("steps", 0)
        current_max = state.get("max_steps", self.max_steps)

        logger.info(
            "Agent node executing",
            agent=self.agent_type,
            step=steps,
            max_steps=current_max,
        )

        # 检查步数限制
        if steps >= current_max:
            logger.warning("Max steps reached", agent=self.agent_type, steps=steps)
            return {
                "final_output": state.get("final_output", "Max steps reached"),
                "steps": steps,
            }

        # 构建消息
        system_prompt = SYSTEM_PROMPTS.get(self.agent_type, "")
        sub_task = state.get("sub_task", "")

        messages = [SystemMessage(content=system_prompt)]
        if sub_task:
            messages.append(HumanMessage(content=f"任务: {sub_task}"))

        # 追加历史消息
        history = state.get("messages", [])
        messages.extend(list(history[-10:]))  # 最近10条防止上下文溢出

        # 获取可用工具列表
        tool_defs = mcp.get_all_tool_definitions()
        tool_names = [t["name"] for t in tool_defs]
        tools_desc = "\n".join(
            f"  - {t['name']}: {t['description']}" for t in tool_defs
        )
        messages.append(
            HumanMessage(content=f"可用工具:\n{tools_desc}\n请决定下一步操作。")
        )

        try:
            # 带降级保护的 LLM 调用
            response = await deg.llm_call(
                llm.invoke_with_degradation, messages
            )
            response_text = response.content if hasattr(response, "content") else str(response)

            logger.debug("LLM response", agent=self.agent_type, text=response_text[:200])

            # 检查是否完成
            if "FINISH" in response_text:
                final_output = _extract_final_output(response_text)
                return {
                    "messages": [AIMessage(content=response_text)],
                    "final_output": final_output,
                    "steps": steps + 1,
                }

            # 解析工具调用
            tool_calls = _parse_tool_calls_from_text(response_text)
            if not tool_calls:
                # 没有工具调用也没有 FINISH → 让 LLM 重新思考
                return {
                    "messages": [
                        AIMessage(content=response_text),
                        HumanMessage(content="请决定下一步操作：调用工具或输出 FINISH 结束。")
                    ],
                    "steps": steps + 1,
                }

            # 存储待执行的工具调用
            return {
                "messages": [AIMessage(content=response_text)],
                "steps": steps + 1,
                # 工具调用信息通过 messages 传递
                "_tool_calls": tool_calls,
            }

        except Exception as e:
            logger.error("Agent node error", agent=self.agent_type, error=str(e))
            return {
                "messages": [
                    AIMessage(content=f"推理出错: {e}"),
                    HumanMessage(content="请重试或输出 FINISH 结束。")
                ],
                "steps": steps + 1,
            }

    async def _tool_node(self, state: SubGraphState) -> dict[str, Any]:
        """工具执行节点 - 调用 MCP 客户端执行工具."""
        mcp = get_mcp_client()
        deg = get_degradation_manager()
        hitl = get_hitl_manager()
        approval_tools = mcp.get_approval_required_tools()

        # 从最后一条 AI 消息中提取工具调用
        messages = list(state.get("messages", []))
        last_ai = None
        for m in reversed(messages):
            if isinstance(m, AIMessage):
                last_ai = m
                break

        if last_ai is None:
            return {"messages": [HumanMessage(content="没有找到工具调用请求")]}

        content = last_ai.content if hasattr(last_ai, "content") else str(last_ai)
        tool_calls = _parse_tool_calls_from_text(content)

        if not tool_calls:
            return {
                "messages": [
                    HumanMessage(
                        content="未解析到有效的工具调用。请使用格式: "
                        '{"name": "tool_name", "parameters": {...}}'
                    )
                ]
            }

        results = []
        for tc in tool_calls:
            tool_name = tc["name"]
            params = tc.get("parameters", {})

            # HITL 审批检查
            if tool_name in approval_tools and getattr(hitl, "_hitl_enabled", True):
                logger.info("HITL approval required", tool=tool_name)
                approval = await hitl.request_approval(
                    tool_name=tool_name,
                    tool_params=params,
                    session_id=state.get("session_id", ""),
                )
                if approval.status.value == "rejected":
                    results.append(
                        ToolMessage(
                            content=f"工具 '{tool_name}' 被人工拒绝",
                            tool_call_id=tool_name,
                        )
                    )
                    continue

            # 带熔断保护的 MCP 调用
            try:
                result = await deg.mcp_call(mcp.execute_tool, tool_name, params)
                results.append(
                    ToolMessage(content=result, tool_call_id=tool_name)
                )
                logger.info("Tool executed", tool=tool_name, result_len=len(result))
            except Exception as e:
                logger.error("Tool execution failed", tool=tool_name, error=str(e))
                results.append(
                    ToolMessage(
                        content=f"工具执行错误: {e}",
                        tool_call_id=tool_name,
                    )
                )

        return {"messages": results}

    def _should_continue(self, state: SubGraphState) -> Literal["tool_executor", "__end__"]:
        """路由判断: 继续工具执行还是结束."""
        steps = state.get("steps", 0)
        final_output = state.get("final_output", "")
        max_steps = state.get("max_steps", self.max_steps)

        # 有最终输出 → 结束
        if final_output:
            return "__end__"

        # 超过最大步数 → 结束
        if steps >= max_steps:
            return "__end__"

        # 检查最后一条消息是否包含工具调用
        messages = list(state.get("messages", []))
        for m in reversed(messages):
            if isinstance(m, AIMessage):
                content = m.content if hasattr(m, "content") else str(m)
                if "FINISH" in content:
                    return "__end__"
                tool_calls = _parse_tool_calls_from_text(content)
                if tool_calls:
                    return "tool_executor"
                return "__end__"

        return "__end__"

    # ── 构建子图 ─────────────────────────────────

    def build(self) -> StateGraph:
        """构建 ReAct Loop 子图."""
        if self._graph is not None:
            return self._graph

        workflow = StateGraph(SubGraphState)

        # 添加节点
        workflow.add_node("agent", self._agent_node)
        workflow.add_node("tool_executor", self._tool_node)

        # 设置入口
        workflow.set_entry_point("agent")

        # 条件边: agent → tool_executor 或 end
        workflow.add_conditional_edges(
            "agent",
            self._should_continue,
            {
                "tool_executor": "tool_executor",
                "__end__": END,
            },
        )

        # tool_executor → agent (循环)
        workflow.add_edge("tool_executor", "agent")

        self._graph = workflow
        logger.info("Sub-graph built", agent=self.agent_type)
        return self._graph

    def compile(self, checkpointer: BaseCheckpointSaver | None = None):
        """编译子图（可选注入 checkpointer）."""
        graph = self.build()
        cp = checkpointer or self.checkpointer
        if cp:
            return graph.compile(checkpointer=cp)
        return graph.compile()


# ─── 子图构建工厂函数 ──────────────────────────────

def create_codegen_subgraph(
    checkpointer: BaseCheckpointSaver | None = None,
    max_steps: int = 5,
):
    """创建代码生成子图."""
    builder = BaseSubGraphBuilder("codegen", checkpointer, max_steps)
    return builder.compile()

def create_review_subgraph(
    checkpointer: BaseCheckpointSaver | None = None,
    max_steps: int = 5,
):
    """创建代码审查子图."""
    builder = BaseSubGraphBuilder("review", checkpointer, max_steps)
    return builder.compile()

def create_testgen_subgraph(
    checkpointer: BaseCheckpointSaver | None = None,
    max_steps: int = 5,
):
    """创建测试生成子图."""
    builder = BaseSubGraphBuilder("testgen", checkpointer, max_steps)
    return builder.compile()

def create_report_subgraph(
    checkpointer: BaseCheckpointSaver | None = None,
    max_steps: int = 5,
):
    """创建报告分析子图."""
    builder = BaseSubGraphBuilder("report", checkpointer, max_steps)
    return builder.compile()
