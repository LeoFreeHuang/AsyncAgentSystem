"""
================================================================
主监督者Agent图 - supervisor.py (LangGraph优化版)
功能: 意图识别、动态路由、人工审核、子图编排

架构改进:
  - 使用 LangChain 消息类型 (SystemMessage/HumanMessage) 替代原始字典
  - 使用 llm_client.model.ainvoke() 替代手动 HTTP 调用
  - 子图使用 create_react_agent 创建的标准化 Agent
  - 保留 interrupt() 人工审核机制

图结构:
  intent_recognition -> [approval_gate]? -> route_and_execute -> result_aggregation -> END
================================================================
"""

import asyncio
import json
import re
import time
from typing import Any, Literal, Optional

from langgraph.graph import StateGraph, END, START
from langgraph.graph.state import CompiledStateGraph
from langgraph.types import interrupt, Command
from langchain_core.messages import HumanMessage, SystemMessage, AIMessage, BaseMessage
from typing_extensions import TypedDict
from loguru import logger

from config.settings import settings
from config.prompts import SUPERVISOR_PROMPT
from agents.code_checker import create_code_checker_graph
from agents.test_generator import create_test_generator_graph
from agents.report_analyzer import create_report_analyzer_graph
from agents.rag_agent import create_rag_agent_graph


# =================================================================
# 主图状态定义
# =================================================================

class SupervisorState(TypedDict):
    """主监督者图的状态定义"""
    # 对话消息 (LangChain 消息格式)
    messages: list  # list[BaseMessage]
    # 用户最新输入文本
    user_input: str
    # 用户/会话标识
    user_id: str
    session_id: str
    # 意图识别结果
    intent: str
    intent_confidence: float
    intent_reasoning: str
    sub_agent: str
    # 人工审核
    needs_approval: bool
    approval_reason: str
    approval_status: str
    approval_comment: str
    # 子图执行
    code: str
    report_content: str
    subgraph_result: str
    subgraph_status: str
    # 最终输出
    final_response: str
    is_finished: bool
    error: str
    execution_time: float


# =================================================================
# Supervisor Agent 类
# =================================================================

class SupervisorAgent:
    """主监督者Agent - 系统编排核心

    职责: 意图识别 -> 人工审核 -> 子图调度 -> 结果聚合
    """

    def __init__(
        self,
        llm_client=None,
        checkpoint_manager=None,
        memory_manager=None,
        rag_client=None,
    ):
        self.llm_client = llm_client
        self.checkpoint_manager = checkpoint_manager
        self.memory_manager = memory_manager
        self.rag_client = rag_client
        self.subgraphs: dict[str, CompiledStateGraph] = {}
        self.graph: Optional[CompiledStateGraph] = None
        self._graph_lock = asyncio.Lock()
        logger.info("SupervisorAgent 已初始化")

    async def _build_subgraphs(self) -> None:
        """构建所有子图实例（使用 create_react_agent）"""
        if not self.subgraphs:
            checkpointer = self.checkpoint_manager.saver if self.checkpoint_manager else None
            self.subgraphs = {
                "code_checker": create_code_checker_graph(
                    llm_client=self.llm_client, checkpointer=checkpointer,
                ),
                "test_generator": create_test_generator_graph(
                    llm_client=self.llm_client, checkpointer=checkpointer,
                ),
                "report_analyzer": create_report_analyzer_graph(
                    llm_client=self.llm_client, checkpointer=checkpointer,
                ),
                "rag_agent": create_rag_agent_graph(
                    llm_client=self.llm_client, checkpointer=checkpointer,
                ),
            }
            logger.info(f"子图已构建: {list(self.subgraphs.keys())}")

    async def _build_graph(self) -> CompiledStateGraph:
        """构建主监督者图"""
        builder = StateGraph(SupervisorState)

        builder.add_node("intent_recognition", self._intent_recognition_node)
        builder.add_node("approval_gate", self._approval_gate_node)
        builder.add_node("route_and_execute", self._route_and_execute_node)
        builder.add_node("result_aggregation", self._result_aggregation_node)

        builder.add_edge(START, "intent_recognition")

        builder.add_conditional_edges(
            "intent_recognition",
            self._needs_approval_router,
            {"approval": "approval_gate", "execute": "route_and_execute"},
        )

        builder.add_conditional_edges(
            "approval_gate",
            self._approval_result_router,
            {"execute": "route_and_execute", "end": END},
        )

        builder.add_edge("route_and_execute", "result_aggregation")
        builder.add_edge("result_aggregation", END)

        if self.checkpoint_manager:
            graph = builder.compile(checkpointer=self.checkpoint_manager.saver)
            logger.info("主图已编译 (含检查点持久化)")
        else:
            graph = builder.compile()
            logger.info("主图已编译 (无检查点)")

        return graph

    async def _get_graph(self) -> CompiledStateGraph:
        """获取或构建主图"""
        if self.graph is None:
            async with self._graph_lock:
                if self.graph is None:
                    await self._build_subgraphs()
                    self.graph = await self._build_graph()
        return self.graph

    # =================================================================
    # 节点实现
    # =================================================================

    async def _intent_recognition_node(self, state: SupervisorState) -> dict:
        """意图识别节点 - 使用 LangChain 消息格式调用 LLM"""
        user_input = state.get("user_input", "")
        logger.info(f"意图识别: input='{user_input[:100]}...'")

        # 构建 LangChain 消息
        messages = [
            SystemMessage(content=SUPERVISOR_PROMPT),
            HumanMessage(content=f"用户输入: {user_input}\n\n请以JSON格式输出意图分析结果。"),
        ]

        try:
            if self.llm_client is not None:
                response = await self.llm_client.invoke(messages)
                result = _parse_json_response(response)
            else:
                result = _fallback_intent_recognition(user_input, state)

            intent = result.get("intent", "rag_query")
            sub_agent = result.get("sub_agent", "rag_agent")
            confidence = float(result.get("confidence", 0.5))
            needs_approval = result.get("needs_approval", False)
            approval_reason = result.get("approval_reason", "")

            # 强制敏感操作需要审核
            if not needs_approval and settings.human_approval_enabled:
                for action in settings.approval_required_actions:
                    if action in user_input.lower():
                        needs_approval = True
                        approval_reason = f"包含敏感操作: {action}"
                        break

            logger.info(f"意图: {intent} -> {sub_agent}, confidence={confidence:.2f}, "
                       f"needs_approval={needs_approval}")

            # 保存意图到记忆
            if self.memory_manager:
                await self.memory_manager.save_memory(
                    user_id=state.get("user_id", "anonymous"),
                    session_id=state.get("session_id", "unknown"),
                    role="system",
                    content=f"意图识别: {intent} -> {sub_agent}",
                    memory_type="system",
                    metadata={"intent": intent, "confidence": confidence},
                )

            return {
                "intent": intent,
                "intent_confidence": confidence,
                "intent_reasoning": result.get("reasoning", ""),
                "sub_agent": sub_agent,
                "needs_approval": needs_approval,
                "approval_reason": approval_reason,
                "approval_status": "pending" if needs_approval else "none",
            }

        except Exception as e:
            logger.error(f"意图识别失败: {e}")
            return {
                "intent": "rag_query", "sub_agent": "rag_agent",
                "intent_confidence": 0.3, "error": str(e), "needs_approval": False,
            }

    async def _approval_gate_node(self, state: SupervisorState) -> dict:
        """人工审核门控节点 - 使用 interrupt() 暂停等待"""
        approval_reason = state.get("approval_reason", "需要人工审核")
        intent = state.get("intent", "未知操作")

        logger.info(f"等待人工审核: intent={intent}")

        # LangGraph interrupt: 暂停执行，等待 Command(resume=...)
        approval_result = interrupt({
            "type": "approval_required",
            "intent": intent,
            "sub_agent": state.get("sub_agent", ""),
            "reason": approval_reason,
            "user_id": state.get("user_id", ""),
            "session_id": state.get("session_id", ""),
            "timestamp": time.time(),
            "message": f"操作 '{intent}' 需要人工审批。原因: {approval_reason}",
        })

        if isinstance(approval_result, dict):
            status = approval_result.get("status", "rejected")
            comment = approval_result.get("comment", "")
        elif isinstance(approval_result, str):
            status = "approved" if approval_result.lower() == "approve" else "rejected"
            comment = ""
        else:
            status = "rejected"
            comment = ""

        logger.info(f"人工审核结果: {status}")

        # 保存审批记录
        if self.checkpoint_manager:
            await self.checkpoint_manager.save_checkpoint_meta(
                thread_id=state.get("session_id", ""),
                checkpoint_id=f"approval_{int(time.time())}",
                approval_status=status,
                metadata={"reason": approval_reason, "comment": comment},
            )

        return {"approval_status": status, "approval_comment": comment}

    @staticmethod
    def _needs_approval_router(state: SupervisorState) -> Literal["approval", "execute"]:
        if state.get("needs_approval") and settings.human_approval_enabled:
            return "approval"
        return "execute"

    @staticmethod
    def _approval_result_router(state: SupervisorState) -> Literal["execute", "end"]:
        if state.get("approval_status") == "approved":
            return "execute"
        return "end"

    async def _route_and_execute_node(self, state: SupervisorState) -> dict:
        """路由并执行子图"""
        sub_agent = state.get("sub_agent", "rag_agent")
        start_time = time.monotonic()
        logger.info(f"路由到子图: {sub_agent}")

        await self._build_subgraphs()
        subgraph = self.subgraphs.get(sub_agent)
        if subgraph is None:
            return {"subgraph_result": f"未知子图: {sub_agent}", "subgraph_status": "error",
                    "execution_time": time.monotonic() - start_time}

        try:
            # 构建子图输入消息
            user_input = state.get("user_input", "")
            code = state.get("code", "")
            report = state.get("report_content", "")

            # 构建上下文消息
            input_text = user_input
            if sub_agent == "code_checker" and code:
                input_text = f"请检查以下代码:\n\n```python\n{code}\n```\n\n用户需求: {user_input}"
            elif sub_agent == "test_generator" and code:
                input_text = f"请为以下代码生成测试:\n\n```python\n{code}\n```\n\n用户需求: {user_input}"
            elif sub_agent == "report_analyzer" and report:
                input_text = f"请分析以下测试报告:\n\n```\n{report[:3000]}\n```\n\n用户需求: {user_input}"
            elif sub_agent == "rag_agent":
                input_text = user_input

            subgraph_input = {"messages": [HumanMessage(content=input_text)]}

            # 异步执行子图 (带超时)
            try:
                subgraph_result = await asyncio.wait_for(
                    subgraph.ainvoke(subgraph_input),
                    timeout=settings.subgraph_timeout,
                )
            except asyncio.TimeoutError:
                logger.error(f"子图 {sub_agent} 执行超时")
                return {"subgraph_result": f"子图 {sub_agent} 执行超时",
                        "subgraph_status": "timeout",
                        "execution_time": settings.subgraph_timeout}

            # 提取结果: 取最后一条 AI 消息的内容
            result_messages = subgraph_result.get("messages", [])
            result_text = ""
            for msg in reversed(result_messages):
                if hasattr(msg, "content") and msg.content:
                    result_text = msg.content
                    break

            execution_time = time.monotonic() - start_time
            logger.info(f"子图 {sub_agent} 执行完成: {execution_time:.2f}s")

            # 保存结果到记忆
            if self.memory_manager:
                await self.memory_manager.save_memory(
                    user_id=state.get("user_id", "anonymous"),
                    session_id=state.get("session_id", "unknown"),
                    role="assistant",
                    content=result_text[:2000],
                    memory_type="result",
                    metadata={"sub_agent": sub_agent, "execution_time": execution_time},
                )

            return {
                "subgraph_result": result_text,
                "subgraph_status": "success",
                "execution_time": execution_time,
            }

        except Exception as e:
            logger.error(f"子图 {sub_agent} 执行失败: {e}", exc_info=True)
            return {
                "subgraph_result": f"子图执行失败: {str(e)}",
                "subgraph_status": "error",
                "error": str(e),
                "execution_time": time.monotonic() - start_time,
            }

    async def _result_aggregation_node(self, state: SupervisorState) -> dict:
        """结果聚合节点"""
        if state.get("approval_status") == "rejected":
            return {
                "final_response": (
                    f"## 操作已拒绝\n\n"
                    f"操作 '{state.get('intent', '未知')}' 未通过人工审核。\n\n"
                    f"审批意见: {state.get('approval_comment', '无')}"
                ),
                "is_finished": True,
            }

        if state.get("subgraph_status") in ("error", "timeout"):
            return {
                "final_response": (
                    f"## 执行出错\n\n"
                    f"子图 '{state.get('sub_agent', '')}' 执行{state.get('subgraph_status', '失败')}。\n\n"
                    f"{state.get('subgraph_result', '')}"
                ),
                "is_finished": True,
            }

        subgraph_result = state.get("subgraph_result", "")
        intent = state.get("intent", "")
        header_map = {
            "code_check": "## 代码检查报告",
            "test_gen": "## 测试生成结果",
            "report_analysis": "## 测试报告分析",
            "rag_query": "## 知识检索结果",
        }
        header = header_map.get(intent, "## 执行结果")
        execution_time = state.get("execution_time", 0)

        final_response = f"{header}\n\n{subgraph_result}\n\n---\n*执行耗时: {execution_time:.2f}秒 | 置信度: {state.get('intent_confidence', 0):.0%}*"

        return {"final_response": final_response, "is_finished": True}

    # =================================================================
    # 公共接口
    # =================================================================

    async def run(
        self,
        user_input: str,
        user_id: str = "anonymous",
        session_id: str = "",
        code: str = "",
        report_content: str = "",
        messages: Optional[list] = None,
    ) -> dict[str, Any]:
        """执行 Agent 工作流（主入口）"""
        if not session_id:
            session_id = f"{user_id}_{int(time.time())}"

        # 加载历史记忆
        history_messages = messages or []
        if self.memory_manager and not history_messages:
            history_messages = await self.memory_manager.get_conversation_messages(
                user_id=user_id, session_id=session_id, limit=10,
            )

        # 保存用户输入到记忆
        if self.memory_manager:
            await self.memory_manager.save_memory(
                user_id=user_id, session_id=session_id,
                role="user", content=user_input, memory_type="conversation",
            )

        # 构建初始状态
        initial_state: SupervisorState = {
            "messages": history_messages,
            "user_input": user_input,
            "user_id": user_id,
            "session_id": session_id,
            "intent": "",
            "intent_confidence": 0.0,
            "intent_reasoning": "",
            "sub_agent": "",
            "needs_approval": False,
            "approval_reason": "",
            "approval_status": "none",
            "approval_comment": "",
            "code": code,
            "report_content": report_content,
            "subgraph_result": "",
            "subgraph_status": "",
            "final_response": "",
            "is_finished": False,
            "error": "",
            "execution_time": 0.0,
        }

        config = {"configurable": {"thread_id": session_id, "user_id": user_id}}
        overall_start = time.monotonic()

        try:
            graph = await self._get_graph()
            final_state = await graph.ainvoke(initial_state, config=config)
            overall_time = time.monotonic() - overall_start

            # 保存回复到记忆
            if self.memory_manager:
                await self.memory_manager.save_memory(
                    user_id=user_id, session_id=session_id,
                    role="assistant",
                    content=final_state.get("final_response", "")[:2000],
                    memory_type="conversation",
                )

            return {
                "final_response": final_state.get("final_response", ""),
                "intent": final_state.get("intent", ""),
                "sub_agent": final_state.get("sub_agent", ""),
                "intent_confidence": final_state.get("intent_confidence", 0),
                "execution_time": overall_time,
                "subgraph_status": final_state.get("subgraph_status", ""),
                "approval_status": final_state.get("approval_status", "none"),
                "session_id": session_id,
            }

        except Exception as e:
            logger.error(f"Agent工作流执行失败: {e}", exc_info=True)
            return {
                "final_response": f"## 系统错误\n\n处理请求时发生错误:\n\n```\n{str(e)}\n```\n\n请稍后重试。",
                "intent": "",
                "execution_time": time.monotonic() - overall_start,
                "subgraph_status": "error",
                "error": str(e),
                "session_id": session_id,
            }

    async def resume_after_approval(
        self, session_id: str, approval_result: dict, user_id: str = "anonymous",
    ) -> dict[str, Any]:
        """人工审核后恢复工作流"""
        graph = await self._get_graph()
        config = {"configurable": {"thread_id": session_id, "user_id": user_id}}
        final_state = await graph.ainvoke(Command(resume=approval_result), config=config)
        return {
            "final_response": final_state.get("final_response", ""),
            "approval_status": final_state.get("approval_status", ""),
            "session_id": session_id,
        }

    async def get_approval_status(self, session_id: str) -> Optional[str]:
        """查询审批状态"""
        if self.checkpoint_manager:
            return await self.checkpoint_manager.get_approval_status(session_id)
        return None

    async def get_stats(self) -> dict:
        """获取系统统计"""
        return {
            "subgraphs_loaded": len(self.subgraphs),
            "subgraph_names": list(self.subgraphs.keys()),
            "llm_available": self.llm_client is not None,
            "memory_available": self.memory_manager is not None,
            "checkpoint_available": self.checkpoint_manager is not None,
            "rag_available": self.rag_client is not None,
        }


# =================================================================
# 辅助函数
# =================================================================

def _parse_json_response(response: str) -> dict:
    """解析 LLM 的 JSON 响应"""
    json_match = re.search(r'```(?:json)?\s*\n?(.*?)\n?```', response, re.DOTALL)
    if json_match:
        json_str = json_match.group(1).strip()
    else:
        json_match = re.search(r'\{.*\}', response, re.DOTALL)
        json_str = json_match.group(0) if json_match else "{}"
    try:
        return json.loads(json_str)
    except json.JSONDecodeError:
        logger.warning(f"JSON解析失败: {response[:200]}")
        return {}


def _fallback_intent_recognition(user_input: str, state: SupervisorState) -> dict:
    """降级意图识别 (无LLM时使用关键词匹配)"""
    user_lower = user_input.lower()
    code_keywords = ["代码检查", "代码审查", "code review", "检查代码", "bug", "代码质量", "安全", "性能"]
    test_keywords = ["生成测试", "测试用例", "单元测试", "test", "测试代码", "unittest", "pytest"]
    report_keywords = ["测试报告", "覆盖率", "coverage", "测试结果", "报告分析", "失败分析"]
    rag_keywords = ["检索", "查询", "知识库", "文档", "rag", "最佳实践", "api文档"]

    if state.get("code") and any(kw in user_lower for kw in code_keywords):
        return {"intent": "code_check", "sub_agent": "code_checker", "confidence": 0.8, "needs_approval": False}
    elif state.get("code") and any(kw in user_lower for kw in test_keywords):
        return {"intent": "test_gen", "sub_agent": "test_generator", "confidence": 0.8, "needs_approval": False}
    elif state.get("report_content") or any(kw in user_lower for kw in report_keywords):
        return {"intent": "report_analysis", "sub_agent": "report_analyzer", "confidence": 0.7, "needs_approval": False}
    else:
        return {"intent": "rag_query", "sub_agent": "rag_agent", "confidence": 0.6, "needs_approval": False}
