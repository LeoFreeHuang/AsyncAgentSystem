"""
================================================================
报告分析Agent子图 - report_analyzer.py (LangGraph优化版)
功能: 使用 create_agent 创建报告分析 ReAct Agent
================================================================
"""

from langchain.agents import create_agent
from langgraph.graph.state import CompiledStateGraph
from langchain_core.messages import SystemMessage
from loguru import logger

from config.prompts import REPORT_ANALYZER_PROMPT
from tools.report_tools import REPORT_ANALYZER_TOOLS


def create_report_analyzer_graph(
    llm_client=None,
    checkpointer=None,
) -> CompiledStateGraph:
    """创建报告分析子图 (ReAct模式)

    create_agent 内部自动处理:
    1. 工具绑定 (model.bind_tools)
    2. ReAct 循环 (agent -> tools -> agent)
    3. 消息管理 (HumanMessage/AIMessage/ToolMessage)
    4. 最大迭代次数控制

    Args:
        llm_client: LLMClient 实例, 提供 .model 属性 (ChatOllama)
        checkpointer: 检查点存储器 (可选, 用于持久化)

    Returns:
        编译后的 ReAct Agent 图
    """
    if llm_client is None:
        raise ValueError("llm_client 不能为 None, 请先初始化 LLM 客户端")

    model = llm_client.model  # ChatOllama 实例

    # 使用 LangChain 系统消息设定 Agent 行为
    system_message = SystemMessage(content=REPORT_ANALYZER_PROMPT)

    # 一行创建 ReAct Agent!
    agent = create_agent(
        model=model,
        tools=REPORT_ANALYZER_TOOLS,
        system_prompt=system_message,
        checkpointer=checkpointer,
    )

    logger.info("报告分析子图已创建 (create_agent)")
    return agent
