"""
================================================================
RAG检索Agent子图 - rag_agent.py (LangGraph优化版)
功能: 使用 create_agent 创建 RAG 知识检索 ReAct Agent
================================================================
"""

from langchain.agents import create_agent
from langgraph.graph.state import CompiledStateGraph
from langchain_core.messages import SystemMessage
from loguru import logger

from config.prompts import RAG_AGENT_PROMPT
from tools.rag_tools import RAG_AGENT_TOOLS


def create_rag_agent_graph(
    llm_client=None,
    checkpointer=None,
) -> CompiledStateGraph:
    """创建RAG检索子图 (ReAct模式)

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
    system_message = SystemMessage(content=RAG_AGENT_PROMPT)

    # 一行创建 ReAct Agent!
    agent = create_agent(
        model=model,
        tools=RAG_AGENT_TOOLS,
        system_prompt=system_message,
        checkpointer=checkpointer,
    )

    logger.info("RAG检索子图已创建 (create_agent)")
    return agent
