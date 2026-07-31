"""
================================================================
代码检查Agent子图 - code_checker.py (LangGraph优化版)
功能: 使用 create_agent 一行创建 ReAct Agent

优化说明:
  - 使用 langchain.agents.create_agent 替代手动 StateGraph 构建
  - LangGraph 自动处理 ReAct 循环 (Thought->Action->Observation)
  - 自动管理工具调用和消息状态
  - 代码量从 ~300 行减少到 ~25 行
================================================================
"""

from langchain.agents import create_agent
from langgraph.graph.state import CompiledStateGraph
from langchain_core.messages import SystemMessage
from loguru import logger

from config.prompts import CODE_CHECKER_PROMPT
from tools.code_tools import CODE_CHECKER_TOOLS


def create_code_checker_graph(
    llm_client=None,
    checkpointer=None,
) -> CompiledStateGraph:
    """创建代码检查子图 (ReAct模式)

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
    system_message = SystemMessage(content=CODE_CHECKER_PROMPT)

    # 一行创建 ReAct Agent!
    agent = create_agent(
        model=model,
        tools=CODE_CHECKER_TOOLS,
        system_prompt=system_message,
        checkpointer=checkpointer,
    )

    logger.info("代码检查子图已创建 (create_agent)")
    return agent
