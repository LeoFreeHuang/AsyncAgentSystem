"""
================================================================
系统配置模块 - settings.py
功能: 集中管理系统的所有配置参数
================================================================

说明:
  本模块使用 pydantic-settings 管理配置，支持从环境变量和.env文件加载。
  包含LLM配置、并发控制、数据库路径、RAG服务等核心配置。

配置项说明:
  - ollama_*: Ollama本地大模型服务配置
  - concurrency_*: 异步并发控制参数
  - checkpoint_*: 持久化检查点配置
  - memory_*: 持久化记忆配置
  - rag_*: 远程RAG服务配置
  - human_approval_*: 人工审核触发条件配置
"""

import os
from pathlib import Path
from pydantic_settings import BaseSettings


# 项目根目录
PROJECT_ROOT = Path(__file__).parent.parent


class Settings(BaseSettings):
    """系统全局配置类
    
    所有配置项均可通过环境变量覆盖（前缀 AGENT_），
    例如: AGENT_OLLAMA_BASE_URL=http://localhost:11434
    """
    
    # ==================== 项目路径 ====================
    project_root: str = str(PROJECT_ROOT)
    data_dir: str = str(PROJECT_ROOT / "data")
    
    # ==================== Ollama LLM 配置 ====================
    # Ollama服务地址 (本地部署)
    ollama_base_url: str = "http://localhost:11434"
    # 使用的模型名称 (qwen3.5:9b 4位量化版本)
    ollama_model: str = "qwen3.5:9b"
    # LLM请求超时时间(秒) - 根据模型响应速度调整
    ollama_timeout: float = 120.0
    # LLM温度参数 (0.0-1.0)，代码相关任务建议较低温度
    llm_temperature: float = 0.1
    # 最大生成token数
    llm_max_tokens: int = 4096
    # LLM连接池大小 (Ollama默认支持并行请求数有限)
    llm_pool_size: int = 8
    
    # ==================== 异步并发控制 ====================
    # 系统最大并发用户数 (对应100人并发需求)
    max_concurrent_users: int = 100
    # 单用户最大并发请求数
    max_requests_per_user: int = 3
    # LLM调用信号量 (限制同时进行的LLM请求数，防止Ollama过载)
    llm_concurrency_limit: int = 10
    # 全局任务队列最大长度
    task_queue_maxsize: int = 500
    # 请求处理超时(秒)
    request_timeout: float = 300.0
    
    # ==================== 持久化检查点配置 ====================
    # SQLite检查点数据库路径
    checkpoint_db_path: str = str(PROJECT_ROOT / "data" / "checkpoints.db")
    # 检查点保留时间(秒)，超过此时间的检查点将被清理，0表示不清理
    checkpoint_ttl_seconds: int = 86400  # 24小时
    
    # ==================== 持久化记忆配置 ====================
    # SQLite记忆数据库路径
    memory_db_path: str = str(PROJECT_ROOT / "data" / "memory.db")
    # 记忆最大保留条数 (每个用户)
    memory_max_entries_per_user: int = 1000
    # 记忆向量维度 (用于语义检索，暂用简单文本匹配)
    memory_embedding_dim: int = 768
    
    # ==================== RAG 服务配置 ====================
    # 远程RAG服务地址
    rag_service_url: str = "http://localhost:8001"
    # RAG服务超时(秒)
    rag_timeout: float = 30.0
    # RAG检索返回的最大文档数
    rag_top_k: int = 5
    # RAG连接池大小
    rag_pool_size: int = 20
    
    # ==================== 人工审核(HITL)配置 ====================
    # 是否启用人工审核
    human_approval_enabled: bool = True
    # 需要人工审核的操作类型 (代码修改、测试执行、报告发布等)
    approval_required_actions: list[str] = [
        "code_modify",       # 代码修改
        "test_execute",      # 测试执行
        "report_publish",    # 报告发布
        "rag_data_update",   # RAG数据更新
    ]
    # 人工审核超时(秒)，超时后自动拒绝
    approval_timeout: float = 600.0
    
    # ==================== Agent 子图配置 ====================
    # ReAct循环最大迭代次数 (防止无限循环)
    react_max_iterations: int = 10
    # 子图执行超时(秒)
    subgraph_timeout: float = 180.0
    
    # ==================== 日志配置 ====================
    log_level: str = "INFO"
    log_file_path: str = str(PROJECT_ROOT / "data" / "agent_system.log")
    # 日志轮转大小 (MB)
    log_rotation: str = "100 MB"
    # 日志保留时间
    log_retention: str = "7 days"
    
    class Config:
        env_prefix = "AGENT_"
        env_file = ".env"
        env_file_encoding = "utf-8"
        # 允许额外字段，便于扩展
        extra = "allow"


# 全局配置单例
settings = Settings()

# 确保数据目录存在
os.makedirs(settings.data_dir, exist_ok=True)
