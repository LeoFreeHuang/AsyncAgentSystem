"""
================================================================
Agent智能体系统 - 主入口
功能: 启动FastAPI服务器，初始化所有组件

启动方式:
  python main.py                        # 默认启动 (单worker)
  python main.py --workers 4            # 4个worker进程
  python main.py --host 0.0.0.0 --port 8080 --workers 8

环境变量配置 (可选):
  AGENT_OLLAMA_BASE_URL=http://localhost:11434
  AGENT_OLLAMA_MODEL=qwen3.5:9b
  AGENT_MAX_CONCURRENT_USERS=100
  AGENT_LLM_CONCURRENCY_LIMIT=10
================================================================
"""

import argparse
import asyncio
import sys
from pathlib import Path

import uvicorn
from loguru import logger

# 确保项目根目录在Python路径中
sys.path.insert(0, str(Path(__file__).parent))

from config.settings import settings


def setup_logging():
    """配置日志系统
    
    使用loguru进行结构化日志记录，
    同时输出到控制台和文件。
    """
    # 移除默认handler
    logger.remove()
    
    # 控制台输出 (彩色)
    logger.add(
        sys.stderr,
        level=settings.log_level,
        format=(
            "<green>{time:YYYY-MM-DD HH:mm:ss.SSS}</green> | "
            "<level>{level: <8}</level> | "
            "<cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> | "
            "<level>{message}</level>"
        ),
        colorize=True,
    )
    
    # 文件输出
    logger.add(
        settings.log_file_path,
        rotation=settings.log_rotation,
        retention=settings.log_retention,
        level="DEBUG",
        format=(
            "{time:YYYY-MM-DD HH:mm:ss.SSS} | {level: <8} | "
            "{name}:{function}:{line} | {message}"
        ),
        encoding="utf-8",
    )
    
    logger.info("日志系统已配置")


def parse_args():
    """解析命令行参数"""
    parser = argparse.ArgumentParser(
        description="Agent智能体系统 - 支持100人异步并发访问",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
示例:
  python main.py                                    # 默认配置启动
  python main.py --host 0.0.0.0 --port 8080        # 自定义地址和端口
  python main.py --workers 4 --log-level DEBUG      # 4个worker + DEBUG日志
  python main.py --no-approval                       # 禁用手动审批
        """,
    )
    
    parser.add_argument(
        "--host",
        type=str,
        default="0.0.0.0",
        help="服务器监听地址 (默认: 0.0.0.0)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8000,
        help="服务器监听端口 (默认: 8000)",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=1,
        help="Worker进程数 (默认: 1, 生产环境建议4-8)",
    )
    parser.add_argument(
        "--log-level",
        type=str,
        choices=["TRACE", "DEBUG", "INFO", "WARNING", "ERROR"],
        default="INFO",
        help="日志级别 (默认: INFO)",
    )
    parser.add_argument(
        "--no-approval",
        action="store_true",
        help="禁用手动审批功能",
    )
    parser.add_argument(
        "--reload",
        action="store_true",
        help="开发模式: 代码变更时自动重启",
    )
    
    return parser.parse_args()


async def preflight_check() -> bool:
    """启动前检查
    
    验证必要的组件是否可用。
    
    Returns:
        True表示所有检查通过
    """
    import httpx
    
    logger.info("执行启动前检查...")
    
    all_ok = True
    
    # 1. 检查Ollama服务
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(5.0)) as client:
            response = await client.get(f"{settings.ollama_base_url}/api/tags")
            if response.status_code == 200:
                models = response.json().get("models", [])
                model_names = [m.get("name", "") for m in models]
                logger.info(f"✓ Ollama服务可用, 已加载模型: {model_names}")
                
                # 检查目标模型是否可用
                target_model = settings.ollama_model
                if any(target_model in name for name in model_names):
                    logger.info(f"✓ 目标模型 {target_model} 已就绪")
                else:
                    logger.warning(f"⚠ 目标模型 {target_model} 未找到，"
                                 f"将通过Ollama自动拉取")
            else:
                logger.error(f"✗ Ollama服务异常: HTTP {response.status_code}")
                all_ok = False
    except Exception as e:
        logger.error(f"✗ Ollama服务不可达: {e}")
        logger.error("  请确保Ollama服务已启动: ollama serve")
        all_ok = False
    
    # 2. 检查数据目录
    data_dir = Path(settings.data_dir)
    if data_dir.exists():
        logger.info(f"✓ 数据目录存在: {data_dir}")
    else:
        data_dir.mkdir(parents=True, exist_ok=True)
        logger.info(f"✓ 数据目录已创建: {data_dir}")
    
    # 3. 检查数据库文件
    for db_path in [settings.checkpoint_db_path, settings.memory_db_path]:
        db_file = Path(db_path)
        if not db_file.exists():
            logger.info(f"  数据库文件将在首次使用时创建: {db_file.name}")
    
    # 4. 检查RAG服务 (可选)
    try:
        async with httpx.AsyncClient(timeout=httpx.Timeout(3.0)) as client:
            response = await client.get(
                f"{settings.rag_service_url}/api/rag/health"
            )
            if response.status_code == 200:
                logger.info(f"✓ RAG服务可用: {settings.rag_service_url}")
            else:
                logger.warning(f"⚠ RAG服务不可用 (HTTP {response.status_code})，"
                             f"RAG功能将降级")
    except Exception:
        logger.warning(f"⚠ RAG服务不可达 ({settings.rag_service_url})，"
                      f"RAG功能将使用降级模式")
    
    return all_ok


async def main_async(args):
    """异步主函数
    
    执行启动前检查，然后启动uvicorn服务器。
    """
    # 配置日志
    settings.log_level = args.log_level
    setup_logging()
    
    logger.info("=" * 60)
    logger.info("  Agent智能体系统 v1.0.0")
    logger.info("  支持100人异步并发访问")
    logger.info("=" * 60)
    logger.info(f"配置信息:")
    logger.info(f"  - LLM模型: {settings.ollama_model}")
    logger.info(f"  - Ollama地址: {settings.ollama_base_url}")
    logger.info(f"  - 最大并发用户: {settings.max_concurrent_users}")
    logger.info(f"  - LLM并发限制: {settings.llm_concurrency_limit}")
    logger.info(f"  - 人工审核: {'禁用' if args.no_approval else '启用'}")
    logger.info(f"  - Worker数: {args.workers}")
    logger.info(f"  - 数据目录: {settings.data_dir}")
    logger.info("=" * 60)
    
    # 更新人工审核设置
    if args.no_approval:
        settings.human_approval_enabled = False
    
    # 执行启动前检查
    logger.info("正在执行启动前检查...")
    check_ok = await preflight_check()
    if not check_ok:
        logger.warning("部分组件不可用，系统将以降级模式运行")
    
    # 启动服务器
    logger.info(f"启动服务器: http://{args.host}:{args.port}")
    logger.info(f"API文档: http://{args.host}:{args.port}/docs")
    
    config = uvicorn.Config(
        "server.app:app",
        host=args.host,
        port=args.port,
        workers=args.workers,
        log_level=args.log_level.lower(),
        reload=args.reload,
        timeout_keep_alive=30,
        limit_concurrency=settings.max_concurrent_users,
        limit_max_requests=10000,
    )
    
    server = uvicorn.Server(config)
    await server.serve()


def main():
    """主函数入口"""
    args = parse_args()
    
    try:
        asyncio.run(main_async(args))
    except KeyboardInterrupt:
        logger.info("收到中断信号，正在关闭...")
    except Exception as e:
        logger.error(f"系统启动失败: {e}", exc_info=True)
        sys.exit(1)


if __name__ == "__main__":
    main()
