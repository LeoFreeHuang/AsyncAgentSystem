# ============================================
# AsyncAgentSystem Dockerfile
# ============================================
# 多阶段构建:
#   - api target: FastAPI 服务
#   - worker target: Worker 池
# ============================================

FROM python:3.11-slim AS base

WORKDIR /app

# 系统依赖
RUN apt-get update && apt-get install -y --no-install-recommends \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Python 依赖
COPY pyproject.toml .
RUN pip install --no-cache-dir -e ".[dev]" || pip install --no-cache-dir \
    langgraph langchain langchain-community langchain-ollama \
    fastapi uvicorn[standard] redis chromadb \
    psycopg2-binary httpx pydantic pydantic-settings \
    python-dotenv mcp tenacity structlog slowapi

COPY . .

RUN mkdir -p /app/data/chroma_db /app/data/sandbox

# ─── API Target ─────────────────────────────
FROM base AS api
EXPOSE 8000
HEALTHCHECK --interval=30s --timeout=10s CMD curl -f http://localhost:8000/health || exit 1

# ─── Worker Target ──────────────────────────
FROM base AS worker
HEALTHCHECK --interval=30s --timeout=10s CMD pgrep -f "src.worker.pool" || exit 1
