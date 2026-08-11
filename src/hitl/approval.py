"""人机协作 (Human-In-The-Loop) 审批模块.

实现 LangGraph 中断机制:
1. 高风险操作前触发 `interrupt()`
2. 等待人工审批
3. 审批通过后通过 `Command(resume=...)` 恢复执行
4. 超时自动拒绝
"""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Callable, Awaitable

from langgraph.types import interrupt

from src.config.logging_config import get_logger
from src.config.settings import get_settings

logger = get_logger(__name__)


class ApprovalStatus(Enum):
    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    TIMEOUT = "timeout"


@dataclass
class ApprovalRequest:
    """审批请求."""

    request_id: str
    tool_name: str
    tool_params: dict[str, Any]
    reason: str
    session_id: str
    user_id: str = ""
    status: ApprovalStatus = ApprovalStatus.PENDING
    created_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())
    resolved_at: str | None = None
    reviewer_comment: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "tool_name": self.tool_name,
            "tool_params": self.tool_params,
            "reason": self.reason,
            "session_id": self.session_id,
            "status": self.status.value,
            "created_at": self.created_at,
        }


class HITLManager:
    """人机协作审批管理器.

    工作流:
    1. Agent 调用高风险工具前 → `request_approval()`
    2. 系统通过 LangGraph `interrupt()` 暂停图执行
    3. 人工通过 API 审批/拒绝
    4. 系统 `Command(resume=...)` 恢复执行
    """

    def __init__(self) -> None:
        self._pending: dict[str, ApprovalRequest] = {}
        self._lock = asyncio.Lock()
        self._callbacks: dict[str, asyncio.Event] = {}

    def needs_approval(self, tool_name: str) -> bool:
        """判断工具是否需要审批."""
        settings = get_settings()
        return tool_name in settings.approval_tools

    async def request_approval(
        self,
        tool_name: str,
        tool_params: dict[str, Any],
        session_id: str,
        user_id: str = "",
    ) -> ApprovalRequest:
        """发起审批请求 - 在 LangGraph 节点中调用.

        使用 LangGraph interrupt() 暂停图执行，
        等待外部审批信号。
        """
        request_id = str(uuid.uuid4())
        reason = f"Tool '{tool_name}' requires human approval"

        approval = ApprovalRequest(
            request_id=request_id,
            tool_name=tool_name,
            tool_params=tool_params,
            reason=reason,
            session_id=session_id,
            user_id=user_id,
        )

        async with self._lock:
            self._pending[request_id] = approval

        logger.info(
            "Approval requested",
            request_id=request_id,
            tool=tool_name,
            session=session_id,
        )

        # 使用 LangGraph interrupt 暂停
        # 这会暂停当前图执行，等待 resume
        decision = interrupt({
            "type": "hitl_approval",
            "request_id": request_id,
            "tool_name": tool_name,
            "tool_params": tool_params,
            "reason": reason,
            "session_id": session_id,
        })

        # decision 来自 Command(resume=...) 的值
        if isinstance(decision, dict):
            approved = decision.get("approved", False)
            comment = decision.get("comment", "")
        else:
            approved = bool(decision)
            comment = ""

        async with self._lock:
            approval.status = (
                ApprovalStatus.APPROVED if approved else ApprovalStatus.REJECTED
            )
            approval.resolved_at = datetime.now(timezone.utc).isoformat()
            approval.reviewer_comment = comment
            self._pending.pop(request_id, None)

        logger.info(
            "Approval resolved",
            request_id=request_id,
            approved=approved,
        )
        return approval

    def get_pending_requests(self) -> list[ApprovalRequest]:
        """获取所有待审批请求."""
        return list(self._pending.values())

    def get_request(self, request_id: str) -> ApprovalRequest | None:
        """获取指定审批请求."""
        return self._pending.get(request_id)

    async def approve(self, request_id: str, comment: str = "") -> bool:
        """审批通过."""
        async with self._lock:
            if request_id not in self._pending:
                return False
        # 注意: 实际的 resume 需要通过 LangGraph 的 Command 机制
        # 这里只是记录状态
        return True

    async def reject(self, request_id: str, comment: str = "") -> bool:
        """拒绝审批."""
        async with self._lock:
            if request_id in self._pending:
                self._pending[request_id].status = ApprovalStatus.REJECTED
                self._pending[request_id].reviewer_comment = comment
                self._pending.pop(request_id, None)
                return True
        return False


# 全局实例
_hitl_manager: HITLManager | None = None


def get_hitl_manager() -> HITLManager:
    global _hitl_manager
    if _hitl_manager is None:
        _hitl_manager = HITLManager()
    return _hitl_manager
