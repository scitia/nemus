"""Structured logging hooks and ``contextvars`` correlation for Nemus flows.

Uses only the Python standard library (``logging`` and ``contextvars``) so it
works out of the box with zero third-party observability dependencies.
Correlation variables automatically propagate into ``parallel`` branches and
synchronous waypoints executed in AnyIO worker threads.
"""

from __future__ import annotations

import logging
from contextvars import ContextVar, Token
from typing import Any

from nemus.flows.contracts import WaypointContractType
from nemus.flows.execution import ExecutionContext
from nemus.flows.hooks import BaseExecutionHooks

current_execution_id: ContextVar[str | None] = ContextVar(
    "nemus_execution_id", default=None
)
current_flow_name: ContextVar[str | None] = ContextVar("nemus_flow_name", default=None)
current_node_name: ContextVar[str | None] = ContextVar("nemus_node_name", default=None)


def get_logging_context() -> dict[str, str | None]:
    """Return the active Nemus correlation fields from ``contextvars``.

    Returns:
        Dictionary containing ``execution_id``, ``flow_name``, and ``node_name``
        for the current async task or worker thread.
    """
    return {
        "execution_id": current_execution_id.get(),
        "flow_name": current_flow_name.get(),
        "node_name": current_node_name.get(),
    }


def _safe_reset(var: ContextVar[str | None], token: Token[str | None]) -> None:
    """Reset a ``ContextVar`` token safely even across detached contexts."""
    try:
        var.reset(token)
    except ValueError:
        var.set(None)


class StructuredLoggingHooks(BaseExecutionHooks):
    """``ExecutionHooks`` emitting structured logs and populating ``contextvars``.

    Attaches ``nemus_*`` fields via ``extra={...}`` on standard library log
    records so JSON log formatters and ``structlog`` bridges can ingest them
    without regex parsing.

    Args:
        logger: Optional ``logging.Logger`` (default ``logging.getLogger("nemus")``).
        node_log_level: Log level for node start/end events (default ``logging.DEBUG``).
    """

    def __init__(
        self,
        logger: logging.Logger | None = None,
        *,
        node_log_level: int = logging.DEBUG,
    ) -> None:
        self._logger = logger or logging.getLogger("nemus")
        self._node_log_level = node_log_level
        self._flow_tokens: dict[str, tuple[Token[str | None], Token[str | None]]] = {}
        self._node_tokens: dict[tuple[str, str], Token[str | None]] = {}

    def on_flow_start(
        self,
        flow_name: str,
        execution_id: str,
        input_data: Any,
        context: ExecutionContext[Any],
    ) -> None:
        """Bind flow correlation contextvars and emit a flow start record."""
        exec_tok = current_execution_id.set(execution_id)
        flow_tok = current_flow_name.set(flow_name)
        self._flow_tokens[execution_id] = (exec_tok, flow_tok)
        if self._logger.isEnabledFor(logging.INFO):
            self._logger.info(
                "Flow '%s' started",
                flow_name,
                extra={
                    "nemus_event": "flow_start",
                    "nemus_flow": flow_name,
                    "nemus_execution_id": execution_id,
                },
            )

    def on_flow_end(
        self,
        flow_name: str,
        execution_id: str,
        result: Any,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """Emit flow completion record and restore correlation contextvars."""
        if self._logger.isEnabledFor(logging.INFO):
            self._logger.info(
                "Flow '%s' completed in %.2fms",
                flow_name,
                duration_ms,
                extra={
                    "nemus_event": "flow_end",
                    "nemus_flow": flow_name,
                    "nemus_execution_id": execution_id,
                    "nemus_duration_ms": round(duration_ms, 3),
                },
            )
        tokens = self._flow_tokens.pop(execution_id, None)
        if tokens is not None:
            _safe_reset(current_flow_name, tokens[1])
            _safe_reset(current_execution_id, tokens[0])

    def on_flow_error(
        self,
        flow_name: str,
        execution_id: str,
        error: BaseException,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """Emit flow error record and restore correlation contextvars."""
        if self._logger.isEnabledFor(logging.ERROR):
            self._logger.error(
                "Flow '%s' failed after %.2fms: %s",
                flow_name,
                duration_ms,
                error,
                extra={
                    "nemus_event": "flow_error",
                    "nemus_flow": flow_name,
                    "nemus_execution_id": execution_id,
                    "nemus_duration_ms": round(duration_ms, 3),
                    "nemus_error_type": type(error).__name__,
                },
            )
        tokens = self._flow_tokens.pop(execution_id, None)
        if tokens is not None:
            _safe_reset(current_flow_name, tokens[1])
            _safe_reset(current_execution_id, tokens[0])

    def on_node_start(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        contract_type: WaypointContractType | None,
        context: ExecutionContext[Any],
    ) -> None:
        """Bind ``current_node_name`` and log node start."""
        tok = current_node_name.set(node_name)
        self._node_tokens[(context.execution_id, node_id)] = tok
        if self._logger.isEnabledFor(self._node_log_level):
            self._logger.log(
                self._node_log_level,
                "Node '%s' (%s) started",
                node_name,
                node_kind,
                extra={
                    "nemus_event": "node_start",
                    "nemus_flow": context.flow_name,
                    "nemus_execution_id": context.execution_id,
                    "nemus_node": node_name,
                    "nemus_node_kind": node_kind,
                    "nemus_contract_type": (
                        contract_type.value if contract_type else None
                    ),
                },
            )

    def on_node_end(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        duration_ms: float,
        extra: dict[str, Any],
        context: ExecutionContext[Any],
    ) -> None:
        """Log node completion and restore ``current_node_name``."""
        if self._logger.isEnabledFor(self._node_log_level):
            self._logger.log(
                self._node_log_level,
                "Node '%s' (%s) completed in %.2fms",
                node_name,
                node_kind,
                duration_ms,
                extra={
                    "nemus_event": "node_end",
                    "nemus_flow": context.flow_name,
                    "nemus_execution_id": context.execution_id,
                    "nemus_node": node_name,
                    "nemus_node_kind": node_kind,
                    "nemus_duration_ms": round(duration_ms, 3),
                    "nemus_extra": dict(extra) if extra else {},
                },
            )
        tok = self._node_tokens.pop((context.execution_id, node_id), None)
        if tok is not None:
            _safe_reset(current_node_name, tok)

    def on_node_error(
        self,
        node_id: str,
        node_name: str,
        node_kind: str,
        error: BaseException,
        duration_ms: float,
        context: ExecutionContext[Any],
    ) -> None:
        """Log node failure and restore ``current_node_name``."""
        self._logger.warning(
            "Node '%s' (%s) failed after %.2fms: %s",
            node_name,
            node_kind,
            duration_ms,
            error,
            extra={
                "nemus_event": "node_error",
                "nemus_flow": context.flow_name,
                "nemus_execution_id": context.execution_id,
                "nemus_node": node_name,
                "nemus_node_kind": node_kind,
                "nemus_duration_ms": round(duration_ms, 3),
                "nemus_error_type": type(error).__name__,
            },
        )
        tok = self._node_tokens.pop((context.execution_id, node_id), None)
        if tok is not None:
            _safe_reset(current_node_name, tok)

    def on_node_retry(
        self,
        node_id: str,
        node_name: str,
        attempt: int,
        delay_seconds: float,
        error: BaseException,
        context: ExecutionContext[Any],
    ) -> None:
        """Log a retry attempt with computed backoff delay."""
        self._logger.warning(
            "Retrying node '%s' after attempt %d (delay=%.3fs): %s",
            node_name,
            attempt,
            delay_seconds,
            error,
            extra={
                "nemus_event": "node_retry",
                "nemus_flow": context.flow_name,
                "nemus_execution_id": context.execution_id,
                "nemus_node": node_name,
                "nemus_retry_attempt": attempt,
                "nemus_retry_delay_seconds": delay_seconds,
            },
        )

    def on_compensation_end(
        self,
        node_id: str,
        node_name: str,
        duration_ms: float,
        error: BaseException | None,
        context: ExecutionContext[Any],
    ) -> None:
        """Log the outcome of a Saga rollback compensation."""
        if error is None:
            self._logger.info(
                "Compensated node '%s' in %.2fms",
                node_name,
                duration_ms,
                extra={
                    "nemus_event": "compensation_ok",
                    "nemus_flow": context.flow_name,
                    "nemus_execution_id": context.execution_id,
                    "nemus_node": node_name,
                },
            )
        else:
            self._logger.error(
                "Compensation failed for node '%s' after %.2fms: %s",
                node_name,
                duration_ms,
                error,
                extra={
                    "nemus_event": "compensation_error",
                    "nemus_flow": context.flow_name,
                    "nemus_execution_id": context.execution_id,
                    "nemus_node": node_name,
                    "nemus_error_type": type(error).__name__,
                },
            )

    def on_side_effect_error(
        self,
        node_id: str,
        node_name: str,
        error: BaseException,
        context: ExecutionContext[Any],
    ) -> None:
        """Log an exception raised by an ``emit`` side effect."""
        self._logger.error(
            "Side effect '%s' raised an error: %s",
            node_name,
            error,
            extra={
                "nemus_event": "side_effect_error",
                "nemus_flow": context.flow_name,
                "nemus_execution_id": context.execution_id,
                "nemus_node": node_name,
                "nemus_error_type": type(error).__name__,
            },
        )


__all__ = [
    "StructuredLoggingHooks",
    "current_execution_id",
    "current_flow_name",
    "current_node_name",
    "get_logging_context",
]
