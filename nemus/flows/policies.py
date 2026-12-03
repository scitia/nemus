"""Resilience policies for executing nodes inside a Nemus process graph."""

from __future__ import annotations

import random
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    """Configuration for retrying a failing node with exponential backoff.

    Backoff delay for retry attempt ``k`` (1-indexed, i.e., after the ``k``-th
    failure) is calculated as:

    ``raw_delay = min(initial_delay_seconds * (backoff_factor ** (k - 1)),
    max_delay_seconds)``

    When ``jitter`` is enabled, full jitter is applied uniformly in the range
    ``[0.5 * raw_delay, raw_delay]`` to prevent thundering-herd retries across
    concurrent requests while preserving a predictable lower bound.

    Attributes:
        max_attempts: Total number of attempts including the initial execution.
            Must be at least ``1``.
        initial_delay_seconds: Delay before the first retry in seconds.
        backoff_factor: Exponential multiplier applied on each subsequent retry.
        max_delay_seconds: Upper bound on the computed backoff delay in seconds.
        jitter: Whether to randomize delay within ``[0.5 * raw, raw]``.
        retry_on: Exception classes that trigger a retry. Non-matching exceptions
            propagate immediately without retrying.
    """

    max_attempts: int = 3
    initial_delay_seconds: float = 0.05
    backoff_factor: float = 2.0
    max_delay_seconds: float = 5.0
    jitter: bool = True
    retry_on: tuple[type[BaseException], ...] = (Exception,)

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")
        if self.initial_delay_seconds < 0:
            raise ValueError("initial_delay_seconds must be >= 0")
        if self.backoff_factor < 1.0:
            raise ValueError("backoff_factor must be >= 1.0")
        if self.max_delay_seconds < 0:
            raise ValueError("max_delay_seconds must be >= 0")
        if not self.retry_on:
            raise ValueError("retry_on must contain at least one exception type")

    def should_retry(self, error: BaseException, attempt: int) -> bool:
        """Determine whether execution should be retried after a failure.

        Args:
            error: Exception raised by the node.
            attempt: 1-based number of the attempt that just failed.

        Returns:
            ``True`` when ``attempt < max_attempts`` and ``error`` matches
            ``retry_on``.
        """
        if attempt >= self.max_attempts:
            return False
        return isinstance(error, self.retry_on)

    def compute_delay(self, attempt: int) -> float:
        """Compute sleep duration before the next retry attempt.

        Args:
            attempt: 1-based index of the failed attempt (``1`` for first retry).

        Returns:
            Delay in seconds before invoking the next attempt.
        """
        if attempt < 1:
            raise ValueError("attempt must be >= 1")
        raw = min(
            self.initial_delay_seconds * (self.backoff_factor ** (attempt - 1)),
            self.max_delay_seconds,
        )
        if not self.jitter or raw == 0.0:
            return raw
        return random.uniform(raw * 0.5, raw)


__all__ = ["RetryPolicy"]
