"""
Generic retry types and behaviors for Iceberg storage operations.
"""

from collections.abc import Callable
from functools import partial
from typing import Any

from backoff import expo, on_exception
from pyiceberg.exceptions import CommitFailedException, ServiceUnavailableError

RetryBehavior = Callable[[Callable[..., Any]], Callable[..., Any]]


def compose_retry_behaviors(*behaviors: RetryBehavior) -> RetryBehavior:
    """
    Composes multiple retry behaviors: (b1 ∘ b2 ∘ ... ∘ bn)(fn) = b1(b2(...(bn(fn))))
    """
    if not behaviors:
        return lambda fn: fn

    def _composed(fn: Callable[..., Any]) -> Callable[..., Any]:
        wrapped = fn
        for behavior in reversed(behaviors):
            wrapped = behavior(wrapped)
        return wrapped

    return _composed


catalog_commit_retry_behavior = partial(
    on_exception,
    wait_gen=expo,
    exception=(CommitFailedException, ServiceUnavailableError),
    giveup=lambda error: "ConcurrentUpdateError" not in str(error) and "deadlock detected" not in str(error),
    max_tries=5,
    max_time=60,
    raise_on_giveup=True,
)

CATALOG_COMMIT_RETRY_BEHAVIOR: RetryBehavior = catalog_commit_retry_behavior()
