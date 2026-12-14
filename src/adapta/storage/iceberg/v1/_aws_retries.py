"""
AWS-specific retry behaviors for Iceberg storage operations.
"""

from functools import partial

from backoff import expo, on_exception

from adapta.storage.iceberg.v1._retries import RetryBehavior

aws_connection_retry_behavior = partial(
    on_exception,
    wait_gen=expo,
    exception=OSError,
    giveup=lambda error: "AWS Error NETWORK_CONNECTION" not in str(error),
    max_tries=5,
    max_time=60,
    raise_on_giveup=True,
)

AWS_CONNECTION_RETRY_BEHAVIOR: RetryBehavior = aws_connection_retry_behavior()
