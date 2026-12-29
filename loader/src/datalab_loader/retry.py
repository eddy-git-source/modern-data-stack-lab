"""Retry with exponential backoff for transient failures (connections, I/O)."""

import logging
import time
from collections.abc import Callable

log = logging.getLogger(__name__)


def retry[T](
    fn: Callable[[], T],
    *,
    attempts: int,
    base_delay: float,
    retry_on: tuple[type[BaseException], ...],
    what: str,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Call `fn` up to `attempts` times; wait base_delay * 2**n between tries."""
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except retry_on as exc:
            if attempt == attempts:
                raise
            delay = base_delay * 2 ** (attempt - 1)
            log.warning(
                "transient failure, retrying",
                extra={"fields": {"what": what, "attempt": attempt, "delay_s": delay,
                                  "error": type(exc).__name__}},
            )  # fmt: skip
            sleep(delay)
    raise AssertionError("unreachable")  # pragma: no cover
