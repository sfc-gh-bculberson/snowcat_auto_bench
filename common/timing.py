import time
from contextlib import contextmanager
from typing import Iterator


@contextmanager
def time_block() -> Iterator[float]:
    start = time.perf_counter()
    yield start
    # no explicit end capture; callers should measure around this or use wrappers


def measure_seconds(fn, *args, **kwargs) -> float:
    start = time.perf_counter()
    fn(*args, **kwargs)
    return time.perf_counter() - start

