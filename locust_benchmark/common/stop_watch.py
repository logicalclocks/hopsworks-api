import contextlib
import functools
import inspect
import time

from locust import events


@contextlib.contextmanager
def measure(request_type, name):
    """Report the time the block takes to locust as a request, and its exception as a failure."""
    start = time.perf_counter()
    error = None
    try:
        yield
    except Exception as e:
        error = e
    events.request.fire(
        request_type=request_type,
        name=name,
        response_time=(time.perf_counter() - start) * 1000,
        exception=error,
        response_length=0,
    )


def stopwatch(func):
    @functools.wraps(func)
    def wrapper(*args, **kwargs):
        # get task's function name
        task_name = inspect.currentframe().f_back.f_code.co_name

        result = None
        with measure(task_name[:3].upper(), task_name):
            result = func(*args, **kwargs)
        return result

    return wrapper
