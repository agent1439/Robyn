import sys
import sysconfig
from concurrent.futures import ThreadPoolExecutor

import pytest


def test_native_extension_respects_free_threaded_interpreter():
    if sysconfig.get_config_var("Py_GIL_DISABLED") != 1:
        pytest.skip("requires a CPython free-threaded build")

    import robyn  # noqa: F401

    assert not sys._is_gil_enabled()


def test_pydantic_lazy_initialization_is_safe_under_concurrency():
    from robyn.pydantic_support import is_pydantic_available

    with ThreadPoolExecutor(max_workers=16) as executor:
        results = list(executor.map(lambda _: is_pydantic_available(), range(128)))

    assert all(result is results[0] for result in results)

def test_event_loop_initialization_keeps_gil_disabled():
    if sysconfig.get_config_var("Py_GIL_DISABLED") != 1:
        pytest.skip("requires a CPython free-threaded build")

    import asyncio
    from robyn.server_runner import initialize_event_loop

    previous_policy = asyncio.get_event_loop_policy()
    loop = initialize_event_loop()
    try:
        assert not sys._is_gil_enabled()
    finally:
        loop.close()
        asyncio.set_event_loop(None)
        asyncio.set_event_loop_policy(previous_policy)
