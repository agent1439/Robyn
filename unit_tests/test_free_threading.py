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
