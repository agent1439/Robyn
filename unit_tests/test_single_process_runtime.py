import sys

import pytest

from robyn import Robyn
from robyn.argument_parser import Config


def test_server_defaults_to_one_process(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["robyn"])
    config = Config()
    assert config.processes == 1
    assert config.workers == 1


def test_multiple_processes_are_rejected(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["robyn", "--processes", "2"])
    with pytest.raises(SystemExit):
        Config()


def test_fast_mode_only_scales_native_workers(monkeypatch):
    monkeypatch.setattr(sys, "argv", ["robyn", "--fast"])
    config = Config()
    assert config.processes == 1
    assert config.workers == 2

def test_http3_workers_default_to_tcp_worker_count(monkeypatch):
    import robyn

    monkeypatch.setattr(sys, "argv", ["robyn"])
    app = Robyn(__file__)
    app.config.workers = 3
    calls = []
    monkeypatch.setattr(robyn, "run_server", lambda *args: calls.append(args))

    app.start(
        http3=True,
        certfile="server.crt",
        keyfile="server.key",
        _check_port=False,
    )

    assert len(calls) == 1
    assert calls[0][16] == 3


def test_http3_workers_can_be_overridden(monkeypatch):
    import robyn

    monkeypatch.setattr(sys, "argv", ["robyn"])
    app = Robyn(__file__)
    app.config.workers = 3
    calls = []
    monkeypatch.setattr(robyn, "run_server", lambda *args: calls.append(args))

    app.start(
        http3=True,
        http3_workers=5,
        certfile="server.crt",
        keyfile="server.key",
        _check_port=False,
    )

    assert len(calls) == 1
    assert calls[0][16] == 5

