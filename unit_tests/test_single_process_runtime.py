import sys

import pytest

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
