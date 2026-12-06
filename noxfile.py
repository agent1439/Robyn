import sys

import nox


@nox.session(python=["3.10", "3.11", "3.12", "3.13", "3.14", "3.15"])
def tests(session):
    """Build the extension for each interpreter and run the test suite."""
    session.install("maturin>=1.15.0,<2.0")
    session.install("-e", ".")
    session.install(
        "pytest>=9.0.2",
        "pytest-codspeed>=4.2.0",
        "requests==2.28.2",
        "websocket-client==1.5.0",
    )
    if sys.platform == "linux":
        # Exercise the native HTTP/3 listener with a real QUIC client in Linux CI.
        session.install("aioquic>=1.9,<2.0")
    session.run("maturin", "develop", "--release")
    session.run("pytest")


@nox.session(python=["3.11"])
def lint(session):
    session.install("black", "ruff")
    session.run("black", "robyn/", "integration_tests/")
