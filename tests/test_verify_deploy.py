"""Run scripts/verify_deploy.py against a real uvicorn process."""

import importlib.util
import socket
import subprocess
import sys
import time
from collections.abc import Iterator
from pathlib import Path
from types import ModuleType
from urllib.request import urlopen

import pytest

ROOT = Path(__file__).resolve().parent.parent


def load_script() -> ModuleType:
    spec = importlib.util.spec_from_file_location(
        "verify_deploy", ROOT / "scripts/verify_deploy.py"
    )
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def server(tmp_path_factory: pytest.TempPathFactory) -> Iterator[str]:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    log = (tmp_path_factory.mktemp("uvicorn") / "log").open("w")
    cmd = [sys.executable, "-m", "uvicorn", "chaos_api.main:app", "--port", str(port)]
    proc = subprocess.Popen(cmd, stdout=log, stderr=log)
    url = f"http://127.0.0.1:{port}"
    try:
        for _ in range(100):
            try:
                urlopen(url + "/health", timeout=1).close()
                break
            except OSError:
                time.sleep(0.1)
        yield url
    finally:
        proc.terminate()
        proc.wait(timeout=10)
        log.close()


def test_all_checks_pass_against_the_real_app(
    server: str, capsys: pytest.CaptureFixture[str]
) -> None:
    assert load_script().main([server, "--timeout", "10"]) == 0
    out = capsys.readouterr().out
    assert out.count("PASS") == 6
    assert "FAIL" not in out


def test_a_wrong_expectation_fails_the_run(server: str, capsys: pytest.CaptureFixture[str]) -> None:
    # The server allows 20 streams, so expecting a 503 after 5 must fail that row.
    assert load_script().main([server, "--timeout", "10", "--max-streams", "5"]) == 1
    row = next(line for line in capsys.readouterr().out.splitlines() if "SSE" in line)
    assert "FAIL" in row
