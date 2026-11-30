"""Run the examples as real programs (no network, no audio) and check their output."""

import subprocess
import sys
from pathlib import Path

EXAMPLES = Path(__file__).resolve().parent.parent / "examples"


def run_example(name: str, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(EXAMPLES / name), *args],
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )


def test_echo_uppercases_each_argument_in_order() -> None:
    result = run_example("01_echo.py", "hello voxpipe", "second line")
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == ["echo: HELLO VOXPIPE", "echo: SECOND LINE"]


def test_echo_has_default_text() -> None:
    result = run_example("01_echo.py")
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines()
    assert all(line.startswith("echo: ") for line in result.stdout.splitlines())


def test_echo_verbose_logs_lifecycle_to_stderr_only() -> None:
    result = run_example("01_echo.py", "-v", "hi")
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == ["echo: HI"]
    assert "started" in result.stderr
    assert "stopped" in result.stderr


def test_loopback_help_runs_without_portaudio() -> None:
    # The real loopback needs a microphone; here we only check the script loads and
    # parses its arguments without importing sounddevice.
    result = run_example("02_loopback.py", "--help")
    assert result.returncode == 0, result.stderr
    assert "--list-devices" in result.stdout
