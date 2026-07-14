"""Regression tests for foreground terminal inactivity handling."""

import json
import os
import threading
import time
from unittest.mock import MagicMock

from tools.environments.base import (
    BaseEnvironment,
    set_activity_callback,
    set_liveness_callback,
)


def _make_env_config(**overrides):
    config = {
        "env_type": "local",
        "timeout": 180,
        "lifetime_seconds": 300,
        "cwd": "/tmp",
        "host_cwd": None,
        "modal_mode": "auto",
        "docker_image": "",
        "singularity_image": "",
        "modal_image": "",
        "daytona_image": "",
        "vercel_runtime": "",
    }
    config.update(overrides)
    return config


class _DummyEnv:
    def __init__(self):
        self.cleaned = False

    def cleanup(self):
        self.cleaned = True


def test_cleanup_inactive_envs_keeps_active_foreground_command(monkeypatch):
    import tools.terminal_tool as terminal_tool

    env = _DummyEnv()
    stale_ts = time.time() - 999
    monkeypatch.setattr(terminal_tool, "_active_environments", {"default": env})
    monkeypatch.setattr(terminal_tool, "_last_activity", {"default": stale_ts})
    monkeypatch.setattr(terminal_tool, "_active_foreground_commands", {"default": 1})

    terminal_tool._cleanup_inactive_envs(lifetime_seconds=1)

    assert terminal_tool._active_environments["default"] is env
    assert terminal_tool._active_foreground_commands["default"] == 1
    assert terminal_tool._last_activity["default"] > stale_ts
    assert env.cleaned is False


def test_foreground_timeout_result_returns_prompt_timeout_error(monkeypatch):
    import tools.terminal_tool as terminal_tool

    mock_env = MagicMock()

    def execute(_command, **_kwargs):
        assert terminal_tool._active_foreground_commands["default"] == 1
        assert _kwargs["reset_timeout_on_output"] is True
        assert _kwargs["hard_timeout"] == terminal_tool.FOREGROUND_MAX_TIMEOUT
        terminal_tool._last_activity["default"] = time.time() - 999
        terminal_tool._cleanup_inactive_envs(lifetime_seconds=1)
        assert terminal_tool._active_environments["default"] is mock_env
        return {"output": "[Command timed out after 1s]", "returncode": 124}

    mock_env.execute.side_effect = execute
    monkeypatch.setattr(terminal_tool, "_active_environments", {"default": mock_env})
    monkeypatch.setattr(terminal_tool, "_last_activity", {"default": 0.0})
    monkeypatch.setattr(terminal_tool, "_active_foreground_commands", {})
    monkeypatch.setattr(terminal_tool, "_get_env_config", lambda: _make_env_config(timeout=1))
    monkeypatch.setattr(terminal_tool, "_start_cleanup_thread", lambda: None)
    monkeypatch.setattr(
        terminal_tool,
        "_check_all_guards",
        lambda *_args, **_kwargs: {"approved": True},
    )

    result = json.loads(terminal_tool.terminal_tool(command="sleep 999"))

    assert result["exit_code"] == 124
    assert result["error"] == "Command timed out after 1 seconds"
    assert terminal_tool._active_foreground_commands == {}


class _PipeStdout:
    def __init__(self):
        self.read_fd, self.write_fd = os.pipe()
        self._read_closed = False
        self._write_closed = False

    def fileno(self):
        return self.read_fd

    def close(self):
        if not self._read_closed:
            self._read_closed = True
            os.close(self.read_fd)

    def close_writer(self):
        if not self._write_closed:
            self._write_closed = True
            os.close(self.write_fd)


class _TimeoutProc:
    pid = 12345

    def __init__(self):
        self.stdout = _PipeStdout()
        self.returncode = None
        self.killed = False
        os.write(self.stdout.write_fd, b"partial output\n")

    def poll(self):
        return self.returncode

    def kill(self):
        self.killed = True
        self.returncode = -9
        self.stdout.close_writer()

    def wait(self, timeout=None):
        return self.returncode


class _ProgressProc:
    _next_pid = 12350

    def __init__(self, *, interval=0.03, chunks=5):
        self.pid = self._next_pid
        type(self)._next_pid += 1
        self.stdout = _PipeStdout()
        self.returncode = None
        self.killed = False
        self._interval = interval
        self._chunks = chunks
        self._writer = threading.Thread(target=self._write_progress, daemon=True)
        self._writer.start()

    def _write_progress(self):
        try:
            for index in range(self._chunks):
                time.sleep(self._interval)
                os.write(self.stdout.write_fd, f"progress {index}\n".encode())
            self.returncode = 0
        except OSError:
            pass
        finally:
            self.stdout.close_writer()

    def poll(self):
        return self.returncode

    def kill(self):
        self.killed = True
        self.returncode = -9
        self.stdout.close_writer()

    def wait(self, timeout=None):
        return self.returncode

    def join(self):
        self._writer.join(timeout=1)


class _WaitEnv(BaseEnvironment):
    def __init__(self):
        super().__init__(cwd="/tmp", timeout=1)

    def _run_bash(self, cmd_string, *, login=False, timeout=120, stdin_data=None):
        raise NotImplementedError

    def _kill_process(self, proc):
        proc.kill()

    def cleanup(self):
        pass


def test_wait_for_process_reports_terminal_running_activity(monkeypatch):
    env = _WaitEnv()

    class RunningProc:
        pid = 12346
        stdout = None
        returncode = 0

        def __init__(self):
            self.poll_count = 0

        def poll(self):
            self.poll_count += 1
            return None if self.poll_count <= 3 else self.returncode

        def kill(self):
            self.returncode = -9

        def wait(self, timeout=None):
            return self.returncode

    proc = RunningProc()
    touches = []
    now = [100.0]

    def fake_monotonic():
        now[0] += 11.0
        return now[0]

    monkeypatch.setattr("tools.environments.base.time.monotonic", fake_monotonic)
    monkeypatch.setattr("tools.environments.base.time.sleep", lambda _seconds: None)
    set_activity_callback(touches.append)
    set_liveness_callback(None)

    try:
        result = env._wait_for_process(proc, timeout=1000)
    finally:
        set_activity_callback(None)
        set_liveness_callback(None)

    assert result["returncode"] == 0
    assert any("terminal command running" in touch for touch in touches)


def test_wait_for_process_reports_timeout_cleanup_activity():
    env = _WaitEnv()
    proc = _TimeoutProc()
    touches = []
    set_activity_callback(touches.append)
    set_liveness_callback(None)

    try:
        result = env._wait_for_process(proc, timeout=0.05)
    finally:
        set_activity_callback(None)
        set_liveness_callback(None)

    assert result["returncode"] == 124
    assert proc.killed is True
    assert any("terminal command timed out after" in touch for touch in touches)


def test_wait_for_process_extends_foreground_timeout_while_output_arrives():
    env = _WaitEnv()
    proc = _ProgressProc(interval=0.03, chunks=5)

    result = env._wait_for_process(
        proc,
        timeout=0.05,
        reset_timeout_on_output=True,
        hard_timeout=1.0,
    )
    proc.join()

    assert result["returncode"] == 0
    assert "progress 4" in result["output"]
    assert proc.killed is False


def test_wait_for_process_keeps_absolute_cap_for_noisy_commands():
    env = _WaitEnv()
    proc = _ProgressProc(interval=0.01, chunks=100)

    result = env._wait_for_process(
        proc,
        timeout=0.05,
        reset_timeout_on_output=True,
        hard_timeout=0.12,
    )
    proc.join()

    assert result["returncode"] == 124
    assert "total runtime (foreground limit)" in result["output"]
    assert proc.killed is True


def test_windows_local_timeout_kill_uses_bounded_process_tree(monkeypatch):
    from tools.environments import local

    terminate_calls = []

    def fake_terminate_pid(pid, *, force=False):
        terminate_calls.append((pid, force))

    class FakeProc:
        pid = 4321

        def __init__(self):
            self.terminated = False
            self.killed = False

        def terminate(self):
            self.terminated = True

        def kill(self):
            self.killed = True

        def wait(self, timeout=None):
            return 0

    monkeypatch.setattr(local, "_IS_WINDOWS", True)
    monkeypatch.setattr("gateway.status.terminate_pid", fake_terminate_pid)

    env = object.__new__(local.LocalEnvironment)
    proc = FakeProc()
    env._kill_process(proc)

    assert terminate_calls == [(4321, True)]
    assert proc.terminated is False
    assert proc.killed is False
