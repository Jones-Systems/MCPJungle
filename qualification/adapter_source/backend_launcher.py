#!/usr/bin/env python3
"""Start one fixed MCP backend and record its process generation."""

import argparse
import fcntl
import importlib.util
import json
import os
from pathlib import Path
import secrets
import sys


SERVICES = {"shadcn", "next-devtools", "playwright"}


def darwin_process():
    name = "mcpjungle_darwin_process"
    if name not in sys.modules:
        spec = importlib.util.spec_from_file_location(name, Path(__file__).with_name("darwin_process.py"))
        module = importlib.util.module_from_spec(spec)
        sys.modules[name] = module
        try:
            spec.loader.exec_module(module)
        except BaseException:
            sys.modules.pop(name, None)
            raise
    return sys.modules[name]


def process_start(pid):
    data = Path(f"/proc/{pid}/stat").read_text()
    return data[data.rfind(")") + 2 :].split()[19]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--service", choices=sorted(SERVICES), required=True)
    parser.add_argument("--cwd", required=True)
    parser.add_argument("--marker-dir", required=True)
    parser.add_argument("--scratch-dir", required=True)
    args = parser.parse_args()
    native_identity = None
    if sys.platform == "darwin":
        native = darwin_process()
        native.require_supported()
        native_identity = native.identity(os.getpid())
        if native_identity is None:
            raise RuntimeError("current native process identity unavailable")
    config = json.loads(Path(args.config).read_text())
    definition = config["services"][args.service]
    command = definition["command"]
    argv = definition.get("args", [])
    extra_env = definition.get("env", {})
    if not (os.path.isabs(command) and isinstance(argv, list)
            and all(isinstance(v, str) for v in argv)
            and isinstance(extra_env, dict)
            and all(isinstance(k, str) and isinstance(v, str) for k, v in extra_env.items())
            and not ({"HOME", "TMPDIR", "XDG_CACHE_HOME", "XDG_CONFIG_HOME"} & extra_env.keys())):
        raise ValueError("invalid fixed backend definition")
    cwd = Path(args.cwd)
    marker_dir = Path(args.marker_dir)
    scratch_dir = Path(args.scratch_dir)
    if not cwd.is_absolute() or not cwd.is_dir() or not marker_dir.is_dir() or not scratch_dir.is_absolute() or not scratch_dir.is_dir():
        raise ValueError("invalid captured cwd, marker or scratch directory")
    captured = marker_dir.stat()
    scratch_identity = scratch_dir.stat()
    gate = os.open(marker_dir / ".launch.lock", os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC)
    try:
        fcntl.flock(gate, fcntl.LOCK_EX)
        current = marker_dir.stat()
        current_scratch = scratch_dir.stat()
        gate_identity = os.fstat(gate)
        published_gate = (marker_dir / ".launch.lock").stat()
        if (marker_dir.is_symlink() or scratch_dir.is_symlink()
                or (captured.st_dev, captured.st_ino) != (current.st_dev, current.st_ino)
                or (scratch_identity.st_dev, scratch_identity.st_ino) != (current_scratch.st_dev, current_scratch.st_ino)
                or (gate_identity.st_dev, gate_identity.st_ino) != (published_gate.st_dev, published_gate.st_ino)
                or (marker_dir / ".retired").exists()):
            raise ValueError("registration retired or directory identity changed")
        os.chdir(cwd)
        os.setsid()
        (scratch_dir / "home").mkdir(mode=0o700, exist_ok=True)
        (scratch_dir / "tmp").mkdir(mode=0o700, exist_ok=True)
        (scratch_dir / "cache").mkdir(mode=0o700, exist_ok=True)
        (scratch_dir / "config").mkdir(mode=0o700, exist_ok=True)
        if sys.platform == "darwin":
            marker = {**native_identity, "pgid": os.getpgrp()}
        else:
            marker = {
                "pid": os.getpid(),
                "start": process_start(os.getpid()),
                "boot": Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
                "pgid": os.getpgrp(),
            }
        path = marker_dir / (secrets.token_hex(12) + ".json")
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(fd, "w") as output:
            json.dump(marker, output, separators=(",", ":"))
            output.flush()
            os.fsync(output.fileno())
        directory = os.open(marker_dir, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
        env = {k: v for k, v in os.environ.items() if k in {"PATH", "LANG", "LC_ALL", "TERM"}}
        env.update({"HOME": str(scratch_dir / "home"), "TMPDIR": str(scratch_dir / "tmp"),
                    "XDG_CACHE_HOME": str(scratch_dir / "cache"),
                    "XDG_CONFIG_HOME": str(scratch_dir / "config")})
        env.update(extra_env)
        os.execve(command, [command, *argv], env)

    finally:
        os.close(gate)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"backend launcher failed: {type(exc).__name__}", file=sys.stderr)
        raise SystemExit(1)
