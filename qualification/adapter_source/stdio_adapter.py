#!/usr/bin/env python3
"""Bind one stdio MCP connection to one owned MCPJungle registration."""

import argparse
from contextlib import contextmanager
import fcntl
import hashlib
import http.client
import importlib.util
import json
import os
from pathlib import Path
import queue
import secrets
import shutil
import signal
import socket
import stat
import subprocess
import sys
import threading
import time
from urllib.parse import urlsplit

_state_spec = importlib.util.spec_from_file_location("mcpjungle_registration_state", Path(__file__).with_name("registration_state.py"))
registration_state = importlib.util.module_from_spec(_state_spec)
_state_spec.loader.exec_module(registration_state)


SERVICES = {"shadcn", "next-devtools", "playwright"}
MAX_MESSAGE = 16 * 1024 * 1024
PROTOCOL = "2025-03-26"
SCHEMA_DIALECTS = {
    "http://json-schema.org/draft-07/schema#",
    "https://json-schema.org/draft/2020-12/schema",
}


class UnknownToolOutcome(RuntimeError):
    pass


class CleanupDeadlineExceeded(RuntimeError):
    pass


class CleanupWorkerUnresolved(RuntimeError):
    pass


class GuardedHTTPConnection(http.client.HTTPConnection):
    def __init__(self, *args, cancel_event=None, on_send=None, **kwargs):
        super().__init__(*args, **kwargs)
        self.cancel_event = cancel_event
        self.on_send = on_send

    def check_cancel(self):
        if self.cancel_event is not None and self.cancel_event.is_set():
            raise UnknownToolOutcome("tool request cancelled before send")

    def connect(self):
        self.check_cancel()
        super().connect()
        self.check_cancel()

    def send(self, data):
        self.check_cancel()
        if self.on_send is not None:
            self.on_send()
        super().send(data)


def compact(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def darwin_process():
    return registration_state.darwin_process()


def identity(pid):
    if sys.platform == "darwin":
        return darwin_process().identity(pid)
    try:
        data = Path(f"/proc/{pid}/stat").read_text()
        start = data[data.rfind(")") + 2 :].split()[19]
        return {"pid": pid, "start": start,
                "boot": Path("/proc/sys/kernel/random/boot_id").read_text().strip()}
    except (FileNotFoundError, ProcessLookupError):
        return None


def generation_members(marker, *, captured=None):
    if sys.platform == "darwin":
        native = darwin_process()
        current = native.identity(os.getpid())
        if current is None:
            raise RuntimeError("current native process identity unavailable")
        if marker["boot"] != current["boot"]:
            return {}
        leader = native.identity(marker["pid"])
        members = {}
        for pid, info in native.snapshot(pgid=marker["pgid"]).items():
            if info["pgid"] != marker["pgid"]:
                continue
            if info["boot"] != marker["boot"] or int(info["start"]) < int(marker["start"]):
                raise RuntimeError("process group identity changed")
            if info["state"] == "Z":
                continue
            member = {key: info[key] for key in ("pid", "start", "boot")}
            if captured is not None and captured.get(pid) != member:
                raise RuntimeError("backend child generation changed")
            members[pid] = member
        if members and captured is None and leader != {key: marker[key] for key in ("pid", "start", "boot")}:
            raise RuntimeError("backend PID generation changed")
        return members
    if marker["boot"] != Path("/proc/sys/kernel/random/boot_id").read_text().strip():
        return {}
    leader = identity(marker["pid"])
    members = {}
    for entry in Path("/proc").iterdir():
        if not entry.name.isdigit():
            continue
        try:
            stat = (entry / "stat").read_text()
            fields = stat[stat.rfind(")") + 2 :].split()
            if int(fields[2]) == marker["pgid"]:
                if int(fields[19]) < int(marker["start"]):
                    raise RuntimeError("process group identity changed")
                if fields[0] != "Z":
                    pid = int(entry.name)
                    member = {"pid": pid, "start": fields[19], "boot": marker["boot"]}
                    if captured is not None and captured.get(pid) != member:
                        raise RuntimeError("backend child generation changed")
                    members[pid] = member
        except (FileNotFoundError, ProcessLookupError, PermissionError):
            continue
    if members and captured is None and (leader is None or leader["start"] != marker["start"]):
        raise RuntimeError("backend PID generation changed")
    return members


def member_of_generation(marker):
    return bool(generation_members(marker))


def stop_darwin_generation(marker, members, until):
    native = darwin_process()
    deadline = time.monotonic() + 6
    if until is not None:
        deadline = min(deadline, until)
    def check_budget():
        if time.monotonic() >= deadline:
            raise RuntimeError("owned backend cleanup budget exceeded")
    tokens = {}
    # Capture every native version before TERM; recapture after exec requires
    # the same unique process identity and remains within this cleanup budget.
    for pid, member in members.items():
        check_budget()
        try:
            tokens[pid] = native.capture(member)
        except ProcessLookupError:
            pass
    generation_members(marker, captured=members)
    for sig in (signal.SIGTERM, signal.SIGKILL):
        pending = set(tokens)
        for _ in range(30):
            check_budget()
            live = generation_members(marker, captured=members)
            if not live:
                return
            for pid in tuple(tokens):
                if pid not in pending:
                    continue
                check_budget()
                if pid not in live:
                    pending.remove(pid)
                    tokens.pop(pid, None)
                    continue
                if native.signal_token(tokens[pid], sig):
                    pending.remove(pid)
                    continue
                current = native.identity(pid)
                if current is None:
                    pending.remove(pid)
                    tokens.pop(pid, None)
                elif current != members[pid]:
                    raise RuntimeError("backend child generation changed")
                else:
                    check_budget()
                    try:
                        tokens[pid] = native.capture(current)
                    except ProcessLookupError:
                        pending.remove(pid)
                        tokens.pop(pid, None)
            if not generation_members(marker, captured=members):
                return
            time.sleep(min(0.1, max(0, deadline - time.monotonic())))
    raise RuntimeError("owned backend descendants remain")


def stop_owned_generation(marker, *, until=None):
    if (not isinstance(marker, dict) or set(marker) != {"pid", "start", "boot", "pgid"}
            or type(marker["pid"]) is not int or marker["pid"] <= 0
            or type(marker["pgid"]) is not int or marker["pgid"] != marker["pid"]
            or not isinstance(marker["start"], str) or not marker["start"].isdigit()
            or not isinstance(marker["boot"], str) or not marker["boot"]):
        raise RuntimeError("invalid owned backend marker")
    members = generation_members(marker)
    if not members:
        return
    if sys.platform == "darwin":
        return stop_darwin_generation(marker, members, until)
    descriptors = {}
    def check_budget():
        if until is not None and time.monotonic() >= until:
            raise RuntimeError("owned backend cleanup budget exceeded")
    try:
        # Capture pidfds before TERM: a dead leader cannot prove child ownership,
        # and a numeric PID check alone cannot prevent reuse at signal time.
        for pid, member in members.items():
            check_budget()
            try:
                fd = os.pidfd_open(pid)
            except ProcessLookupError:
                continue
            descriptors[pid] = fd
            if identity(pid) != member:
                raise RuntimeError("backend child generation changed")
        generation_members(marker, captured=members)
        for sig in (signal.SIGTERM, signal.SIGKILL):
            check_budget()
            generation_members(marker, captured=members)
            for fd in descriptors.values():
                check_budget()
                try:
                    signal.pidfd_send_signal(fd, sig)
                except ProcessLookupError:
                    pass
            for _ in range(30):
                check_budget()
                if not generation_members(marker, captured=members):
                    return
                time.sleep(0.1 if until is None else min(0.1, max(0, until - time.monotonic())))
        raise RuntimeError("owned backend descendants remain")
    finally:
        for fd in descriptors.values():
            os.close(fd)


def remove_directory_contents(directory, until, *, preserve=()):
    def check_budget():
        if time.monotonic() >= until:
            raise CleanupDeadlineExceeded("registration recovery budget exceeded")
    with os.scandir(directory) as entries:
        while True:
            check_budget()
            try:
                entry = next(entries)
            except StopIteration:
                return
            if entry.name in preserve:
                continue
            check_budget()
            captured = os.stat(entry.name, dir_fd=directory, follow_symlinks=False)
            if stat.S_ISDIR(captured.st_mode):
                check_budget()
                child = os.open(entry.name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=directory)
                try:
                    opened = os.fstat(child)
                    if (captured.st_dev, captured.st_ino) != (opened.st_dev, opened.st_ino):
                        raise RuntimeError("owned cleanup directory changed")
                    remove_directory_contents(child, until)
                finally:
                    os.close(child)
                check_budget()
                current = os.stat(entry.name, dir_fd=directory, follow_symlinks=False)
                if (captured.st_dev, captured.st_ino) != (current.st_dev, current.st_ino):
                    raise RuntimeError("owned cleanup directory changed")
                os.rmdir(entry.name, dir_fd=directory)
            else:
                check_budget()
                os.unlink(entry.name, dir_fd=directory)


def publish_cleanup_barrier(directory, name, value, *, exclusive=False):
    target = name if exclusive else name + "." + secrets.token_hex(8) + ".new"
    fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=directory)
    try:
        with os.fdopen(fd, "w") as output:
            output.write(compact(value))
            output.flush()
            os.fsync(output.fileno())
            captured = registration_state.directory_identity(os.fstat(output.fileno()))
        if not exclusive:
            os.replace(target, name, src_dir_fd=directory, dst_dir_fd=directory)
        os.fsync(directory)
        return captured
    finally:
        if not exclusive:
            try:
                os.unlink(target, dir_fd=directory)
            except FileNotFoundError:
                pass


def cleanup_ready(marker, scratch):
    try:
        barrier = registration_state.cleanup_barrier(marker, scratch)
    except (OSError, ValueError, TypeError, KeyError) as exc:
        raise CleanupWorkerUnresolved("cleanup worker barrier invalid; manual barrier required") from exc
    record = marker.with_suffix(".json")
    if barrier is not None and (record.is_symlink() or not record.is_file()):
        raise CleanupWorkerUnresolved("cleanup worker barrier without owning journal; manual barrier required")
    if barrier is not None and barrier["status"] != "exited":
        raise CleanupWorkerUnresolved(f"cleanup worker {barrier['status']}; manual barrier required")
    return barrier


def clear_cleanup_barrier(marker, barrier):
    path = registration_state.cleanup_barrier_path(marker)
    directory = os.open(marker.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        if registration_state.directory_identity(os.fstat(directory)) != barrier["value"]["record_root"]:
            raise CleanupWorkerUnresolved("cleanup worker record root changed")
        current = os.stat(path.name, dir_fd=directory, follow_symlinks=False)
        if registration_state.directory_identity(current) != barrier["file_identity"]:
            raise CleanupWorkerUnresolved("cleanup worker barrier changed")
        os.unlink(path.name, dir_fd=directory)
        os.fsync(directory)
    finally:
        os.close(directory)


def remove_scratch(scratch, until, marker):
    barrier = cleanup_ready(marker, scratch)
    if barrier is not None:
        clear_cleanup_barrier(marker, barrier)
    if time.monotonic() >= until:
        raise CleanupDeadlineExceeded("registration recovery budget exceeded")
    try:
        directory = os.open(scratch, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    except FileNotFoundError:
        return
    worker = None
    worker_identity = None
    barrier_directory = None
    barrier_identity = None
    scratch_removed = False
    try:
        captured = os.fstat(directory)
        remaining = until - time.monotonic()
        reserve = min(1.0, remaining / 4)
        worker_until = until - reserve
        if remaining <= 0:
            raise CleanupDeadlineExceeded("registration recovery budget exceeded")
        barrier_directory = os.open(marker.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        barrier_value = {"version": 1, "record_root": registration_state.directory_identity(os.fstat(barrier_directory)),
                         "marker": registration_state.directory_identity(marker.stat(follow_symlinks=False)) if marker.exists() else None,
                         "scratch": registration_state.directory_identity(captured), "worker": None}
        barrier_name = registration_state.cleanup_barrier_path(marker).name
        # The durable unknown phase precedes launch, so a parent crash before
        # binding the child handle cannot authorize replacement cleanup.
        barrier_identity = publish_cleanup_barrier(barrier_directory, barrier_name, barrier_value, exclusive=True)
        # Acquire the exact child handle before cancellation can leave the parent.
        previous_mask = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGINT, signal.SIGTERM})
        try:
            worker = subprocess.Popen([sys.executable, "-B", "-c",
                "import runpy,signal,sys,time\n"
                "signal.pthread_sigmask(signal.SIG_UNBLOCK,{signal.SIGINT,signal.SIGTERM})\n"
                "deadline=time.monotonic()+float(sys.argv[3])\n"
                "adapter=runpy.run_path(sys.argv[1])\n"
                "try:\n adapter['remove_directory_contents'](int(sys.argv[2]),deadline)\n"
                "except adapter['CleanupDeadlineExceeded']:\n sys.exit(75)\n",
                str(Path(__file__).resolve()), str(directory), str(max(0, worker_until - time.monotonic()))],
                pass_fds=(directory,), close_fds=True, stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            worker_identity = identity(worker.pid)
            if worker_identity is not None and worker_identity["pid"] == worker.pid:
                barrier_value["worker"] = worker_identity
                barrier_identity = publish_cleanup_barrier(barrier_directory, barrier_name, barrier_value)
        finally:
            signal.pthread_sigmask(signal.SIG_SETMASK, previous_mask)
        try:
            result = worker.wait(timeout=max(0, worker_until - time.monotonic()))
        except subprocess.TimeoutExpired as exc:
            raise CleanupDeadlineExceeded("registration recovery budget exceeded") from exc
        if result == 75:
            raise CleanupDeadlineExceeded("registration recovery budget exceeded")
        if result != 0:
            raise RuntimeError("owned scratch cleanup worker failed")
        if time.monotonic() >= until:
            raise CleanupDeadlineExceeded("registration recovery budget exceeded")
        current = scratch.stat(follow_symlinks=False)
        if (captured.st_dev, captured.st_ino) != (current.st_dev, current.st_ino):
            raise RuntimeError("owned scratch directory changed")
        scratch.rmdir()
        scratch_removed = True
    finally:
        try:
            if worker is not None and worker.poll() is None:
                worker.terminate()
                try:
                    worker.wait(timeout=max(0, min(0.1, until - time.monotonic())))
                except subprocess.TimeoutExpired:
                    worker.kill()
                    try:
                        worker.wait(timeout=max(0, until - time.monotonic()))
                    except subprocess.TimeoutExpired as exc:
                        # A pending KILL prevents further traversal, but kernel I/O
                        # already in progress may remain unresolved past the deadline.
                        raise CleanupWorkerUnresolved(f"owned scratch cleanup worker unresolved after SIGKILL: pid={worker.pid} identity={worker_identity} scratch={scratch}") from exc
        finally:
            try:
                if worker is not None and worker.poll() is not None and barrier_identity is not None:
                    if not scratch_removed:
                        try:
                            retained = registration_state.cleanup_barrier(marker, scratch)
                        except (OSError, ValueError, TypeError, KeyError) as exc:
                            raise CleanupWorkerUnresolved("cleanup worker owned directory changed; barrier retained") from exc
                        if retained is None or retained["file_identity"] != barrier_identity:
                            raise CleanupWorkerUnresolved("cleanup worker barrier changed")
                    clear_cleanup_barrier(marker, {"value": barrier_value, "file_identity": barrier_identity})
            finally:
                if barrier_directory is not None:
                    os.close(barrier_directory)
                os.close(directory)


class Gateway:
    def __init__(self, url):
        parsed = urlsplit(url)
        if parsed.scheme != "http" or parsed.hostname not in {"127.0.0.1", "::1"} or parsed.username or parsed.password or parsed.path not in {"", "/"}:
            raise ValueError("gateway must be a loopback HTTP origin")
        self.host = parsed.hostname
        self.port = parsed.port or 80
        self.active = None
        self.active_response = None
        self.lock = threading.RLock()

    def abort(self):
        with self.lock:
            if self.active:
                transport = self.active.sock
                if transport is None and self.active_response is not None:
                    transport = getattr(getattr(self.active_response.fp, "raw", None), "_sock", None)
                if transport is not None:
                    try:
                        transport.shutdown(socket.SHUT_RDWR)
                    except OSError:
                        pass
                self.active.close()

    def request(self, method, path, payload=None, *, session=None, protocol=None, timeout=10,
                cancel_event=None, on_send=None):
        body = compact(payload).encode() if payload is not None else None
        headers = {"Accept": "application/json, text/event-stream"}
        if body is not None:
            headers["Content-Type"] = "application/json"
        if session:
            headers["Mcp-Session-Id"] = session
        if protocol:
            headers["MCP-Protocol-Version"] = protocol
        conn = GuardedHTTPConnection(self.host, self.port, timeout=timeout,
                                     cancel_event=cancel_event, on_send=on_send)
        timed_out = threading.Event()
        def deadline_expired():
            timed_out.set()
            self.abort()
        timer = threading.Timer(timeout, deadline_expired)
        timer.start()
        try:
            conn.connect()
            with self.lock:
                if timed_out.is_set():
                    raise TimeoutError("gateway request deadline exceeded")
                conn.check_cancel()
                self.active = conn
            conn.request(method, path, body, headers)
            response = conn.getresponse()
            with self.lock:
                self.active_response = response
            if response.length is not None and response.length > MAX_MESSAGE:
                raise ValueError("gateway response too large")
            content_type = response.getheader("Content-Type", "").split(";", 1)[0].strip()
            session_id = response.getheader("Mcp-Session-Id")
            if response.status >= 400:
                raise RuntimeError(f"gateway HTTP {response.status}")
            if response.status in (202, 204):
                return response.status, None, session_id
            if content_type == "text/event-stream":
                fields, used = [], 0
                while True:
                    line = response.readline(MAX_MESSAGE + 1)
                    used += len(line)
                    if used > MAX_MESSAGE:
                        raise ValueError("gateway response too large")
                    if not line:
                        if timed_out.is_set():
                            raise TimeoutError("gateway request deadline exceeded")
                        raise ValueError("SSE ended without matching result")
                    decoded = line.decode().rstrip("\r\n")
                    if decoded.startswith("data:"):
                        fields.append(decoded[5:].lstrip())
                    elif not decoded and fields:
                        event = json.loads("\n".join(fields))
                        fields = []
                        if isinstance(event, dict) and event.get("id") == (payload or {}).get("id"):
                            value = event
                            break
            else:
                data = response.read(MAX_MESSAGE + 1)
                if len(data) > MAX_MESSAGE:
                    raise ValueError("gateway response too large")
                if not data:
                    return response.status, None, session_id
                value = json.loads(data)
            if timed_out.is_set():
                raise TimeoutError("gateway request deadline exceeded")
            return response.status, value, session_id
        except (OSError, http.client.HTTPException) as exc:
            if timed_out.is_set():
                raise TimeoutError("gateway request deadline exceeded") from exc
            raise
        finally:
            timer.cancel()
            with self.lock:
                if self.active is conn:
                    self.active = None
                    self.active_response = None
            conn.close()


class Adapter:
    def __init__(self, config_path, service, cwd=None):
        if sys.platform == "darwin":
            darwin_process().require_supported()
        constructed = time.monotonic()
        self.config_path = Path(config_path)
        if not self.config_path.is_absolute() or service not in SERVICES:
            raise ValueError("absolute config and fixed service required")
        self.config = json.loads(self.config_path.read_text())
        budget = self.config.get("startup_budget_seconds")
        if budget is not None and (type(budget) not in (int, float) or not 0 < budget <= 300):
            raise ValueError("invalid startup budget")
        self.startup_until = constructed + budget if budget is not None else None
        pinned = self.config.get("gateway_registration_contract", 0)
        if type(pinned) is not int or pinned not in (0, 1):
            raise ValueError("invalid gateway registration contract")
        self.contract_pinned = pinned == 1
        self.contract = None
        self.retired = False
        self.reconnect_required = False
        self.service = service
        self.cwd = str(Path(cwd or os.getcwd()).resolve(strict=True))
        self.gateway = Gateway(self.config["gateway_url"])
        self.state_root = Path(self.config["state_root"])
        if not self.state_root.is_absolute():
            raise ValueError("state_root must be absolute")
        self.temp_root = Path(self.config["temp_root"])
        if not self.temp_root.is_absolute():
            raise ValueError("temp_root must be absolute")
        launcher = Path(self.config["backend_launcher"])
        if not launcher.is_absolute() or not launcher.is_file():
            raise ValueError("backend_launcher must be an absolute file")
        self.launcher = str(launcher)
        definition = self.config["services"][service]
        if definition["session_mode"] != ("stateless" if service == "shadcn" else "stateful"):
            raise ValueError("wrong service session mode")
        self.input_schema_dialect = definition.get("input_schema_dialect")
        if self.input_schema_dialect is not None and self.input_schema_dialect not in SCHEMA_DIALECTS:
            raise ValueError("unsupported fixed input schema dialect")
        self.deadline = float(self.config.get("call_deadline_seconds", 120))
        if not 0 < self.deadline <= 120:
            raise ValueError("invalid call deadline")
        self.owner = identity(os.getpid())
        if sys.platform == "darwin" and self.owner is None:
            raise RuntimeError("current native process identity unavailable")
        self.name = f"pilot-{service}-{secrets.token_hex(16)}"
        self.state_root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.temp_root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self.record_dir = self.state_root / "registrations"
        self.record_dir.mkdir(mode=0o700, exist_ok=True)
        self.marker_dir = self.record_dir / self.name
        self.scratch_dir = self.temp_root / ("b-" + secrets.token_hex(8))
        self.record_path = self.record_dir / (self.name + ".json")
        self.registration = {"name": self.name, "transport": "stdio", "command": sys.executable,
                             "args": [self.launcher, "--config", str(self.config_path), "--service", service,
                                      "--cwd", self.cwd, "--marker-dir", str(self.marker_dir),
                                      "--scratch-dir", str(self.scratch_dir)],
                             "env": {}, "session_mode": definition["session_mode"]}
        self.fingerprint = hashlib.sha256(compact(self.registration).encode()).hexdigest()
        self.registered = False
        self.fenced = False
        self.post_started = False
        self.create_confirmed = False
        self.catalog = None
        self.session = None
        self.protocol = PROTOCOL
        self.initialized_native = False
        self.initialized = False
        self.closed = False
        self.cancelled = threading.Event()
        created = []
        try:
            self.write_record("intent")
            created.append(self.record_path)
            self.marker_dir.mkdir(mode=0o700)
            created.append(self.marker_dir)
            fd = os.open(self.marker_dir / ".launch.lock", os.O_RDWR | os.O_CREAT | os.O_EXCL, 0o600)
            os.close(fd)
            self.scratch_dir.mkdir(mode=0o700)
            created.append(self.scratch_dir)
        except BaseException:
            for path in reversed(created):
                if path.is_dir():
                    shutil.rmtree(path)
                else:
                    path.unlink(missing_ok=True)
            raise

    def write_record(self, phase):
        record = {"name": self.name, "owner": self.owner, "registration": self.registration,
                  "fingerprint": self.fingerprint, "phase": phase,
                  "scratch_dir": str(self.scratch_dir), "protocol_version": 2,
                  "create_confirmed": self.create_confirmed}
        temp = self.record_path.with_suffix("." + secrets.token_hex(6) + ".new")
        fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(fd, "w") as output:
                output.write(compact(record))
                output.flush()
                os.fsync(output.fileno())
            os.replace(temp, self.record_path)
        finally:
            temp.unlink(missing_ok=True)
        self.phase = phase

    def startup_timeout(self, ceiling):
        remaining = ceiling if self.startup_until is None or self.initialized else min(ceiling, self.startup_until - time.monotonic())
        if remaining <= 0:
            raise RuntimeError("registration startup budget exceeded")
        return remaining

    def operation_until(self, ceiling):
        until = time.monotonic() + ceiling
        if not self.initialized and self.startup_until is not None:
            until = min(until, self.startup_until)
        return until

    def negotiate(self):
        if self.contract is not None:
            return
        if not self.contract_pinned:
            self.contract = 0
            return
        try:
            status, value, _ = self.gateway.request("GET", "/api/v0/capabilities", timeout=self.startup_timeout(10))
        except Exception as exc:
            raise RuntimeError("Required gateway registration contract 1 unavailable; no create submitted") from exc
        if (status != 200 or not isinstance(value, dict) or set(value) != {"registration_contract", "registration_deadline_seconds", "registration_resolve_deadline_seconds"}
                or type(value["registration_contract"]) is not int or value["registration_contract"] != 1
                or type(value["registration_deadline_seconds"]) is not int or value["registration_deadline_seconds"] != 45
                or type(value["registration_resolve_deadline_seconds"]) is not int or value["registration_resolve_deadline_seconds"] != 50):
            raise RuntimeError("Required gateway registration contract 1 unavailable; no create submitted")
        self.contract = 1

    def exact_server(self, *, timeout=10):
        _, servers, _ = self.gateway.request("GET", "/api/v0/servers", timeout=timeout)
        return self.matches_definition(servers, self.registration)

    @staticmethod
    def matches_definition(servers, expected):
        if not isinstance(servers, list) or any(not isinstance(item, dict) for item in servers):
            raise RuntimeError("invalid server list")
        matches = [item for item in servers if item.get("name") == expected["name"]]
        if len(matches) > 1:
            raise RuntimeError("duplicate registration name")
        if not matches:
            return False
        item = matches[0]
        args, env = item.get("args"), item.get("env")
        args = [] if args is None else args
        env = {} if env is None else env
        if (not isinstance(args, list) or any(not isinstance(arg, str) for arg in args)
                or not isinstance(env, dict) or any(not isinstance(k, str) or not isinstance(v, str) for k, v in env.items())
                or any(item.get(key) != expected[key] for key in ("name", "transport", "command", "session_mode"))
                or args != expected["args"] or env != expected["env"]
                or item.get("description", "") != expected.get("description", "")):
            raise RuntimeError("registration definition mismatch")
        return True

    def register(self):
        if self.registered:
            return
        if self.reconnect_required:
            raise RuntimeError("registration retired; reconnect required")
        self.negotiate()
        if self.retired:
            self._fresh_lifetime()
        if self.fenced and not self.create_confirmed and not self.contract:
            raise RuntimeError("registration create outcome unknown; manual barrier required")
        with self.management_lock(cancellable=True, create=True):
            with self.management_lock(cancellable=True):
                self._prepare_create_locked()
                if not self.contract:
                    self._submit_create(management_held=True)
                    return
            self._submit_create()

    def _fresh_lifetime(self):
        self.name = f"pilot-{self.service}-{secrets.token_hex(16)}"
        self.marker_dir = self.record_dir / self.name
        self.scratch_dir = self.temp_root / ("b-" + secrets.token_hex(8))
        self.record_path = self.record_dir / (self.name + ".json")
        self.registration = {**self.registration, "name": self.name,
                             "args": [*self.registration["args"][:8], str(self.marker_dir), "--scratch-dir", str(self.scratch_dir)]}
        self.fingerprint = hashlib.sha256(compact(self.registration).encode()).hexdigest()
        self.create_confirmed = self.post_started = self.retired = False
        created = []
        try:
            self.write_record("intent")
            created.append(self.record_path)
            self.marker_dir.mkdir(mode=0o700)
            created.append(self.marker_dir)
            fd = os.open(self.marker_dir / ".launch.lock", os.O_CREAT | os.O_EXCL | os.O_RDWR, 0o600)
            os.close(fd)
            self.scratch_dir.mkdir(mode=0o700)
            created.append(self.scratch_dir)
        except BaseException:
            for path in reversed(created):
                if path.is_dir():
                    shutil.rmtree(path)
                else:
                    path.unlink(missing_ok=True)
            raise

    def _prepare_create_locked(self):
        if cleanup_ready(self.marker_dir, self.scratch_dir) is not None:
            raise CleanupWorkerUnresolved("registration cleanup retained; reconnect required")
        if self.fenced:
            self._reconcile_locked()
            if self.reconnect_required:
                raise RuntimeError("registration retired; reconnect required")
        self._recover_dead_owners_locked()
        if self.cancelled.is_set():
            raise RuntimeError("registration admission cancelled before create")
        reserve = 45 if self.contract else 60
        if not self.initialized and self.startup_until is not None and self.startup_until - time.monotonic() < reserve + 10:
            raise RuntimeError("registration startup budget insufficient before create")
        self.create_confirmed = False
        self.write_record("create_pending")

    def _submit_create(self, management_held=False):
        def attempted():
            self.post_started = True
        try:
            status, value, _ = self.gateway.request("POST", "/api/v0/servers" + ("?registration_contract=1" if self.contract else ""),
                self.registration, timeout=self.startup_timeout(60), cancel_event=self.cancelled, on_send=attempted)
            if status != 201 or not isinstance(value, dict) or value.get("server", {}).get("name") != self.name:
                raise RuntimeError("registration result invalid")
            if not self.exact_server(timeout=self.startup_timeout(10)):
                raise RuntimeError("registration absent after acknowledged create")
        except Exception as exc:
            def failed():
                if not self.post_started:
                    self.write_record("intent")
                else:
                    self.fenced = True
                    self.write_record("create_unknown")
                    self.stop_observed_backend()
            if management_held:
                failed()
            else:
                with self.management_lock():
                    failed()
            if not self.post_started:
                raise RuntimeError("registration cancelled before create or pre-submit failure") from exc
            raise RuntimeError("registration create outcome unknown; manual barrier required") from exc
        def confirmed():
            self.create_confirmed = self.registered = True
            self.write_record("registered")
            self.session = self.catalog = None
            self.initialized_native = False
        if management_held:
            confirmed()
        else:
            with self.management_lock():
                confirmed()

    @contextmanager
    def management_lock(self, *, cancellable=False, create=False):
        fd = os.open(self.record_dir / (".create.lock" if create else ".recovery.lock"), os.O_RDWR | os.O_CREAT, 0o600)
        try:
            until = self.operation_until(20)
            while True:
                if cancellable and self.cancelled.is_set():
                    raise RuntimeError("registration admission cancelled before create")
                try:
                    fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() >= until:
                        raise RuntimeError("registration admission lock unavailable" if cancellable else "management lock unavailable")
                    time.sleep(0.05)
            yield
        finally:
            os.close(fd)

    def recover_dead_owners(self):
        self.negotiate()
        with self.management_lock():
            self._recover_dead_owners_locked()

    def _recover_dead_owners_locked(self):
        state = registration_state.classify_records(self.record_dir, self.temp_root, self.name)
        blocked = not state.complete
        until = time.monotonic() + self.startup_timeout(20)
        safe = [e for e in state.entries if e["classification"] in {"dead_intent", "dead_confirmed"}]
        uncertain = [e for e in state.entries if e["classification"] in {"uncertain", "invalid"}]
        snapshot = None
        if safe:
            _, snapshot, _ = self.gateway.request("GET", "/api/v0/servers", timeout=self.remaining(until))
            if not isinstance(snapshot, list) or any(not isinstance(i, dict) for i in snapshot):
                raise RuntimeError("invalid server list")
        processed = 0
        for entry in [*safe, *uncertain]:
            record = state.validated_records.get(entry["name"])
            category = entry["classification"]
            barrier = state.cleanup_barriers.get(entry["name"])
            if barrier is not None and barrier["status"] != "exited":
                blocked = True
                continue
            if category in {"invalid", "uncertain"} and (record is None or entry["owner_liveness"] != "dead" or not self.contract or not (self.record_dir / entry["name"] / ".launch.lock").is_file()):
                blocked = True
                continue
            if time.monotonic() >= until or processed >= 64:
                blocked |= category in {"uncertain", "invalid"}
                continue
            processed += 1
            try:
                definition = record["registration"]
                if category == "dead_intent":
                    if self.matches_definition(snapshot, definition):
                        blocked = True
                        continue
                elif category == "uncertain":
                    self._terminal_cleanup(definition, until)
                elif self.matches_definition(snapshot, definition):
                    self.gateway.request("DELETE", "/api/v0/servers/" + entry["name"], timeout=self.remaining(until))
                    _, remaining, _ = self.gateway.request("GET", "/api/v0/servers", timeout=self.remaining(until))
                    if self.matches_definition(remaining, definition):
                        raise RuntimeError("stale registration survived delete")
                self.retire_paths(self.record_dir / entry["name"], Path(record["scratch_dir"]), until)
                (self.record_dir / (entry["name"] + ".json")).unlink()
            except Exception as exc:
                if isinstance(exc, CleanupWorkerUnresolved):
                    print(str(exc), file=sys.stderr)
                    blocked = True
                elif category not in {"dead_intent", "dead_confirmed"} or (not isinstance(exc, CleanupDeadlineExceeded) and time.monotonic() < until):
                    blocked = True
        if blocked:
            raise RuntimeError("unresolved registration create record; manual barrier required")

    @staticmethod
    def remaining(until):
        value = until - time.monotonic()
        if value <= 0:
            raise RuntimeError("registration recovery budget exceeded")
        return value

    def _terminal_cleanup(self, definition, until):
        name = definition["name"]
        status, receipt, _ = self.gateway.request("POST", "/api/v0/servers/" + name + "/resolve", {"registration": definition}, timeout=self.remaining(until))
        if (status != 200 or not isinstance(receipt, dict) or set(receipt) != {"registration_contract", "name", "outcome", "terminal"}
                or type(receipt["registration_contract"]) is not int or receipt["registration_contract"] != 1
                or receipt["name"] != name or receipt["outcome"] not in {"present", "absent"} or receipt["terminal"] is not True):
            raise RuntimeError("registration terminal receipt invalid")
        _, servers, _ = self.gateway.request("GET", "/api/v0/servers", timeout=self.remaining(until))
        present = self.matches_definition(servers, definition)
        if present != (receipt["outcome"] == "present"):
            raise RuntimeError("registration terminal state mismatch")
        if present:
            self.gateway.request("DELETE", "/api/v0/servers/" + name, timeout=self.remaining(until))
        _, remaining, _ = self.gateway.request("GET", "/api/v0/servers", timeout=self.remaining(until))
        if self.matches_definition(remaining, definition):
            raise RuntimeError("registration survived deregistration")

    def retire_paths(self, marker_dir, scratch, until):
        self.remaining(until)
        if marker_dir.is_symlink() or scratch.is_symlink():
            raise RuntimeError("owned path identity changed")
        if not marker_dir.exists():
            remove_scratch(scratch, until, marker_dir)
            return
        gate = marker_dir / ".launch.lock"
        fd = os.open(gate, os.O_RDWR | os.O_NOFOLLOW) if gate.exists() else None
        pure_intent = False
        sentinel_created = False
        try:
            if fd is not None:
                captured = marker_dir.stat()
                while True:
                    try:
                        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
                        break
                    except BlockingIOError:
                        time.sleep(min(0.05, self.remaining(until)))
                current = marker_dir.stat()
                gate_identity, published_gate = os.fstat(fd), gate.stat()
                if (marker_dir.is_symlink() or scratch.is_symlink()
                        or (captured.st_dev, captured.st_ino) != (current.st_dev, current.st_ino)
                        or (gate_identity.st_dev, gate_identity.st_ino) != (published_gate.st_dev, published_gate.st_ino)):
                    raise RuntimeError("owned marker directory changed")
                self.remaining(until)
                record_path = marker_dir.with_suffix(".json")
                prior_cleanup = cleanup_ready(marker_dir, scratch)
                if record_path.is_file():
                    record = json.loads(record_path.read_text())
                    if record.get("phase") == "intent":
                        registration_state.validate_record(record_path, record, self.record_dir, self.temp_root,
                                                           cleanup_controls=prior_cleanup is not None)
                        pure_intent = True
                if prior_cleanup is not None:
                    if pure_intent:
                        (marker_dir / ".retired").unlink(missing_ok=True)
                    clear_cleanup_barrier(marker_dir, prior_cleanup)
                sentinel_created = not (marker_dir / ".retired").exists()
                sentinel = os.open(marker_dir / ".retired", os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
                try:
                    os.fsync(sentinel)
                finally:
                    os.close(sentinel)
                directory = os.open(marker_dir, os.O_RDONLY | os.O_DIRECTORY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
            for path in marker_dir.glob("*.json"):
                self.remaining(until)
                if path.is_symlink():
                    raise RuntimeError("owned marker symlink")
                stop_owned_generation(json.loads(path.read_text()), until=until)
            if any(member_of_generation(json.loads(path.read_text())) for path in marker_dir.glob("*.json")):
                raise RuntimeError("owned backend descendants remain")
            self.remaining(until)
            remove_scratch(scratch, until, marker_dir)
            directory = os.open(marker_dir, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                remove_directory_contents(directory, until, preserve={".launch.lock", ".retired"})
            finally:
                os.close(directory)
            self.remaining(until)
            # A retained hard link restores the original gate inode if final
            # rmdir fails; replacing it would split delayed launchers and retirement
            # across different locks.
            backup = marker_dir.parent / (".retire-gate-" + secrets.token_hex(16))
            if fd is not None:
                os.link(gate, backup, follow_symlinks=False)
                saved, linked = os.fstat(fd), backup.stat(follow_symlinks=False)
                if (saved.st_dev, saved.st_ino) != (linked.st_dev, linked.st_ino):
                    backup.unlink()
                    raise RuntimeError("owned marker gate changed during cleanup")
            try:
                (marker_dir / ".retired").unlink(missing_ok=True)
                gate.unlink(missing_ok=True)
                marker_dir.rmdir()
            except BaseException:
                if fd is not None and backup.exists():
                    if gate.exists():
                        current = gate.stat(follow_symlinks=False)
                        saved = os.fstat(fd)
                        if (current.st_dev, current.st_ino) != (saved.st_dev, saved.st_ino):
                            raise RuntimeError(f"owned marker gate changed during cleanup; original gate retained at {backup}")
                    else:
                        os.rename(backup, gate)
                sentinel = os.open(marker_dir / ".retired", os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW, 0o600)
                try:
                    os.fsync(sentinel)
                finally:
                    os.close(sentinel)
                raise
            finally:
                if backup.exists():
                    restored = False
                    if gate.exists() and fd is not None:
                        current, saved = gate.stat(follow_symlinks=False), os.fstat(fd)
                        restored = (current.st_dev, current.st_ino) == (saved.st_dev, saved.st_ino)
                    if not marker_dir.exists() or restored:
                        backup.unlink()
        except BaseException:
            if pure_intent and sentinel_created:
                (marker_dir / ".retired").unlink(missing_ok=True)
            raise
        finally:
            if fd is not None:
                os.close(fd)

    def markers_gone(self):
        for path in self.marker_dir.glob("*.json"):
            marker = json.loads(path.read_text())
            if member_of_generation(marker):
                return False
        return True

    def stop_observed_backend(self):
        until = self.operation_until(6)
        for path in self.marker_dir.glob("*.json"):
            try:
                self.remaining(until)
                stop_owned_generation(json.loads(path.read_text()), until=until)
            except Exception as exc:
                print(f"uncertain backend cleanup unresolved: {type(exc).__name__}", file=sys.stderr)

    def prune_markers(self):
        for path in self.marker_dir.glob("*.json"):
            if not member_of_generation(json.loads(path.read_text())):
                path.unlink()

    def reconcile(self):
        with self.management_lock():
            self._reconcile_locked()

    def _reconcile_locked(self):
        cleanup_ready(self.marker_dir, self.scratch_dir)
        uncertain = not self.create_confirmed and self.post_started
        if uncertain and not self.contract:
            raise RuntimeError("registration create outcome unknown; manual barrier required")
        until = self.operation_until(50 if self.contract else 20)
        if self.contract:
            if not (self.marker_dir / ".launch.lock").is_file():
                raise RuntimeError("old launcher requires manual barrier")
            self._terminal_cleanup(self.registration, until)
        else:
            if self.exact_server(timeout=self.remaining(until)):
                self.gateway.request("DELETE", "/api/v0/servers/" + self.name, timeout=self.remaining(until))
            if self.exact_server(timeout=self.remaining(until)):
                raise RuntimeError("registration survived deregistration")
        self.retire_paths(self.marker_dir, self.scratch_dir, until)
        self.registered = False
        self.fenced = False
        self.session = None
        self.initialized_native = False
        self.catalog = None
        self.retired = True
        self.reconnect_required = uncertain
        self.record_path.unlink(missing_ok=True)

    def close(self):
        if self.closed:
            return
        if self.retired:
            self.closed = True
            return
        self.gateway.abort()
        try:
            if self.post_started and not self.create_confirmed:
                self.fenced = True
                if self.phase != "create_unknown":
                    self.write_record("create_unknown")
                if not self.contract:
                    self.stop_observed_backend()
                    print("adapter create outcome unresolved; ownership retained", file=sys.stderr)
                    self.closed = True
                    return
                self.reconcile()
            if self.create_confirmed:
                if not self.retired:
                    self.reconcile()
            if not self.retired:
                self.retire_paths(self.marker_dir, self.scratch_dir, self.operation_until(20))
            self.record_path.unlink(missing_ok=True)
            self.closed = True
        except Exception as exc:
            detail = str(exc) if isinstance(exc, CleanupWorkerUnresolved) else type(exc).__name__
            print(f"adapter cleanup unresolved: {detail}", file=sys.stderr)

    def native(self, method, params=None, *, timeout=10, notification=False):
        request_id = secrets.token_hex(8)
        request = {"jsonrpc": "2.0", "method": method}
        if not notification:
            request["id"] = request_id
        if params is not None:
            request["params"] = params
        try:
            status, response, session = self.gateway.request("POST", "/mcp", request,
                session=self.session, protocol=self.protocol if self.session else None, timeout=self.startup_timeout(timeout),
                cancel_event=self.cancelled if method == "tools/call" else None)
        except Exception as exc:
            if method == "tools/call":
                self.unknown_tool_effect()
                raise UnknownToolOutcome("tool outcome unknown; no replay") from exc
            raise
        if session:
            self.session = session
        if notification:
            if status not in (200, 202, 204):
                raise RuntimeError("notification rejected")
            return None
        if not isinstance(response, dict) or response.get("id") != request_id:
            if method == "tools/call":
                self.unknown_tool_effect()
                raise UnknownToolOutcome("tool outcome unknown; no replay")
            raise RuntimeError("native response identity mismatch")
        if method == "tools/call" and "result" not in response and "error" not in response:
            self.unknown_tool_effect()
            raise UnknownToolOutcome("tool outcome unknown; no replay")
        if method == "tools/call" and "error" in response:
            code = response["error"].get("code") if isinstance(response["error"], dict) else None
            if code == -32603 or isinstance(code, int) and -32099 <= code <= -32000:
                self.unknown_tool_effect()
                raise UnknownToolOutcome("tool outcome unknown; no replay")
        return response

    def unknown_tool_effect(self):
        self.fenced = True
        self.write_record("unknown")
        try:
            self.reconcile()
        except Exception as exc:
            print(f"adapter unknown-effect cleanup unresolved: {type(exc).__name__}", file=sys.stderr)

    def ensure_native(self):
        if self.initialized_native:
            return
        response = self.native("initialize", {"protocolVersion": self.protocol,
            "capabilities": {}, "clientInfo": {"name": "mcpjungle-connection-adapter", "version": "1"}})
        result = response.get("result", {})
        if "error" in response or not isinstance(result, dict):
            raise RuntimeError("native initialize failed")
        self.protocol = result.get("protocolVersion", self.protocol)
        self.native_init_result = result
        self.native("notifications/initialized", notification=True)
        self.initialized_native = True

    def ensure_catalog(self):
        self.prune_markers()
        if self.fenced:
            self.reconcile()
        if self.catalog is not None:
            return
        self.register()
        self.ensure_native()
        response = self.native("tools/list")
        if "error" in response:
            raise RuntimeError("native tools/list failed")
        tools = response.get("result", {}).get("tools")
        if not isinstance(tools, list):
            raise RuntimeError("invalid tools catalog")
        prefix = self.name + "__"
        selected = []
        for tool in tools:
            if isinstance(tool, dict) and tool.get("name", "").startswith(prefix):
                projected = {**tool, "name": tool["name"][len(prefix):]}
                if self.input_schema_dialect is not None:
                    schema = projected.get("inputSchema")
                    if not isinstance(schema, dict):
                        raise RuntimeError("tool input schema missing")
                    existing = schema.get("$schema")
                    if existing is not None and existing != self.input_schema_dialect:
                        raise RuntimeError("tool input schema dialect conflict")
                    projected["inputSchema"] = {"$schema": self.input_schema_dialect, **schema}
                selected.append(projected)
        if not selected:
            raise RuntimeError("registration tools absent")
        for endpoint in ("/api/v0/prompts?server=", "/api/v0/resources?server="):
            _, items, _ = self.gateway.request("GET", endpoint + self.name, timeout=self.startup_timeout(10))
            if not isinstance(items, list):
                raise RuntimeError("non-tool capability inventory unavailable")
            if items:
                raise RuntimeError("non-tool capability would be lost")
        self.catalog = selected

    def dispatch(self, request):
        if not isinstance(request, dict) or request.get("jsonrpc") != "2.0":
            return None
        method = request.get("method")
        request_id = request.get("id")
        if request_id is None:
            return None
        try:
            if method == "initialize":
                self.ensure_catalog()
                self.initialized = True
                result = {"protocolVersion": self.protocol, "capabilities": {"tools": {"listChanged": False}},
                          "serverInfo": {"name": self.service, "version": "1"}}
                if "instructions" in self.native_init_result:
                    result["instructions"] = self.native_init_result["instructions"]
            elif not self.initialized:
                raise ValueError("initialize required")
            elif method == "ping":
                result = {}
            elif method == "tools/list":
                self.ensure_catalog()
                result = {"tools": self.catalog}
            elif method == "tools/call":
                self.ensure_catalog()
                params = request.get("params", {})
                name = params.get("name")
                if name not in {tool["name"] for tool in self.catalog} or not isinstance(params.get("arguments", {}), dict):
                    raise ValueError("unknown tool or invalid arguments")
                forwarded = {**params, "name": self.name + "__" + name}
                response = self.native("tools/call", forwarded, timeout=self.deadline)
                self.prune_markers()
                if "error" in response:
                    return {"jsonrpc": "2.0", "id": request_id, "error": response["error"]}
                result = response["result"]
            else:
                return {"jsonrpc": "2.0", "id": request_id,
                        "error": {"code": -32601, "message": "Method not found"}}
            return {"jsonrpc": "2.0", "id": request_id, "result": result}
        except Exception as exc:
            if method == "tools/call" and self.cancelled.is_set() and not isinstance(exc, UnknownToolOutcome):
                self.unknown_tool_effect()
                exc = UnknownToolOutcome("tool outcome unknown; no replay")
            if self.post_started and not self.create_confirmed:
                message = "registration create outcome unknown; manual barrier required"
            else:
                message = "tool outcome unknown; registration fenced" if self.fenced else str(exc)
            return {"jsonrpc": "2.0", "id": request_id,
                    "error": {"code": -32000, "message": message}}


def serve(adapter):
    inbox = queue.Queue()
    cancelled = set()
    active_id = [None]
    stopped = threading.Event()
    state_lock = threading.Lock()

    def read():
        while True:
            line = sys.stdin.buffer.readline(MAX_MESSAGE + 1)
            if not line:
                with state_lock:
                    stopped.set()
                    adapter.cancelled.set()
                adapter.gateway.abort()
                inbox.put(None)
                return
            if len(line) > MAX_MESSAGE:
                with state_lock:
                    stopped.set()
                    adapter.cancelled.set()
                adapter.gateway.abort()
                inbox.put(None)
                return
            try:
                message = json.loads(line)
            except (UnicodeError, json.JSONDecodeError):
                continue
            if not isinstance(message, dict):
                continue
            request_id = message.get("id")
            if request_id is not None and not isinstance(request_id, (str, int)):
                continue
            if message.get("method") == "notifications/cancelled":
                params = message.get("params")
                if not isinstance(params, dict):
                    continue
                target = params.get("requestId")
                if not isinstance(target, (str, int)):
                    continue
                with state_lock:
                    cancelled.add(target)
                    if target == active_id[0]:
                        adapter.cancelled.set()
                        adapter.gateway.abort()
            inbox.put(message)

    threading.Thread(target=read, daemon=True).start()
    try:
        while True:
            message = inbox.get()
            if message is None or stopped.is_set():
                break
            if message.get("method") == "notifications/cancelled":
                continue
            with state_lock:
                if stopped.is_set():
                    break
                if message.get("id") in cancelled:
                    cancelled.discard(message["id"])
                    continue
                adapter.cancelled.clear()
                active_id[0] = message.get("id")
            try:
                response = adapter.dispatch(message)
            finally:
                with state_lock:
                    active_id[0] = None
            if response is not None:
                sys.stdout.write(compact(response) + "\n")
                sys.stdout.flush()
                if message.get("method") == "initialize" and "error" in response:
                    break
    finally:
        adapter.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True)
    parser.add_argument("--service", required=True, choices=sorted(SERVICES))
    args = parser.parse_args()
    adapter = Adapter(args.config, args.service)
    def stop(_signum, _frame):
        adapter.gateway.abort()
        raise SystemExit(0)
    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    serve(adapter)


if __name__ == "__main__":
    main()
