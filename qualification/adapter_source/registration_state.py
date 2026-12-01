"""Read-only, bounded classification of private registration journals."""

import hashlib
import importlib.util
import json
import os
from pathlib import Path
import stat
import sys
import time


SERVICES = {"shadcn", "next-devtools", "playwright"}
RECORD_KEYS = {"name", "owner", "registration", "fingerprint", "phase",
               "scratch_dir", "protocol_version", "create_confirmed"}
PHASES = {"intent", "create_pending", "create_unknown", "registered", "unknown", "closed"}
CLEANUP_PREFIX = ".cleanup-worker-"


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


def process_identity(pid):
    if sys.platform == "darwin":
        return darwin_process().identity(pid)
    try:
        data = Path(f"/proc/{pid}/stat").read_text()
        return {"pid": pid, "start": data[data.rfind(")") + 2:].split()[19],
                "boot": Path("/proc/sys/kernel/random/boot_id").read_text().strip()}
    except (FileNotFoundError, ProcessLookupError):
        return None


def compact(value):
    return json.dumps(value, separators=(",", ":"), ensure_ascii=False)


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON key")
        result[key] = value
    return result


def directory_identity(value):
    return {"device": value.st_dev, "inode": value.st_ino}


def cleanup_barrier_path(marker):
    return marker.parent / (CLEANUP_PREFIX + marker.name)


def cleanup_barrier(marker, scratch):
    path = cleanup_barrier_path(marker)
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return None
    with os.fdopen(fd, "rb") as source:
        captured = os.fstat(source.fileno())
        if not stat.S_ISREG(captured.st_mode):
            raise ValueError("cleanup worker barrier is not a regular file")
        data = source.read(4097)
    if len(data) > 4096:
        raise ValueError("cleanup worker barrier size limit")
    value = json.loads(data, object_pairs_hook=unique_object)
    if not isinstance(value, dict) or set(value) != {"version", "record_root", "marker", "scratch", "worker"} or type(value["version"]) is not int or value["version"] != 1:
        raise ValueError("invalid cleanup worker barrier")
    for key in ("record_root", "marker", "scratch"):
        binding = value[key]
        if key == "marker" and binding is None:
            continue
        if (not isinstance(binding, dict) or set(binding) != {"device", "inode"}
                or any(type(binding[field]) is not int or binding[field] < 0 for field in binding)):
            raise ValueError("invalid cleanup directory identity")
    if (directory_identity(marker.parent.stat(follow_symlinks=False)) != value["record_root"]
            or (directory_identity(marker.stat(follow_symlinks=False)) if marker.exists() else None) != value["marker"]):
        raise ValueError("cleanup worker directory identity changed")
    worker = value["worker"]
    status = "launch_unknown"
    if worker is not None:
        if (not isinstance(worker, dict) or set(worker) != {"pid", "start", "boot"}
                or type(worker["pid"]) is not int or worker["pid"] <= 0
                or not isinstance(worker["start"], str) or not worker["start"].isdigit()
                or not isinstance(worker["boot"], str) or not worker["boot"]):
            raise ValueError("invalid cleanup worker generation")
        try:
            status = "alive" if process_identity(worker["pid"]) == worker else "exited"
        except (OSError, ValueError, IndexError, RuntimeError):
            status = "unknown"
    try:
        scratch_identity = directory_identity(scratch.stat(follow_symlinks=False))
    except FileNotFoundError:
        scratch_identity = None
    if scratch_identity != value["scratch"] and not (scratch_identity is None and status == "exited"):
        raise ValueError("cleanup worker scratch identity changed")
    return {"status": status, "value": value, "file_identity": directory_identity(captured)}


class Classification:
    def __init__(self, entries, validated_records, complete, cleanup_barriers=None):
        self.entries = tuple(entries)
        self.validated_records = validated_records
        self.complete = complete
        self.cleanup_barriers = cleanup_barriers or {}


def validate_record(path, record, record_root, temp_root, *, cleanup_controls=False):
    if not isinstance(record, dict) or set(record) != RECORD_KEYS:
        raise ValueError("record shape or legacy protocol")
    name, owner, definition = record["name"], record["owner"], record["registration"]
    service = next((s for s in SERVICES if isinstance(name, str) and name.startswith("pilot-" + s + "-")), None)
    if (service is None or len(name) != len("pilot-" + service + "-") + 32
            or any(c not in "0123456789abcdef" for c in name[-32:])
            or path.name != name + ".json"):
        raise ValueError("registration name mismatch")
    if (record["protocol_version"] != 2 or record["phase"] not in PHASES
            or not isinstance(record["create_confirmed"], bool)
            or not isinstance(owner, dict) or set(owner) != {"pid", "start", "boot"}
            or type(owner["pid"]) is not int or owner["pid"] <= 0
            or not isinstance(owner["start"], str) or not owner["start"].isdigit()
            or not isinstance(owner["boot"], str) or not owner["boot"]):
        raise ValueError("lifecycle or owner identity invalid")
    if not isinstance(definition, dict) or set(definition) != {"name", "transport", "command", "args", "env", "session_mode"}:
        raise ValueError("registration definition invalid")
    args = definition["args"]
    scratch = Path(record["scratch_dir"]) if isinstance(record["scratch_dir"], str) else Path(".")
    marker = record_root / name
    if (definition["name"] != name or definition["transport"] != "stdio"
            or not isinstance(definition["command"], str) or not Path(definition["command"]).is_absolute()
            or definition["env"] != {} or definition["session_mode"] != ("stateless" if service == "shadcn" else "stateful")
            or not isinstance(args, list) or len(args) != 11 or not all(isinstance(a, str) for a in args)
            or args[1::2] != ["--config", "--service", "--cwd", "--marker-dir", "--scratch-dir"]
            or any(not Path(args[i]).is_absolute() for i in (0, 2, 6))
            or args[4] != service or args[8] != str(marker) or args[10] != str(scratch)
            or record["fingerprint"] != hashlib.sha256(compact(definition).encode()).hexdigest()
            or scratch.parent != temp_root or len(scratch.name) != 18 or not scratch.name.startswith("b-")
            or any(c not in "0123456789abcdef" for c in scratch.name[2:])
            or marker.is_symlink() or scratch.is_symlink()
            or (marker.exists() and not marker.is_dir()) or (scratch.exists() and not scratch.is_dir())):
        raise ValueError("definition, fingerprint or owned path mismatch")
    if record["phase"] == "intent":
        allowed = {".launch.lock", ".retired"} if cleanup_controls else {".launch.lock"}
        if record["create_confirmed"] or (marker.exists() and any(p.name not in allowed for p in marker.iterdir())) or (scratch.exists() and any(scratch.iterdir())):
            raise ValueError("intent has submitted or unexpected state")
    return record


def classify_records(record_root, temp_root, exclude_name=None, *, max_entries=256, max_record_bytes=65536,
                     max_scan_entries=4096, scan_budget_seconds=2):
    """Return public metadata and private validated records; never mutate or contact a gateway."""
    record_root, temp_root = Path(record_root), Path(temp_root)
    if (not record_root.is_absolute() or not temp_root.is_absolute()
            or any(type(bound) is not int or bound <= 0 for bound in (max_entries, max_record_bytes, max_scan_entries))
            or type(scan_budget_seconds) not in (int, float) or not 0 < scan_budget_seconds <= 20):
        raise ValueError("exact absolute roots and positive bound required")
    entries, validated, barriers = [], {}, {}
    complete = True
    if record_root.is_symlink() or temp_root.is_symlink() or not record_root.is_dir() or not temp_root.is_dir():
        return Classification(entries, validated, False)
    until = time.monotonic() + scan_budget_seconds
    visited = 0
    try:
        for path in record_root.iterdir():
            if visited >= max_scan_entries or time.monotonic() >= until:
                complete = False
                break
            visited += 1
            if path.name.startswith(CLEANUP_PREFIX) and not (record_root / (path.name[len(CLEANUP_PREFIX):] + ".json")).exists():
                if len(entries) >= max_entries:
                    complete = False
                    break
                entries.append({"name": path.name[len(CLEANUP_PREFIX):], "phase": None, "owner_liveness": "unknown",
                                "classification": "invalid", "validation_issue": "orphan cleanup worker barrier"})
                continue
            if not path.name.startswith("pilot-") or not path.name.endswith(".json"):
                continue
            if path.name == str(exclude_name) + ".json":
                continue
            if len(entries) >= max_entries:
                complete = False
                break
            name, phase, liveness, classification, issue = path.stem, None, "unknown", "invalid", None
            try:
                fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                with os.fdopen(fd, "rb") as source:
                    if not stat.S_ISREG(os.fstat(source.fileno()).st_mode):
                        raise ValueError("record is not a regular file")
                    data = source.read(max_record_bytes + 1)
                if len(data) > max_record_bytes:
                    raise ValueError("record size limit")
                record = json.loads(data, object_pairs_hook=unique_object)
                if isinstance(record, dict):
                    phase = record.get("phase") if isinstance(record.get("phase"), str) and record["phase"] in PHASES else None
                marker = record_root / name
                barrier_path = cleanup_barrier_path(marker)
                record = validate_record(path, record, record_root, temp_root,
                                         cleanup_controls=barrier_path.exists() or barrier_path.is_symlink())
                barriers[name] = {"status": "invalid"}
                barrier = cleanup_barrier(marker, Path(record["scratch_dir"]))
                if barrier is None:
                    barriers.pop(name)
                else:
                    barriers[name] = barrier
                try:
                    liveness = "alive" if process_identity(record["owner"]["pid"]) == record["owner"] else "dead"
                except (OSError, ValueError, IndexError, RuntimeError):
                    liveness = "unknown"
                if barrier is not None and barrier["status"] != "exited":
                    classification = "uncertain"
                elif liveness == "unknown":
                    classification = "uncertain"
                elif record["phase"] == "create_unknown" or record["phase"] == "create_pending" and liveness == "dead":
                    classification = "uncertain"
                elif liveness == "alive":
                    classification = "active"
                elif record["phase"] == "intent":
                    classification = "dead_intent"
                elif record["create_confirmed"]:
                    classification = "dead_confirmed"
                else:
                    classification = "uncertain"
                validated[name] = record
            except (OSError, ValueError, TypeError, KeyError) as exc:
                issue = str(exc) if isinstance(exc, ValueError) else type(exc).__name__
            entries.append({"name": name, "phase": phase, "owner_liveness": liveness,
                            "classification": classification, "validation_issue": issue})
    except OSError:
        complete = False
    return Classification(entries, validated, complete, barriers)
