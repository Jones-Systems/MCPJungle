#!/usr/bin/env python3
"""Prepare isolated native qualification; every effect needs its own covered envelope.

This file does not recover, replay, or clean the formerly denied invocation.
Argument values and receipts describe effects; they do not grant authority.
"""

import argparse
import datetime
import hashlib
import io
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import stat
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.parse
import urllib.request


SOURCE = Path("/Users/mjones/MCPJungle-worktrees/mac-owner-fork-20261001")
ROOT = SOURCE / ".qualification/validation-independent-8e4ec3394861"
RECEIPTS = SOURCE / ".qualification/validation-independent-8e4ec3394861-receipts"
BASE = "ed9c6c61a2445ed2605d290243f6e1198bc37a97"
BRANCH = "work/mac-owner-fork-qualification-20261001"
INPUT_SHA = "99369164796f8721d9d0684259353f0cea582d54803ca89278a82583e0408665"
ARCHIVE_SHA = "ae9abc897af05a611e73fbadf4567af41d0b10c00909581fd201fafc9fedaf79"
ARCHIVE_BYTES = 1471249
GO_MOD_SHA = "bb5059b70e3e03d3db8075519d78f474d7f16ef1c8ea977fd2f90f2373345c95"
GO_SUM_SHA = "7082717c43012135368ba22622cfc435bbe658fa9709a4166699fcdee968dcb9"
ASSETS = {
    "assets/index-CpW4fVQD.css": (17770, "1d815a377a8fcf6b921a6883f8bb9ff64bf8cd46dc469ba639fb9c2efd4ccc21"),
    "assets/index-DUqv2k4t.js": (190288, "13630f8c55e3ce5510290f53002b78f8855e8262642e1db26bcc01aac4a41251"),
    "assets/logo-DL7lEei4.png": (1437218, "cd833635bf51b3cbb9e21d08b3bd973e1ffbdf64416c98c57bc87cf7944805c2"),
    "index.html": (406, "9bd4de73e1c1fb73212cd3d1fcf11c2af1d6e1fcadc5f73eb121810b44a575e9"),
}
NEW_SOURCE = sorted((
    "cmd/registration_guard_darwin_test.go", "cmd/registration_guard_lock_darwin.go",
    "cmd/registration_guard_lock_darwin_test.go", "cmd/registration_guard_lock_linux.go",
    "cmd/registration_guard_supported.go", "cmd/registration_guard_qualification.py",
    "internal/service/mcp/registration_owned_darwin_test.go",
    "internal/service/mcp/registration_platform.go", "internal/service/mcp/registration_platform_test.go",
))
CHECKS = {
    "guard": ["cmd/registration_guard_supported.go", "cmd/registration_guard_lock_darwin.go",
              "cmd/registration_guard_test.go", "cmd/registration_guard_darwin_test.go",
              "cmd/registration_guard_lock_darwin_test.go", "-run", "^TestRegistrationGuard"],
    "lifecycle": ["./internal/service/mcp", "-run",
                  "^Test(DarwinOwnedRegistration|RegistrationPlatform|RegistrationCapabilityRequiresMigratedGuardedStorage|ManagedCapabilityDeclinesInMemorySQLite)"],
    "union": ["./cmd", "./internal/service/mcp", "./internal/api", "./internal/db"],
}
GUARD_TESTS = {
    "TestRegistrationGuardSameDatabaseInode", "TestRegistrationGuardDoesNotClaimDurabilityForMemoryOrURI",
    "TestRegistrationGuardNativeWriterFixture", "TestRegistrationGuardNativeWriterLifetimeAndWait",
    "TestRegistrationGuardIdentityAndAcquireFailure", "TestRegistrationGuardRetainedDescriptorExcludesWriter",
    "TestRegistrationGuardSQLiteConcurrentDurability", "TestRegistrationGuardDarwinDescriptionLifetime",
    "TestRegistrationGuardDarwinAcquisitionError", "TestRegistrationGuardDarwinSQLiteMigrationAndCheckpoint",
}
GIB = 1024 ** 3


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def digest(data):
    return hashlib.sha256(data).hexdigest()


def regular_bytes(path, maximum=None):
    for parent in path.parents:
        if parent == SOURCE.parent:
            break
        info = parent.lstat()
        require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid(), "input parent identity/ownership")
    before = path.lstat()
    require(stat.S_ISREG(before.st_mode) and before.st_uid == os.getuid(), "unowned/nonregular input")
    require(maximum is None or before.st_size <= maximum, "input exceeds bound")
    with path.open("rb") as handle:
        opened = os.fstat(handle.fileno())
        require((opened.st_dev, opened.st_ino) == (before.st_dev, before.st_ino), "input identity changed")
        data = handle.read() if maximum is None else handle.read(maximum + 1)
    after = path.lstat()
    require((before.st_dev, before.st_ino, before.st_size, before.st_mtime_ns) ==
            (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns), "input changed during read")
    require(maximum is None or len(data) <= maximum, "input exceeds bound")
    return data


def identity(path):
    info = path.lstat()
    require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid(), "unowned/non-directory target")
    return [info.st_dev, info.st_ino]


def git(*args):
    return subprocess.check_output(["git", "-C", str(SOURCE), *args])


def bind(candidate):
    require(git("rev-parse", "--show-toplevel").decode().strip() == str(SOURCE), "worktree drift")
    require(git("rev-parse", "HEAD").decode().strip() == BASE, "HEAD drift")
    require(git("branch", "--show-current").decode().strip() == BRANCH, "branch drift")
    other = git("ls-files", "--others", "--exclude-standard", "-z").decode().split("\0")
    own_prefixes = (str(ROOT.relative_to(SOURCE)) + "/", str(RECEIPTS.relative_to(SOURCE)) + "/")
    require(all(not p or p in NEW_SOURCE or p.startswith(own_prefixes) for p in other), "unowned source change")
    diff = git("diff", "--binary", "--no-ext-diff")
    for name in NEW_SOURCE:
        result = subprocess.run(["git", "diff", "--no-index", "--binary", "--no-ext-diff", "/dev/null", name],
                                cwd=SOURCE, capture_output=True)
        require(result.returncode == 1, "new source preimage drift")
        diff += result.stdout
    require(digest(diff) == candidate, "candidate drift")
    paths = sorted(set(filter(None, git("ls-files", "-z").decode().split("\0"))) | set(NEW_SOURCE))
    inputs = []
    manifest = []
    for name in paths:
        path = SOURCE / name
        if not path.exists():
            require(name == "cmd/registration_guard_linux.go", "unexpected source deletion")
            continue
        require(path.name not in {".env", ".npmrc", "auth.json", "config.toml"}, "protected source name")
        content = regular_bytes(path)
        manifest.append([name, digest(content)])
        if name.startswith("web/dashboard/") or name in {
            "assets/logo.png", "scripts/build-dashboard.sh", "internal/dashboardui/embed.go"
        }:
            inputs.append([name, digest(content)])
    require(len(inputs) == 18 and digest(json.dumps(inputs, separators=(",", ":")).encode()) == INPUT_SHA,
            "dashboard input provenance drift")
    require(digest(regular_bytes(SOURCE / "go.mod")) == GO_MOD_SHA, "go.mod drift")
    require(digest(regular_bytes(SOURCE / "go.sum")) == GO_SUM_SHA, "go.sum drift")
    return manifest


def write_new(path, value):
    with path.open("x", encoding="utf-8") as handle:
        json.dump(value, handle, sort_keys=True, indent=2)
        handle.write("\n")
        handle.flush()
        os.fsync(handle.fileno())


def sync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def placement_lifetime(candidate):
    value = json.loads(regular_bytes(RECEIPTS / "lifetime.json", 32768))
    require(value["schema"] == "qualification-placement-lifetime/v1" and
            value["candidate"] == candidate and value["uid"] == os.getuid() and
            value["receipts"] == identity(RECEIPTS), "placement lifetime identity mismatch")
    require(value["state"] in {"placement-only", "nonplacement-attempted"} and
            type(value["nonplacement_attempts"]) is list, "unknown lifetime state")
    require(set(value["phases"]) == {"init", "assets"} and all(
        state in {"not-attempted", "started", "succeeded", "failed-retained", "cancelled-retained"}
        for state in value["phases"].values()), "unknown placement phase")
    return value


def replace_lifetime(candidate, change):
    path = RECEIPTS / "lifetime.json"
    before = regular_bytes(path, 32768)
    value = placement_lifetime(candidate)
    change(value)
    require(len(json.dumps(value).encode()) <= 32768, "lifetime receipt exceeds bound")
    temporary = RECEIPTS / "lifetime.next.json"
    write_new(temporary, value)
    require(regular_bytes(path, 32768) == before, "concurrent lifetime change")
    os.replace(temporary, path)
    sync_directory(RECEIPTS)


def nonplacement_attempt(candidate, phase, potential_effects):
    # Latch before any Go/version/provision process; even an unstarted attempt blocks abandonment.
    def change(value):
        value["state"] = "nonplacement-attempted"
        value["nonplacement_attempts"].append({"phase": phase, "potential_effects": potential_effects})
    replace_lifetime(candidate, change)


class PlacementCancelled(RuntimeError):
    pass


def placement_phase(candidate, phase, operation):
    require(placement_lifetime(candidate)["phases"][phase] == "not-attempted",
            "placement attempt requires reconciliation; no retry")

    def set_state(state):
        replace_lifetime(candidate, lambda value: value["phases"].__setitem__(phase, state))

    def cancel(signum, frame):
        raise PlacementCancelled("placement cancelled; retain for identity-safe reconciliation")

    handlers = {s: signal.signal(s, cancel) for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
    try:
        set_state("started")
        operation()
        set_state("succeeded")
    except BaseException as failure:
        # A second signal or receipt-write failure leaves an unfinished state, which also blocks deletion.
        state = "cancelled-retained" if isinstance(failure, (PlacementCancelled, KeyboardInterrupt)) else "failed-retained"
        set_state(state)
        raise
    finally:
        for signum, original in handlers.items():
            signal.signal(signum, original)


def new_output(path):
    relative = path.relative_to(ROOT)
    parent = ROOT
    for component in relative.parts[:-1]:
        parent = parent / component
        if not os.path.lexists(parent):
            parent.mkdir(mode=0o700)
        identity(parent)
    require(not os.path.lexists(path), "owned output collision/unknown effect")
    return path.open("xb")


def owned(candidate):
    marker = json.loads(regular_bytes(RECEIPTS / "owner.json", 32768))
    require(marker["candidate"] == candidate and marker["uid"] == os.getuid(), "ownership receipt mismatch")
    for key, path in (("parent", ROOT.parent), ("root", ROOT), ("receipts", RECEIPTS)):
        require(identity(path) == marker[key], "owned root identity changed")
    for name, expected in marker["directories"].items():
        require(identity(ROOT / name) == expected, "owned support directory changed")
    return marker


def initialize(candidate, manifest):
    require(not os.path.lexists(ROOT) and not os.path.lexists(RECEIPTS), "target collision/unknown prior effect")
    require(shutil.disk_usage(SOURCE).free >= GIB + 64 * 1024 ** 2, "initial placement lacks reserve")
    if not os.path.lexists(ROOT.parent):
        ROOT.parent.mkdir(mode=0o700)
    parent = identity(ROOT.parent)
    RECEIPTS.mkdir(mode=0o700)
    write_new(RECEIPTS / "lifetime.json", {
        "schema": "qualification-placement-lifetime/v1", "candidate": candidate, "uid": os.getuid(),
        "receipts": identity(RECEIPTS), "state": "placement-only", "nonplacement_attempts": [],
        "phases": {"init": "not-attempted", "assets": "not-attempted"},
    })
    sync_directory(RECEIPTS)

    def place_source():
        ROOT.mkdir(mode=0o700)
        for name in ("source", "home", "run", "tmp", "inbox", "go-mod-cache", "go-build-cache", "go-path"):
            (ROOT / name).mkdir(mode=0o700)
        directories = {p.name: identity(p) for p in ROOT.iterdir()}
        write_new(RECEIPTS / "owner.json", {"candidate": candidate, "uid": os.getuid(), "parent": parent,
                                          "root": identity(ROOT), "receipts": identity(RECEIPTS),
                                          "directories": directories})
        total = 0
        for name, expected in manifest:
            data = regular_bytes(SOURCE / name)
            require(digest(data) == expected, "source changed before copy")
            total += len(data)
            require(total <= 32 * 1024 ** 2, "source materialization exceeds bound")
            destination = ROOT / "source" / name
            with new_output(destination) as handle:
                handle.write(data)
            destination.chmod(stat.S_IMODE((SOURCE / name).stat().st_mode))
        write_new(RECEIPTS / "source.json", {"manifest": manifest, "bytes": total, "base": BASE})

    placement_phase(candidate, "init", place_source)


def stage_assets():
    require(shutil.disk_usage(ROOT).free >= GIB + 8 * 1024 ** 2, "asset placement lacks reserve")
    archive = regular_bytes(ROOT / "inbox/dashboard-dist.tar.gz", ARCHIVE_BYTES)
    require(len(archive) == ARCHIVE_BYTES and digest(archive) == ARCHIVE_SHA, "archive provenance mismatch")
    destinations = [ROOT / "source/internal/dashboardui/dist", ROOT / "source/web/dashboard/dist"]
    require(all(not os.path.lexists(p) for p in destinations), "asset output collision")
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:gz") as bundle:
        members = bundle.getmembers()
        require(len(members) == len(ASSETS), "unexpected archive member count")
        files = {}
        for member in members:
            require(member.isfile() and member.name.startswith("dist/"), "unexpected archive member")
            name = member.name.removeprefix("dist/")
            require(name in ASSETS and name not in files, "unexpected archive member")
            size, expected = ASSETS[name]
            require(member.size == size, "archive member size mismatch")
            with bundle.extractfile(member) as handle:
                data = handle.read(size + 1)
            require(len(data) == size and digest(data) == expected, "archive member digest mismatch")
            files[name] = data
        require(set(files) == set(ASSETS), "incomplete four-file bundle")
        for destination in destinations:
            for name, data in files.items():
                path = destination / name
                with new_output(path) as handle:
                    handle.write(data)
                require(digest(regular_bytes(path)) == ASSETS[name][1], "asset copy readback failed")
    require(digest(regular_bytes(ROOT / "inbox/dashboard-dist.tar.gz", ARCHIVE_BYTES)) == ARCHIVE_SHA,
            "archive changed during staging")
    write_new(RECEIPTS / "assets.json", {"input_sha256": INPUT_SHA, "archive_sha256": ARCHIVE_SHA,
                                       "archive_bytes": ARCHIVE_BYTES, "files": ASSETS})


class MetadataRedirects(urllib.request.HTTPRedirectHandler):
    max_redirections = 2
    max_repeats = 1

    def __init__(self):
        self.requests = 0

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        require(urllib.parse.urlsplit(newurl).scheme == "https" and
                urllib.parse.urlsplit(newurl).hostname in {"proxy.golang.org", "storage.googleapis.com"},
                "unexpected metadata redirect")
        self.requests += 1
        require(self.requests <= 250, "metadata request cap")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def module_sizing():
    # This measures declared archive sizes only; build-cache/transitive footprint stays unknown.
    require(not os.path.lexists(RECEIPTS / "module-sizing.json"), "metadata phase already recorded")
    text = regular_bytes(ROOT / "source/go.mod", 32768).decode()
    require("replace " not in text, "unsupported module replacement")
    pairs = re.findall(r"^\s*([^\s()]+)\s+(v[^\s]+)(?:\s+//[^\n]*)?$", text, re.MULTILINE)
    require(len(pairs) == 83, "declared module set drift")
    redirects = MetadataRedirects()
    opener = urllib.request.build_opener(redirects)
    records = []
    deadline = time.monotonic() + 180
    for module, version in pairs:
        require(time.monotonic() < deadline, "metadata duration cap")
        require(re.fullmatch(r"[A-Za-z0-9._~+/-]+", module) and re.fullmatch(r"v[A-Za-z0-9.+-]+", version),
                "unsupported module identity")
        escaped = "".join("!" + c.lower() if c.isupper() else c for c in module)
        url = "https://proxy.golang.org/" + escaped + "/@v/" + version + ".zip"
        redirects.requests += 1
        require(redirects.requests <= 250, "metadata request cap")
        with opener.open(urllib.request.Request(url, method="HEAD"), timeout=min(10, deadline - time.monotonic())) as response:
            require(sum(len(k) + len(v) for k, v in response.headers.items()) <= 65536, "metadata header cap")
            length = response.headers.get("Content-Length")
            require(length is not None and length.isdigit(), "archive size metadata unavailable")
            records.append([module, version, int(length)])
    payload = {"declared_archives": records, "compressed_bytes": sum(r[2] for r in records),
               "module_bodies_downloaded": 0, "expanded_bytes": None, "build_cache_bytes": None,
               "transitive_closure_complete": False, "requests": redirects.requests}
    require(len(json.dumps(payload).encode()) <= 262144, "metadata output cap")
    write_new(RECEIPTS / "module-sizing.json", payload)


def check_source_copy(manifest):
    for name, expected in manifest:
        require(digest(regular_bytes(ROOT / "source" / name)) == expected, "staged source drift")


def run_check(name, mac_running, manifest, candidate):
    require(0 < mac_running <= 4, "Mac running admission missing/invalid")
    require(shutil.disk_usage(ROOT).free >= 5 * GIB, "unmeasured Go footprint retains five-GiB gate")
    require((RECEIPTS / "assets.json").is_file(), "genuine asset receipt missing")
    require(not os.path.lexists(RECEIPTS / (name + ".start.json")), "check prior effect requires reconciliation")
    check_source_copy(manifest)
    nonplacement_attempt(candidate, name, ["telemetry-process", "go-version-process", "go-test-process"])
    evidence = json.loads(subprocess.check_output([
        "/usr/bin/python3", "-B",
        "/Users/mjones/.agents/skills/inspect-mac-mini-system-telemetry/scripts/collect_work_capacity.py",
        "--format", "admission",
    ]))
    write_new(RECEIPTS / (name + ".admission.json"), evidence)
    admission = evidence["admission"]
    measures = admission["measurements"]
    numeric = [measures[k] for k in ("cpu_used_percent", "ram_available_estimate_gib", "one_fully_used_core_percent")]
    require(all(type(v) in (int, float) and math.isfinite(v) for v in numeric), "numeric admission unavailable")
    collected = datetime.datetime.fromisoformat(evidence["collected_at_utc"].replace("Z", "+00:00"))
    age = (datetime.datetime.now(datetime.timezone.utc) - collected).total_seconds()
    require(0 <= age <= 30 and 0 <= numeric[0] < 85 and numeric[1] >= 0 and numeric[2] > 0 and
            admission["serial_test_process_ceiling"] == 1, "native start not admitted")
    if name == "union":
        require(admission["broad_test_allowed"] is True, "broad start not admitted")
    print(json.dumps({"cpu_percent": numeric[0], "ram_estimate_gib": numeric[1], "per_core_percent": numeric[2],
                      "agent_ceiling": admission["agent_batch_ceiling"], "serial_ceiling": 1,
                      "broad_test_allowed": admission["broad_test_allowed"], "mac_running": mac_running}), flush=True)
    env = {"PATH": "/opt/homebrew/bin:/usr/bin:/bin", "HOME": str(ROOT / "home"),
           "TMPDIR": str(ROOT / "tmp"), "GOTOOLCHAIN": "local", "GOENV": "off", "GOMAXPROCS": "2",
           "GOMODCACHE": str(ROOT / "go-mod-cache"), "GOCACHE": str(ROOT / "go-build-cache"),
           "GOPATH": str(ROOT / "go-path"), "GOPROXY": "off", "GOSUMDB": "off",
           "OTEL_ENABLED": "false", "OTEL_SDK_DISABLED": "true", "CGO_ENABLED": "1", "GOWORK": "off"}
    toolchain = subprocess.check_output(["go", "version"], cwd=ROOT / "source", env=env).decode().strip()
    require(toolchain == "go version go1.26.5 darwin/arm64", "native toolchain drift")
    write_new(RECEIPTS / (name + ".toolchain.json"), {"version": toolchain})
    argv = ["go", "test", "-mod=readonly", "-count=1", "-p=1", "-parallel=1", "-json", *CHECKS[name]]
    write_new(RECEIPTS / (name + ".start.json"), {"argv": argv, "admission": evidence, "mac_running": mac_running})
    child = None
    cancelled = False

    def forward(signum, frame):
        nonlocal cancelled
        cancelled = True
        if child is not None and child.poll() is None:
            child.send_signal(signum)

    handlers = {s: signal.signal(s, forward) for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
    try:
        with (RECEIPTS / (name + ".jsonl")).open("xb") as output:
            require(not cancelled, "cancelled before Go start")
            child = subprocess.Popen(argv, cwd=ROOT / "source", env=env, stdout=output, stderr=subprocess.STDOUT)
            if cancelled:
                child.send_signal(signal.SIGINT)
            code = child.wait()
        passed = set()
        if code == 0 and not cancelled:
            for line in (RECEIPTS / (name + ".jsonl")).read_bytes().splitlines():
                event = json.loads(line)
                if event.get("Action") == "pass" and event.get("Test"):
                    passed.add(event["Test"])
        if name == "guard" and code == 0:
            require(GUARD_TESTS <= passed, "guard scope missing; not qualified")
        check_source_copy(manifest)
        write_new(RECEIPTS / (name + ".result.json"), {"returncode": code, "owned_go_wait": True,
                  "cancelled": cancelled, "tests_passed": sorted(passed), "cleanup_safe": code == 0 and not cancelled})
        require(code == 0 and not cancelled, "check failed/cancelled; retain owned root for lifetime reconciliation")
    finally:
        for signum, original in handlers.items():
            signal.signal(signum, original)


def cleanup(candidate):
    owned(candidate)
    starts = list(RECEIPTS.glob("*.start.json"))
    require({p.name for p in starts} == {name + ".start.json" for name in CHECKS},
            "approved qualification union incomplete; retain root")
    for path in starts:
        result = json.loads(regular_bytes(path.with_name(path.name.replace(".start.json", ".result.json")), 32768))
        require(result["owned_go_wait"] and result["cleanup_safe"], "unknown/failed child lifetime; retain root")
    # Only this newly owned root is retired; receipts, its parent and old caches survive.
    shutil.rmtree(ROOT)
    require(not os.path.lexists(ROOT), "owned-root retirement readback failed")
    write_new(RECEIPTS / "retired.json", {"root": str(ROOT), "absent": True})


def cleanup_no_go(candidate, manifest):
    marker = owned(candidate)
    lifetime = placement_lifetime(candidate)
    require(lifetime["state"] == "placement-only" and lifetime["nonplacement_attempts"] == [],
            "Go/provision/nonplacement attempt or unknown lifetime; retain root")
    require(lifetime["phases"]["init"] == "succeeded" and
            lifetime["phases"]["assets"] in {"not-attempted", "succeeded"},
            "unfinished/failed/cancelled placement; retain for reconciliation")
    expected_receipts = {"lifetime.json", "owner.json", "source.json"}
    asset_complete = lifetime["phases"]["assets"] == "succeeded"
    if asset_complete:
        expected_receipts |= {"assets.json", "transfer.attempt.json", "transfer.result.json"}
        attempt = json.loads(regular_bytes(RECEIPTS / "transfer.attempt.json", 32768))
        result = json.loads(regular_bytes(RECEIPTS / "transfer.result.json", 32768))
        for receipt in (attempt, result):
            require(receipt["candidate"] == candidate and receipt["target"] == str(ROOT / "inbox/dashboard-dist.tar.gz")
                    and receipt["effect"] == "dashboard-asset-transfer", "transport receipt identity mismatch")
        require(result["terminal"] is True and result["owned_transport_wait"] is True and
                result["returncode"] == 0 and result["cancelled"] is False,
                "transport lifetime unknown; retain root")
    require({p.name for p in RECEIPTS.iterdir()} == expected_receipts, "unexpected receipt/attempt; retain root")
    require({p.name for p in ROOT.iterdir()} == set(marker["directories"]), "unexpected root state")
    for name in ("home", "run", "tmp", "go-mod-cache", "go-build-cache", "go-path"):
        require(not any((ROOT / name).iterdir()), "support/cache effect without settled lifetime")
    require({p.name for p in (ROOT / "inbox").iterdir()} ==
            ({"dashboard-dist.tar.gz"} if asset_complete else set()), "unsettled transfer/input state")
    check_source_copy(manifest)
    allowed_files = {"source/" + name for name, expected in manifest}
    if asset_complete:
        assets = json.loads(regular_bytes(RECEIPTS / "assets.json", 32768))
        require(assets["input_sha256"] == INPUT_SHA and assets["archive_sha256"] == ARCHIVE_SHA and
                assets["archive_bytes"] == ARCHIVE_BYTES and assets["files"] ==
                {name: list(value) for name, value in ASSETS.items()}, "asset receipt drift")
        archive = regular_bytes(ROOT / "inbox/dashboard-dist.tar.gz", ARCHIVE_BYTES)
        require(len(archive) == ARCHIVE_BYTES and digest(archive) == ARCHIVE_SHA, "archive drift")
        allowed_files.add("inbox/dashboard-dist.tar.gz")
        for prefix in ("source/internal/dashboardui/dist/", "source/web/dashboard/dist/"):
            for name, (size, expected) in ASSETS.items():
                data = regular_bytes(ROOT / (prefix + name), size)
                require(len(data) == size and digest(data) == expected, "asset drift")
                allowed_files.add(prefix + name)
    allowed_directories = set(marker["directories"])
    for name in allowed_files:
        allowed_directories.update(str(p) for p in Path(name).parents if str(p) != ".")
    for directory, subdirectories, files in os.walk(ROOT, followlinks=False):
        for name in subdirectories:
            path = Path(directory) / name
            require(str(path.relative_to(ROOT)) in allowed_directories, "unexpected placement directory")
            identity(path)
        for name in files:
            path = Path(directory) / name
            require(str(path.relative_to(ROOT)) in allowed_files, "unexpected placement file")
            regular_bytes(path)
    # Retirement has its own operational gate; this source path grants none.
    write_new(RECEIPTS / "retire-no-go.attempt.json", {"candidate": candidate, "root": str(ROOT),
              "root_identity": marker["root"], "nonplacement_attempts": [], "phases": lifetime["phases"]})
    sync_directory(RECEIPTS)

    def cancel(signum, frame):
        raise PlacementCancelled("retirement cancelled; reconcile exact remaining state")

    handlers = {s: signal.signal(s, cancel) for s in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP)}
    try:
        owned(candidate)
        shutil.rmtree(ROOT)
        require(identity(ROOT.parent) == marker["parent"] and identity(RECEIPTS) == marker["receipts"] and
                not os.path.lexists(ROOT), "placement retirement readback failed")
        write_new(RECEIPTS / "retire-no-go.result.json", {"root": str(ROOT), "absent": True,
                  "receipts_retained": True, "status": "succeeded"})
        sync_directory(RECEIPTS)
    except BaseException:
        write_new(RECEIPTS / "retire-no-go.result.json", {"root": str(ROOT),
                  "root_present": os.path.lexists(ROOT), "status": "failed-or-cancelled-reconcile-no-retry"})
        raise
    finally:
        for signum, original in handlers.items():
            signal.signal(signum, original)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=("init", "assets", "module-sizing", *CHECKS, "cleanup", "cleanup-no-go"))
    parser.add_argument("--candidate-sha", required=True)
    parser.add_argument("--mac-running", type=int)
    args = parser.parse_args()
    manifest = bind(args.candidate_sha)
    if args.phase == "init":
        initialize(args.candidate_sha, manifest)
    else:
        owned(args.candidate_sha)
        if args.phase == "assets":
            placement_phase(args.candidate_sha, "assets", stage_assets)
        elif args.phase == "module-sizing":
            nonplacement_attempt(args.candidate_sha, "module-sizing", ["network-metadata"])
            module_sizing()
        elif args.phase == "cleanup-no-go":
            cleanup_no_go(args.candidate_sha, manifest)
        elif args.phase == "cleanup":
            cleanup(args.candidate_sha)
        else:
            run_check(args.phase, args.mac_running, manifest, args.candidate_sha)


if __name__ == "__main__":
    try:
        main()
    except Exception as failure:
        print(json.dumps({"status": "stopped", "error_type": type(failure).__name__,
                          "reason": str(failure) if isinstance(failure, RuntimeError) else "bounded phase failed",
                          "root_retained": os.path.lexists(ROOT)}), file=sys.stderr)
        raise SystemExit(1)
