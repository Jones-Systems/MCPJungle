"""Bounded Darwin process observations and ephemeral generation-checked signals.

The ABI follows Apple XNU 12377.1.9's bsd/sys/{proc_info,proc}.h and
libsyscall/wrappers/libproc/libproc.c. Native qualification is still required
on the receiving OS; a missing symbol, unsupported flavor or short result
cannot establish absence. No minimum macOS version is inferred here.
"""

import ctypes
import errno
import os
import sys
import uuid


PROC_ALL_PIDS = 1
PROC_PGRP_ONLY = 2
PROC_UID_ONLY = 4
PROC_PIDTBSDINFO = 18
PROC_PIDINFO_INCLUDE_ZOMBIES = 1
SZOMB = 5
MAX_PIDS = 16384


class AuditToken(ctypes.Structure):
    _fields_ = [("val", ctypes.c_uint32 * 8)]


class UniqueInfo(ctypes.Structure):
    _fields_ = [
        ("p_uuid", ctypes.c_uint8 * 16),
        ("p_uniqueid", ctypes.c_uint64),
        ("p_puniqueid", ctypes.c_uint64),
        ("p_idversion", ctypes.c_int32),
        ("p_orig_ppidversion", ctypes.c_int32),
        ("p_reserve2", ctypes.c_uint64),
        ("p_reserve3", ctypes.c_uint64),
    ]


class BSDInfo(ctypes.Structure):
    _fields_ = [
        ("pbi_flags", ctypes.c_uint32),
        ("pbi_status", ctypes.c_uint32),
        ("pbi_xstatus", ctypes.c_uint32),
        ("pbi_pid", ctypes.c_uint32),
        ("pbi_ppid", ctypes.c_uint32),
        ("pbi_uid", ctypes.c_uint32),
        ("pbi_gid", ctypes.c_uint32),
        ("pbi_ruid", ctypes.c_uint32),
        ("pbi_rgid", ctypes.c_uint32),
        ("pbi_svuid", ctypes.c_uint32),
        ("pbi_svgid", ctypes.c_uint32),
        ("rfu_1", ctypes.c_uint32),
        ("pbi_comm", ctypes.c_char * 16),
        ("pbi_name", ctypes.c_char * 32),
        ("pbi_nfiles", ctypes.c_uint32),
        ("pbi_pgid", ctypes.c_uint32),
        ("pbi_pjobc", ctypes.c_uint32),
        ("e_tdev", ctypes.c_uint32),
        ("e_tpgid", ctypes.c_uint32),
        ("pbi_nice", ctypes.c_int32),
        ("pbi_start_tvsec", ctypes.c_uint64),
        ("pbi_start_tvusec", ctypes.c_uint64),
    ]


class CombinedInfo(ctypes.Structure):
    _fields_ = [("bsd", BSDInfo), ("unique", UniqueInfo)]


def _check_abi():
    expected = ((AuditToken, 32), (UniqueInfo, 56), (BSDInfo, 136),
                (CombinedInfo, 192))
    if any(ctypes.sizeof(kind) != size for kind, size in expected):
        raise RuntimeError("unsupported Darwin process structure layout")
    if (CombinedInfo.unique.offset != 136 or UniqueInfo.p_idversion.offset != 32
            or BSDInfo.pbi_pgid.offset != 100):
        raise RuntimeError("unsupported Darwin process field layout")


class _Native:
    def __init__(self):
        if sys.platform != "darwin":
            raise RuntimeError("Darwin process APIs require native macOS")
        _check_abi()
        self._libproc = ctypes.CDLL("/usr/lib/libproc.dylib", use_errno=True)
        self._libsystem = ctypes.CDLL("/usr/lib/libSystem.B.dylib", use_errno=True)
        try:
            self.pidinfo = self._libproc.proc_pidinfo
            self.listpids = self._libproc.proc_listpids
            self.signal = self._libproc.proc_signal_with_audittoken
            self.sysctl = self._libsystem.sysctlbyname
        except AttributeError as exc:
            raise RuntimeError("required Darwin process API is unavailable") from exc
        self.pidinfo.argtypes = [ctypes.c_int, ctypes.c_int, ctypes.c_uint64,
                                 ctypes.c_void_p, ctypes.c_int]
        self.pidinfo.restype = ctypes.c_int
        self.listpids.argtypes = [ctypes.c_uint32, ctypes.c_uint32,
                                  ctypes.c_void_p, ctypes.c_int]
        self.listpids.restype = ctypes.c_int
        self.signal.argtypes = [ctypes.POINTER(AuditToken), ctypes.c_int]
        self.signal.restype = ctypes.c_int
        self.sysctl.argtypes = [ctypes.c_char_p, ctypes.c_void_p,
                                ctypes.POINTER(ctypes.c_size_t),
                                ctypes.c_void_p, ctypes.c_size_t]
        self.sysctl.restype = ctypes.c_int

    def boot(self):
        buffer = ctypes.create_string_buffer(64)
        length = ctypes.c_size_t(ctypes.sizeof(buffer))
        ctypes.set_errno(0)
        result = self.sysctl(b"kern.bootsessionuuid", buffer,
                             ctypes.byref(length), None, 0)
        if result != 0:
            raise OSError(ctypes.get_errno() or errno.EIO,
                          "Darwin boot session observation failed")
        if not 1 < length.value <= ctypes.sizeof(buffer):
            raise RuntimeError("invalid Darwin boot session observation size")
        raw = bytes(buffer)[:length.value]
        if not raw.endswith(b"\0") or b"\0" in raw[:-1]:
            raise RuntimeError("invalid Darwin boot session termination")
        try:
            value = raw[:-1].decode("ascii")
            parsed = str(uuid.UUID(value))
        except (UnicodeError, ValueError) as exc:
            raise RuntimeError("invalid Darwin boot session UUID") from exc
        if value.lower() != parsed:
            raise RuntimeError("noncanonical Darwin boot session UUID")
        return parsed


_NATIVE = None


def _native():
    global _NATIVE
    if _NATIVE is None:
        candidate = _Native()
        candidate.boot()
        _NATIVE = candidate
    return _NATIVE


def require_supported():
    """Check native APIs and the bounded boot observation before recoverable work."""
    native = _native()
    info = _observe(native, os.getpid(), native.boot())
    if (info is None or info["ppid"] != os.getppid()
            or info["pgid"] != os.getpgrp() or info["uid"] != os.getuid()
            or info["state"] == "Z"):
        raise RuntimeError("Darwin self-process observation is contradictory")


def _pid(pid):
    if type(pid) is not int or not 0 < pid <= 0x7fffffff:
        raise ValueError("invalid Darwin process PID")
    return pid


def _observe(native, pid, boot):
    info = CombinedInfo()
    ctypes.set_errno(0)
    size = native.pidinfo(pid, PROC_PIDTBSDINFO, PROC_PIDINFO_INCLUDE_ZOMBIES,
                          ctypes.byref(info), ctypes.sizeof(info))
    if size == 0 and ctypes.get_errno() == errno.ESRCH:
        return None
    if size != ctypes.sizeof(info):
        if size == 0:
            raise OSError(ctypes.get_errno() or errno.EIO,
                          "Darwin process observation failed")
        raise RuntimeError("short or contradictory Darwin process observation")
    bsd, unique = info.bsd, info.unique
    if (bsd.pbi_pid != pid or not unique.p_uniqueid
            or bsd.pbi_status not in (1, 2, 3, 4, SZOMB)
            or bsd.pbi_ppid > 0x7fffffff or bsd.pbi_pgid > 0x7fffffff):
        raise RuntimeError("contradictory Darwin process identity")
    return {"pid": pid, "start": str(unique.p_uniqueid), "boot": boot,
            "pgid": int(bsd.pbi_pgid), "ppid": int(bsd.pbi_ppid),
            "state": "Z" if bsd.pbi_status == SZOMB else "S",
            "pidversion": unique.p_idversion & 0xffffffff,
            "uid": int(bsd.pbi_uid)}


def process_info(pid):
    """Return bounded generation metadata; None means an ESRCH observation only."""
    pid = _pid(pid)
    native = _native()
    return _observe(native, pid, native.boot())


def identity(pid):
    info = process_info(pid)
    return None if info is None else {key: info[key] for key in ("pid", "start", "boot")}


def snapshot(*, pgid=None):
    """Observe at most MAX_PIDS without exposing names, arguments or environments."""
    kind, selector = (PROC_ALL_PIDS, 0) if pgid is None else (PROC_PGRP_ONLY, _pid(pgid))
    return _snapshot(kind, selector)


def snapshot_owned_uid():
    """Observe only the current UID; unreadable or incomplete census stays unknown."""
    uid = os.getuid()
    result = _snapshot(PROC_UID_ONLY, uid)
    if os.getpid() not in result:
        raise RuntimeError("Darwin current-UID process census is incomplete")
    return result


def _snapshot(kind, selector):
    native = _native()
    boot = native.boot()
    buffer = (ctypes.c_int * MAX_PIDS)()
    capacity = ctypes.sizeof(buffer)
    ctypes.set_errno(0)
    size = native.listpids(kind, selector, buffer, capacity)
    if size == 0 and ctypes.get_errno() == 0 and kind == PROC_PGRP_ONLY:
        return {}
    if size <= 0:
        raise OSError(ctypes.get_errno() or errno.EIO,
                      "Darwin process list observation failed")
    if size >= capacity or size % ctypes.sizeof(ctypes.c_int):
        raise RuntimeError("Darwin process list is truncated or contradictory")
    result = {}
    seen = set()
    for pid in buffer[:size // ctypes.sizeof(ctypes.c_int)]:
        if pid == 0:
            continue
        _pid(pid)
        if pid in seen:
            raise RuntimeError("duplicate Darwin process list PID")
        seen.add(pid)
        info = _observe(native, pid, boot)
        if info is not None:
            if kind == PROC_PGRP_ONLY and info["pgid"] != selector:
                raise RuntimeError("Darwin process group changed during observation")
            if kind == PROC_UID_ONLY and info["uid"] != selector:
                raise RuntimeError("Darwin process UID changed during observation")
            result[pid] = info
    return result


_TOKEN_KEY = object()


class SignalToken:
    """Opaque, nonserializable token for one short, bounded cleanup sequence.

    The kernel checks a 32-bit PID version, which changes across exec. This is
    not an indefinitely retained pidfd: global version wrap is not excluded.
    The 64-bit unique ID and boot binding must also match before every call.
    """
    __slots__ = ("_generation", "_audit", "_native")

    def __init__(self, key, generation, audit, native):
        if key is not _TOKEN_KEY:
            raise TypeError("signal tokens must be captured")
        object.__setattr__(self, "_generation", generation)
        object.__setattr__(self, "_audit", bytes(audit))
        object.__setattr__(self, "_native", native)

    def __setattr__(self, name, value):
        raise AttributeError("signal tokens are immutable")

    def __reduce__(self):
        raise TypeError("signal tokens cannot be serialized")

    def __repr__(self):
        return "<Darwin SignalToken>"


def _generation(value):
    if (not isinstance(value, dict) or set(value) != {"pid", "start", "boot"}
            or not isinstance(value["start"], str)
            or not value["start"].isascii() or not value["start"].isdigit()
            or not 0 < int(value["start"]) <= 0xffffffffffffffff
            or str(int(value["start"])) != value["start"]
            or not isinstance(value["boot"], str) or not value["boot"]):
        raise ValueError("invalid Darwin process generation")
    return (_pid(value["pid"]), value["start"], value["boot"])


def _matches(info, generation):
    return tuple(info[key] for key in ("pid", "start", "boot")) == generation


def capture(value):
    """Capture a PID version only after the supplied generation matches exactly."""
    generation = _generation(value)
    native = _native()
    info = _observe(native, generation[0], native.boot())
    if info is None:
        raise ProcessLookupError(errno.ESRCH, "Darwin process generation is absent")
    if not _matches(info, generation):
        raise RuntimeError("Darwin process generation changed before signal capture")
    audit = AuditToken()
    audit.val[5] = info["pid"]
    audit.val[7] = info["pidversion"]
    return SignalToken(_TOKEN_KEY, generation, audit, native)


def signal_token(token, signum):
    """Return False on ESRCH, which proves no signal effect, not process death.

    An exec may make the captured version stale while the same generation is
    alive. The caller may recapture that same unique ID and boot; this function
    never refreshes the version or falls back to numeric PID/group signalling.
    """
    if not isinstance(token, SignalToken):
        raise TypeError("a captured Darwin signal token is required")
    if isinstance(signum, bool) or not isinstance(signum, int) or not 0 < signum < 32:
        raise ValueError("invalid Darwin signal number")
    native = token._native
    info = _observe(native, token._generation[0], native.boot())
    if info is None:
        return False
    if not _matches(info, token._generation):
        raise RuntimeError("Darwin process generation changed before signalling")
    audit = AuditToken.from_buffer_copy(token._audit)
    result = native.signal(ctypes.byref(audit), int(signum))
    if result == 0:
        return True
    if result == errno.ESRCH:
        return False
    if result > 0:
        raise OSError(result, "Darwin generation-checked signal failed")
    raise RuntimeError("contradictory Darwin signal API result")
