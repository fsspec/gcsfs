"""Shared TCP port-block allocation helpers for subsystem benchmarks."""

from __future__ import annotations

import errno
import os
import random
import socket
from collections.abc import Collection

# Concurrent benchmark processes on one VM (cloudbuild/subsystembenchmarks/scripts/run-ci.sh)
# each get a disjoint block of ports via GCSFS_SUBSYSTEM_PORT_BASE. Without it, an
# OS-assigned free port is probed and only bound later by the TCPStore, so two processes
# can pick the same port and one fails with EADDRINUSE.
PORT_BLOCK_SIZE = 16

_DEFAULT_EPHEMERAL_PORT_RANGE = (32768, 60999)
_EPHEMERAL_RANGE_PATH = "/proc/sys/net/ipv4/ip_local_port_range"
# Disjoint non-ephemeral candidate bands (half-open [lo, hi)), searched in order
# after subtracting Linux's ip_local_port_range:
# 1. (22000, 29000): above Ray's worker range (10002-19999) and run-ci.sh's
#    PORT_BLOCK_START blocks (21000+), below torchrun rendezvous/master ports
#    (29400-29599) and Linux's default ephemeral range (32768-60999).
# 2. (61000, 65536): above Linux's default ephemeral range.
# 3. (29600, 32768): above torchrun's default rendezvous block.
_NON_EPHEMERAL_BANDS = (
    (22000, 29000),
    (61000, 65536),
    (29600, 32768),
)
_IPV6_UNSUPPORTED_ERRNOS = frozenset(
    {errno.EAFNOSUPPORT, errno.EPROTONOSUPPORT, errno.EADDRNOTAVAIL}
)


def _port_is_free(port: int) -> bool:
    # A TCPStore listens dual-stack on [::]:port, which also makes this IPv4 bind fail;
    # binding without SO_REUSEADDR also rejects a port that holds a server-side TIME_WAIT.
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        try:
            s.bind(("", port))
        except OSError:
            return False
    return True


def _port_is_free_all_stacks(port: int) -> bool:
    """Return True if ``port`` can be bound on IPv4 and (when available) IPv6."""
    if not _port_is_free(port):
        return False
    if not socket.has_ipv6:
        return True
    try:
        sock = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
    except OSError as exc:
        if exc.errno in _IPV6_UNSUPPORTED_ERRNOS:
            return True
        return False
    with sock:
        try:
            sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
            sock.bind(("::", port))
        except OSError as exc:
            if exc.errno in _IPV6_UNSUPPORTED_ERRNOS:
                return True
            return False
    return True


def _read_ephemeral_port_range() -> tuple[int, int]:
    """Read Linux's ``ip_local_port_range``, falling back to ``(32768, 60999)``."""
    try:
        with open(_EPHEMERAL_RANGE_PATH, encoding="utf-8") as f:
            parts = f.read().split()
        if len(parts) == 2:
            lo, hi = int(parts[0]), int(parts[1])
            if 1 <= lo <= hi <= 65535:
                return (lo, hi)
    except (OSError, ValueError):
        pass
    return _DEFAULT_EPHEMERAL_PORT_RANGE


def pick_non_ephemeral_ports(count: int, *, exclude: Collection[int] = ()) -> list[int]:
    """Return ``count`` distinct free TCP ports strictly outside Linux's ephemeral range.

    Excludes ``exclude`` and the current process's ``GCSFS_SUBSYSTEM_PORT_BASE`` block.

    Raises:
        ValueError: If ``count`` is less than 1.
        RuntimeError: If fewer than ``count`` free non-ephemeral ports are available.
    """
    if count < 1:
        raise ValueError(f"count must be >= 1, got {count}")

    eph_lo, eph_hi = _read_ephemeral_port_range()
    excluded = set(exclude)
    base = os.environ.get("GCSFS_SUBSYSTEM_PORT_BASE")
    if base:
        base_int = int(base)
        excluded.update(range(base_int, base_int + PORT_BLOCK_SIZE))

    picked: list[int] = []
    for lo, hi in _NON_EPHEMERAL_BANDS:
        for sub_lo, sub_hi in (
            (lo, min(hi, eph_lo)),
            (max(lo, eph_hi + 1), hi),
        ):
            band = range(sub_lo, sub_hi)
            n = len(band)
            if n == 0:
                continue
            start = random.randrange(n)
            for offset in range(n):
                port = band[(start + offset) % n]
                if port in excluded:
                    continue
                if _port_is_free_all_stacks(port):
                    picked.append(port)
                    if len(picked) == count:
                        return picked

    raise RuntimeError(
        f"could only find {len(picked)}/{count} free non-ephemeral ports "
        f"(ephemeral range: [{eph_lo}, {eph_hi}])"
    )


def find_free_port() -> int:
    """Finds an available TCP port for the Gloo distributed backend."""
    base = os.environ.get("GCSFS_SUBSYSTEM_PORT_BASE")
    if base:
        # The first free port in the block. A checkpoint read case's setup (in its own
        # spawned process) and run (in the parent) may both get the same port; that is safe
        # because setup's process group is gone before run probes the block.
        for port in range(int(base), int(base) + PORT_BLOCK_SIZE):
            if _port_is_free(port):
                return port
        raise RuntimeError(
            f"no free port in [{base}, {int(base) + PORT_BLOCK_SIZE}) "
            "(GCSFS_SUBSYSTEM_PORT_BASE)"
        )
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("", 0))
        return s.getsockname()[1]
