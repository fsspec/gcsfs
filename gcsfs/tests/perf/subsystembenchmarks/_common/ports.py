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
# Primary non-ephemeral band for single-host TPU SliceBuilder gRPC servers:
# strictly above Ray's worker range (10002-19999) and run-ci.sh's PORT_BLOCK_START
# (21000-21500), and strictly below torchrun rendezvous/master ports (29400-29599)
# and Linux's default ephemeral range (32768-60999).
_NON_EPHEMERAL_PRIMARY_START = 22000
_NON_EPHEMERAL_PRIMARY_END = 29000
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


def pick_non_ephemeral_ports(
    count: int, *, exclude: Collection[int] = ()
) -> list[int]:
    """Return ``count`` distinct free TCP ports strictly outside Linux's ephemeral range."""
    if count < 0:
        raise ValueError(f"count must be non-negative, got {count}")
    if count == 0:
        return []

    eph_lo, eph_hi = _read_ephemeral_port_range()
    excluded = set(exclude)
    base = os.environ.get("GCSFS_SUBSYSTEM_PORT_BASE")
    if base:
        base_int = int(base)
        excluded.update(range(base_int, base_int + PORT_BLOCK_SIZE))

    bands = [
        range(_NON_EPHEMERAL_PRIMARY_START, min(eph_lo, _NON_EPHEMERAL_PRIMARY_END)),
        range(max(61000, eph_hi + 1), 65536),
        range(20000, min(eph_lo, _NON_EPHEMERAL_PRIMARY_START)),
        range(29600, min(eph_lo, 32768)),
    ]

    picked: list[int] = []
    seen: set[int] = set(excluded)
    for band in bands:
        n = len(band)
        if n == 0:
            continue
        start = random.randrange(n)
        for offset in range(n):
            port = band[(start + offset) % n]
            if port in seen or eph_lo <= port <= eph_hi:
                continue
            if _port_is_free_all_stacks(port):
                seen.add(port)
                picked.append(port)
                if len(picked) == count:
                    return picked

    raise RuntimeError(
        f"could only find {len(picked)}/{count} free non-ephemeral ports "
        f"(ephemeral range: [{eph_lo}, {eph_hi}])"
    )


def tpu_single_host_slicebuilder_addresses(
    nproc_per_node: int, *, exclude: Collection[int] = ()
) -> str:
    """Return ``TORCH_TPU_SLICEBUILDER_ADDRESSES`` with non-ephemeral localhost ports."""
    if nproc_per_node < 1:
        raise ValueError(f"nproc_per_node must be >= 1, got {nproc_per_node}")
    free_ports = pick_non_ephemeral_ports(nproc_per_node, exclude=exclude)
    return ",".join(f"localhost:{p}" for p in free_ports)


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
