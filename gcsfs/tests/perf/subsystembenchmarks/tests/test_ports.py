import socket

import pytest

from gcsfs.tests.perf.subsystembenchmarks._common import ports
from gcsfs.tests.perf.subsystembenchmarks._common.ports import (
    PORT_BLOCK_SIZE,
    _port_is_free,
    find_free_port,
)


@pytest.fixture
def port_block(monkeypatch):
    monkeypatch.setenv("GCSFS_SUBSYSTEM_PORT_BASE", "21000")
    busy = set()
    monkeypatch.setattr(ports, "_port_is_free", lambda port: port not in busy)
    return busy


def test_find_free_port_returns_the_first_port_of_the_block(port_block):
    assert find_free_port() == 21000


def test_find_free_port_skips_a_port_in_use(port_block):
    port_block.update({21000, 21001})
    assert find_free_port() == 21002


def test_find_free_port_reuses_a_port_once_it_is_released(port_block):
    # setup (a spawned process) and run (the parent) of one case may share a port.
    port_block.add(21000)
    assert find_free_port() == 21001
    port_block.discard(21000)
    assert find_free_port() == 21000


def test_find_free_port_stays_inside_the_block(port_block):
    last = 21000 + PORT_BLOCK_SIZE - 1
    port_block.update(range(21000, last))
    assert find_free_port() == last


def test_find_free_port_fails_when_the_block_is_exhausted(port_block, monkeypatch):
    monkeypatch.setattr(ports, "_port_is_free", lambda port: False)
    with pytest.raises(RuntimeError, match="21000"):
        find_free_port()


def test_port_is_free_detects_a_bound_socket():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as busy:
        busy.bind(("", 0))
        busy.listen()
        assert not _port_is_free(busy.getsockname()[1])


@pytest.mark.skipif(not socket.has_ipv6, reason="needs IPv6")
def test_port_is_free_detects_a_dual_stack_listener():
    # torch's TCPStore listens on [::]:port with IPV6_V6ONLY off.
    try:
        busy = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
    except OSError:
        pytest.skip("IPv6 sockets unavailable")
    with busy:
        busy.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
        busy.bind(("::", 0))
        busy.listen()
        assert not _port_is_free(busy.getsockname()[1])


def test_find_free_port_without_a_block_asks_the_os(monkeypatch):
    monkeypatch.delenv("GCSFS_SUBSYSTEM_PORT_BASE", raising=False)
    assert 0 < find_free_port() < 65536


def test_dist_reexports_port_helpers():
    from gcsfs.tests.perf.subsystembenchmarks.checkpointing import _dist

    assert _dist.find_free_port is ports.find_free_port
    assert _dist._port_is_free is ports._port_is_free
    assert _dist.PORT_BLOCK_SIZE == ports.PORT_BLOCK_SIZE


def test_read_ephemeral_port_range_parses_proc_and_falls_back(tmp_path, monkeypatch):
    proc_file = tmp_path / "ip_local_port_range"
    proc_file.write_text("49152\t65535\n")
    monkeypatch.setattr(ports, "_EPHEMERAL_RANGE_PATH", str(proc_file))
    assert ports._read_ephemeral_port_range() == (49152, 65535)

    proc_file.write_text("invalid")
    assert ports._read_ephemeral_port_range() == (32768, 60999)

    monkeypatch.setattr(ports, "_EPHEMERAL_RANGE_PATH", str(tmp_path / "missing"))
    assert ports._read_ephemeral_port_range() == (32768, 60999)


def test_pick_non_ephemeral_ports_avoids_ephemeral_excluded_and_busy(monkeypatch):
    monkeypatch.setenv("GCSFS_SUBSYSTEM_PORT_BASE", "22000")
    monkeypatch.setattr(ports, "_read_ephemeral_port_range", lambda: (32768, 60999))
    monkeypatch.setattr(ports.random, "randrange", lambda _n: 0)
    busy = {22016, 22017}
    monkeypatch.setattr(ports, "_port_is_free_all_stacks", lambda p: p not in busy)

    picked = ports.pick_non_ephemeral_ports(8, exclude=(22018, 22019))

    # 22000-22015: GCSFS_SUBSYSTEM_PORT_BASE block, 22016-22017: busy, 22018-22019: excluded.
    assert picked == list(range(22020, 22028))


def test_pick_non_ephemeral_ports_wraps_around_band(monkeypatch):
    monkeypatch.delenv("GCSFS_SUBSYSTEM_PORT_BASE", raising=False)
    monkeypatch.setattr(ports, "_read_ephemeral_port_range", lambda: (32768, 60999))
    monkeypatch.setattr(ports, "_port_is_free_all_stacks", lambda _p: True)
    monkeypatch.setattr(ports.random, "randrange", lambda n: n - 2)

    assert ports.pick_non_ephemeral_ports(4) == [28998, 28999, 22000, 22001]


def test_pick_non_ephemeral_ports_falls_back_above_ephemeral_range(monkeypatch):
    monkeypatch.delenv("GCSFS_SUBSYSTEM_PORT_BASE", raising=False)
    monkeypatch.setattr(ports, "_read_ephemeral_port_range", lambda: (20000, 65500))
    monkeypatch.setattr(ports, "_port_is_free_all_stacks", lambda _p: True)

    picked = ports.pick_non_ephemeral_ports(4)

    assert len(picked) == 4
    assert len(set(picked)) == 4
    assert all(65501 <= p <= 65535 for p in picked)


def test_pick_non_ephemeral_ports_subtracts_ephemeral_range_symmetrically(monkeypatch):
    monkeypatch.delenv("GCSFS_SUBSYSTEM_PORT_BASE", raising=False)
    monkeypatch.setattr(ports, "_port_is_free_all_stacks", lambda _p: True)
    monkeypatch.setattr(ports.random, "randrange", lambda _n: 0)

    # Ephemeral range entirely below the primary band leaves 22000-28999 intact.
    monkeypatch.setattr(ports, "_read_ephemeral_port_range", lambda: (10000, 20000))
    assert ports.pick_non_ephemeral_ports(4) == [22000, 22001, 22002, 22003]

    # Ephemeral range overlapping the lower part of the primary band keeps its tail.
    monkeypatch.setattr(ports, "_read_ephemeral_port_range", lambda: (22000, 28990))
    assert ports.pick_non_ephemeral_ports(4) == [28991, 28992, 28993, 28994]


def test_pick_non_ephemeral_ports_raises_when_ephemeral_range_covers_bands(monkeypatch):
    monkeypatch.delenv("GCSFS_SUBSYSTEM_PORT_BASE", raising=False)
    monkeypatch.setattr(ports, "_port_is_free_all_stacks", lambda _p: True)

    # Must not dip below 22000 (which overlaps Ray workers, CI blocks, and
    # TPU_RUNTIME_METRICS_PORTS 8431-8438); callers fall back cleanly instead.
    for eph_range in ((10000, 65535), (1024, 65535)):
        monkeypatch.setattr(ports, "_read_ephemeral_port_range", lambda r=eph_range: r)
        with pytest.raises(RuntimeError, match="non-ephemeral ports"):
            ports.pick_non_ephemeral_ports(4)


def test_pick_non_ephemeral_ports_raises_when_exhausted(monkeypatch):
    monkeypatch.delenv("GCSFS_SUBSYSTEM_PORT_BASE", raising=False)
    monkeypatch.setattr(ports, "_port_is_free_all_stacks", lambda _p: False)
    with pytest.raises(RuntimeError, match="non-ephemeral ports"):
        ports.pick_non_ephemeral_ports(2)


def test_pick_non_ephemeral_ports_validates_count():
    with pytest.raises(ValueError, match=">= 1"):
        ports.pick_non_ephemeral_ports(0)
    with pytest.raises(ValueError, match=">= 1"):
        ports.pick_non_ephemeral_ports(-1)


def test_port_is_free_all_stacks_tolerates_ipv4_only_hosts(monkeypatch):
    import errno

    monkeypatch.setattr(ports, "_port_is_free", lambda _p: True)
    monkeypatch.setattr(socket, "has_ipv6", True)
    real_socket = socket.socket

    def ipv4_only_socket(family=socket.AF_INET, *args, **kwargs):
        if family == socket.AF_INET6:
            raise OSError(errno.EAFNOSUPPORT, "Address family not supported")
        return real_socket(family, *args, **kwargs)

    monkeypatch.setattr(socket, "socket", ipv4_only_socket)
    assert ports._port_is_free_all_stacks(22123) is True


def test_port_is_free_all_stacks_skips_ipv6_when_unavailable(monkeypatch):
    monkeypatch.setattr(ports, "_port_is_free", lambda _p: True)
    monkeypatch.setattr(socket, "has_ipv6", False)
    monkeypatch.setattr(
        socket,
        "socket",
        lambda *_args, **_kwargs: pytest.fail("must not open IPv6 socket"),
    )
    assert ports._port_is_free_all_stacks(22123) is True


def test_port_is_free_all_stacks_rejects_ipv6_only_busy_port(monkeypatch):
    import errno

    monkeypatch.setattr(ports, "_port_is_free", lambda _p: True)
    monkeypatch.setattr(socket, "has_ipv6", True)

    class _BusyIPv6Socket:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def setsockopt(self, *_args):
            pass

        def bind(self, _addr):
            raise OSError(errno.EADDRINUSE, "Address already in use")

    monkeypatch.setattr(socket, "socket", lambda *_args, **_kwargs: _BusyIPv6Socket())
    assert ports._port_is_free_all_stacks(22124) is False


@pytest.mark.skipif(not socket.has_ipv6, reason="needs IPv6")
def test_port_is_free_all_stacks_detects_real_ipv6_only_listener():
    try:
        busy = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
    except OSError:
        pytest.skip("IPv6 sockets unavailable")
    with busy:
        try:
            busy.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 1)
            busy.bind(("::", 0))
            busy.listen()
        except OSError:
            pytest.skip("IPv6 bind unavailable")
        port = busy.getsockname()[1]
        if not _port_is_free(port):
            pytest.skip("IPv4 side of the OS-assigned port is in use")
        assert ports._port_is_free_all_stacks(port) is False


def test_pick_non_ephemeral_ports_falls_back_to_post_rdzv_band(monkeypatch):
    monkeypatch.delenv("GCSFS_SUBSYSTEM_PORT_BASE", raising=False)
    monkeypatch.setattr(ports, "_read_ephemeral_port_range", lambda: (32768, 60999))
    monkeypatch.setattr(ports.random, "randrange", lambda _n: 0)
    monkeypatch.setattr(
        ports,
        "_port_is_free_all_stacks",
        lambda port: port < 22000 or 29600 <= port < 32768,
    )
    assert ports.pick_non_ephemeral_ports(2) == [29600, 29601]

    monkeypatch.setattr(ports, "_port_is_free_all_stacks", lambda port: port < 22000)
    with pytest.raises(RuntimeError, match="non-ephemeral ports"):
        ports.pick_non_ephemeral_ports(2)
