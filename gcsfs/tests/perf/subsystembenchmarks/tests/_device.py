"""Shared device-selection and TPU launch helpers for subsystem benchmark unit tests."""

from __future__ import annotations

from collections.abc import Collection


def fake_device(monkeypatch, kind: str, count: int) -> None:
    """Select ``kind`` with ``count`` devices per node, as the GKE launcher would."""
    from gcsfs.tests.perf.subsystembenchmarks._common import accelerator

    monkeypatch.setenv(accelerator.DEVICE_ENV, kind)
    if kind == "cuda":
        import torch

        monkeypatch.setattr(torch.cuda, "device_count", lambda: count)
    elif kind == "tpu":
        monkeypatch.setenv(accelerator.DEVICES_PER_NODE_ENV, str(count))


def assert_non_ephemeral_slicebuilder_addresses(
    addresses: str | None,
    expected_count: int,
    *,
    ephemeral_range: tuple[int, int] = (32768, 60999),
    exclude: Collection[int] = (),
) -> set[int]:
    """Assert ``addresses`` holds ``expected_count`` distinct non-ephemeral localhost ports."""
    assert addresses is not None
    addrs = addresses.split(",")
    assert len(addrs) == expected_count
    eph_lo, eph_hi = ephemeral_range
    excluded = set(exclude)
    seen_ports: set[int] = set()
    for addr in addrs:
        host, port_str = addr.rsplit(":", 1)
        port = int(port_str)
        assert host == "localhost"
        assert 1 <= port <= 65535
        assert not (eph_lo <= port <= eph_hi)
        assert port not in excluded
        seen_ports.add(port)
    assert len(seen_ports) == expected_count
    return seen_ports
