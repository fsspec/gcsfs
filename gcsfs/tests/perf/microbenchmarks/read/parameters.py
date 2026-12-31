from dataclasses import dataclass

from gcsfs.tests.perf.microbenchmarks.parameters import IOBenchmarkParameters


@dataclass
class ReadBenchmarkParameters(IOBenchmarkParameters):
    """
    Defines the parameters for a read benchmark test cases with runtime.
    """

    # Read pattern: "seq" for sequential, "rand" for random.
    pattern: str

    # The block size for gcsfs file buffering (defaults to 5 MiB).
    block_size_bytes: int

    # Time in seconds the test should run.
    runtime: int

    # Min I/O chunk size
    min_chunk_size_bytes: int

    # Max I/O chunk size
    max_chunk_size_bytes: int

    # The sequential probability, the seek probability would be 1 - seq_probability
    seq_probability: float | None

    # Size of the MRD pool cache. Default is 16.
    mrd_pool_cache_size: int = 16

    # Size of the MRD pool. Default is None.
    mrd_pool_size: int | None = None
