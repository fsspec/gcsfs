from dataclasses import dataclass

from gcsfs.tests.perf.microbenchmarks.listing.parameters import (
    ListingBenchmarkParameters,
)


@dataclass
class GlobBenchmarkParameters(ListingBenchmarkParameters):
    """
    Defines the parameters for glob benchmark test cases.
    """
