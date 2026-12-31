from gcsfs.tests.perf.microbenchmarks.pipe.configs import PipeConfigurator

from .parameters import PutBenchmarkParameters


class PutConfigurator(PipeConfigurator):
    param_class = PutBenchmarkParameters


def get_put_benchmark_cases():
    return PutConfigurator(__file__).generate_cases()
