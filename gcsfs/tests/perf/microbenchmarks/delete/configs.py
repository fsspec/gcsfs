from gcsfs.tests.perf.microbenchmarks.delete.parameters import DeleteBenchmarkParameters
from gcsfs.tests.perf.microbenchmarks.listing.configs import ListingConfigurator


class DeleteConfigurator(ListingConfigurator):
    param_class = DeleteBenchmarkParameters

    def build_cases(self, scenario, common_config):
        rounds = scenario.get("rounds", common_config.get("rounds", 1))
        if isinstance(rounds, bool) or not isinstance(rounds, int) or rounds != 1:
            raise ValueError(
                f"Delete benchmark scenario {scenario['name']!r} requires "
                f"rounds == 1 (got {rounds!r})."
            )
        return super().build_cases(scenario, common_config)


def get_delete_benchmark_cases():
    return DeleteConfigurator(__file__).generate_cases()
