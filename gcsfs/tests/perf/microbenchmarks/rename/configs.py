from gcsfs.tests.perf.microbenchmarks.listing.configs import ListingConfigurator
from gcsfs.tests.perf.microbenchmarks.rename.parameters import RenameBenchmarkParameters


class RenameConfigurator(ListingConfigurator):
    param_class = RenameBenchmarkParameters

    def build_cases(self, scenario, common_config):
        rounds = scenario.get("rounds", common_config.get("rounds", 1))
        if isinstance(rounds, bool) or not isinstance(rounds, int) or rounds != 1:
            raise ValueError(
                f"Rename benchmark scenario {scenario['name']!r} requires "
                f"rounds == 1 (got {rounds!r})."
            )
        return super().build_cases(scenario, common_config)


def get_rename_benchmark_cases():
    return RenameConfigurator(__file__).generate_cases()
