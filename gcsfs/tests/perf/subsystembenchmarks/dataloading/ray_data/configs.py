"""One-factor configurator for the self-contained Ray Data read benchmark."""

import fsspec.caching

# Register ReadAheadChunked even when GCSFS_EXPERIMENTAL_ZB_HNS_SUPPORT=false
# (run.py imports gcsfs during preflight before enabling it for child runs).
from gcsfs.caching import ReadAheadChunked
from gcsfs.tests.perf.subsystembenchmarks._common.config_loader import (
    describe_case,
    require_int_min,
)
from gcsfs.tests.perf.subsystembenchmarks.dataloading import rcu
from gcsfs.tests.perf.subsystembenchmarks.dataloading.configurator import (
    OneFactorReadConfigurator,
)
from gcsfs.tests.perf.subsystembenchmarks.dataloading.ray_data.parameters import (
    RayDataReadParameters,
)


class RayDataReadConfigurator(OneFactorReadConfigurator):
    FRAMEWORK = "ray_data"
    PARAMS_CLASS = RayDataReadParameters

    def shared_keys(self, scenario, common_config):
        keys = super().shared_keys(scenario, common_config)
        # seq_len sizes the text corpus for this benchmark group.
        keys["seq_len"] = common_config.get("seq_len", 2048)
        return keys

    def validate_case(self, p):
        super().validate_case(p)
        case_desc = describe_case(p)
        for field, minimum in (
            ("seq_len", 1),
            ("row_group_size", 1),
            ("shuffle_buffer_size", 0),
            ("feature_column_count", 0),
            ("feature_value_bytes", 1),
            ("projected_feature_count", 0),
            ("projection_run_length", 1),
        ):
            require_int_min(p, field, minimum, case_desc)
        if p.block_size is not None:
            require_int_min(p, "block_size", 1, case_desc)
        if p.cache_type is not None:
            supports_chunked = p.bucket_type in ("zonal", *rcu.RCU_BUCKET_TYPES)
            valid_caches = tuple(
                sorted(
                    k
                    for k in fsspec.caching.caches
                    if isinstance(k, str)
                    and (supports_chunked or k != ReadAheadChunked.name)
                )
            )
            if not isinstance(p.cache_type, str) or p.cache_type not in valid_caches:
                raise ValueError(
                    f"cache_type must be one of {valid_caches}, got {p.cache_type!r} "
                    f"for case {case_desc}"
                )
        if not isinstance(p.file_shuffle, bool):
            raise ValueError(
                f"file_shuffle must be a bool, got {p.file_shuffle!r} "
                f"for case {case_desc}"
            )
        checks = [
            (
                p.feature_column_count and p.fmt != "pretok_parquet",
                "feature columns are only generated for pretok_parquet",
            ),
            (
                p.projected_feature_count
                and p.projected_feature_count >= p.feature_column_count,
                "projected_feature_count must be < feature_column_count (use 0 to read "
                "every feature column)",
            ),
            (
                p.projection_run_length != 1 and not p.projects_subset,
                "projection_run_length needs 0 < projected_feature_count < "
                "feature_column_count",
            ),
            (
                p.projection_run_length > max(p.projected_feature_count, 1),
                "projection_run_length must be between 1 and projected_feature_count",
            ),
            (
                p.access == "shuffled"
                and not p.file_shuffle
                and p.shuffle_buffer_size <= 0,
                "access='shuffled' requires file_shuffle or shuffle_buffer_size > 0",
            ),
        ]
        for failed, message in checks:
            if failed:
                raise ValueError(f"{message}, got case {case_desc}")
