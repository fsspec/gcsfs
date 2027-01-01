"""One-factor configurator for the webdataset image read benchmark."""

from gcsfs.tests.perf.subsystembenchmarks._common.config_loader import (
    describe_case,
    require_int_min,
)
from gcsfs.tests.perf.subsystembenchmarks.dataloading.configurator import (
    OneFactorReadConfigurator,
)
from gcsfs.tests.perf.subsystembenchmarks.dataloading.webdataset import (
    gcsfs_opener,
    imagegen,
)
from gcsfs.tests.perf.subsystembenchmarks.dataloading.webdataset.parameters import (
    WebDatasetReadParameters,
)

_ENUMS = (
    ("image_encoding", imagegen.ENCODINGS),
    ("sample_shape", imagegen.SAMPLE_SHAPES),
    ("gcs_read_mode", gcsfs_opener.READ_MODES),
)

# smart_resize floors dimensions at FACTOR; a smaller budget cannot be honored.
_MINIMUMS = (
    ("pixel_budget", imagegen.FACTOR**2),
    ("jpeg_quality", 1),
    ("shuffle_buffer_size", 1),
    ("gcs_read_concurrency", 1),
    ("read_buffer_bytes", 0),
)

_MAXIMUMS = (("jpeg_quality", 95),)


class WebDatasetReadConfigurator(OneFactorReadConfigurator):
    FRAMEWORK = "webdataset"
    PARAMS_CLASS = WebDatasetReadParameters

    def validate_case(self, p):
        super().validate_case(p)
        case_desc = describe_case(p)
        for field, allowed in _ENUMS:
            value = getattr(p, field)
            if not isinstance(value, str) or value not in allowed:
                raise ValueError(
                    f"{field} must be one of {allowed}, got {value!r} "
                    f"for case {case_desc}"
                )
        for field in ("shard_shuffle", "resampled", "decode", "cache_dir_enabled"):
            value = getattr(p, field)
            if not isinstance(value, bool):
                raise ValueError(
                    f"{field} must be a bool, got {value!r} for case {case_desc}"
                )
        for field, minimum in _MINIMUMS:
            require_int_min(p, field, minimum, case_desc)
        for field, maximum in _MAXIMUMS:
            value = getattr(p, field)
            if value > maximum:
                raise ValueError(
                    f"{field} must be <= {maximum}, got {value!r} "
                    f"for case {case_desc}"
                )
        if p.file_count < p.split_count:
            # Every rank/worker split must receive at least one shard.
            raise ValueError(
                f"file_count ({p.file_count}) must be >= active ranks x "
                f"max(num_workers, 1) ({p.split_count}) or some splits get no "
                f"shard at all; case {case_desc}"
            )
        if p.read_buffer_bytes and p.gcs_read_mode == "whole_object":
            raise ValueError(
                "whole_object reads are already materialized, so read_buffer_bytes "
                f"would measure nothing; case {case_desc}"
            )
