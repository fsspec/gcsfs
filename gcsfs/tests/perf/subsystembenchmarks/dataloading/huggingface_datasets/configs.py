"""One-factor configurator for the self-contained HuggingFace read benchmark."""

from gcsfs.tests.perf.subsystembenchmarks._common.config_loader import (
    describe_case,
    require_int_min,
)
from gcsfs.tests.perf.subsystembenchmarks.dataloading.configurator import (
    OneFactorReadConfigurator,
)
from gcsfs.tests.perf.subsystembenchmarks.dataloading.huggingface_datasets.parameters import (
    HFReadParameters,
)


class HuggingFaceReadConfigurator(OneFactorReadConfigurator):
    FRAMEWORK = "huggingface_datasets"
    PARAMS_CLASS = HFReadParameters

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
            ("shuffle_buffer_size", 1),
            ("max_buffer_input_shards", 0),
        ):
            require_int_min(p, field, minimum, case_desc)
