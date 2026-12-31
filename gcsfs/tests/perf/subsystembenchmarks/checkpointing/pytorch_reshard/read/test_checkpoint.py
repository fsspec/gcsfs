import pytest

from gcsfs.tests.perf.subsystembenchmarks._common.cli import CASE_TIMEOUT_SECONDS
from gcsfs.tests.perf.subsystembenchmarks.checkpointing.configurator import (
    bucket_prefix_mark,
    select_cases,
)
from gcsfs.tests.perf.subsystembenchmarks.checkpointing.pytorch_reshard import configs
from gcsfs.tests.perf.subsystembenchmarks.checkpointing.pytorch_reshard.configs import (
    PyTorchReshardConfigurator,
)

pytest.importorskip("torch")
pytestmark = bucket_prefix_mark()


@pytest.mark.timeout(CASE_TIMEOUT_SECONDS)
@pytest.mark.parametrize(
    "params", select_cases(PyTorchReshardConfigurator, configs.__file__)
)
def test_checkpoint_reshard(benchmark, params, monitor):
    from gcsfs.tests.perf.subsystembenchmarks.checkpointing.checkpoint_case import (
        run_checkpoint_case,
    )
    from gcsfs.tests.perf.subsystembenchmarks.checkpointing.pytorch.read.driver import (
        PyTorchCheckpointReadDriver,
    )

    run_checkpoint_case(benchmark, monitor, params, PyTorchCheckpointReadDriver())
