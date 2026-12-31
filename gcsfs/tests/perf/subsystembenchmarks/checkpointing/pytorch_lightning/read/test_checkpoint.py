import pytest

from gcsfs.tests.perf.subsystembenchmarks._common.cli import CASE_TIMEOUT_SECONDS
from gcsfs.tests.perf.subsystembenchmarks.checkpointing.configurator import (
    bucket_prefix_mark,
    select_cases,
)
from gcsfs.tests.perf.subsystembenchmarks.checkpointing.pytorch_lightning import configs
from gcsfs.tests.perf.subsystembenchmarks.checkpointing.pytorch_lightning.configs import (
    PyTorchLightningCheckpointConfigurator,
)

pytest.importorskip("lightning")
pytest.importorskip("torch")
pytestmark = bucket_prefix_mark()


@pytest.mark.timeout(CASE_TIMEOUT_SECONDS)
@pytest.mark.parametrize(
    "params",
    select_cases(
        PyTorchLightningCheckpointConfigurator, configs.__file__, "checkpoint_read"
    ),
)
def test_checkpoint_load(benchmark, params, monitor):
    from gcsfs.tests.perf.subsystembenchmarks.checkpointing.checkpoint_case import (
        run_checkpoint_case,
    )
    from gcsfs.tests.perf.subsystembenchmarks.checkpointing.pytorch_lightning.read.driver import (
        PLCheckpointReadDriver,
    )

    run_checkpoint_case(benchmark, monitor, params, PLCheckpointReadDriver())
