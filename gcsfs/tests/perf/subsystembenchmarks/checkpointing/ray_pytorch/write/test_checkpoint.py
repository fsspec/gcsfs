import pytest

from gcsfs.tests.perf.subsystembenchmarks._common.cli import CASE_TIMEOUT_SECONDS
from gcsfs.tests.perf.subsystembenchmarks.checkpointing.configurator import (
    bucket_prefix_mark,
    select_cases,
)
from gcsfs.tests.perf.subsystembenchmarks.checkpointing.ray_pytorch import configs
from gcsfs.tests.perf.subsystembenchmarks.checkpointing.ray_pytorch.configs import (
    RayCheckpointConfigurator,
)

pytest.importorskip("ray")
pytest.importorskip("torch")
pytestmark = bucket_prefix_mark()


@pytest.mark.timeout(CASE_TIMEOUT_SECONDS)
@pytest.mark.parametrize(
    "params",
    select_cases(RayCheckpointConfigurator, configs.__file__, "checkpoint_write"),
)
def test_checkpoint_save(benchmark, params, monitor):
    from gcsfs.tests.perf.subsystembenchmarks.checkpointing.checkpoint_case import (
        run_checkpoint_case,
    )
    from gcsfs.tests.perf.subsystembenchmarks.checkpointing.ray_pytorch.write.driver import (
        RayCheckpointWriteDriver,
    )

    run_checkpoint_case(benchmark, monitor, params, RayCheckpointWriteDriver())
