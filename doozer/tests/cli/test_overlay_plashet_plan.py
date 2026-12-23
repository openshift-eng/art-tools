import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest
import yaml
from artcommonlib.assembly import AssemblyTypes
from click.testing import CliRunner
from doozerlib.cli.config import config_plashet_plan
from doozerlib.runtime import Runtime


@pytest.mark.parametrize(
    'assembly_type,reuse',
    [
        (AssemblyTypes.STREAM, False),
        (AssemblyTypes.STANDARD, False),
        (AssemblyTypes.OVERLAY, False),
        (AssemblyTypes.OVERLAY, True),
    ],
)
def test_plashet_plan_command(assembly_type, reuse):
    runtime = MagicMock(spec=Runtime)
    runtime.assembly_type = assembly_type
    runtime.overlay_plan = MagicMock()
    runtime.overlay_plan.can_reuse_stream_plashets = AsyncMock(return_value=reuse)
    with asyncio.Runner() as runner:
        runner.get_loop()
        result = CliRunner().invoke(config_plashet_plan, obj=runtime)
    assert result.exit_code == 0, result.output
    assert yaml.safe_load(result.output) == {'reuse_stream_plashets': reuse}
    runtime.initialize.assert_called_once_with(
        config_only=True, clone_distgits=False, clone_source=False, build_system='konflux'
    )
    assert runtime.overlay_plan.can_reuse_stream_plashets.await_count == int(assembly_type is AssemblyTypes.OVERLAY)
