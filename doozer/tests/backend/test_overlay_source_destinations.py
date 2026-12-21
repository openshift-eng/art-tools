"""Private source rebases must reject cached public Git push destinations."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest
from artcommonlib.konflux.konflux_build_record import Engine
from artcommonlib.model import Model
from doozerlib.backend.build_repo import BuildRepo
from doozerlib.backend.konflux_olm_bundler import KonfluxOlmBundleRebaser
from doozerlib.backend.rebaser import KonfluxRebaser


@pytest.mark.parametrize('target', ['image', 'bundle'])
@pytest.mark.parametrize('public_push_only', [False, True])
def test_managed_rebase_rejects_a_cached_public_destination(tmp_path, target, public_push_only):
    private = 'https://github.com/openshift-priv/operator.git'
    public = 'https://github.com/openshift/operator.git'
    source = SimpleNamespace(url=private, pull_url=None, managed_source=True)
    resolver = Mock(resolve_source=Mock(return_value=source))
    meta = SimpleNamespace(
        config=Model({}),
        distgit_key='operator',
        qualified_key='containers/operator',
        has_source=lambda: True,
        get_olm_bundle_short_name=lambda: 'operator-bundle',
        rebase_event=Mock(),
    )
    directory = tmp_path / ('containers/operator' if target == 'image' else 'operator-bundle')
    (directory / '.git').mkdir(parents=True)

    async def git(command, **kwargs):
        assert command[0] == 'git' and command[3:6] == ['remote', 'get-url', '--all']
        url = private if public_push_only and '--push' not in command else public
        return 0, url + '\n', ''

    if target == 'image':
        runtime = SimpleNamespace(repos=None, konflux_db=None, group='openshift-4.14', assembly='art123')
        rebaser = KonfluxRebaser(runtime, tmp_path, resolver, 'unsigned')
        module = 'doozerlib.backend.rebaser'
        factory = BuildRepo

        def invoke():
            return rebaser.rebase_to(meta, 'v4.14.0', '1.p?', False, 'test', True)
    else:
        rebaser = KonfluxOlmBundleRebaser(tmp_path, 'openshift-4.14', 'art123', Model({}), Mock(), resolver)
        operator_repo = Mock(ensure_source=AsyncMock(), fetch=AsyncMock(), switch=AsyncMock())

        def factory(*args, **kwargs):
            return operator_repo if kwargs['branch'] is None else BuildRepo(*args, **kwargs)

        module = 'doozerlib.backend.konflux_olm_bundler'
        operator = SimpleNamespace(nvr='operator-v4.14.0-1.p3', engine=Engine.KONFLUX, rebase_commitish='sha')

        def invoke():
            return rebaser.rebase(meta, operator, '1')

    with (
        patch(module + '.BuildRepo', side_effect=factory),
        patch('doozerlib.backend.build_repo.exectools.cmd_gather_async', side_effect=git),
        patch.object(rebaser, '_rebase_dir', new_callable=AsyncMock) as rebase,
    ):
        with pytest.raises(ValueError, match='Unexpected Git origin'):
            asyncio.run(invoke())
        rebase.assert_not_awaited()
