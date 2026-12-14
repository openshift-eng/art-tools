import json
from unittest.mock import Mock, patch

from artcommonlib.model import Model
from doozerlib.cli.olm_bundle import list_olm_operators


def test_scan_info_exports_current_targets_for_operators_and_operands():
    operator = Mock(distgit_key='operator', enabled=True, config=Model({'update-csv': {}}))
    operand = Mock(distgit_key='agent', enabled=True, config=Model({}))
    operator.get_olm_bundle_short_name.return_value = 'operator-bundle'
    operator.get_olm_bundle_delivery_repo_name.return_value = 'example/operator-bundle'
    operator.branch_el_target.return_value = 9
    operand.branch_el_target.return_value = 10
    runtime = Mock()
    runtime.image_metas.return_value = [operator, operand]
    with patch('doozerlib.cli.olm_bundle.click.echo') as echo:
        list_olm_operators.callback.__wrapped__(runtime, 'scan-info')
    assert json.loads(echo.call_args.args[0]) == {
        'operators': {'operator': {'bundle_name': 'operator-bundle', 'delivery_repo': 'example/operator-bundle'}},
        'el_targets': {'operator': 'el9', 'agent': 'el10'},
    }
    operator.branch_el_target.assert_called_once()
    operand.branch_el_target.assert_called_once()
