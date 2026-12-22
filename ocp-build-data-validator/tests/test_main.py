import json

import pytest
from validator import __main__ as cli


@pytest.mark.parametrize('extension', ['yml', 'yaml'])
@pytest.mark.parametrize('payload_image', [None, 'base', 'image-rhel10'])
def test_legacy_cli_checks_duplicate_with_unselected_image(tmp_path, monkeypatch, capsys, extension, payload_image):
    images = tmp_path / 'images'
    images.mkdir()
    (tmp_path / 'group.yml').write_text('vars: {RHEL: 10}\n')
    base = {'distgit': {'component': 'image-rhel{RHEL}-container'}}
    data = {'from': {}, 'name': 'test/image', 'for_release': False}
    if payload_image == 'base':
        base['for_payload'] = True
    elif payload_image == 'image-rhel10':
        data.update(for_payload=True, payload_name='image-rhel10')
    (images / f'base.{extension}').write_text(json.dumps(base))
    selected = images / 'image-rhel10.yml'
    selected.write_text(json.dumps(data))
    monkeypatch.setattr('sys.argv', ['validate-ocp-build-data', '--schema-only', '--single-thread', str(selected)])

    if payload_image:
        with pytest.raises(SystemExit) as error:
            cli.main()
        assert error.value.code == 1
    else:
        cli.main()

    output = capsys.readouterr().err
    message = "Duplicate image component name 'image-rhel10-container': base, image-rhel10"
    assert message in output
    assert (f'WARNING: {message}' in output) is (payload_image is None)


def test_legacy_cli_accepts_distinct_components(tmp_path, monkeypatch):
    images = tmp_path / 'images'
    images.mkdir()
    data = {'from': {}, 'name': 'test/image', 'for_release': False}
    selected = images / 'a.yml'
    selected.write_text(json.dumps(data))
    (images / 'b.yml').write_text(json.dumps(data))
    monkeypatch.setattr('sys.argv', ['validate-ocp-build-data', '--schema-only', '--single-thread', str(selected)])

    cli.main()
