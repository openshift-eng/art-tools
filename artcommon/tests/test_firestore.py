import copy
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

import pytest
from artcommonlib import constants, firestore
from bson import BSON
from bson.codec_options import CodecOptions
from bson.int64 import Int64
from pymongo.auth_oidc import OIDCCallbackContext
from pymongo.errors import AutoReconnect, BulkWriteError, OperationFailure


@pytest.fixture
def driver(monkeypatch):
    monkeypatch.delenv('ART_FIRESTORE_ENABLED', raising=False)
    client = MagicMock()
    monkeypatch.setattr(firestore, '_get_client', lambda: client)
    return client


def build_row():
    return {
        'record_id': 'event-1',
        'build_id': 'build-1',
        'name': 'component',
        'ingestion_time': '2026-12-04T10:00:00',
        'start_time': '2026-12-04T11:30:00+02:00',
        'end_time': None,
        'embargoed': False,
        'build_priority': 5,
        'installed_rpms': ['rpm-1-1'],
    }


@pytest.mark.parametrize('collection', ['builds', 'bundles', 'fbcs'])
def test_preserves_source_data_and_bson_types(driver, collection):
    row = build_row()
    original = copy.deepcopy(row)
    assert firestore.mirror_records(collection, [row]) is True
    insert = driver[constants.FIRESTORE_DATABASE_ID][collection].insert_many
    docs = insert.call_args.args[0]
    insert.assert_called_once_with(docs, ordered=False)
    stored = BSON.encode(docs[0]).decode(CodecOptions(tz_aware=True))
    assert row == original
    assert stored['_id'] == row['record_id']
    assert stored['ingestion_time'] == datetime(2026, 12, 4, 10, tzinfo=timezone.utc)
    assert stored['start_time'] == datetime(2026, 12, 4, 9, 30, tzinfo=timezone.utc)
    assert stored['end_time'] is None
    assert stored['embargoed'] is False
    assert isinstance(stored['build_priority'], Int64)
    assert stored['installed_rpms'] == ['rpm-1-1']


def test_taskrun_ids_distinguish_tasks_and_snapshots(driver):
    first = {
        'record_id': 'parent',
        'task_run_uid': 'task-1',
        'capture_time': '2026-12-04T10:00:00Z',
        'containers': [{'started_time': '2026-12-04T09:59:00Z', 'finished_time': None, 'exit_code': 0}],
    }
    other_task = dict(first, task_run_uid='task-2')
    later_snapshot = dict(first, capture_time='2026-12-04T10:01:00Z')
    firestore.mirror_records('taskruns', [first, other_task, later_snapshot, copy.deepcopy(first)])
    docs = driver[constants.FIRESTORE_DATABASE_ID]['taskruns'].insert_many.call_args.args[0]
    assert len({doc['_id'] for doc in docs}) == 3
    assert docs[0]['_id'] == docs[3]['_id']
    assert docs[0]['capture_time'].tzinfo == timezone.utc
    assert isinstance(docs[0]['containers'][0]['started_time'], datetime)
    assert isinstance(docs[0]['containers'][0]['exit_code'], Int64)
    assert first['capture_time'] == '2026-12-04T10:00:00Z'


@pytest.mark.parametrize('timestamp', [None, '', 'invalid', 123])
def test_invalid_retention_timestamp_is_nonfatal_and_not_written(driver, timestamp, caplog):
    firestore.mirror_records('builds', [dict(build_row(), ingestion_time=timestamp)])
    driver.__getitem__.assert_not_called()
    assert 'BigQuery data is retained' in caplog.text


def test_missing_retention_timestamp_is_not_written(driver):
    row = build_row()
    del row['ingestion_time']
    assert firestore.mirror_records('builds', [row]) is False
    driver.__getitem__.assert_not_called()


@pytest.mark.parametrize('failure', [TimeoutError('secret'), AutoReconnect('secret'), OperationFailure('secret')])
def test_driver_failure_does_not_escape_or_expose_payload(driver, failure, caplog):
    driver[constants.FIRESTORE_DATABASE_ID]['builds'].insert_many.side_effect = failure
    assert firestore.mirror_records('builds', [build_row()]) is False
    assert type(failure).__name__ in caplog.text
    assert 'secret' not in caplog.text
    assert 'event-1' not in caplog.text


def test_client_initialization_failure_is_nonfatal(monkeypatch, caplog):
    monkeypatch.delenv('ART_FIRESTORE_ENABLED', raising=False)
    with patch.object(firestore, '_get_client', side_effect=RuntimeError('private credentials')):
        firestore.mirror_records('builds', [build_row()])
    assert 'RuntimeError' in caplog.text
    assert 'private credentials' not in caplog.text


@pytest.mark.parametrize('code, warn', [(11000, False), (13, True)])
def test_unordered_duplicate_delivery_and_other_write_errors(driver, caplog, code, warn):
    driver[constants.FIRESTORE_DATABASE_ID]['builds'].insert_many.side_effect = BulkWriteError(
        {
            'writeErrors': [{'code': code, 'op': {'private': 'secret'}}],
            'writeConcernErrors': [],
        }
    )
    assert firestore.mirror_records('builds', [build_row()]) is (not warn)
    assert bool(caplog.records) is warn
    assert 'secret' not in caplog.text


def test_write_concern_failure_is_nonfatal(driver, caplog):
    driver[constants.FIRESTORE_DATABASE_ID]['builds'].insert_many.side_effect = BulkWriteError(
        {
            'writeErrors': [],
            'writeConcernErrors': [{'code': 64, 'errmsg': 'secret'}],
        }
    )
    assert firestore.mirror_records('builds', [build_row()]) is False
    assert 'BulkWriteError' in caplog.text
    assert 'secret' not in caplog.text


def test_disabled_or_empty_mirror_does_not_initialize_client(monkeypatch):
    with patch.object(firestore, '_get_client') as client:
        assert firestore.mirror_records('builds', []) is None
        monkeypatch.setenv('ART_FIRESTORE_ENABLED', 'false')
        assert firestore.mirror_records('builds', [build_row()]) is None
        client.assert_not_called()


def test_oidc_uses_adc_and_refreshes_expired_credentials():
    credentials = MagicMock(valid=False, token='token', expiry=datetime.now(timezone.utc) + timedelta(hours=1))
    with patch('artcommonlib.firestore.google.auth.default', return_value=(credentials, 'openshift-art')) as adc:
        callback = firestore._GoogleAuthCallback()
        result = callback.fetch(OIDCCallbackContext(timeout_seconds=2, username='', version=1))
        assert result.access_token == 'token'
        assert 0 < result.expires_in_seconds <= 3600
        credentials.refresh.assert_called_once_with(adc.call_args.kwargs['request'])
        credentials.valid = True
        credentials.refresh.reset_mock()
        callback.fetch(OIDCCallbackContext(timeout_seconds=2, username='', version=1))
        credentials.refresh.assert_not_called()


def test_auth_transport_honors_remaining_deadline():
    with (
        patch('artcommonlib.firestore.monotonic', side_effect=[10, 13]),
        patch.object(firestore.Request, '__call__', return_value='response') as send,
    ):
        request = firestore._TokenRequest(MagicMock(), deadline=12)
        assert request('https://oauth.example', timeout=120) == 'response'
        assert send.call_args.kwargs['timeout'] == 2
        with pytest.raises(TimeoutError):
            request('https://oauth.example')
        assert send.call_count == 1


def test_client_uses_refreshable_oidc_and_bounded_requests():
    firestore._get_client.cache_clear()
    try:
        with patch('artcommonlib.firestore.MongoClient') as client:
            firestore._get_client()
            firestore._get_client()
            client.assert_called_once()
            options = client.call_args.kwargs
            assert options['authMechanism'] == 'MONGODB-OIDC'
            assert isinstance(options['authMechanismProperties']['OIDC_CALLBACK'], firestore._GoogleAuthCallback)
            assert options['tls'] is True and options['loadBalanced'] is True
            assert options['retryWrites'] is False
            assert options['timeoutMS'] == firestore.WRITE_TIMEOUT_SECONDS * 1000
    finally:
        firestore._get_client.cache_clear()
