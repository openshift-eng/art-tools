"""Best-effort copies of BigQuery events into Firestore's MongoDB API."""

import hashlib
import json
import logging
import os
from datetime import datetime, timezone
from functools import lru_cache
from time import monotonic

import google.auth
import requests
from artcommonlib import constants
from bson.int64 import Int64
from google.auth.transport.requests import Request
from pymongo import MongoClient, timeout
from pymongo.auth_oidc import OIDCCallback, OIDCCallbackContext, OIDCCallbackResult
from pymongo.errors import BulkWriteError

LOGGER = logging.getLogger(__name__)
WRITE_TIMEOUT_SECONDS = 5
TIMESTAMP_FIELDS = {
    'start_time',
    'end_time',
    'ingestion_time',
    'creation_time',
    'scheduled_time',
    'initialized_time',
    'capture_time',
    'max_finished_time',
    'started_time',
    'finished_time',
}


class _TokenRequest(Request):
    """Keep ADC discovery and refresh HTTP requests within the callback budget."""

    def __init__(self, session, deadline):
        super().__init__(session=session)
        self.deadline = deadline

    def __call__(self, *args, timeout=None, **kwargs):
        remaining = self.deadline - monotonic()
        if remaining <= 0:
            raise TimeoutError('Firestore authentication deadline exceeded')
        return super().__call__(*args, timeout=min(timeout or remaining, remaining), **kwargs)


class _GoogleAuthCallback(OIDCCallback):
    def fetch(self, context: OIDCCallbackContext) -> OIDCCallbackResult:
        deadline = monotonic() + min(context.timeout_seconds, WRITE_TIMEOUT_SECONDS)
        with requests.Session() as session:
            request = _TokenRequest(session, deadline)
            credentials, _ = google.auth.default(
                scopes=['https://www.googleapis.com/auth/cloud-platform'], request=request
            )
            if not credentials.valid:
                credentials.refresh(request)
            expires_in = None
            if credentials.expiry is not None:
                expiry = credentials.expiry.replace(tzinfo=timezone.utc)
                expires_in = max(0, (expiry - datetime.now(timezone.utc)).total_seconds())
            return OIDCCallbackResult(access_token=credentials.token, expires_in_seconds=expires_in)


@lru_cache(maxsize=1)
def _get_client():
    """Reuse the thread-safe driver and let OIDC refresh expiring ADC tokens."""
    return MongoClient(
        constants.FIRESTORE_HOST,
        port=443,
        authMechanism='MONGODB-OIDC',
        authMechanismProperties={'OIDC_CALLBACK': _GoogleAuthCallback()},
        tls=True,
        loadBalanced=True,
        retryWrites=False,
        retryReads=False,
        connect=False,
        timeoutMS=WRITE_TIMEOUT_SECONDS * 1000,
        serverSelectionTimeoutMS=WRITE_TIMEOUT_SECONDS * 1000,
        connectTimeoutMS=WRITE_TIMEOUT_SECONDS * 1000,
        socketTimeoutMS=WRITE_TIMEOUT_SECONDS * 1000,
    )


def _convert(value, field=None):
    if value is None or isinstance(value, bool):
        return value
    if field in TIMESTAMP_FIELDS:
        if isinstance(value, str):
            value = datetime.fromisoformat(value.replace('Z', '+00:00'))
        if not isinstance(value, datetime):
            raise ValueError('Expected a timestamp for ' + field)
        if value.tzinfo is None:
            value = value.replace(tzinfo=timezone.utc)
        value = value.astimezone(timezone.utc)
        return value.replace(microsecond=value.microsecond // 1000 * 1000)
    if isinstance(value, dict):
        return {key: _convert(item, key) for key, item in value.items()}
    if isinstance(value, list):
        return [_convert(item) for item in value]
    if isinstance(value, int):
        return Int64(value)
    return value


def _document(collection, row):
    document = _convert(row)
    ttl_field = 'capture_time' if collection == constants.TASKRUN_TABLE_ID else 'ingestion_time'
    if not isinstance(document.get(ttl_field), datetime):
        raise ValueError('Missing retention timestamp')
    if collection == constants.TASKRUN_TABLE_ID:
        # A build record_id is shared by multiple TaskRuns and snapshots.
        content = json.dumps(document, sort_keys=True, separators=(',', ':'), default=lambda date: date.isoformat())
        document['_id'] = hashlib.sha256(content.encode()).hexdigest()
    else:
        if not document.get('record_id'):
            raise ValueError('Missing record_id')
        document['_id'] = document['record_id']
    return document


def mirror_records(collection: str, rows: list[dict]) -> bool | None:
    """Call only after BigQuery accepts these rows; Firestore errors never escape.

    This is a bounded, synchronous attempt, with no application retries or durable
    queue. BigQuery remains authoritative and failed copies can be backfilled.
    Return True when all copies exist, False on failure, or None when skipped.
    """
    try:
        if os.environ.get('ART_FIRESTORE_ENABLED', 'true').lower() not in ('true', '1', 'yes') or not rows:
            return
        documents = [_document(collection, row) for row in rows]
        with timeout(WRITE_TIMEOUT_SECONDS):
            _get_client()[constants.FIRESTORE_DATABASE_ID][collection].insert_many(documents, ordered=False)
        return True
    except BulkWriteError as exc:
        # A repeated delivery must not overwrite the existing event or stop other rows.
        if exc.details.get('writeConcernErrors') or any(
            error.get('code') != 11000 for error in exc.details.get('writeErrors', [])
        ):
            LOGGER.warning('Firestore copy to %s failed (BulkWriteError); BigQuery data is retained', collection)
            return False
        return True
    except Exception as exc:
        # Driver errors may include the document or credentials; log only the category.
        LOGGER.warning('Firestore copy to %s failed (%s); BigQuery data is retained', collection, type(exc).__name__)
        return False
