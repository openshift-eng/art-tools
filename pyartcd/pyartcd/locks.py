import asyncio
import enum
import logging
import os
from types import coroutine

from aioredlock import Aioredlock, LockError
from artcommonlib import redis
from tenacity import TryAgain, retry, retry_if_exception_type, stop_after_attempt, wait_fixed

from pyartcd import constants, jenkins, tekton
from pyartcd.tekton_locks import parse_k8s_lock_path


def get_run_lock_owner() -> str:
    """Return the Redis lock owner for the current run."""
    if not tekton.is_tekton_context():
        return jenkins.get_build_path_or_random()

    namespace = os.environ.get('TASKRUN_NAMESPACE')
    run_name = tekton.get_current_pipelinerun_name()
    if not namespace or not run_name:
        raise RuntimeError('TASKRUN_NAMESPACE and TEKTON_PIPELINERUN_NAME are required for Tekton lock ownership')
    return f'k8s/ns/{namespace}/tekton.dev~v1~PipelineRun/{run_name}'


def _lock_owner_url(lock_id):
    """Format an owner for logs without changing its stored Redis identity."""
    parsed = parse_k8s_lock_path(lock_id or '')
    if parsed:
        namespace, name, kind = parsed
        if kind == 'PipelineRun':
            return tekton._build_console_pipelinerun_url(name, namespace)
        return f'{tekton._get_console_url()}/{lock_id}'
    if lock_id and lock_id.startswith('job/'):
        return f'{constants.JENKINS_UI_URL}/{lock_id}'
    return lock_id


# Defines the pipeline locks managed by Redis
class Lock(enum.Enum):
    """Redis lock-name templates used to serialize pyartcd pipelines."""

    OLM_BUNDLE = 'lock:olm-bundle:{version}'
    OLM_BUNDLE_KONFLUX = 'lock:olm-bundle-konflux:{version}'
    MIRRORING_RPMS = 'lock:mirroring-rpms:{version}'
    PLASHET = 'lock:compose:{assembly}:{group}'
    BUILD = 'lock:build:{version}'
    BUILD_KONFLUX = 'lock:build-konflux:{version}:{assembly}'
    MASS_REBUILD = 'lock:mass-rebuild-serializer'
    KONFLUX_MASS_REBUILD = 'lock:konflux-mass-rebuild-serializer'
    SIGNING = 'lock:signing:{signing_env}'
    BUILD_SYNC_KONFLUX = 'lock:build-sync-konflux:{version}'
    BUILD_SYNC_MULTI = 'lock:build-sync-multi:{version}'
    SCAN = 'lock:scan:{version}'
    SCAN_KONFLUX = 'lock:scan-konflux:{version}'
    FBC_BUILD = 'lock:fbc-build:{group}'
    LAYERED_PRODUCTS_BUILD = 'lock:layered-products-build:{group}'
    LAYERED_PRODUCTS_SCAN = 'lock:layered-products-scan:{group}'
    BUILD_OKD = 'lock:build-okd:{version}'
    SCAN_OKD = 'lock:scan-okd:{version}'
    SCAN_PLASHET_RPMS = 'lock:scan-plashet-rpms:{assembly}:{group}'
    SCAN_OPERATOR = 'lock:scan-operator:{version}'
    TAG_RPMS = 'lock:tag-rpms:{version}'
    SYNC_CI_IMAGES = 'lock:sync-ci-images:{version}'
    MIRROR_IMAGES_TO_CI = 'lock:mirror-images-to-ci:{version}'
    SYNC_CI_BUILDCONFIGS = 'lock:sync-ci-buildconfigs:{version}'
    OPEN_RECONCILIATION_PRS = 'lock:open-reconciliation-prs:{version}'
    OPEN_RECONCILIATION_PRS_LAYERED = 'lock:open-reconciliation-prs-layered:{group}'
    UNIFIED_SHIPMENT = 'lock:unified-shipment:{product}'
    LAYERED_PRODUCT_SHIPMENT = 'lock:layered-product-shipment:{group}:{assembly}'


class Keys(enum.Enum):
    BREW_MASS_REBUILD_QUEUE = 'appdata:brew:mass-rebuild-queue'
    KONFLUX_MASS_REBUILD_QUEUE = 'appdata:konflux:mass-rebuild-queue'


# Use a BIG timeout value so that locks do not silently expire.
# Effectively we do not want to rely on lock timeout being reached
# since we usually start a long-running job/operation & after acquiring lock do not
# check its validity again (if this pattern changes then we should change this).
DEFAULT_LOCK_TIMEOUT = 60 * 60 * 96  # 96 hours
LOCK_WAIT_LOG_INTERVAL = 10 * 60  # 10 minutes

# This constant defines for each lock type:
# - how many times the lock manager should try to acquire the lock before giving up
# - the sleep interval between two consecutive retries, in seconds
# - a timeout, after which the lock will expire and clear itself
LOCK_POLICY = {
    Lock.OLM_BUNDLE: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.OLM_BUNDLE_KONFLUX: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.MIRRORING_RPMS: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.PLASHET: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.BUILD: {
        'retry_count': 36000 * 1,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.BUILD_KONFLUX: {
        'retry_count': 36000 * 1,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.MASS_REBUILD: {
        'retry_count': 36000 * 8,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.KONFLUX_MASS_REBUILD: {
        'retry_count': 36000 * 8,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.SIGNING: {
        'retry_count': 36000,
        'retry_delay_min': 0.4,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.BUILD_SYNC_KONFLUX: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.BUILD_SYNC_MULTI: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.SCAN: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.SCAN_KONFLUX: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.FBC_BUILD: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.LAYERED_PRODUCTS_BUILD: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.LAYERED_PRODUCTS_SCAN: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.BUILD_OKD: {
        'retry_count': 36000 * 1,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.SCAN_OKD: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.SCAN_OPERATOR: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.TAG_RPMS: {
        'retry_count': 300,
        'retry_delay_min': 1,
        'retry_delay_max': 1,
        'lock_timeout': 20 * 60,
    },
    Lock.SCAN_PLASHET_RPMS: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.SYNC_CI_IMAGES: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.MIRROR_IMAGES_TO_CI: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.SYNC_CI_BUILDCONFIGS: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.OPEN_RECONCILIATION_PRS: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.OPEN_RECONCILIATION_PRS_LAYERED: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.LAYERED_PRODUCT_SHIPMENT: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
    Lock.UNIFIED_SHIPMENT: {
        'retry_count': 36000,
        'retry_delay_min': 0.1,
        'lock_timeout': DEFAULT_LOCK_TIMEOUT,
    },
}


class LockManager(Aioredlock):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.logger = logging.getLogger('pyartcd')

    @staticmethod
    def from_lock(lock: Lock, use_ssl=True):
        """
        Builds and returns a new aioredlock.Aioredlock instance. Requires REDIS_SERVER_PASSWORD env var to be defined.

        If use_ssl is set, we assume Redis server is using a secure connection, and the protocol will be rediss://
        Otherwise, it will fall back to the unsecure redis://

        'lock' identifies the desired lock from an Enum class. Each lock is associated with a 'lock_policy' object;
        'lock_policy' is a dictionary that maps the behavioral features of the lock manager.
         It needs to be structured as:

        lock_policy = {
            'retry_count': int,
            'retry_delay_min': float,
            'retry_delay_max': float,
            'lock_timeout': float
        }

        where:
        - lock_timeout represents the expiration date in seconds
          of all the locks instantiated on this LockManager instance.
        - retry_count is the number of attempts to acquire the lock.
          If exceeded, the lock operation will throw an Exception
        - retry_delay is the delay time in seconds between two consecutive attempts to acquire a resource
        - retry_delay_max is optional; when omitted, it defaults to at least retry_delay_min
          and the aioredlock default of 0.3 seconds.

        Altogether, if the resource cannot be acquired in (retry_count * retry_delay), the lock operation will fail.
        """

        lock_policy = LOCK_POLICY[lock]
        return LockManager(
            [redis.redis_url(use_ssl)],
            internal_lock_timeout=lock_policy['lock_timeout'],
            retry_count=lock_policy['retry_count'],
            retry_delay_min=lock_policy['retry_delay_min'],
            retry_delay_max=lock_policy.get('retry_delay_max', max(lock_policy['retry_delay_min'], 0.3)),
        )

    async def lock(self, resource, *args, **kwargs):
        self.logger.info('Trying to acquire lock %s', resource)
        loop = asyncio.get_running_loop()

        def report_wait():
            nonlocal reminder
            self.logger.info('Still waiting to acquire lock %s', resource)
            reminder = loop.call_later(LOCK_WAIT_LOG_INTERVAL, report_wait)

        reminder = loop.call_later(LOCK_WAIT_LOG_INTERVAL, report_wait)
        try:
            lock = await super().lock(resource, *args, **kwargs)
            self.logger.info('Acquired lock %s', resource)
        except LockError:
            self.logger.error('Failed acquiring lock %s', resource)
            raise
        finally:
            reminder.cancel()
        return lock

    async def unlock(self, lock):
        self.logger.info('Releasing lock "%s"', lock.resource)
        try:
            await super().unlock(lock)
            self.logger.info('Lock released')
        except LockError:
            # Log the error but don't re-raise - lock release failures during cleanup
            # should not crash the job. The lock will expire eventually.
            self.logger.error('Failed releasing lock %s', lock.resource)

    async def is_locked(self, resource_or_lock):
        locked = await super().is_locked(resource_or_lock)
        if locked:
            resource = resource_or_lock.resource if hasattr(resource_or_lock, 'resource') else resource_or_lock
            lock_id = await self.get_lock_id(resource)
            self.logger.info('Resource %s is currently locked by %s', resource, _lock_owner_url(lock_id))
        return locked

    async def get_lock_id(self, resource) -> str:
        self.logger.debug('Retrieving identifier for lock %s', resource)
        return await redis.get_value(resource)

    async def get_locks(self, version: str = None):
        """
        All locks stored in Redis follow the pattern <lock-name>-lock-<ocp-version>
        If version is provided, return all the locks acquired for that version.
        Otherwise, just return all locks currently acquired in Redis
        """

        if version:
            pattern = f'lock:*:{version}'
        else:
            pattern = 'lock:*'

        self.logger.info('Retrieving locks matching pattern "%s"', pattern)
        return await redis.get_keys(pattern)


async def enqueue_for_lock(
    coro: coroutine, lock: Lock, lock_name: str, lock_id: str, ocp_version: str, version_queue_name
):
    lock_manager = LockManager.from_lock(lock)
    return await _enqueue_for_lock(coro, lock_manager, lock, lock_name, lock_id, ocp_version, version_queue_name)


@retry(
    wait=wait_fixed(600),  # wait for 10 minutes between retries
    stop=stop_after_attempt(600 * 24),  # wait for 24 hours
    retry=retry_if_exception_type(TryAgain),
)
async def _enqueue_for_lock(
    coro: coroutine, lock_manager, lock: Lock, lock_name: str, lock_id: str, ocp_version: str, version_queue_name
):
    if not await lock_manager.is_locked(lock_name):
        # TODO: use a redis tx here
        # fetch the first element in the reverse sorted set by score (item with the max score)
        result = await redis.call('zrange', version_queue_name, 0, 0, desc=True)
        # there should be at least 1 entry, if not error out
        version_on_top = result[0]
        if version_on_top == ocp_version:
            # remove yourself from the queue
            await redis.call('zpopmax', version_queue_name)
            return await run_with_lock(coro, lock, lock_name, lock_id)
        else:
            lock_manager.logger.info(f"Do not have priority for {lock_name} as {version_on_top} is ahead. Waiting ..")

    lock_manager.logger.info(f"Do not have priority for {lock_name} Waiting ..")
    raise TryAgain()


async def run_with_lock(coro: coroutine, lock: Lock, lock_name: str, lock_id: str = None, skip_if_locked: bool = False):
    """
    Tries to acquire a lock then awaits the provided coroutine object
    :param coro: coroutine to be awaited
    :param lock: enum object of Lock kind
    :param lock_name: string to be attached to the lock object
    :param lock_id: lock identifier. If None, will auto-generate one
    :param skip_if_locked: do not wait if resource is already locked, just skip the task
    """

    lock_manager = LockManager.from_lock(lock)

    try:
        if skip_if_locked and await lock_manager.is_locked(lock_name):
            blocked_on_build_path = await lock_manager.get_lock_id(lock_name)
            blocked_on_build_url = _lock_owner_url(blocked_on_build_path)
            lock_manager.logger.info(
                f'Cannot acquire {lock_name}, which is acquired by {blocked_on_build_url} -- skipping'
            )
            coro.close()
            return

        async with await lock_manager.lock(resource=lock_name, lock_identifier=lock_id):
            return await coro
    finally:
        await lock_manager.destroy()
