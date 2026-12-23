from pathlib import Path
from unittest import IsolatedAsyncioTestCase
from unittest.mock import ANY, AsyncMock, MagicMock, call, patch

from artcommonlib.assembly import AssemblyTypes
from pyartcd.pipelines.promote import PromotePipeline
from pyartcd.signatory import ReleaseImageInfo


class TestHotfixPromotion(IsolatedAsyncioTestCase):
    version = '5.0.1+assembly.art26861'
    repo = 'quay.io/openshift-release-dev/ocp-release'
    tag = '5.0.1_assembly.art26861'

    def pipeline(self):
        return PromotePipeline(
            MagicMock(config={}, working_dir=Path('/path/to/working'), dry_run=False),
            group='openshift-5.0',
            assembly='art26861',
            signing_env='prod',
            no_multi=True,
        )

    async def test_arch_payload_keeps_version_and_uses_safe_tag(self):
        pipeline = self.pipeline()
        pullspec = f'{self.repo}:{self.tag}-x86_64'
        info = {'image': pullspec, 'digest': 'sha256:abc', 'metadata': {'version': self.version}}
        pipeline.get_image_stream = AsyncMock(return_value={'status': {'tags': []}})
        pipeline._fix_failed_imagestream_imports = AsyncMock()
        pipeline.build_release_image = AsyncMock()
        with patch('pyartcd.pipelines.promote.get_release_image_info', AsyncMock(side_effect=[None, info])) as lookup:
            actual = await pipeline._promote_arch(
                AssemblyTypes.CUSTOM,
                self.version,
                'x86_64',
                ['5.0.1'],
                [],
                {},
                tag_stable=False,
            )
        self.assertEqual(actual, info)
        lookup.assert_any_await(pullspec, registry_config=ANY)
        pipeline.build_release_image.assert_awaited_once_with(
            self.version,
            'x86_64',
            ['5.0.1'],
            [],
            {},
            pullspec,
            None,
            '5.0-art-assembly-art26861',
            keep_manifest_list=False,
        )

    async def test_existing_payload_with_wrong_version_is_rejected(self):
        pipeline = self.pipeline()
        info = {'metadata': {'version': '5.0.1-assembly.art26861'}}
        with patch('pyartcd.pipelines.promote.get_release_image_info', AsyncMock(return_value=info)):
            with self.assertRaisesRegex(ValueError, 'Existing payload.*expected 5.0.1'):
                await pipeline._promote_arch(
                    AssemblyTypes.CUSTOM,
                    self.version,
                    'x86_64',
                    ['5.0.1'],
                    [],
                    {},
                    tag_stable=False,
                )

    async def test_release_creation_separates_name_from_destination(self):
        pipeline = self.pipeline()
        pullspec = f'{self.repo}:{self.tag}-x86_64'
        with patch('pyartcd.pipelines.promote.exectools.cmd_gather_async', AsyncMock(return_value=(0, '', ''))) as run:
            await pipeline.build_release_image(
                self.version,
                'x86_64',
                ['5.0.1'],
                [],
                {},
                pullspec,
                None,
                '5.0-konflux-art-assembly-art26861',
                keep_manifest_list=False,
            )
        command = run.await_args.args[0]
        self.assertIn(f'--name={self.version}', command)
        self.assertIn(f'--to-image={pullspec}', command)
        self.assertIn('--previous=5.0.1', command)

    async def test_signing_validates_payload_version_and_uses_registry_tag_identity(self):
        pipeline = self.pipeline()
        pullspec = f'{self.repo}:{self.tag}-x86_64'
        digest_pullspec = f'{self.repo}@sha256:abc'
        release_image = ReleaseImageInfo(digest_pullspec, f'{self.tag}-x86_64', [digest_pullspec])
        with patch('pyartcd.pipelines.promote.SigstoreSignatory') as signer_class:
            signer = signer_class.return_value
            signer.redigest_pullspec.return_value = digest_pullspec
            signer.discover_release_image = AsyncMock(return_value=(release_image, {}))
            signer.discover_component_images = AsyncMock(return_value=([], {}))
            signer.sign_release_images = AsyncMock(return_value={})
            signer.sign_component_images = AsyncMock(return_value={})
            await pipeline.sigstore_sign(self.version, {'x86_64': {'image': pullspec, 'digest': 'sha256:abc'}})
        signer.discover_release_image.assert_awaited_once_with(
            pullspec=digest_pullspec, canonical_tag=f'{self.tag}-x86_64', release_name=self.version
        )
        signer.discover_component_images.assert_awaited_once_with(
            release_pullspec=digest_pullspec, release_name=self.version
        )
        signer.sign_release_images.assert_awaited_once_with([release_image])

    async def test_multi_payload_uses_safe_parent_and_child_tags(self):
        pipeline = self.pipeline()
        destination = f'{self.repo}:{self.tag}-multi'
        source = f'{self.repo}@sha256:source'
        pipeline.get_multi_image_digest = AsyncMock(side_effect=[None, 'sha256:result'])
        pipeline.get_image_stream = AsyncMock(return_value={'spec': {'tags': [{'from': {'name': source}}]}})
        pipeline.get_image_info = AsyncMock(
            return_value={
                'mediaType': 'application/vnd.docker.distribution.manifest.list.v2+json',
                'manifests': [{'digest': 'sha256:child', 'platform': {'os': 'linux', 'architecture': 'amd64'}}],
            }
        )
        pipeline.build_release_image = AsyncMock()
        pipeline.push_manifest_list = AsyncMock()
        result = await pipeline._promote_heterogeneous_payload(
            AssemblyTypes.CUSTOM,
            self.version,
            ['x86_64'],
            ['5.0.1'],
            [],
            {},
            tag_stable=False,
        )
        self.assertEqual(result['image'], destination)
        self.assertEqual(result['metadata']['version'], self.version)
        self.assertEqual(pipeline.build_release_image.await_args.args[0], self.version)
        self.assertEqual(pipeline.build_release_image.await_args.args[5], f'{destination}-x86_64')
        self.assertEqual(pipeline.push_manifest_list.await_args.args[1]['image'], destination)

    async def test_existing_multi_payload_validates_every_child_version(self):
        hacked_version = '5.0.1-multi+assembly.art26861'
        for use_multi_hack in (False, True):
            expected_version = hacked_version if use_multi_hack else self.version
            other_version = self.version if use_multi_hack else hacked_version
            for last_version in (expected_version, other_version, None):
                with self.subTest(use_multi_hack=use_multi_hack, last_version=last_version):
                    pipeline = self.pipeline()
                    pipeline.use_multi_hack = use_multi_hack
                    pipeline._registry_config = '/test/registry.json'
                    pipeline.get_multi_image_digest = AsyncMock(return_value='sha256:existing')
                    pipeline.get_image_info = AsyncMock(
                        return_value={
                            'manifests': [
                                {'digest': 'sha256:x86', 'platform': {'os': 'linux', 'architecture': 'amd64'}},
                                {'digest': 'sha256:arm', 'platform': {'os': 'linux', 'architecture': 'arm64'}},
                            ]
                        }
                    )
                    pipeline.build_release_image = AsyncMock()
                    pipeline.push_manifest_list = AsyncMock()
                    child_infos = [{'metadata': {'version': v}} for v in (expected_version, last_version)]
                    with patch(
                        'pyartcd.pipelines.promote.get_release_image_info', AsyncMock(side_effect=child_infos)
                    ) as lookup:
                        promotion = pipeline._promote_heterogeneous_payload(
                            AssemblyTypes.CUSTOM,
                            self.version,
                            ['x86_64', 'aarch64'],
                            ['5.0.1'],
                            [],
                            {},
                            tag_stable=False,
                        )
                        if last_version == expected_version:
                            result = await promotion
                            self.assertEqual(result['metadata']['version'], expected_version)
                            self.assertEqual(result['digest'], 'sha256:existing')
                        else:
                            with self.assertRaisesRegex(ValueError, 'Existing payload.*child.*expected'):
                                await promotion
                    self.assertEqual(
                        lookup.await_args_list,
                        [
                            call(
                                f'{self.repo}@sha256:{arch}',
                                raise_if_not_found=True,
                                registry_config='/test/registry.json',
                            )
                            for arch in ('x86', 'arm')
                        ],
                    )
                    pipeline.build_release_image.assert_not_awaited()
                    pipeline.push_manifest_list.assert_not_awaited()

    async def test_multi_payload_overwrite_rebuilds_without_reusing_old_children(self):
        pipeline = self.pipeline()
        pipeline.permit_overwrite = True
        pipeline.get_multi_image_digest = AsyncMock(side_effect=['sha256:old', 'sha256:new'])
        pipeline.get_image_info = AsyncMock(
            return_value={
                'mediaType': 'application/vnd.docker.distribution.manifest.list.v2+json',
                'manifests': [{'digest': 'sha256:child', 'platform': {'os': 'linux', 'architecture': 'amd64'}}],
            }
        )
        pipeline.get_image_stream = AsyncMock(
            return_value={'spec': {'tags': [{'from': {'name': f'{self.repo}@sha256:source'}}]}}
        )
        pipeline.build_release_image = AsyncMock()
        pipeline.push_manifest_list = AsyncMock()
        with patch('pyartcd.pipelines.promote.get_release_image_info', new_callable=AsyncMock) as lookup:
            result = await pipeline._promote_heterogeneous_payload(
                AssemblyTypes.CUSTOM, self.version, ['x86_64'], ['5.0.1'], [], {}, tag_stable=False
            )
        lookup.assert_not_awaited()
        pipeline.build_release_image.assert_awaited_once()
        pipeline.push_manifest_list.assert_awaited_once()
        self.assertEqual(pipeline.build_release_image.await_args.args[0], self.version)
        self.assertEqual(result['digest'], 'sha256:new')
