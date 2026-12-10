import asyncio
import gzip
import io
import logging
import lzma
import os
import re
import tempfile
import time
import xml.etree.ElementTree
from collections import OrderedDict
from dataclasses import dataclass, field
from logging import Logger
from typing import Any, BinaryIO, Dict, Iterable, List, Optional, Set, Tuple, Union
from urllib import parse

import aiohttp
import defusedxml.ElementTree as ET
from artcommonlib import logutil
from artcommonlib.exectools import cmd_gather_async
from artcommonlib.rpm_utils import label_compare, parse_nvr
from ruamel.yaml import YAML
from tenacity import (
    before_sleep_log,
    retry,
    retry_if_exception,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
    wait_fixed,
)

from doozerlib import repodata_cache

LOGGER = logutil.get_logger(__name__)
NAMESPACES = {
    "repo": "http://linux.duke.edu/metadata/repo",
    "rpm": "http://linux.duke.edu/metadata/rpm",
    'common': 'http://linux.duke.edu/metadata/common',
}


def _is_retryable_repodata_error(exception: BaseException) -> bool:
    """
    Retry ordinary exceptions except HTTP 404 responses, and let cancellation propagate immediately.
    """
    return isinstance(exception, Exception) and not (
        isinstance(exception, aiohttp.ClientResponseError) and exception.status == 404
    )


@dataclass
class Rpm:
    name: str
    epoch: int
    version: str
    checksum: str
    size: int
    location: str
    sourcerpm: str
    release: str
    arch: str
    requires: List[str] = field(default_factory=list)

    @property
    def nevra(self):
        return f"{self.name}-{self.epoch}:{self.version}-{self.release}.{self.arch}"

    @property
    def nvr(self):
        return f"{self.name}-{self.version}-{self.release}"

    def compare(self, another: "Rpm"):
        evr1 = (str(self.epoch), self.version, self.release)
        evr2 = (str(another.epoch), another.version, another.release)
        return label_compare(evr1, evr2)

    def __repr__(self) -> str:
        return self.nevra

    def to_dict(self):
        return {
            "name": self.name,
            "epoch": str(self.epoch),
            "version": self.version,
            "checksum": self.checksum,
            "size": str(self.size),
            "location": self.location,
            "sourcerpm": self.sourcerpm,
            "release": self.release,
            "arch": self.arch,
            "nvr": self.nvr,
            "nevra": self.nevra,
        }

    @staticmethod
    def from_nevra(nevra: str):
        nevr, arch = nevra.rsplit(".", maxsplit=1)  # foo-0:1.2.3-1.x86_64 => (foo-0:1.2.3-1, x86_64)
        nvrea_dict = parse_nvr(nevr)
        nvrea_dict["arch"] = arch
        return Rpm.from_dict(nvrea_dict)

    @staticmethod
    def from_dict(nvrea_dict: Dict):
        epoch = nvrea_dict.get("epoch") or "0"
        return Rpm(
            name=nvrea_dict["name"],
            epoch=int(epoch),
            version=nvrea_dict["version"],
            release=nvrea_dict["release"],
            arch=nvrea_dict["arch"],
            checksum="",
            size=0,
            location="",
            sourcerpm="",
            requires=[],
        )

    @staticmethod
    def from_metadata(metadata: xml.etree.ElementTree.Element):
        name = metadata.find("common:name", NAMESPACES)
        if name is None or not name.text:
            raise ValueError("name is not set")
        version = metadata.find("common:version", NAMESPACES)
        if version is None:
            raise ValueError("version is not set")
        checksum = metadata.find("common:checksum", NAMESPACES)
        if checksum is None or not checksum.text:
            raise ValueError('checksum is not set')
        size = metadata.find("common:size", NAMESPACES)
        if size is None:
            raise ValueError("size is not set")
        location = metadata.find("common:location", NAMESPACES)
        if location is None:
            raise ValueError("location is not set")
        arch = metadata.find("common:arch", NAMESPACES)
        if arch is None or not arch.text:
            raise ValueError("arch is not set")

        format_elem = metadata.find("common:format", NAMESPACES)
        sourcerpm = ''
        requires = []
        if format_elem is not None:
            sourcerpm_elem = format_elem.find("rpm:sourcerpm", NAMESPACES)
            if sourcerpm_elem is not None and sourcerpm_elem.text:
                sourcerpm = sourcerpm_elem.text

            # Parse package requirements
            requires_elem = format_elem.find("rpm:requires", NAMESPACES)
            if requires_elem is not None:
                for entry in requires_elem.findall("rpm:entry", NAMESPACES):
                    pkg_name = entry.attrib.get("name")
                    if pkg_name:
                        requires.append(pkg_name)

        return Rpm(
            name=name.text,
            epoch=int(version.attrib["epoch"]),
            version=version.attrib["ver"],
            checksum=f'{checksum.attrib["type"]}:{checksum.text}',
            size=int(size.attrib["package"]),
            location=location.attrib["href"],
            sourcerpm=sourcerpm,
            release=version.attrib["rel"],
            arch=arch.text,
            requires=requires,
        )


@dataclass
class RpmModule:
    name: str
    stream: str
    version: int
    context: str
    arch: str
    rpms: Set[str] = field(default_factory=set)
    requires: Dict[str, List[str]] = field(default_factory=dict)

    @property
    def name_stream(self):
        return f"{self.name}:{self.stream}"

    @property
    def name_stream_version(self):
        return f"{self.name}:{self.stream}:{self.version}"

    @property
    def nsvca(self) -> str:
        nsvca = f"{self.name}:{self.stream}:{self.version}:{self.context}:{self.arch}"
        return nsvca

    def __repr__(self) -> str:
        return self.nsvca

    @staticmethod
    def from_metadata(metadata: Dict[str, Any]):
        rpms = metadata["data"].get("artifacts", {}).get("rpms", [])
        deps = metadata["data"].get("dependencies", [])
        requires = deps[0].get("requires", {}) if deps else {}
        return RpmModule(
            name=metadata["data"]["name"],
            stream=str(metadata["data"]["stream"]),
            version=metadata["data"]["version"],
            context=str(metadata["data"]["context"]),
            arch=metadata["data"]["arch"],
            rpms=set(rpms),
            requires={k: [str(s) for s in v] for k, v in requires.items()},
        )


@dataclass
class Repodata:
    name: str
    primary_rpms: List[Rpm] = field(default_factory=list)
    modules: List[RpmModule] = field(default_factory=list)
    default_streams: Dict[str, str] = field(default_factory=dict)
    modules_checksum: Optional[str] = None
    modules_size: Optional[int] = None
    modules_url: Optional[str] = None

    def get_rpms(self, items: Union[str, Iterable[str]], arch: str) -> Tuple[list[Rpm], list[str]]:
        """
        Retrieve RPM packages based on names or NVRs with intelligent version filtering.

        For package names: returns the latest available version.
        For NVRs: returns the specific requested version plus the latest available version.

        Args:
            items: Package names (e.g., "wget") or NVRs (e.g., "nettle-3.9.1-1.el9") to resolve
            arch: Target architecture (results include both arch-specific and noarch packages)

        Returns:
            Tuple of (found_rpms, not_found_items) where found_rpms contains resolved packages
            and not_found_items lists items that couldn't be resolved
        """
        if isinstance(items, str):
            items = {items}
        else:
            items = set(items)

        found_rpms: list[Rpm] = []
        not_found: list[str] = []

        for item in items:
            is_nvr, rpm_name = self._detect_nvr_vs_name(item)

            matching_rpms = [
                rpm for rpm in self.primary_rpms if rpm.name == rpm_name and (rpm.arch == arch or rpm.arch == 'noarch')
            ]

            if not matching_rpms and is_nvr and rpm_name != item:
                # NVR detection may have false-positived on a package name that
                # contains digit-heavy segments (e.g. xorg-x11-fonts-ISO8859-1-100dpi).
                # Retry with the original string as a plain package name.
                matching_rpms = [
                    rpm for rpm in self.primary_rpms if rpm.name == item and (rpm.arch == arch or rpm.arch == 'noarch')
                ]
                if matching_rpms:
                    is_nvr = False

            if not matching_rpms:
                not_found.append(item)
                continue

            if is_nvr:
                filtered_rpms = self._filter_nvr_versions(item, matching_rpms, rpm_name)
                found_rpms.extend(filtered_rpms)
                # If specific version wasn't found, mark original NVR as not found
                specific_rpm = self._find_specific_rpm(item, matching_rpms)
                if not specific_rpm:
                    not_found.append(item)
            else:
                # For package names, return only the latest version
                latest_rpm = self._find_latest_rpm(matching_rpms)
                if latest_rpm:
                    found_rpms.append(latest_rpm)

        return found_rpms, sorted(not_found)

    @staticmethod
    def _detect_nvr_vs_name(item: str) -> Tuple[bool, str]:
        """
        Detect if input item is an NVR or a package name.

        Args:
            item: Input string that could be NVR like "foo-1.2.3-4.el9" or name like "foo"

        Returns:
            Tuple of (is_nvr: bool, package_name: str)
        """
        try:
            parsed = parse_nvr(item)
            extracted_name = parsed.get('name')
            version = parsed.get('version')
            release = parsed.get('release')

            # Basic parsing succeeded, now validate components
            if extracted_name and version and release:
                # Validate version: should contain digits or dots (typical version patterns)
                if re.search(r'[\d.]', version):
                    # Validate release: should contain at least one digit (typical RPM release)
                    if re.search(r'\d', release):
                        # Reject releases that are just digits followed by letters (e.g. "100dpi")
                        # — these are part of package names like xorg-x11-fonts-ISO8859-1-100dpi,
                        # not real RPM releases which contain separators like dots or underscores
                        if not re.fullmatch(r'\d+[a-zA-Z]+', release):
                            return True, extracted_name
        except Exception:
            # If parsing fails, treat as package name
            pass

        # Default to treating as package name
        return False, item

    def _filter_nvr_versions(self, original_nvr: str, matching_rpms: list[Rpm], rpm_name: str) -> list[Rpm]:
        """
        Filter RPMs to return specific version from NVR + latest version if upgrade path is valid.

        Args:
            original_nvr: The original NVR string provided by user
            matching_rpms: All RPMs matching the package name and architecture
            rpm_name: Extracted package name

        Returns:
            List containing specific RPM + latest RPM (if latest >= specific).
            Empty list if specific version not available in this repo.
        """
        specific_rpm = self._find_specific_rpm(original_nvr, matching_rpms)
        if not specific_rpm:
            return []

        result_rpms = [specific_rpm]

        latest_rpm = self._find_latest_rpm(matching_rpms)
        if latest_rpm and latest_rpm.nvr != specific_rpm.nvr and latest_rpm.compare(specific_rpm) >= 0:
            result_rpms.append(latest_rpm)

        return result_rpms

    def _find_specific_rpm(self, original_nvr: str, matching_rpms: list[Rpm]) -> Optional[Rpm]:
        """
        Find the RPM that matches the specific NVR provided.

        Args:
            original_nvr: Original NVR string like "foo-1.2.3-4.el9"
            matching_rpms: List of RPMs to search in

        Returns:
            RPM object matching the NVR, or None if not found
        """
        try:
            parsed_original = parse_nvr(original_nvr)
            target_version = parsed_original.get('version')
            target_release = parsed_original.get('release')

            if not target_version or not target_release:
                return None

            # Find RPM with matching version and release
            for rpm in matching_rpms:
                if rpm.version == target_version and rpm.release == target_release:
                    return rpm

        except Exception:
            # If parsing fails, we can't match
            pass

        return None

    def _find_latest_rpm(self, rpms: list[Rpm]) -> Optional[Rpm]:
        """
        Find the RPM with the latest version using RPM version comparison.

        Args:
            rpms: List of RPM objects to compare

        Returns:
            RPM with the highest version, or None if list is empty
        """
        if not rpms:
            return None

        if len(rpms) == 1:
            return rpms[0]

        # Start with first RPM as candidate
        latest = rpms[0]

        # Compare against all others using RPM's built-in comparison
        for rpm in rpms[1:]:
            if rpm.compare(latest) > 0:  # rpm is newer than current latest
                latest = rpm

        return latest

    @staticmethod
    def from_metadatas(
        name: str,
        primary: xml.etree.ElementTree.Element,
        modules_yaml: List[Dict],
        modules_checksum: Optional[str] = None,
        modules_size: Optional[int] = None,
        modules_url: Optional[str] = None,
    ):
        primary_rpms = [
            Rpm.from_metadata(metadata) for metadata in primary.findall("common:package[@type='rpm']", NAMESPACES)
        ]
        return Repodata.from_rpms(name, primary_rpms, modules_yaml, modules_checksum, modules_size, modules_url)

    @staticmethod
    def from_rpms(
        name: str,
        primary_rpms: List[Rpm],
        modules_yaml: List[Dict],
        modules_checksum: Optional[str] = None,
        modules_size: Optional[int] = None,
        modules_url: Optional[str] = None,
    ):
        modules = [RpmModule.from_metadata(metadata) for metadata in modules_yaml if metadata['document'] == 'modulemd']
        default_streams: Dict[str, str] = {}
        for metadata in modules_yaml:
            if metadata.get('document') == 'modulemd-defaults':
                mod_name = metadata['data'].get('module')
                stream = metadata['data'].get('stream')
                if mod_name and stream:
                    default_streams[mod_name] = str(stream)
        repodata = Repodata(
            name=name,
            primary_rpms=primary_rpms,
            modules=modules,
            default_streams=default_streams,
            modules_checksum=modules_checksum,
            modules_size=modules_size,
            modules_url=modules_url,
        )
        return repodata


class RepodataLoader:
    @staticmethod
    def _parse_primary(stream: BinaryIO) -> List[Rpm]:
        # Drop each package's XML after conversion; descriptions and dependency
        # lists can make a complete primary.xml tree several GiB in size.
        events = ET.iterparse(stream, events=("start", "end"))
        _, root = next(events)
        rpms = []
        for event, element in events:
            if event == "end" and element.tag == f"{{{NAMESPACES['common']}}}package":
                if element.get("type") == "rpm":
                    rpms.append(Rpm.from_metadata(element))
                root.clear()
        return rpms

    @staticmethod
    async def _fetch_primary_rpms(
        session: aiohttp.ClientSession, url: str, repo_name: str = 'repository', checksum: Optional[str] = None
    ) -> List[Rpm]:
        # Spool compressed bytes to disk so neither the download nor the
        # decompressed XML needs to fit in memory.
        with tempfile.TemporaryFile() as compressed:
            download_start = time.monotonic()
            LOGGER.info('Downloading primary metadata for %s', repo_name)
            async with session.get(url) as resp:
                resp.raise_for_status()
                async for chunk in resp.content.iter_chunked(1024 * 1024):
                    compressed.write(chunk)
            LOGGER.info(
                'Downloaded %s bytes of primary metadata for %s in %.1f seconds',
                compressed.tell(),
                repo_name,
                time.monotonic() - download_start,
            )
            compressed.seek(0)
            if checksum:
                await asyncio.to_thread(repodata_cache.verify_checksum, compressed, checksum)
            if url.endswith('.gz'):
                uncompressed = gzip.GzipFile(fileobj=compressed)
            elif url.endswith('.xz'):
                uncompressed = lzma.LZMAFile(compressed)
            else:
                raise IOError(f'Unknown compression for: {url}')
            with uncompressed:
                # Parsing large primary metadata is synchronous; keep the event loop
                # available to drain other repository downloads.
                parse_start = time.monotonic()
                rpms = await asyncio.to_thread(RepodataLoader._parse_primary, uncompressed)
                LOGGER.info(
                    'Parsed %s RPMs for %s in %.1f seconds', len(rpms), repo_name, time.monotonic() - parse_start
                )
                return rpms

    @staticmethod
    async def _fetch_remote_compressed(
        session: aiohttp.ClientSession, url: Optional[str], checksum: Optional[str] = None
    ):
        if not url:
            return b''
        data = io.BytesIO()
        async with session.get(url) as resp:
            resp.raise_for_status()
            data = io.BytesIO(await resp.read())
        data.seek(0)
        if checksum:
            repodata_cache.verify_checksum(data, checksum)

        if url.endswith('.gz'):
            with gzip.GzipFile(fileobj=data) as uncompressed:
                return uncompressed.read()
        elif url.endswith('.xz'):
            with lzma.open(data) as uncompressed:
                return uncompressed.read()
        else:
            raise IOError(f'Unknown compression for: {url}')

    @retry(
        retry=retry_if_exception(_is_retryable_repodata_error),
        stop=stop_after_attempt(3),
        wait=wait_fixed(5),
        reraise=True,
    )
    async def load(self, repo_name: str, repo_url: str, optional: bool = False):
        """
        Load repository metadata, retrying transient failures but not HTTP 404 responses.
        """
        if not repo_url.endswith("/"):
            repo_url += "/"
        repomd_url = parse.urljoin(repo_url, "repodata/repomd.xml")

        timeout = aiohttp.ClientTimeout(total=60 * 10)
        async with aiohttp.ClientSession(
            connector=aiohttp.TCPConnector(limit=32, force_close=True), timeout=timeout
        ) as session:
            try:
                async with session.get(repomd_url) as resp:
                    resp.raise_for_status()
                    repomd_xml = ET.fromstring(await resp.text())
            except Exception as e:
                if isinstance(e, aiohttp.ClientResponseError) and e.status == 404:
                    # Higher-level checks decide how an optional repository 404 affects their result.
                    if optional:
                        LOGGER.debug("Optional repository %s is absent (HTTP 404): %s", repo_name, repomd_url)
                    else:
                        LOGGER.warning("Failed fetching %s: %s", repomd_url, e)
                    raise

                LOGGER.warning('Failed fetching %s: %s', repomd_url, e)
                curl_cmd = ['curl', '-v', repomd_url]
                _, _, err = await cmd_gather_async(curl_cmd)
                LOGGER.info('curl command stderr: %s', err)
                raise

            primary_data_element = repomd_xml.find('repo:data[@type="primary"]', NAMESPACES)
            if primary_data_element is None:
                raise ValueError("Couldn't find primary data in repodata")
            primary_location = primary_data_element.find('repo:location', NAMESPACES)
            if primary_location is None:
                raise ValueError("Couldn't find primary location in repodata")
            primary_url = parse.urljoin(repo_url, primary_location.attrib['href'])

            modules_url = None
            modules_checksum = None
            modules_size = None
            modules_data_element = repomd_xml.find('repo:data[@type="modules"]', NAMESPACES)
            if modules_data_element is not None:
                modules_location = modules_data_element.find('repo:location', NAMESPACES)
                if modules_location is None:
                    raise ValueError("Couldn't find modules location in repodata")
                modules_url = parse.urljoin(repo_url, modules_location.attrib['href'])

                modules_checksum_element = modules_data_element.find('repo:checksum', NAMESPACES)
                if modules_checksum_element is not None:
                    modules_checksum = f"{modules_checksum_element.attrib['type']}:{modules_checksum_element.text}"

                modules_size_element = modules_data_element.find('repo:size', NAMESPACES)
                if modules_size_element is not None:
                    modules_size = int(modules_size_element.text)

            cache_dir = os.getenv('DOOZER_RPM_INDEX_DIR')
            primary_digest = repodata_cache.metadata_checksum(primary_data_element, NAMESPACES)
            module_digest = (
                repodata_cache.metadata_checksum(modules_data_element, NAMESPACES)
                if modules_data_element is not None
                else None
            )
            index_path = None
            cache_mode = os.getenv('DOOZER_RPM_INDEX_MODE', 'reuse')
            if cache_dir and primary_digest and (modules_url is None or module_digest):
                index_path = repodata_cache.cache_path(cache_dir, repo_url, primary_digest, module_digest)
                if cache_mode == 'reuse':
                    try:
                        data = await asyncio.to_thread(repodata_cache.read_index, index_path)
                        cached = Repodata(
                            repo_name,
                            [Rpm(**rpm) for rpm in data['primary_rpms']],
                            [RpmModule(**(module | {'rpms': set(module['rpms'])})) for module in data['modules']],
                            data['default_streams'],
                            modules_checksum,
                            modules_size,
                            modules_url,
                        )
                    except FileNotFoundError:
                        pass
                    except (OSError, ValueError, KeyError, TypeError) as error:
                        LOGGER.warning('Cannot read cached RPM index for %s: %s', repo_name, error)
                    else:
                        LOGGER.info('Reused parsed RPM index for %s (%d RPMs)', repo_name, len(cached.primary_rpms))
                        repodata_cache.record_revision(repo_name, repo_url, primary_digest, module_digest, reused=True)
                        return cached

            @retry(
                reraise=True,
                stop=stop_after_attempt(5),
                wait=wait_exponential(multiplier=1, min=1, max=10),
                retry=retry_if_exception_type(
                    (
                        aiohttp.ServerDisconnectedError,
                        aiohttp.ClientResponseError,
                        aiohttp.ClientPayloadError,
                        aiohttp.ClientConnectionError,
                    )
                )
                & retry_if_exception(_is_retryable_repodata_error),
                before_sleep=before_sleep_log(LOGGER, logging.WARNING),
            )
            async def fetch_metadata(fetch, url: Optional[str], *args):
                return await fetch(session, url, *args)

            primary_args = (repo_name, primary_digest) if index_path else (repo_name,)
            modules_args = (module_digest,) if index_path else ()
            primary_rpms, modules_bytes = await asyncio.gather(
                fetch_metadata(self._fetch_primary_rpms, primary_url, *primary_args),
                fetch_metadata(self._fetch_remote_compressed, modules_url, *modules_args),
            )

        yaml = YAML(typ='safe')
        repodata = Repodata.from_rpms(
            repo_name,
            primary_rpms,
            list(yaml.load_all(modules_bytes) if modules_bytes else []),
            modules_checksum=modules_checksum,
            modules_size=modules_size,
            modules_url=modules_url,
        )
        if index_path:
            try:
                await asyncio.to_thread(
                    repodata_cache.write_index,
                    index_path,
                    {
                        'primary_rpms': repodata.primary_rpms,
                        'modules': repodata.modules,
                        'default_streams': repodata.default_streams,
                    },
                )
            except OSError as error:
                LOGGER.warning('Cannot save RPM index for %s: %s', repo_name, error)
        repodata_cache.record_revision(repo_name, repo_url, primary_digest, module_digest, reused=False)
        return repodata


class OutdatedRPMFinder:
    def __init__(self, reuse_candidates: bool = False):
        self._reuse_candidates = reuse_candidates
        self._stable_artifact_order = bool(os.getenv('DOOZER_RPM_INDEX_DIR'))
        self._candidate_indexes = OrderedDict()

    # Regex to detect a versioned-variant suffix on a package name.
    #
    # Matches real version suffixes like:
    #   bind  -> bind9.18       suffix "9.18"      (digit-start, no alpha after digit run)
    #   python -> python3.11    suffix "3.11"
    #   skopeo -> skopeo-2      suffix "-2"        (separator + digits)
    #   nodejs -> nodejs18      suffix "18"
    #
    # Rejects functional name components like:
    #   kernel -> kernel-64k-core   suffix "-64k-core"  (digit "6" immediately followed by alpha "k")
    #   kernel -> kernel-rt-core    suffix "-rt-core"   (no digit at all after separator)
    #
    # Pattern: optional separator [-._], then one or more digits NOT immediately
    # followed by any alphanumeric character.  The negative lookahead includes
    # digits to prevent backtracking: without it, \d+ would match just "6" from
    # "64k" and pass the alpha-only lookahead because "4" is not alphabetic.
    _VERSIONED_VARIANT_RE = re.compile(r"^[-._]?\d+(?![a-zA-Z0-9])")

    @staticmethod
    def _has_incompatible_dependencies(candidate_rpm: Rpm, installed_rpms: Dict[str, Dict]) -> bool:
        """
        Check if a candidate RPM has dependencies that conflict with currently installed packages.

        This detects cases where upgrading would require replacing installed packages with
        incompatible alternatives. For example:
        - Installed: bind9.18
        - Candidate requires: bind (which conflicts with bind9.18)

        Args:
            candidate_rpm: The newer RPM being considered
            installed_rpms: Dict of currently installed RPMs (name => rpm_dict)

        Returns:
            True if the candidate has incompatible dependencies, False otherwise
        """
        if not candidate_rpm.requires:
            return False

        # Extract base package names from candidate requirements
        # Filter out non-package requirements (capabilities, files, etc.)
        candidate_pkg_requires = set()
        for req in candidate_rpm.requires:
            # Skip requirements that are:
            # - file paths (start with /)
            # - capabilities/provides (contain parentheses or special chars)
            # - rpmlib dependencies
            if req.startswith('/') or '(' in req or req.startswith('rpmlib'):
                continue
            candidate_pkg_requires.add(req)

        # Check if any required package conflicts with installed packages
        for required_pkg in candidate_pkg_requires:
            # First check if the requirement is exactly satisfied
            if required_pkg in installed_rpms:
                continue  # Requirement satisfied, no conflict

            # Check for versioned package conflicts (e.g., bind vs bind9.18)
            # Pattern: required package is base name, but we have a versioned variant installed
            for installed_name in installed_rpms.keys():
                # Skip exact matches (already handled above)
                if installed_name == required_pkg:
                    continue

                # Check if installed package is a versioned variant of the required package
                # E.g., required="bind", installed="bind9.18"
                if installed_name.startswith(required_pkg) and len(installed_name) > len(required_pkg):
                    suffix = installed_name[len(required_pkg) :]
                    if OutdatedRPMFinder._VERSIONED_VARIANT_RE.match(suffix):
                        return True

                # Also check the reverse: required package is versioned, but base is installed
                # E.g., required="bind9.18", installed="bind"
                if required_pkg.startswith(installed_name) and len(required_pkg) > len(installed_name):
                    suffix = required_pkg[len(installed_name) :]
                    if OutdatedRPMFinder._VERSIONED_VARIANT_RE.match(suffix):
                        return True

        return False

    @staticmethod
    def _find_candidate_modular_rpms(all_modules, enabled_streams, stable_artifact_order=False):
        """Finds all candidate modular rpms in enabled module streams"""
        # Find the latest module versions for each enabled streams
        latest_modules: Dict[
            str, Dict[str, Tuple[str, RpmModule]]
        ] = {}  # module_stream => context => (repo_name, RpmModule)
        for module_stream, allowed_contexts in enabled_streams.items():
            module_versions = sorted(
                all_modules[module_stream].keys(), reverse=True
            )  # module versions are sorted from newest to oldest
            latest_modules[module_stream] = {}
            for version in module_versions:
                for update_repo, update_module in all_modules[module_stream][version]:
                    if update_module.context not in allowed_contexts:
                        continue  # This module has a different "context"; ignoring
                    if update_module.context in latest_modules[module_stream]:
                        continue  # a newer version has been found
                    latest_modules[module_stream][update_module.context] = (update_repo, update_module)
        # Finally populate candidate_modular_rpms
        candidate_modular_rpms: Dict[str, Tuple[str, Rpm]] = {}  # package_name => (repo_name, rpm)
        for _, context_modules in latest_modules.items():
            for _, repo_module in context_modules.items():
                repo, module = repo_module
                artifacts = sorted(module.rpms) if stable_artifact_order else module.rpms
                for nevra in artifacts:
                    rpm = Rpm.from_nevra(nevra)
                    _, candidate = candidate_modular_rpms.get(rpm.name, (None, None))
                    if not candidate or rpm.compare(candidate) > 0:
                        candidate_modular_rpms[rpm.name] = (repo, rpm)
        return candidate_modular_rpms

    @staticmethod
    def _find_candidate_non_modular_rpms(all_non_modular_rpms):
        """Finds all candidate non-modular rpms.
        For each non-modular rpm, if there is another candidate modular rpm with the same package name,
        the non-modular rpm will be exempt.
        """
        candidate_non_modular_rpms: Dict[str, Tuple[str, Rpm]] = {}  # package_name => (repo_name, rpm)
        for nevra, (repo, rpm) in all_non_modular_rpms.items():
            _, candidate = candidate_non_modular_rpms.get(rpm.name, (None, None))
            if not candidate or rpm.compare(candidate) > 0:
                candidate_non_modular_rpms[rpm.name] = (repo, rpm)
        return candidate_non_modular_rpms

    def _build_candidate_index(self, repodatas):
        all_modules: Dict[
            str, Dict[int, List[Tuple[str, RpmModule]]]
        ] = {}  # module_name_stream => version => [(repo_name, module_object)]
        all_modular_rpms: Dict[
            str, Dict[str, Dict[str, RpmModule]]
        ] = {}  # rpm_nvera => repo_name => module_nsvca => module_object
        for repodata in repodatas:
            for module in repodata.modules:
                all_modules.setdefault(module.name_stream, {}).setdefault(module.version, []).append(
                    (repodata.name, module)
                )
                for nevra in module.rpms:
                    all_modular_rpms.setdefault(nevra, {}).setdefault(repodata.name, {})[module.nsvca] = module

        all_non_modular_rpms = {}
        for repodata in repodatas:
            for rpm in repodata.primary_rpms:
                if rpm.nevra not in all_modular_rpms:
                    all_non_modular_rpms[rpm.nevra] = (repodata.name, rpm)

        return all_modules, all_modular_rpms, self._find_candidate_non_modular_rpms(all_non_modular_rpms)

    def _candidate_index(self, repodatas):
        if not self._reuse_candidates:
            return self._build_candidate_index(repodatas)
        # Preserve repo precedence for equal NEVRAs. The retained references keep
        # object IDs unique for the lifetime of the index entry.
        key = tuple(map(id, repodatas))
        if key not in self._candidate_indexes:
            self._candidate_indexes[key] = (tuple(repodatas), self._build_candidate_index(repodatas))
            if len(self._candidate_indexes) > 32:
                self._candidate_indexes.popitem(last=False)
        self._candidate_indexes.move_to_end(key)
        return self._candidate_indexes[key][1]

    def find_non_latest_rpms(
        self, rpms_to_check: List[Dict], repodatas: List[Repodata], logger: Optional[Logger] = None
    ) -> List[Tuple[str, str, str]]:
        """Return (installed RPM, latest RPM, repo name) for outdated packages."""
        logger = logger or logutil.get_logger(__name__)
        archive_rpms = {rpm['name']: rpm for rpm in rpms_to_check}

        # Infer enabled module streams from the RPMs actually installed in the image.
        logger.info("Determining which module streams are enabled")
        all_modules, all_modular_rpms, candidate_non_modular_rpms = self._candidate_index(repodatas)

        # Populate a dict to hold enabled module streams
        enabled_streams: Dict[str, Set[str]] = {}  # module_stream => {context}
        for name, archive_rpm in archive_rpms.items():
            rpm = Rpm.from_dict(archive_rpm)
            if rpm.nevra in all_modular_rpms:
                for repo_name, modules in all_modular_rpms[rpm.nevra].items():
                    for _, module in modules.items():
                        enabled_streams.setdefault(module.name_stream, set()).add(module.context)

        # Populate candidate_modular_rpms, which will hold visible modular rpms that are latest among all configured repos
        candidate_modular_rpms: Dict[str, Tuple[str, Rpm]] = {}  # package_name => (repo_name, rpm)
        if not enabled_streams:
            logger.info("Looks like no module streams are enabled")
        else:
            candidate_modular_rpms = self._find_candidate_modular_rpms(
                all_modules, enabled_streams, stable_artifact_order=self._stable_artifact_order
            )

        # Compare archive rpms to all candidate rpms
        results: List[Tuple[str, str, str]] = []
        for name, archive_rpm_dict in archive_rpms.items():
            archive_rpm = Rpm.from_dict(archive_rpm_dict)
            repo, candidate_rpm = None, None
            if archive_rpm.nevra in all_modular_rpms:  # Archive rpm is a modular rpm
                repo, candidate_rpm = candidate_modular_rpms.get(name, (None, None))
            else:  # Archive rpm is a non-modular rpm
                repo, candidate_rpm = candidate_non_modular_rpms.get(name, (None, None))
            if not repo or not candidate_rpm:
                continue  # Archive rpm is not available in any configured repos
            if archive_rpm.compare(candidate_rpm) < 0:  # Archive rpm is older than candidate rpm
                # Check if the newer version has incompatible dependencies
                if self._has_incompatible_dependencies(candidate_rpm, archive_rpms):
                    logger.info(
                        "Skipping outdated RPM %s -> %s: newer version has incompatible dependencies",
                        archive_rpm.nevra,
                        candidate_rpm.nevra,
                    )
                    continue
                results.append((archive_rpm.nevra, candidate_rpm.nevra, repo))
        return results
