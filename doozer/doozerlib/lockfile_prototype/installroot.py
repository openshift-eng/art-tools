"""
Build separate package-extraction views for Dockerfile installation roots.

These views are solver inputs only; the Dockerfile used to build the image
is unchanged. Keep shell conditions and assignments so the upstream extractor
continues to handle architecture-specific and variable package lists.
"""

import json
import shlex
from dataclasses import dataclass
from io import StringIO
from posixpath import normpath

import bashlex
from dockerfile_parse import DockerfileParser

from doozerlib.lockfile_prototype.dockerfile_transforms import (
    _append_command_nodes,
    _strip_run_options,
)

_OPERATIONS = {
    "install",
    "group",
    "groupinstall",
    "update",
    "upgrade",
    "reinstall",
    "remove",
    "erase",
    "distro-sync",
    "module",
    "builddep",
    "downgrade",
    "swap",
    "autoremove",
}

# General DNF options that consume the following argument. Keep option values
# out of subcommand detection, even when a repo or exclude is named "install".
# https://github.com/rpm-software-management/dnf/blob/4.14.0/dnf/cli/option_parser.py
_VALUE_OPTIONS = {
    "-c",
    "-d",
    "-e",
    "-R",
    "-x",
    "--config",
    "--installroot",
    "--enableplugin",
    "--disableplugin",
    "--releasever",
    "--setopt",
    "--randomwait",
    "--debuglevel",
    "--errorlevel",
    "--rpmverbosity",
    "--enablerepo",
    "--disablerepo",
    "--repo",
    "--repoid",
    "--exclude",
    "--excludepkgs",
    "--disableexcludes",
    "--disableexcludepkgs",
    "--repofrompath",
    "--color",
    "--destdir",
    "--downloaddir",
    "--comment",
    "--advisory",
    "--advisories",
    "--bz",
    "--bzs",
    "--cve",
    "--cves",
    "--sec-severity",
    "--secseverity",
    "--forcearch",
}


def _command_operation(words: list) -> str | None:
    """
    Read the first positional argument after consuming global option values.
    """
    arguments = iter(word.word for word in words)
    for argument in arguments:
        if argument == "--":
            operation = next(arguments, None)
            return operation if operation in _OPERATIONS else None
        if not argument.startswith("-"):
            return argument if argument in _OPERATIONS else None
        if argument.startswith("--"):
            takes_value = argument in _VALUE_OPTIONS
        else:
            # A value-taking short option consumes the rest of its cluster,
            # or the next argument when it is the last option in the cluster.
            takes_value = False
            for index, option in enumerate(argument[1:], 1):
                if f"-{option}" in _VALUE_OPTIONS:
                    takes_value = index == len(argument) - 1
                    break
        if takes_value and next(arguments, None) is None:
            raise ValueError(f"Missing {argument} argument")
    return None


@dataclass
class InstallrootView:
    """
    A Dockerfile extraction view and the stages that operate on its root.
    """

    content: str
    stages: set[int]


def _command_root(words: list) -> str:
    """
    Read an installroot from parsed words, including quoted paths with spaces.
    """
    root = "/"
    for index, word in enumerate(words):
        if word.word.startswith("--installroot="):
            root = word.word.split("=", 1)[1]
            break
        if word.word == "--installroot":
            if index + 1 == len(words) or words[index + 1].word.startswith("-"):
                raise ValueError("Missing --installroot argument")
            root = words[index + 1].word
            break
    if not root.startswith("/") or any(token in root for token in ("$", "`")):
        raise ValueError(f"Cannot partition unresolved installation root: {root!r}")
    return normpath("/" + root.lstrip("/"))


def split_installroot_views(
    entries: list[dict],
    skipped_stages: set[int] | None = None,
) -> dict[str, InstallrootView]:
    """
    Separate direct package-manager operations by their installation root.

    Return an empty mapping when no alternate root is used. Unsupported
    installroot shell syntax raises instead of resolving against the wrong
    RPM database. Alternate-root reinstalls require a populated RPM database
    and cannot use the bare solver. Keep conditions and assignments in every
    view. External shell-script calls belong to the normal root, like other
    normal installs.
    """
    if not any(entry["instruction"] == "RUN" and "--installroot" in entry["value"] for entry in entries):
        return {}
    runs: dict[int, tuple[str, str, list[tuple[int, int, str | None, bool]]]] = {}
    root_stages: dict[str, set[int]] = {}
    stage = -1
    for index, entry in enumerate(entries):
        if entry["instruction"] == "FROM":
            stage += 1
        if entry["instruction"] != "RUN" or stage < 0 or stage in (skipped_stages or ()):
            continue
        value = entry["value"]
        offset, body = _strip_run_options(value)
        if body.lstrip().startswith("["):
            try:
                arguments = json.loads(body)
            except ValueError:
                # Shell tests also start with '['; let bashlex parse them.
                pass
            else:
                if not isinstance(arguments, list) or not all(isinstance(arg, str) for arg in arguments):
                    raise ValueError(f"Cannot partition invalid exec-form RUN in stage {stage}: {value}")
                body = shlex.join(arguments)
        try:
            nodes = bashlex.parse(body, strictmode=False)
        except (bashlex.errors.ParsingError, NotImplementedError):
            if "--installroot" in value:
                raise ValueError(f"Cannot partition installroot RUN in stage {stage}: {value}")
            runs[index] = (value[:offset], body, [(0, len(body), None, False)])
            continue

        commands: list = []
        for node in nodes:
            _append_command_nodes(node, commands)
        replacements = []
        for command in commands:
            words = [part for part in command.parts if part.kind == "word"]
            preserve = True
            root = None
            if words and words[0].word.rsplit("/", 1)[-1] in {"dnf", "yum", "microdnf"}:
                operation = _command_operation(words[1:])
                if operation is not None:
                    root = _command_root(words[1:])
                    # The bare solver silently skips reinstalls against its
                    # empty RPMDB; the builder's RPMDB cannot stand in for it.
                    if root != "/" and operation == "reinstall":
                        raise ValueError(
                            f"Cannot resolve alternate-root reinstall in stage {stage} for root {root!r}: "
                            f"a populated RPM database is required: {body[command.pos[0] : command.pos[1]]}"
                        )
                    root_stages.setdefault(root, set()).add(stage)
            elif (
                words
                and words[0].word.rsplit("/", 1)[-1] in {"env", "sudo", "command", "nice", "timeout"}
                and any(word.word.startswith("--installroot") for word in words)
            ):
                raise ValueError(f"Cannot partition wrapped installroot command in stage {stage}: {value}")
            elif words and (
                words[0].word.endswith(".sh")
                or (
                    words[0].word.rsplit("/", 1)[-1] in {"bash", "sh", "source", "."}
                    and any(word.word.endswith(".sh") for word in words[1:])
                )
            ):
                root = "/"
                root_stages.setdefault(root, set()).add(stage)
            if root is not None:
                preserve = False
            replacements.append((*command.pos, root, preserve))
        runs[index] = (value[:offset], body, replacements)

    if not root_stages.keys() - {"/"}:
        return {}

    views = {}
    for root in {"/": set(), **root_stages}:
        contents = []
        for index, entry in enumerate(entries):
            if index not in runs:
                contents.append(entry["content"])
                continue
            prefix, body, commands = runs[index]
            for start, end, command_root, preserve in sorted(commands, reverse=True):
                if command_root == root or preserve or (root == "/" and command_root is None):
                    continue
                body = body[:start] + ":" + body[end:]
            contents.append(f"RUN {prefix}{body}\n")
        views[root] = InstallrootView("".join(contents), root_stages.get(root, set()))
    return views


def parse_view(view: InstallrootView) -> list[dict]:
    """
    Parse a solver view without writing a Dockerfile into the current directory.
    """
    return DockerfileParser(fileobj=StringIO(view.content)).structure
