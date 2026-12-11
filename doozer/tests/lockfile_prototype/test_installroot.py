"""
Regression tests for independent installation-root extraction contexts.
"""

from io import StringIO

import bashlex
import pytest
from dockerfile_parse import DockerfileParser
from doozerlib.lockfile_prototype.installroot import parse_view, split_installroot_views


def _views(content: str):
    """
    Partition a Dockerfile without creating files in the working directory.
    """
    return split_installroot_views(DockerfileParser(fileobj=StringIO(content)).structure)


def test_collector_roots_preserve_stage_layout_and_source_mapping():
    content = (
        "FROM ubi AS install\n"
        "COPY --from=micro / /mnt/rootfs\n"
        "RUN dnf install --installroot=/mnt/rootfs --releasever=9 -y systemd && dnf clean all\n"
        "RUN dnf install -y crypto-policies-scripts && update-crypto-policies --set DEFAULT:PQ\n"
        "FROM micro\nCOPY --from=install /mnt/rootfs/ /\n"
    )
    views = _views(content)
    assert set(views) == {"/", "/mnt/rootfs"}
    assert views["/"].stages == {0}
    assert views["/mnt/rootfs"].stages == {0}
    assert "systemd" not in views["/"].content
    assert "crypto-policies-scripts" in views["/"].content
    assert "systemd" in views["/mnt/rootfs"].content
    assert "crypto-policies-scripts" not in views["/mnt/rootfs"].content
    for view in views.values():
        assert view.content.count("FROM ") == 2
        assert "COPY --from=micro / /mnt/rootfs" in view.content
        assert "COPY --from=install /mnt/rootfs/ /" in view.content


def test_preserves_conditions_assignments_and_separates_multiple_roots():
    views = _views(
        "ARG BASE=ubi\nFROM $BASE\nENV PKG=common\n"
        "RUN ROOT_PKGS='systemd libfoo'; if [ $(uname -m) = x86_64 ]; then "
        "dnf --installroot /one install $ROOT_PKGS arch-only; "
        "else dnf --installroot=/two install $PKG; fi || dnf install fallback\n"
    )
    assert set(views) == {"/", "/one", "/two"}
    for view in views.values():
        assert "ARG BASE=ubi" in view.content
        assert "ENV PKG=common" in view.content
        run = next(entry["value"] for entry in parse_view(view) if entry["instruction"] == "RUN")
        bashlex.parse(run)
        assert "ROOT_PKGS='systemd libfoo'" in run
        assert "if [" in run
    assert "arch-only" in views["/one"].content
    assert "--installroot=/two" not in views["/one"].content
    assert "fallback" not in views["/one"].content
    assert "--installroot /one" not in views["/two"].content
    assert "dnf install fallback" in views["/"].content


@pytest.mark.parametrize(
    "command",
    [
        "dnf --installroot='/mnt/rootfs' install systemd",
        'dnf install --installroot="/mnt/rootfs" systemd',
        "LANG=C /usr/bin/dnf --installroot /mnt/rootfs install systemd",
        '["dnf", "--installroot=/mnt/rootfs", "install", "systemd"]',
    ],
)
def test_supports_quoted_flags_assignments_absolute_commands_and_exec_form(command):
    views = _views(f"FROM base\nRUN {command}\n")
    assert views["/mnt/rootfs"].stages == {0}
    assert "systemd" not in views["/"].content
    assert "systemd" in views["/mnt/rootfs"].content


def test_scripts_remain_in_normal_root_and_cat_expressions_stay_with_their_install():
    views = _views(
        "FROM base\nCOPY packages.txt /tmp/packages\n"
        "RUN ./install-host.sh && dnf --installroot=/rootfs install $(cat /tmp/packages)\n"
    )
    assert "./install-host.sh" in views["/"].content
    assert "$(cat /tmp/packages)" not in views["/"].content
    assert "./install-host.sh" not in views["/rootfs"].content
    assert "$(cat /tmp/packages)" in views["/rootfs"].content


@pytest.mark.parametrize(
    "command",
    [
        'echo "dnf --installroot=/rootfs install quoted-text"',
        "dnf install normal-package",
        "dnf --installroot=/ install normal-package",
    ],
)
def test_does_not_partition_normal_installs_or_quoted_text(command):
    assert not _views(f"FROM base\nRUN {command}\n")


def test_rejects_unsupported_wrapped_installroot_instead_of_using_builder_rpmdb():
    with pytest.raises(ValueError, match="wrapped installroot"):
        _views("FROM base\nRUN env dnf --installroot=/rootfs install systemd\n")


def test_quoted_root_paths_with_spaces_are_not_resolved_against_the_builder():
    views = _views('FROM base\nRUN dnf --installroot="/mnt/root fs" install systemd\n')
    assert views["/mnt/root fs"].stages == {0}
    assert "systemd" not in views["/"].content


def test_explicit_no_rpms_stages_do_not_require_shell_partitioning():
    entries = DockerfileParser(
        fileobj=StringIO("FROM base\nRUN env dnf --installroot=/rootfs install ignored\nFROM final\n")
    ).structure
    assert not split_installroot_views(entries, {0})


def test_same_directory_name_is_independent_across_stages():
    views = _views(
        "FROM base AS one\nRUN dnf --installroot=/rootfs install first\n"
        "FROM base AS two\nRUN dnf --installroot=/rootfs install second\n"
    )
    assert views["/rootfs"].stages == {0, 1}
    stages = []
    for entry in parse_view(views["/rootfs"]):
        if entry["instruction"] == "FROM":
            stages.append([])
        elif entry["instruction"] == "RUN":
            stages[-1].append(entry["value"])
    assert "first" in stages[0][0] and "second" not in stages[0][0]
    assert "second" in stages[1][0] and "first" not in stages[1][0]


@pytest.mark.parametrize(
    "command",
    [
        "[ -d /mnt/rootfs ] && dnf --installroot=/mnt/rootfs install systemd",
        "[ ! -e /mnt/rootfs ] || dnf --installroot=/mnt/rootfs install systemd",
    ],
)
def test_leading_shell_tests_are_not_mistaken_for_json_runs(command):
    views = _views(f"FROM base\nRUN {command}\n")
    assert "systemd" in views["/mnt/rootfs"].content
    assert "systemd" not in views["/"].content


@pytest.mark.parametrize("root", ["$ROOT", "${ROOT:-/}", "/mnt/$ROOT", "`pwd`", "relative"])
def test_rejects_unresolved_or_nonabsolute_roots(root):
    with pytest.raises(ValueError, match="unresolved installation root"):
        _views(f'FROM base\nRUN dnf --installroot="{root}" install systemd\n')


@pytest.mark.parametrize("wrapper", ["/usr/bin/env", "nice", "/usr/bin/nice", "timeout 10"])
def test_rejects_wrappers_with_absolute_paths(wrapper):
    with pytest.raises(ValueError, match="wrapped installroot"):
        _views(f"FROM base\nRUN {wrapper} dnf --installroot=/mnt/rootfs install systemd\n")


@pytest.mark.parametrize(
    "command",
    [
        "dnf --installroot=/rootfs reinstall systemd",
        "dnf -x install --installroot=/rootfs reinstall systemd",
        "dnf --exclude install --installroot=/rootfs reinstall systemd",
        "dnf --exclude=install --installroot=/rootfs reinstall systemd",
        "dnf -yx install --installroot=/rootfs reinstall systemd",
        "dnf -xinstall --installroot=/rootfs reinstall systemd",
        "dnf --comment install --installroot=/rootfs reinstall systemd",
        "dnf --enablerepo install --installroot=/rootfs reinstall systemd",
        "dnf --installroot=/rootfs -- reinstall systemd",
        "yum -y reinstall --installroot /rootfs systemd",
        "LANG=C /usr/bin/dnf --installroot='/root fs' -y reinstall systemd",
        '["microdnf", "--installroot=/rootfs", "reinstall", "systemd"]',
    ],
)
def test_rejects_alternate_root_reinstalls_without_a_populated_rpmdb(command):
    with pytest.raises(ValueError, match="Cannot resolve alternate-root reinstall in stage 0") as error:
        _views(f"FROM base\nRUN {command}\n")
    assert "systemd" in str(error.value)
    assert "RPM database" in str(error.value)


@pytest.mark.parametrize("root_option", ["", "--installroot=/", "--installroot=/root/.."])
def test_normal_root_reinstalls_keep_image_context_when_other_roots_exist(root_option):
    command = f"dnf {root_option} reinstall systemd"
    views = _views(f"FROM base\nRUN {command}\nRUN dnf --installroot=/rootfs install jq\n")
    assert command in views["/"].content
    assert "reinstall" not in views["/rootfs"].content


def test_alternate_root_install_can_have_a_package_named_reinstall():
    views = _views("FROM base\nRUN dnf --installroot=/rootfs install reinstall\n")
    assert "install reinstall" in views["/rootfs"].content


@pytest.mark.parametrize(
    "options",
    [
        "-x reinstall",
        "--exclude reinstall",
        "--excludepkgs reinstall",
        "--exclude=reinstall",
        "-xreinstall",
        "-yx reinstall",
        "-yqxreinstall",
        "--comment reinstall",
        "--enablerepo reinstall",
        "-c reinstall",
        "--config reinstall",
        "--disableplugin reinstall",
        "--setopt exclude=reinstall",
    ],
)
def test_installroot_subcommand_skips_option_values(options):
    command = f"dnf {options} --installroot=/rootfs install systemd"
    views = _views(f"FROM base\nRUN {command}\n")
    assert command in views["/rootfs"].content
    assert "systemd" not in views["/"].content


def test_group_install_keeps_its_alternate_root_view():
    views = _views('FROM base\nRUN dnf --installroot=/rootfs group install "Development Tools"\n')
    assert 'group install "Development Tools"' in views["/rootfs"].content
    assert "Development Tools" not in views["/"].content
