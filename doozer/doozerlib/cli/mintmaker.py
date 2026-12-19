import os
from types import SimpleNamespace
from typing import Optional

import click
from artcommonlib.constants import KONFLUX_DEFAULT_NAMESPACE

from doozerlib.backend.konflux_client import KonfluxClient
from doozerlib.backend.mintmaker import sync_group_mintmaker
from doozerlib.cli import cli, click_coroutine, pass_runtime
from doozerlib.runtime import Runtime


@cli.command("mintmaker:sync", short_help="Reconcile MintMaker components for the group.")
@click.option(
    "--konflux-kubeconfig",
    metavar="PATH",
    help="Path to the kubeconfig file to use for Konflux cluster connections.",
)
@click.option(
    "--konflux-context",
    metavar="CONTEXT",
    help="The name of the kubeconfig context to use for Konflux cluster connections.",
)
@click.option(
    "--konflux-namespace",
    metavar="NAMESPACE",
    default=KONFLUX_DEFAULT_NAMESPACE,
    help="The namespace to use for Konflux cluster connections.",
)
@click.option("--dry-run", default=False, is_flag=True, help="Log Konflux changes without applying them.")
@pass_runtime
@click_coroutine
async def mintmaker_sync(
    runtime: Runtime,
    konflux_kubeconfig: Optional[str],
    konflux_context: Optional[str],
    konflux_namespace: str,
    dry_run: bool,
):
    """Create, update, and delete MintMaker Components for every image in the group.

    ``--images`` and ``--exclude`` do not limit this command. A removed image
    config is reconciled only when the full group is considered.
    """
    runtime.initialize(config_only=True)
    if not konflux_kubeconfig:
        konflux_kubeconfig = os.environ.get("KONFLUX_SA_KUBECONFIG")
    client = KonfluxClient.from_kubeconfig(
        default_namespace=konflux_namespace,
        config_file=konflux_kubeconfig,
        context=konflux_context,
        dry_run=dry_run,
    )
    await sync_group_mintmaker(client, SimpleNamespace(runtime=runtime), runtime.group)
