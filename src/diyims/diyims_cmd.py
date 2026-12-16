"""This is the command line interface driver.

It provides CLI access to each of the applications functions

It is part of an installable package so does not
need the if __name__ == "__main__":.

"""

import os
from time import sleep
from typing import Annotated, Optional

import typer

from diyims import beacon_cli, install_cli
from diyims.clean_up import clean_up
from diyims.general_utils import shutdown_cmd
from diyims.ipfs_utils import force_purge
from diyims.proto_publish import (
    cli_file_add,
    publish_config_table,
)
from diyims.provider_capture import provider_capture_main
from diyims.queue_server import queue_main
from diyims.scheduler import scheduler_main
from diyims.temp import complete_publish_config_table, install_files, load_config
from diyims.wantlist_capture_submit import wantlist_capture_submit_main

# from diyims.test import test

# TODO: add bump ipfs version command ?


app = typer.Typer(
no_args_is_help=True, help="Base command for the DIY Independent Media Services."
)
# app.add_typer(database_cli.app, name="database")
# app.add_typer(configuration_cli.app, name="config")
app.add_typer(install_cli.app, name="install-utils")
app.add_typer(beacon_cli.app, name="beacon-utils")


@app.command()
def publish_file(
    file_path: Annotated[
        str,
        typer.Option(
            help="Add file.",
            show_default=False,
            rich_help_panel="Execution Options",
        ),
    ],
):
    #os.environ["DIYIMS_ROAMING"] = str(roaming)
    cli_file_add("cmd", file_path)


@app.command()
def install_config_file(
    
):
    load_config()

@app.command()
def refresh_files(
    
):
    install_files()


@app.command()
def publish_config_file(
    
):
    publish_config_table("cmd")

@app.command()
def complete_publish_config_file(
    
):
    complete_publish_config_table("cmd")

@app.command()
def danger(
    roaming: Annotated[
        Optional[str],  # noqa: UP045
        typer.Option(
            help="Set alternate Roaming value.",
            show_default=False,
            rich_help_panel="Execution Options",
        ),
    ] = "Roaming",
):
    os.environ["DIYIMS_ROAMING"] = str(roaming)
    force_purge("cmd")


@app.command()
def shutdown(
    roaming: Annotated[
        Optional[str],  # noqa: UP045
        typer.Option(
            help="Set alternate Roaming value.",
            show_default=False,
            rich_help_panel="Execution Options",
        ),
    ] = "Roaming",
):
    os.environ["DIYIMS_ROAMING"] = str(roaming)
    shutdown_cmd("cmd")


@app.command()
def shutdown_dev(
    roaming: Annotated[
        Optional[str],  # noqa: UP045
        typer.Option(
            help="Set alternate Roaming value.",
            show_default=False,
            rich_help_panel="Execution Options",
        ),
    ] = "RoamingDev",
):
    os.environ["DIYIMS_ROAMING"] = str(roaming)
    shutdown_cmd("cmd-dev")

    # @app.command()
    # def refresh_name():
    #    refresh_network_name("cmd")

    # @app.command()
    # def ipfs_purge():
    """
    ipfs purge for test cid.

    """


#    purge("cmd")


@app.command()
def capture_providers():
    provider_capture_main("cmd", "PLW")


@app.command()
def capture_swarm_peers():
    provider_capture_main("cmd", "SP")


@app.command()
def capture_bitswap_peers():
    provider_capture_main("cmd", "BP")


@app.command()
def run_scheduler(
    roaming: Annotated[
        Optional[str],  # noqa: UP045
        typer.Option(
            help="Set alternate Roaming value.",
            show_default=False,
            rich_help_panel="Execution Options",
        ),
    ] = "Roaming",
):
    os.environ["DIYIMS_ROAMING"] = str(roaming)

    scheduler_main("cmd", roaming)


@app.command()
def run_clean_up(
    roaming: Annotated[
        Optional[str],  # noqa: UP045
        typer.Option(
            help="Set alternate Roaming value.",
            show_default=False,
            rich_help_panel="Execution Options",
        ),
    ] = "Roaming",
):
    os.environ["DIYIMS_ROAMING"] = str(roaming)

    clean_up("cmd", roaming)


@app.command()
def run_queue_server():
    queue_main("cmd")


@app.command()
def wantlist_capture(
    peer_type: Annotated[
        Optional[str], typer.Option(help="Peer Type", rich_help_panel="Peer Type")  # noqa: UP045
    ] = "PP",
):
    wantlist_capture_submit_main("cmd", peer_type)


@app.command()
def run_test(
    roaming: Annotated[
        Optional[str],  # noqa: UP045
        typer.Option(
            help="Set alternate Roaming value.",
            show_default=False,
            rich_help_panel="Execution Options",
        ),
    ] = "Roaming",
):
    os.environ["DIYIMS_ROAMING"] = str(roaming)

    sleep(300)

if __name__ == "__main__":
    app()