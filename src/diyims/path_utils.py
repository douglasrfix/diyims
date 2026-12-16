"""
This module provides the knowledge to navigate the installation paths used by
the various supported platforms.

The primary challenge to the developer is the lack of real standards. Most of
traditional placement of files is based upon historical conventions and
practices established early in the history of the platform and even the
computing industry itself.

These standards were not intended for single user machines with no
administrative support. With this in mind, and through the luck of the search
engine draw, I have modeled my placement based upon a go implementation of the
XDG specification. (https://pkg.go.dev/github.com/adrg/xdg)

Given the lack of a convenient method of detecting the version of windows,
the choice between %AppData% and %LocalAppData% was in favor %AppData% for
legacy versions support.

All of the files are placed in user spaces to minimize permission issues.
"""

import configparser
import os
from pathlib import Path

from diyims.error_classes import ApplicationNotInstalledError
from diyims.platform_utils import test_os_platform


def get_install_template_dict():
    os_platform = test_os_platform()

    if os_platform.startswith("win32"):
        install_template_dict = get_win32_template_dict()

    elif os_platform.startswith("linux"):
        install_template_dict = get_linux_template_dict()

    return install_template_dict


def get_path_dict():
    install_dict = get_install_template_dict()

    config_file = Path().joinpath(install_dict["config_path"], "diyims.ini")
    parser = configparser.ConfigParser()

    try:
        with open(config_file, "r") as configfile:
            parser.read_file(configfile)

    except FileNotFoundError:
        raise ApplicationNotInstalledError(" ")

    path_dict = {}
    path_dict["path_type"] = parser["Paths"]["path_type"]
    path_dict["config_path"] = Path(parser["Paths"]["config_path"])
    path_dict["config_file"] = Path(parser["Files"]["config_file"])
    path_dict["db_path"] = Path(parser["Paths"]["db_path"])
    path_dict["db_file"] = Path(parser["Files"]["db_file"])
    path_dict["log_path"] = Path(parser["Paths"]["log_path"])
    path_dict["header_path"] = Path(parser["Paths"]["header_path"])
    path_dict["header_file"] = Path(parser["Files"]["header_file"])
    path_dict["peer_path"] = Path(parser["Paths"]["peer_path"])
    path_dict["peer_file"] = Path(parser["Files"]["peer_file"])
    path_dict["want_item_path"] = Path(parser["Paths"]["want_item_path"])
    path_dict["want_item_file"] = Path(parser["Files"]["want_item_file"])
    path_dict["sign_path"] = Path(parser["Paths"]["sign_path"])
    path_dict["sign_file"] = Path(parser["Files"]["sign_file"])
    path_dict["update_path"] = Path(parser["Paths"]["update_path"])
    path_dict["dist_path"] = Path(parser["Paths"]["dist_path"])
    path_dict["generic_path"] = Path(parser["Paths"]["generic_path"])
    path_dict["temp_path"] = Path(parser["Paths"]["temp_path"])
    path_dict["temp_file"] = Path(parser["Files"]["temp_file"])
    path_dict["home_path"] = Path(parser["Paths"]["home_path"])
    return path_dict


def get_linux_template_dict():
    try:
        xdg_home = Path(os.environ["OVERRIDE_HOME"])

    except KeyError:
        xdg_home = Path.home()

    xdg_data_home = Path(xdg_home).joinpath(
        "local", "diyims", "share"
    )  # removed . to ease debugging
    xdg_config_home = Path(xdg_home).joinpath("config", "diyims")
    xdg_cache_home = Path(xdg_home).joinpath("cache", "diyims")
    xdg_state_home = Path(xdg_home).joinpath("local", "diyims", "state")
    update_home = Path(xdg_home).joinpath("local", "diyims", "update")
    dist_home = Path(xdg_home).joinpath("local", "diyims", "dist")
    generic_home = Path(xdg_home).joinpath("local", "diyims", "generic")
    temp_home = Path(xdg_home).joinpath("local", "diyims", "temp")

    template_path_dict = {}
    template_path_dict["path_type"] = "linux"
    template_path_dict["config_path"] = xdg_config_home
    template_path_dict["db_path"] = xdg_data_home
    template_path_dict["log_path"] = xdg_state_home
    template_path_dict["header_path"] = xdg_cache_home
    template_path_dict["peer_path"] = xdg_cache_home
    template_path_dict["want_item_path"] = xdg_cache_home
    template_path_dict["sign_path"] = xdg_cache_home
    template_path_dict["update_path"] = update_home
    template_path_dict["dist_path"] = dist_home
    template_path_dict["generic_path"] = generic_home
    template_path_dict["temp_path"] = temp_home
    template_path_dict["home_path"] = xdg_home

    return template_path_dict


def get_win32_template_dict():
    try:
        xdg_home = Path(os.environ["OVERRIDE_HOME"])
    except KeyError:
        xdg_home = Path(os.environ["UserProfile"])

    try:
        Roaming = str(os.environ["DIYIMS_ROAMING"])
    except KeyError:
        Roaming = "Roaming"

    xdg_data_home = Path(xdg_home).joinpath("AppData", Roaming, "diyims", "Data")
    xdg_config_home = Path(xdg_home).joinpath("AppData", Roaming, "diyims", "Config")
    xdg_cache_home = Path(xdg_home).joinpath("AppData", Roaming, "diyims", "Cache")
    xdg_state_home = Path(xdg_home).joinpath("AppData", Roaming, "diyims", "State")
    xdg_update_home = Path(xdg_home).joinpath("AppData", Roaming, "diyims", "Update")
    xdg_dist_home = Path(xdg_home).joinpath("AppData", Roaming, "diyims", "Dist")
    xdg_generic_home = Path(xdg_home).joinpath("AppData", Roaming, "diyims", "Generic")
    xdg_temp_home = Path(xdg_home).joinpath("AppData", Roaming, "diyims", "Temp")

    template_path_dict = {}
    template_path_dict["path_type"] = "win32"
    template_path_dict["config_path"] = xdg_config_home
    template_path_dict["db_path"] = xdg_data_home
    template_path_dict["log_path"] = xdg_state_home
    template_path_dict["header_path"] = xdg_cache_home
    template_path_dict["peer_path"] = xdg_cache_home
    template_path_dict["want_item_path"] = xdg_cache_home
    template_path_dict["sign_path"] = xdg_cache_home
    template_path_dict["update_path"] = xdg_update_home
    template_path_dict["dist_path"] = xdg_dist_home
    template_path_dict["generic_path"] = xdg_generic_home
    template_path_dict["temp_path"] = xdg_temp_home
    template_path_dict["home_path"] = xdg_home

    return template_path_dict


def get_unique_file(proto_path, proto_file):
    proto_pattern = proto_file.stem + "{:05d}" + proto_file.suffix
    counter = 0
    while True:
        counter += 1
        file_path = Path(proto_path).joinpath(proto_pattern.format(counter))
        if not file_path.exists():
            return file_path
