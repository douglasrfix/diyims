import configparser
import os
from pathlib import Path

from rich import print

from diyims.database_install import create
from diyims.database_utils import sync_ipfs_agent_table
from diyims.error_classes import (
    InvalidDriveLetterError,
    PreExistingInstallationError,
    UnSupportedPlatformError,
    UnTestedPlatformError,
)
from diyims.path_utils import get_install_template_dict
from diyims.platform_utils import test_os_platform
from diyims.temp import install_files, load_config

# TODO: #12 test ipfs agent at install time


def install_main(call_stack, drive_letter, force_install):
    try:
        os_platform = test_os_platform()

    except UnSupportedPlatformError:  # noqa: TRY203
        raise
    call_stack = call_stack + ":install_main"

    if (
            "win32:10" >= os_platform
            and os_platform.startswith("win32")
            and force_install is False
        ):
            raise UnTestedPlatformError(os_platform)
        # TODO: create stand alone version that can be run at update time
        
    #override_drive = "False"
    if drive_letter != "Default" and os_platform.startswith("win32"):  # noqa: SIM102
        if Path(drive_letter + "/").exists() is not True:
            try:
                drive_letter = os.environ["OVERRIDE_DRIVE"]

            except KeyError:
                raise (InvalidDriveLetterError(drive_letter))

    
    install_template_dict = get_install_template_dict()

    if drive_letter != "Default":  # noqa: SIM102
        if drive_letter != Path(install_template_dict["db_path"]).drive:
            install_template_dict["db_path"] = Path(drive_letter + "/").joinpath(
                "diyims", "Data"
            )
            install_template_dict["want_item_path"] = Path(drive_letter + "/").joinpath(
                "diyims", "Cache"
            )
            install_template_dict["update_path"] = Path(drive_letter + "/").joinpath(
                "diyims", "Update"
            )
            install_template_dict["dist_path"] = Path(drive_letter + "/").joinpath(
                "diyims", "Dist"
            )
            install_template_dict["generic_path"] = Path(drive_letter + "/").joinpath(
                "diyims", "Generic"
            )
            install_template_dict["temp_path"] = Path(drive_letter + "/").joinpath(
                "diyims", "Temp"
            )

    config_path = install_template_dict["config_path"]
    db_path = install_template_dict["db_path"]
    log_path = install_template_dict["log_path"]
    header_path = install_template_dict["header_path"]
    peer_path = install_template_dict["peer_path"]
    want_item_path = install_template_dict["want_item_path"]
    sign_path = install_template_dict["sign_path"]
    update_path = install_template_dict["update_path"]
    dist_path = install_template_dict["dist_path"]
    generic_path = install_template_dict["generic_path"]
    temp_path = install_template_dict["temp_path"]
    home_path = install_template_dict["home_path"]
    path_type = install_template_dict["path_type"]

    config_file = Path(config_path).joinpath("diyims.ini")
    if config_file.exists() and force_install == False:
        raise (PreExistingInstallationError(" "))

    db_path.mkdir(mode=0o777, parents=True, exist_ok=True)

    want_item_path.mkdir(mode=0o777, parents=True, exist_ok=True)
    update_path.mkdir(mode=0o777, parents=True, exist_ok=True)
    dist_path.mkdir(mode=0o777, parents=True, exist_ok=True)
    generic_path.mkdir(mode=0o777, parents=True, exist_ok=True)

    config_path.mkdir(mode=0o777, parents=True, exist_ok=True)
    log_path.mkdir(mode=0o777, parents=True, exist_ok=True)
    header_path.mkdir(mode=0o777, parents=True, exist_ok=True)
    peer_path.mkdir(mode=0o777, parents=True, exist_ok=True)
    sign_path.mkdir(mode=0o777, parents=True, exist_ok=True)
    temp_path.mkdir(mode=0o777, parents=True, exist_ok=True)

    db_file = Path(db_path).joinpath("diyims.db")
    header_file = Path(header_path).joinpath("header.json")
    peer_file = Path(peer_path).joinpath("peer_table.json")
    want_item_file = Path(want_item_path).joinpath("want_item.json")
    sign_file = Path(peer_path).joinpath("sign.json")
    temp_file = Path(peer_path).joinpath("temp_file.json")

    parser = configparser.ConfigParser()
    parser["Paths"] = {}
    parser["Files"] = {}
    parser["Paths"]["config_path"] = str(config_path)
    parser["Files"]["config_file"] = str(config_file)
    parser["Paths"]["db_path"] = str(db_path)
    parser["Files"]["db_file"] = str(db_file)
    parser["Paths"]["log_path"] = str(log_path)
    parser["Paths"]["header_path"] = str(header_path)
    parser["Files"]["header_file"] = str(header_file)
    parser["Paths"]["peer_path"] = str(peer_path)
    parser["Files"]["peer_file"] = str(peer_file)
    parser["Paths"]["want_item_path"] = str(want_item_path)
    parser["Files"]["want_item_file"] = str(want_item_file)
    parser["Paths"]["sign_path"] = str(sign_path)
    parser["Files"]["sign_file"] = str(sign_file)
    parser["Paths"]["update_path"] = str(update_path)
    parser["Paths"]["dist_path"] = str(dist_path)
    parser["Paths"]["generic_path"] = str(generic_path)
    parser["Paths"]["temp_path"] = str(temp_path)
    parser["Files"]["temp_file"] = str(temp_file)
    parser["Paths"]["home_path"] = str(home_path)
    parser["Paths"]["path_type"] = str(path_type)
    with open(config_file, "w") as configfile:
        parser.write(configfile) # This loads the paths to ini
        
    create(call_stack) # using the paths, this creates the db schema
    load_config() #  this loads the config table
    sync_ipfs_agent_table() # load agents
    install_files()
    print("Installation Complete")

    return 0

if __name__ == "__main__":
    install_main("cli", "Default", False)