def get_url_dict():
    url_dict = {}
    url_dict["add"] = "http://127.0.0.1:5001/api/v0/add"
    url_dict["get"] = "http://127.0.0.1:5001/api/v0/get"
    url_dict["cat"] = "http://127.0.0.1:5001/api/v0/cat"
    url_dict["id"] = "http://127.0.0.1:5001/api/v0/id"
    url_dict["resolve"] = "http://127.0.0.1:5001/api/v0/resolve"
    url_dict["sign"] = "http://127.0.0.1:5001/api/v0/key/sign"
    url_dict["verify"] = "http://127.0.0.1:5001/api/v0/key/verify"
    url_dict["dag_import"] = "http://127.0.0.1:5001/api/v0/dag/import"
    url_dict["name_publish"] = "http://127.0.0.1:5001/api/v0/name/publish"
    url_dict["find_providers"] = "http://127.0.0.1:5001/api/v0/routing/findprovs"
    url_dict["provide"] = "http://127.0.0.1:5001/api/v0/routing/provide"
    url_dict["provide_once"] = "http://127.0.0.1:5001/api/v0/provide/once"
    url_dict["find_peer"] = "http://127.0.0.1:5001/api/v0/routing/findpeer"
    url_dict["pin_list"] = "http://127.0.0.1:5001/api/v0/pin/ls"
    url_dict["pin_add"] = "http://127.0.0.1:5001/api/v0/pin/add"
    url_dict["pin_remove"] = "http://127.0.0.1:5001/api/v0/pin/rm"
    url_dict["run_gc"] = "http://127.0.0.1:5001/api/v0/repo/gc"
    url_dict["want_list"] = "http://127.0.0.1:5001/api/v0/bitswap/wantlist"
    url_dict["bitswap_stat"] = "http://127.0.0.1:5001/api/v0/bitswap/stat"
    url_dict["swarm_peers"] = "http://127.0.0.1:5001/api/v0/swarm/peers"
    url_dict["connect"] = "http://127.0.0.1:5001/api/v0/swarm/connect"
    url_dict["dis_connect"] = "http://127.0.0.1:5001/api/v0/swarm/disconnect"
    url_dict["peering_add"] = "http://127.0.0.1:5001/api/v0/swarm/peering/add"
    url_dict["peering_remove"] = (
        "http://127.0.0.1:5001/api/v0/swarm/peering/rm"
    )

    return url_dict


def test_ipfs_version(call_stack, response_dictionary):
    # import json
    import os

    from sqlalchemy.exc import NoResultFound
    from sqlmodel import Session, create_engine, select

    from diyims.error_classes import UnSupportedIPFSVersionError

    # import requests
    from diyims.path_utils import get_path_dict
    from diyims.sqlmodels import IPFS_Agents

    # url_dict = get_url_dict()
    call_stack = call_stack + "test_ipfs_version"

    path_dict = get_path_dict()
    connect_path = path_dict["db_file"]
    db_url = f"sqlite:///{connect_path}"

    engine = create_engine(db_url, echo=False, connect_args={"timeout": 120})

    statement = select(IPFS_Agents).where(
        IPFS_Agents.agent_id == response_dictionary["AgentVersion"]
    )

    with Session(engine) as session:
        try:
            session.exec(statement).one()
            match_count = 1

        except NoResultFound:
            match_count = 0

        try:
            match_count = int(os.environ["OVERRIDE_IPFS_VERSION"])

        except KeyError:
            pass

        if match_count == 0:
            raise (UnSupportedIPFSVersionError(response_dictionary["AgentVersion"]))

    return response_dictionary["AgentVersion"]


def force_purge(call_stack):
    import json

    import requests

    from diyims.config_utils import get_config_dict
    from diyims.requests_utils import execute_request

    call_stack = call_stack + ":force_purge"
    config_dict = get_config_dict('IPFS')
    url_dict = get_url_dict()

    with requests.post(url_dict["pin_list"], stream=False) as r:  # NOTE: fix
        r.raise_for_status()
        json_dict = json.loads(r.text)

        try:
            for key in json_dict["Keys"]:
                param = {"arg": key}
                execute_request(
                    url_key="pin_remove",
                    url_dict=url_dict,
                    config_dict=config_dict,
                    param=param,
                    call_stack=call_stack,
                )
                # TODO: 700 later
        except KeyError:
            pass

    with requests.post(url_dict["run_gc"], stream=False) as r:  # NOTE: fix
        r.raise_for_status()


def wait_on_ipfs(call_stack):
    #from time import sleep

    from requests.exceptions import (
        ConnectionError,
        #ConnectTimeout,
        #HTTPError,
        #ReadTimeout,
        RequestException,
    )

    #from diyims.config_utils import get_config_dict
    from diyims.error_classes import CommunicationsError, UnSupportedIPFSVersionError

    #from diyims.logger_utils import add_log
    from diyims.requests_utils import execute_request

    call_stack = call_stack + "wait_on_ipfs"

    #config_dict = get_config_dict('IPFS')
    #i = 0
    error_found = True
    while error_found:
        try:
            _response, _status_code, response_dict = execute_request(url_key="id")
            error_found = False
        except CommunicationsError:  # noqa: TRY203
            #i += 1
            #sleep(int(config_dict["connect_retry_delay"]))
            #if i > (int(config_dict["connect_retries"])):
            #    raise CommunicationsError(e)
            raise
        except ConnectionError:  # noqa: TRY203
            raise
        except RequestException:  # noqa: TRY203
            raise
            
            #add_log(
            #    process=call_stack,
            #    peer_type=f"comm_status {status_code}",
            #    msg=f"Wait on IPFS failing with {e}",
            #)
            #raise CommunicationsError('Verify IPFS is running.')
        
    try:
        test_ipfs_version(call_stack, response_dict)
    except UnSupportedIPFSVersionError:  # noqa: TRY203
        raise
    return response_dict


def unpack_object_from_cid(
    call_stack,
    object_CID,
):
    from diyims.logger_utils import add_log
    from diyims.requests_utils import execute_request

    call_stack = call_stack + "unpack_object_from_cid"
    param = {
        "arg": object_CID,
    }

    _response, status_code, response_dict = execute_request(
        url_key="cat",
        param=param,
        timeout=(3.05, 122),  # control time out to avoid retries
        call_stack=call_stack,
        http_500_ignore=False,
    )
    if status_code != 200:
        add_log(
            process=call_stack,
            peer_type="Error",
            msg="Unpack exhausted retries.",
        )
    return status_code, response_dict


if __name__ == "__main__":
    import os
    from multiprocessing import freeze_support, set_start_method

    freeze_support()
    set_start_method("spawn")

    os.environ["DIYIMS_ROAMING"] = "RoamingDev"
    os.environ["COMPONENT_TEST"] = "1"
    os.environ["QUEUES_ENABLED"] = "0"
