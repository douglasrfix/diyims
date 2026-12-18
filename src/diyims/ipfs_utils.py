
from diyims.class_imports import SetControlsReturn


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

    from diyims.database_utils import sync_ipfs_agent_table
    from diyims.error_classes import UnSupportedIPFSVersionError

    # import requests
    from diyims.path_utils import get_path_dict
    from diyims.sqlmodels import IPFS_Agents

    sync_ipfs_agent_table()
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
    from time import sleep

    from diyims.config_utils import get_config_dict
    from diyims.error_classes import CommunicationsError, UnSupportedIPFSVersionError
    from diyims.requests_utils import execute_request

    call_stack = call_stack + "wait_on_ipfs"

    config_dict = get_config_dict('IPFS')
    i = 0
    error_found = True
    while error_found:
        try:
            _response, _status_code, response_dict = execute_request(url_key="id")
            error_found = False
        except CommunicationsError as e:
            i += 1
            sleep(int(config_dict["connect_retry_delay"]))
            if i > (int(config_dict["connect_retries"])):
                raise CommunicationsError(e)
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

def peer_connect(
    call_stack: str,
    peer_ID: str,
    SetControlsReturn: SetControlsReturn,
) -> bool:
    from sqlalchemy.exc import NoResultFound
    from sqlmodel import Session, col, create_engine, select

    from diyims.general_utils import (
        get_DTS,
    )
    from diyims.logger_utils import add_log
    from diyims.path_utils import get_path_dict
    from diyims.requests_utils import execute_request
    from diyims.sqlmodels import Peer_Address
    
    call_stack = call_stack + ":peer_connect"
    peer_connected = False
    status_code = 200
    path_dict = get_path_dict()
    connect_path = path_dict["db_file"]
    db_url = f"sqlite:///{connect_path}"

    # engine = create_engine(db_url, echo=True)
    engine = create_engine(db_url, echo=False, connect_args={"timeout": 120})

    statement = (
        select(Peer_Address)
        .where(Peer_Address.peer_ID == peer_ID)
        .where(Peer_Address.in_use == "1")
    )

    with Session(engine) as session:
        try:
            results = session.exec(statement).one()
            peer_connected = True
            status_code = 200
            return status_code, peer_connected
        except NoResultFound:
            peer_connected = False

    if peer_connected:  # TODO: is this a good idea?
        pass

    else:
        statement = (
            select(Peer_Address)
            .where(Peer_Address.peer_ID == peer_ID)
            .where(Peer_Address.available == "1")
            .order_by(col(Peer_Address.insert_DTS).desc())
        )
        with Session(engine) as session:
            results = session.exec(statement).all()

        for peer_address in results:
            param = {"arg": peer_address.multiaddress}

            _response, status_code, _response_dict = execute_request(
                url_key="connect",
                param=param,
                call_stack=call_stack,
            )
            # if successfully connected update address used
            if status_code == 200:
                peer_connected = True
                statement = select(Peer_Address).where(
                    Peer_Address.address_string == peer_address.address_string
                )
                with Session(engine) as session:
                    results = session.exec(statement)
                    address = results.one()

                    address.in_use = True
                    address.connect_DTS = get_DTS()

                    session.add(address)
                    session.commit()

                _response, status_code, _response_dict = execute_request(
                    url_key="peering_add",
                    param=param,
                    call_stack=call_stack,
                )

                if status_code == 200:
                    statement = select(Peer_Address).where(
                        Peer_Address.address_string == peer_address.address_string
                    )
                    with Session(engine) as session:
                        results = session.exec(statement)
                        address = results.one()

                        address.peering_add_DTS = get_DTS()

                        session.add(address)
                        session.commit()

                else:
                    status_code = 200
                    if SetControlsReturn.debug_enabled:
                        add_log(
                            process=call_stack,
                            peer_type="status",
                            msg=f"{peer_ID} peering add failed.",
                        )
            elif status_code == 500:
                peer_connected = False
            else:
                peer_connected = False
                if SetControlsReturn.debug_enabled:
                    add_log(
                        process=call_stack,
                        peer_type="status",
                        msg=f"Peer connect failed for {peer_ID}.",
                    )

            if peer_connected:
                break  # don't need any more connections

    return status_code, peer_connected

def peer_disconnect(call_stack: str,
    peer_ID: str,
    SetControlsReturn: SetControlsReturn,):
    from sqlalchemy.exc import NoResultFound
    from sqlmodel import Session, create_engine, select

    from diyims.general_utils import (
        get_DTS,
    )
    from diyims.logger_utils import add_log
    from diyims.path_utils import get_path_dict
    from diyims.requests_utils import execute_request
    from diyims.sqlmodels import Peer_Address

    path_dict = get_path_dict()
    connect_path = path_dict["db_file"]
    db_url = f"sqlite:///{connect_path}"

    # engine = create_engine(db_url, echo=True)
    engine = create_engine(db_url, echo=False, connect_args={"timeout": 120})

    
    statement = select(Peer_Address).where(
    Peer_Address.peer_ID == peer_ID,
    Peer_Address.in_use == 1,
    )
    with Session(engine) as session:
        try:
            results = session.exec(statement)
            address = results.one()
            #provider_address = address.multiaddress
        except NoResultFound:
            #break
            return
        param = {
    "arg": peer_ID,
    }
    _response, status_code, _response_dict = execute_request(
    url_key="peering_remove",
    param=param,
    call_stack=call_stack,
    )

    if status_code != 200 and status_code != 500:
        if SetControlsReturn.logging_enabled:
            add_log(
                process=call_stack,
                peer_type="status",
                msg=f"peering remove for {peer_ID} failed with {status_code}.",
            )
        #break
        return

    if status_code == 200:
        peering_removed = True

    #param = {
    #"arg": provider_address,
    #}

    #_response, status_code, _response_dict = execute_request(
    #url_key="dis_connect",
    #param=param,
    #call_stack=call_stack,
    #)

    #if status_code != 200 and status_code != 500:
    #    if SetControlsReturn.logging_enabled:
    #        add_log(
    #            process=call_stack,
    #            peer_type="status",
    #            msg=f"dis connect failed for {peer_ID} with {status_code}.",
    #        )
    #        #break
    #        return

    #if status_code == 200:
    #    disconnected = True

    with Session(engine) as session:
        results = session.exec(statement)
        address = results.first()
        address.in_use = False
        if peering_removed:
            address.peering_remove_DTS = get_DTS()
        #if disconnected:
        #    address.dis_connect_DTS = get_DTS()
        session.add(address)
        session.commit()
        session.refresh(address)


def capture_provider_addresses(
    call_stack: str,
    address_list: list,
    peer_ID: str,
    logging_enabled: bool,
    debug_enabled: bool,
    engine: str,
) -> int:
    """
    capture_provider_addresses _summary_

    _extended_summary_

    Arguments:
        call_stack {str} -- _description_
        address_list {list} -- _description_
        peer_ID {str} -- _description_
        logging_enabled {bool} -- _description_
        engine {str} -- _description_

    Returns:
        
    """
    #import json
    from datetime import datetime

    #from sqlalchemy.exc import NoResultFound
    #from sqlmodel import Session, select
    from diyims.general_utils import (
        get_DTS,
    )
    from diyims.logger_utils import add_log

    #from diyims.path_utils import get_path_dict
    #from diyims.requests_utils import execute_request
    #from diyims.sqlmodels import Peer_Address

    call_stack = call_stack + ":capture_provider_addresses"
    #address_available = False
    address_source = "PCP"

    start_DTS = get_DTS()
    capture_addresses(  # provider is source FP
        call_stack,
        address_list,
        peer_ID,
        address_source,
        engine,
    )

    #statement = select(Peer_Address).where(
    #    Peer_Address.peer_ID == peer_ID,
    #    Peer_Address.available == 1,
    #)
    #with Session(engine) as session:
        #results = session.exec(statement)
        #if results.first() is None:
        #    address_available = False
        #else:
        #    address_available = True

    stop_DTS = get_DTS()
    start = datetime.fromisoformat(start_DTS)
    stop = datetime.fromisoformat(stop_DTS)
    duration = stop - start

    msg = f"Capture provider addresses in {duration} seconds for {peer_ID}."
    if debug_enabled:
        add_log(
            process=call_stack,
            peer_type="status",
            msg=msg,
        )


def capture_id_addresses(call_stack: str,
    address_source: str,
    peer_ID: str,
    logging_enabled: bool,
    debug_enabled: bool,
    engine: str,
) -> int:
    import json
    from datetime import datetime

    #from sqlalchemy.exc import NoResultFound
    #from sqlmodel import Session, select
    from diyims.general_utils import (
        get_DTS,
    )
    from diyims.logger_utils import add_log

    #from diyims.path_utils import get_path_dict
    from diyims.requests_utils import execute_request
    #from diyims.sqlmodels import Peer_Address
    start_DTS = get_DTS()
    param = {"arg": peer_ID}
    response, status_code, _response_dict = execute_request(  # gather peer addresses
        url_key="id",
        param=param,
        call_stack=call_stack,
        http_500_ignore=False,
        connect_retries=1,
    )
    if status_code == 200:
       
        peer_dict = json.loads(response.text)
        address_list = peer_dict["Addresses"]
        capture_addresses(
            call_stack,  # id is source ID
            address_list,
            peer_ID,
            address_source,
            engine,
        )

    else:
        msg = f"IPFS id request failed with {status_code}. Peer {peer_ID} is most likely unreachable."
        if debug_enabled:
            add_log(
                process=call_stack,
                peer_type="status",
                msg=msg,
            )

    #statement = select(Peer_Address).where(
    #    Peer_Address.peer_ID == peer_ID,
    #    Peer_Address.available == 1,
    #)
    #with Session(engine) as session:
        #results = session.exec(statement)
        #if results.first() is None:
        #    address_available = False
        #else:
        #    address_available = True

    stop_DTS = get_DTS()
    start = datetime.fromisoformat(start_DTS)
    stop = datetime.fromisoformat(stop_DTS)
    duration = stop - start

    msg = f"Capture ID addresses in {duration} seconds for {peer_ID}."
    if debug_enabled:
        add_log(
            process=call_stack,
            peer_type="status",
            msg=msg,
        )


def capture_addresses(
    call_stack: str,
    address_list: list,
    peer_ID: str,
    address_source: str,
    engine: str,
) -> None:
    import ipaddress

    from diyims.general_utils import (
        get_DTS,
        #get_network_name,
        #get_shutdown_target,
        #set_controls,
        #set_self,
        #shutdown_query,
    )
    """
    capture_addresses _summary_

    _extended_summary_

    Arguments:
        call_stack {str} -- _description_
        address_list {list} -- _description_
        peer_ID {str} -- _description_
        address_source {str} -- _description_
        engine {str} -- _description_
    """

    call_stack = call_stack + ":capture_addresses"
    for address in address_list:
        address_string = address
        address_ignored = False
        ignored_reason = ""
        address_global = False
        multiaddress = ""
        address_type = ""
        protocol_valid = False
        available = False
        port_valid = False
        multiaddress_valid = False

        #print(address_string)
        
        index = address.lower().find("/p2p-circuit")
        if index != -1:
            address_ignored = True
            ignored_reason = "/p2p-circuit"

        if not address_ignored:
            index = address.lower().find("/webtransport")
            if index != -1:
                address_ignored = True
                ignored_reason = "/webtransport"

        if not address_ignored:
            index = address.lower().find("/webrtc-direct")
            if index != -1:
                address_ignored = True
                ignored_reason = "/webrtc-direct"

        if not address_ignored:
            index = address.lower().find("/web")
            if index != -1:
                address_ignored = True
                ignored_reason = "/web"

        if not address_ignored:
            index = address.lower().find("/dns4")
            if index != -1:
                address_ignored = True
                ignored_reason = "/dns4"

        if not address_ignored:
            index = address.lower().find("/dns")
            if index != -1:
                address_ignored = True
                ignored_reason = "/dns"

        if not address_ignored:
            index = address.lower().find("/tls")
            if index != -1:
                address_ignored = True
                ignored_reason = "/tls"

        if not address_ignored:
            ip_version = address[:5]
            index = address.lower().find("/", 5)
            ip_index = index
            ip_string = address[5:index]
            if ip_version == "/ip4/":
                address_type = "4"
                if ipaddress.IPv4Address(ip_string).is_global:
                    address_global = True

            else:
                address_type = "6"
                if ipaddress.IPv6Address(ip_string).is_global:
                    address_global = True

            index = address.lower().find("/tcp/", ip_index)
            if index != -1:
                protocol_valid = True
                ip_index = index + 5

            if not protocol_valid:
                index = address.lower().find("/udp/", ip_index)
                if index != -1:
                    protocol_valid = True
                    ip_index = index + 5

            if protocol_valid:
                index = address.lower().find("/", ip_index)  # naked port
                if index == -1:
                    port_start = ip_index
                    port = address[port_start:]
                    if port.isnumeric():
                        port_valid = True
                        multiaddress = address + "/p2p/" + peer_ID
                        multiaddress_valid = True

                if not port_valid:
                    port_start = ip_index
                    port_end = index - 1
                    port = address[port_start:port_end]
                    if port.isnumeric():
                        port_valid = True
                        ip_index = index

                if port_valid:
                    index = address.lower().find("/quic-v1/", ip_index)
                    if index == -1:
                        index = address.lower().find("/quic-v1", ip_index)
                        if index != -1:
                            multiaddress = address + "/p2p/" + peer_ID
                            multiaddress_valid = True
                    else:
                        index = address.lower().find("/p2p/", ip_index)
                        if index != -1:
                            ip_index = index + 5
                            index = address.lower().find("/", ip_index)
                            if index == -1:
                                multiaddress = address
                                multiaddress_valid = True

                    if not multiaddress_valid:
                        index = address.lower().find("/p2p/", ip_index)
                        if index != -1:
                            ip_index = index + 5
                            index = address.lower().find("/", ip_index)
                            if index == -1:
                                multiaddress = address
                                multiaddress_valid = True

        if not address_ignored and multiaddress_valid and address_global:
            available = True

        insert_DTS = get_DTS()
        create_peer_address(
            peer_ID,
            multiaddress,
            insert_DTS,
            address_ignored,
            ignored_reason,
            address_string,
            address_type,
            address_source,
            address_global,
            available,
            engine,
        )


def create_peer_address(
    peer_ID: str,
    multiaddress: str,
    insert_DTS: str,
    address_ignored: bool,
    ignored_reason: str,
    address_string: str,
    address_type: str,
    address_source: str,
    address_global: bool,
    available: bool,
    engine: str,
) -> None:
    from sqlmodel import Session, select

    from diyims.sqlmodels import Peer_Address
    """
    create_peer_address _summary_

    _extended_summary_

    Arguments:
        peer_ID {str} -- _description_
        multiaddress {str} -- _description_
        insert_DTS {str} -- _description_
        address_ignored {bool} -- _description_
        ignored_reason {str} -- _description_
        address_string {str} -- _description_
        address_type {str} -- _description_
        address_source {str} -- _description_
        address_global {bool} -- _description_
        available {bool} -- _description_
        engine {str} -- _description_
    """

    address_row = Peer_Address(
        peer_ID=peer_ID,
        multiaddress=multiaddress,
        insert_DTS=insert_DTS,
        address_ignored=address_ignored,
        ignored_reason=ignored_reason,
        address_string=address_string,
        address_type=address_type,
        address_source=address_source,
        address_global=address_global,
        available=available,
    )
    statement = select(Peer_Address).where(
        Peer_Address.peer_ID == peer_ID, Peer_Address.address_string == address_string
    )
    with Session(engine) as session:
        results = session.exec(statement).first()
        if results is None:
            session.add(address_row)
            session.commit()



if __name__ == "__main__":
    import os
    from multiprocessing import freeze_support, set_start_method

    freeze_support()
    set_start_method("spawn")

    os.environ["DIYIMS_ROAMING"] = "RoamingDev"
    os.environ["COMPONENT_TEST"] = "1"
    os.environ["QUEUES_ENABLED"] = "0"
