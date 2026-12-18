from typing import Any, Optional

from pydantic import ConfigDict
from sqlmodel import JSON, Column, Field, SQLModel


class IPFS_Agents(SQLModel, table=True):
    agent_id: str = Field(primary_key=True)


class Beacon(SQLModel, table=True):
    insert_DTS: str = Field(primary_key=True)
    satisfy_target_DTS: str | None = None
    status: str | None = None
    want_item_dict_str: str | None = None
    beacon_CID: str | None = None


class Header_Chain_Status(SQLModel, table=True):
    insert_DTS: str | None = None
    peer_ID: str = Field(primary_key=True)
    missing_header_CID: str = Field(primary_key=True)
    message: str | None = None


class Object_Meta_Data(SQLModel, table=True):
   
    model_config = ConfigDict(arbitrary_types_allowed=True)
    version: int
    reference_object_CID: str
    reference_object_type: str | None = None
    peer_ID: str
    insert_DTS: str
    object_CID: str = Field(primary_key=True)
    object_type: str
    prior_object_CID: str | None = None
    reference_meta_data: Optional[dict[str, Any]] = Field(default=None, sa_column=Column(JSON))  # noqa: UP045
    reference_tags: Optional[list] = Field(default=None, sa_column=Column(JSON))  # noqa: UP045
    


class Header_Table(SQLModel, table=True):
    version: str | None = None 
    object_CID: str | None = None
    object_type: str | None = None
    insert_DTS: str
    origin_insert_DTS: str
    prior_header_CID: str | None = None
    header_CID: str = Field(primary_key=True)
    peer_ID: str = Field(primary_key=True)
    processing_status: str
    processing_status_DTS: str | None = None


class Log(SQLModel, table=True):
    DTS: str = Field(primary_key=True)
    process: str | None = None
    pid: int = Field(primary_key=True)
    peer_type: str | None = None
    msg: str | None = None


class Network_Table(SQLModel, table=True):
    network_name: str = Field(primary_key=True)


class Peer_Table(SQLModel, table=True):
    peer_ID: str = Field(primary_key=True)
    IPNS_name: str = "unknown"
    id: str | None = None
    signature: str | None = None
    signature_valid: int | None = 0
    peer_type: str
    origin_update_DTS: str | None = None
    local_update_DTS: str

    execution_platform: str | None = None
    python_version: str | None = None
    IPFS_agent: str | None = None
    processing_status: str
    agent: str | None = None
    version: str | None
    disabled: int | None = 0


class Peer_Control(SQLModel, table=True):
    peer_ID: str = Field(primary_key=True)
    insert_DTS: str | None = None
    processing_status: str
    disabled: int | None = 0
    WLW_retry_enabled: bool | None = False
    WLW_retry_count: int | None = 1


class Peer_Telemetry(SQLModel, table=True):
    peer_ID: str = Field(primary_key=True)
    insert_DTS: str | None = None
    update_DTS: str | None = None
    execution_platform: str | None = None
    python_version: str | None = None
    IPFS_agent: str | None = None
    DIYIMS_agent: str | None = None


class Shutdown(SQLModel, table=True):
    enabled: int = Field(primary_key=True)


class Subscription(SQLModel, table=True):
    peer_ID: str | None = None
    object_type: str | None = None
    notify_queue: str | None = None
    header_CID: str = Field(primary_key=True)


class Want_List_Table(SQLModel, table=True):
    peer_ID: str = Field(primary_key=True)
    object_CID: str = Field(primary_key=True)
    insert_DTS: str
    last_update_DTS: str | None = None
    insert_update_delta: int | None = 0
    source_peer_type: str | None = None

class Config(SQLModel, table=True):
    section: str = Field(primary_key=True)
    key: str = Field(primary_key=True)
    value: str
    comment: str | None

class Peer_Entry_Stream(SQLModel, table=True):
    target_peer_ID: str = Field(primary_key=True) #Provider PeerID
    source_peer_ID: str = Field(primary_key=True) #PeerID where peer type was PLW when discovered with status of NCP
    local_insert_DTS: str = Field(primary_key=True)
    origin_insert_DTS: str | None # when peer of peer type PLW was discovered with status NCP
    local_peer_type: str

class Peer_Address(SQLModel, table=True):
    peer_ID: str = Field(primary_key=True)
    multiaddress: str | None = None
    insert_DTS: str
    address_ignored: bool
    ignored_reason: str | None = None
    address_string: str = Field(primary_key=True)
    address_type: str | None = None
    address_source: str
    address_global: bool
    in_use: bool | None = False
    connect_DTS: str | None = None
    peering_add_DTS: str | None = None
    dis_connect_DTS: str | None = None
    peering_remove_DTS: str | None = None
    reset_DTS: str | None = None
    available: bool
    