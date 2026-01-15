from dataclasses import dataclass, field
from typing import Dict, Any, Optional

@dataclass
class Node:
    id: str
    host: str
    port: int
    service_name: str

@dataclass
class ServiceDiscoveryConfig:
    redis_config: Dict[str, Any] = field(default_factory=dict)
    heartbeat_interval: int = 5  # Seconds
    heartbeat_threshold: int = 3  # Missed heartbeats before considered dead

@dataclass
class MeshConfig:
    service_discovery: ServiceDiscoveryConfig
    host: str = "127.0.0.1"
    port: int = 8000
    debug: bool = False

@dataclass
class Message:
    function_name: str
    payload: Any
