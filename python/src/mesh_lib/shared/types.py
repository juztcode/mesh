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
    heartbeat_interval: int = 5  # Seconds
    heartbeat_threshold: int = 3  # Missed heartbeats before considered dead

@dataclass
class PubSubConfig:
    pass  # Placeholder for specific pubsub settings

@dataclass
class MeshConfig:
    service_discovery: ServiceDiscoveryConfig
    pubsub: PubSubConfig = field(default_factory=PubSubConfig)
    host: Optional[str] = None
    port: int = 8000
    debug: bool = False
    redis: Dict[str, Any] = field(default_factory=dict) # Shared Redis Config

@dataclass
class Message:
    function_name: str
    payload: Any
