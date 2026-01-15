import json
import threading
import time
from typing import List
import redis
from mesh_lib.shared.types import ServiceDiscoveryConfig, Node
from mesh_lib.abstract import IServiceDiscovery

class RedisServiceDiscovery(IServiceDiscovery):
    def __init__(self, config: ServiceDiscoveryConfig):
        """
        Initialize Redis Service Discovery.
        
        Args:
            config (ServiceDiscoveryConfig): Configuration object.
        """
        self.config = config
        if config.redis_config.get("url"):
            self.redis_client = redis.Redis.from_url(config.redis_config.get("url"))
        else:
            self.redis_client = redis.Redis(**config.redis_config)
        self._stop_event = threading.Event()

    def register_service(self, node: Node):
        """
        Register a service node and start heartbeat.
        """
        self._register_node(node)
        
        # Start heartbeat thread
        thread = threading.Thread(target=self._heartbeat_loop, args=(node,), daemon=True)
        thread.start()

    def _register_node(self, node: Node):
        key = f"service:{node.service_name}:{node.id}"
        value = json.dumps({
            "id": node.id,
            "host": node.host,
            "port": node.port,
            "service_name": node.service_name
        })
        ttl = self.config.heartbeat_interval * self.config.heartbeat_threshold
        self.redis_client.set(key, value, ex=ttl)
        # print(f"Registered {node.id} with TTL {ttl}s")

    def _heartbeat_loop(self, node: Node):
        while not self._stop_event.is_set():
            try:
                self._register_node(node)
            except Exception as e:
                print(f"Heartbeat failed for {node.id}: {e}")
            
            time.sleep(self.config.heartbeat_interval)

    def get_service(self, service_name: str) -> List[Node]:
        """
        Retrieve available nodes for a service from Redis.
        """
        pattern = f"service:{service_name}:*"
        keys = self.redis_client.keys(pattern)
        nodes = []
        for key in keys:
            value = self.redis_client.get(key)
            if value:
                data = json.loads(value)
                nodes.append(Node(**data))
        return nodes
