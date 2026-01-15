import json
import time
import os
import threading
from typing import List, Dict
from mesh_lib.shared.types import ServiceDiscoveryConfig, Node
from mesh_lib.abstract import IServiceDiscovery

class FileServiceDiscovery(IServiceDiscovery):
    def __init__(self, config: ServiceDiscoveryConfig):
        """
        Initialize File-Based Service Discovery.
        Uses a shared JSON file to simulate a registry.
        """
        self.config = config
        self.file_path = "/tmp/mesh_discovery.json"
        self._stop_event = threading.Event()
        
        # Ensure file exists
        if not os.path.exists(self.file_path):
            with open(self.file_path, "w") as f:
                json.dump({}, f)

    def register_service(self, node: Node):
        self._register_node(node)
        # Start heartbeat thread (simulated by just updating file periodically)
        thread = threading.Thread(target=self._heartbeat_loop, args=(node,), daemon=True)
        thread.start()

    def _register_node(self, node: Node):
        try:
            self._update_file(node)
        except Exception as e:
            print(f"File SD Register Error: {e}")

    def _update_file(self, node: Node):
        # Read-Modify-Write (Not atomic, but fine for demo)
        data = {}
        if os.path.exists(self.file_path):
            try:
                with open(self.file_path, "r") as f:
                    content = f.read()
                    if content:
                        data = json.loads(content)
            except:
                pass
        
        key = f"{node.service_name}:{node.id}"
        data[key] = {
            "node": {
                "id": node.id,
                "host": node.host,
                "port": node.port,
                "service_name": node.service_name
            },
            "timestamp": time.time()
        }
        
        # Cleanup old nodes
        now = time.time()
        ttl = self.config.heartbeat_interval * self.config.heartbeat_threshold
        keys_to_del = []
        for k, v in data.items():
            if now - v["timestamp"] > ttl:
                keys_to_del.append(k)
        for k in keys_to_del:
            del data[k]

        with open(self.file_path, "w") as f:
            json.dump(data, f)

    def _heartbeat_loop(self, node: Node):
        while not self._stop_event.is_set():
            self._register_node(node)
            time.sleep(self.config.heartbeat_interval)

    def get_service(self, service_name: str) -> List[Node]:
        if not os.path.exists(self.file_path):
            return []
            
        try:
            with open(self.file_path, "r") as f:
                content = f.read()
                if not content: return []
                data = json.loads(content)
        except:
            return []
            
        nodes = []
        now = time.time()
        ttl = self.config.heartbeat_interval * self.config.heartbeat_threshold
        
        for k, v in data.items():
            if v["node"]["service_name"] == service_name:
                if now - v["timestamp"] <= ttl:
                    n = v["node"]
                    nodes.append(Node(id=n["id"], host=n["host"], port=n["port"], service_name=n["service_name"]))
                    
        return nodes
