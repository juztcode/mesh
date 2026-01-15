import hashlib
from typing import List, Optional
from mesh_lib.shared.types import Node

class ConsistentHash:
    def __init__(self, nodes: List[Node], replicas: int = 100):
        self.replicas = replicas
        self.ring = {}
        self.sorted_keys = []
        self.nodes_map = {} # node_id -> Node

        for node in nodes:
            self.add_node(node)

    def add_node(self, node: Node):
        self.nodes_map[node.id] = node
        for i in range(self.replicas):
            key = self._hash(f"{node.id}:{i}")
            self.ring[key] = node.id
            self.sorted_keys.append(key)
        self.sorted_keys.sort()

    def remove_node(self, node_id: str):
        if node_id not in self.nodes_map:
            return
        del self.nodes_map[node_id]
        
        # Rebuild ring for simplicity or remove specific keys
        new_ring = {}
        new_keys = []
        for key, n_id in self.ring.items():
            if n_id != node_id:
                new_ring[key] = n_id
                new_keys.append(key)
        self.ring = new_ring
        self.sorted_keys = sorted(new_keys)

    def get_node(self, key: str) -> Optional[Node]:
        if not self.ring:
            return None
        
        hash_val = self._hash(key)
        
        # Binary search could be used here for efficiency, 
        # but linear scan of sorted keys is fine for small N.
        # Actually bisect is better.
        import bisect
        idx = bisect.bisect(self.sorted_keys, hash_val)
        
        if idx == len(self.sorted_keys):
            idx = 0
            
        node_id = self.ring[self.sorted_keys[idx]]
        return self.nodes_map.get(node_id)

    def _hash(self, key: str) -> int:
        return int(hashlib.md5(key.encode('utf-8')).hexdigest(), 16)
