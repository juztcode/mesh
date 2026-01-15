import asyncio
import uuid
from typing import Optional, List
from mesh_lib.shared.types import MeshConfig, Node, Message
from mesh_lib.service_discovery import RedisServiceDiscovery
from mesh_lib.communication import H2Communication
from mesh_lib.shared.hashing import ConsistentHash
from mesh_lib.abstract import IMesh, Channel

class Mesh(IMesh):
    def __init__(self, config: MeshConfig):
        self.config = config
        self.service_discovery = RedisServiceDiscovery(config.service_discovery)
        self.communication = H2Communication(config, self.service_discovery)
        self._node_id = str(uuid.uuid4())
        self._node: Optional[Node] = None

    async def start(self):
        """
        Start the communication server.
        """
        await self.communication.start()
        # Start a background task to keep the process alive or handle signals? 
        # For now, just starts the asyncio server.

    async def register_service(self, service_name: str, callback):
        """
        Register this instance as a provider of `service_name` and set the handler.
        """
        # Set handler
        self.listen_channel(service_name, callback)

        # Register service info
        # We create a new Node entry for each service we register
        node = Node(
            id=self._node_id, # Same ID for same process? Or suffix? Maybe same ID is fine if keys include service name.
            host=self.config.host,
            port=self.config.port, # Ensure start() was called or handle ordering. 
            # If start() not called, port might be 0.
            # Ideally start() is called first.
            service_name=service_name
        )
        
        # Register with SD
        self.service_discovery.register_service(node)
        print(f"Mesh: Registered service '{service_name}' on {node.host}:{node.port} (ID: {node.id})")

    async def request_channel(self, service_name: str, session_id: str) -> Channel:
        """
        Get a channel to a service instance, selected via consistent hashing on session_id.
        """
        nodes = self.service_discovery.get_service(service_name)
        if not nodes:
            raise Exception(f"No nodes found for service '{service_name}'")
        
        ch = ConsistentHash(nodes)
        target_node = ch.get_node(session_id)
        
        if not target_node:
             raise Exception("Failed to map session to node")
             
        print(f"Mesh: Mapping session '{session_id}' -> Node {target_node.id} ({target_node.host}:{target_node.port})")
        
        return await self.communication.create_channel_to_node(target_node) # Need to expose this or use logic

    def listen_channel(self, service_name: str, callback):
        self.communication.listen_channel(service_name, callback)

    async def close(self):
        # Shutdown logic
        pass
