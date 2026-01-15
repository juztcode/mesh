import asyncio
import uuid
from typing import Optional, List, Callable, Awaitable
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

    async def register_service(
        self, 
        service_name: str, 
        on_request_channel: Optional[Callable[[Channel], Awaitable[None]]] = None,
        on_request_reply: Optional[Callable[[Message], Awaitable[Message]]] = None
    ):
        # 1. Setup listeners
        if on_request_channel:
            self.communication.listen_channel(service_name, on_request_channel)
        
        if on_request_reply:
            self.communication.listen_unary(service_name, on_request_reply)
        
        # 2. Register with SD
        node = Node(
            id=self._node_id,
            host=self.config.host,
            port=self.config.port,
            service_name=service_name
        )
        
        # Register with SD
        self.service_discovery.register_service(node)
        print(f"Mesh: Registered service '{service_name}' on {node.host}:{node.port} (ID: {node.id})")

    async def request_channel(self, service_name: str, session_id: str) -> Channel:
        target_node = await self._get_node_for_session(service_name, session_id)
        print(f"Mesh: Mapping session '{session_id}' -> Node {target_node.id}")
        return await self.communication.create_channel_to_node(target_node)

    async def request_reply(self, service_name: str, session_id: str, message: Message) -> Message:
        target_node = await self._get_node_for_session(service_name, session_id)
        # print(f"Mesh: Routing unary request '{session_id}' -> Node {target_node.id}")
        return await self.communication.send_unary(target_node, message)

    async def _get_node_for_session(self, service_name: str, session_id: str) -> Node:
        nodes = self.service_discovery.get_service(service_name)
        if not nodes:
             raise Exception(f"No nodes found for service '{service_name}'")

        ch = ConsistentHash(nodes)
        target_node = ch.get_node(session_id)
        
        if not target_node:
             raise Exception("Failed to map session to node")
        
        return target_node

    def listen_channel(self, service_name: str, callback):
        self.communication.listen_channel(service_name, callback)

    async def close(self):
        # Shutdown logic
        pass
