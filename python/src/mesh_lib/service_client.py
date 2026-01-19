from typing import Optional
from mesh_lib.shared.types import Node, Message
from mesh_lib.service_discovery import RedisServiceDiscovery
from mesh_lib.communication import H2Communication
from mesh_lib.shared.hashing import ConsistentHash
from mesh_lib.abstract import IChannel, IServiceClient

class ServiceClient(IServiceClient):
    def __init__(self, service_name: str, discovery: RedisServiceDiscovery, communication: H2Communication):
        self.service_name = service_name
        self.discovery = discovery
        self.communication = communication

    async def request_reply(self, session_id: str, message: Message) -> Message:
        target_node = await self._get_node_for_session(session_id)
        return await self.communication.send_unary(target_node, message)

    async def request_channel(self, session_id: str) -> IChannel:
        target_node = await self._get_node_for_session(session_id)
        # print(f"Mesh: Mapping session '{session_id}' -> Node {target_node.id}")
        return await self.communication.create_channel_to_node(target_node)

    async def _get_node_for_session(self, session_id: str) -> Node:
        nodes = self.discovery.get_service(self.service_name)
        if not nodes:
             raise Exception(f"No nodes found for service '{self.service_name}'")

        ch = ConsistentHash(nodes)
        target_node = ch.get_node(session_id)
        
        if not target_node:
             raise Exception("Failed to map session to node")
        
        return target_node
