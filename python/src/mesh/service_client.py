from typing import Optional, Any
from mesh.shared.types import Node
from mesh.service_discovery import RedisServiceDiscovery
from mesh.abstract import IChannel, IServiceClient, ICommunication

class ServiceClient(IServiceClient):
    def __init__(self, service_name: str, discovery: RedisServiceDiscovery, communication: ICommunication):
        self.service_name = service_name
        self.discovery = discovery
        self.communication = communication

    async def request_reply(self, session_id: str, message: Any) -> Any:
        target_node = await self._get_node_for_session(session_id)
        return await self.communication.send_unary(target_node, message, {'x-session-id': session_id})

    async def request_channel(self, session_id: str) -> IChannel:
        target_node = await self._get_node_for_session(session_id)
        # print(f"Mesh: Mapping session '{session_id}' -> Node {target_node.id}")
        return await self.communication.create_channel(target_node, {'x-session-id': session_id})

    async def _get_node_for_session(self, session_id: str) -> Node:
        nodes = self.discovery.get_service(self.service_name)
        if not nodes:
             raise Exception(f"No nodes found for service '{self.service_name}'")

        ch = ConsistentHash(nodes)
        target_node = ch.get_node(session_id)
        
        if not target_node:
             raise Exception("Failed to map session to node")
        
        return target_node
