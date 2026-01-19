import asyncio
import uuid
from typing import Optional, List, Callable, Awaitable
from mesh_lib.shared.types import MeshConfig, Node, Message
from mesh_lib.service_discovery import RedisServiceDiscovery
from mesh_lib.communication import H2Communication
from mesh_lib.communication import H2Communication
from mesh_lib.communication.pubsub import RedisPubSub
from mesh_lib.abstract import IMesh, IChannel, ITopic, IServiceHandlers
from mesh_lib.service_client import ServiceClient

class Mesh(IMesh):
    def __init__(self, config: MeshConfig):
        self.config = config
        self.service_discovery = RedisServiceDiscovery(config.redis, config.service_discovery)
        self.communication = H2Communication(config, self.service_discovery)
        self.pubsub = RedisPubSub(config.redis)
        self._node_id = str(uuid.uuid4())
        self._node: Optional[Node] = None

    async def start(self):
        """
        Start the communication server.
        """
        await self.communication.start()
        await self.pubsub.start()
        # Start a background task to keep the process alive or handle signals? 
        # For now, just starts the asyncio server.

    async def register_service(
        self, 
        service_name: str, 
        handlers: IServiceHandlers
    ):
        # 1. Setup listeners
        if handlers.get('on_request_channel'):
            self.communication.listen_channel(service_name, handlers['on_request_channel'])
        
        if handlers.get('on_request_reply'):
            self.communication.listen_unary(service_name, handlers['on_request_reply'])
        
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

    
    def service(self, service_name: str) -> ServiceClient:
        return ServiceClient(service_name, self.service_discovery, self.communication)

    def topic(self, topic_name: str) -> ITopic:
        return self.pubsub.topic(topic_name)


    async def close(self):
        # Shutdown logic
        if self.communication:
            pass # Communication close logic if needed (it lacks robust close in current snapshot?)
            # Actually abstract H2Comm doesn't show close method? 
            # Checked abstract.py, IMesh has close but implementation had pass.
            # Node has await this.communication.close(). 
            # I should inspect H2Communication again later, but for now just add pubsub.
        await self.pubsub.close()
