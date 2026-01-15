import asyncio
import json
from typing import Callable, Awaitable, Dict, List
from mesh_lib.shared.types import Message, MeshConfig, Node
from mesh_lib.communication.h2_protocol import H2Protocol
from mesh_lib.abstract import ICommunication, Channel, IServiceDiscovery

class H2Channel(Channel):
    def __init__(self, protocol: H2Protocol, stream_id: int):
        self.protocol = protocol
        self.stream_id = stream_id
        self.protocol.ensure_stream_queue(stream_id)
        self.buffer = b''

    async def send(self, message: Message):
        payload = json.dumps({
            "function_name": message.function_name,
            "payload": message.payload
        }).encode('utf-8')
        length = len(payload)
        header = length.to_bytes(4, byteorder='big')
        self.protocol.send_data(self.stream_id, header + payload)

    async def receive(self) -> Message:
        # Read until we have at least 4 bytes for length
        while len(self.buffer) < 4:
            chunk = await self.protocol.read_stream(self.stream_id)
            if not chunk:
                if len(self.buffer) == 0:
                    raise Exception("Stream closed")
                raise Exception("Incomplete message received (header truncated)")
            self.buffer += chunk
        
        length = int.from_bytes(self.buffer[:4], byteorder='big')
        
        # Read until we have the full message
        while len(self.buffer) < 4 + length:
            chunk = await self.protocol.read_stream(self.stream_id)
            if not chunk:
                raise Exception("Incomplete message received (payload truncated)")
            self.buffer += chunk
            
        payload_data = self.buffer[4:4+length]
        self.buffer = self.buffer[4+length:]
        
        try:
            obj = json.loads(payload_data.decode('utf-8'))
            return Message(**obj)
        except Exception as e:
            print(f"Decode error: {e}")
            raise

    async def close(self):
        # End stream
        self.protocol.send_data(self.stream_id, b'', end_stream=True)


class H2Communication(ICommunication):
    def __init__(self, config: MeshConfig, service_discovery: IServiceDiscovery):
        self.config = config
        self.service_discovery = service_discovery
        self.listeners: Dict[str, Callable[[Channel], Awaitable[None]]] = {}
        self._server = None

    async def start(self):
        if self._server:
            return # Already running

        def protocol_factory():
             return H2Protocol(is_client=False, on_stream_received=self._on_server_stream)

        loop = asyncio.get_running_loop()
        self._server = await loop.create_server(
            protocol_factory,
            self.config.host,
            self.config.port
        )
        # Update config/port if bound dynamically (e.g. port 0)
        if self.config.port == 0 and self._server.sockets:
            self.config.port = self._server.sockets[0].getsockname()[1]
            
        print(f"H2 Server listening on {self.config.host}:{self.config.port}")
        # Server runs in background loop

    def _on_server_stream(self, stream_id: int, headers: List, protocol: H2Protocol):
        # Acknowledge stream with headers (Status 200)
        protocol.send_headers(stream_id, [(':status', '200')])
        
        # Parse headers to find target service
        service_name = None
        for k, v in headers:
            if k == b'x-service-name':
                service_name = v.decode('utf-8')
                break
        
        # Wrap in channel
        channel = H2Channel(protocol, stream_id)
        
        if service_name and service_name in self.listeners:
             asyncio.create_task(self.listeners[service_name](channel))
        else:
             print(f"Warning: No listener for service {service_name or 'unknown'}")
             # Should probably close stream or error?
             # For now just let it hang or close
             pass

    def listen_channel(self, service_name: str, callback: Callable[[Channel], Awaitable[None]]):
        self.listeners[service_name] = callback


    async def create_channel(self, service_name: str) -> Channel:
        # This generic method picks *any* node.
        # But Mesh wants to pick specific node.
        nodes = self.service_discovery.get_service(service_name)
        if not nodes:
             raise Exception(f"Service {service_name} not found")
        return await self.create_channel_to_node(nodes[0])

    async def create_channel_to_node(self, node: Node) -> Channel:
        loop = asyncio.get_running_loop()
        
        # Connect
        try:
             transport, protocol = await loop.create_connection(
                 lambda: H2Protocol(is_client=True),
                 node.host,
                 node.port
             )
        except Exception as e:
             raise Exception(f"Connection failed to {node.host}:{node.port} : {e}")

        # Start stream
        stream_id = protocol.conn.get_next_available_stream_id()
        protocol.send_headers(stream_id, [
            (':method', 'POST'),
            (':scheme', 'http'),
            (':path', '/channel'),
            (':authority', f'{node.host}:{node.port}'),
            ('x-service-name', node.service_name),
        ])
        
        return H2Channel(protocol, stream_id)
