import asyncio
import json
from typing import Callable, Awaitable, Dict, List, Union, Any
from mesh.shared.types import MeshConfig, Node
from mesh.communication.h2_protocol import H2Protocol
from mesh.abstract import ICommunication, IChannel, IServiceDiscovery

class H2Channel(IChannel):
    def __init__(self, protocol: H2Protocol, stream_id: int):
        self.protocol = protocol
        self.stream_id = stream_id
        self.protocol.ensure_stream_queue(stream_id)
        self.buffer = b''

    async def send(self, message: Any):
        payload = json.dumps(message).encode('utf-8')
        length = len(payload)
        header = length.to_bytes(4, byteorder='big')
        self.protocol.send_data(self.stream_id, header + payload)

    async def receive(self) -> Any:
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
            return obj
        except Exception as e:
            print(f"Decode error: {e}")
            raise

    async def close(self):
        # End stream
        self.protocol.send_data(self.stream_id, b'', end_stream=True)

    async def __aiter__(self):
        while True:
            try:
                msg = await self.receive()
                yield msg
            except Exception as e:
                # Check for stream closed messages
                # In receive(): raise Exception("Stream closed") or "Incomplete message... closed"
                msg_str = str(e).lower()
                if "stream closed" in msg_str or "incomplete" in msg_str:
                    return
                raise e

    def on_data(self, handler: Callable[[Any], Awaitable[None]]) -> None:
        async def loop():
            async for msg in self:
                await handler(msg)
        asyncio.create_task(loop())


class H2Communication(ICommunication):
    def __init__(self, config: MeshConfig, service_discovery: IServiceDiscovery):
        self.config = config
        self.service_discovery = service_discovery
        self.listeners: Dict[str, Callable[[IChannel], Awaitable[None]]] = {}
        self.unary_listeners: Dict[str, Callable[[Any], Awaitable[Any]]] = {}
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
        # Parse headers
        service_name = None
        path = None
        for k, v in headers:
            if k == b'x-service-name':
                service_name = v.decode('utf-8')
            elif k == b':path':
                path = v.decode('utf-8')
        
        if path == '/unary':
             self._handle_unary(stream_id, service_name, protocol)
        else:
             self._handle_channel(stream_id, service_name, protocol)

    def _handle_unary(self, stream_id: int, service_name: str, protocol: H2Protocol):
        # Acknowledge stream
        protocol.send_headers(stream_id, [(':status', '200')])
        
        if service_name and service_name in self.unary_listeners:
            async def process():
                channel = H2Channel(protocol, stream_id)
                try:
                    msg = await channel.receive()
                    response = await self.unary_listeners[service_name](msg)
                    await channel.send(response)
                except Exception as e:
                    print(f"Unary error: {e}")
                finally:
                    await channel.close()
            
            asyncio.create_task(process())
        else:
            print(f"Warning: No unary listener for service {service_name or 'unknown'}")
            protocol.send_data(stream_id, b'', end_stream=True)

    def _handle_channel(self, stream_id: int, service_name: str, protocol: H2Protocol):
        protocol.send_headers(stream_id, [(':status', '200')])
        channel = H2Channel(protocol, stream_id)
        
        if service_name and service_name in self.listeners:
             asyncio.create_task(self.listeners[service_name](channel))
        else:
             print(f"Warning: No listener for service {service_name or 'unknown'}")
             pass

    def listen_channel(self, service_name: str, callback: Callable[[IChannel], Awaitable[None]]):
        self.listeners[service_name] = callback

    def listen_unary(self, service_name: str, callback: Callable[[Any], Awaitable[Any]]):
        self.unary_listeners[service_name] = callback

    async def create_channel(self, target: Union[str, Node]) -> IChannel:
        if isinstance(target, str):
            service_name = target
            nodes = self.service_discovery.get_service(service_name)
            if not nodes:
                raise Exception(f"Service {service_name} not found")
            node = nodes[0]
        elif isinstance(target, Node):
            node = target
        else:
            raise ValueError(f"Invalid target type {type(target)}")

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

    async def send_unary(self, node: Node, message: Any) -> Any:
        loop = asyncio.get_running_loop()
        try:
             transport, protocol = await loop.create_connection(
                 lambda: H2Protocol(is_client=True),
                 node.host,
                 node.port
             )
        except Exception as e:
             raise Exception(f"Connection failed to {node.host}:{node.port} : {e}")

        stream_id = protocol.conn.get_next_available_stream_id()
        protocol.send_headers(stream_id, [
            (':method', 'POST'),
            (':scheme', 'http'),
            (':path', '/unary'),
            (':authority', f'{node.host}:{node.port}'),
            ('x-service-name', node.service_name),
        ])
        
        channel = H2Channel(protocol, stream_id)
        try:
            await channel.send(message)
            return await channel.receive()
        finally:
            await channel.close()
            transport.close()
