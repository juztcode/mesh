
import asyncio
import json
import grpc
from typing import Callable, Awaitable, Dict, Any, Union, AsyncIterator
from mesh.shared.types import MeshConfig, Node
from mesh.abstract import ICommunication, IChannel, IServiceDiscovery
import mesh.proto.mesh_pb2 as mesh_pb2
import mesh.proto.mesh_pb2_grpc as mesh_pb2_grpc

class GrpcChannel(IChannel):
    def __init__(self, incoming_iterator: AsyncIterator[mesh_pb2.MeshMessage], outgoing_queue: asyncio.Queue):
        self.incoming = incoming_iterator
        self.outgoing = outgoing_queue
        self.closed = False

    async def send(self, message: Any):
        if self.closed:
             raise Exception("Channel closed")
        try:
            payload_bytes = json.dumps(message).encode('utf-8')
            msg = mesh_pb2.MeshMessage(payload=payload_bytes)
            await self.outgoing.put(msg)
        except Exception as e:
            print(f"[GrpcChannel] Send error: {e}")
            raise

    async def receive(self) -> Any:
        try:
            # incoming is an AsyncIterator or Call that supports read()
            # For UnaryCall or Stream it might differ.
            # Client side Send returns StreamStreamCall which implements AsyncIterator?
            # Actually for grpc.aio, it should be async for msg in call:
            # But here we need manual pull.
            # call.read() is the standard way for aio streams.
            # Check if it has read() method (Client Call)
            if hasattr(self.incoming, 'read'):
                msg = await self.incoming.read()
            else:
                # Assume AsyncIterator (Server Iterator)
                msg = await self.incoming.__anext__()
            if msg is grpc.aio.EOF:
                 self.closed = True
                 raise Exception("Channel closed")
            payload_data = msg.payload
            obj = json.loads(payload_data.decode('utf-8'))
            return obj
        except StopAsyncIteration:
            self.closed = True
            raise Exception("Channel closed")
        except grpc.aio.AioRpcError as e:
            self.closed = True
            if e.code() == grpc.StatusCode.CANCELLED or e.code() == grpc.StatusCode.UNAVAILABLE:
                 raise Exception("Channel closed")
            raise
        except Exception as e:
            print(f"[GrpcChannel] Receive error: {e}")
            raise e

    async def close(self):
        self.closed = True
        # To close the stream, we can push a sentinel or just stop yielding?
        # If we are the client sending stream, ending the generator closes our side.
        # If we are the server, returning from the handler closes the stream.
        # Here we just put None to signal end of stream if the generator handles it.
        await self.outgoing.put(None) 

    async def __aiter__(self):
        while not self.closed:
            try:
                msg = await self.receive()
                yield msg
            except Exception as e:
                msg_str = str(e).lower()
                if "channel closed" in msg_str or "stream closed" in msg_str:
                    return
                raise e

    async def on_data(self, handler: Callable[[Any], Awaitable[None]]):
        async for msg in self:
            await handler(msg)


class MeshServiceServicer(mesh_pb2_grpc.MeshServiceServicer):
    def __init__(self, comm: 'GrpcCommunication'):
        self.comm = comm

    async def Send(self, request_iterator, context):
        # Extract metadata
        # context.invocation_metadata() is a list of tuples
        metadata = dict(context.invocation_metadata())
        service_name = metadata.get('x-service-name')

        if service_name and service_name in self.comm.listeners:
            outgoing_queue = asyncio.Queue()
            
            # Create channel
            channel = GrpcChannel(request_iterator, outgoing_queue)
            
            # Notify listener
            asyncio.create_task(self.comm.listeners[service_name](channel, metadata))

            # Stream outgoing messages back to client
            while True:
                msg = await outgoing_queue.get()
                if msg is None:
                    break
                yield msg
        else:
             print(f"[gRPC] No listener for service {service_name}")
             # Terminates the stream
             return

    async def Unary(self, request, context):
        metadata = dict(context.invocation_metadata())
        service_name = metadata.get('x-service-name')
        
        if service_name and service_name in self.comm.unary_listeners:
             try:
                 obj = json.loads(request.payload.decode('utf-8'))
                 response_obj = await self.comm.unary_listeners[service_name](obj, metadata)
                 
                 payload = json.dumps(response_obj).encode('utf-8')
                 return mesh_pb2.MeshMessage(payload=payload)
             except Exception as e:
                 print(f"[gRPC] Unary error: {e}")
                 context.set_code(grpc.StatusCode.INTERNAL)
                 context.set_details(str(e))
                 return mesh_pb2.MeshMessage()
        else:
             context.set_code(grpc.StatusCode.NOT_FOUND)
             context.set_details(f"Service {service_name} not found")
             return mesh_pb2.MeshMessage()


class GrpcCommunication(ICommunication):
    def __init__(self, config: MeshConfig, service_discovery: IServiceDiscovery):
        self.config = config
        self.service_discovery = service_discovery
        self.service_discovery = service_discovery
        self.listeners: Dict[str, Callable[[IChannel, Dict[str, str]], Awaitable[None]]] = {}
        self.unary_listeners: Dict[str, Callable[[Any, Dict[str, str]], Awaitable[Any]]] = {}
        self._server = None

    async def start(self):
        if self._server:
            return

        self._server = grpc.aio.server()
        mesh_pb2_grpc.add_MeshServiceServicer_to_server(
            MeshServiceServicer(self), self._server
        )
        
        address = f'[::]:{self.config.port}'
        port = self._server.add_insecure_port(address)
        
        if self.config.port == 0:
             self.config.port = port

        print(f"[gRPC] Listening on port {self.config.port}")
        await self._server.start()

        # Keep running? grpc.aio.server runs in background. 
        # But if main program exits, it stops. 
        # Mesh start() usually returns. The server keeps running attached to loop.

    def listen_channel(self, service_name: str, callback: Callable[[IChannel, Dict[str, str]], Awaitable[None]]):
        self.listeners[service_name] = callback

    def listen_unary(self, service_name: str, callback: Callable[[Any, Dict[str, str]], Awaitable[Any]]):
        self.unary_listeners[service_name] = callback

    async def create_channel(self, target: Union[str, Node], metadata: Dict[str, str] = None) -> IChannel:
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

        channel_creds = grpc.aio.insecure_channel(f'{node.host}:{node.port}')
        stub = mesh_pb2_grpc.MeshServiceStub(channel_creds)
        
        outgoing_queue = asyncio.Queue()
        
        async def request_generator():
            while True:
                msg = await outgoing_queue.get()
                if msg is None:
                     return
                yield msg
        
        metadata_list = [('x-service-name', node.service_name)]
        if metadata:
            for k, v in metadata.items():
                metadata_list.append((k, v))
        
        response_iterator = stub.Send(request_generator(), metadata=metadata_list)
        
        return GrpcChannel(response_iterator, outgoing_queue)

    async def send_unary(self, node: Node, message: Any, metadata: Dict[str, str] = None) -> Any:
        channel_creds = grpc.aio.insecure_channel(f'{node.host}:{node.port}')
        stub = mesh_pb2_grpc.MeshServiceStub(channel_creds)
        
        try:
             payload = json.dumps(message).encode('utf-8')
             req = mesh_pb2.MeshMessage(payload=payload)
             metadata_list = [('x-service-name', node.service_name)]
             if metadata:
                for k, v in metadata.items():
                    metadata_list.append((k, v))
             
             resp = await stub.Unary(req, metadata=metadata_list)
             
             obj = json.loads(resp.payload.decode('utf-8'))
             return obj
        finally:
             await channel_creds.close()

    async def close(self):
        if self._server:
             await self._server.stop(grace=5)
