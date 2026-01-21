import pytest
import asyncio
from unittest.mock import MagicMock
from mesh.communication import H2Communication
from mesh.abstract import Channel, IServiceDiscovery
from mesh.communication import H2Communication
from mesh.abstract import Channel, IServiceDiscovery
from mesh import MeshConfig, ServiceDiscoveryConfig, Node

class MockServiceDiscovery(IServiceDiscovery):
    def __init__(self, nodes_map):
        self.nodes_map = nodes_map
        
    def register_service(self, node):
        pass
        
    def get_service(self, service_name):
        return self.nodes_map.get(service_name, [])

def get_free_port():
    import socket
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(('localhost', 0))
    port = s.getsockname()[1]
    s.close()
    return port

@pytest.mark.asyncio
async def test_h2_communication_full_duplex():
    port = get_free_port()
    host = "localhost"
    service_name = "test-h2-service"
    node = Node(id="node-1", host=host, port=port, service_name=service_name)
    
    discovery = MockServiceDiscovery({service_name: [node]})
    config = MeshConfig(
        service_discovery=ServiceDiscoveryConfig(redis_config={}),
        host=host,
        port=port
    )
    
    # Server Setup
    server_comm = H2Communication(config, discovery)
    
    # Client Setup
    client_comm = H2Communication(config, discovery)

    # Server Logic: Echo back
    async def server_handler(channel: Channel):
        msg = await channel.receive()
        # Echo
        # Echo
        response = {"function_name": "echo", "payload": msg["payload"]}
        await channel.send(response)
        
    server_comm.listen_channel(service_name, server_handler)
    await server_comm.start()
    
    # Update node port if it was 0
    node.port = server_comm.config.port
    await asyncio.sleep(0.1)

    # Client Logic
    channel = await client_comm.create_channel(service_name)
    request = {"function_name": "hello", "payload": "world"}
    
    await channel.send(request)
    response = await channel.receive()
    
    assert response["payload"] == "world"
    assert response["function_name"] == "echo"
    
    # Cleanup
    if server_comm._server:
        server_comm._server.close()
        await server_comm._server.wait_closed()
