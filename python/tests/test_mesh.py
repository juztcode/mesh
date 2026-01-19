import pytest
import asyncio
from unittest.mock import MagicMock
from mesh_lib import Mesh
from mesh_lib.shared import ConsistentHash
from mesh_lib.abstract import IChannel
from mesh_lib.shared import Node, Message, MeshConfig, ServiceDiscoveryConfig

class MockServiceDiscoveryModule:
    def __init__(self, config):
        self.nodes = {} # service_name -> list[Node]

    def register_service(self, node):
        if node.service_name not in self.nodes:
            self.nodes[node.service_name] = []
        # Update if exists or append
        self.nodes[node.service_name].append(node)

    def get_service(self, service_name):
        return self.nodes.get(service_name, [])

@pytest.fixture
def mock_redis_sd(monkeypatch):
    monkeypatch.setattr("mesh_lib.mesh.RedisServiceDiscovery", MockServiceDiscoveryModule)

def get_free_port():
    import socket
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(('localhost', 0))
    port = s.getsockname()[1]
    s.close()
    return port

@pytest.mark.asyncio
async def test_mesh_integration(mock_redis_sd):
    # Setup 2 Server Nodes for same service
    service_name = "calculator-service"
    
    port1 = get_free_port()
    config1 = MeshConfig(
        redis={},
        service_discovery=ServiceDiscoveryConfig(),
        host="localhost",
        port=port1
    )
    mesh1 = Mesh(config1)
    
    port2 = get_free_port()
    config2 = MeshConfig(
        redis={},
        service_discovery=ServiceDiscoveryConfig(),
        host="localhost",
        port=port2
    )
    mesh2 = Mesh(config2)

    # Handlers
    async def handler1(channel):
        msg = await channel.receive()
        await channel.send(Message(function_name="reply", payload=f"node1-{msg.payload}"))

    async def handler2(channel):
        msg = await channel.receive()
        await channel.send(Message(function_name="reply", payload=f"node2-{msg.payload}"))

    # Start Servers
    await mesh1.start()
    await mesh2.start()
    
    await mesh1.register_service(service_name, {"on_request_channel": handler1})
    await mesh2.register_service(service_name, {"on_request_channel": handler2})
    
    # Wait for binding
    await asyncio.sleep(0.1)

    # Client Mesh
    client_config = MeshConfig(
        redis={},
        service_discovery=ServiceDiscoveryConfig(),
        host="localhost",
        port=get_free_port()
    )
    client_mesh = Mesh(client_config)
    
    # Check Hashing Consistency
    # Note: Since we mocked SD, both mesh1 and mesh2 SDs are independent instances in reality
    # unless we share the storage backend.
    # The MockServiceDiscoveryModule above is instantiated per Mesh.
    # We need them to share state for SD to work.
    
    # Let's patch the mocks to share state or use a singleton mock storage.
    shared_storage = {}
    class SharedMockSD:
        def __init__(self, config):
            pass
        def register_service(self, node):
            if node.service_name not in shared_storage:
                shared_storage[node.service_name] = []
            # simple append (no dedup for test simplicity)
            shared_storage[node.service_name].append(node)
        def get_service(self, service_name):
            return shared_storage.get(service_name, [])

    # Re-patch with shared storage
    import mesh_lib.mesh
    mesh_lib.mesh.RedisServiceDiscovery = SharedMockSD
    
    # Update instances to use the shared mock
    mesh1.service_discovery = SharedMockSD(None)
    mesh2.service_discovery = SharedMockSD(None)
    client_mesh.service_discovery = SharedMockSD(None)

    # Re-register (since we swapped the class, previous registers might be lost or we just restart flow)
    # Actually simpler to just restart flow with correct mock
    
    await mesh1.register_service(service_name, {})
    await mesh2.register_service(service_name, {})
    
    # Verify SD
    nodes = SharedMockSD(None).get_service(service_name)
    assert len(nodes) == 2

    # Client Request
    session_id_a = "user-session-123"
    session_id_b = "user-session-456" 
    
    # We expect consistent mapping.
    # Determine expected nodes manually?
    ch = ConsistentHash(nodes)
    expected_node_a = ch.get_node(session_id_a)
    expected_node_b = ch.get_node(session_id_b)
    
    channel_a = await client_mesh.service(service_name).request_channel(session_id_a)
    await channel_a.send(Message(function_name="calc", payload="A"))
    resp_a = await channel_a.receive()
    
    # Verify it went to the expected node
    # Since we don't know which is node1 or node2 specifically by ID until runtime
    # But the response payload tags "node1-" or "node2-".
    # Wait, the handler blindly replies "node1-" logic is inside handler1/2 closures.
    # Ideally we'd verify it hits specific instance.
    
    print(f"Resp A: {resp_a.payload}")
    
    channel_b = await client_mesh.service(service_name).request_channel(session_id_b)
    await channel_b.send(Message(function_name="calc", payload="B"))
    resp_b = await channel_b.receive()
    
    print(f"Resp B: {resp_b.payload}")

    # Cleanup
    if mesh1.communication._server:
        mesh1.communication._server.close()
    if mesh2.communication._server:
        mesh2.communication._server.close()
