import pytest
import time
import socket
from unittest.mock import MagicMock
from mesh_lib.communication import SocketCommunication
from mesh_lib.types import ServiceConfig, Message, Node
from mesh_lib.service_discovery.abstract import IServiceDiscovery

class MockServiceDiscovery(IServiceDiscovery):
    def __init__(self, nodes_map):
        self.nodes_map = nodes_map
        
    def register_service(self, node):
        pass
        
    def get_service(self, service_name):
        return self.nodes_map.get(service_name, [])

def get_free_port():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(('', 0))
    port = s.getsockname()[1]
    s.close()
    return port

def test_socket_communication_integration():
    # Setup
    port = get_free_port()
    host = "localhost"
    service_name = "test-socket-service"
    node = Node(id="node-1", host=host, port=port, service_name=service_name)
    
    # Mock Discovery to return our own node
    discovery = MockServiceDiscovery({service_name: [node]})
    
    config = ServiceConfig()
    comm = SocketCommunication(config, discovery)
    
    # Capture received messages
    received = []
    def callback(msg):
        received.append(msg)
        
    comm.register_listener(service_name, callback)
    
    # Start Server
    comm.start_listening(node)
    
    # Allow server to start
    time.sleep(0.5)
    
    # Send Message
    msg = Message(service_name=service_name, function_name="test_func", payload={"foo": "bar"})
    comm.send(msg)
    
    # Wait for processing
    time.sleep(0.5)
    
    assert len(received) == 1
    assert received[0].service_name == service_name
    assert received[0].payload == {"foo": "bar"}
    
    # Verify persistence (check internal cache)
    key = f"{host}:{port}"
    assert key in comm._connections
    
    # Cleanup (not strictly necessary for test, but good practice)
    # comm._server.shutdown() # Ideally we'd have a stop method
