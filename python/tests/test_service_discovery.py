import pytest
from unittest.mock import MagicMock, patch
from mesh_lib.service_discovery import RedisServiceDiscovery
from mesh_lib.shared.types import ServiceDiscoveryConfig, Node

@pytest.fixture
def mock_redis():
    with patch("mesh_lib.service_discovery.redis_discovery.redis.Redis") as mock:
        yield mock

def test_service_discovery_init(mock_redis):
    redis_url = "redis://localhost:6379/0"
    config = ServiceDiscoveryConfig(redis_config={"url": redis_url})
    
    sd = RedisServiceDiscovery(config)
    
    # Verify Redis client initialization
    mock_redis.from_url.assert_called_with(redis_url)

def test_service_registration(mock_redis):
    config = ServiceDiscoveryConfig(redis_config={"url": "redis://mock"})
    
    # Mock the Redis client instance
    client_instance = MagicMock()
    mock_redis.from_url.return_value = client_instance
    
    sd = RedisServiceDiscovery(config)
    node = Node(id="node-1", host="localhost", port=8000, service_name="test-service")
    
    # Use patch to prevent actual threading if desired, or let it run briefly
    # Here we just want to check if the initial registration happened
    with patch("threading.Thread"):
        sd.register_service(node)
        
    client_instance.set.assert_called()
    args, kwargs = client_instance.set.call_args
    assert "service:test-service:node-1" in args[0]
    assert kwargs["ex"] == config.heartbeat_interval * config.heartbeat_threshold

def test_get_service(mock_redis):
    config = ServiceDiscoveryConfig(redis_config={"url": "redis://mock"})
    client_instance = MagicMock()
    mock_redis.from_url.return_value = client_instance
    
    sd = RedisServiceDiscovery(config)
    
    # Mock keys and get
    client_instance.keys.return_value = [b"service:test-service:node-1"]
    client_instance.get.return_value = b'{"id": "node-1", "host": "localhost", "port": 8000, "service_name": "test-service"}'
    
    nodes = sd.get_service("test-service")
    
    assert len(nodes) == 1
    assert nodes[0].id == "node-1"
    assert nodes[0].service_name == "test-service"
