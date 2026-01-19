import pytest
import asyncio
from mesh_lib import Mesh, MeshConfig, ServiceDiscoveryConfig

@pytest.mark.asyncio
async def test_pubsub_integration():
    # Create two mesh instances (publisher and subscriber)
    # MUST use separate config objects because start() mutates config.port when 0 is used
    config1 = MeshConfig(
        redis={"host": "localhost", "port": 6379},
        service_discovery=ServiceDiscoveryConfig(),
        host="localhost",
        port=0
    )
    config2 = MeshConfig(
        redis={"host": "localhost", "port": 6379},
        service_discovery=ServiceDiscoveryConfig(),
        host="localhost",
        port=0
    )

    mesh_sub = Mesh(config1)
    mesh_pub = Mesh(config2)
    
    await mesh_sub.start()
    await mesh_pub.start()
    
    topic_name = "test-python-topic"
    received_messages = []
    
    # Subscribe handler
    def handler(msg):
        print(f"Handler received: {msg}")
        received_messages.append(msg)
        
    # Subscribe
    await mesh_sub.topic(topic_name).subscribe(handler)
    
    # Wait for subscription to propagate (Redis PubSub)
    await asyncio.sleep(0.5)
    
    # Publish
    payload = {"data": "hello world"}
    await mesh_pub.topic(topic_name).publish(payload)
    
    # Wait for message
    await asyncio.sleep(0.5)
    
    # Assert
    assert len(received_messages) == 1
    assert received_messages[0] == payload
    
    # Unsubscribe
    await mesh_sub.topic(topic_name).unsubscribe(handler)
    
    # Publish again - should not receive
    await mesh_pub.topic(topic_name).publish({"data": "should miss"})
    await asyncio.sleep(0.2)
    
    assert len(received_messages) == 1
    
    # Cleanup
    await mesh_sub.close()
    await mesh_pub.close()
