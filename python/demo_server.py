import asyncio
import logging
from mesh_lib import Mesh
from mesh_lib.shared.types import MeshConfig, ServiceDiscoveryConfig

logging.basicConfig(level=logging.INFO)

async def main():
    # Monkeypatch for demo
    import mesh_lib.mesh
    from mesh_lib.service_discovery.file_discovery import FileServiceDiscovery
    mesh_lib.mesh.RedisServiceDiscovery = FileServiceDiscovery

    config = MeshConfig(
        service_discovery=ServiceDiscoveryConfig(
            redis_config={},
            heartbeat_interval=2,
            heartbeat_threshold=3
        ),
        host="127.0.0.1",
        port=0 # Dynamic
    )
    
    mesh = Mesh(config)
    await mesh.start()
    
    async def echo_handler(channel):
        print("Received connection!")
        while True:
            try:
                msg = await channel.receive()
                print(f"[Server] Received: {msg.payload}")
                await channel.send(msg) # Echo
            except Exception as e:
                print(f"Channel closed or error: {e}")
                break

    await mesh.register_service("echo-service", echo_handler)
    
    print("Server running... Press Ctrl+C to stop")
    # Keep alive
    await asyncio.Future()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
