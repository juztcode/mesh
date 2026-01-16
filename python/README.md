# Mesh Lib (Python)

Python implementation of the Mesh communication library.

## Installation

## Installation

## Installation

Install via **GitHub Packages** (PyPI Registry):

1.  Create or update your `pip.conf` (e.g., `~/.pip/pip.conf` or inside your virtualenv) with the following content.
    Replace `YOUR_GITHUB_TOKEN` with a Personal Access Token with `read:packages` scope.

    ```ini
    [global]
    extra-index-url = https://YOUR_GITHUB_TOKEN@pypi.pkg.github.com/marketrix-ai/simple/
    ```

    *Note: Putting tokens in files can be a security risk. Ensure appropriate file permissions (`chmod 600`).*

2.  Install the package:
    ```bash
    pip install marketrix-ai-mesh
    ```

## Usage

### 1. Configuration
Define your Redis connection and service details.

```python
from mesh_lib import Mesh
from mesh_lib.shared.types import MeshConfig, ServiceDiscoveryConfig, Message

config = MeshConfig(
    service_discovery=ServiceDiscoveryConfig(
        redis_config={"host": "localhost", "port": 6379},
        heartbeat_interval=2,
        heartbeat_threshold=3
    ),
    host="127.0.0.1", # Your local IP/Host
    port=0 # 0 for random available port
)
```

### 2. Start Mesh
Initialize and start the mesh node.

```python
import asyncio

async def main():
    mesh = Mesh(config)
    await mesh.start()
    
    # ... your application logic ...
    
    await mesh.close()

if __name__ == "__main__":
    asyncio.run(main())
```

### 3. Register a Service (Server)
Register a service name to handle incoming connections.

```python
async def stream_handler(channel):
    print("Accepted connection")
    while True:
        try:
            msg = await channel.receive()
            print(f"Received: {msg.payload}")
            response = Message(function_name="reply", payload="Got it!")
            await channel.send(response)
        except Exception:
            break

async def unary_handler(msg):
    print(f"Received Unary: {msg.payload}")
    return Message(function_name="reply", payload="Got Unary!")

await mesh.register_service("my-service-name", 
    on_request_channel=stream_handler,
    on_request_reply=unary_handler
)
```

### 4. Connect to a Peer (Client)
Discover and connect to another service.

```python
channel = await mesh.request_channel("target-service-name", "session-id-123")

out_msg = Message(function_name="greet", payload="Hello World")
await channel.send(out_msg)

reply = await channel.receive()
print(f"Reply: {reply.payload}")

await channel.close()
```
