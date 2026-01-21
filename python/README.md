# Mesh Lib (Python)

Python implementation of the Mesh communication library.

## Installation

Install via **pip**:

```bash
pip install marketrix-ai-mesh
```

## Usage

### 1. Configuration
Define your Redis connection and service details.

```python
from mesh import Mesh, MeshConfig, ServiceDiscoveryConfig

config = MeshConfig(
    redis={"host": "localhost", "port": 6379}, # Shared Redis Config
    service_discovery=ServiceDiscoveryConfig(
        heartbeat_interval=2,
        heartbeat_threshold=3
    ),
    # host="127.0.0.1", # Optional: Auto-detected if omitted
    port=0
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
    print("Accepted connection")
    try:
        async for msg in channel:
            print(f"Received: {msg.payload}")
            response = Message(function_name="reply", payload="Got it!")
            await channel.send(response)
    except Exception:
        pass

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
channel = await mesh.service("target-service-name").request_channel("session-id-123")

out_msg = Message(function_name="greet", payload="Hello World")
await channel.send(out_msg)

# Reading messages (Async Iterator handles backpressure)
async for msg in channel:
    print(f"Reply: {msg.payload}")
    if msg.payload == "Hello World": break # Exit loop to close

await channel.close()
```

### 5. Async Iterators (Backpressure)
Mesh supports Async Iterators (`async for ... in`) for consuming messages. This is the **recommended** way to read from a channel as it automatically handles backpressure.

```python
async for msg in channel:
    await process_message(msg)
    # The next message is consumed only after the loop body finishes
```
