# Mesh Lib (Node.js)

Node.js implementation of the Mesh communication library.

## Installation

Install via **GitHub Packages**:

1.  Create a `.npmrc` file in your project root with the following content. This allows you to use the `GITHUB_TOKEN` environment variable:
    ```ini
    @marketrix-ai:registry=https://npm.pkg.github.com
    //npm.pkg.github.com/:_authToken=${GITHUB_TOKEN}
    ```
2.  Install the package:
    ```bash
    npm install @marketrix-ai/mesh
    ```

## Usage

### 1. Configuration
Define your Redis connection and service details.

```typescript
import { Mesh, MeshConfig } from '@marketrix/mesh';

const config: MeshConfig = {
    redis: { host: 'localhost', port: 6379 }, // Shared Redis Config
    service_discovery: {
        heartbeat_interval: 2,
        heartbeat_threshold: 3
    },
    // host: '127.0.0.1', // Optional: Auto-detected if omitted
    port: 0 // 0 for random available port
};
```

### 2. Start Mesh
Initialize and start the mesh node.

```typescript
const mesh = new Mesh(config);
await mesh.start();
```

### 3. Register a Service (Server)
Register a service name to handle incoming connections.

```typescript
await mesh.registerService('my-service-name', {
    // 1. Streaming Handler
    onRequestChannel: async (channel) => {
        console.log(`Accepted connection`);
        try {
            for await (const msg of channel) {
                console.log('Received:', msg.payload);
                await channel.send({ function_name: 'reply', payload: 'Got it!' });
            }
        } catch (e) {
            console.error(e);
        }
    },
    // 2. Unary Handler (Request/Reply)
    onRequestReply: async (msg) => {
        console.log('Received Unary:', msg.payload);
        return { function_name: 'reply', payload: 'Got Unary!' };
    }
});
```

### 4. Connect to a Peer (Client)
Discover and connect to another service.

```typescript
const channel = await mesh.service('target-service-name').requestChannel('session-id-123');

await channel.send({ 
    function_name: 'greet', 
    payload: 'Hello World' 
});

// Reading messages (Async Iterator handles backpressure)
for await (const msg of channel) {
    console.log('Reply:', msg.payload);
    if (msg.payload === 'Hello World') break; // Exit loop to close
}

await channel.close();
```

### 5. Graceful Shutdown
Remember to close the mesh connection when your application exits.

```typescript
await mesh.close();
```

### 6. Async Iterators (Backpressure)
Mesh supports Async Iterators (`for await...of`) for consuming messages. This is the **recommended** way to read from a channel as it automatically handles backpressure: the sender will be slowed down if your processing loop is slower than the incoming data rate.

```typescript
for await (const msg of channel) {
    await processMessage(msg);
    // The next message is only requested after this line completes
}
```
