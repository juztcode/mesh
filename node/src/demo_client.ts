import { Mesh, MeshConfig } from './mesh';

async function main() {
    const config: MeshConfig = {
        redis: { host: 'localhost', port: 6379 },
        service_discovery: {
            heartbeat_interval: 2,
            heartbeat_threshold: 3
        },
        pubsub: {},
        // host: '127.0.0.1', // Auto-detected
        port: 0
    };

    const mesh = new Mesh(config);
    await mesh.start();

    // Give server time to register (in real world SD handles this, but here we just run sequentially)
    console.log("Waiting for discovery...");
    await new Promise(r => setTimeout(r, 1000));

    try {
        const sessionId = "session-" + Math.random().toString(36).substring(7);
        console.log(`Requesting channel for session: ${sessionId}`);

        const channel = await mesh.service("echo-service").requestChannel(sessionId);

        console.log("Channel created! Sending 'Hello from Node'");
        await channel.send({ function_name: "greet", payload: "Hello from Node" });

        const response = await channel.receive();
        console.log(`[Client] Received: ${response.payload}`);

        if (response.payload === "Hello from Node") {
            console.log("SUCCESS: Interoperability verified!");
        } else {
            console.error("FAILURE: Response did not match");
        }

        await channel.close();
    } catch (e) {
        console.error("Error:", e);
    } finally {
        await mesh.close();
        process.exit(0);
    }
}

main();
