import { Mesh, MeshConfig, IChannel } from './src/mesh';

const MY_SERVICE_NAME = "node-peer";
const PEER_SERVICE_NAME = "python-peer";

async function main() {
    // 1. Initialize Configuration
    const config: MeshConfig = {
        redis: { host: 'localhost', port: 6379 },
        service_discovery: {
            heartbeat_interval: 2,
            heartbeat_threshold: 3
        },
        pubsub: {},
        // host: '127.0.0.1', 
        port: 0
    };

    const mesh = new Mesh(config);

    // 2. Start Mesh
    await mesh.start();

    // 3. Register Local Service (Just to be a good citizen, though we mainly act as client here for this test layout)
    await mesh.registerService(MY_SERVICE_NAME, {
        onRequestChannel: async (channel: IChannel) => {
            console.log(`[Node] Accepted inbound connection (Unexpected for this test flow, but handling...)`);
            channel.close();
        }
    });
    console.log(`[Node] Registered '${MY_SERVICE_NAME}'`);

    // 4. Connect to Python Peer and Start Streaming
    setTimeout(async () => {
        let retries = 5;
        while (retries > 0) {
            try {
                const sessionId = `node-sess-${Math.floor(Math.random() * 1000)}`;
                console.log(`[Node] Connecting to '${PEER_SERVICE_NAME}'...`);

                const channel = await mesh.service(PEER_SERVICE_NAME).requestChannel(sessionId);
                console.log(`[Node] Connected to '${PEER_SERVICE_NAME}'!`);

                // Start Parallel Loops

                // Send Loop
                const sendLoop = async () => {
                    let counter = 0;
                    while (true) {
                        const payload = `Message from Node #${counter}`;
                        await channel.send({ function_name: "stream", payload });
                        console.log(`[Node] Sent: ${payload}`);
                        counter++;
                        await new Promise(r => setTimeout(r, 1000)); // Send every 1s
                    }
                };

                // Receive Loop
                const receiveLoop = async () => {
                    while (true) {
                        const msg = await channel.receive();
                        console.log(`[Node] Received: ${msg.payload}`);
                    }
                };

                // Run them
                await Promise.race([sendLoop(), receiveLoop()]);

                break;
            } catch (e) {
                console.warn(`[Node] Connection failed or ended. Retrying in 2s...`, e);
                retries--;
                await new Promise(r => setTimeout(r, 2000));
            }
        }
        if (retries === 0) {
            console.error("[Node] Could not maintain connection to peer.");
        }
    }, 2000);

    // Keep process alive and handle signals
    console.log("[Node] Running... Press Ctrl+C to stop");

    // Create a promise that never resolves (unless signal received)
    await new Promise<void>((resolve) => {
        const handler = async (signal: string) => {
            console.log(`\n[Node] Received ${signal}. Shutting down...`);
            await mesh.close();
            console.log("[Node] Mesh closed.");
            process.exit(0);
        };

        process.on('SIGINT', () => handler('SIGINT'));
        process.on('SIGTERM', () => handler('SIGTERM'));
    });
}

main().catch(console.error);
