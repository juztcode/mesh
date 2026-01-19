import { Mesh, MeshConfig } from './src/mesh';

async function main() {
    // Config for subscriber
    const config1: MeshConfig = {
        redis: { host: 'localhost', port: 6379 },
        host: 'localhost',
        port: 0,
        service_discovery: {
            heartbeat_interval: 2,
            heartbeat_threshold: 3
        },
        pubsub: {}
    };

    // Config for publisher (must be a separate object to avoid port mutation conflict in tests)
    const config2: MeshConfig = {
        redis: { host: 'localhost', port: 6379 },
        host: 'localhost',
        port: 0,
        service_discovery: {
            heartbeat_interval: 2,
            heartbeat_threshold: 3
        },
        pubsub: {}
    };

    const subscriber = new Mesh(config1);
    const publisher = new Mesh(config2);

    await subscriber.start();
    await publisher.start();

    const topicName = 'test-topic';
    const message = { text: 'Hello, World!' };

    console.log('Subscribing to topic...');
    await subscriber.topic(topicName).subscribe((msg) => {
        console.log('Received message:', msg);
        if (msg.text === message.text) {
            console.log('Verification Success!');
            process.exit(0);
        } else {
            console.error('Verification Failed: content mismatch');
            process.exit(1);
        }
    });

    // Wait a bit for subscription to activate
    await new Promise(resolve => setTimeout(resolve, 1000));

    console.log('Publishing message...');
    await publisher.topic(topicName).publish(message);

    // Timeout if no message received
    setTimeout(() => {
        console.error('Verification Timeout: No message received');
        process.exit(1);
    }, 5000);
}

main().catch(err => {
    console.error(err);
    process.exit(1);
});
