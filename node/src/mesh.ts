import { v4 as uuidv4 } from 'uuid';
import { MeshConfig, Node, Message } from './shared/types';
import { RedisServiceDiscovery } from './discovery/redis-discovery';
import { H2Communication, Channel } from './communication/h2-communication';
import { ConsistentHash } from './shared/hashing';

export { MeshConfig, Node, Message, Channel };

export interface ServiceHandlers {
    onRequestChannel?: (channel: Channel) => void;
    onRequestReply?: (msg: Message) => Promise<Message>;
}

export class Mesh {
    private config: MeshConfig;
    private discovery: RedisServiceDiscovery;
    private communication: H2Communication;
    private nodeId: string;

    constructor(config: MeshConfig) {
        this.config = config;
        this.discovery = new RedisServiceDiscovery(config.service_discovery);
        this.communication = new H2Communication(config);
        this.nodeId = uuidv4();
    }

    public async start() {
        await this.communication.start();
    }

    public async registerService(serviceName: string, handlers: ServiceHandlers) {
        // Setup listeners
        if (handlers.onRequestChannel) {
            this.communication.listenChannel(serviceName, handlers.onRequestChannel);
        }
        if (handlers.onRequestReply) {
            this.communication.listenUnary(serviceName, handlers.onRequestReply);
        }

        // Register with SD
        const node: Node = {
            id: this.nodeId,
            host: this.config.host,
            port: this.config.port,
            service_name: serviceName
        };

        await this.discovery.registerService(node);
        console.log(`[Mesh] Registered service '${serviceName}' on ${node.host}:${node.port}`);
    }

    public async requestReply(serviceName: string, sessionId: string, message: Message): Promise<Message> {
        const nodes = await this.discovery.getService(serviceName);
        if (nodes.length === 0) {
            throw new Error(`No nodes found for service '${serviceName}'`);
        }

        const ch = new ConsistentHash(nodes);
        const targetNode = ch.getNode(sessionId);

        if (!targetNode) {
            throw new Error("Failed to map session to node");
        }

        return this.communication.sendUnary(targetNode, message);
    }

    public async requestChannel(serviceName: string, sessionId: string): Promise<Channel> {
        const nodes = await this.discovery.getService(serviceName);
        if (nodes.length === 0) {
            throw new Error(`No nodes found for service '${serviceName}'`);
        }

        const ch = new ConsistentHash(nodes);
        const targetNode = ch.getNode(sessionId);

        if (!targetNode) {
            throw new Error("Failed to map session to node");
        }

        console.log(`[Mesh] Mapping session '${sessionId}' -> Node ${targetNode.id}`);
        return this.communication.createChannelToNode(targetNode);
    }

    public async close() {
        await this.communication.close();
        this.discovery.close();
    }
}
