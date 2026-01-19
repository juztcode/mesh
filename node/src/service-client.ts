import { Message } from './shared/types';
import { H2Communication } from './communication/h2-communication';
import { IChannel } from './abstract';
import { RedisServiceDiscovery } from './discovery/redis-discovery';
import { ConsistentHash } from './shared/hashing';
import { IServiceClient } from './abstract';

export class ServiceClient implements IServiceClient {
    constructor(
        private serviceName: string,
        private discovery: RedisServiceDiscovery,
        private communication: H2Communication
    ) { }

    public async requestReply(sessionId: string, message: Message): Promise<Message> {
        const nodes = await this.discovery.getService(this.serviceName);
        if (nodes.length === 0) {
            throw new Error(`No nodes found for service '${this.serviceName}'`);
        }

        const ch = new ConsistentHash(nodes);
        const targetNode = ch.getNode(sessionId);

        if (!targetNode) {
            throw new Error("Failed to map session to node");
        }

        return this.communication.sendUnary(targetNode, message);
    }

    public async requestChannel(sessionId: string): Promise<IChannel> {
        const nodes = await this.discovery.getService(this.serviceName);
        if (nodes.length === 0) {
            throw new Error(`No nodes found for service '${this.serviceName}'`);
        }

        const ch = new ConsistentHash(nodes);
        const targetNode = ch.getNode(sessionId);

        if (!targetNode) {
            throw new Error("Failed to map session to node");
        }

        console.log(`[Mesh] Mapping session '${sessionId}' -> Node ${targetNode.id}`);
        return this.communication.createChannelToNode(targetNode);
    }
}
