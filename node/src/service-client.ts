import { Node } from './shared/types';
import { IChannel, ICommunication, IServiceDiscovery } from './abstract';
import { ConsistentHash } from './shared/hashing';
import { IServiceClient } from './abstract';

export class ServiceClient implements IServiceClient {
    constructor(
        private serviceName: string,
        private discovery: IServiceDiscovery,
        private communication: ICommunication
    ) { }

    public async requestReply(sessionId: string, message: any): Promise<any> {
        const nodes = await this.discovery.getService(this.serviceName);
        if (nodes.length === 0) {
            throw new Error(`No nodes found for service '${this.serviceName}'`);
        }

        const ch = new ConsistentHash(nodes);
        const targetNode = ch.getNode(sessionId);

        if (!targetNode) {
            throw new Error("Failed to map session to node");
        }

        return this.communication.sendUnary(targetNode, message, { 'x-session-id': sessionId });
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
        return this.communication.createChannel(targetNode, { 'x-session-id': sessionId });
    }
}
