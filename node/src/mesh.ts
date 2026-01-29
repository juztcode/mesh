import { v4 as uuidv4 } from 'uuid';
import * as os from 'os';
import { MeshConfig, Node } from './shared/types';
import { RedisServiceDiscovery } from './discovery/redis-discovery';
import { GrpcCommunication } from './communication/grpc-communication';
import { ServiceClient } from './service-client';
import { IMesh, IServiceClient, ITopic, IServiceHandlers, IChannel, IServiceDiscovery, ICommunication, IPubSub, IServiceRegistration } from './abstract';
import { RedisPubSub, Topic } from './communication/pubsub';

export { MeshConfig, Node, IChannel, IServiceHandlers, IServiceRegistration, IChannel as Channel, IServiceHandlers as ServiceHandlers, Topic }; // Export both for compat
// User asked to standardize naming. I'll export renamed IChannel and IServiceHandlers.
// IF old code relies on Channel/ServiceHandlers export from Mesh, I should alias them or update consumer code.
// Given "standardize abstraction", ideally I use IChannel everywhere.
// But mesh_peer.ts might be using Channel.
// I will export IChannel and IServiceHandlers, and alias them for compat if needed, or just break it and fix mesh_peer.
// Let's assume breaking is fine for internal consistency, but I should check mesh_peer.ts later.
// Actually, types.ts never had Channel. mesh.ts exported it from H2Comm.
// I will export IChannel and IServiceHandlers directly. // Export ServiceHandlers from abstract? Or keep strict.
// Ideally remove duplicated strict definitions if they match.
// types.ts doesn't have ServiceHandlers. mesh.ts had it. 
// I should rely on abstract.ts definition.

export class Mesh implements IMesh {
    private config: MeshConfig;
    private discovery: IServiceDiscovery;
    private communication: ICommunication;
    private pubsub: IPubSub;
    private nodeId: string;

    constructor(
        config: MeshConfig,
        discovery?: IServiceDiscovery,
        communication?: ICommunication,
        pubsub?: IPubSub
    ) {
        this.config = config;

        if (!this.config.host) {
            this.config.host = this.getLocalIP();
            console.log(`[Mesh] Auto-detected host IP: ${this.config.host}`);
        }

        this.discovery = discovery || new RedisServiceDiscovery(config.redis, config.service_discovery);
        this.communication = communication || new GrpcCommunication(config);
        this.pubsub = pubsub || new RedisPubSub(config.redis);
        this.nodeId = uuidv4();
    }

    public async start() {
        await this.communication.start();
        await this.pubsub.start();
    }

    public registerService(serviceName: string): IServiceRegistration {
        const registration = {
            onRequestChannel: (handler: (channel: IChannel, metadata?: Record<string, string>) => void) => {
                this.communication.listenChannel(serviceName, handler);
                return registration;
            },
            onRequestReply: (handler: (msg: any, metadata?: Record<string, string>) => Promise<any>) => {
                this.communication.listenUnary(serviceName, handler);
                return registration;
            }
        };

        // Register with SD immediately
        const node: Node = {
            id: this.nodeId,
            host: this.config.host!,
            port: this.config.port,
            service_name: serviceName
        };

        this.discovery.registerService(node)
            .then(() => console.log(`[Mesh] Registered service '${serviceName}' on ${node.host}:${node.port}`))
            .catch(err => console.error(`[Mesh] Failed to register service '${serviceName}':`, err));

        return registration;
    }

    private getLocalIP(): string {
        const interfaces = os.networkInterfaces();
        for (const name of Object.keys(interfaces)) {
            for (const iface of interfaces[name]!) {
                // Skip internal and non-IPv4 addresses
                if ('IPv4' !== iface.family || iface.internal) {
                    continue;
                }
                return iface.address;
            }
        }
        return '127.0.0.1'; // Fallback
    }

    public service(name: string): IServiceClient {
        return new ServiceClient(name, this.discovery, this.communication);
    }

    public topic(name: string): ITopic {
        return this.pubsub.topic(name);
    }

    public async close() {
        await this.communication.close();
        await this.pubsub.close();
        this.discovery.close();
    }
}
