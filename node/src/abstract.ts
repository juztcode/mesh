import { Node } from './shared/types';
// Removed import { Channel } from './communication/h2-communication' to avoid circular dependency
// Channel is now defined here.
// User requested interfaces start with I.
export interface IChannel {
    send(message: any): Promise<void>;
    receive(): Promise<any>;
    close(): Promise<void>;
    // onClose is specific to H2 implementation? Python abstract Channel doesn't have it.
    // Python abstract Channel has: send, receive, close.
    // Node implementation has onClose.
    // Matching Python abstract exactly would mean removing onClose, but maybe it's needed?
    // User asked to standardize "abstraction in both service handler use type".
    // "but python abstraction has more interfaces than node"
    // I will include onClose as it is useful for Node.
    onClose?(handler: () => void): void;
    onData(handler: (msg: any) => Promise<void>): Promise<void>;
    [Symbol.asyncIterator](): AsyncIterator<any>;
}

export interface ICommunication {
    start(): Promise<void>;
    close(): Promise<void>; // Python has close usage in Mesh? Abstract ICommunication has start(). 
    // Python ICommunication has: create_channel, listen_channel, start. 
    // It doesn't explicitly have close() in standard steps but Mesh.close might need it.

    createChannel(node: Node, metadata?: Record<string, string>): Promise<IChannel>;
    listenChannel(serviceName: string, callback: (channel: IChannel, metadata?: Record<string, string>) => void): void;

    // Unary support
    sendUnary(node: Node, message: any, metadata?: Record<string, string>): Promise<any>;
    listenUnary(serviceName: string, callback: (msg: any, metadata?: Record<string, string>) => Promise<any>): void;
}

export interface IServiceDiscovery {
    registerService(node: Node): Promise<void>;
    getService(serviceName: string): Promise<Node[]>;
    close(): void;
}

export interface IServiceClient {
    requestReply(sessionId: string, message: any): Promise<any>;
    requestChannel(sessionId: string): Promise<IChannel>;
}

export interface ITopic {
    publish(message: any): Promise<void>;
    subscribe(handler: (msg: any) => void): Promise<void>;
    unsubscribe(handler?: (msg: any) => void): Promise<void>;
    close(): Promise<void>;
}

export interface IPubSub {
    topic(name: string): ITopic;
    // Python IPubSub has start(). Node RedisPubSub constructor usually connects, but explicit start/close is good.
    // Node implementation: just checking pubsub.ts, it doesn't have start(), only constructor connects.
    // I should check if I should add start() to Node implementation or keep it optional in interface?
    // User wants abstraction. "redis pub sub also use interface".
    // I will add start() to interface and implement it in Node (even if it's no-op or moved from constructor).
    // Or make strict parity.
    start(): Promise<void>;
    close(): Promise<void>;
}

export interface IServiceHandlers {
    onRequestChannel?: (channel: IChannel, metadata?: Record<string, string>) => void;
    onRequestReply?: (msg: any, metadata?: Record<string, string>) => Promise<any>;
}

export interface IServiceRegistration {
    onRequestChannel(handler: (channel: IChannel, metadata?: Record<string, string>) => void): IServiceRegistration;
    onRequestReply(handler: (msg: any, metadata?: Record<string, string>) => Promise<any>): IServiceRegistration;
}

export interface IMesh {
    start(): Promise<void>;
    registerService(serviceName: string): IServiceRegistration;
    service(name: string): IServiceClient;
    topic(name: string): ITopic;
    close(): Promise<void>;
}
