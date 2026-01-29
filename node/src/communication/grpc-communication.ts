import * as grpc from '@grpc/grpc-js';
import { EventEmitter } from 'events';
import { Node, MeshConfig } from '../shared/types';
import { IChannel, ICommunication, IServiceDiscovery } from '../abstract';
import { MeshServiceClient, MeshServiceService, IMeshServiceServer } from '../proto/mesh_grpc_pb';
import { MeshMessage } from '../proto/mesh_pb';

export class GrpcChannel implements IChannel {
    private stream: grpc.ClientDuplexStream<MeshMessage, MeshMessage> | grpc.ServerDuplexStream<MeshMessage, MeshMessage>;
    private receiveQueue: any[] = [];
    private receiveResolvers: Array<{ resolve: (msg: any) => void, reject: (err: Error) => void }> = [];
    private isClosed: boolean = false;
    private closeHandlers: (() => void)[] = [];

    constructor(stream: grpc.ClientDuplexStream<MeshMessage, MeshMessage> | grpc.ServerDuplexStream<MeshMessage, MeshMessage>) {
        this.stream = stream;

        this.stream.on('data', (message: MeshMessage) => {
            try {
                const payloadBytes = message.getPayload_asU8();
                const jsonString = Buffer.from(payloadBytes).toString('utf8');
                const msg = JSON.parse(jsonString);
                this._pushMessage(msg);
            } catch (e) {
                console.error("[GrpcChannel] Failed to parse message", e);
            }
        });

        this.stream.on('end', () => this._handleClose());
        this.stream.on('close', () => this._handleClose());
        this.stream.on('error', (err) => {
            this._handleClose(err);
        });
    }

    private _handleClose(error?: Error) {
        if (this.isClosed) return;
        this.isClosed = true;

        while (this.receiveResolvers.length > 0) {
            const { reject } = this.receiveResolvers.shift()!;
            reject(error || new Error("Channel closed"));
        }

        this.closeHandlers.forEach(handler => handler());
    }

    private _pushMessage(msg: any) {
        if (this.receiveResolvers.length > 0) {
            const { resolve } = this.receiveResolvers.shift()!;
            resolve(msg);
        } else {
            this.receiveQueue.push(msg);
        }
    }

    public async send(message: any): Promise<void> {
        if (this.isClosed) {
            throw new Error("Channel closed");
        }
        return new Promise((resolve, reject) => {
            try {
                const payload = Buffer.from(JSON.stringify(message), 'utf8');
                const msg = new MeshMessage();
                msg.setPayload(payload);

                this.stream.write(msg, (err: Error | null | undefined) => {
                    if (err) reject(err);
                    else resolve();
                });
            } catch (e: any) {
                reject(e);
            }
        });
    }

    public async receive(): Promise<any> {
        if (this.receiveQueue.length > 0) {
            return this.receiveQueue.shift()!;
        }
        if (this.isClosed) {
            throw new Error("Channel closed");
        }
        return new Promise((resolve, reject) => {
            this.receiveResolvers.push({ resolve, reject });
        });
    }

    public async close(): Promise<void> {
        if (this.isClosed) return;
        this.stream.end();
    }

    public onClose(handler: () => void): void {
        if (this.isClosed) {
            handler();
        } else {
            this.closeHandlers.push(handler);
        }
    }

    public async onData(handler: (msg: any) => Promise<void>): Promise<void> {
        for await (const msg of this) {
            await handler(msg);
        }
    }

    public async *[Symbol.asyncIterator](): AsyncIterator<any> {
        while (!this.isClosed) {
            try {
                const msg = await this.receive();
                yield msg;
            } catch (e: any) {
                if (e.message === 'Channel closed') {
                    return;
                }
                throw e;
            }
        }
    }
}

export class GrpcCommunication extends EventEmitter implements ICommunication, IMeshServiceServer {
    private config: MeshConfig;
    private server: grpc.Server;
    private channelListeners: { [service: string]: (channel: IChannel, metadata?: Record<string, string>) => void } = {};
    private unaryListeners: { [service: string]: (msg: any, metadata?: Record<string, string>) => Promise<any> } = {};

    // Note: IMeshServiceServer methods are implemented as arrow functions or bound methods usually.
    // Or we simply pass implementation object.
    // Class implementing interface is valid but grpc addService expects an object with methods.

    constructor(config: MeshConfig) {
        super();
        this.config = config;
        this.server = new grpc.Server();
    }

    public async start(): Promise<void> {
        return new Promise((resolve, reject) => {
            // Bind methods to this instance
            const implementation: IMeshServiceServer = {
                send: this.send.bind(this),
                unary: this.unary.bind(this)
            };

            this.server.addService(MeshServiceService, implementation as any);

            const address = `${this.config.host || '0.0.0.0'}:${this.config.port}`;
            this.server.bindAsync(address, grpc.ServerCredentials.createInsecure(), (err, port) => {
                if (err) {
                    reject(err);
                } else {
                    this.config.port = port;
                    console.log(`[gRPC] Listening on ${this.config.host || '0.0.0.0'}:${this.config.port}`);
                    resolve();
                }
            });
        });
    }

    // IMeshServiceServer implementation
    public send(call: grpc.ServerDuplexStream<MeshMessage, MeshMessage>) {
        const metadata = call.metadata;
        const serviceName = metadata.get('x-service-name')[0] as string;

        // Convert grpc Metadata to Record<string, string>
        const metadataRecord: Record<string, string> = {};
        for (const key in metadata.getMap()) {
            const val = metadata.get(key);
            if (val.length > 0) {
                metadataRecord[key] = val[0] as string;
            }
        }

        if (serviceName && this.channelListeners[serviceName]) {
            const channel = new GrpcChannel(call);
            this.channelListeners[serviceName](channel, metadataRecord);
        } else {
            console.warn(`[gRPC] No channel listener for service: ${serviceName}`);
            call.end();
        }
    }

    public unary(call: grpc.ServerUnaryCall<MeshMessage, MeshMessage>, callback: grpc.sendUnaryData<MeshMessage>) {
        const metadata = call.metadata;
        const serviceName = metadata.get('x-service-name')[0] as string;

        // Convert grpc Metadata to Record<string, string>
        const metadataRecord: Record<string, string> = {};
        for (const key in metadata.getMap()) {
            const val = metadata.get(key);
            if (val.length > 0) {
                metadataRecord[key] = val[0] as string;
            }
        }

        if (serviceName && this.unaryListeners[serviceName]) {
            const requestMsg = call.request;
            try {
                const payloadBytes = requestMsg.getPayload_asU8();
                const jsonString = Buffer.from(payloadBytes).toString('utf8');
                const msg = JSON.parse(jsonString);

                this.unaryListeners[serviceName](msg, metadataRecord)
                    .then(response => {
                        const payload = Buffer.from(JSON.stringify(response), 'utf8');
                        const respMsg = new MeshMessage();
                        respMsg.setPayload(payload);
                        callback(null, respMsg);
                    })
                    .catch(err => {
                        console.error(`[gRPC] Error handling unary request for ${serviceName}`, err);
                        callback({
                            code: grpc.status.INTERNAL,
                            details: err.message
                        }, null);
                    });

            } catch (e) {
                console.error(`[gRPC] Message parse error`, e);
                callback({
                    code: grpc.status.INVALID_ARGUMENT,
                    details: "Invalid payload"
                }, null);
            }
        } else {
            console.warn(`[gRPC] No unary listener for service: ${serviceName}`);
            callback({
                code: grpc.status.NOT_FOUND,
                details: `Service ${serviceName} not found`
            }, null);
        }
    }

    public listenChannel(serviceName: string, callback: (channel: IChannel, metadata?: Record<string, string>) => void) {
        this.channelListeners[serviceName] = callback;
    }

    public listenUnary(serviceName: string, callback: (msg: any, metadata?: Record<string, string>) => Promise<any>) {
        this.unaryListeners[serviceName] = callback;
    }

    public async createChannel(node: Node, metadata?: Record<string, string>): Promise<IChannel> {
        const address = `${node.host}:${node.port}`;
        const client = new MeshServiceClient(address, grpc.credentials.createInsecure());

        const grpcMetadata = new grpc.Metadata();
        grpcMetadata.add('x-service-name', node.service_name);

        if (metadata) {
            for (const [key, value] of Object.entries(metadata)) {
                grpcMetadata.add(key, value);
            }
        }

        const call = client.send(grpcMetadata);
        return new GrpcChannel(call);
    }

    public async sendUnary(node: Node, message: any, metadata?: Record<string, string>): Promise<any> {
        return new Promise((resolve, reject) => {
            const address = `${node.host}:${node.port}`;
            const client = new MeshServiceClient(address, grpc.credentials.createInsecure());

            const grpcMetadata = new grpc.Metadata();
            grpcMetadata.add('x-service-name', node.service_name);

            if (metadata) {
                for (const [key, value] of Object.entries(metadata)) {
                    grpcMetadata.add(key, value);
                }
            }

            const payload = Buffer.from(JSON.stringify(message), 'utf8');
            const reqMsg = new MeshMessage();
            reqMsg.setPayload(payload);

            client.unary(reqMsg, grpcMetadata, (err: grpc.ServiceError | null, response: MeshMessage) => {
                if (err) {
                    reject(err);
                } else {
                    try {
                        const payloadBytes = response.getPayload_asU8();
                        const jsonString = Buffer.from(payloadBytes).toString('utf8');
                        resolve(JSON.parse(jsonString));
                    } catch (e) {
                        reject(e);
                    }
                }
                client.close();
            });
        });
    }

    public async close(): Promise<void> {
        return new Promise((resolve) => {
            this.server.tryShutdown((err) => {
                if (err) {
                    this.server.forceShutdown();
                }
                resolve();
            });
        });
    }
}
