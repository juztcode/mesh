import * as http2 from 'http2';
import { EventEmitter } from 'events';
import { Node, MeshConfig } from '../shared/types';

import { IChannel, ICommunication } from '../abstract';

// Local Channel interface removed, using abstract one.

export class H2Channel implements IChannel {
    private stream: http2.ClientHttp2Stream | http2.ServerHttp2Stream;
    // We need a queue for received messages because receive() calls might not align with data events
    private receiveQueue: any[] = [];
    private receiveResolvers: Array<{ resolve: (msg: any) => void, reject: (err: Error) => void }> = [];
    private buffer: Buffer = Buffer.alloc(0);
    private isClosed: boolean = false;
    private closeHandlers: (() => void)[] = [];

    constructor(stream: http2.ClientHttp2Stream | http2.ServerHttp2Stream) {
        this.stream = stream;
        // Do not set encoding, we want raw Buffers
        // stream.setEncoding('utf8'); 
        stream.on('data', (chunk: Buffer) => this._onData(chunk));
        stream.on('end', () => {
            this._handleClose();
        });
        stream.on('close', () => {
            this._handleClose();
        });
        stream.on('error', (err) => {
            console.error("Stream error", err);
            this._handleClose(err);
        });
    }

    private _handleClose(error?: Error) {
        if (this.isClosed) return;
        this.isClosed = true;

        // Reject all pending receives
        while (this.receiveResolvers.length > 0) {
            const { reject } = this.receiveResolvers.shift()!;
            reject(error || new Error("Channel closed"));
        }

        // Notify listeners
        this.closeHandlers.forEach(handler => handler());
    }

    private _onData(chunk: Buffer) {
        if (this.isClosed) return;
        this.buffer = Buffer.concat([this.buffer, chunk]);

        while (this.buffer.length >= 4) {
            const length = this.buffer.readUInt32BE(0);
            if (this.buffer.length >= 4 + length) {
                const payloadBuf = this.buffer.subarray(4, 4 + length);
                this.buffer = this.buffer.subarray(4 + length);

                try {
                    const msgString = payloadBuf.toString('utf8');
                    const msg = JSON.parse(msgString);
                    this._pushMessage(msg);
                } catch (e) {
                    console.error("Failed to parse message", e);
                }
            } else {
                break; // Wait for more data
            }
        }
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
            const payloadString = JSON.stringify(message);
            const payloadBuf = Buffer.from(payloadString, 'utf8');
            const headerBuf = Buffer.alloc(4);
            headerBuf.writeUInt32BE(payloadBuf.length, 0);

            this.stream.write(Buffer.concat([headerBuf, payloadBuf]), (err) => {
                if (err) reject(err);
                else resolve();
            });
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
        return new Promise((resolve) => {
            this.stream.end(() => resolve());
        });
    }

    public onClose(handler: () => void): void {
        if (this.isClosed) {
            handler();
        } else {
            this.closeHandlers.push(handler);
        }
    }

    public onData(handler: (msg: any) => Promise<void>): void {
        (async () => {
            for await (const msg of this) {
                await handler(msg);
            }
        })();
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

export class H2Communication extends EventEmitter implements ICommunication {
    private config: MeshConfig;
    private server?: http2.Http2Server;
    private channelListeners: { [service: string]: (channel: IChannel) => void } = {};
    private unaryListeners: { [service: string]: (msg: any) => Promise<any> } = {};

    constructor(config: MeshConfig) {
        super();
        this.config = config;
    }

    public async start() {
        return new Promise<void>((resolve, reject) => {
            this.server = http2.createServer();

            this.server.on('stream', (stream, headers) => {
                const serviceName = headers['x-service-name'] as string;
                const path = headers[':path'];

                // Routing Logic
                if (path === '/unary') {
                    if (serviceName && this.unaryListeners[serviceName]) {
                        stream.respond({ ':status': 200 });
                        const channel = new H2Channel(stream);
                        // Read request, handle, send response, close
                        channel.receive().then(async (msg) => {
                            try {
                                const response = await this.unaryListeners[serviceName](msg);
                                await channel.send(response);
                                await channel.close();
                            } catch (e) {
                                console.error(`Error handling unary request: ${e}`);
                                // Ideally send error response
                                await channel.close();
                            }
                        }).catch(e => {
                            console.error(`Error receiving unary request: ${e}`);
                            channel.close();
                        });

                    } else {
                        console.warn(`No unary listener for service: ${serviceName}`);
                        stream.respond({ ':status': 404 });
                        stream.end();
                    }
                } else {
                    // Default to /channel or check explicitly
                    if (serviceName && this.channelListeners[serviceName]) {
                        stream.respond({ ':status': 200 });
                        const channel = new H2Channel(stream);
                        this.channelListeners[serviceName](channel);
                    } else {
                        console.warn(`No listener for service: ${serviceName}`);
                        stream.respond({ ':status': 404 });
                        stream.end();
                    }
                }
            });

            this.server.listen(this.config.port, this.config.host, () => {
                const addr = this.server?.address();
                if (addr && typeof addr !== 'string') {
                    this.config.port = addr.port;
                }
                console.log(`[H2] Listening on ${this.config.host}:${this.config.port}`);
                resolve();
            });

            this.server.on('error', (err) => reject(err));
        });
    }

    public listenChannel(serviceName: string, callback: (channel: IChannel) => void) {
        this.channelListeners[serviceName] = callback;
    }

    public listenUnary(serviceName: string, callback: (msg: any) => Promise<any>) {
        this.unaryListeners[serviceName] = callback;
    }

    public async createChannel(node: Node): Promise<IChannel> {
        return new Promise((resolve, reject) => {
            const client = http2.connect(`http://${node.host}:${node.port}`);
            client.on('error', (err) => reject(err));

            const req = client.request({
                ':method': 'POST',
                ':path': '/channel',
                'x-service-name': node.service_name
            });

            const channel = new H2Channel(req);
            resolve(channel);
        });
    }

    public async sendUnary(node: Node, message: any): Promise<any> {
        return new Promise((resolve, reject) => {
            const client = http2.connect(`http://${node.host}:${node.port}`);
            client.on('error', (err) => reject(err));

            const req = client.request({
                ':method': 'POST',
                ':path': '/unary',
                'x-service-name': node.service_name
            });

            const channel = new H2Channel(req);
            channel.send(message)
                .then(() => channel.receive())
                .then((response) => {
                    resolve(response);
                    return channel.close();
                })
                .then(() => client.close())
                .catch(err => {
                    reject(err);
                    client.close();
                });
        });
    }

    public async close() {
        if (this.server) {
            this.server.close();
        }
    }
}
