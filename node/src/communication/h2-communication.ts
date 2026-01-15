import * as http2 from 'http2';
import { EventEmitter } from 'events';
import { Node, MeshConfig, Message } from '../shared/types';
import { URL } from 'url';

export interface Channel {
    send(message: Message): Promise<void>;
    receive(): Promise<Message>;
    close(): Promise<void>;
}

export class H2Channel implements Channel {
    private stream: http2.ClientHttp2Stream | http2.ServerHttp2Stream;
    // We need a queue for received messages because receive() calls might not align with data events
    private receiveQueue: Message[] = [];
    private receiveResolvers: ((msg: Message) => void)[] = [];
    private buffer: string = '';

    constructor(stream: http2.ClientHttp2Stream | http2.ServerHttp2Stream) {
        this.stream = stream;

        stream.setEncoding('utf8');
        stream.on('data', (chunk) => this._onData(chunk));
        stream.on('end', () => {
            // Handle close?
        });
    }

    private _onData(chunk: string) {
        this.buffer += chunk;
        // Naive line-delimited JSON parsing matching Python demo logic
        let newlineIdx = this.buffer.indexOf('\n');
        while (newlineIdx !== -1) {
            const line = this.buffer.substring(0, newlineIdx);
            this.buffer = this.buffer.substring(newlineIdx + 1);

            try {
                if (line.trim()) {
                    const msg: Message = JSON.parse(line);
                    this._pushMessage(msg);
                }
            } catch (e) {
                console.error("Failed to parse message", e);
            }
            newlineIdx = this.buffer.indexOf('\n');
        }
    }

    private _pushMessage(msg: Message) {
        if (this.receiveResolvers.length > 0) {
            const resolve = this.receiveResolvers.shift();
            resolve?.(msg);
        } else {
            this.receiveQueue.push(msg);
        }
    }

    public async send(message: Message): Promise<void> {
        return new Promise((resolve, reject) => {
            const data = JSON.stringify(message) + '\n';
            this.stream.write(data, (err) => {
                if (err) reject(err);
                else resolve();
            });
        });
    }

    public async receive(): Promise<Message> {
        if (this.receiveQueue.length > 0) {
            return this.receiveQueue.shift()!;
        }
        return new Promise((resolve) => {
            this.receiveResolvers.push(resolve);
        });
    }

    public async close(): Promise<void> {
        return new Promise((resolve) => {
            this.stream.end(() => resolve());
        });
    }
}

export class H2Communication extends EventEmitter {
    private config: MeshConfig;
    private server?: http2.Http2Server;
    private channelListeners: { [service: string]: (channel: Channel) => void } = {};

    constructor(config: MeshConfig) {
        super();
        this.config = config;
    }

    public async start() {
        return new Promise<void>((resolve, reject) => {
            this.server = http2.createServer();

            this.server.on('stream', (stream, headers) => {
                const serviceName = headers['x-service-name'] as string;
                if (serviceName && this.channelListeners[serviceName]) {
                    stream.respond({ ':status': 200 });
                    const channel = new H2Channel(stream);
                    this.channelListeners[serviceName](channel);
                } else {
                    console.warn(`No listener for service: ${serviceName}`);
                    stream.respond({ ':status': 404 });
                    stream.end();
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

    public listenChannel(serviceName: string, callback: (channel: Channel) => void) {
        this.channelListeners[serviceName] = callback;
    }

    public async createChannelToNode(node: Node): Promise<Channel> {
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

    public async close() {
        if (this.server) {
            this.server.close();
        }
    }
}
