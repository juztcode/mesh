import Redis from 'ioredis';
import { ServiceDiscoveryConfig } from '../shared/types';
import { EventEmitter } from 'events';

import { ITopic, IPubSub } from '../abstract';

// Re-export Topic as ITopic alias for backward compat if needed, or just remove Topic interface from here
// since we now use ITopic from abstract.
export { ITopic as Topic };

class RedisTopicImpl implements ITopic {
    constructor(private manager: RedisPubSub, private topicName: string) { }

    public async publish(message: any): Promise<void> {
        return this.manager.publish(this.topicName, message);
    }

    public async subscribe(handler: (msg: any) => void): Promise<void> {
        return this.manager.subscribe(this.topicName, handler);
    }

    public async unsubscribe(handler?: (msg: any) => void): Promise<void> {
        return this.manager.unsubscribe(this.topicName, handler);
    }

    public async close(): Promise<void> {
        return this.manager.unsubscribe(this.topicName);
    }
}

export class RedisPubSub extends EventEmitter implements IPubSub {
    private publisher: Redis;
    private subscriber: Redis;
    private config: ServiceDiscoveryConfig;
    private subscriptions: Map<string, Set<(msg: any) => void>> = new Map();

    constructor(config: ServiceDiscoveryConfig) {
        super();
        this.config = config;

        if (config.redis_config.url) {
            this.publisher = new Redis(config.redis_config.url);
            this.subscriber = new Redis(config.redis_config.url);
        } else {
            const redisOptions = {
                host: config.redis_config.host || 'localhost',
                port: config.redis_config.port || 6379,
                ...config.redis_config
            };
            this.publisher = new Redis(redisOptions);
            this.subscriber = new Redis(redisOptions);
        }

        this.subscriber.on('message', (channel, message) => {
            this.handleMessage(channel, message);
        });
    }

    public async start(): Promise<void> {
        // Already connected in constructor for ioredis usually, 
        // but if we want to be explicit, we could wait for 'ready' event here.
        // For now, simple no-op or just ensure connection logic if we refactor.
        // Given current code connects in constructor:
        if (this.publisher.status === 'connecting' || this.publisher.status === 'connect') {
            // wait?
        }
        return Promise.resolve();
    }

    private handleMessage(channel: string, message: string) {
        const handlers = this.subscriptions.get(channel);
        if (handlers) {
            try {
                const parsedMessage = JSON.parse(message);
                handlers.forEach(handler => {
                    try {
                        handler(parsedMessage);
                    } catch (err) {
                        console.error(`[PubSub] Handler error for topic '${channel}':`, err);
                    }
                });
            } catch (e) {
                console.error(`[PubSub] Failed to parse message on topic '${channel}':`, e);
            }
        }
    }

    public topic(name: string): ITopic {
        return new RedisTopicImpl(this, name);
    }

    public async publish(topic: string, message: any): Promise<void> {
        const payload = JSON.stringify(message);
        await this.publisher.publish(topic, payload);
    }

    public async subscribe(topic: string, handler: (msg: any) => void): Promise<void> {
        if (!this.subscriptions.has(topic)) {
            this.subscriptions.set(topic, new Set());
            await this.subscriber.subscribe(topic);
        }
        this.subscriptions.get(topic)!.add(handler);
    }

    public async unsubscribe(topic: string, handler?: (msg: any) => void): Promise<void> {
        if (!this.subscriptions.has(topic)) return;

        if (handler) {
            this.subscriptions.get(topic)!.delete(handler);
            if (this.subscriptions.get(topic)!.size === 0) {
                this.subscriptions.delete(topic);
                await this.subscriber.unsubscribe(topic);
            }
        } else {
            this.subscriptions.delete(topic);
            await this.subscriber.unsubscribe(topic);
        }
    }

    public async close(): Promise<void> {
        await this.publisher.quit();
        await this.subscriber.quit();
    }
}
