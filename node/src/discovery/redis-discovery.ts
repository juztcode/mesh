import Redis from 'ioredis';
import { Node, ServiceDiscoveryConfig } from '../shared/types';
import { EventEmitter } from 'events';

import { IServiceDiscovery } from '../abstract';

export class RedisServiceDiscovery extends EventEmitter implements IServiceDiscovery {
    private redis: Redis;
    private config: ServiceDiscoveryConfig;
    private stopHeartbeat: boolean = false;

    constructor(config: ServiceDiscoveryConfig) {
        super();
        this.config = config;
        if (config.redis_config.url) {
            this.redis = new Redis(config.redis_config.url);
        } else {
            this.redis = new Redis({
                host: config.redis_config.host || 'localhost',
                port: config.redis_config.port || 6379,
                ...config.redis_config
            });
        }
    }

    public async registerService(node: Node) {
        await this._registerNode(node);
        this.startHeartbeat(node);
    }

    private async _registerNode(node: Node) {
        const key = `service:${node.service_name}:${node.id}`;
        const value = JSON.stringify(node);
        const ttl = this.config.heartbeat_interval * this.config.heartbeat_threshold;

        await this.redis.set(key, value, 'EX', ttl);
        // console.log(`[Discovery] Registered ${node.service_name} at ${node.host}:${node.port}`);
    }

    private startHeartbeat(node: Node) {
        const interval = this.config.heartbeat_interval * 1000;

        const loop = async () => {
            if (this.stopHeartbeat) return;
            try {
                await this._registerNode(node);
            } catch (err) {
                console.error(`[Discovery] Heartbeat failed: ${err}`);
            }
            setTimeout(loop, interval);
        };

        setTimeout(loop, interval);
    }

    public async getService(serviceName: string): Promise<Node[]> {
        const pattern = `service:${serviceName}:*`;
        const keys = await this.redis.keys(pattern);

        if (keys.length === 0) return [];

        // Ideally use mget
        const nodes: Node[] = [];
        const values = await this.redis.mget(keys);

        for (const val of values) {
            if (val) {
                try {
                    nodes.push(JSON.parse(val));
                } catch (e) {
                    console.error("Failed to parse node data", e);
                }
            }
        }
        return nodes;
    }

    public close() {
        this.stopHeartbeat = true;
        this.redis.disconnect();
    }
}
