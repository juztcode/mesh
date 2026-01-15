import * as fs from 'fs';
import { Node, ServiceDiscoveryConfig } from '../shared/types';

const FILE_PATH = "/tmp/mesh_discovery.json";

export class FileServiceDiscovery {
    private config: ServiceDiscoveryConfig;
    private stopHeartbeat: boolean = false;

    constructor(config: ServiceDiscoveryConfig) {
        this.config = config;
        if (!fs.existsSync(FILE_PATH)) {
            fs.writeFileSync(FILE_PATH, JSON.stringify({}));
        }
    }

    public async registerService(node: Node) {
        this._updateFile(node);
        this.startHeartbeat(node);
    }

    private _updateFile(node: Node) {
        try {
            let data: any = {};
            if (fs.existsSync(FILE_PATH)) {
                try {
                    const content = fs.readFileSync(FILE_PATH, 'utf-8');
                    if (content) data = JSON.parse(content);
                } catch (e) { }
            }

            const key = `${node.service_name}:${node.id}`;
            data[key] = {
                node: node,
                timestamp: Date.now() / 1000 // Seconds
            };

            // Cleanup
            const now = Date.now() / 1000;
            const ttl = this.config.heartbeat_interval * this.config.heartbeat_threshold;

            for (const k in data) {
                if (now - data[k].timestamp > ttl) {
                    delete data[k];
                }
            }

            fs.writeFileSync(FILE_PATH, JSON.stringify(data));
        } catch (e) {
            console.error("File SD Update Error:", e);
        }
    }

    private startHeartbeat(node: Node) {
        const interval = this.config.heartbeat_interval * 1000;
        const loop = () => {
            if (this.stopHeartbeat) return;
            this._updateFile(node);
            setTimeout(loop, interval);
        };
        setTimeout(loop, interval);
    }

    public async getService(serviceName: string): Promise<Node[]> {
        if (!fs.existsSync(FILE_PATH)) return [];

        try {
            const content = fs.readFileSync(FILE_PATH, 'utf-8');
            if (!content) return [];
            const data = JSON.parse(content);

            const nodes: Node[] = [];
            const now = Date.now() / 1000;
            const ttl = this.config.heartbeat_interval * this.config.heartbeat_threshold;

            for (const k in data) {
                const entry = data[k];
                if (entry.node.service_name === serviceName) {
                    if (now - entry.timestamp <= ttl) {
                        nodes.push(entry.node);
                    }
                }
            }
            return nodes;
        } catch (e) {
            return [];
        }
    }

    public close() {
        this.stopHeartbeat = true;
    }
}
