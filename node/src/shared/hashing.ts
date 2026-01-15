import * as crypto from 'crypto';
import { Node } from './types';

export class ConsistentHash {
    private replicas: number;
    // Keys in JS objects are strings. We store the BigInt string representation as key.
    private ring: { [key: string]: string } = {};
    private sortedKeys: bigint[] = [];
    private nodesMap: { [key: string]: Node } = {};

    constructor(nodes: Node[], replicas: number = 100) {
        this.replicas = replicas;
        for (const node of nodes) {
            this.addNode(node);
        }
    }

    private addNode(node: Node) {
        this.nodesMap[node.id] = node;
        for (let i = 0; i < this.replicas; i++) {
            const key = this.hash(`${node.id}:${i}`);
            this.ring[key.toString()] = node.id;
            this.sortedKeys.push(key);
        }
        // Custom sort for BigInt
        this.sortedKeys.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
    }

    private hash(key: string): bigint {
        // Use MD5 to match Python's hashlib.md5
        const hashHex = crypto.createHash('md5').update(key).digest('hex');
        // Python: int(hexdigest, 16) -> Big Integer
        return BigInt('0x' + hashHex);
    }

    public getNode(key: string): Node | null {
        if (this.sortedKeys.length === 0) {
            return null;
        }

        const hashVal = this.hash(key);

        // Binary search for first item >= hashVal
        let low = 0;
        let high = this.sortedKeys.length - 1;
        let idx = -1;

        if (hashVal > this.sortedKeys[high]) {
            idx = 0; // Wrap around
        } else {
            while (low <= high) {
                const mid = Math.floor((low + high) / 2);
                if (this.sortedKeys[mid] >= hashVal) {
                    idx = mid;
                    high = mid - 1;
                } else {
                    low = mid + 1;
                }
            }
        }

        if (idx === -1) idx = 0; // Safe fallback

        const nodeId = this.ring[this.sortedKeys[idx].toString()];
        return this.nodesMap[nodeId] || null;
    }
}
