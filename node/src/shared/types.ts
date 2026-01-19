export interface Node {
    id: string;
    host: string;
    port: number;
    service_name: string;
}

export interface Message {
    function_name: string;
    payload: any;
}

// Configuration Interfaces
export interface RedisConfig {
    url?: string;
    host?: string;
    port?: number;
    [key: string]: any;
}

export interface ServiceDiscoveryConfig {
    heartbeat_interval: number; // Seconds
    heartbeat_threshold: number;
}

export interface PubSubConfig {
    // Specific params for pubsub if needed
}

export interface MeshConfig {
    redis: RedisConfig; // Shared Redis Configuration
    service_discovery: ServiceDiscoveryConfig;
    pubsub?: PubSubConfig;
    host?: string;
    port: number; // 0 for dynamic
    debug?: boolean;
}
