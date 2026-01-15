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
export interface ServiceDiscoveryConfig {
    redis_config: {
        url?: string;
        host?: string;
        port?: number;
        [key: string]: any;
    };
    heartbeat_interval: number; // Seconds
    heartbeat_threshold: number;
}

export interface MeshConfig {
    service_discovery: ServiceDiscoveryConfig;
    host: string;
    port: number; // 0 for dynamic
    debug?: boolean;
}
