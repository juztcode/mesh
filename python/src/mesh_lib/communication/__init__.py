import json
import socket
import threading
import socketserver
from typing import Callable, Dict, List, Optional
from mesh_lib.types import Message, ServiceConfig, Node
from mesh_lib.communication.abstract import ICommunication
from mesh_lib.service_discovery.abstract import IServiceDiscovery

class ThreadedTCPServer(socketserver.ThreadingMixIn, socketserver.TCPServer):
    pass

class SocketCommunication(ICommunication):
    def __init__(self, config: ServiceConfig, service_discovery: IServiceDiscovery):
        """
        Initialize Socket Communication.
        
        Args:
            config (ServiceConfig): Configuration object.
            service_discovery (IServiceDiscovery): Service discovery instance to resolve nodes.
        """
        self.config = config
        self.service_discovery = service_discovery
        self.listeners: Dict[str, List[Callable[[Message], None]]] = {}
        self._connections: Dict[str, socket.socket] = {}  # Cache for persistent connections
        self._server = None
        self._server_thread = None

    def register_listener(self, service_name: str, callback: Callable[[Message], None]):
        if service_name not in self.listeners:
            self.listeners[service_name] = []
        self.listeners[service_name].append(callback)

    def start_listening(self, node: Node):
        """
        Start the TCP server to listen for incoming messages.
        """
        if self._server:
            print("Server already running")
            return

        # Define the request handler inline or as a separate class
        listeners = self.listeners

        class RequestHandler(socketserver.BaseRequestHandler):
            def handle(self):
                # Read data
                data = self.request.recv(1024 * 10).strip()
                if not data:
                    return
                try:
                    # Parse Request
                    # Assuming line-delimited JSON or just raw JSON for now
                    msg_dict = json.loads(data.decode('utf-8'))
                    message = Message(**msg_dict)
                    
                    # Dispatch
                    if message.service_name in listeners:
                        for callback in listeners[message.service_name]:
                            try:
                                callback(message)
                            except Exception as e:
                                print(f"Error in listener callback: {e}")
                except Exception as e:
                    print(f"Error handling request: {e}")

        self._server = ThreadedTCPServer((node.host, node.port), RequestHandler)
        self._server_thread = threading.Thread(target=self._server.serve_forever)
        self._server_thread.daemon = True
        self._server_thread.start()
        print(f"Listening on {node.host}:{node.port}")

    def send(self, message: Message):
        """
        Send a message to a destination service using persistent sockets.
        """
        # 1. Discover nodes
        nodes = self.service_discovery.get_service(message.service_name)
        if not nodes:
            print(f"No nodes found for service {message.service_name}")
            return

        # 2. Pick a node (Simple Load Balancing: Pick first for now)
        target_node = nodes[0]
        
        # 3. Get or create connection
        conn_key = f"{target_node.host}:{target_node.port}"
        sock = self._connections.get(conn_key)

        if sock is None:
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.connect((target_node.host, target_node.port))
                self._connections[conn_key] = sock
            except Exception as e:
                print(f"Failed to connect to {conn_key}: {e}")
                return

        # 4. Send Data
        try:
            data = json.dumps({
                "service_name": message.service_name,
                "function_name": message.function_name,
                "payload": message.payload
            }).encode('utf-8')
            sock.sendall(data)
        except Exception as e:
            print(f"Error sending data to {conn_key}: {e}")
            # Invalidate connection
            if conn_key in self._connections:
                del self._connections[conn_key]
                try:
                    sock.close()
                except:
                    pass
            # Retry logic could go here

