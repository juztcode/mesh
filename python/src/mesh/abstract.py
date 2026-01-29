from abc import ABC, abstractmethod
from typing import Callable, Awaitable, List, Optional, Any, TypedDict, Union, Dict
from mesh.shared.types import Node

class IServiceHandlers(TypedDict, total=False):
    on_request_channel: Optional[Callable[['IChannel', Dict[str, str]], Awaitable[None]]]
    on_request_reply: Optional[Callable[[Any, Dict[str, str]], Awaitable[Any]]]

class IServiceClient(ABC):
    @abstractmethod
    async def request_reply(self, session_id: str, message: Any) -> Any:
        pass

    @abstractmethod
    async def request_channel(self, session_id: str) -> 'IChannel':
        pass

class ITopic(ABC):
    @abstractmethod
    async def publish(self, message: any):
        """
        Publish a message to the topic.
        """
        pass

    @abstractmethod
    async def subscribe(self, handler: Callable[[any], None]):
        """
        Subscribe to messages on the topic.
        """
        pass

    @abstractmethod
    async def unsubscribe(self, handler: Optional[Callable[[any], None]] = None):
        """
        Unsubscribe from the topic.
        """
        pass

    @abstractmethod
    async def close(self):
        """
        Close the topic subscription/publisher.
        """
        pass

class IPubSub(ABC):
    @abstractmethod
    def topic(self, name: str) -> ITopic:
        """
        Get a topic wrapper.
        """
        pass

    @abstractmethod
    async def start(self):
        """
        Start the pubsub system (if needed).
        """
        pass

    @abstractmethod
    async def close(self):
        """
        Close the pubsub system.
        """
        pass

class IChannel(ABC):
    @abstractmethod
    async def send(self, message: Any):
        """
        Send a message over this channel.
        """
        pass

    @abstractmethod
    async def receive(self) -> Any:
        """
        Receive the next message from this channel.
        """
        pass

    @abstractmethod
    async def close(self):
        """
        Close the channel.
        """
        pass

    def __aiter__(self):
        """
        Return an async iterator for receiving messages.
        """
        return self

    @abstractmethod
    async def on_data(self, handler: Callable[[Any], Awaitable[None]]):
        """
        Process messages with a callback for backpressure.
        The next message is read only after the handler completes.
        """
        pass

class ICommunication(ABC):
    @abstractmethod
    async def create_channel(self, target: Union[str, Node], metadata: Dict[str, str] = None) -> IChannel:
        """
        Open a new channel to a service or specific node.
        """
        pass

    @abstractmethod
    def listen_channel(self, service_name: str, callback: Callable[[IChannel, Dict[str, str]], Awaitable[None]]):
        """
        Register a callback to handle incoming channels for a service.
        The callback receives a IChannel object to read/write messages.
        """
        pass

    @abstractmethod
    async def send_unary(self, node: Node, message: Any, metadata: Dict[str, str] = None) -> Any:
        """
        Send a unary message to a node.
        """
        pass

    @abstractmethod
    def listen_unary(self, service_name: str, callback: Callable[[Any, Dict[str, str]], Awaitable[Any]]):
        """
        Register a callback to handle unary messages.
        """
        pass

    @abstractmethod
    async def start(self):
        pass

class IServiceDiscovery(ABC):
    @abstractmethod
    def register_service(self, node: Node):
        """
        Register a service node.
        
        Args:
            node (Node): The node to register.
        """
        pass

    @abstractmethod
    def get_service(self, service_name: str) -> List[Node]:
        """
        Retrieve available nodes for a service.
        
        Args:
            service_name (str): The name of the service to look up.
            
        Returns:
            List[Node]: A list of available nodes for the service.
        """
        pass

class IServiceRegistration(ABC):
    @abstractmethod
    def on_request_channel(self, handler: Callable[['IChannel', Dict[str, str]], Awaitable[None]]) -> 'IServiceRegistration':
        pass
    
    @abstractmethod
    def on_request_reply(self, handler: Callable[[Any, Dict[str, str]], Awaitable[Any]]) -> 'IServiceRegistration':
        pass

class IMesh(ABC):
    @abstractmethod
    async def start(self):
        """
        Start the mesh infrastructure (communication, background tasks).
        """
        pass

    @abstractmethod
    def register_service(self, service_name: str) -> IServiceRegistration:
        """
        Register a service provider. Returns a registration object to attach handlers.
        """
        pass

    @abstractmethod
    def service(self, service_name: str) -> IServiceClient:
        """
        Get a client for a specific service.
        """
        pass

    @abstractmethod
    def topic(self, topic_name: str) -> ITopic:
        """
        Get a topic wrapper for pub/sub.
        """
        pass

    @abstractmethod
    async def close(self):
        """
        Shutdown the mesh instance.
        """
        pass
