from abc import ABC, abstractmethod
from typing import Callable, Awaitable, List
from mesh_lib.shared.types import Message, Node

class Channel(ABC):
    @abstractmethod
    async def send(self, message: Message):
        """
        Send a message over this channel.
        """
        pass

    @abstractmethod
    async def receive(self) -> Message:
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

class ICommunication(ABC):
    @abstractmethod
    async def create_channel(self, service_name: str) -> Channel:
        """
        Open a new channel to a service.
        """
        pass

    @abstractmethod
    def listen_channel(self, service_name: str, callback: Callable[[Channel], Awaitable[None]]):
        """
        Register a callback to handle incoming channels for a service.
        The callback receives a Channel object to read/write messages.
        """
        pass

    @abstractmethod
    async def start(self):
        """
        Start the communication server.
        """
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

class IMesh(ABC):
    @abstractmethod
    async def start(self):
        """
        Start the mesh infrastructure (communication, background tasks).
        """
        pass

    @abstractmethod
    async def register_service(self, service_name: str, callback: Callable[[Channel], Awaitable[None]]):
        """
        Register a service provider with a handler callback.
        """
        pass

    @abstractmethod
    async def request_channel(self, service_name: str, session_id: str) -> Channel:
        """
        Request a communication channel to a service instance based on session ID.
        """
        pass

    @abstractmethod
    async def close(self):
        """
        Shutdown the mesh instance.
        """
        pass
