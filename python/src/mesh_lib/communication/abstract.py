from abc import ABC, abstractmethod
from typing import Callable
from mesh_lib.types import Message, Node

class ICommunication(ABC):
    @abstractmethod
    def send(self, message: Message):
        """
        Send a message to a destination service.
        
        Args:
            message (Message): The message object containing service, function, and payload.
        """
        pass

    @abstractmethod
    def register_listener(self, service_name: str, callback: Callable[[Message], None]):
        """
        Register a listener for messages directed to a specific service.
        
        Args:
            service_name (str): The name of the service to listen for.
            callback (Callable[[Message], None]): Function to call when a message is received.
        """
        pass

    @abstractmethod
    def start_listening(self, node: Node):
        """
        Start listening for incoming messages on the specified node's host and port.
        
        Args:
            node (Node): The node configuration to listen on.
        """
        pass
