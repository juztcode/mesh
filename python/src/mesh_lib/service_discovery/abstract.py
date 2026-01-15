from abc import ABC, abstractmethod
from typing import List
from mesh_lib.types import Node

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
