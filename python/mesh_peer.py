import asyncio
import logging
import random
from mesh_lib import Mesh
from mesh_lib.shared.types import MeshConfig, ServiceDiscoveryConfig, Message

# --- Configuration & Setup ---
logging.basicConfig(level=logging.INFO, format='%(asctime)s - [Python] - %(message)s')
logger = logging.getLogger(__name__)

MY_SERVICE_NAME = "python-peer"

async def main():
    # 1. Initialize Configuration
    config = MeshConfig(
        service_discovery=ServiceDiscoveryConfig(
            redis_config={"host": "localhost", "port": 6379},
            heartbeat_interval=2,
            heartbeat_threshold=3
        ),
        host="127.0.0.1",
        port=0
    )
    
    mesh = Mesh(config)
    
    # 2. Start Mesh
    await mesh.start()

    # 3. Register Local Service
    async def incoming_handler(channel):
        logger.info(f"Accepted connection from Node.")
        
        # Start parallel send loop
        async def send_loop():
            counter = 0
            try:
                while True:
                    msg_payload = f"Message from Python #{counter}"
                    out_msg = Message(function_name="stream", payload=msg_payload)
                    await channel.send(out_msg)
                    logger.info(f"Sent: {msg_payload}")
                    counter += 1
                    await asyncio.sleep(1) # Send every 1s
            except Exception as e:
                logger.warning(f"Send loop ended: {e}")

        # Start parallel receive loop
        async def receive_loop():
            try:
                while True:
                    msg = await channel.receive()
                    logger.info(f"Received: {msg.payload}")
            except Exception as e:
                logger.warning(f"Receive loop ended: {e}")
        
        # Run both loops concurrently
        sender = asyncio.create_task(send_loop())
        receiver = asyncio.create_task(receive_loop())
        
        # Wait for either to fail/finish (likely connection closed)
        done, pending = await asyncio.wait(
            [sender, receiver], 
            return_when=asyncio.FIRST_COMPLETED
        )
        
        for task in pending:
            task.cancel()
        
        logger.info("Connection handler finished.")

    await mesh.register_service(MY_SERVICE_NAME, incoming_handler)
    logger.info(f"Registered '{MY_SERVICE_NAME}' and waiting for connections...")

    # 4. Keep Alive
    try:
        await asyncio.Future()
    except asyncio.CancelledError:
        pass
    finally:
        await mesh.close()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
