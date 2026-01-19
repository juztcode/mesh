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
        redis={"host": "localhost", "port": 6379},
        service_discovery=ServiceDiscoveryConfig(
            heartbeat_interval=2,
            heartbeat_threshold=3
        ),
        # host="127.0.0.1", # Auto-detected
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

    await mesh.register_service("echo-service", {"on_request_channel": incoming_handler})
    logger.info(f"Registered 'echo-service' and waiting for connections...")

    # Register signal handlers
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda: asyncio.create_task(shutdown(sig, loop)))
        
    async def shutdown(sig, loop):
        logger.info(f"Received exit signal {sig.name}...")
        # Cancel the main future to trigger cleanup in finally block
        # We need to find the main task. Since we are in main(), we can just raise CancelledError or set a flag?
        # Better: use an Event.
        # But our main() is waiting on asyncio.Future().
        # Let's just use a global event or pass it.
        # Simpler approach for this script:
        # We can just cancel all tasks.
        tasks = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        [task.cancel() for task in tasks]
        logger.info(f"Cancelling {len(tasks)} outstanding tasks")

    # 4. Keep Alive
    try:
        await asyncio.Future()
    except asyncio.CancelledError:
        logger.info("Main task cancelled")
    finally:
        await mesh.close()
        logger.info("Mesh closed")

import signal


if __name__ == "__main__":
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    
    # We need to run main() but also handle signals
    # Ideally main() returns the mesh instance or we structure it differently.
    # For this script, let's keep it simple: main() handles the loop itself.
    
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        # main() already has try/except for KeyboardInterrupt relying on asyncio.run behavior
        pass

