import json
import asyncio
import redis.asyncio as redis
from typing import Callable, Optional, Set, Dict, Any
from mesh_lib.abstract import ITopic, IPubSub
from mesh_lib.shared.types import ServiceDiscoveryConfig

class RedisTopicImpl(ITopic):
    def __init__(self, manager: 'RedisPubSub', topic_name: str):
        self.manager = manager
        self.topic_name = topic_name

    async def publish(self, message: any):
        await self.manager.publish(self.topic_name, message)

    async def subscribe(self, handler: Callable[[any], None]):
        await self.manager.subscribe(self.topic_name, handler)

    async def unsubscribe(self, handler: Optional[Callable[[any], None]] = None):
        await self.manager.unsubscribe(self.topic_name, handler)

    async def close(self):
        await self.manager.unsubscribe(self.topic_name)

class RedisPubSub(IPubSub):
    def __init__(self, config: ServiceDiscoveryConfig):
        self.config = config
        self.subscriptions: Dict[str, Set[Callable[[any], None]]] = {}
        
        # Redis setup
        # Note: shared/types.py defines ServiceDiscoveryConfig.redis_config as a dict
        redis_args = {}
        if "url" in config.redis_config:
            self.publisher = redis.from_url(config.redis_config["url"])
            self.subscriber = redis.from_url(config.redis_config["url"])
        else:
            host = config.redis_config.get("host", "localhost")
            port = config.redis_config.get("port", 6379)
            # Filter unknown args? reusing dict directly might pass unwanted args but redis-py usually fine.
            # safe defaults
            self.publisher = redis.Redis(host=host, port=port)
            self.subscriber = redis.Redis(host=host, port=port)
            
        self._listener_task = None
        self._pubsub = self.subscriber.pubsub()

    async def start(self):
        # In Python redis.asyncio, we need to run a loop to listen
        # unlike Node ioredis which emits events.
        self._listener_task = asyncio.create_task(self._listen_loop())

    async def _listen_loop(self):
        try:
            async for message in self._pubsub.listen():
                if message["type"] == "message":
                    channel = message["channel"].decode('utf-8')
                    data = message["data"].decode('utf-8')
                    self._handle_message(channel, data)
        except asyncio.CancelledError:
            pass
        except Exception as e:
            print(f"[PubSub] Listener error: {e}")

    def _handle_message(self, channel: str, message_str: str):
        handlers = self.subscriptions.get(channel)
        if handlers:
            try:
                message = json.loads(message_str)
                for handler in handlers:
                    try:
                        # Ensure handler execution doesn't block the loop?
                        # If handler is async, we should await or spawn task. 
                        # Interface said Callable[[any], None], implying sync or fire-and-forget?
                        # Node implementation calls it directly.
                        # Assuming handlers are sync or we just run them. 
                        # If handler is coroutine, we define it as such in types?
                        # Let's check ITopic in abstract.py... Handler is Callable[[any], None].
                        # In Python async world, it might be async.
                        if asyncio.iscoroutinefunction(handler):
                            asyncio.create_task(handler(message))
                        else:
                            handler(message)
                    except Exception as e:
                        print(f"[PubSub] Handler error for topic '{channel}': {e}")
            except Exception as e:
                print(f"[PubSub] Failed to parse message on topic '{channel}': {e}")

    def topic(self, name: str) -> ITopic:
        return RedisTopicImpl(self, name)

    async def publish(self, topic: str, message: any):
        payload = json.dumps(message)
        await self.publisher.publish(topic, payload)

    async def subscribe(self, topic: str, handler: Callable[[any], None]):
        if topic not in self.subscriptions:
            self.subscriptions[topic] = set()
            await self._pubsub.subscribe(topic)
        
        self.subscriptions[topic].add(handler)

    async def unsubscribe(self, topic: str, handler: Optional[Callable[[any], None]] = None):
        if topic not in self.subscriptions:
            return

        if handler:
            self.subscriptions[topic].discard(handler)
            if not self.subscriptions[topic]:
                del self.subscriptions[topic]
                await self._pubsub.unsubscribe(topic)
        else:
            del self.subscriptions[topic]
            await self._pubsub.unsubscribe(topic)

    async def close(self):
        if self._listener_task:
            self._listener_task.cancel()
            try:
                await self._listener_task
            except asyncio.CancelledError:
                pass
        
        await self._pubsub.close()
        await self.subscriber.close()
        await self.publisher.close()
