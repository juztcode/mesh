import asyncio
import h2.connection
import h2.events
import h2.config
import json
from typing import Callable, Awaitable, Optional, Dict, List
from mesh_lib.shared.types import Message

class H2Protocol(asyncio.Protocol):
    def __init__(self, is_client: bool, on_stream_received: Optional[Callable[[int, List, 'H2Protocol'], None]] = None):
        config = h2.config.H2Configuration(client_side=is_client, validate_inbound_headers=False)
        self.conn = h2.connection.H2Connection(config=config)
        self.transport = None
        self.on_stream_received = on_stream_received
        self.streams = {}  # stream_id -> asyncio.Queue (for incoming data)
        self.stream_ready_events = {} # stream_id -> asyncio.Event

    def connection_made(self, transport):
        self.transport = transport
        self.conn.initiate_connection()
        self.transport.write(self.conn.data_to_send())

    def data_received(self, data):
        try:
            events = self.conn.receive_data(data)
            self.transport.write(self.conn.data_to_send())
            for event in events:
                if isinstance(event, h2.events.StreamEnded):
                   # Signal EOF to stream reader
                   if event.stream_id in self.streams:
                       self.streams[event.stream_id].put_nowait(None)
                elif isinstance(event, h2.events.DataReceived):
                    if event.stream_id in self.streams:
                        self.streams[event.stream_id].put_nowait(event.data)
                    else:
                        pass
                elif isinstance(event, h2.events.RequestReceived):
                     if self.on_stream_received:
                         self.on_stream_received(event.stream_id, event.headers, self)
                elif isinstance(event, h2.events.ResponseReceived):
                    pass
        except Exception as e:
            print(f"Protocol Error: {e}")
            self.transport.close()

    def send_data(self, stream_id: int, data: bytes, end_stream: bool = False):
        self.conn.send_data(stream_id, data, end_stream=end_stream)
        self.transport.write(self.conn.data_to_send())

    def send_headers(self, stream_id: int, headers, end_stream: bool = False):
        self.conn.send_headers(stream_id, headers, end_stream=end_stream)
        self.transport.write(self.conn.data_to_send())

    def ensure_stream_queue(self, stream_id: int):
        if stream_id not in self.streams:
            self.streams[stream_id] = asyncio.Queue()

    async def read_stream(self, stream_id: int) -> bytes:
        self.ensure_stream_queue(stream_id)
        queue = self.streams[stream_id]
        data = await queue.get()
        if data is None:
            return b"" # EOF
        return data

    def close(self):
        if self.transport:
            self.transport.close()
