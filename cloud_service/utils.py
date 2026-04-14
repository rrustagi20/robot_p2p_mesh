import json
import logging
import threading
from typing import Any, Callable

import zmq

logger = logging.getLogger(__name__)

# --- Protocol ---
REGISTER = "register"
REGISTER_ACK = "register_ack"
HEARTBEAT = "heartbeat"
HEARTBEAT_ACK = "heartbeat_ack"
LIST_ROBOTS = "list_robots"
ROBOT_LIST = "robot_list"
CONNECT_ROBOT = "connect_robot"
CONNECT_ACK = "connect_ack"
MESH_READY = "mesh_ready"
PLAYER_READY = "player_ready"

def send_msg(socket: zmq.Socket, data: dict[str, Any]) -> None:
    socket.send_json(data)

def recv_msg(socket: zmq.Socket, flags: int = 0) -> dict[str, Any] | None:
    try:
        return socket.recv_json(flags)
    except zmq.Again:
        return None

def router_send(socket: zmq.Socket, identity: bytes, data: dict[str, Any]) -> None:
    socket.send_multipart([identity, json.dumps(data).encode()])

def router_recv(socket: zmq.Socket, flags: int = 0) -> tuple[bytes, dict[str, Any]] | None:
    try:
        frames = socket.recv_multipart(flags)
        if len(frames) < 2:
            return None
        identity = frames[0]
        data = json.loads(frames[1].decode())
        return identity, data
    except zmq.Again:
        return None

# --- Topics ---
def sensor(robot_id: str) -> str:
    return f"robot/{robot_id}/sensor"

def command(robot_id: str) -> str:
    return f"robot/{robot_id}/command"

def processed(robot_id: str) -> str:
    return f"robot/{robot_id}/processed"

def status(robot_id: str) -> str:
    return f"robot/{robot_id}/status"

# --- PubSubNode ---
class PubSubNode:
    def __init__(self, ctx: zmq.Context, name: str, pub_port: int) -> None:
        self._ctx = ctx
        self._name = name
        self._pub = ctx.socket(zmq.PUB)
        self._pub.setsockopt(zmq.LINGER, 0)
        self._pub.bind(f"tcp://*:{pub_port}")

        self._subs: list[tuple[str, zmq.Socket]] = []
        self._running = False
        self._thread: threading.Thread | None = None
        logger.info("[%s] PUB bound on port %d", name, pub_port)

    def add_peer(self, peer_name: str, address: str, topics: list[str]) -> None:
        sub = self._ctx.socket(zmq.SUB)
        sub.setsockopt(zmq.LINGER, 0)
        sub.connect(address)
        for t in topics:
            sub.subscribe(t.encode())
        self._subs.append((peer_name, sub))
        logger.info("[%s] SUB connected to %s at %s, topics=%s",
                    self._name, peer_name, address, topics)

    def publish(self, topic: str, data: dict[str, Any]) -> None:
        payload = json.dumps(data)
        self._pub.send_multipart([topic.encode(), payload.encode()])

    def start(self, callback: Callable[[str, str, dict[str, Any]], None]) -> None:
        self._running = True
        self._thread = threading.Thread(
            target=self._recv_loop, args=(callback,), daemon=True
        )
        self._thread.start()

    def _recv_loop(self, callback):
        poller = zmq.Poller()
        for _, sub in self._subs:
            poller.register(sub, zmq.POLLIN)

        while self._running:
            try:
                events = dict(poller.poll(timeout=200))
            except zmq.ZMQError:
                break
            for peer_name, sub in self._subs:
                if sub in events:
                    try:
                        topic_b, payload_b = sub.recv_multipart(zmq.NOBLOCK)
                        topic = topic_b.decode()
                        data = json.loads(payload_b.decode())
                        callback(peer_name, topic, data)
                    except zmq.Again:
                        pass
                    except Exception:
                        logger.exception("Error receiving from %s", peer_name)

    def stop(self) -> None:
        self._running = False
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=2)
        for _, sub in self._subs:
            sub.close()
        self._pub.close()
        logger.info("[%s] PubSubNode stopped", self._name)
