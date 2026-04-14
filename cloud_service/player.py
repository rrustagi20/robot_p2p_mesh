#!/usr/bin/env python3
import argparse
import logging
import signal
import time

import zmq

from cloud_service import utils as proto
from cloud_service.utils import PubSubNode

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [PLAYER] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

STATE_WARN = 26.0
STATE_CRITICAL = 28.0

def classify_state(state: float) -> str:
    if state >= STATE_CRITICAL:
        return "critical"
    if state >= STATE_WARN:
        return "warning"
    return "normal"

class Player:
    def __init__(self, robot_id, cloud_host, cloud_port, pub_port, peers, token) -> None:
        self.robot_id = robot_id
        self.ctx = zmq.Context()
        self.pub_port = pub_port
        self.peers = peers
        self.token = token
        self.cloud_addr = f"tcp://{cloud_host}:{cloud_port}"
        self._running = True
        self.mesh: PubSubNode | None = None

    def _signal_ready(self) -> None:
        dealer = self.ctx.socket(zmq.DEALER)
        dealer.setsockopt(zmq.LINGER, 0)
        dealer.setsockopt_string(zmq.IDENTITY, f"player:{self.robot_id}")
        dealer.connect(self.cloud_addr)
        proto.send_msg(dealer, {
            "type": proto.PLAYER_READY,
            "robot_id": self.robot_id,
            "token": self.token,
        })
        dealer.close()

    def _on_message(self, peer: str, topic: str, data: dict) -> None:
        log.info("  ← [%s] %s : %s", peer, topic, data)
        if topic == proto.sensor(self.robot_id):
            self._process_sensor(data)

    def _process_sensor(self, raw: dict) -> None:
        state_val = raw.get("state", 0.0)
        processed = {
            **raw,
            "status": classify_state(state_val),
            "processed_by": "player",
            "player_timestamp": time.time(),
        }
        log.info("  → processed: %s", processed)
        if self.mesh:
            self.mesh.publish(proto.processed(self.robot_id), processed)

    def run(self) -> None:
        self.mesh = PubSubNode(self.ctx, "player", self.pub_port)

        sub_topics = [
            proto.sensor(self.robot_id),
            proto.status(self.robot_id),
        ]
        for name, addr in self.peers:
            self.mesh.add_peer(name, addr, sub_topics)

        self.mesh.start(self._on_message)
        self._signal_ready()

        self.mesh.publish(proto.status(self.robot_id), {
            "entity": "player",
            "robot_id": self.robot_id,
            "status": "online",
        })

        log.info("Player for '%s' ready – processing sensor data", self.robot_id)

        while self._running:
            time.sleep(1)

    def shutdown(self) -> None:
        log.info("Shutting down player for '%s'", self.robot_id)
        self._running = False
        if self.mesh:
            self.mesh.stop()
        self.ctx.term()


def parse_peer(s: str) -> tuple[str, str]:
    name, addr = s.split(",", 1)
    return name.strip(), addr.strip()


def main() -> None:
    parser = argparse.ArgumentParser(description="Player (cloud-side)")
    parser.add_argument("--robot-id", required=True)
    parser.add_argument("--cloud-host", default="localhost")
    parser.add_argument("--cloud-port", type=int, default=5555)
    parser.add_argument("--pub-port", type=int, required=True)
    parser.add_argument("--token", default="secret123", help="Auth token for control plane")
    parser.add_argument("--peer", action="append", required=True,
                        help="name,address  (e.g. robot,tcp://localhost:6000)")
    args = parser.parse_args()

    peers = [parse_peer(p) for p in args.peer]
    player = Player(args.robot_id, args.cloud_host, args.cloud_port,
                    args.pub_port, peers, args.token)
    signal.signal(signal.SIGINT, lambda *_: player.shutdown())
    signal.signal(signal.SIGTERM, lambda *_: player.shutdown())

    try:
        player.run()
    finally:
        player.shutdown()


if __name__ == "__main__":
    main()
