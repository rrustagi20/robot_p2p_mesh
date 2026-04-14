#!/usr/bin/env python3
import argparse
import logging
import signal
import threading
import time

import zmq

from robot import utils as proto
from robot.utils import PubSubNode
from robot.jetbot import JetBot

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [ROBOT] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)


class RobotClient:
    def __init__(self, robot_id: str, cloud_host: str, cloud_port: int, token: str) -> None:
        self.robot_id = robot_id
        self.cloud_addr = f"tcp://{cloud_host}:{cloud_port}"
        self.token = token
        self.bot = JetBot(robot_id)
        self.ctx = zmq.Context()
        self.dealer = self.ctx.socket(zmq.DEALER)
        self.dealer.setsockopt(zmq.LINGER, 0)
        self.dealer.setsockopt_string(zmq.IDENTITY, f"robot:{robot_id}")
        self.mesh: PubSubNode | None = None
        self._running = True

    def register(self) -> bool:
        self.dealer.connect(self.cloud_addr)
        proto.send_msg(self.dealer, {
            "type": proto.REGISTER,
            "robot_id": self.robot_id,
            "token": self.token,
        })
        ack = proto.recv_msg(self.dealer)
        if ack and ack.get("status") == "ok":
            log.info("Registered with cloud as '%s'", self.robot_id)
            return True
        log.error("Registration failed: %s", ack)
        return False

    def _on_mesh_message(self, peer: str, topic: str, data: dict) -> None:
        log.info("  ← [%s] %s : %s", peer, topic, data)
        if topic == proto.command(self.robot_id):
            cmd = data.get("command", "")
            kwargs = {k: v for k, v in data.items() if k != "command"}
            self.bot.execute(cmd, **kwargs)

    def _sensor_publish_loop(self) -> None:
        while self._running and self.mesh:
            reading = self.bot.read_sensors()
            log.info("  → sensor: %s", reading)
            self.mesh.publish(proto.sensor(self.robot_id), reading)
            time.sleep(1)

    def _setup_mesh(self, info: dict) -> None:
        pub_port = info["pub_port"]
        peers = info["peers"]

        self.mesh = PubSubNode(self.ctx, "robot", pub_port)
        sub_topics = [
            proto.command(self.robot_id),
            proto.status(self.robot_id),
            proto.processed(self.robot_id),
        ]
        for peer in peers:
            self.mesh.add_peer(peer["name"], peer["pub_address"], sub_topics)
        self.mesh.start(self._on_mesh_message)

        self.mesh.publish(proto.status(self.robot_id), {
            "entity": "robot",
            "robot_id": self.robot_id,
            "status": "mesh_connected",
        })

        threading.Thread(target=self._sensor_publish_loop, daemon=True).start()
        log.info("Triangle mesh established – publishing sensor data")

    def run(self) -> None:
        if not self.register():
            return

        poller = zmq.Poller()
        poller.register(self.dealer, zmq.POLLIN)

        log.info("Waiting for mesh setup from cloud…")
        last_hb = time.time()

        while self._running:
            try:
                events = dict(poller.poll(timeout=500))
            except zmq.ZMQError:
                break

            now = time.time()
            if now - last_hb > 3.0:
                try:
                    proto.send_msg(self.dealer, {
                        "type": proto.HEARTBEAT,
                        "robot_id": self.robot_id,
                    })
                except zmq.ZMQError:
                    pass
                last_hb = now

            if self.dealer in events:
                msg = proto.recv_msg(self.dealer, zmq.NOBLOCK)
                if msg is None:
                    continue
                mtype = msg.get("type")
                if mtype == proto.MESH_READY:
                    self._setup_mesh(msg)
                elif mtype == proto.HEARTBEAT_ACK:
                    pass
                else:
                    log.warning("Unknown message type: %s", mtype)

    def shutdown(self) -> None:
        log.info("Shutting down…")
        self._running = False
        if self.mesh:
            self.mesh.stop()
        self.dealer.close()
        self.ctx.term()


def main() -> None:
    parser = argparse.ArgumentParser(description="Robot simulator")
    parser.add_argument("--id", default="robot_1", help="Robot ID")
    parser.add_argument("--cloud-host", default="localhost")
    parser.add_argument("--cloud-port", type=int, default=5555)
    parser.add_argument("--token", default="secret123", help="Auth token for control plane")
    args = parser.parse_args()

    client = RobotClient(args.id, args.cloud_host, args.cloud_port, args.token)
    signal.signal(signal.SIGINT, lambda *_: client.shutdown())
    signal.signal(signal.SIGTERM, lambda *_: client.shutdown())

    try:
        client.run()
    finally:
        client.shutdown()


if __name__ == "__main__":
    main()
