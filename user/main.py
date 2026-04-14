#!/usr/bin/env python3
import argparse
import logging
import signal
import time
import uuid

import zmq

from user import utils as proto
from user.utils import PubSubNode

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [USER] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)


class UserClient:
    def __init__(self, cloud_host: str, cloud_port: int, token: str) -> None:
        self.cloud_addr = f"tcp://{cloud_host}:{cloud_port}"
        self.token = token
        self.uid = f"user_{uuid.uuid4().hex[:8]}"
        self.ctx = zmq.Context()
        self.dealer = self.ctx.socket(zmq.DEALER)
        self.dealer.setsockopt(zmq.LINGER, 0)
        self.dealer.setsockopt_string(zmq.IDENTITY, self.uid)
        self.dealer.connect(self.cloud_addr)

        self.mesh: PubSubNode | None = None
        self.robot_id: str | None = None
        self._running = True

    def list_robots(self) -> list[dict]:
        proto.send_msg(self.dealer, {"type": proto.LIST_ROBOTS, "token": self.token})
        resp = proto.recv_msg(self.dealer)
        if resp and resp.get("type") == proto.ROBOT_LIST:
            return resp["robots"]
        return []

    def connect_robot(self, robot_id: str) -> bool:
        proto.send_msg(self.dealer, {
            "type": proto.CONNECT_ROBOT,
            "robot_id": robot_id,
            "token": self.token,
        })
        ack = proto.recv_msg(self.dealer)
        if not ack:
            log.error("No response from cloud")
            return False
        if ack.get("type") == proto.CONNECT_ACK and ack.get("status") != "ok":
            log.error("Connection refused: %s", ack.get("message"))
            return False
        if ack.get("type") == proto.CONNECT_ACK:
            log.info(ack.get("message", ""))

        self.robot_id = robot_id
        return True

    def _on_mesh_message(self, peer: str, topic: str, data: dict) -> None:
        now = time.time()
        latency_info = ""
        if "timestamp" in data:
            lat_ms = (now - data["timestamp"]) * 1000
            latency_info = f" [latency: {lat_ms:.1f}ms]"
        if "player_timestamp" in data:
            plat_ms = (now - data["player_timestamp"]) * 1000
            latency_info += f" [player_latency: {plat_ms:.1f}ms]"

        log.info("  ← [%s] %s : %s%s", peer, topic, data, latency_info)

    def _setup_mesh(self, info: dict) -> None:
        pub_port = info["pub_port"]
        peers = info["peers"]
        self.robot_id = info.get("robot_id", self.robot_id)

        self.mesh = PubSubNode(self.ctx, "user", pub_port)
        sub_topics = [
            proto.sensor(self.robot_id),
            proto.processed(self.robot_id),
            proto.status(self.robot_id),
        ]
        for peer in peers:
            self.mesh.add_peer(peer["name"], peer["pub_address"], sub_topics)
        self.mesh.start(self._on_mesh_message)

        self.mesh.publish(proto.status(self.robot_id), {
            "entity": "user",
            "user_id": self.uid,
            "status": "mesh_connected",
        })
        log.info("Triangle mesh established – ready for commands")

    def _send_command(self, command: str, **kwargs) -> None:
        if not self.mesh or not self.robot_id:
            log.warning("Not connected to any robot")
            return
        payload = {"command": command, **kwargs}
        log.info("  → command: %s", payload)
        self.mesh.publish(proto.command(self.robot_id), payload)

    def run(self) -> None:
        print("\n=== Robot Mesh User Client ===")
        print(f"Connected to cloud at {self.cloud_addr}")
        print("Type 'help' for available commands.\n")

        while self._running:
            try:
                line = input("user> ").strip()
            except (EOFError, KeyboardInterrupt):
                break
            if not line:
                continue

            parts = line.split()
            cmd = parts[0].lower()

            if cmd == "help":
                self._print_help()
            elif cmd == "list":
                self._cmd_list()
            elif cmd == "connect" and len(parts) >= 2:
                self._cmd_connect(parts[1])
            elif cmd in ("forward", "backward", "left", "right"):
                speed = float(parts[1]) if len(parts) > 1 else None
                kw = {"speed": speed} if speed is not None else {}
                self._send_command(cmd, **kw)
            elif cmd == "stop":
                self._send_command("stop")
            elif cmd == "status":
                if self.mesh and self.robot_id:
                    self.mesh.publish(proto.status(self.robot_id), {
                        "entity": "user",
                        "user_id": self.uid,
                        "status": "ping",
                    })
            elif cmd in ("quit", "exit"):
                break
            else:
                print(f"Unknown command: {cmd}  (type 'help')")

    def _print_help(self) -> None:
        print("""
  connect <robot_id>    - Connect to a robot
  list                  - List connected robots
  forward  [speed]      - Drive forward
  backward [speed]      - Drive backward
  left     [speed]      - Turn left
  right    [speed]      - Turn right
  stop                  - Stop motors
  status                - Send a status ping
  quit                  - Disconnect
""")

    def _cmd_list(self) -> None:
        robots = self.list_robots()
        if not robots:
            print("  No robots registered.")
            return
        print(f"  {'Robot ID':<20} {'Online':<10} {'Connected'}")
        print(f"  {'--------':<20} {'------':<10} {'---------'}")
        for r in robots:
            print(f"  {r['robot_id']:<20} {str(r['online']):<10} {r['connected']}")

    def _cmd_connect(self, robot_id: str) -> None:
        if self.mesh:
            print("  Already connected to a robot. Restart to connect to another.")
            return
        if not self.connect_robot(robot_id):
            return
        print("  Waiting for mesh setup…")

        poller = zmq.Poller()
        poller.register(self.dealer, zmq.POLLIN)
        start = time.time()

        while time.time() - start < 10:
            try:
                events = dict(poller.poll(timeout=1000))
            except zmq.ZMQError:
                break

            if self.dealer in events:
                msg = proto.recv_msg(self.dealer, zmq.NOBLOCK)
                if msg and msg.get("type") == proto.MESH_READY:
                    self._setup_mesh(msg)
                    print("  Mesh ready! You can now send commands.")
                    return

        print("  Timeout waiting for mesh. Try again.")

    def shutdown(self) -> None:
        log.info("Shutting down…")
        self._running = False
        if self.mesh:
            self.mesh.stop()
        self.dealer.close()
        self.ctx.term()


def main() -> None:
    parser = argparse.ArgumentParser(description="User CLI client")
    parser.add_argument("--cloud-host", default="localhost")
    parser.add_argument("--cloud-port", type=int, default=5555)
    parser.add_argument("--token", default="secret123", help="Auth token for control plane")
    args = parser.parse_args()

    client = UserClient(args.cloud_host, args.cloud_port, args.token)
    signal.signal(signal.SIGINT, lambda *_: client.shutdown())
    signal.signal(signal.SIGTERM, lambda *_: client.shutdown())

    try:
        client.run()
    finally:
        client.shutdown()


if __name__ == "__main__":
    main()
