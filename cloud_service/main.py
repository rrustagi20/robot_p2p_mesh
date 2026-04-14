#!/usr/bin/env python3
import argparse
import logging
import signal
import subprocess
import sys
import time

import zmq

from cloud_service import utils as proto

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [CLOUD] %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger(__name__)

HEARTBEAT_TIMEOUT_S = 15.0
BASE_MESH_PORT = 6000
PORTS_PER_MESH = 3  # robot, player, user


class RobotRecord:
    def __init__(self, robot_id: str, identity: bytes) -> None:
        self.robot_id = robot_id
        self.identity = identity
        self.last_heartbeat: float = time.time()
        self.mesh_id: int | None = None
        self.player_proc: subprocess.Popen | None = None

    @property
    def online(self) -> bool:
        return (time.time() - self.last_heartbeat) < HEARTBEAT_TIMEOUT_S

    @property
    def connected(self) -> bool:
        return self.mesh_id is not None


class CloudService:
    def __init__(self, port: int, host: str, auth_token: str) -> None:
        self.port = port
        self.host = host
        self.auth_token = auth_token
        self.ctx = zmq.Context()
        self.router = self.ctx.socket(zmq.ROUTER)
        self.router.setsockopt(zmq.LINGER, 0)
        self.router.bind(f"tcp://*:{port}")

        self.robots: dict[str, RobotRecord] = {}
        self._next_mesh_id = 0
        self._running = True
        log.info("Cloud service listening on port %d", port)

    def _alloc_mesh_ports(self) -> tuple[int, int, int]:
        base = BASE_MESH_PORT + self._next_mesh_id * PORTS_PER_MESH
        self._next_mesh_id += 1
        return base, base + 1, base + 2

    def _verify_token(self, msg: dict, identity: bytes) -> bool:
        if msg.get("token") != self.auth_token:
            log.warning("Authentication failed for identity %s", identity)
            proto.router_send(self.router, identity, {
                "type": "error",
                "message": "Invalid authentication token",
            })
            return False
        return True

    def _handle_register(self, identity: bytes, msg: dict) -> None:
        if not self._verify_token(msg, identity): return
        robot_id = msg["robot_id"]
        if robot_id in self.robots:
            old = self.robots[robot_id]
            if old.online:
                proto.router_send(self.router, identity, {
                    "type": proto.REGISTER_ACK,
                    "status": "error",
                    "message": f"Robot '{robot_id}' already registered",
                })
                log.warning("Duplicate registration rejected: %s", robot_id)
                return
            log.info("Stale record for '%s' replaced", robot_id)
            self._cleanup_robot(robot_id)

        self.robots[robot_id] = RobotRecord(robot_id, identity)
        proto.router_send(self.router, identity, {
            "type": proto.REGISTER_ACK,
            "status": "ok",
        })
        log.info("Robot registered: %s", robot_id)

    def _handle_heartbeat(self, identity: bytes, msg: dict) -> None:
        robot_id = msg.get("robot_id", "")
        rec = self.robots.get(robot_id)
        if rec:
            rec.last_heartbeat = time.time()
            rec.identity = identity
        proto.router_send(self.router, identity, {"type": proto.HEARTBEAT_ACK})

    def _handle_list_robots(self, identity: bytes, msg: dict) -> None:
        if not self._verify_token(msg, identity): return
        robots = [
            {
                "robot_id": r.robot_id,
                "online": r.online,
                "connected": r.connected,
            }
            for r in self.robots.values()
        ]
        proto.router_send(self.router, identity, {
            "type": proto.ROBOT_LIST,
            "robots": robots,
        })

    def _handle_connect_robot(self, user_identity: bytes, msg: dict) -> None:
        if not self._verify_token(msg, user_identity): return
        robot_id = msg["robot_id"]
        rec = self.robots.get(robot_id)

        if not rec or not rec.online:
            proto.router_send(self.router, user_identity, {
                "type": proto.CONNECT_ACK,
                "status": "error",
                "message": f"Robot '{robot_id}' not found or offline",
            })
            return

        if rec.connected:
            proto.router_send(self.router, user_identity, {
                "type": proto.CONNECT_ACK,
                "status": "error",
                "message": f"Robot '{robot_id}' already has an active session",
            })
            return

        robot_port, player_port, user_port = self._alloc_mesh_ports()
        rec.mesh_id = self._next_mesh_id - 1

        proto.router_send(self.router, user_identity, {
            "type": proto.CONNECT_ACK,
            "status": "ok",
            "message": "Spawning player, mesh will be ready shortly…",
        })

        if not self._spawn_player(rec, robot_id, player_port,
                                  robot_port, user_port):
            proto.router_send(self.router, user_identity, {
                "type": proto.CONNECT_ACK,
                "status": "error",
                "message": "Failed to spawn player process",
            })
            rec.mesh_id = None
            return

        log.info("Sending mesh_ready to robot '%s' and user", robot_id)
        proto.router_send(self.router, rec.identity, {
            "type": proto.MESH_READY,
            "robot_id": robot_id,
            "pub_port": robot_port,
            "peers": [
                {"name": "player", "pub_address": f"tcp://localhost:{player_port}"},
                {"name": "user", "pub_address": f"tcp://localhost:{user_port}"},
            ],
        })
        proto.router_send(self.router, user_identity, {
            "type": proto.MESH_READY,
            "robot_id": robot_id,
            "pub_port": user_port,
            "peers": [
                {"name": "robot", "pub_address": f"tcp://localhost:{robot_port}"},
                {"name": "player", "pub_address": f"tcp://localhost:{player_port}"},
            ],
        })

    def _handle_player_ready(self, _identity: bytes, msg: dict) -> None:
        robot_id = msg.get("robot_id", "")
        log.info("Player for '%s' is ready", robot_id)

    def _spawn_player(self, rec, robot_id, player_port, robot_port, user_port) -> bool:
        try:
            proc = subprocess.Popen(
                [
                    sys.executable, "-m", "cloud_service.player",
                    "--robot-id", robot_id,
                    "--cloud-host", self.host,
                    "--cloud-port", str(self.port),
                    "--pub-port", str(player_port),
                    "--token", self.auth_token,
                    "--peer", f"robot,tcp://localhost:{robot_port}",
                    "--peer", f"user,tcp://localhost:{user_port}",
                ],
                stdout=sys.stdout,
                stderr=sys.stderr,
            )
            rec.player_proc = proc
            log.info("Spawned player (pid=%d) for '%s' on port %d",
                     proc.pid, robot_id, player_port)
            time.sleep(0.5)
            return True
        except Exception:
            log.exception("Failed to spawn player for '%s'", robot_id)
            return False

    def _cleanup_robot(self, robot_id: str) -> None:
        rec = self.robots.get(robot_id)
        if not rec:
            return
        if rec.player_proc and rec.player_proc.poll() is None:
            rec.player_proc.terminate()
            rec.player_proc.wait(timeout=5)
            log.info("Terminated player for '%s'", robot_id)
        del self.robots[robot_id]

    def _check_heartbeats(self) -> None:
        stale = [rid for rid, r in self.robots.items() if not r.online]
        for rid in stale:
            log.warning("Robot '%s' timed out – removing", rid)
            self._cleanup_robot(rid)

    def run(self) -> None:
        poller = zmq.Poller()
        poller.register(self.router, zmq.POLLIN)
        last_hb_check = time.time()

        while self._running:
            try:
                events = dict(poller.poll(timeout=1000))
            except zmq.ZMQError:
                break

            if self.router in events:
                result = proto.router_recv(self.router, zmq.NOBLOCK)
                if result:
                    identity, msg = result
                    mtype = msg.get("type", "")
                    if mtype == proto.REGISTER:
                        self._handle_register(identity, msg)
                    elif mtype == proto.HEARTBEAT:
                        self._handle_heartbeat(identity, msg)
                    elif mtype == proto.LIST_ROBOTS:
                        self._handle_list_robots(identity, msg)
                    elif mtype == proto.CONNECT_ROBOT:
                        self._handle_connect_robot(identity, msg)
                    elif mtype == proto.PLAYER_READY:
                        self._handle_player_ready(identity, msg)
                    else:
                        log.warning("Unknown message: %s", msg)

            now = time.time()
            if now - last_hb_check > 5.0:
                self._check_heartbeats()
                last_hb_check = now

    def shutdown(self) -> None:
        log.info("Shutting down…")
        self._running = False
        for rid in list(self.robots):
            self._cleanup_robot(rid)
        self.router.close()
        self.ctx.term()


def main() -> None:
    parser = argparse.ArgumentParser(description="Cloud service")
    parser.add_argument("--port", type=int, default=5555)
    parser.add_argument("--host", default="localhost",
                        help="Hostname that peers use to reach this service")
    parser.add_argument("--token", default="secret123", help="Auth token for control plane")
    args = parser.parse_args()

    svc = CloudService(args.port, args.host, args.token)
    signal.signal(signal.SIGINT, lambda *_: svc.shutdown())
    signal.signal(signal.SIGTERM, lambda *_: svc.shutdown())

    try:
        svc.run()
    finally:
        svc.shutdown()


if __name__ == "__main__":
    main()
