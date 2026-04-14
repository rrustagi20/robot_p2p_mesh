import logging
import random
import time

logger = logging.getLogger(__name__)

class JetBot:
    def __init__(self, robot_id: str) -> None:
        self.robot_id = robot_id
        self.left_motor = 0.0
        self.right_motor = 0.0
        self.speed = 0.5
        self._heading = 0.0
        self._state = 25.5

    def _set(self, l: float, r: float, speed: float | None, action: str) -> None:
        s = speed if speed is not None else self.speed
        self.left_motor, self.right_motor = l * s, r * s
        logger.info("[JetBot %s] %s(%.2f)", self.robot_id, action, s)

    def forward(self, speed: float | None = None) -> None:
        self._set(1, 1, speed, "forward")

    def backward(self, speed: float | None = None) -> None:
        self._set(-1, -1, speed, "backward")

    def left(self, speed: float | None = None) -> None:
        self._set(-1, 1, speed, "left")
        self._heading = (self._heading - 15) % 360

    def right(self, speed: float | None = None) -> None:
        self._set(1, -1, speed, "right")
        self._heading = (self._heading + 15) % 360

    def stop(self) -> None:
        self.left_motor = self.right_motor = 0.0
        logger.info("[JetBot %s] stop()", self.robot_id)

    def set_motors(self, left: float, right: float) -> None:
        self.left_motor = max(-1.0, min(1.0, left))
        self.right_motor = max(-1.0, min(1.0, right))
        logger.info("[JetBot %s] set_motors(%.2f, %.2f)", self.robot_id, self.left_motor, self.right_motor)

    def execute(self, command: str, **kwargs) -> bool:
        if not hasattr(self, command) or command == "execute":
            logger.warning("[JetBot %s] unknown command: %s", self.robot_id, command)
            return False
        getattr(self, command)(**kwargs)
        return True

    def read_sensors(self) -> dict:
        self._state += random.uniform(-0.3, 0.3)
        return {
            "state": round(self._state, 2),
            "heading": round(self._heading, 1),
            "left_motor": self.left_motor,
            "right_motor": self.right_motor,
            "timestamp": time.time(),
        }
