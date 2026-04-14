# Robot Mesh – Real-Time Triangle Data Channel

A real-time data channel system connecting three components — **Robot**, **Cloud Service** (with **Player**), and **User** — through a peer-to-peer triangle pub/sub mesh.

```
      Player (Cloud)
         / \
        /   \
       /     \
  Robot ───── User
```

## 1. Architecture Overview

| Component | Role |
|---|---|
| **Cloud Service** | Central orchestrator. Accepts robot registrations, tracks heartbeats, lets users list/connect to robots, and spawns a Player process per session. |
| **Player** | Cloud-side data processor spawned per robot session. Subscribes to raw sensor data, classifies it, and republishes processed results. |
| **Robot** | Edge-device simulator. Registers with the cloud, sends heartbeats, publishes sensor data every second, and executes commands via a simulated JetBot SDK. |
| **User** | CLI remote-operator terminal. Lists robots, connects to one, views sensor + processed data in real time, and sends motor commands. |

**Control plane** – ZeroMQ ROUTER/DEALER between cloud ↔ robot/user/player for registration, heartbeats, and mesh orchestration.

**Data plane** – ZeroMQ PUB/SUB triangle mesh. Each entity binds one PUB socket and connects SUB sockets to the other two peers. Topic-based filtering ensures each entity receives only relevant messages.

### Pub/Sub Topics

| Topic | Publisher | Subscriber(s) | Purpose |
|---|---|---|---|
| `robot/{id}/sensor` | Robot | Player, User | Raw sensor telemetry |
| `robot/{id}/command` | User | Robot | Motor commands |
| `robot/{id}/processed` | Player | User | Analysed / enriched data |
| `robot/{id}/status` | Any | All | Status updates |

## 2. Setup Instructions

### Prerequisites

- Python 3.10+
- pip

### Install dependencies

```bash
pip install -r requirements.txt
```

This installs [pyzmq](https://pyzmq.readthedocs.io/), which bundles libzmq.

## 3. How to Run

Open **three terminals** from the project root directory.

**Terminal 1 – Cloud Service**
```bash
python -m cloud_service.main
```

**Terminal 2 – Robot**
```bash
python -m robot.main --id robot_1
```

**Terminal 3 – User**
```bash
python -m user.main
```

### User CLI commands

Once the user client starts:

```
user> list                   # shows connected robots
user> connect robot_1        # forms the triangle mesh
user> forward                # send 'forward' command to robot
user> forward 0.8            # forward at speed 0.8
user> left                   # turn left
user> stop                   # stop motors
user> status                 # publish a status ping
user> quit                   # exit
```

### Expected output

1. **Robot** registers and begins sending heartbeats.
2. **User** lists the robot, then requests a connection.
3. **Cloud** spawns a **Player** process and distributes mesh configuration.
4. All three entities form the triangle mesh.
5. **Robot** publishes `{"state": 25.5, "heading": 0.0, ...}` every second.
6. **Player** receives sensor data, classifies state, publishes `{"state": 25.5, "status": "normal", ...}`.
7. **User** sees both raw sensor and processed data in real time.
8. **User** sends commands (`forward`, `stop`, …) which the **Robot** executes via the JetBot SDK.

## 4. Design Decisions & Assumptions

- **ZeroMQ** was chosen for both control and data planes because it provides lightweight, brokerless messaging with built-in reconnection, topic filtering, and multi-pattern socket support — ideal for a peer-to-peer mesh.
- **Security**: The control plane uses token-based authentication to prevent unauthorized robots from registering and unauthorized users from connecting. (For full production, CurveZMQ would be enabled for end-to-end encryption).
- **Benchmarking**: Sensor payloads include timestamps, allowing the User client to calculate and log real-time latency for both raw and processed data.
- **ROUTER/DEALER** pattern on the control plane allows the cloud to address any connected client by identity at any time (asynchronous push to robot when mesh is ready).
- **PUB/SUB** pattern on the data plane forms the triangle: each vertex binds one PUB socket and connects SUB sockets to the other two vertices.
- **Player is spawned as a subprocess** by the cloud service to match the spec ("spawns a cloud-side component/process"). Process isolation means a crashing player doesn't take down the cloud.
- The **JetBot SDK** (`robot/jetbot.py`) is a simulated stub mirroring the NVIDIA JetBot Python API. In production it would interface with real hardware.
- **Single-machine simulation**: all addresses default to `localhost`. Pass `--cloud-host <ip>` to run across machines.
- **Port allocation**: the cloud assigns mesh ports starting at 6000, incrementing by 3 per session (robot PUB, player PUB, user PUB).
- **Heartbeat timeout**: robots are considered offline after 15 seconds without a heartbeat (heartbeats sent every 3 seconds).

## 5. Testing & Verification

### Manual smoke test

Run the three components as described above and verify:
- `list` shows `robot_1` online
- `connect robot_1` prints "Mesh ready!"
- Robot logs show sensor data being published
- Player logs show sensor data received and processed data published
- User logs show both sensor and processed data arriving
- `forward`, `stop`, etc. are received and executed by the robot

### Automated tests

```bash
python -m pytest tests/ -v
```

## Project Structure

```
├── cloud_service/
│   ├── main.py          # Cloud service (ROUTER socket, robot registry, player spawning)
│   ├── player.py        # Player process (sensor processing, PUB/SUB)
│   └── utils.py         # Shared ZeroMQ wrappers
├── robot/
│   ├── main.py          # Robot simulator (heartbeats, sensor publishing, command execution)
│   ├── jetbot.py        # Simulated JetBot SDK
│   └── utils.py         # Shared ZeroMQ wrappers
├── user/
│   ├── main.py          # User CLI client (list, connect, send commands)
│   └── utils.py         # Shared ZeroMQ wrappers
├── tests/
│   └── test_system.py   # Unit tests
├── requirements.txt
└── README.md
```
