# Swarm Robotics – Gripper Bot Control System

## Authors

### Primary Implementation
- **Thejasri Devi Bhaskar**

### Camera and Gripping Logic
- **Kishan Harshukh Kalariya – Camera System**

---

# Overview

This repository contains the control software for **Gripper Bots** used in a swarm robotics system built using **mBot2 robots, CyberPi, Pixy Mon Smart Camera, and MQTT communication**.

The robots are capable of:

- Receiving navigation commands from a **Swarm Dashboard GUI**
- Navigating to detected object locations
- Detecting objects using the **Smart Camera**
- Performing precise alignment for object picking
- Picking objects using a **servo-driven gripper**
- Returning to a designated **drop zone**
- Avoiding obstacles during navigation
- Publishing telemetry and status through **MQTT**

The system operates as part of a **multi-mBot swarm architecture**, where **search robots detect objects and gripper robots perform the pickup task**.

---

# Robot Configuration

Two **Gripper mBots** are used in the system.

| Robot | Role | Initial Position | Orientation |
|------|------|------|------|
| Gripper Bot 1 | Object Pickup Robot | **(-20, 110)** | **Facing North** |
| Gripper Bot 2 | Object Pickup Robot | **(60, 0)** | **Facing North** |

Positions are defined in **centimeters within a global grid coordinate system**.

Orientation states used by the robots:

```
north
east
south
west
```

Both robots start the mission **facing north**.

---

# Hardware Components

Each Gripper Bot contains the following hardware components.

## Robot Platform
- **Makeblock mBot2**
- **CyberPi controller**

## Sensors
- **Pixy Mon Smart Camera**
  - Used for color-based object detection
  - Provides object coordinates `(x, y)`

- **Ultrasonic Sensor**
  - Used for obstacle detection

## Actuators
- **Differential drive motors**
- **Servo motor (S3)** controlling the gripper mechanism

## Communication
- **WiFi via CyberPi**
- **MQTT protocol**

---

# Software Architecture

The robot control software follows a **modular class-based architecture**.

Main modules:

| Module | Purpose |
|------|------|
| MQTT Client | Handles robot communication with swarm controller |
| Movement Controller | Executes navigation instructions |
| Pose Estimator | Tracks robot position and orientation |
| PID Controller | Maintains straight motion |
| Obstacle Avoider | Detects and avoids obstacles |
| Object Picking Logic | Handles object detection and gripper control |
| Telemetry System | Publishes robot status and data |

---

# MQTT Communication

Robots communicate with the swarm controller using the **MQTT publish–subscribe model**.

Two public brokers are used for redundancy:

```
broker.hivemq.com
test.mosquitto.org
```

Communication uses **QoS 0 (At Most Once Delivery)** to reduce communication latency.

## MQTT Topics

| Topic | Description |
|------|------|
| `swarm/mbot1/command` | Commands for Gripper Bot 1 |
| `swarm/mbot/command` | Global swarm commands |
| `swarm/mbot1/data` | Robot telemetry |
| `swarm/mbot1/log` | Event logging |
| `swarm/mbot4/data` | Search robot telemetry |
| `swarm/mbot5/data` | Search robot telemetry |

---

# Supported Commands

The robot supports the following commands:

```
start
execute_path
pause
play
stop
```

| Command | Function |
|------|------|
| start | Initializes robot and prepares for mission |
| execute_path | Executes navigation instructions |
| pause | Temporarily pauses robot motion |
| play | Resumes motion after pause |
| stop | Immediately stops robot |

---

# Navigation System

Robot navigation is controlled by a **Movement Controller** combined with a **PID controller** to maintain straight-line movement.

## PID Parameters

```
Kp = 0.835
Ki = 0.013
Kd = 0.11
```

Yaw data from the **CyberPi IMU** is used to correct motor speeds and maintain heading.

---

# Pose Estimation

Robot pose is estimated using:

- Wheel encoder odometry
- IMU yaw readings

The robot tracks:

```
x position (cm)
y position (cm)
heading angle (theta)
orientation (north/east/south/west)
```

Example pose:

```
(x, y, orientation)
(-20, 110, north)
```

---

# Obstacle Avoidance

Obstacle detection uses the **ultrasonic sensor**.

The system classifies obstacles into three categories:

| Type | Description |
|------|------|
| STATIC | Stationary obstacle |
| FACE_ON | Obstacle directly blocking path |
| PERPENDICULAR | Obstacle crossing path |

If an obstacle is detected, the robot performs an **escape maneuver** consisting of:

1. Side movement  
2. Forward escape  
3. Re-entry into original lane  

---

# Object Detection and Picking

Object detection is performed using the **Smart Camera color recognition mode**.

The camera continuously outputs object coordinates:

```
ball_x
ball_y
```

## Picking Algorithm

The picking process consists of two main phases.

### Phase 1 — X Alignment

The robot rotates until the object lies within the horizontal target window:

```
140 ≤ ball_x ≤ 180
```

### Phase 2 — Y Alignment

The robot moves forward until the object reaches the vertical center:

```
center_y = 185
```

When both X and Y conditions are satisfied:

1. Robot moves forward slightly  
2. Servo closes the gripper  
3. Object is successfully picked  

---

# Drop Zone Operation

After picking an object:

1. Robot receives a **return path**  
2. Navigates to the **drop zone**  
3. Opens the gripper to release the object  
4. Moves backward slightly  
5. Resets the gripper  
6. Waits for the next mission  

---

# Swarm Coordination

The system operates alongside **search robots** (`mbot4` and `mbot5`).

Search robots scan the environment and publish:

```
status = object_detected
```

Workflow:

1. Search robot detects an object  
2. One search robot becomes **SEARCH_OWNER**  
3. Gripper robot receives navigation path  
4. Robot moves to object location  
5. Robot performs picking operation  

This prevents **multiple robots targeting the same object**.

---

# Telemetry

Each robot continuously publishes telemetry data:

```json
{
  "bot_ID": 1,
  "battery": 87,
  "x": -20,
  "y": 110,
  "Orientation": "north",
  "status": "Idle"
}
```

---

# Logging

Example log message:

```json
{
  "bot_ID": 1,
  "level": "INFO",
  "message": "Pick complete",
  "time": 123456,
  "x": 10,
  "y": 40,
  "heading": 90,
  "status": "Object Picked"
}
```

---

# Multithreading

The system uses lightweight threads to handle concurrent tasks.

| Thread | Function |
|------|------|
| MQTT Loop | Network communication |
| Motion Controller | Robot movement |
| Object Picking | Camera-based alignment |
| Telemetry | Continuous data publishing |

This allows **real-time operation without blocking robot movement**.

---

# System Workflow

```
Start mBot
   ↓
Connect WiFi
   ↓
Connect MQTT Broker
   ↓
Wait for Command
   ↓
Receive Navigation Path
   ↓
Navigate to Object Location
   ↓
Detect Object
   ↓
Align and Pick Object
   ↓
Receive Return Path
   ↓
Navigate to Drop Zone
   ↓
Release Object
   ↓
Wait for Next Task
```

---

# Dependencies

The following Python modules are required:

```
cyberpi
mbot2
mbuild
socket
struct
json
math
_thread
time
```

These modules are available in the **Makeblock CyberPi Python environment**.