# HMI Dashboard and Path Planning Module  
### Swarm Robotics Project  
Developed by **Manoj Ananda**

---

## Overview
This module combines the **Human–Machine Interface (HMI)** and **Path Planning** functionalities of the Swarm Robotics Project. It provides a Streamlit-based dashboard for monitoring and controlling multiple mBots in real time, while also computing collision-free paths using an A*-based planner on the occupancy grid.

---

## Features

### 1. HMI / GUI Dashboard
- Built using **Streamlit** for real-time swarm monitoring and control
- Displays live bot positions on a 2D map using **Plotly**
- Shows robot status, battery level, and orientation
- Supports multi-bot monitoring
- Includes start, stop, reset, and configuration controls
- Provides pause/play control for individual robots

### 2. Real-Time MQTT Integration
- Receives telemetry and log data from robots through MQTT
- Publishes system commands and bot-specific commands
- Supports broker failover for reliable communication
- Tracks communication metrics such as latency and round-trip time

### 3. Live Map Visualization
- Displays robot positions, headings, paths, detected obstacles, and active objects
- Uses color-coded bot markers for easy identification
- Updates map continuously during operation
- Shows explored/free space through occupancy-grid-based updates

### 4. Occupancy Grid Management
- Maintains a grid representation of the arena
- Marks:
  - free space
  - obstacle cells
  - explored path regions
- Supports both dynamic and predefined grid modes
- Calculates coverage percentage of the arena

### 5. Virtual Wall Control
- Detects when robots are approaching arena boundaries
- Sends warning commands to bots near walls or corners
- Helps prevent robots from leaving the operating region

### 6. Gripper Task Coordination
- Detects object reports from search bots
- Selects the best gripper bot based on:
  - battery level
  - travel distance
- Assigns the task and sends planned path instructions
- Also plans return path to drop zone and home position

---

## Path Planning Features

### 7. A* Based Path Planning
- Uses **A\*** algorithm for collision-free path computation
- Plans path on the occupancy grid from robot position to target location
- Considers blocked cells as obstacles
- Uses Manhattan distance as heuristic

### 8. Backup Route Planning
- If direct path is unavailable, the planner searches for an alternative entry through the free grey region
- Improves robustness when the goal is hard to reach directly

### 9. Instruction Generation
- Converts the planned path into robot movement instructions
- Generates commands such as:
  - `turn`
  - `move`
- Compresses consecutive path segments into simpler movement steps
- Adapts instructions based on the robot’s current heading

---

## How to Use the GUI

1. **Get the project files**
   - Use `git pull` to update the latest changes  
   - Or use `git clone` if the repository is not available on your local system

2. **Install the required libraries**
   - Make sure all required Python packages are installed before running the GUI (python:3.11.0 , paho-mqtt:1.6.1, streamlit:1.51.0)

3. **Open the GUI folder**
   - Go to the path:  
     `swarm > Final Production Code > HMI`
   - Open terminal in this folder  
   - You can right-click and choose **Open in Terminal**, or use `cd` in terminal until you reach the folder

4. **Run the GUI**
   - In terminal, type:
   ```bash
   python -m streamlit run finalGUI.py