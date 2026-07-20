# Swarm Robotics Project

## Overview
This project is a **multi-robot swarm system** designed for autonomous object search, pickup, and delivery inside a defined arena. It combines **search bots**, **gripper bots**, **MQTT communication**, a **Streamlit-based HMI dashboard**, and **A\*-based path planning** to coordinate tasks in real time.

## Project Contributors
- Manoj Ananda
- Thejasri Devi Bhaskar
- Kishan Harshukh Kalariya
- Sai Ramesh Gurram Nalani Chandra
- Parthiv Tarapara
- RonakRajendra Bheda
- Nileshkumar Chauhan
- Krishkumar Golakiya

## Main Objectives
- Detect objects in the arena
- Assign the best available robot for pickup
- Navigate safely using path planning
- Avoid obstacles during motion
- Pick and drop objects autonomously
- Monitor all robots through a live dashboard

## Main Modules

### 1. Search Bots
- Explore the arena and detect objects
- Send object detection information to the system
- Support swarm-level task coordination

### 2. Gripper Bots
- Receive pickup tasks
- Navigate to target objects
- Pick and drop objects using a gripper mechanism
- Return to drop zone or home position

### 3. Communication Module
- Uses **MQTT** for command and telemetry exchange
- Connects robots and dashboard in real time
- Publishes robot status, battery, position, and logs

### 4. HMI Dashboard
- Built using **Streamlit**
- Shows live robot positions, status, battery, and paths
- Provides controls such as start, stop, reset, and configuration

### 5. Path Planning
- Uses **A\*** algorithm on an occupancy grid
- Generates collision-free paths for robot movement
- Converts paths into executable movement instructions

### 6. Obstacle Handling
- Detects obstacles using onboard sensors
- Updates the occupancy grid
- Supports safe navigation and avoidance maneuvers

## Technologies Used
- Python
- Streamlit
- MQTT
- Plotly
- Occupancy Grid Mapping
- A* Path Planning
- CyberPi / mBot2 robots

## Summary
The Swarm Robotics Project demonstrates how multiple robots can work together through **communication, sensing, planning, and control** to complete autonomous search-and-pick tasks efficiently in a shared environment.
