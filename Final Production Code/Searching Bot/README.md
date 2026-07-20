
# Robot Control System - Bot_3.py, Bot_4.py, Bot_5.py
## Contributors

- Thejasri Devi Bhaskar - RAW MQTT Communication and Integration
- Parthiv Tarapara - Lawnmower PID Controller
- RonakRajendra Bheda - Obstacle Avoidance
- Nileshkumar Chauhan - Lawnmower PID Controller
- Kishan Harshukh Kalariya - Camera Logic
- Sai Ramesh Gurram Nalani Chandra - Pose Estimator

## Core Features

### 1. PID Controller for Straight Movement
- Implements Proportional-Integral-Derivative (PID) control algorithm for precise straight-line motion
- Maintains accurate trajectory by continuously adjusting motor speeds based on feedback
- Minimizes drift and oscillation during forward/backward movement
### 2. Turning Function with Quadrant Geometry Logic Controller
- Advanced turn control system that accounts for robot's current quadrant position
- Handles wrap-around cases when crossing the -180°/180° boundary
- Implements quadrant-specific formulas for accurate 90° turns in all four quadrants:

| Quadrant | Angle Range | Turn Direction | Error Calculation Method |
|----------|-------------|----------------|--------------------------|
| **Q1** | 0° to 90° | Left Turn | `actual_turn = start - end`<br>`error = 90 - actual_turn` |
| **Q2** | 90° to 180° | Left Turn | Special wrap handling<br>`error = normalize(90 - actual_turn)` |
| **Q3** | -180° to -90° | Left Turn | Wrap-around formula:<br>`X = abs(start) - 90`<br>`Y = abs(end) - 90`<br>`z = (X + Y) - 90`<br>`error = z` |
| **Q4** | -90° to 0° | Left Turn | `actual_turn = start - end`<br>`error = 90 - actual_turn` |

#### Continuous Error Correction Logic
#### Similar logic for Right Turn

The system implements **real-time error correction** based on quadrant detection:


# Error correction flow
1. Capture start_angle and end_angle after initial turn
2. Identify current quadrant of start and end angles
3. Apply quadrant-specific error calculation
4. If |error| > 0° tolerance:
   - Apply correction turn of {error} degrees
   - Re-evaluate final angle
5. Multi-stage correction loop:
   - Maximum 7 correction attempts
   - Each iteration calculates new_error = final_angle - real_target_value
   - Applies progressively finer corrections
   - Exits when angle matches target within tolerance

### 3. Return Home Logic
- Automatic return-to-base functionality triggered when:
  - Object is detected by camera system
  - Coverage path is completed
- Calculates optimal return path using current pose coordinates
- Integrates with obstacle avoidance during return journey

### 4. Obstacle Classification System
Real-time obstacle detection and classification into three types:

| Obstacle Type | Description | Response Strategy |
|--------------|-------------|-------------------|
| **Static** | Stationary objects in path | Standard avoidance maneuver |
| **Face On** | Obstacle directly facing robot | Wait-based resolution with timing slots |
| **Perpendicular** | Obstacle at right angle to path | Specialized escape pattern |

- Uses ultrasonic sensor data with multiple sampling points
- Implements classification algorithm based on distance change patterns
- Dynamic response based on obstacle type and available space


### 6. Real-time Location Updates
- Continuous pose estimation using:
  - Yaw sensor for orientation (θ)
  - Encoder data for distance traveled
  - Dead reckoning for position calculation (X, Y coordinates)
- Location data published at regular intervals
- Coordinates transformed to global reference frame
- Object detection includes both:
  - Local camera coordinates
  - Global transformed coordinates
  - Robot's current pose at detection time
