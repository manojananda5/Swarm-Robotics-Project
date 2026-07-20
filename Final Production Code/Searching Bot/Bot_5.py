#Authors: Thejasri(Communication and integration with Lawnmower), Nilesh (Lawnmower logic),
#         Kishan(Integrate Lawnmover with camera search features also integrate object location with respect to searched_robot only)
# Description: This code integrates the lawnmower logic with communication module using MQTT protocol also when search_camera robot logic
#              and also give distance X,Y centimeter in respect to searching robot. It allows remote control of the lawnmower robot via MQTT
#              commands and reports status and telemetry data back to the server.The pause, play, stop and start commands are implemented to
#              control the lawnmower operation remotely.

import cyberpi as cpi
import mbuild, mbot2
import time
import math
import _thread
import json, socket, struct

PAUSE_REQUESTED = False
STOP_REQUESTED = False
planner_running = False

pos_x = 0.0
pos_y = 0.0

# =========================
# GLOBAL VARIABLES FOR OBJECT COORDINATES
# =========================
GLOBAL_OBJECT_X_CM = 0.0
GLOBAL_OBJECT_Y_CM = 0.0
GLOBAL_OBJECT_DETECTED = False
OBJECT_STOP_X = 0.0
OBJECT_STOP_Y = 0.0

OBJECT_DETECTED_FLAG = False


# =========================
# GLOBAL VARIABLES for return_to_home_global
# =========================
Home_mode = False

state_lock = _thread.allocate_lock()
status = "Online"
WIFI_SSID = "Galaxy S24"
WIFI_PASS = "Thejasri456"

BROKERS = [
    ("broker.hivemq.com", 1883), 
    ("test.mosquitto.org", 1883)
]
BOT_ID = 5
CLIENT_ID = "mbot4_" + str(BOT_ID)

TOPIC_CMD = "swarm/mbot/command"
TOPIC_DATA = "swarm/mbot5/data"
TOPIC_LOG = "swarm/mbot5/log"
TOPIC_OBJECT = "swarm/mbot5/object"
TOPIC_OBSTACLE = "swarm/mbot5/obstacle"
# ================= NORMALISE =================
def normalize(a):
    # returns angle in [-180, 180)
    return (a + 180) % 360 - 180

# Angle tolerance used by PoseEstimator (degrees)
ANGLE_TOL = 15

# =============================================
def init():
    cpi.mbot2.servo_set(90, 'S4')
    time.sleep(0.4)
    time.sleep(0.3)
    cpi.mbot2.servo_set(70, 'S3')

# ================= MQTT RAW =================
# MQTT PACKET BUILDERS
def enc_str(s):
    b = s.encode("utf-8")
    return struct.pack("!H", len(b)) + b

def enc_len(x):
    o = b""
    while True:
        d = x % 128
        x = x // 128
        if x > 0:
            d = d | 0x80
        o += struct.pack("B", d)
        if x == 0:
            break
    return o

def build_connect(client_id):
    proto = enc_str("MQTT")
    level = struct.pack("B", 4)  # v3.1.1
    flags = struct.pack("B", 2)  # clean session
    keep  = struct.pack("!H", 60)

    payload = enc_str(client_id)
    variable = proto + level + flags + keep

    rem = len(variable) + len(payload)
    return struct.pack("B", 0x10) + enc_len(rem) + variable + payload

def build_subscribe(topic, pid):
    var = struct.pack("!H", pid) + enc_str(topic) + struct.pack("B", 0)  
    rem = len(var)
    return b"\x82" + enc_len(rem) + var

def build_publish(topic, msg):
    var = enc_str(topic)
    m = msg.encode("utf-8")
    rem = len(var) + len(m)
    return b"\x30" + enc_len(rem) + var + m

# MQTT CLIENT IMPLEMENTATION
class SimpleMQTT:
    def __init__(self, brokers, client_id):
        self.brokers = brokers
        self.client_id = client_id
        self.sock = None
        self.on_message = None
        self.buffer = b""
        self.keep_time = time.time()
        self.pid = 1
        self.connected = False
        self.subscriptions = []
        self.last_reconnect_try = 0
        self.current_broker_index = 0
        
    def connect(self):
        for i in range(len(self.brokers)):
            host, port = self.brokers[self.current_broker_index]
            try:
                s = socket.socket()
                s.settimeout(5)
                s.connect((host, port))
                self.sock = s

                pkt = build_connect(self.client_id)
                s.send(pkt)

                resp = s.recv(4)
                if resp: #0x20 → CONNACK packet, 0x00 → Connection Accepted
                    self.connected = True
                    self.keep_time = time.time()
                    print("Connected to:", host)
                    return True
            except :
                pass
            # try next broker
            self.current_broker_index = (self.current_broker_index + 1) % len(self.brokers)
        self.connected = False
        try:
            self.sock.close()
        except:
            pass
        self.sock = None
        return False

    def subscribe(self, topic):
        if topic not in self.subscriptions:
            self.subscriptions.append(topic)
            
        if not self.connected:
            return False
        try:
            pkt = build_subscribe(topic, self.pid)
            self.pid += 1
            self.sock.send(pkt)
            return True
        except:
            self.connected = False
            return False
            
    def reconnect(self):
    # avoid hammering broker
        if time.time() - self.last_reconnect_try < 3:
            return False
        if not cpi.wifi.is_connect():
            cpi.wifi.connect(WIFI_SSID, WIFI_PASS)
            return False
            
        self.last_reconnect_try = time.time()

        try:
            if self.sock:
                self.sock.close()
        except:
            pass

        self.sock = None
        self.connected = False

        if self.connect():
            # re-subscribe after reconnect
            for t in self.subscriptions:
                try:
                    pkt = build_subscribe(t, self.pid)
                    self.pid += 1
                    self.sock.send(pkt)
                except:
                    self.connected = False
                    return False
            return True

        return False

    def publish(self, topic, msg):
        if not self.connected:
            self.reconnect()
            return False
        try:
            pkt = build_publish(topic, msg)
            self.sock.send(pkt)
            return True
        except:
            self.connected = False
            return False
            
    def loop(self):
        if not self.connected:
            return

        # receive packet
        try:
            data = self.sock.recv(1024)
        except:
            data = None

        if data:
            self.buffer += data
            self._parse_packets()

        # keep alive ping every 30s
        if time.time() - self.keep_time > 30:
            try:
                self.sock.send(b"\xC0\x00")  
                self.keep_time = time.time()
            except:
                self.connected = False
    

    def _parse_packets(self):
        while True:
            if len(self.buffer) < 2:
                return

            # read MQTT remaining length
            rl = 0
            m = 1
            i = 1
            while True:
                if i >= len(self.buffer):
                    return
                b = self.buffer[i]
                rl += (b & 0x7F) * m
                m *= 128
                i += 1
                if (b & 0x80) == 0:
                    break

            total = i + rl
            if len(self.buffer) < total:
                return

            pkt = self.buffer[:total]
            self.buffer = self.buffer[total:]
            self.keep_time = time.time()

            # process publish packets only
            typ = pkt[0] >> 4
            if typ == 3:  
                self._handle_publish(pkt, i)
            elif typ == 13:  # PINGRESP
                # simply ignore but confirm reception
                # optional: print("PINGRESP received")
                pass
    def _handle_publish(self, pkt, start):
        # read topic
        tlen = struct.unpack("!H", pkt[start:start+2])[0]
        pos = start + 2
        topic = pkt[pos:pos+tlen].decode()
        pos += tlen
        payload = pkt[pos:].decode()

        if self.on_message:
            try:
                self.on_message(topic, payload)
            except:
                pass
                

#------- Log Event---------
def log_event(level, message):
    if 'mqtt' not in globals() or not mqtt.connected:
        return
    try:
        log = {
            "bot_ID": BOT_ID,
            "level": level,
            "message": message,
            "time": round(time.time(), 2),
            "status": status
        }
        mqtt.publish(TOPIC_LOG, json.dumps(log))
    except:
        pass

# =========================
# OBJECT DETECTOR
# =========================
class ObjectDetector:
    def __init__(self,pose=None):
        mbuild.smart_camera.set_mode("color", 1)
        mbuild.smart_camera.reset(1)
        time.sleep(1)
        mbuild.smart_camera.learn(1, "Until_timeout", 2)
        self.object_detected = False
        self.pose = pose

    def check_object(self):
        try:
            x = mbuild.smart_camera.get_sign_x(1, 1)
            y = mbuild.smart_camera.get_sign_y(1, 1)
            return x > 0 and y > 0
        except:
            return False

    def get_distance_cm(self):
        x = mbuild.smart_camera.get_sign_x(1, 1) - 140
        y = mbuild.smart_camera.get_sign_y(1, 1)
        X_cm = (x * 28) / 316
        Y_cm = ((y * 18) / 208) + 20
        return X_cm, Y_cm

    def handle_detection(self):
        global GLOBAL_OBJECT_X_CM, GLOBAL_OBJECT_Y_CM, GLOBAL_OBJECT_DETECTED

        GLOBAL_OBJECT_DETECTED = True
        cpi.mbot2.EM_stop("all")

        X_cm, Y_cm = self.get_distance_cm()
        GLOBAL_OBJECT_X_CM = X_cm
        GLOBAL_OBJECT_Y_CM = Y_cm

        cpi.console.println(
            "Object detected at X=" + str(round(X_cm, 1)) + "cm Y=" + str(round(Y_cm, 1)) + "cm"
        )
        log_event("INFO", "Object detected with respect to robot at X={}cm Y={}cm".format(round(X_cm, 1), round(Y_cm, 1)))


        if 'mqtt' in globals() and mqtt.connected:
            obj_msg = {
                "bot_ID": BOT_ID,
                "object_detected": True,
                "x_cm": round(X_cm, 2),
                "y_cm": round(Y_cm, 2),
                "timestamp": time.time()
            }
            mqtt.publish(TOPIC_OBJECT, json.dumps(obj_msg))

        cpi.led.on('b', 'all')
        time.sleep(1)
        cpi.led.off('all')
        
        return X_cm, Y_cm

# ============================================================
# OBSTACLE AVOIDER
# ============================================================
ULTRASONIC_OFFSET = 6 
def publish_obstacle(distance_cm):
    global mqtt, pose
    if distance_cm < 5 or distance_cm > 200:
        return
    try:

        if pose.ori == "north":
            obs_x = pose.x
            obs_y = pose.y + distance_cm + ULTRASONIC_OFFSET

        elif pose.ori == "south":
            obs_x = pose.x
            obs_y = pose.y - distance_cm - ULTRASONIC_OFFSET

        elif pose.ori == "east":
            obs_x = pose.x + distance_cm + ULTRASONIC_OFFSET
            obs_y = pose.y

        elif pose.ori == "west":
            obs_x = pose.x - distance_cm - ULTRASONIC_OFFSET
            obs_y = pose.y
        obs_x = round(obs_x, 2)
        obs_y = round(obs_y, 2)
        msg = {
            "bot_ID": BOT_ID,
            "type": "obstacle",
            "x": obs_x,
            "y": obs_y,
            "timestamp": time.time()
        }

        if 'mqtt' in globals() and mqtt.connected:
            mqtt.publish(TOPIC_OBSTACLE, json.dumps(msg))
        cpi.console.println("Publishing obstacle at " + str(obs_x) + "," + str(obs_y))
    except Exception as e:
        cpi.console.println("Obstacle publish error: " + str(e))
class ObstacleAvoider:
    def __init__(self):
        self.last_obstacle_publish = 0
        self.stop_thresh = 25
        self.safe_dist = 35
        self.sample_cm = 5.0
        self.base_wait = 2.0
        self.slot      = 4.0
        self.robot_id  = BOT_ID
        self.escape_forward_cm = 40
        self.min_reentry_cm = 20

        self.wheel_diameter = 6.5
        self.wheel_circ = math.pi * self.wheel_diameter
        self.deg_per_cm = 360 / self.wheel_circ
        self.sample_deg = self.sample_cm * self.deg_per_cm

        self.d0 = self.d1 = self.d2 = 300
        self.last_sample_deg = 0.0

        self.lane_start_deg = 0.0
        self.lane_distance_cm = 90
        self.side_distance_cm = 10
        self.robot_length     = 11  #bot has a length of 11 cm from the center of its wheel. 

    def read_distance_cm(self):
        try:
            return mbuild.ultrasonic2.get_distance()
        except:
            return 500.0

    def read_avg_encoder_deg(self):
        L = abs(mbot2.EM_get_angle("em1"))
        R = abs(mbot2.EM_get_angle("em2"))
        return (L + R) / 2

    def reset_sample_history(self):
        self.d0 = self.d1 = self.d2 = 300
        self.last_sample_deg = 0.0

    def classify_obstacle(self, d0, d1, d2):
        d01 = abs(d0 - d1)
        d12 = abs(d1 - d2)

        if d01 <= self.sample_cm + 3 and d12 <= self.sample_cm + 3:
            return "STATIC"
        elif d01 > self.sample_cm + 3 and d12 > self.sample_cm + 3:
            return "FACE_ON"
        else:
            return "PERPENDICULAR"

    def lane_remaining_cm(self):
        avg_deg = self.read_avg_encoder_deg()
        travelled_cm = (avg_deg - self.lane_start_deg) / self.deg_per_cm
        return max(0, self.lane_distance_cm - travelled_cm)

    def set_lane_start(self, start_deg, lane_distance_cm):
        self.lane_start_deg = start_deg
        self.lane_distance_cm = lane_distance_cm
        self.reset_sample_history()
    def return_escape_maneuver(self, distance_cm, movement_controller=None ):
        
        self.movement_controller = movement_controller if movement_controller is not None else self.movement_controller
        mbot2.drive_speed(0, 0)
        time.sleep(0.1)
        pre_escape_deg_return = self.read_avg_encoder_deg()
        time.sleep(0.1)
        self.movement_controller.turn_left_90()
        time.sleep(0.1)
        self.movement_controller.move_straight( distance_cm=self.side_distance_cm, current_row=None, current_direction=None, lanes = None, check_obstacles=False, check_camera=False )
        time.sleep(0.3)
        self.movement_controller.turn_right_90()
        time.sleep(0.1)
        pre_escape_cm_return = (pre_escape_deg_return ) / self.deg_per_cm
        remaining_return = distance_cm - pre_escape_cm_return
        time.sleep(0.1)
        self.movement_controller.move_straight( distance_cm=remaining_return, current_row=None, current_direction=None, lanes = None, check_obstacles=False, check_camera=False )
        time.sleep(0.3)
        return True
        
    def escape_maneuver(self, pose, lanes, current_row, current_direction, movement_controller=None):
        self.movement_controller = movement_controller if movement_controller is not None else self.movement_controller
        cpi.display.show_label("ESCAPING", 16)
        mbot2.drive_speed(0, 0)
        time.sleep(0.1)

        pre_escape_deg = self.read_avg_encoder_deg()
        if current_row == lanes -1:
            if current_direction == 1:
                self.movement_controller.turn_left_90()
            else:
                self.movement_controller.turn_right_90()
        else:    
            if current_direction == 1:
                self.movement_controller.turn_right_90()
            else:
                self.movement_controller.turn_left_90()
            

        self.movement_controller.move_straight( distance_cm=self.side_distance_cm, current_row=None, current_direction=None, lanes = None, check_obstacles=False, check_camera=False )
        time.sleep(0.3)

        if current_row == lanes -1:
            if current_direction == 1:
                self.movement_controller.turn_right_90()
            else:
                self.movement_controller.turn_left_90()
        else:    
            if current_direction == 1:
                self.movement_controller.turn_left_90()
            else:
                self.movement_controller.turn_right_90()
        time.sleep(0.1)
        pre_check= cpi.get_yaw()
        time.sleep(0.1)
        self.movement_controller.move_straight( distance_cm=self.escape_forward_cm, current_row=None, current_direction=None, lanes = None, check_obstacles=False, check_camera=False )
        time.sleep(0.3)
        check = cpi.get_yaw()
        time.sleep(0.1)
        if current_row == lanes -1:
            if current_direction == 1:
                self.movement_controller.turn_right_90()
            else:
                self.movement_controller.turn_left_90()
        else:    
            if current_direction == 1:
                self.movement_controller.turn_left_90()
            else:
                self.movement_controller.turn_right_90()

        self.movement_controller.move_straight( distance_cm=self.side_distance_cm, current_row=None, current_direction=None, lanes = None, check_obstacles=False, check_camera=False )
        time.sleep(0.3)

        if current_row == lanes -1:
            if current_direction == 1:
                self.movement_controller.turn_left_90()
            else:
                self.movement_controller.turn_right_90()
        else:    
            if current_direction == 1:
                self.movement_controller.turn_right_90()
            else:
                self.movement_controller.turn_left_90()

        pre_escape_cm = (pre_escape_deg - self.lane_start_deg) / self.deg_per_cm
        remaining_before_escape = self.lane_distance_cm - pre_escape_cm
        after_escape = remaining_before_escape - self.escape_forward_cm - self.robot_length

        if after_escape > 0:
            self.movement_controller.move_straight( distance_cm=after_escape, current_row=None, current_direction=None, lanes = None, check_obstacles=True, check_camera=True )
            time.sleep(0.3)

        return True

    def no_escape_recovery(self, pose, lanes, current_direction, current_row, movement_controller=None):
        self.movement_controller = movement_controller if movement_controller is not None else self.movement_controller
        cpi.display.show_label("NO ESC", 16)
        time.sleep(0.2)
        remaining_old_lane_cm = self.lane_remaining_cm()
        
        if current_row == lanes -1:
            if current_direction == 1:
                self.movement_controller.turn_left_90()
            else:
                self.movement_controller.turn_right_90()
        else:    
            if current_direction == 1:
                self.movement_controller.turn_right_90()
            else:
                self.movement_controller.turn_left_90()

        self.movement_controller.move_straight( distance_cm=self.side_distance_cm, current_row=None, current_direction=None, lanes = None, check_obstacles=False, check_camera=False )
        time.sleep(0.3)

        if current_row == lanes -1:
            if current_direction == 1:
                self.movement_controller.turn_right_90()
            else:
                self.movement_controller.turn_left_90()
        else:    
            if current_direction == 1:
                self.movement_controller.turn_left_90()
            else:
                self.movement_controller.turn_right_90()
        
        if remaining_old_lane_cm > 0.5:
            self.movement_controller.move_straight( distance_cm=remaining_old_lane_cm, current_row=None, current_direction=None, lanes = None, check_obstacles=False, check_camera=False )
        time.sleep(0.3)
        
        if current_row == lanes -1:
            new_direction = current_direction
            new_row = current_row
            return new_direction, new_row
        else:
            if current_direction == 1:
                self.movement_controller.turn_right_90()
                self.movement_controller.turn_right_90()
            else:
                self.movement_controller.turn_left_90()
                self.movement_controller.turn_left_90()
            
        time.sleep(0.3)

        new_direction = -current_direction
        new_row = current_row + 1

        return new_direction, new_row

    def check_obstacle(self, current_encoder_deg):
        if current_encoder_deg - self.last_sample_deg < self.sample_deg:
            return "CLEAR"

        self.last_sample_deg = current_encoder_deg
        current_dist = self.read_distance_cm()
        self.d0, self.d1, self.d2 = self.d1, self.d2, current_dist
        if current_dist >= self.stop_thresh:
            return "CLEAR"

        obstacle_type = self.classify_obstacle(self.d0, self.d1, self.d2)

        # publish only static obstacles
        if current_dist < self.safe_dist:
            now = time.time()
            if now - self.last_obstacle_publish > 0.2:
                publish_obstacle(current_dist)
                self.last_obstacle_publish = now

        mbot2.drive_speed(0, 0)

        cpi.display.show_label("OBST: " + str(obstacle_type), 16)
        time.sleep(0.2)

        remaining = self.lane_remaining_cm()
        after_escape = remaining - self.escape_forward_cm

        cpi.display.show_label("REM " + str(int(remaining)), 16)
        time.sleep(0.2)

        if obstacle_type == "FACE_ON":
            time.sleep(self.base_wait + self.robot_id * self.slot)
        else:
            time.sleep(1)

        if self.read_distance_cm() < self.safe_dist:
            if after_escape > self.min_reentry_cm:
                cpi.display.show_label("ESC OK", 16)
                time.sleep(0.3)
                return "ESCAPE_NEEDED"
            else:
                return "NO_ESCAPE_NEEDED"

        return "CLEAR"

# ================= POSE ESTIMATOR =================
class PoseEstimator:
    def __init__(self):
        self.x = 60.0
        self.y = 100.0
        self.theta = 0.0
        self.ori = "south"
        time.sleep(0.2)
        cpi.reset_yaw()
        self.yaw_zero = cpi.get_yaw()

    def get_relative_yaw(self):
        return normalize(cpi.get_yaw() - self.yaw_zero)

    def update(self, Dc=0):
        self.theta = self.get_relative_yaw()

        # Always update orientation based on yaw
        if abs(self.theta) <= ANGLE_TOL:
            self.ori = "south"
        elif abs(self.theta - 90) <= ANGLE_TOL:
            self.ori = "east"
        elif abs(self.theta + 90) <= ANGLE_TOL:
            self.ori = "west"
        elif abs(abs(self.theta) - 180) <= ANGLE_TOL:
            self.ori = "north"

        # Update position only if distance moved
        if abs(Dc) < 0.001:
            return

        if self.ori == "north":
            self.y += Dc
        elif self.ori == "south":
            self.y -= Dc
        elif self.ori == "west":
            self.x -= Dc
        elif self.ori == "east":
            self.x += Dc

    def get_pose(self):
        return self.x, self.y, self.theta, self.ori

# ================= Lawn Mower PID =================
class PIDController:
    def __init__(self, Kp=0.835, Ki=0.010, Kd=0.11):
        self.Kp = Kp
        self.Ki = Ki
        self.Kd = Kd
        self.prev_error = 0.0
        self.integral = 0.0

    def control(self, error):
        P = self.Kp * error
        self.integral += error
        I = self.Ki * self.integral
        D = self.Kd * (error - self.prev_error)
        self.prev_error = error
        return P + I + D

# ================= MOVEMENT CONTROLLER =================
class MovementController:
    def __init__(self, pid_controller, pose, obj_detector,
                 forward_l=40, forward_r=40, turn_speed=25,
                 loop_delay=0.005, wheel_diameter_cm=6.4):

        self.pid_controller = pid_controller
        self.pose = pose
        self.obj_detector = obj_detector
        self.forward_l = forward_l
        self.forward_r = forward_r
        self.turn_speed = turn_speed
        self.loop_delay = loop_delay
        self.wheel_diameter_cm = wheel_diameter_cm
        self.wheel_circumference_cm = math.pi * self.wheel_diameter_cm
        self.deg_per_cm = 360 / self.wheel_circumference_cm
        self.ANGLE_TOL = 15

        self.avoider = ObstacleAvoider()

    def reset_yaw_and_encoders(self):
        time.sleep(0.05)
        mbot2.EM_reset_angle("em1")
        mbot2.EM_reset_angle("em2")

    def drive(self, left_speed, right_speed):
        mbot2.drive_speed(left_speed, right_speed)
        time.sleep(self.loop_delay)

    def stop(self):
        mbot2.drive_speed(0, 0)
        time.sleep(0.1)

    def move_straight(self, distance_cm, current_row=None, current_direction=None, lanes = None, check_obstacles=True, check_camera=True):
        target_deg = distance_cm * self.deg_per_cm
        self.reset_yaw_and_encoders()
        global Home_mode
        is_lane = (current_row is not None) and (lanes is not None) and (current_direction is not None)
        is_home = Home_mode

        # obstacle should work in lane OR home
        check_obst = check_obstacles and (is_lane or is_home)

        # camera you probably DON'T want during return-home, so keep it lane-only
        check_cam = check_camera and is_lane

        yaw_zero = cpi.get_yaw()
        prev_dist = 0.0

        if check_obst:
            self.avoider.set_lane_start(0, distance_cm)

        while True:
            with state_lock:
                if STOP_REQUESTED:
                    self.stop()
                    return False
                paused = PAUSE_REQUESTED

            if paused:
                self.stop()
                time.sleep(0.1)
                continue

            if check_cam and self.obj_detector.check_object():
                self.obj_detector.handle_detection()

                global OBJECT_STOP_X, OBJECT_STOP_Y, status, OBJECT_DETECTED_FLAG
                self.stop()

                if current_row == 1 or current_row == 3 or current_row == 5 or current_row == 7:
                    robot_x = self.pose.get_pose()[0]
                    robot_y = self.pose.get_pose()[1]
                    log_event("INFO", "lane: {} Robot coordinates at detection: x={}cm y={}cm".format(current_row, round(robot_x, 1), round(robot_y, 1))) 
                    real_x = robot_x
                    if robot_y > 90:
                        robot_y_error = robot_y - 90
                        real_y = robot_y - 20 - robot_y_error
                    else:
                        real_y = robot_y - 20
                    log_event("INFO", "lane: {} Object absolute coordinates: x={}cm y={}cm".format(current_row, round(real_x, 1), round(real_y, 1)))
                else:
                    robot_x = self.pose.get_pose()[0]
                    robot_y = self.pose.get_pose()[1] 
                    log_event("INFO", "lane: {} Robot coordinates at detection: x={}cm y={}cm".format(current_row, round(robot_x, 1), round(robot_y, 1)))
                    real_x = robot_x 
                    real_y = robot_y + 30 
                    log_event("INFO", "lane: {} Object absolute coordinates: x={}cm y={}cm".format(current_row, round(real_x, 1), round(real_y, 1)))
                OBJECT_STOP_X = round(real_x, 2)
                OBJECT_STOP_Y = round(real_y, 2)
                log_event("INFO", "Object detected. Robot stopped at x={} y={} Orientation={}".format( OBJECT_STOP_X, OBJECT_STOP_Y ,self.pose.ori))
                OBJECT_DETECTED_FLAG = True
                return False

            # Ultrasonic check (only when enabled)
            if check_obst:
                current_encoder_deg = (abs(mbot2.EM_get_angle("em1")) + abs(mbot2.EM_get_angle("em2"))) / 2
                obstacle_status = self.avoider.check_obstacle(current_encoder_deg)

                if obstacle_status == "ESCAPE_NEEDED":
                    self.stop()
                    if Home_mode:
                        # run return escape and then continue loop
                        self.avoider.return_escape_maneuver(distance_cm, movement_controller=self)
                        self.pid_controller.prev_error = 0.0
                        self.pid_controller.integral = 0.0
                        self.stop()
                        return "COMPLETE"
                    else:   
                        self.avoider.escape_maneuver(self.pose,lanes, current_row, current_direction, movement_controller=self)
                        self.pid_controller.prev_error = 0.0
                        self.pid_controller.integral = 0.0
                        self.stop()
                        return "NORMAL_COMPLETE", current_direction, current_row

                elif obstacle_status == "NO_ESCAPE_NEEDED":
                    self.stop()
                    if Home_mode:
                        # run return escape and then continue loop
                        self.avoider.return_escape_maneuver(distance_cm, movement_controller=self)
                        self.pid_controller.prev_error = 0.0
                        self.pid_controller.integral = 0.0
                        self.stop()
                        return "COMPLETE"
                    else:
                        new_direction, new_row = self.avoider.no_escape_recovery(self.pose, lanes, current_direction, current_row, movement_controller=self)
                        return "NO_ESCAPE_COMPLETE", new_direction, new_row

                if obstacle_status != "CLEAR":
                    continue
            current_yaw = cpi.get_yaw()
            if ((((yaw_zero <=0 and yaw_zero >= -180) and current_yaw < 0)) or ((yaw_zero >0 and yaw_zero <= 180) and current_yaw > 0)):
                yaw_init = cpi.get_yaw() - yaw_zero
            else:
                yaw_init = cpi.get_yaw() + yaw_zero
                '''if yaw_zero > 0 and cpi.get_yaw() < 0:
                    # wrap case like 179 -> -179  (should be +2)
                    yaw_init = (180 - yaw_zero) + (cpi.get_yaw() + 180)
                elif yaw_zero < 0 and cpi.get_yaw() > 0:
                    # wrap case like -179 -> 179 (should be -2)
                    yaw_init = -((180 + yaw_zero) + (180 - cpi.get_yaw()))'''

            error = yaw_init
            pid_output = self.pid_controller.control(error)
            corr = pid_output

            left = (self.forward_l + corr)
            right =(self.forward_r - corr)

            self.drive(left, -right)

            L = abs(mbot2.EM_get_angle("em1"))
            R = abs(mbot2.EM_get_angle("em2"))
            total_dist = ((L + R) / 2.0) * (self.wheel_circumference_cm / 360.0)
            Dc = total_dist - prev_dist
            prev_dist = total_dist
            self.pose.update(Dc)
            log_event("INFO", "Robot at Lane: {}Pose: x={}cm y={}cm theta={}° direction={}".format(current_row,round(self.pose.x, 1), round(self.pose.y, 1), round(self.pose.theta, 1), self.pose.ori))
            
            if (L + R) / 2 >= target_deg:
                break

        self.stop()
        
        if is_home:
            return "COMPLETE"
        if check_obst:
            return "NORMAL_COMPLETE", current_direction, current_row
        else:
            return "COMPLETE"

    # ==========================================================
    # FIXED TURN LOGIC (NO WRAP-AROUND BUG)
    # ==========================================================
    def turn_right_90(self):
        
        start_angle = cpi.get_yaw()
        cpi.console.println("Start angle: {}°".format(start_angle))
        
        # 2. Turn 90 degrees
        cpi.mbot2.turn(90, speed=15)
        
        # Small delay to let turn complete
        time.sleep(1)
        
        # 3. Get current yaw angle
        end_angle = cpi.get_yaw()
        cpi.console.println("End angle: {}°".format(end_angle))
        
        # 4. Check for wrap-around case
        # Condition: start between -180 and -91 AND end between 91 and 179
        if (start_angle <= -90 and start_angle >= -180) and (end_angle > 90 and end_angle <= 179):
            # Apply your special formula for wrap-around
            X = abs(start_angle) - 90
            Y = abs(end_angle) - 90 
            z = (X + Y) - 90
            error = z
            cpi.console.println("Wrap-around case! X={}°, Y={}°, z={}°".format(X, Y, z))
        else:
            # Normal case (no wrap-around)
            actual_turn = start_angle - end_angle
            error = 90 - actual_turn
            cpi.console.println("Turned: {}°, Error: {}°".format(actual_turn, error))
        
        # 5. If error > 2°, correct it
        #if abs(error) > 0:
        cpi.console.println("Correcting {}°...".format(error))
        time.sleep(0.2)
        cpi.mbot2.turn(error, speed=30)
        time.sleep(0.5)  # Wait for correction
        
        # Final angle
        final_angle = cpi.get_yaw()
        cpi.console.println("Final angle: {}°".format(final_angle))

        
        real_target_value = end_angle - (error)
        temp_real_target_value = real_target_value
        if (end_angle < 0 and abs(real_target_value) > 180):
            real_target_value_error = abs(real_target_value) - 180
            real_target_value = 180 - real_target_value_error

        if final_angle != real_target_value:
            counter_angle = 0
            keep_correcting = True

            while keep_correcting and final_angle != real_target_value:

                time.sleep(0.2)
                if final_angle < -90 and start_angle < -90:
                    new_error = abs(temp_real_target_value) + final_angle
                
                else:
                    new_error = final_angle - real_target_value
                cpi.mbot2.turn(new_error, speed=60)
                final_angle = cpi.get_yaw()
                time.sleep(0.2)
                counter_angle = counter_angle + 1
                
                if counter_angle > 7:
                    cpi.console.println("Max corrections reached")
                    cpi.mbot2.turn(7,60)
                    keep_correcting = False
        
        time.sleep(1)  # Wait before next turn
        self.pose.update(0)

    def turn_left_90(self):
       
        start_angle = cpi.get_yaw()
        cpi.console.println("Start angle: {}°".format(start_angle))

        # 2. Turn 90 degrees
        cpi.mbot2.turn(-90, speed=15)
        
        # Small delay to let turn complete
        time.sleep(1)
        
        # 3. Get current yaw angle
        end_angle = cpi.get_yaw()
        cpi.console.println("End angle: {}°".format(end_angle))
        
        # 4. Check for wrap-around case
        # Condition: start between -180 and -91 AND end between 91 and 179
        if (start_angle <= +180 and start_angle >= +90) and (end_angle > -179 and end_angle <= -90):
            # Apply your special formula for wrap-around
            X = abs(start_angle) - 90
            Y = abs(end_angle) - 90 
            z = (X + Y) - 89 # because in negative direction one degree will be less as compare to positive direction
            error = z
            cpi.console.println("Wrap-around case! X={}°, Y={}°, z={}°".format(X, Y, z))
        else:
            # Normal case (no wrap-around)
            actual_turn = start_angle - end_angle
            error = 90 + actual_turn # change here
            cpi.console.println("Turned: {}°, Error: {}°".format(actual_turn, error))
        
        # 5. If error > 2°, correct it
        #if abs(error) > 0:
        cpi.console.println("Correcting {}°...".format(error))
        time.sleep(0.2)
        cpi.mbot2.turn(-error, speed=30)
        time.sleep(0.5)  # Wait for correction
    
        # Final angle
        final_angle = cpi.get_yaw()
        cpi.console.println("Final angle: {}°".format(final_angle))

        real_target_value = end_angle + (error)
        temp_real_target_value = real_target_value
        if (end_angle > 0 and abs(real_target_value) > 180):
            real_target_value_error = abs(real_target_value) - 180
            real_target_value =  real_target_value_error - 180

        if final_angle != real_target_value:
            counter_angle = 0
            keep_correcting = True
            
            while keep_correcting and final_angle != real_target_value - 1:
                time.sleep(0.2)
                if final_angle > 90 and start_angle >90:
                    new_error = abs(temp_real_target_value) - final_angle
                else:
                    new_error = real_target_value - final_angle
                cpi.mbot2.turn(-new_error, speed=60)
                final_angle = cpi.get_yaw()
                time.sleep(0.2)
                counter_angle = counter_angle + 1
                
                if counter_angle > 7:
                    cpi.console.println("Max corrections reached")
                    cpi.mbot2.turn(-1,60)
                    
                    keep_correcting = False
        
        time.sleep(1)  # Wait before next turn
        self.pose.update(0)
# ================= LAWNMOWER =================
class Lawnmower:
    def __init__(self, lanes=3, lane_distance_cm=90, shift_distance_cm=10,
                 pid_controller=None, movement_controller=None, object_detector=None):
        self.lanes = lanes
        self.lane_distance_cm = lane_distance_cm
        self.shift_distance_cm = shift_distance_cm
        self.pid_controller = pid_controller if pid_controller is not None else PIDController()
        self.movement_controller = movement_controller
        self.obj_detector = object_detector
        self.direction = 1
        self.row = 0

    def run(self):
        global planner_running, status

        while self.row < self.lanes:
            with state_lock:
                if STOP_REQUESTED:
                    break

            result = self.movement_controller.move_straight(
                distance_cm=self.lane_distance_cm,
                current_row=self.row,
                current_direction=self.direction,
                lanes = self.lanes,
                check_obstacles=True,
                check_camera=True
            )

            if isinstance(result, tuple) and len(result) == 3:
                result_code, new_direction, new_row = result
                if result_code == "NO_ESCAPE_COMPLETE":
                    # if NO-ESC happened on last lane -> finish
                    if self.row >= self.lanes - 1:
                        break
                    self.direction = new_direction
                    self.row = new_row
                    continue
                elif result_code == "NORMAL_COMPLETE":
                    pass

            elif result == False:
                break

            elif result == "NORMAL_COMPLETE":
                pass

            if self.row >= self.lanes - 1:
                break

            with state_lock:
                if STOP_REQUESTED:
                    break

            # Perform normal turn/shift WITHOUT obstacle checking
            if self.direction == 1:
                '''time.sleep(0.2)
                cpi.mbot2.turn(4)
                time.sleep(0.2)'''
                self.movement_controller.turn_right_90()

                self.movement_controller.move_straight(
                    distance_cm=self.shift_distance_cm,
                    current_row=None,
                    current_direction=None,
                    lanes = None,
                    check_obstacles=False,
                    check_camera=False
                    
                )

                self.movement_controller.turn_right_90()

            else:
                '''time.sleep(0.2)
                cpi.mbot2.turn(3)
                time.sleep(0.2)'''
                self.movement_controller.turn_left_90()

                self.movement_controller.move_straight(
                    distance_cm=self.shift_distance_cm,
                    current_row=None,
                    current_direction=None,
                    lanes = None,
                    check_obstacles=False,
                    check_camera=False
                )

                self.movement_controller.turn_left_90()

            self.direction *= -1
            self.row += 1

        planner_running = False
        mbot2.EM_stop("all")

        # If object detected → return home
        if OBJECT_DETECTED_FLAG:
                status = "object_detected"
                cpi.led.on("b", "all")
                # Force immediate publish
                data = {
                    "bot_ID": BOT_ID,
                    "battery": cpi.get_battery(),
                    "status": status,
                    "x": round(pose.x, 2),
                    "y": round(pose.y, 2),
                    "theta": round(pose.theta,1),
                    "object_x_cm": OBJECT_STOP_X,
                    "object_y_cm": OBJECT_STOP_Y,
                    "Orientation": pose.ori,
                }
                mqtt.publish(TOPIC_DATA, json.dumps(data))
                # allow at least one MQTT publish cycle
                time.sleep(2)

                status = "Returning Home"
                cpi.led.on("c", "all")
                _thread.start_new_thread(return_to_home_global, (self.row, self.direction))
            
        else:
            status = "Idle"


# -------------- MAIN INITIALIZATION ----------------
cpi.display.show_label("WiFi...", 12, 0, 0)
cpi.wifi.connect(WIFI_SSID, WIFI_PASS)
while not cpi.wifi.is_connect():
    time.sleep(0.2)
cpi.display.show_label("WiFi OK", 12, 0, 0)
time.sleep(0.5)

init()
time.sleep(0.5)

cpi.display.show_label("MQTT...", 12, 0, 0)
mqtt = SimpleMQTT(BROKERS, CLIENT_ID)

ok = mqtt.connect()
if not ok:
    cpi.display.show_label("MQTT FAIL", 12, 0, 0)
    while True:
        time.sleep(1)

cpi.display.show_label("MQTT OK", 12, 0, 0)
time.sleep(0.5)
pose = PoseEstimator()
object_detector = ObjectDetector(pose)
pid_controller = PIDController()
movement_controller = MovementController(pid_controller, pose, object_detector)

# 1) Return HOME (0,0) using Manhattan movement (X first, then Y)

def return_to_home_global(current_row, current_direction):
    """
    Simple deterministic return home based on lane index:
      lane 0: rotate 180, go Y back to 0
      lane 1: rotate right 90, go X back to 0, rotate left 90, go Y back to 0
      lane 2: rotate left 90, go X back to 0, rotate left 90, go Y back to 0

    Uses only your existing movement functions.
    Tolerance = 5 cm.
    """
    global Home_mode
    Home_mode = True
    TOL = 5.0  # cm tolerance

    movement_controller.stop()
    time.sleep(0.2)
    pose.update(0)

    def x_to_zero():
        pose.update(0)
        dx = abs(pose.x)  # distance needed to reach x=0 (your pose.x is already positive in your code)
        if dx > TOL:
            movement_controller.move_straight(dx, None, None, None, True, False)
            pose.update(0)

    def y_to_zero():
        pose.update(0)
        dy = abs(pose.y)  # distance needed to reach y=0 (your pose.y is already positive in your code)
        if dy > TOL:
            movement_controller.move_straight(dy, None, None, None, True, False)
            pose.update(0)
            dy = (pose.y) 
            dx = (pose.x)  # distance needed to reach x=0 (your pose.x is already positive in your code)
            if dx > 0.0:
                movement_controller.turn_right_90()
                time.sleep(0.1)
                movement_controller.move_straight(dx, None, None, None, False, False)
                pose.update(0)
                time.sleep(0.3)
                movement_controller.turn_left_90()
                time.sleep(0.1)
            elif dy > 0.0:
                movement_controller.move_straight(dy, None, None, None, False, False)
                pose.update(0)
                time.sleep(0.3)
                
    
    def at_home():
        pose.update(0)
        return (abs(pose.x) <= TOL) and (abs(pose.y) <= TOL)

    log_event("INFO",
        "ReturnHomeGlobal start | row={} dir={} | pose=(x={:.1f}, y={:.1f}, th={:.1f})"
        .format(current_row, current_direction, pose.x, pose.y, pose.theta)
    )
    global status, OBJECT_DETECTED_FLAG


    even_row = (current_row % 2 == 0)
    if (current_direction == 1) or even_row:
        # turn LEFT -> X -> turn LEFT -> Y
        movement_controller.turn_left_90()
        x_to_zero()
        movement_controller.turn_left_90()
        y_to_zero()
    else:
        # turn RIGHT -> X -> turn LEFT -> Y
        movement_controller.turn_right_90()
        x_to_zero()
        movement_controller.turn_left_90()
        y_to_zero()
        
    movement_controller.stop()
    pose.update(0)

    if at_home():
        log_event("INFO", "ReturnHomeSimple DONE  pose=(x={:.1f}, y={:.1f}, th={:.1f})"
                  .format(pose.x, pose.y, pose.theta))
    else:
        log_event("WARN", "ReturnHomeSimple NOT HOME  pose=(x={:.1f}, y={:.1f}, th={:.1f})"
                  .format(pose.x, pose.y, pose.theta))
    Home_mode = False
    status = "Idle"
    OBJECT_DETECTED_FLAG = False
    
planner = Lawnmower(
    lanes=3,
    lane_distance_cm=90,
    shift_distance_cm=10,
    pid_controller=pid_controller,
    movement_controller=movement_controller,
    object_detector=object_detector
)

status = "Online"

# --------------- MQTT COMMAND HANDLER --------------------------
def on_cmd(topic, payload):
    global STOP_REQUESTED, PAUSE_REQUESTED, status, planner_running

    try:
        t_bot_rx_ms = time.ticks_ms()
        msg = json.loads(payload)
        cmd = msg.get("command")
        cmd_id = msg.get("cmd_id")
        
        
        # HANDLE GRIPPER BOT STATUS (BOT1 / BOT2)
        if topic in ("swarm/mbot1/data", "swarm/mbot2/data"):
            gripper_status = msg.get("status")

            if gripper_status == "Mission Completed":
                # Only accept mission completed if search bot is Idle
                if status == "Idle":
                    status = "Mission Completed"
                    cpi.led.on("g", "all")
                    log_event("INFO", "Mission Completed accepted (Search Bot was Idle)")

                else:
                    log_event("WARN", "Mission Completed ignored because Search Bot state = {}".format(status))

                return
        # HANDLE GLOBAL COMMANDS
        cmd = msg.get("command")
        with state_lock:
            if cmd == "start" and not planner_running:
                planner_running = True
                STOP_REQUESTED = False
                PAUSE_REQUESTED = False
                status = "Searching"
                mqtt.publish(
                    TOPIC_LOG,
                    json.dumps({
                        "bot_ID": BOT_ID,
                        "level": "INFO",
                        "message": "START accepted",
                        "status": status
                    })
                )
                cpi.led.on("w", "all")
                _thread.start_new_thread(planner.run, ())

            elif cmd == "pause":
                PAUSE_REQUESTED = True
                status = "Paused"
                cpi.led.on("m", "all") 
                
            elif cmd == "play":
                PAUSE_REQUESTED = False
                status = "Searching"
                cpi.led.on("w", "all")
                
            elif cmd == "stop":
                STOP_REQUESTED = True
                PAUSE_REQUESTED = False
                planner_running = False
                planner.movement_controller.stop()
                status = "Online"
                cpi.led.off("all")
            else:
                log_event("INFO", "Ignored command: " + str(cmd))
        proc_delay = time.ticks_diff(time.ticks_ms(), t_bot_rx_ms)
        if cmd_id:
            ack = {
                "type": "ack",
                "cmd_id": cmd_id,
                "proc_delay_ms": proc_delay,
                "bot_id": BOT_ID
            }
            mqtt.publish(TOPIC_DATA, json.dumps(ack))
    except Exception as e:
        log_event("ERROR", "on_cmd error: " + str(e))

mqtt.on_message = on_cmd
mqtt.subscribe(TOPIC_CMD)
mqtt.subscribe("swarm/mbot1/command")
mqtt.subscribe("swarm/mbot1/data")
mqtt.subscribe("swarm/mbot2/data")

# -------------- MAIN LOOP ---------------
while True:
    mqtt.loop()
    if not mqtt.connected:
        mqtt.connect()
        mqtt.subscribe(TOPIC_CMD)
        mqtt.subscribe("swarm/mbot1/command")
        mqtt.subscribe("swarm/mbot1/data")
        mqtt.subscribe("swarm/mbot2/data")

    data = {
        "bot_ID": BOT_ID,
        "battery": cpi.get_battery(),
        "status": status,
        "x": round(pose.x, 2),
        "y": round(pose.y, 2),
        "object_x_cm": OBJECT_STOP_X if status == "object_detected" else 0,
        "object_y_cm": OBJECT_STOP_Y if status == "object_detected" else 0,
        "Orientation": pose.ori ,
    }

    mqtt.publish(TOPIC_DATA, json.dumps(data))

    battery = cpi.get_battery()
    cpi.display.clear()
    cpi.display.show_label("BAT:" + str(battery) +",STS:" + status +"\n(x,y,θ)" + str(round(pose.x,1)) + "," + str(round(pose.y,1)) + "," + str(pose.ori) ,12, 0, 0)

    time.sleep(0.2)