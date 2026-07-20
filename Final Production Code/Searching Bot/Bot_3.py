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

state_lock = _thread.allocate_lock()
status = "Online"
WIFI_SSID = "RONAK's S24 Ultra"
WIFI_PASS = "Ronakashu2"

BROKERS = [
    ("broker.hivemq.com", 1883), 
    ("test.mosquitto.org", 1883)
]
BOT_ID = 3
CLIENT_ID = "mbot3_" + str(BOT_ID)

TOPIC_CMD = "swarm/mbot/command"
TOPIC_DATA = "swarm/mbot3/data"
TOPIC_LOG = "swarm/mbot3/log"
TOPIC_OBJECT = "swarm/mbot3/object"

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
    level = struct.pack("B", 4)
    # FLAGS:
    # CleanSession=1 (bit1)
    # WillFlag=1 (bit2)
    # WillQoS=0 (bits3-4)
    # WillRetain=1 (bit5)  
    flags = struct.pack("B", 0x26)  
    keep  = struct.pack("!H", 120)

    # LWT details
    will_topic = enc_str("swarm/mbot/" + str(BOT_ID) + "/status")
    will_message = enc_str(json.dumps({
        "bot_ID": BOT_ID,
        "status": "OFFLINE"
    }))
    payload = (
        enc_str(client_id) +
        will_topic +
        will_message 
    ) 
    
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
                s.settimeout(None)
                s.connect((host, port))
                self.sock = s

                pkt = build_connect(self.client_id)
                s.send(pkt)

                resp = s.recv(4)
                if resp and resp[0] == 0x20 and resp[3] == 0x00: #0x20 → CONNACK packet, 0x00 → Connection Accepted
                    self.connected = True
                    # Publish ONLINE retained
                    online_payload = json.dumps({
                        "bot_ID": BOT_ID,
                        "status": "ONLINE"
                    })

                    pkt = build_publish("swarm/mbot/" + str(BOT_ID) + "/status", online_payload)

                    # Make retained publish (0x31 instead of 0x30)
                    pkt = b"\x31" + pkt[1:]
                    self.sock.send(pkt)

                    self.keep_time = time.time()
                    print("Connected to:", host)
                    return True
            except Exception as e:
                cpi.console.println("SOCKET ERROR: " + str(e))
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
            self.reconnect()
            return

        # receive packet
        try:
            data = self.sock.recv(1024)
        except:
            self.connected = False
            return

        if data:
            self.buffer += data
            self._parse_packets()

        # keep alive ping every 30s
        if time.time() - self.keep_time > 30:
            try:
                self.sock.send(b"\xC0\x00") #PINGREQ 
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
        x = mbuild.smart_camera.get_sign_x(1, 1)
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
class ObstacleAvoider:
    def __init__(self):
        self.stop_thresh = 20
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
        self.lane_distance_cm = 100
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

    def escape_maneuver(self, pose, current_direction, movement_controller=None):
        self.movement_controller = movement_controller if movement_controller is not None else self.movement_controller
        cpi.display.show_label("ESCAPING", 16)
        log_event("INFO", "Obstacle detected - executing escape maneuver")
        mbot2.drive_speed(0, 0)
        time.sleep(0.1)

        pre_escape_deg = self.read_avg_encoder_deg()
        
        if current_direction == 1:
            self.movement_controller.turn_right_90()
            #pose.update(0)
        else:
            self.movement_controller.turn_left_90()
            #pose.update(0)

        self.movement_controller.move_straight( distance_cm=self.side_distance_cm, current_row=None, current_direction=None, check_obstacles=False )
        #pose.update(20)
        time.sleep(0.3)

        if current_direction == 1:
            self.movement_controller.turn_left_90()
            #pose.update(0)
        else:
            self.movement_controller.turn_right_90()
            #pose.update(0)
        time.sleep(0.1)
        pre_check= cpi.get_yaw()
        log_event("INFO", "pre_check: {}°".format(pre_check))
        time.sleep(0.1)
        self.movement_controller.move_straight( distance_cm=self.escape_forward_cm, current_row=None, current_direction=None, check_obstacles=False )
        #pose.update(self.escape_forward_cm)
        time.sleep(0.3)
        check = cpi.get_yaw()
        log_event("INFO", "yaw_escape: {}°".format(check))
        time.sleep(0.1)
        if current_direction == 1:
            self.movement_controller.turn_left_90()
            #pose.update(0)
        else:
            self.movement_controller.turn_right_90()
            #pose.update(0)

        self.movement_controller.move_straight( distance_cm=self.side_distance_cm, current_row=None, current_direction=None, check_obstacles=False )
        #pose.update(20)
        time.sleep(0.3)

        if current_direction == 1:
            self.movement_controller.turn_right_90()
            #pose.update(0)
        else:
            self.movement_controller.turn_left_90()
            #pose.update(0)
        time.sleep(0.1)

        pre_escape_cm = (pre_escape_deg - self.lane_start_deg) / self.deg_per_cm
        log_event("INFO", "Pre_Escape_CM: {}°".format(pre_escape_cm))
        remaining_before_escape = self.lane_distance_cm - pre_escape_cm
        log_event("INFO", "Remaining_before_escape: {}°".format(remaining_before_escape))
        after_escape = remaining_before_escape - self.escape_forward_cm - self.robot_length
        log_event("INFO", "after_escape: {}°".format(after_escape))

        if after_escape > 0:
            self.movement_controller.move_straight( distance_cm=after_escape, current_row=None, current_direction=None, check_obstacles=False )
            #pose.update(after_escape)
            time.sleep(0.3)

        log_event("INFO", "Escape maneuver completed")
        return True

    def no_escape_recovery(self, current_direction, current_row, pose, movement_controller=None):
        self.movement_controller = movement_controller if movement_controller is not None else self.movement_controller
        cpi.display.show_label("NO ESC", 16)
        log_event("INFO", "No escape possible - executing recovery")
        time.sleep(0.2)
        remaining_old_lane_cm = self.lane_remaining_cm()
        log_event("INFO", "remaining_old_lane_cm: {}°".format(remaining_old_lane_cm))

        if current_direction == 1:
            self.movement_controller.turn_right_90()
            #pose.update(0)
        else:
            self.movement_controller.turn_left_90()
            #pose.update(0)

        self.movement_controller.move_straight( distance_cm=self.side_distance_cm, current_row=None, current_direction=None, check_obstacles=False )
        #pose.update(20)
        time.sleep(0.3)

        if current_direction == 1:
            self.movement_controller.turn_left_90()
            #pose.update(0)
        else:
            self.movement_controller.turn_right_90()
            #pose.update(0)
        
        if remaining_old_lane_cm > 0.5:
            self.movement_controller.move_straight( distance_cm=remaining_old_lane_cm, current_row=None, current_direction=None, check_obstacles=False )
            #pose.update(remaining_old_lane_cm)

        if current_direction == 1:
            self.movement_controller.turn_right_90()
            self.movement_controller.turn_right_90()
            #pose.update(0)
        else:
            self.movement_controller.turn_left_90()
            self.movement_controller.turn_left_90()
            #pose.update(0)
        #pose.update(0)
        time.sleep(0.3)

        new_direction = -current_direction
        new_row = current_row + 1

        log_event("INFO", "No escape recovery completed. New row: " + str(new_row))
        return new_direction, new_row

    def check_obstacle(self, current_encoder_deg):
        if current_encoder_deg - self.last_sample_deg < self.sample_deg:
            return "CLEAR"

        self.last_sample_deg = current_encoder_deg
        current_dist = self.read_distance_cm()
        self.d0, self.d1, self.d2 = self.d1, self.d2, current_dist

        if current_dist >= self.stop_thresh:
            return "CLEAR"

        mbot2.drive_speed(0, 0)
        log_event("WARN", "Obstacle detected at " + str(int(current_dist)) + "cm")

        obstacle_type = self.classify_obstacle(self.d0, self.d1, self.d2)
        cpi.display.show_label("OBST: " + str(obstacle_type), 16)
        time.sleep(0.2)

        remaining = self.lane_remaining_cm()
        after_escape = remaining - self.escape_forward_cm

        cpi.display.show_label("REM " + str(int(remaining)), 16)
        time.sleep(0.2)

        if obstacle_type == "FACE_ON":
            time.sleep(self.base_wait + self.robot_id * self.slot)
            log_event("WARN", "robot " + str(int(self.robot_id)))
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
        self.x = 0.0
        self.y = 0.0
        self.theta = 0.0
        time.sleep(0.2)
        self.yaw_zero = cpi.get_yaw()

    def get_relative_yaw(self):
        return normalize(cpi.get_yaw() - self.yaw_zero)

    def update(self, Dc=0):
        self.theta = self.get_relative_yaw()

        if abs(Dc) < 0.001:
            return

        if abs(self.theta) <= ANGLE_TOL:
            self.y += Dc
        elif abs(self.theta - 90) <= ANGLE_TOL:
            self.x -= Dc
        elif abs(self.theta + 90) <= ANGLE_TOL:
            self.x += Dc
        elif abs(abs(self.theta) - 180) <= ANGLE_TOL:
            self.y -= Dc

    def get_pose(self):
        return abs(self.x), abs(self.y), abs(self.theta)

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
                 forward_l=40, forward_r=-40, turn_speed=25,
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

    def move_straight(self, distance_cm, current_row=None, current_direction=None, check_obstacles=True):
        target_deg = distance_cm * self.deg_per_cm
        log_event("INFO", "target_deg: {}°".format(target_deg))
        self.reset_yaw_and_encoders()
        yaw_zero = cpi.get_yaw()
        log_event("INFO", "yaw_zero: {}°".format(yaw_zero))
        prev_dist = 0.0

        if check_obstacles and current_row is not None and current_direction is not None:
            self.avoider.set_lane_start(0, distance_cm)

        while True:
            with state_lock:
                if STOP_REQUESTED:
                    self.stop()
                    log_event("WARN", "STOP requested")
                    return False
                paused = PAUSE_REQUESTED

            if paused:
                self.stop()
                time.sleep(0.1)
                continue

            # Camera check (always)
            if self.obj_detector.check_object():
                self.obj_detector.handle_detection()
                if current_row == 1 or current_row == 3 or current_row == 5 or current_row == 7:
                    robot_x = self.pose.get_pose()[0]
                    robot_y = self.pose.get_pose()[1]
                    log_event("INFO", "lane: {} Robot coordinates at detection: x={}cm y={}cm".format(current_row, round(robot_x, 1), round(robot_y, 1))) 
                    real_x = robot_x + GLOBAL_OBJECT_X_CM
                    real_y = abs((robot_y - GLOBAL_OBJECT_Y_CM))
                    log_event("INFO", "lane: {} Object absolute coordinates: x={}cm y={}cm".format(current_row, round(real_x, 1), round(real_y, 1)))
                else:
                    robot_x = self.pose.get_pose()[0]
                    robot_y = self.pose.get_pose()[1]
                    log_event("INFO", "lane: {} Robot coordinates at detection: x={}cm y={}cm".format(current_row, round(robot_x, 1), round(robot_y, 1)))
                    real_x = robot_x + GLOBAL_OBJECT_X_CM
                    real_y = robot_y + GLOBAL_OBJECT_Y_CM + 10
                    log_event("INFO", "lane: {} Object absolute coordinates: x={}cm y={}cm".format(current_row, round(real_x, 1), round(real_y, 1)))
                return False

            # Ultrasonic check (only when enabled)
            if check_obstacles and current_row is not None and current_direction is not None:
                current_encoder_deg = (abs(mbot2.EM_get_angle("em1")) + abs(mbot2.EM_get_angle("em2"))) / 2
                obstacle_status = self.avoider.check_obstacle(current_encoder_deg)

                if obstacle_status == "ESCAPE_NEEDED":
                    self.stop()
                    self.avoider.escape_maneuver(self.pose, current_direction, movement_controller=self)
                    self.pid_controller.prev_error = 0.0
                    self.pid_controller.integral = 0.0
                    self.stop()
                    return "NORMAL_COMPLETE", current_direction, current_row

                elif obstacle_status == "NO_ESCAPE_NEEDED":
                    self.stop()
                    new_direction, new_row = self.avoider.no_escape_recovery(current_direction, current_row, self.pose, movement_controller=self)
                    return "NO_ESCAPE_COMPLETE", new_direction, new_row

                if obstacle_status != "CLEAR":
                    continue

            yaw = cpi.get_yaw() - yaw_zero
            error = yaw
            log_event("INFO", "error: {}°".format(error))
            pid_output = self.pid_controller.control(error)
            corr = pid_output
            log_event("INFO", "corr: {}".format(corr))

            left = (self.forward_l + corr)
            right =(self.forward_r + corr)
            log_event("INFO", "left: {} right: {}°".format(left, right))
            

            self.drive(left, right)

            L = abs(mbot2.EM_get_angle("em1"))
            R = abs(mbot2.EM_get_angle("em2"))
            total_dist = ((L + R) / 2.0) * (self.wheel_circumference_cm / 360.0)
            Dc = total_dist - prev_dist
            log_event("INFO", "Distance_moved: {}".format(Dc))
            prev_dist = total_dist
            self.pose.update(Dc)
            log_event("INFO", "Robot at Lane: {}Pose: x={}cm y={}cm theta={}°".format(current_row,round(self.pose.x, 1), round(self.pose.y, 1), round(self.pose.theta, 1)))

            if (L + R) / 2 >= target_deg:
                log_event("INFO", "encoder degree: {}°".format((L + R) / 2 ))
                break

        self.stop()

        if check_obstacles and current_row is not None and current_direction is not None:
            return "NORMAL_COMPLETE", current_direction, current_row
        else:
            return "COMPLETE"

    # ==========================================================
    # FIXED TURN LOGIC (NO WRAP-AROUND BUG)
    # ==========================================================
    

    def turn_right_90(self):
        
        
        start_angle = cpi.get_yaw()
        cpi.console.println("Start angle: {}°".format(start_angle))
        log_event("INFO", "Initiating right turn. Start angle: {}°".format(start_angle))
        
        # 2. Turn 90 degrees
        cpi.mbot2.turn(90, speed=15)
        
        # Small delay to let turn complete
        time.sleep(1)
        
        # 3. Get current yaw angle
        end_angle = cpi.get_yaw()
        cpi.console.println("End angle: {}°".format(end_angle))
        log_event("INFO", "Completed right turn. End angle: {}°".format(end_angle))
        
        # 4. Check for wrap-around case
        # Condition: start between -180 and -91 AND end between 91 and 179
        if (start_angle <= -90 and start_angle >= -180) and (end_angle > 90 and end_angle <= 179):
            log_event("INFO", "Wrap-around detected in right turn. Start: {}°, End: {}°".format(start_angle, end_angle))
            # Apply your special formula for wrap-around
            X = abs(start_angle) - 90
            Y = abs(end_angle) - 90 
            z = (X + Y) - 90
            error = z
            log_event("INFO", "Wrap-around detected in right turn. X={}, Y={}, z={}, error={}".format(X, Y, z, error))
            cpi.console.println("Wrap-around case! X={}°, Y={}°, z={}°".format(X, Y, z))
        else:
            # Normal case (no wrap-around)
            actual_turn = start_angle - end_angle
            error = 90 - actual_turn
            log_event("INFO", "Normal right turn. Actual turn: {}°, Error: {}°".format(actual_turn, error))
            cpi.console.println("Turned: {}°, Error: {}°".format(actual_turn, error))
        
        # 5. If error > 2°, correct it
        #if abs(error) > 0:
        cpi.console.println("Correcting {}°...".format(error))
        log_event("INFO", "Correcting right turn_abs by {}°".format(error))
        time.sleep(0.2)
        cpi.mbot2.turn(error, speed=30)
        time.sleep(0.5)  # Wait for correction
        
        # Final angle
        final_angle = cpi.get_yaw()
        cpi.console.println("Final angle: {}°".format(final_angle))
        log_event("INFO", "Final angle after correction: {}°".format(final_angle))

        
        real_target_value = end_angle - (error)
        if (end_angle < 0 and abs(real_target_value) > 180):
            real_target_value_error = abs(real_target_value) - 180
            real_target_value = 180 - real_target_value_error
            log_event("INFO", "Adjusted real_target_value for wrap-around: {}°".format(real_target_value))
        log_event("INFO", "Expected final angle: {}°".format(real_target_value))
        if final_angle != real_target_value:
            counter_angle = 0
            keep_correcting = True
            
            while keep_correcting and final_angle != real_target_value:
                new_error = final_angle - real_target_value
                cpi.mbot2.turn(new_error, speed=60)
                final_angle = cpi.get_yaw()
                time.sleep(0.2)
                counter_angle = counter_angle + 1
                
                if counter_angle > 7:
                    cpi.console.println("Max corrections reached")
                    cpi.mbot2.turn(2,60)
                    keep_correcting = False
        
        time.sleep(1)  # Wait before next turn
        log_event("INFO", "Right turn completed with final angle: {}°".format(cpi.get_yaw()))


    def turn_left_90(self):
       
        start_angle = cpi.get_yaw()
        cpi.console.println("Start angle: {}°".format(start_angle))
        log_event("INFO", "Initiating left turn. Start angle: {}°".format(start_angle))

        # 2. Turn 90 degrees
        cpi.mbot2.turn(-90, speed=15)
        
        # Small delay to let turn complete
        time.sleep(1)
        
        # 3. Get current yaw angle
        end_angle = cpi.get_yaw()
        cpi.console.println("End angle: {}°".format(end_angle))
        log_event("INFO", "Completed left turn. End angle: {}°".format(end_angle))
        
        # 4. Check for wrap-around case
        # Condition: start between -180 and -91 AND end between 91 and 179
        if (start_angle <= +180 and start_angle >= +90) and (end_angle > -179 and end_angle <= -90):
            # Apply your special formula for wrap-around
            X = abs(start_angle) - 90
            Y = abs(end_angle) - 90 
            z = (X + Y) - 89 # because in negative direction one degree will be less as compare to positive direction
            error = z
            log_event("INFO", "Wrap-around detected in left turn. X={}, Y={}, z={}, error={}".format(X, Y, z, error))
            cpi.console.println("Wrap-around case! X={}°, Y={}°, z={}°".format(X, Y, z))
        else:
            # Normal case (no wrap-around)
            actual_turn = start_angle - end_angle
            error = 90 + actual_turn # change here
            log_event("INFO", "Normal left turn. Actual turn: {}°, Error: {}°".format(actual_turn, error))
            cpi.console.println("Turned: {}°, Error: {}°".format(actual_turn, error))
        
        # 5. If error > 2°, correct it
        #if abs(error) > 0:
        cpi.console.println("Correcting {}°...".format(error))
        log_event("INFO", "Correcting left turn_abs by {}°".format(error))
        time.sleep(0.2)
        cpi.mbot2.turn(-error, speed=30)
        time.sleep(0.5)  # Wait for correction
    
        # Final angle
        final_angle = cpi.get_yaw()
        cpi.console.println("Final angle: {}°".format(final_angle))
        log_event("INFO", "Final angle after correction: {}°".format(final_angle))

        real_target_value = end_angle + (error)
        if (end_angle > 0 and abs(real_target_value) > 180):
            real_target_value_error = abs(real_target_value) - 180
            real_target_value =  real_target_value_error - 180
            log_event("INFO", "Adjusted real_target_value for wrap-around: {}°".format(real_target_value))
        log_event("INFO", "Expected final angle: {}°".format(real_target_value))
        if final_angle != real_target_value:
            counter_angle = 0
            keep_correcting = True
            
            while keep_correcting and final_angle != real_target_value - 1:
                new_error = real_target_value - final_angle
                cpi.mbot2.turn(-new_error, speed=60)
                final_angle = cpi.get_yaw()
                time.sleep(0.2)
                counter_angle = counter_angle + 1
                
                if counter_angle > 7:
                    cpi.console.println("Max corrections reached")
                    cpi.mbot2.turn(-9,60)
                    
                    keep_correcting = False
        
        time.sleep(1)  # Wait before next turn
        log_event("INFO", "Left turn completed with final angle: {}°".format(cpi.get_yaw()))

# ================= LAWNMOWER =================
class Lawnmower:
    def __init__(self, lanes=3, lane_distance_cm=100, shift_distance_cm=10,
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
        log_event("INFO", "Lawnmower started with obstacle avoidance")

        while self.row < self.lanes:
            with state_lock:
                if STOP_REQUESTED:
                    log_event("INFO", "STOP requested - exiting lawnmower")
                    break

            result = self.movement_controller.move_straight(
                distance_cm=self.lane_distance_cm,
                current_row=self.row,
                current_direction=self.direction,
                check_obstacles=True
            )

            if isinstance(result, tuple) and len(result) == 3:
                result_code, new_direction, new_row = result
                if result_code == "NO_ESCAPE_COMPLETE":
                    self.direction = new_direction
                    self.row = new_row
                    log_event("INFO", "No escape recovery. New row: " + str(self.row) + ", direction: " + str(self.direction))
                    continue
                elif result_code == "NORMAL_COMPLETE":
                    pass

            elif result == False:
                log_event("INFO", "Object detected by camera - stopping planner")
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
                time.sleep(0.2)
                cpi.mbot2.turn(-10)
                time.sleep(0.2)
                self.movement_controller.turn_right_90()

                self.movement_controller.move_straight(
                    distance_cm=self.shift_distance_cm,
                    current_row=None,
                    current_direction=None,
                    check_obstacles=False
                    
                )


                self.movement_controller.turn_right_90()

            else:
                time.sleep(0.2)
                cpi.mbot2.turn(-9)
                time.sleep(0.2)
                self.movement_controller.turn_left_90()

                self.movement_controller.move_straight(
                    distance_cm=self.shift_distance_cm,
                    current_row=None,
                    current_direction=None,
                    check_obstacles=False
                )

                self.movement_controller.turn_left_90()

            self.direction *= -1
            self.row += 1
            log_event("INFO", "Completed lane " + str(self.row) + ", new direction: " + str(self.direction))

        log_event("INFO", "Coverage completed")
        _thread.start_new_thread(return_to_home_global, (self.row, self.direction))
        planner_running = False
        status = "Online"
        mbot2.EM_stop("all")

        

# ================= MAIN INITIALIZATION =================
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
# =========================
# 1) Return HOME (0,0) using Manhattan movement (X first, then Y)
# =========================
def return_to_home_global(current_row, current_direction):
    """
    Simple deterministic return home based on lane index:
      lane 0: rotate 180, go Y back to 0
      lane 1: rotate right 90, go X back to 0, rotate left 90, go Y back to 0
      lane 2: rotate left 90, go X back to 0, rotate left 90, go Y back to 0

    Uses only your existing movement functions.
    Tolerance = 5 cm.
    """

    TOL = 5.0  # cm tolerance

    movement_controller.stop()
    time.sleep(0.2)
    pose.update(0)

    def x_to_zero():
        pose.update(0)
        dx = abs(pose.x)  # distance needed to reach x=0 (your pose.x is already positive in your code)
        if dx > TOL:
            movement_controller.move_straight(dx, None, None, False)
            pose.update(0)

    def y_to_zero():
        pose.update(0)
        dy = abs(pose.y)  # distance needed to reach y=0 (your pose.y is already positive in your code)
        if dy > TOL:
            movement_controller.move_straight(dy, None, None, False)
            pose.update(0)

    def at_home():
        pose.update(0)
        return (abs(pose.x) <= TOL) and (abs(pose.y) <= TOL)

    log_event("INFO",
        "ReturnHomeGlobal start | row={} dir={} | pose=(x={:.1f}, y={:.1f}, th={:.1f})"
        .format(current_row, current_direction, pose.x, pose.y, pose.theta)
    )

    # ✅ Rule you requested:
    even_row = (current_row % 2 == 0)
    if (current_direction == 1) or even_row:
        # turn LEFT -> X -> turn RIGHT -> Y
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
        log_event("INFO", "ReturnHomeSimple DONE ✅ pose=(x={:.1f}, y={:.1f}, th={:.1f})"
                  .format(pose.x, pose.y, pose.theta))
    else:
        log_event("WARN", "ReturnHomeSimple NOT HOME ⚠️ pose=(x={:.1f}, y={:.1f}, th={:.1f})"
                  .format(pose.x, pose.y, pose.theta))

planner = Lawnmower(
    lanes=3,
    lane_distance_cm=100,
    shift_distance_cm=10,
    pid_controller=pid_controller,
    movement_controller=movement_controller,
    object_detector=object_detector
)

status = "Online"

# ================= MQTT COMMAND HANDLER =================
def on_cmd(topic, payload):
    global STOP_REQUESTED, PAUSE_REQUESTED, status, planner_running
    try:
        msg = json.loads(payload)
        cmd = msg.get("command")

        log_event("INFO", "Command received: " + str(cmd))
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
                log_event("INFO", "START command received - starting with obstacle avoidance")
                _thread.start_new_thread(planner.run, ())

            elif cmd == "pause":
                PAUSE_REQUESTED = True
                status = "Paused"
                log_event("WARN", "PAUSE command received")

            elif cmd == "play":
                PAUSE_REQUESTED = False
                status = "Searching"
                log_event("INFO", "RESUME command received")

            elif cmd == "stop":
                STOP_REQUESTED = True
                PAUSE_REQUESTED = False
                planner_running = False
                planner.movement_controller.stop()
                status = "Online"
                log_event("WARN", "STOP command received")
            else:
                log_event("INFO", "Ignored command: " + str(cmd))

    except Exception as e:
        log_event("ERROR", "on_cmd error: " + str(e))

mqtt.on_message = on_cmd
mqtt.subscribe(TOPIC_CMD)
mqtt.subscribe("swarm/mbot1/command")

log_event("INFO", "Bot started with obstacle avoidance")
log_event("INFO", "WiFi connected")
log_event("INFO", "MQTT connected")

# ================= MAIN LOOP =================
while True:
    mqtt.loop()
    if not mqtt.connected:
        mqtt.connect()
        mqtt.subscribe(TOPIC_CMD)
        mqtt.subscribe("swarm/mbot1/command")

    data = {
        "bot_ID": BOT_ID,
        "battery": cpi.get_battery(),
        "status": status,
        "x": pose.x,
        "y": pose.y,
        "heartbeat": time.time()
    }

    mqtt.publish(TOPIC_DATA, json.dumps(data))

    battery = cpi.get_battery()
    cpi.display.clear()
    cpi.display.show_label(
        "BAT:" + str(battery) + ",STS:" + status + "\n(x,y)" + str(round(pose.x, 1)) + "," + str(round(pose.y, 1)),
        12, 0, 0
    )

    time.sleep(1)
