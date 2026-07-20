#Author: Thejasri Devi Bhaskar
#Explanation: This code is designed to control an mBot2 robot equipped with a gripper and a smart camera for object picking tasks. The robot connects to a WiFi network and communicates with an MQTT broker to receive commands and send telemetry data. It can execute movement instructions, pick up objects based on camera input, and log events for monitoring.Added status updates and improved picking logic.
import cyberpi
import mbot2 
import time
import socket
import struct
import json
import math
import _thread
import mbuild

screen_lock = _thread.allocate_lock()
WIFI_SSID = "Galaxy S24"
WIFI_PASS = "Thejasri456"
pose_lock = _thread.allocate_lock()

BROKERS = [
    ("broker.hivemq.com", 1883), 
    ("test.mosquitto.org", 1883)
]

BOT_ID = 1
CLIENT_ID = "mbot1_" + str(BOT_ID)

TOPIC_CMD = "swarm/mbot1/command"
GOBAL_CMD = "swarm/mbot/command"
TOPIC_DATA = "swarm/mbot1/data"
TOPIC_LOG = "swarm/mbot1/log"

# -------- SEARCH BOT STATUS TRACKING ------------ 
BOT4_STATUS = None
BOT5_STATUS = None
PICK_X = None
PICK_Y = None
SEARCH_OWNER = None
OBJECT_DETECTED = False
status = "Online"
SEARCH_MODE_ACTIVE = False

# -------------- NORMALISE --------------
def normalize(a):
    # returns angle in [-180, 180)
    return (a + 180) % 360 - 180

# Angle tolerance used by PoseEstimator (degrees)
ANGLE_TOL = 15

# -------- Helper Function ----------
def init():
    # Wake servo bus
    cyberpi.mbot2.servo_set(90, 'S4')
    time.sleep(0.4)
    
    time.sleep(0.3)
    cyberpi.mbot2.servo_set(70, 'S3')   
    
def start_picking_thread():
    global status, IN_MOTION
    global SEARCH_MODE_ACTIVE

    global target_reached, x_aligned, x_counter_start, x_timeout_start
    SEARCH_MODE_ACTIVE = False

    if status == "Picking_Object":
        return

    # reset picking state
    target_reached = False
    x_aligned = False
    x_counter_start = None
    x_timeout_start = None

    status = "Picking_Object"
    _thread.start_new_thread(picking_ball, ())
   
STOP_REQUESTED = False
IN_MOTION = False
PENDING_INSTR = None
MQTT_LOCK = False
PAUSE_REQUESTED = False
state_lock = _thread.allocate_lock()


maximum_speed_percentage = 25
center_y_coordinate = 185
center_x_coordinate = 158
scale_factor_y = center_y_coordinate / maximum_speed_percentage
scale_factor_x = center_x_coordinate / 23

tolerance = 5
x_target_min = 140
x_target_max = 180
target_reached = False
x_aligned = False
x_counter_start = None
x_timeout_start = None

# ---------- MQTT PACKET BUILDERS ---------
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

# ----------- MQTT CLIENT IMPLEMENTATION --------------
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
        if not cyberpi.wifi.is_connect():
            cyberpi.wifi.connect(WIFI_SSID, WIFI_PASS)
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
            if not self.reconnect():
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

def log_event(level, message):
    global MQTT_LOCK
    if MQTT_LOCK:
        return 
    try:
        log = {
            "bot_ID": BOT_ID,
            "level": level,            # INFO / WARN / ERROR
            "message": message,
            "time": round(time.time(), 2),
            "x": round(pose.x, 2),
            "y": round(pose.y, 2),
            "heading": round(pose.theta, 1),
            "status": status
        }
        mqtt.publish(TOPIC_LOG, json.dumps(log))
    except:
        pass

def safe_stop():
    cyberpi.mbot2.drive_speed(0, 0)
    time.sleep(0.25)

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
        
    def escape_maneuver(self, pose, distance_cm, movement_controller=None):
        self.movement_controller = movement_controller if movement_controller is not None else self.movement_controller
        self.pose = pose
        cyberpi.display.show_label("ESCAPING", 16)
        mbot2.drive_speed(0, 0)
        time.sleep(0.1)

        pre_escape_deg = self.read_avg_encoder_deg()
       
        if self.pose.ori == "north":
            self.movement_controller.turn_left_90()
        elif self.pose.ori == "east":
            self.movement_controller.turn_right_90()
        elif self.pose.ori == "south":
            self.movement_controller.turn_left_90()
        elif self.pose.ori == "west":
            self.movement_controller.turn_right_90()
            
        self.movement_controller.move_straight( distance_cm=self.side_distance_cm, check_obst=False )
        time.sleep(0.3)

        if self.pose.ori == "north":
            self.movement_controller.turn_right_90()
        elif self.pose.ori == "east":
            self.movement_controller.turn_left_90()
        elif self.pose.ori == "south":
            self.movement_controller.turn_right_90()
        elif self.pose.ori == "west":
            self.movement_controller.turn_left_90()
        
        time.sleep(0.1)
        pre_check= cyberpi.get_yaw()
        time.sleep(0.1)
        self.movement_controller.move_straight( distance_cm=self.escape_forward_cm, check_obst=False )
        time.sleep(0.3)
        check = cyberpi.get_yaw()
        time.sleep(0.1)
        
        if self.pose.ori == "north":
            self.movement_controller.turn_right_90()
        elif self.pose.ori == "east":
            self.movement_controller.turn_left_90()
        elif self.pose.ori == "south":
            self.movement_controller.turn_right_90()
        elif self.pose.ori == "west":
            self.movement_controller.turn_left_90()
           
        self.movement_controller.move_straight( distance_cm=self.side_distance_cm, check_obst=False )
        time.sleep(0.3)
        
        if self.pose.ori == "north":
            self.movement_controller.turn_left_90()
        elif self.pose.ori == "east":
            self.movement_controller.turn_right_90()
        elif self.pose.ori == "south":
            self.movement_controller.turn_left_90()
        elif self.pose.ori == "west":
            self.movement_controller.turn_right_90()
       
        pre_escape_cm = (pre_escape_deg - self.lane_start_deg) / self.deg_per_cm
        remaining_before_escape = distance_cm - pre_escape_cm
        after_escape = remaining_before_escape - self.escape_forward_cm - self.robot_length

        if after_escape > 0:
            self.movement_controller.move_straight( distance_cm=after_escape, check_obst=True )
            time.sleep(0.3)

        return True

    def no_escape_recovery(self, pose, distance_cm, movement_controller=None):
        self.movement_controller = movement_controller if movement_controller is not None else self.movement_controller
        self.pose = pose
        cyberpi.display.show_label("NO ESC", 16)
        time.sleep(0.2)
        pre_no_escape_deg = self.read_avg_encoder_deg()
        pre_no_escape_cm = pre_no_escape_deg / self.deg_per_cm
        remaining_old_lane_cm = distance_cm - pre_no_escape_cm
        
        if self.pose.ori == "north":
            self.movement_controller.turn_left_90()
        elif self.pose.ori == "east":
            self.movement_controller.turn_right_90()
        elif self.pose.ori == "south":
            self.movement_controller.turn_left_90()
        elif self.pose.ori == "west":
            self.movement_controller.turn_right_90()

        self.movement_controller.move_straight( distance_cm=self.side_distance_cm, check_obst=False )
        time.sleep(0.3)
        
        if self.pose.ori == "north":
            self.movement_controller.turn_right_90()
        elif self.pose.ori == "east":
            self.movement_controller.turn_left_90()
        elif self.pose.ori == "south":
            self.movement_controller.turn_right_90()
        elif self.pose.ori == "west":
            self.movement_controller.turn_left_90()
       
        if remaining_old_lane_cm > 0.5:
            self.movement_controller.move_straight( distance_cm=remaining_old_lane_cm, check_obst=False )
        time.sleep(0.3)

        return

    def check_obstacle(self, current_encoder_deg, distance_cm):
        if current_encoder_deg - self.last_sample_deg < self.sample_deg:
            return "CLEAR"

        self.last_sample_deg = current_encoder_deg
        current_dist = self.read_distance_cm()
        self.d0, self.d1, self.d2 = self.d1, self.d2, current_dist
        if current_dist >= self.stop_thresh:
            return "CLEAR"

        obstacle_type = self.classify_obstacle(self.d0, self.d1, self.d2)
        mbot2.drive_speed(0, 0)

        cyberpi.display.show_label("OBST: " + str(obstacle_type), 16)
        time.sleep(0.2)
        travelled_cm = self.last_sample_deg / self.deg_per_cm
        remaining = distance_cm - travelled_cm
        after_escape = remaining - self.escape_forward_cm

        cyberpi.display.show_label("REM " + str(int(remaining)), 16)
        time.sleep(0.2)

        if obstacle_type == "FACE_ON":
            time.sleep(self.base_wait + self.robot_id * self.slot)
        else:
            time.sleep(1)

        if self.read_distance_cm() < self.safe_dist:
            if after_escape > self.min_reentry_cm:
                cyberpi.display.show_label("ESC OK", 16)
                time.sleep(0.3)
                return "ESCAPE_NEEDED"
            else:
                return "NO_ESCAPE_NEEDED"

        return "CLEAR"

# -------------- POSE ESTIMATOR ----------------
class PoseEstimator:
    def __init__(self, x0=0.0, y0=0.0, theta0=0.0):
        self.x = x0
        self.y = y0
        self.theta = theta0
        
        cyberpi.reset_yaw()
        time.sleep(0.2)
        self.yaw_zero = cyberpi.get_yaw()
         
        self.ori = "north"

    def get_relative_yaw(self):
        return normalize(cyberpi.get_yaw() - self.yaw_zero)

    def update(self, Dc=0):
        self.theta = self.get_relative_yaw()

        # Update position only if moved
        if abs(Dc) < 0.001:
            return

        if self.ori == "north":
            self.y += Dc
        elif self.ori == "south":
            self.y -= Dc
        elif self.ori == "east":
            self.x += Dc
        elif self.ori == "west":
            self.x -= Dc

    def get_pose(self):
        return abs(self.x), abs(self.y), abs(self.theta), self.ori

# ---------------- Lawn Mower PID ---------------
class PIDController:
    def __init__(self, Kp=0.835, Ki=0.013, Kd=0.11):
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

# -------------- MOVEMENT CONTROLLER ------------------
class MovementController:
    def __init__(self, pid_controller, pose,
                 forward_l=40, forward_r=40, turn_speed=25,
                 loop_delay=0.005, wheel_diameter_cm=6.4):

        self.pid_controller = pid_controller
        self.pose = pose
        self.forward_l = forward_l
        self.forward_r = forward_r
        self.turn_speed = turn_speed
        self.loop_delay = loop_delay
        self.wheel_diameter_cm = wheel_diameter_cm
        self.wheel_circumference_cm = math.pi * self.wheel_diameter_cm
        self.deg_per_cm = 360 / self.wheel_circumference_cm
        self.ANGLE_TOL = 15
        self.avoider = ObstacleAvoider()

    def turn_small(self, angle):
        cyberpi.mbot2.turn(angle, speed=10)
        time.sleep(0.5)

        # update orientation continuously
        self.pose.update(0)
       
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

    def move_straight(self, distance_cm, check_obst=True):
        global status
        target_deg = distance_cm * self.deg_per_cm
        self.reset_yaw_and_encoders()
        yaw_zero = cyberpi.get_yaw()
        prev_dist = 0.0
        direction = 1
        if distance_cm < 0:
            direction = -1
        target_deg = abs(distance_cm) * self.deg_per_cm
        while True:
            # ----------------- CAMERA CHECK DURING MOVEMENT --------------
            if SEARCH_MODE_ACTIVE:
                ball_y = mbuild.smart_camera.get_sign_y(1, 1)
                ball_x = mbuild.smart_camera.get_sign_x(1, 1)

                if ball_y > 40 and ball_x > 0:
                    cyberpi.led.on("b", "all")                   
                    self.stop()
                    
                    status = "Object_Detected_During_Move"

                    # Stop straight movement immediately
                    return "OBJECT_DETECTED"
                    # Ultrasonic check (only when enabled)
            if check_obst and not SEARCH_MODE_ACTIVE:
                current_encoder_deg = (abs(mbot2.EM_get_angle("em1")) + abs(mbot2.EM_get_angle("em2"))) / 2
                obstacle_status = self.avoider.check_obstacle(current_encoder_deg, distance_cm)

                if obstacle_status == "ESCAPE_NEEDED":
                    self.stop()
                    self.avoider.escape_maneuver(self.pose,distance_cm, movement_controller=self)
                    self.pid_controller.prev_error = 0.0
                    self.pid_controller.integral = 0.0
                    self.stop()
                    return "NORMAL_COMPLETE"

                elif obstacle_status == "NO_ESCAPE_NEEDED":
                    self.stop()
                    self.avoider.no_escape_recovery(self.pose, distance_cm, movement_controller=self)
                    return "NO_ESCAPE_COMPLETE"

                if obstacle_status != "CLEAR":
                    continue
            with state_lock:
                if STOP_REQUESTED:
                    self.stop()
                    return "STOPPED"
                paused = PAUSE_REQUESTED

            if paused:
                self.stop()
                time.sleep(0.1)
                continue
            
            
            yaw = cyberpi.get_yaw() - yaw_zero
            error = yaw
            pid_output = self.pid_controller.control(error)
            corr = pid_output

            left = direction * (self.forward_l + corr)
            right = direction * (self.forward_r - corr)
            

            self.drive(left, -right)

            L = abs(mbot2.EM_get_angle("em1"))
            R = abs(mbot2.EM_get_angle("em2"))
            total_dist = ((L + R) / 2.0) * (self.wheel_circumference_cm / 360.0)
            Dc = total_dist - prev_dist
            prev_dist = total_dist
            
            self.pose.update(Dc)
            
            log_event("INFO", "Pose: x={}cm y={}cm theta={}° ori={}".format(
                round(self.pose.x,1),
                round(self.pose.y,1),
                round(self.pose.theta,1),
                self.pose.ori))

            if abs((L + R) / 2) >= target_deg:
                break

        self.stop()
        return "COMPLETE"


    # FIXED TURN LOGIC (NO WRAP-AROUND BUG)

    def turn_right_90(self):
        if STOP_REQUESTED:
            self.stop()
            return

        if PAUSE_REQUESTED:
            while PAUSE_REQUESTED:
                self.stop()
                time.sleep(0.1)
                
        start_angle = cyberpi.get_yaw()
        cyberpi.console.println("Start angle: {}°".format(start_angle))

        
        # 2. Turn 90 degrees
        cyberpi.mbot2.turn(90, speed=15)
        
        # Small delay to let turn complete
        time.sleep(1)
        
        # 3. Get current yaw angle
        end_angle = cyberpi.get_yaw()
        cyberpi.console.println("End angle: {}°".format(end_angle))

        
        # 4. Check for wrap-around case
        # Condition: start between -180 and -91 AND end between 91 and 179
        if (start_angle <= -90 and start_angle >= -180) and (end_angle > 90 and end_angle <= 179):

            # Apply your special formula for wrap-around
            X = abs(start_angle) - 90
            Y = abs(end_angle) - 90 
            z = (X + Y) - 90
            error = z

            cyberpi.console.println("Wrap-around case! X={}°, Y={}°, z={}°".format(X, Y, z))
        else:
            # Normal case (no wrap-around)
            actual_turn = start_angle - end_angle
            error = 90 - actual_turn

        
        # 5. If error > 2°, correct it
        #if abs(error) > 0:
        cyberpi.console.println("Correcting {}°...".format(error))

        time.sleep(0.2)
        cyberpi.mbot2.turn(error, speed=30)
        time.sleep(0.5)  # Wait for correction
        
        # Final angle
        final_angle = cyberpi.get_yaw()
        cyberpi.console.println("Final angle: {}°".format(final_angle))


        real_target_value = end_angle - (error)
        if (end_angle < 0 and abs(real_target_value) > 180):
            real_target_value_error = abs(real_target_value) - 180
            real_target_value = 180 - real_target_value_error

        if final_angle != real_target_value:
            counter_angle = 0
            keep_correcting = True
            
            while keep_correcting and final_angle != real_target_value:
                if STOP_REQUESTED:
                    self.stop()
                    return
                new_error = final_angle - real_target_value
                cyberpi.mbot2.turn(new_error, speed=60)
                final_angle = cyberpi.get_yaw()
                time.sleep(0.2)
                counter_angle = counter_angle + 1
                
                if counter_angle > 7:
                    cyberpi.console.println("Max corrections reached")
                    cyberpi.mbot2.turn(-4,60)
                    keep_correcting = False
        
        time.sleep(1)  # Wait before next turn
        
        # ---- UPDATE ORIENTATION AFTER RIGHT TURN ----
        if self.pose.ori == "north":
            self.pose.ori = "east"
        elif self.pose.ori == "east":
            self.pose.ori = "south"
        elif self.pose.ori == "south":
            self.pose.ori = "west"
        elif self.pose.ori == "west":
            self.pose.ori = "north"

        self.pose.update(0)

    def turn_left_90(self):
        if STOP_REQUESTED:
            self.stop()
            return

        if PAUSE_REQUESTED:
            while PAUSE_REQUESTED:
                self.stop()
                time.sleep(0.1)

        start_angle = cyberpi.get_yaw()
        cyberpi.console.println("Start angle: {}°".format(start_angle))

        # 2. Turn 90 degrees
        cyberpi.mbot2.turn(-90, speed=15)
        
        # Small delay to let turn complete
        time.sleep(1)
        
        # 3. Get current yaw angle
        end_angle = cyberpi.get_yaw()
        cyberpi.console.println("End angle: {}°".format(end_angle))
        
        # 4. Check for wrap-around case
        # Condition: start between -180 and -91 AND end between 91 and 179
        if (start_angle <= +180 and start_angle >= +90) and (end_angle > -179 and end_angle <= -90):
            # Apply your special formula for wrap-around
            X = abs(start_angle) - 90
            Y = abs(end_angle) - 90 
            z = (X + Y) - 89 # because in negative direction one degree will be less as compare to positive direction
            error = z
            cyberpi.console.println("Wrap-around case! X={}°, Y={}°, z={}°".format(X, Y, z))
        else:
            # Normal case (no wrap-around)
            actual_turn = start_angle - end_angle
            error = 90 + actual_turn # change here
            cyberpi.console.println("Turned: {}°, Error: {}°".format(actual_turn, error))
        
        # 5. If error > 2°, correct it
        #if abs(error) > 0:
        cyberpi.console.println("Correcting {}°...".format(error))
        time.sleep(0.2)
        cyberpi.mbot2.turn(-error, speed=30)
        time.sleep(0.5)  # Wait for correction
    
        # Final angle
        final_angle = cyberpi.get_yaw()
        cyberpi.console.println("Final angle: {}°".format(final_angle))


        real_target_value = end_angle + (error)
        if (end_angle > 0 and abs(real_target_value) > 180):
            real_target_value_error = abs(real_target_value) - 180
            real_target_value =  real_target_value_error - 180

        if final_angle != real_target_value:
            counter_angle = 0
            keep_correcting = True
            
            while keep_correcting and final_angle != real_target_value - 1:
                if STOP_REQUESTED:
                    self.stop()
                    return
                new_error = real_target_value - final_angle
                cyberpi.mbot2.turn(-new_error, speed=60)
                final_angle = cyberpi.get_yaw()
                time.sleep(0.2)
                counter_angle = counter_angle + 1
                
                if counter_angle > 7:
                    cyberpi.console.println("Max corrections reached")
                    cyberpi.mbot2.turn(-8,60)
                    
                    keep_correcting = False
        
        time.sleep(1)  # Wait before next turn
        
        # ---- UPDATE ORIENTATION AFTER LEFT TURN ----
        if self.pose.ori == "north":
            self.pose.ori = "west"
        elif self.pose.ori == "west":
            self.pose.ori = "south"
        elif self.pose.ori == "south":
            self.pose.ori = "east"
        elif self.pose.ori == "east":
            self.pose.ori = "north"

        self.pose.update(0)
        
def execute_instructions(instr_list):
    global status, STOP_REQUESTED, IN_MOTION, MQTT_LOCK
    global SEARCH_MODE_ACTIVE
    global PICK_X, PICK_Y
    previous_status = status
    dropping_mode = (previous_status == "Object Picked")
    
    STOP_REQUESTED = False
    IN_MOTION = True
    MQTT_LOCK = False
    if dropping_mode:
        status = "Drop Zone"
    else:
        status = "Approaching"

    SEARCH_MODE_ACTIVE = not dropping_mode
    time.sleep(1)            # optional delay if needed

    log_event("INFO", "Executing path with {} steps".format(len(instr_list)))
    status = "Executing_Path"
    for i in range(len(instr_list)):
        
        while PAUSE_REQUESTED:
            if STOP_REQUESTED:
                movement_controller.stop()
                status = "Stopped"
                IN_MOTION = False
                MQTT_LOCK = False
                return
            movement_controller.stop()
            status = "Paused"
            time.sleep(0.1)
            
        if STOP_REQUESTED:
            movement_controller.stop()
            status = "Stopped"
            IN_MOTION = False
            MQTT_LOCK = False
            return
        step = instr_list[i]

        cmd = step.get("cmd")

        if cmd == "turn":
            direction = step.get("dir")
            angle = int(step.get("angle", 90))

            if direction not in ("right", "left"):
                return
            
            turns = angle // 90

            for _ in range(turns):
                if direction == "right":
                    movement_controller.turn_right_90()
                else:
                    movement_controller.turn_left_90()

        elif cmd == "move":
            dist = float(step.get("cm", 0))
            result = movement_controller.move_straight(dist, True)

            if result == "OBJECT_DETECTED":
                start_picking_thread()
                return


        time.sleep(0.05)

    IN_MOTION = False
    MQTT_LOCK = False
    if previous_status == "Waiting_Return_Path":
        SEARCH_MODE_ACTIVE = False
        OBJECT_DETECTED = False
        SEARCH_OWNER = None
        status = "Mission Completed"

    elif dropping_mode:
        drop_ball()
        status = "object_dropped"
        time.sleep(2)
        # ---- MOVE BACK 10 CM ----
        status = "Backing_Up"
        movement_controller.move_straight(-10,False)

        # ---- RESET PICK MEMORY ----
        PICK_X = None
        PICK_Y = None

        # ---- CLOSE GRIPPER AGAIN ----
        cyberpi.mbot2.servo_set(70, 'S3')
        time.sleep(1)

        cyberpi.led.on("g", "all")
        status = "Waiting_Return_Path"

    else:
        start_picking_thread()


def picking_ball():
    global PICK_X, PICK_Y
    global SEARCH_OWNER, OBJECT_DETECTED
    global IN_MOTION, SEARCH_MODE_ACTIVE, PENDING_INSTR
    global target_reached, x_counter_start, x_timeout_start,x_aligned,status, STOP_REQUESTED
    while not target_reached:
        x_aligned = False
        while not x_aligned:
            ball_y_coordinate = mbuild.smart_camera.get_sign_y(1, 1)
            ball_x_coordinate = mbuild.smart_camera.get_sign_x(1, 1)
            with screen_lock:
                cyberpi.console.clear()
                cyberpi.console.println("X ALIGNMENT phase")
                cyberpi.console.println("Y: {}".format(ball_y_coordinate))
                cyberpi.console.println("X: {}".format(ball_x_coordinate))
        
            if ball_y_coordinate > 0 and ball_x_coordinate > 0:
                # Check if X is in target range
                if x_target_min <= ball_x_coordinate <= x_target_max:
                    cyberpi.mbot2.EM_stop("all")
                    cyberpi.console.println("X IN RANGE 140-180!")
                    x_aligned = True
                else:
                    # Adjust X only (rotate left/right)
                    turn_power = (center_x_coordinate - ball_x_coordinate)/40
                    # Only turn, no forward movement
                    left_power = -turn_power
                    right_power = turn_power
                    cyberpi.mbot2.drive_speed(left_power, -1 * right_power)
                    time.sleep(0.02)
                    cyberpi.console.println("Adjusting X to range 140-180...")
            else:
                # No object detected - just stop and wait
                cyberpi.mbot2.EM_stop("all")
                cyberpi.console.println("NO OBJECT")
                time.sleep(0.1)
                    
        # STEP 2: Now that X is in range, proceed to Y and fine X adjustment
        cyberpi.console.println("STARTING Y & FINE X ADJUSTMENT")
                
        while not target_reached:
            if STOP_REQUESTED:
                status = "Stopped"
                cyberpi.mbot2.EM_stop("all")
                return
            # get coordinates of target object
            ball_y_coordinate = mbuild.smart_camera.get_sign_y(1,1)
            ball_x_coordinate = mbuild.smart_camera.get_sign_x(1,1)
                        
            # display coordinates
            cyberpi.console.clear()
            cyberpi.console.println("Y & FINE X PHASE")
            cyberpi.console.println("Y: {}".format(ball_y_coordinate))
            cyberpi.console.println("X: {}".format(ball_x_coordinate))
                        
            if ball_y_coordinate > 0 and ball_x_coordinate > 0:
                # Check if X is still in range (if not, go back to X alignment)
                if not (x_target_min <= ball_x_coordinate <= x_target_max):
                    cyberpi.console.println("X LOST FROM RANGE! Going back...")
                    cyberpi.mbot2.EM_stop("all")
                    break  # Exit this inner loop, go back to X alignment
                # Check if within target range for Y
                if (center_y_coordinate - 3 <= ball_y_coordinate <= center_y_coordinate + 3):
                    cyberpi.mbot2.EM_stop("all")
                    cyberpi.console.println("Y TARGET REACHED!")
                                
                    # Start X correction timer only when Y is in range
                    if x_counter_start is None:
                        x_counter_start = 0
                        cyberpi.console.println("X fine adjustment started - 15 counter")
                                
                    # Check fine X position
                    if(center_x_coordinate - tolerance <= ball_x_coordinate <= center_x_coordinate + tolerance):
                        cyberpi.mbot2.EM_stop("all")
                        cyberpi.console.println("X FINE TARGET REACHED!")
                        target_reached = True  # Exit both loops
                    else:
                        # Check if we've been trying X adjustment for more than 15 counting
                        if x_counter_start >= 14:
                            # 15 counter passed - move forward 0.5 cm and exit
                            cyberpi.mbot2.EM_stop("all")
                            cyberpi.console.println("X COUTOUT - Moving forward and right 0.5cm")
                            movement_controller.turn_small(3)# move right 0.5
                            time.sleep(1)
                            movement_controller.move_straight(0.5, False) # Move forward 0.5 cm
                            time.sleep(1)
                            target_reached = True  # Exit both loops
                        else:
                            # Continue X adjustment
                            turn_power = (center_x_coordinate - ball_x_coordinate)/scale_factor_x
                            forward_power = 0  # Since Y is already aligned
                            left_power = forward_power - turn_power
                            right_power = forward_power + turn_power
                                    
                            cyberpi.mbot2.drive_speed(left_power, -1 * right_power)
                            time.sleep(0.02)
                            x_counter_start = x_counter_start + 1
                            cyberpi.console.println("Fine-tuning X... Counter Done: {}".format(x_counter_start))
                            
                else:
                    # Adjust Y direction (forward/backward) while maintaining X
                    forward_power = (center_y_coordinate - ball_y_coordinate)/scale_factor_y
                                
                    # Add small X correction while moving forward/backward
                    x_error = (center_x_coordinate - ball_x_coordinate)/scale_factor_x * 0.3  # Reduced gain for X while moving
                                
                    left_power = forward_power - x_error
                    right_power = forward_power + x_error
                                
                    cyberpi.mbot2.drive_speed(left_power, -1 * right_power)
                    time.sleep(0.02)
                    cyberpi.console.println("Moving to Y target...")
                    # Reset X timer when adjusting Y
                    x_counter_start = None        
    # Move straight 7 cm after completion
    movement_controller.move_straight(3, False)
    cyberpi.console.println("Move forward")

    cyberpi.mbot2.servo_set(146,'S3') # closing 
    PICK_X = pose.x
    PICK_Y = pose.y
    log_event("INFO", "Pick complete at x={}, y={}".format(round(PICK_X,2),round(PICK_Y,2)))
    status = "Object Picked"
    IN_MOTION = False
    SEARCH_OWNER = None
    SEARCH_MODE_ACTIVE = False
    OBJECT_DETECTED = False
    cyberpi.led.on('b', 'all')
    cyberpi.mbot2.EM_stop("all")
    return

def drop_ball():
    cyberpi.console.println("Dropping ball!")
    cyberpi.led.on("y", "all")
    # Open gripper (release ball)
    cyberpi.mbot2.servo_set(70, 'S3')
    time.sleep(1)
    cyberpi.console.println("Ball dropped!")
    time.sleep(0.5)
    cyberpi.led.on("g", "all")
        
cyberpi.display.show_label("WiFi...", 12, 0, 0)
cyberpi.wifi.connect(WIFI_SSID, WIFI_PASS)
while not cyberpi.wifi.is_connect():
    time.sleep(0.2)
cyberpi.display.show_label("WiFi OK", 12, 0, 0)
time.sleep(0.5)
init()
time.sleep(0.5)

mbuild.smart_camera.reset(1)
time.sleep(0.5)
mbuild.smart_camera.set_mode("color", 1)
time.sleep(0.5)
mbuild.smart_camera.learn(1, "Until_button", 1)

pose = PoseEstimator(x0=-20, y0=110, theta0=0)
pid_controller = PIDController()
movement_controller = MovementController(pid_controller, pose)

cyberpi.display.show_label("MQTT...", 12, 0, 0)
mqtt = SimpleMQTT(BROKERS, CLIENT_ID)

ok = mqtt.connect()
if not ok:
    cyberpi.display.show_label("MQTT FAIL", 12, 0, 0)
    while True:
        time.sleep(1)

mqtt.subscribe(GOBAL_CMD)
mqtt.subscribe(TOPIC_CMD)
mqtt.subscribe("swarm/mbot4/data")
mqtt.subscribe("swarm/mbot5/data")


cyberpi.display.show_label("MQTT OK", 12, 0, 0)
time.sleep(0.5)

status = "Online"
def on_cmd(topic, payload):
    global STOP_REQUESTED, status, IN_MOTION, PENDING_INSTR, PAUSE_REQUESTED
    global BOT4_STATUS, BOT5_STATUS
    global SEARCH_OWNER, OBJECT_DETECTED
    try:
        msg = json.loads(payload)
        # ================= HANDLE SEARCH BOT TELEMETRY =================
        if topic == "swarm/mbot4/data":

            new_status = msg.get("status")
            BOT4_STATUS = new_status
            log_event("INFO", "Bot4 status updated: {}".format(BOT4_STATUS))

            if new_status == "object_detected" and SEARCH_OWNER is None:
                SEARCH_OWNER = 4
                OBJECT_DETECTED = True
                cyberpi.led.on("b", "all")
                log_event("INFO", "Bot4 became SEARCH OWNER")

                if PENDING_INSTR and not IN_MOTION and not PAUSE_REQUESTED:
                    instr = PENDING_INSTR
                    PENDING_INSTR = None
                    _thread.start_new_thread(execute_instructions, (instr,))

            return

        if topic == "swarm/mbot5/data":

            new_status = msg.get("status")
            BOT5_STATUS = new_status
            log_event("INFO", "Bot5 status updated: {}".format(BOT5_STATUS))

            if new_status == "object_detected" and SEARCH_OWNER is None:
                SEARCH_OWNER = 5
                OBJECT_DETECTED = True
                cyberpi.led.on("b", "all")
                log_event("INFO", "Bot5 became SEARCH OWNER")

                
                if PENDING_INSTR and not IN_MOTION:
                    instr = PENDING_INSTR
                    PENDING_INSTR = None
                    _thread.start_new_thread(execute_instructions, (instr,))

            return

        cmd = msg.get("command")

        if cmd == "start":
            STOP_REQUESTED = False
            IN_MOTION = False
            status = "Idle"   

        elif cmd == "execute_path":
            if status not in ("Idle", "Object Picked", "Backing_Up", "Waiting_Return_Path", "Mission Completed"):
                return

            instr = msg.get("instructions", [])
            PENDING_INSTR = instr
            log_event("INFO", "Path queued with {} steps".format(len(instr)))

        elif cmd == "stop":
            STOP_REQUESTED = True
            PAUSE_REQUESTED = False
            status = "Stopped"

        elif cmd == "pause":
            PAUSE_REQUESTED = True
            status = "Paused"

        elif cmd == "play":
            PAUSE_REQUESTED = False
            STOP_REQUESTED = False
            if IN_MOTION:
                status = "Executing_Path"

    except Exception as e:
        log_event("ERROR", "on_cmd error: " + str(e))
        
mqtt.on_message = on_cmd
last_telemetry_log = 0
while True:
    mqtt.loop()
    now = time.time()
    if now - last_telemetry_log > 10:   
        last_telemetry_log = now
    
    # ---- RETURN MODE FIRST ----
    if PENDING_INSTR and status in ("Object Picked", "Waiting_Return_Path") and not IN_MOTION:
        instr = PENDING_INSTR
        PENDING_INSTR = None
        _thread.start_new_thread(execute_instructions, (instr,))

    # ---- APPROACH MODE ----
    elif PENDING_INSTR and OBJECT_DETECTED and not IN_MOTION:
        instr = PENDING_INSTR
        PENDING_INSTR = None
        OBJECT_DETECTED = False
        _thread.start_new_thread(execute_instructions, (instr,))
    
    battery = cyberpi.get_battery()

    data = {
        "bot_ID": BOT_ID,
        "battery": battery,
        "x": round(pose.x,2),
        "y": round(pose.y,2),
        "Orientation": pose.ori if pose.ori else "unknown",
        "status": status
    }
    mqtt.publish(TOPIC_DATA, json.dumps(data))
     
    with screen_lock:
        cyberpi.display.clear()
        cyberpi.display.show_label("BAT:" + str(battery) +",STS:" + status +"\n(x,y,θ)" + str(round(pose.x,1)) + "," + str(round(pose.y,1)) + "," + str(pose.ori) ,12, 0, 0)

    time.sleep(0.01)