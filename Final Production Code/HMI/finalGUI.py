# Author: Manoj Ananda
# Description: Streamlit dashboard for monitoring and controlling a swarm of mBots via MQTT

import streamlit as st
import paho.mqtt.client as mqtt
import json
import plotly.graph_objects as go
from streamlit_autorefresh import st_autorefresh
import queue
import time
import numpy as np
import logging
import os
from finalPathPlanning import astar_to_instructions
from dataclasses import dataclass
from typing import Dict, Tuple, Optional, List
from collections import deque
import psutil
from uuid import uuid4
import csv
import colorsys

#For performance tracking
class PerfTracker:
    def __init__(self, window=120):
        self.window = window
        self.ui_dt = deque(maxlen=window)
        self.proc_ms = deque(maxlen=window)
        self.plot_ms = deque(maxlen=window)
        self.msg_in = 0
        self.msg_in_last = 0
        self.msg_proc_last = 0
        self.msg_proc = 0
        self.q_max = 0
        self.last_ui_ts = None
        self.last_rate_ts = time.time()
        self.in_rate = 0.0
        self.proc_rate = 0.0
        self.rtt_ms = deque(maxlen=window)
        self.one_way_ms = deque(maxlen=window)
        self.proc_delay_ms = deque(maxlen=window)
        self.last_rtt_ms = None
        self.last_one_way_ms = None
        self.last_proc_delay_ms = None

    def tick_ui(self):
        now = time.time()
        if self.last_ui_ts is not None:
            self.ui_dt.append(now - self.last_ui_ts)
        self.last_ui_ts = now

    def mark_queue(self, qsize):
        if qsize > self.q_max:
            self.q_max = qsize

    def mark_proc_ms(self, ms):
        self.proc_ms.append(ms)

    def mark_plot_ms(self, ms):
        self.plot_ms.append(ms)

    def _log_latency_to_csv(self, one_way, proc_delay, rtt):
    
        os.makedirs("logs", exist_ok=True)
        file_exists = os.path.isfile("logs/latency_metrics.csv")

        with open("logs/latency_metrics.csv", "a", newline="") as f:
            writer = csv.writer(f)

            if not file_exists:
                writer.writerow([
                    "timestamp",
                    "one_way_ms",
                    "processing_delay_ms",
                    "rtt_ms"
                ])

            writer.writerow([
                int(time.time() * 1000),
                one_way,
                proc_delay,
                rtt
            ])

    def mark_latency(self, one_way: float, proc_delay: float, rtt: float):
        self.last_one_way_ms = one_way
        self.last_proc_delay_ms = proc_delay
        self.last_rtt_ms = rtt

        self.one_way_ms.append(one_way)
        self.proc_delay_ms.append(proc_delay)
        self.rtt_ms.append(rtt)

        self._log_latency_to_csv(one_way, proc_delay, rtt)

    def inc_in(self, n=1):
        self.msg_in += n

    def inc_proc(self, n=1):
        self.msg_proc += n

    def update_rates(self):
        now = time.time()
        dt = now - self.last_rate_ts
        if dt < 1.0:
            return
        self.in_rate = (self.msg_in - self.msg_in_last) / dt
        self.proc_rate = (self.msg_proc - self.msg_proc_last) / dt
        self.msg_in_last = self.msg_in
        self.msg_proc_last = self.msg_proc
        self.last_rate_ts = now

    def avg(self, dq):
        return (sum(dq) / len(dq)) if dq else 0.0

@dataclass(frozen=True)
class Config:
    BROKERS = [
        ("broker.hivemq.com", 1883),
        ("test.mosquitto.org", 1883),
    ]

    NUM_BOTS: int = 6
    BOT_TIMEOUT: int = 7
    REFRESH_MS: int = 1000
    GRID_PAD_CM: int = 20
    USE_PREDEFINED_GRID: bool = False # Change to use pre-defined Occupancy grid
    ROBOT_SIZE_CM: int = 22
    GRID_RES_CM: int = 1
    ROBOT_RADIUS_CELLS: int = ROBOT_SIZE_CM // 2

    COMMAND_TOPIC: str = "swarm/mbot/command"

    BALL_COLORS = ["Green", "Red", "Orange", "All"]

    OBJ_MIN_SEPARATION_CM = 5.0   
    OBJ_REARM_ON_STATUS = {"Searching", "Online", "Idle"}  
    OBJ_SPAM_COOLDOWN_S = 1.5      

    WALL_COOLDOWN: float = 3.0

    LOG_DIR: str = "logs"
    LOG_GUI_FILE: str = "gui.log"

#To give bots color
def _hex_to_rgb(hex_color: str) -> tuple[int, int, int]:
    h = hex_color.lstrip("#")
    return int(h[0:2], 16), int(h[2:4], 16), int(h[4:6], 16)

def _rgb_to_hex(r: int, g: int, b: int) -> str:
    return f"#{r:02x}{g:02x}{b:02x}"

def _blend_with_white(hex_color: str, amount: float = 0.65) -> str:
    r, g, b = _hex_to_rgb(hex_color)
    r2 = int(r + (255 - r) * amount)
    g2 = int(g + (255 - g) * amount)
    b2 = int(b + (255 - b) * amount)
    return _rgb_to_hex(r2, g2, b2)

def _hsv_color(i: int, n: int) -> str:
    hue = (i * 0.61803398875) % 1.0
    sat = 0.78
    val = 0.95
    r, g, b = colorsys.hsv_to_rgb(hue, sat, val)
    return _rgb_to_hex(int(r * 255), int(g * 255), int(b * 255))

def generate_bot_colors(num_bots: int) -> dict[str, tuple[str, str]]:
    base_primary = [
        "#ff4d4d",  # BOT_01
        "#4da6ff",  # BOT_02
        "#33cc33",  # BOT_03
        "#ffcc00",  # BOT_04
        "#cc66ff",  # BOT_05
        "#ff6600",  # BOT_06
    ]

    colors: dict[str, tuple[str, str]] = {}
    for i in range(1, num_bots + 1):
        bot_id = f"BOT_{i:02d}"

        if i <= len(base_primary):
            primary = base_primary[i - 1]
        else:
            primary = _hsv_color(i - 1, num_bots)

        path = _blend_with_white(primary, amount=0.68)
        colors[bot_id] = (primary, path)

    return colors

CFG = Config()

ALPHA_BATTERY = 0.25     
BETA_DISTANCE = 0.75     
D_MAX_CM = 198.0        
MIN_BATTERY = 20
DIR_TO_DEG = {
    "east": 270,
    "north": 0,
    "west": 90,
    "south": 180
} 

TOPICS = (
    [f"swarm/mbot{i}/data" for i in range(1, CFG.NUM_BOTS + 1)]
    + [f"swarm/mbot{i}/obstacle" for i in range(1, CFG.NUM_BOTS + 1)]
)
LOG_TOPICS = [f"swarm/mbot{i}/log" for i in range(1, CFG.NUM_BOTS + 1)]

BOT_COLORS = generate_bot_colors(CFG.NUM_BOTS)

def get_bot_colors(bot_id: str) -> tuple[str, str]:
    # fallback if a bot_id appears that isn't in dict for some reason
    return BOT_COLORS.get(bot_id, ("#888888", "#cfcfcf"))

GRIPPER_BOTS = {"BOT_01", "BOT_02"}
HOME_POS = {
    "BOT_01": (-20.0, 110.0),
    "BOT_02": (60.0, 0.0)
}

def get_resource_usage():
    p = psutil.Process(os.getpid())
    mem_mb = p.memory_info().rss / (1024*1024)
    return mem_mb

def setup_loggers(num_bots: int) -> Tuple[logging.Logger, Dict[str, logging.Logger]]:
    os.makedirs(CFG.LOG_DIR, exist_ok=True)

    fmt = logging.Formatter(
        "%(asctime)s | %(levelname)s | %(name)s | %(message)s",
        datefmt="%Y-%m-%d %H:%M:%S",
    )

    def make_logger(name: str, filepath: str) -> logging.Logger:
        logger = logging.getLogger(name)
        logger.setLevel(logging.INFO)
        logger.propagate = False  

        if not any(
            isinstance(h, logging.FileHandler) and h.baseFilename == os.path.abspath(filepath)
            for h in logger.handlers
        ):
            fh = logging.FileHandler(os.path.abspath(filepath))
            fh.setLevel(logging.INFO)
            fh.setFormatter(fmt)
            logger.addHandler(fh)

        return logger

    gui_path = os.path.join(CFG.LOG_DIR, CFG.LOG_GUI_FILE)
    gui_logger = make_logger("GUI", gui_path)

    bot_loggers: Dict[str, logging.Logger] = {}
    for i in range(1, num_bots + 1):
        bot_id = f"BOT_{i:02d}"
        bot_path = os.path.join(CFG.LOG_DIR, f"mbot_{i:02d}.log")
        bot_loggers[bot_id] = make_logger(f"MBOT_{i:02d}", bot_path)
    return gui_logger, bot_loggers

GUI_LOGGER, BOT_LOGGERS = setup_loggers(CFG.NUM_BOTS)

class OccupancyGrid:
    UNKNOWN = np.int8(-1)
    FREE = np.int8(1)
    OBSTACLE = np.int8(0)

    def __init__(self, arena_size_cm: int, pad_cm: int):
        self.arena_size = int(arena_size_cm)      
        self.pad = int(pad_cm)                    
        self.size = self.arena_size + 2 * self.pad

        self.grid = np.full((self.size, self.size), self.UNKNOWN, dtype=np.int8)
        self._init_grey_area_free()

    def _init_grey_area_free(self) -> None:
        arena_min = self.pad
        arena_max = self.pad + self.arena_size

        self.grid[0:arena_min, :] = self.FREE
        self.grid[arena_max:self.size, :] = self.FREE
        self.grid[arena_min:arena_max, 0:arena_min] = self.FREE
        self.grid[arena_min:arena_max, arena_max:self.size] = self.FREE

    def world_to_grid(self, x_cm: float, y_cm: float) -> Tuple[int, int]:
        gx = int(round(x_cm + self.pad))
        gy = int(round(y_cm + self.pad))

        gx = int(min(max(gx, 0), self.size - 1))
        gy = int(min(max(gy, 0), self.size - 1))
        return gx, gy

    def mark_free(self, x_cm: float, y_cm: float) -> None:
        gx, gy = self.world_to_grid(x_cm, y_cm)
        self.grid[gy, gx] = self.FREE

    def mark_obstacle(self, x_cm: float, y_cm: float) -> None:
        gx, gy = self.world_to_grid(x_cm, y_cm)

        r = CFG.ROBOT_RADIUS_CELLS

        for dx in range(-r, r + 1):
            for dy in range(-r, r + 1):

                nx = gx + dx
                ny = gy + dy

                if 0 <= nx < self.size and 0 <= ny < self.size:
                    self.grid[ny, nx] = self.OBSTACLE

    def _mark_free_grid_cell(self, gx: int, gy: int) -> None:

        r = CFG.ROBOT_RADIUS_CELLS

        for dx in range(-r, r + 1):
            for dy in range(-r, r + 1):

                nx = gx + dx
                ny = gy + dy

                if 0 <= nx < self.size and 0 <= ny < self.size:

                    if self.grid[ny, nx] != self.OBSTACLE:
                        self.grid[ny, nx] = self.FREE

    def mark_free_line_grid(self, g0: Tuple[int, int], g1: Tuple[int, int]) -> None:
        x0, y0 = g0
        x1, y1 = g1

        if x0 == x1:
            y_start, y_end = sorted((y0, y1))
            for gy in range(y_start, y_end + 1):
                self._mark_free_grid_cell(x0, gy)

        elif y0 == y1:
            x_start, x_end = sorted((x0, x1))
            for gx in range(x_start, x_end + 1):
                self._mark_free_grid_cell(gx, y0)

        else:
            # if both axes change unexpectedly, connect with simple interpolation
            steps = max(abs(x1 - x0), abs(y1 - y0))
            for i in range(steps + 1):
                gx = int(round(x0 + (x1 - x0) * i / steps))
                gy = int(round(y0 + (y1 - y0) * i / steps))
                self._mark_free_grid_cell(gx, gy)

    def mark_free_path(
        self,
        prev_x_cm: float,
        prev_y_cm: float,
        curr_x_cm: float,
        curr_y_cm: float,
        prev_orientation: str = "north"
    ) -> None:
        g0 = self.world_to_grid(prev_x_cm, prev_y_cm)
        g1 = self.world_to_grid(curr_x_cm, curr_y_cm)

        x0, y0 = g0
        x1, y1 = g1

        if (x0, y0) == (x1, y1):
            self._mark_free_grid_cell(x0, y0)
            return

        if x0 == x1 or y0 == y1:
            self.mark_free_line_grid(g0, g1)
            return

        ori = str(prev_orientation).lower()

        if ori in ("north", "south"):
            corner = (x0, y1)
        else:
            corner = (x1, y0)

        self.mark_free_line_grid(g0, corner)
        self.mark_free_line_grid(corner, g1)

    def coverage_percent(self) -> float:
        arena_min = self.pad
        arena_max = self.pad + self.arena_size

        arena = self.grid[arena_min:arena_max, arena_min:arena_max]
        known = int(np.count_nonzero(arena == self.FREE))
        total = arena.size

        return (known / total) * 100.0 if total > 0 else 0.0
    
def build_predefined_grid(arena_size_cm: int, pad_cm: int) -> OccupancyGrid:
    grid_obj = OccupancyGrid(arena_size_cm=arena_size_cm, pad_cm=pad_cm)
    grid_obj.grid[:, :] = OccupancyGrid.FREE
    return grid_obj

class VirtualWallController:
    def __init__(self, arena_max_cm: int, margin_cm: int, cooldown_s: float):
        self.arena_max = arena_max_cm
        self.margin = margin_cm
        self.cooldown = cooldown_s
        self.last_cmd_time: Dict[str, float] = {}

    def detect_wall(self, x_cm: float, y_cm: float) -> Optional[str]:
        near_left = x_cm <= self.margin
        near_right = x_cm >= (self.arena_max - self.margin)
        near_bottom = y_cm <= self.margin
        near_top = y_cm >= (self.arena_max - self.margin)

        walls_hit = sum([near_left, near_right, near_bottom, near_top])

        if walls_hit >= 2:
            return "corner"
        if near_left:
            return "left"
        if near_right:
            return "right"
        if near_bottom:
            return "bottom"
        if near_top:
            return "top"
        return None

    def should_send(self, bot_id: str, now_ts: float) -> bool:
        last = self.last_cmd_time.get(bot_id, 0.0)
        return (now_ts - last) >= self.cooldown

    def mark_sent(self, bot_id: str, now_ts: float) -> None:
        self.last_cmd_time[bot_id] = now_ts

class MQTTManager:
    def __init__(self, brokers: list, topics: list, mqtt_queue: queue.Queue, gui_logger: logging.Logger, bot_loggers: Dict[str, logging.Logger], perf: PerfTracker):
        self.brokers = brokers
        self.topics = topics
        self.q = mqtt_queue
        self.perf = perf
        self.gui_logger = gui_logger
        self.bot_loggers = bot_loggers
        self.client: Optional[mqtt.Client] = None
        self.active_broker: Optional[str] = None
        self.pending_cmd: Dict[str, float] = {}

    def _on_connect(self, client, userdata, flags, rc):
        if rc == 0:
            self.gui_logger.info("MQTT Connected successfully")
            for t in self.topics + LOG_TOPICS:
                client.subscribe(t)
        else:
            self.gui_logger.error(f"MQTT Connection failed | rc={rc}")
        print("MQTT Connected" if rc == 0 else f"Connection Failed: {rc}")

    def _on_disconnect(self, client, userdata, rc):
        if rc == 0:
            self.gui_logger.info("MQTT disconnected cleanly.")
            return

        self.gui_logger.warning(f"Unexpected disconnect rc={rc}. Trying reconnect to {self.active_broker}")
        try:
            client.reconnect()
            self.gui_logger.info("MQTT reconnect successful.")
        except Exception as e:
            self.gui_logger.error(f"Reconnect failed: {e}")

    def _on_message(self, client, userdata, msg):
        try:
            payload = msg.payload.decode()
            topic = msg.topic

            if topic.endswith("/log"):
                log = json.loads(payload)
                bid = int(log.get("bot_ID", 0))
                bot_id = f"BOT_{bid:02d}" if bid > 0 else "BOT_00"

                logger = self.bot_loggers.get(bot_id, self.gui_logger)

                logger.info(
                    f"[{bot_id}] "
                    f"{log.get('level')} | "
                    f"{log.get('message')} | "
                    f"({log.get('x')},{log.get('y')}) | "
                    f"{log.get('status')}"
                )
                return

            self.gui_logger.info(f"Received | Topic: {topic} | Payload: {payload}")
            data = json.loads(payload)
            if isinstance(data, dict) and data.get("type") == "ack":
                cmd_id = data.get("cmd_id")

                if cmd_id and cmd_id in self.pending_cmd:
                    ts_send_ms = self.pending_cmd.pop(cmd_id)

                    proc_delay = data.get("proc_delay_ms")

                    t_gui_rx = int(time.time() * 1000)
                    rtt = t_gui_rx - ts_send_ms

                    if proc_delay is not None:
                        one_way = rtt / 2.0
                        self.perf.mark_latency(
                            float(one_way),
                            float(proc_delay),
                            float(rtt)
                        )
                return
            self.perf.inc_in(1)
            self.q.put(data)

        except Exception as e:
            self.gui_logger.error(f"ERROR parsing message | Topic: {msg.topic} | err={e}")

    def start(self) -> mqtt.Client:

        for idx in range(len(self.brokers)):
            host, port = self.brokers[idx]

            try:
                client = mqtt.Client(f"dashboard_client_{os.getpid()}")
                client.on_connect = self._on_connect
                client.on_message = self._on_message
                client.on_disconnect = self._on_disconnect
                client.connect(host, port, 60)
                client.loop_start()

                self.client = client
                self.active_broker = f"{host}:{port}"

                self.gui_logger.info(f"Connected to {self.active_broker}")
                return client
            
            except Exception as e:
                self.gui_logger.error(f"Connection failed: {host}:{port} | {e}")

        raise Exception("All brokers unavailable")

    def publish(self, topic: str, payload: dict, *, track_rtt: bool = False) -> None:
        if not self.client:
            return
        
        if track_rtt:
            now_ms = int(time.time() * 1000)
            for cid, tms in list(self.pending_cmd.items()):
                if now_ms - tms > 10000:
                    self.pending_cmd.pop(cid, None)

            cmd_id = payload.get("cmd_id") or uuid4().hex[:10]
            ts_send_ms = int(time.time() * 1000)
            payload["cmd_id"] = cmd_id
            payload["ts_send_ms"] = ts_send_ms
            self.pending_cmd[cmd_id] = ts_send_ms
        
        self.client.publish(topic, json.dumps(payload))
        self.gui_logger.info(f"Sent | Topic: {topic} | Payload: {json.dumps(payload)}")

class SwarmState:
    def __init__(self, num_bots: int):
        self.num_bots = num_bots

        self.bots: Dict[str, dict] = {
            f"BOT_{i:02d}": {
                "status": "Offline",
                "last_status": None,
                "battery_level": 0,
                "coordinateX": 0.0,  
                "coordinateY": 0.0,
                "Orientation": "north",  
                "last_update": 0.0,
                "path": [],
                "has_pose": False,
            }
            for i in range(1, num_bots + 1)
        }

        self.obj_gate = {
            f"BOT_{i:02d}": {
                "armed": True,                 
                "last_obj_cm": None,           
                "last_accept_ts": 0.0,         
            }
            for i in range(1, num_bots + 1)
        }

        self.active_objects: Dict[str, Tuple[float, float]] = {}  
        self.drop_latched: Dict[str, bool] = {} 
        self.home_sent_latched: Dict[str, bool] = {}
        self.gripper_tasks: Dict[str, dict] = {} 
        self.objects_collected: int = 0

    def bots_online_count(self) -> int:
        return sum(1 for b in self.bots.values() if b["status"] != "Offline")

# THEME & CSS
def inject_common_css():
    st.set_page_config(page_title="Swarm Robotics Dashboard", layout="wide")
    st.markdown(
        """
        <style>
            .block-container { padding-top: 0rem; padding-bottom: 0rem; }

            .robot-card {
                padding: 13.5px;
                margin: 6px;
                border-radius: 12px;
                transition: 0.3s;
            }
            .robot-card:hover { transform: translateX(6px); }

            div.stButton > button {
                padding: 12px;
                border-radius: 10px;
                transition: 0.2s;
                margin-top: 5.5px;
                font-weight: 600;
            }
            div.stButton > button:hover { transform: scale(1.05); }

            header {visibility: hidden;}
            footer {visibility: hidden;}
        </style>
        """,
        unsafe_allow_html=True,
    )


def inject_theme_css(theme: str):
    if theme == "dark":
        st.markdown(
            """
            <style>
                h3, h1 { color: #00f5d4 !important; }

                div[data-baseweb="select"] > div {
                    border-color: transparent !important;
                    box-shadow: none !important;
                    outline: none !important;
                }

                .robot-card {
                    background: #ffffff0f;
                    border-left: 4px solid #00bbf9;
                }
                .robot-card:hover { background: #1d5c63; }

                div.stButton > button:hover { background: #1d5c63; }
            </style>
            """,
            unsafe_allow_html=True,
        )
    else:
        st.markdown(
            """
            <style>
                .stApp { background-color: #e1f1fd; }
                h3, h1 { color: #4663ac !important; }
                body, p, label, div { color: #1E293B !important; }

                .robot-card {
                    background: #c1d8f0;
                    border-left: 4px solid #0000ff;
                }
                .robot-card:hover { background: #91c0f2; }

                div[data-baseweb="select"] > div {
                    background-color: #c1d8f0 !important;
                    color: #1E293B !important;
                    border: none !important;
                    box-shadow: none !important;
                }

                div[data-baseweb="select"] input {
                    color: #000000 !important;
                    background-color: transparent !important;
                }

                div[data-baseweb="select"] svg {
                    fill: #000000 !important;
                    color: #000000 !important;
                }

                ul[role="listbox"] {
                    background-color: #ffffff !important;
                }

                li[role="option"] {
                    background-color: #ffffff !important;
                    color: #000000 !important;
                }

                li[role="option"]:hover { background-color: #e1f1fd !important; }

                li[aria-selected="true"] {
                    background-color: #c1d8f0 !important;
                    color: #000000 !important;
                }

                div[data-baseweb="popover"] div {
                    color: #000000 !important;
                }

                div.stButton > button { background-color: #c1d8f0 !important; }
                div.stButton > button:hover { background-color: #91c0f2 !important; }
            </style>
            """,
            unsafe_allow_html=True,
        )

class UIRenderer:
    def __init__(self, swarm: SwarmState, theme: str):
        self.swarm = swarm
        self.theme = theme

    def render(self):
        col_map, col_status = st.columns([2, 1], gap="medium")

        with col_map:
            st.subheader("🗺️ LIVE BOT MAP")
            t0 = time.perf_counter()
            fig = self.build_map_figure()
            st.session_state.perf.mark_plot_ms((time.perf_counter() - t0) * 1000.0)
            st.plotly_chart(fig, width="stretch")
            st.caption("Scale: 1 unit = 1 cm")

        with col_status:
            st.subheader("🤖 ROBOT STATUS")
            self.render_status_cards()

    def build_map_figure(self) -> go.Figure:
        xs, ys, labels = [], [], []
        for bot_id, data in self.swarm.bots.items():
            if data["status"] != "Offline":
                xs.append(data["coordinateX"])  
                ys.append(data["coordinateY"])  
                labels.append(bot_id)

        fig = go.Figure()
        ORI_TO_DEG = {
            "east": 90,
            "north": 0,
            "west": 270,
            "south": 180
        }

        # paths
        for bot_id, bot_data in self.swarm.bots.items():
            if bot_data["status"] == "Offline":
                continue
            if len(bot_data["path"]) >= 2:
                xs_path = [p[0] for p in bot_data["path"]]
                ys_path = [p[1] for p in bot_data["path"]]
                _, path_color = get_bot_colors(bot_id)
                fig.add_trace(
                    go.Scatter(
                        x=xs_path,
                        y=ys_path,
                        mode="lines",
                        line=dict(width=2, color=path_color, dash="dot"),
                        opacity=0.7,
                        showlegend=False,
                    )
                )

        prev1_xs, prev1_ys, prev1_angle, prev1_colors = [], [], [], []
        prev2_xs, prev2_ys, prev2_angle, prev2_colors = [], [], [], []

        for bot_id, bot_data in self.swarm.bots.items():
            if bot_data["status"] == "Offline":
                continue

            path = bot_data["path"]

            if len(path) >= 2:
                x1, y1, ori1 = path[-2]
                prev1_xs.append(x1)
                prev1_ys.append(y1)
                prev1_angle.append(ORI_TO_DEG.get(ori1,0))
                prev1_colors.append(get_bot_colors(bot_id)[0])

            if len(path) >= 3:
                x2, y2, ori2 = path[-3]
                prev2_xs.append(x2)
                prev2_ys.append(y2)
                prev2_angle.append(ORI_TO_DEG.get(ori2,0))
                prev2_colors.append(get_bot_colors(bot_id)[0])

        if prev2_xs:
            fig.add_trace(
                go.Scatter(
                    x=prev2_xs,
                    y=prev2_ys,
                    mode="markers",
                    marker=dict(size=10, color=prev2_colors, symbol="triangle-up", angle=prev2_angle, line=dict(width=1, color="white")),
                    opacity=0.35,
                    showlegend=False,
                )
            )

        if prev1_xs:
            fig.add_trace(
                go.Scatter(
                    x=prev1_xs,
                    y=prev1_ys,
                    mode="markers",
                    marker=dict(size=15, color=prev1_colors, symbol="triangle-up", angle=prev1_angle, line=dict(width=1, color="white")),
                    opacity=0.5,
                    showlegend=False,
                )
            )

        # grid
        map_max = int(st.session_state.map_size_cm)
        PAD = 20
        axis_min = -PAD
        axis_max = map_max + PAD
        grid_color = "#2f6f8f" if self.theme == "light" else "#2a9d8f"
        bg_map = "#1d5c63" if self.theme == "dark" else "#91c0f2"
        axis_text_color = "#1E293B" if self.theme == "light" else "#ffffff"
        grey_fill = "rgba(0,0,0,0.12)" if self.theme == "light" else "rgba(255,255,255,0.10)"

        fig.add_shape(
            type="rect",
            x0=axis_min, x1=axis_max,
            y0=axis_min, y1=axis_max,
            fillcolor=grey_fill,
            line=dict(width=0),
            layer="below",
        )

        fig.add_shape(
            type="rect",
            x0=0, x1=map_max,
            y0=0, y1=map_max,
            fillcolor=bg_map,
            line=dict(width=0),
            layer="below",
        )
        step = max(1, map_max // 10)
        start = (axis_min // step) * step
        end = (axis_max // step) * step

        for v in range(start, end + step, step):
            fig.add_shape(
                type="line",
                x0=axis_min, y0=v,
                x1=axis_max, y1=v,
                line=dict(color=grid_color, width=1),
            )
            fig.add_shape(
                type="line",
                x0=v, y0=axis_min,
                x1=v, y1=axis_max,
                line=dict(color=grid_color, width=1),
            )

        # bots
        for bot_id, data in self.swarm.bots.items():
            if data["status"] == "Offline":
                continue

            x = data["coordinateX"]
            y = data["coordinateY"]

            Orientation = data.get("Orientation", "north")
            angle = ORI_TO_DEG.get(Orientation, 0)

            color, _ = get_bot_colors(bot_id)

            fig.add_trace(
                go.Scatter(
                    x=[x],
                    y=[y],
                    mode="markers+text",
                    text=[bot_id],
                    textposition="top center",
                    marker=dict(
                        size=22,
                        color=color,
                        symbol="triangle-up",
                        angle=angle,
                        line=dict(width=2, color="white"),
                    ),
                    showlegend=False,
                )
            )

        # obstacles
        if st.session_state.raw_obstacles:

            xs = [o[0] for o in st.session_state.raw_obstacles]
            ys = [o[1] for o in st.session_state.raw_obstacles]

            fig.add_trace(
                go.Scatter(
                    x=xs,
                    y=ys,
                    mode="markers",
                    marker=dict(size=12, color="black"),
                    name="Obstacles",
                )
            )

        # active objects
        if self.swarm.active_objects:
            ox, oy = [], []
            for pos in self.swarm.active_objects.values():
                ox.append(pos[0])
                oy.append(pos[1])
            fig.add_trace(
                go.Scatter(
                    x=ox,
                    y=oy,
                    mode="markers",
                    marker=dict(symbol="star", size=18, color="gold", line=dict(color="black", width=1)),
                    showlegend=False,
                )
            )

        fig.update_layout(
            xaxis=dict(range=[axis_min, axis_max], tickfont=dict(color=axis_text_color, size=12), showgrid=False, zeroline=False),
            yaxis=dict(range=[axis_min, axis_max], tickfont=dict(color=axis_text_color, size=12), showgrid=False, zeroline=False),
            plot_bgcolor=bg_map,
            paper_bgcolor=bg_map,
            width=500,
            height=400,
            margin=dict(l=5, r=15, t=10, b=0),
            showlegend=False,
        )
        return fig

    def render_status_cards(self):
        for bot_id, data in self.swarm.bots.items():
            battery = data["battery_level"]
            status = data["status"]

            if self.theme == "dark":
                battery_color = "lime" if battery > 50 else "orange" if battery > 20 else "red"
            else:
                battery_color = "#1E7F3F" if battery > 50 else "#B26A00" if battery > 20 else "#B00020"

            DARK_STATUS_COLORS = {
                "Online": "lightgreen",
                "Offline": "red",
                "Searching": "yellow",
                "Others": "deepskyblue",
            }

            LIGHT_STATUS_COLORS = {
                "Online": "#1E7F3F",
                "Offline": "#B00020",
                "Searching": "#B26A00",
                "Others": "#005BBB",
            }

            if self.theme == "dark":
                status_color = DARK_STATUS_COLORS.get(status, "white")
            else:
                status_color = LIGHT_STATUS_COLORS.get(status, "#1E293B")

            info_col, btn_col = st.columns([3.25, 0.75])

            with info_col:
                st.markdown(
                    f"""
                    <div class="robot-card">
                        <b style='margin-right:7.5%'>{bot_id}</b>
                        Status: <span style='color:{status_color}; margin-right:7.5%'>{status}</span>
                        Battery: <span style='color:{battery_color};'>{battery}%</span>
                    </div>
                    """,
                    unsafe_allow_html=True,
                )

            with btn_col:
                is_paused = st.session_state.get(f"{bot_id}_paused", False)
                button_symbol = "▶" if is_paused else "⏸"
                if st.button(button_symbol, key=f"toggle_{bot_id}", disabled=(status == "Offline")):
                    st.session_state[f"{bot_id}_paused"] = not is_paused

# Session Initialization
def init_session():
    if "theme" not in st.session_state:
        st.session_state.theme = "dark"

    if "perf" not in st.session_state:
        st.session_state.perf = PerfTracker(window=120)

    if "dev_mode" not in st.session_state:
        st.session_state.dev_mode = False

    if "mqtt_queue" not in st.session_state:
        st.session_state.mqtt_queue = queue.Queue()

    if "mqtt_ready" not in st.session_state:
        st.session_state.mqtt_ready = False

    if "system_started" not in st.session_state:
        st.session_state.system_started = False

    if "show_settings" not in st.session_state:
        st.session_state.show_settings = False

    if "virtual_walls_enabled" not in st.session_state:
        st.session_state.virtual_walls_enabled = False

    if "selected_ball_color" not in st.session_state:
        st.session_state.selected_ball_color = "Green"

    if "map_size_cm" not in st.session_state:
        st.session_state.map_size_cm = 100

    if "dropzone_x_cm" not in st.session_state:
        st.session_state.dropzone_x_cm = 0

    if "dropzone_y_cm" not in st.session_state:
        st.session_state.dropzone_y_cm = 0

    if "swarm" not in st.session_state:
        st.session_state.swarm = SwarmState(CFG.NUM_BOTS)

    if "grid" not in st.session_state:
        if CFG.USE_PREDEFINED_GRID:
            st.session_state.grid = build_predefined_grid(
                arena_size_cm=int(st.session_state.map_size_cm),
                pad_cm=CFG.GRID_PAD_CM
            )
        else:
            st.session_state.grid = OccupancyGrid(
                arena_size_cm=int(st.session_state.map_size_cm),
                pad_cm=CFG.GRID_PAD_CM
            )

    if "raw_obstacles" not in st.session_state:
        st.session_state.raw_obstacles = []

    if "walls" not in st.session_state:
        st.session_state.walls = VirtualWallController(
            arena_max_cm=st.session_state.map_size_cm,
            margin_cm=20,
            cooldown_s=CFG.WALL_COOLDOWN
        )

    if "mqtt_mgr" not in st.session_state:
        st.session_state.mqtt_mgr = None

    if "mqtt_client" not in st.session_state:
        st.session_state.mqtt_client = None

# process telemetry
def bot_topic(bot_id: str) -> str:
    return f"swarm/mbot{int(bot_id[-2:])}/command"


def apply_pause_play_commands(mqtt_mgr: MQTTManager, swarm: SwarmState):
    if "last_pause_state" not in st.session_state:
        st.session_state.last_pause_state = {}

    for bot_id, bot in swarm.bots.items():
        current = st.session_state.get(f"{bot_id}_paused", False)
        prev = st.session_state.last_pause_state.get(bot_id, None)
        if prev is None:
            st.session_state.last_pause_state[bot_id] = current
            continue

        if current != prev:
            cmd = "pause" if current else "play"
            mqtt_mgr.publish(bot_topic(bot_id), {"command": cmd})
            st.session_state.last_pause_state[bot_id] = current


def handle_virtual_walls(mqtt_mgr: MQTTManager, walls: VirtualWallController, bot_id: str, x_cm: float, y_cm: float):
    now_ts = time.time()
    if not walls.should_send(bot_id, now_ts):
        return

    wall = walls.detect_wall(x_cm, y_cm)
    if not wall:
        return

    mqtt_mgr.publish(
        bot_topic(bot_id),
        {"command": "approaching_wall_warning", "wall": wall},
    )
    walls.mark_sent(bot_id, now_ts)

def sync_virtual_walls_with_map_size():
    if "walls" not in st.session_state or st.session_state.walls is None:
        return

    walls: VirtualWallController = st.session_state.walls
    walls.arena_max = int(st.session_state.map_size_cm)
    walls.margin = 20

def compute_score(battery: int, dist_cm: float) -> float:
    if not np.isfinite(dist_cm):
        return -1.0

    bn = max(0.0, min(battery / 100.0, 1.0))
    dn = max(0.0, min(dist_cm / D_MAX_CM, 1.0))
    cn = 1.0 - dn
    return (ALPHA_BATTERY * bn) + (BETA_DISTANCE * cn)


def extract_object_cm(data: dict) -> Optional[Tuple[float, float]]:
    if "object_x_cm" in data and "object_y_cm" in data:
        return float(data["object_x_cm"]), float(data["object_y_cm"])
    return None

def should_accept_new_object(swarm: SwarmState, bot_id: str, obj_cm: Tuple[float, float], status: str) -> bool:
    gate = swarm.obj_gate[bot_id]
    now = time.time()

    if status in CFG.OBJ_REARM_ON_STATUS:
        gate["armed"] = True
        return False

    if status != "object_detected":
        return False

    if (now - gate["last_accept_ts"]) < CFG.OBJ_SPAM_COOLDOWN_S:
        return False

    if not gate["armed"]:
        return False

    last = gate["last_obj_cm"]

    if last is not None:
        dx = obj_cm[0] - last[0]
        dy = obj_cm[1] - last[1]
        if (dx * dx + dy * dy) ** 0.5 < CFG.OBJ_MIN_SEPARATION_CM:
            return False

    gate["last_obj_cm"] = obj_cm
    gate["last_accept_ts"] = now
    gate["armed"] = False
    return True

def pick_best_gripper(
    swarm: SwarmState,
    grid: OccupancyGrid,
    object_cm: Tuple[float, float],
    *,
    start_heading_deg: int = 0
) -> Optional[Tuple[str, float, float, List[dict]]]:

    ox_cm, oy_cm = object_cm
    candidates = []

    for bot_id in GRIPPER_BOTS:   
        b = swarm.bots.get(bot_id)
        if not b:
            continue
        if b["status"] == "Offline":
            continue

        battery = int(b.get("battery_level", 0))
        if battery < MIN_BATTERY:
            continue

        bx_cm = float(b.get("coordinateX", 0.0))
        by_cm = float(b.get("coordinateY", 0.0))
        ori = str(b.get("Orientation","north")).lower()
        angle = DIR_TO_DEG.get(ori,0)

        dist_cm, instructions = astar_to_instructions(
            grid.grid,
            start_cm=(bx_cm, by_cm),
            goal_cm=(ox_cm, oy_cm),
            pad_cm=CFG.GRID_PAD_CM,
            start_heading_deg=angle
        )

        if (not np.isfinite(dist_cm)) or (not instructions):
            continue

        score = compute_score(battery, dist_cm)

        candidates.append((score, -dist_cm, battery, bot_id, dist_cm, instructions))

    if not candidates:
        return None

    candidates.sort(reverse=True)
    score, _negdist, _batt, best_id, best_dist, best_instr = candidates[0]
    return best_id, float(best_dist), float(score), best_instr


def send_gripper_instructions(
    mqtt_mgr: MQTTManager,
    bot_id: str,
    object_cm: Tuple[float, float],
    dist_cm: float,
    score: float,
    instructions: List[dict]
) -> None:

    ox_cm, oy_cm = object_cm
    mqtt_mgr.publish(
        bot_topic(bot_id),
        {
            "command": "execute_path",
            "target": {"x_cm": ox_cm, "y_cm": oy_cm},
            "distance_cm": dist_cm,
            "score": score,
            "instructions": instructions,
        }
    )

def send_dropzone_instructions(
    mqtt_mgr: MQTTManager,
    bot_id: str,
    drop_cm: Tuple[float, float],
    dist_cm: float,
    instructions: List[dict]
) -> None:
    dzx, dzy = drop_cm
    mqtt_mgr.publish(
        bot_topic(bot_id),
        {
            "command": "execute_path",
            "target": {"x_cm": dzx, "y_cm": dzy},
            "distance_cm": dist_cm,
            "instructions": instructions,
            "task": "dropzone"
        }
    )

def plan_and_send_dropzone(
    mqtt_mgr: MQTTManager,
    swarm: SwarmState,
    grid: OccupancyGrid,
    gripper_id: str,
) -> None:
    task = swarm.gripper_tasks.get(gripper_id)
    if not task:
        return

    if task.get("drop_sent", False):
        return

    dz = (float(st.session_state.dropzone_x_cm), float(st.session_state.dropzone_y_cm))

    b = swarm.bots.get(gripper_id)
    if not b:
        return
    start = (float(b.get("coordinateX", 0.0)), float(b.get("coordinateY", 0.0)))
    ori = str(b.get("Orientation","north")).lower()
    angle = DIR_TO_DEG.get(ori,0)

    dist_cm, instr = astar_to_instructions(
        grid.grid,
        start_cm=start,
        goal_cm=dz,
        pad_cm=CFG.GRID_PAD_CM,
        start_heading_deg=angle
    )

    if (not np.isfinite(dist_cm)) or (not instr):
        GUI_LOGGER.info(f"[DROP] No path for {gripper_id} to dropzone {dz}")
        return

    GUI_LOGGER.info(f"[DROP] Sending dropzone path to {gripper_id} | dz={dz} | dist={dist_cm:.1f}cm")
    send_dropzone_instructions(mqtt_mgr, gripper_id, dz, float(dist_cm), instr)

    task["drop_sent"] = True

def reset_gui_state():
    st.session_state.system_started = False
    st.session_state.show_settings = False

    swarm: SwarmState = st.session_state.swarm
    swarm.active_objects.clear()
    swarm.drop_latched.clear()
    swarm.objects_collected = 0

    for bot_id, b in swarm.bots.items():
        b["status"] = "Offline"
        b["last_status"] = None
        b["battery_level"] = 0
        b["coordinateX"] = 0.0
        b["coordinateY"] = 0.0
        b["last_update"] = 0.0
        b["has_pose"] = False
        b["path"].clear()

    if CFG.USE_PREDEFINED_GRID:
        st.session_state.grid = build_predefined_grid(
            arena_size_cm=int(st.session_state.map_size_cm),
            pad_cm=CFG.GRID_PAD_CM
        )
    else:
        st.session_state.grid = OccupancyGrid(
            arena_size_cm=int(st.session_state.map_size_cm),
            pad_cm=CFG.GRID_PAD_CM
        )

    if "raw_obstacles" in st.session_state:
        st.session_state.raw_obstacles.clear()

    if "walls" in st.session_state and st.session_state.walls:
        st.session_state.walls.last_cmd_time.clear()

    swarm.gripper_tasks.clear()
    
    for bot_id in swarm.bots.keys():
        st.session_state.pop(f"{bot_id}_paused", None)
    st.session_state.pop("last_pause_state", None)

    q = st.session_state.get("mqtt_queue", None)
    if q is not None:
        while not q.empty():
            try:
                q.get_nowait()
            except Exception:
                break

def process_mqtt_queue(mqtt_mgr: MQTTManager, swarm: SwarmState, grid: OccupancyGrid, walls: VirtualWallController):
    perf = st.session_state.perf
    t0 = time.perf_counter()
    processed = 0
    perf.mark_queue(st.session_state.mqtt_queue.qsize())
    now_ts = time.time()

    q: queue.Queue = st.session_state.mqtt_queue
    while not q.empty():
        data = q.get()

        if data.get("type") == "obstacle":

            ox = float(data.get("x", 0))
            oy = float(data.get("y", 0))

            st.session_state.raw_obstacles.append((ox, oy))

            #for path planning
            gx, gy = grid.world_to_grid(ox, oy)
            if grid.grid[gy, gx] != grid.OBSTACLE:
                grid.mark_obstacle(ox, oy)

            continue

        bid = int(data.get("bot_ID", 1))
        bot_id = f"BOT_{bid:02d}"

        battery = data.get("battery", 0)
        status = data.get("status", "Online")

        if bot_id not in swarm.bots:
            swarm.bots[bot_id] = {
                "status": "Offline",
                "last_status": None,
                "battery_level": 0,
                "coordinateX": 0.0,
                "coordinateY": 0.0,
                "Orientation": "north",
                "last_update": 0.0,
                "path": [],
                "has_pose": False,
            }
            swarm.obj_gate[bot_id] = {
                "armed": True,
                "last_obj_cm": None,
                "last_accept_ts": 0.0,
            }

            if bot_id not in BOT_COLORS:
                primary = _hsv_color(int(bot_id[-2:]) - 1, int(bot_id[-2:]))
                BOT_COLORS[bot_id] = (primary, _blend_with_white(primary, 0.68))

        bot = swarm.bots[bot_id]

        if "x" in data and "y" in data:
            bx = float(data["x"])
            by = float(data["y"])
        else:
            bx = bot["coordinateX"]
            by = bot["coordinateY"] 
        
        if "Orientation" in data:
            Orientation = str(data["Orientation"]).lower()
        else:
            Orientation = "north"

        prev_x = bot["coordinateX"]
        prev_y = bot["coordinateY"]
        prev_ori = bot.get("Orientation", "north")
        prev_update = bot["last_update"]
        had_pose = bot.get("has_pose", False)

        bot["battery_level"] = battery
        bot["status"] = status
        bot["coordinateX"] = bx
        bot["coordinateY"] = by
        bot["last_update"] = now_ts
        bot["Orientation"] = Orientation

        if "x" in data and "y" in data:
            if had_pose and (now_ts - prev_update) <= CFG.BOT_TIMEOUT:
                grid.mark_free_path(
                    prev_x_cm=prev_x,
                    prev_y_cm=prev_y,
                    curr_x_cm=bx,
                    curr_y_cm=by,
                    prev_orientation=prev_ori
                )
            else:
                grid.mark_free(bx, by)

            bot["has_pose"] = True

        bot["last_status"] = status
        obj_cm: Optional[Tuple[float, float]] = None

        if mqtt_mgr and bot_id in GRIPPER_BOTS and status == "Waiting_Return_Path":
            if not swarm.home_sent_latched.get(bot_id, False):
                home = HOME_POS.get(bot_id)
                if home is not None:
                    start = (bx, by)
                    angle = DIR_TO_DEG.get(str(Orientation).lower(), 0)

                    dist_cm, instr = astar_to_instructions(
                        grid.grid,
                        start_cm=start,
                        goal_cm=home,
                        pad_cm=CFG.GRID_PAD_CM,
                        start_heading_deg=angle
                    )

                    if np.isfinite(dist_cm) and instr:
                        GUI_LOGGER.info(f"[HOME] Queuing home path to {bot_id} | home={home} | dist={dist_cm:.1f}cm")
                        mqtt_mgr.publish(
                            bot_topic(bot_id),
                            {
                                "command": "execute_path",
                                "target": {"x_cm": home[0], "y_cm": home[1]},
                                "distance_cm": float(dist_cm),
                                "instructions": instr,
                                "task": "return_home"
                            }
                        )
                        swarm.home_sent_latched[bot_id] = True

        if bot_id == "BOT_02" and status == "Idle":
            swarm.home_sent_latched[bot_id] = False

        if mqtt_mgr and bot_id in GRIPPER_BOTS and status == "Object Picked":
            plan_and_send_dropzone(mqtt_mgr, swarm, grid, bot_id)

        if mqtt_mgr and bot_id in GRIPPER_BOTS and status == "object_dropped":
            task = swarm.gripper_tasks.get(bot_id)
            if task:
                obj_key = task.get("object_key")
                if obj_key and obj_key in swarm.active_objects:
                    del swarm.active_objects[obj_key]
                    swarm.objects_collected += 1
                    GUI_LOGGER.info(f"[DROP] Removed {obj_key} by {bot_id} | total={swarm.objects_collected}")

                swarm.gripper_tasks.pop(bot_id, None)

        if mqtt_mgr and status == "object_detected":
            obj_cm = extract_object_cm(data)
            #For debugging
            if obj_cm is not None:
                np.savetxt(
                    "grid_debug.csv",
                    grid.grid,
                    fmt="%d",
                    delimiter=","
                )

            if obj_cm is not None and should_accept_new_object(swarm, bot_id, obj_cm, status):
                obj_key = f"{bot_id}_{int(time.time()*1000)}"
                swarm.active_objects[obj_key] = obj_cm
                
                result = pick_best_gripper(
                    swarm=swarm,
                    grid=grid,
                    object_cm=obj_cm,
                    start_heading_deg=0
                )

                if result is None:
                    GUI_LOGGER.info(f"[PICK] No reachable gripper for object at {obj_cm}")
                else:
                    best_id, best_dist, best_score, best_instr = result
                    GUI_LOGGER.info(
                        f"[PICK] Object at {obj_cm} | selected={best_id} "
                        f"| dist_cm={best_dist:.1f} | score={best_score:.3f}"
                    )

                    send_gripper_instructions(
                        mqtt_mgr=mqtt_mgr,
                        bot_id=best_id,
                        object_cm=obj_cm,
                        dist_cm=best_dist,
                        score=best_score,
                        instructions=best_instr
                    )

                    swarm.gripper_tasks[best_id] = {
                        "object_cm": obj_cm,
                        "object_key": obj_key,
                        "assigned_ts": time.time(),
                        "drop_sent": False,
                    }

        if st.session_state.get("virtual_walls_enabled", False):
            handle_virtual_walls(mqtt_mgr, walls, bot_id, bx, by)

        processed += 1

        bot["path"].append((bx, by, Orientation))
        if len(bot["path"]) > 3:
            bot["path"].pop(0)

    dt_ms = (time.perf_counter() - t0) * 1000.0
    perf.mark_proc_ms(dt_ms)
    perf.inc_proc(processed)
    perf.update_rates()

    # timeout logic
    for bot_id, bot in swarm.bots.items():
        if now_ts - bot["last_update"] > CFG.BOT_TIMEOUT:
            if bot["status"] != "Paused":
                bot["status"] = "Offline"
                
def render_perf_panel():
    perf = st.session_state.perf
    ui_dt = perf.avg(perf.ui_dt)
    fps = (1.0 / ui_dt) if ui_dt > 1e-6 else 0.0
    mem_mb = get_resource_usage()

    st.subheader("⚡ Performance")
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("UI refresh (avg)", f"{ui_dt*1000:.0f} ms", help="Average time between Streamlit reruns")
    c2.metric("UI rate", f"{fps:.2f} Hz", help="UI refresh frequency (Hz). Higher = smoother")
    c3.metric("MQTT in", f"{perf.in_rate:.1f} msg/s", help="Incoming MQTT messages per second")
    c4.metric("Processed", f"{perf.proc_rate:.1f} msg/s", help="How many messages per second were consumed from the queue")

    c5, c6, c7, c8 = st.columns(4)
    c5.metric("Queue max", f"{perf.q_max}", help="Maximum MQTT queue size observed since start/reset")
    c6.metric("Proc time (avg)", f"{perf.avg(perf.proc_ms):.1f} ms", help="Average time spent processing queued messages per UI cycle")
    c7.metric("Plot time (avg)", f"{perf.avg(perf.plot_ms):.1f} ms", help="Average time to build the Plotly map figure")
    c8.metric("RAM", f"{mem_mb:.0f} MB", help="RAM used by this Streamlit process")

def render_comm_panel(mqtt_mgr: Optional[MQTTManager]):
    st.subheader("📡 Communication Metrics")

    active = "Not connected"
    if mqtt_mgr and getattr(mqtt_mgr, "active_broker", None):
        active = str(mqtt_mgr.active_broker)

    perf = st.session_state.perf

    mean_one_way = perf.avg(perf.one_way_ms)
    mean_proc = perf.avg(perf.proc_delay_ms)
    mean_rtt = perf.avg(perf.rtt_ms)

    c1, c2, c3, c4 = st.columns(4)

    c1.metric("Active broker", active, help="Broker currently used by the dashboard. If reconnect happens, this may change.")

    c2.metric(
        "Mean One-Way Latency",
        f"{mean_one_way:.1f} ms" if mean_one_way > 0 else "—",
        help="Average GUI → Bot transmission delay"
    )

    c3.metric(
        "Mean Processing Delay",
        f"{mean_proc:.1f} ms" if mean_proc > 0 else "—",
        help="Average time spent inside robot before ACK"
    )

    c4.metric(
        "Mean RTT",
        f"{mean_rtt:.1f} ms" if mean_rtt > 0 else "—",
        help="Average GUI → Bot → GUI round-trip time"
    ) 

# APP
def main():
    init_session()
    inject_common_css()
    inject_theme_css(st.session_state.theme)
    st.session_state.perf.tick_ui()

    if not st.session_state.mqtt_ready:
        try:
            mqtt_mgr = MQTTManager(CFG.BROKERS, TOPICS, st.session_state.mqtt_queue, GUI_LOGGER, BOT_LOGGERS, st.session_state.perf)
            client = mqtt_mgr.start()

            st.session_state.mqtt_mgr = mqtt_mgr
            st.session_state.mqtt_client = client
            st.session_state.mqtt_ready = True
        except Exception as e:
            st.error(f"MQTT connection failed: {e}")
            st.session_state.mqtt_ready = False

    if st.session_state.dev_mode:
        render_perf_panel()
        render_comm_panel(st.session_state.get("mqtt_mgr"))

    mqtt_mgr: Optional[MQTTManager] = st.session_state.mqtt_mgr
    swarm: SwarmState = st.session_state.swarm
    grid: OccupancyGrid = st.session_state.grid
    walls: VirtualWallController = st.session_state.walls
    sync_virtual_walls_with_map_size()

    # Auto refresh 
    if st.session_state.mqtt_ready:
        st_autorefresh(interval=CFG.REFRESH_MS, key="dashboard_refresh")

    # Header
    col_title, col_theme = st.columns([5, 0.5])
    with col_title:
        st.markdown("# SWARM ROBOTICS DASHBOARD")

    icon = "🔆" if st.session_state.theme == "dark" else "🌙"
    if col_theme.button(icon):
        st.session_state.theme = "light" if st.session_state.theme == "dark" else "dark"
        st.rerun()

    col_command, col_summary = st.columns([1, 1])

    # Command panel
    with col_command:
        st.subheader("🛠 SYSTEM COMMANDS")
        c1, c2, c3, c4 = st.columns(4)

        if c1.button("START") and mqtt_mgr:
            mqtt_mgr.publish(CFG.COMMAND_TOPIC, {"command": "start", "color": st.session_state.selected_ball_color.lower()}, track_rtt=True)
            st.session_state.system_started = True
            st.success("Start Sent")
        
        if c2.button("STOP") and mqtt_mgr:
            mqtt_mgr.publish(CFG.COMMAND_TOPIC, {"command": "stop"}, track_rtt=True)
            st.warning("Stop Sent")

        if c3.button("RESET") and mqtt_mgr:
            mqtt_mgr.publish(CFG.COMMAND_TOPIC, {"command": "reset"}, track_rtt=True)
            reset_gui_state()
            st.warning("Reset Sent")
            st.rerun()
            

        if c4.button("CONFIGURE",disabled=st.session_state.system_started):
            st.session_state.show_settings = True

        if st.session_state.show_settings:
            with st.container(border=True):
                st.markdown("### Settings")

                r1 = st.columns(2)
                with r1[0]:
                    tmp_color = st.selectbox(
                        "Ball color",
                        CFG.BALL_COLORS,
                        index=CFG.BALL_COLORS.index(st.session_state.selected_ball_color),
                        key="settings_color",
                    )

                with r1[1]:
                    tmp_map = st.selectbox(
                        "Map size (cm)",
                        [100, 150, 200, 250],
                        index=[100, 150, 200, 250].index(st.session_state.map_size_cm),
                        key="settings_map",
                    )

                r2 = st.columns(2)
                with r2[0]:
                    tmp_dzx = st.number_input(
                        "Drop zone X (cm)",
                        min_value=0,
                        max_value=int(st.session_state.map_size_cm),
                        value=int(st.session_state.dropzone_x_cm),
                        step=1,
                        key="settings_dropzone_x",
                    )

                with r2[1]:
                    tmp_dzy = st.number_input(
                        "Drop zone Y (cm)",
                        min_value=0,
                        max_value=int(st.session_state.map_size_cm),
                        value=int(st.session_state.dropzone_y_cm),
                        step=1,
                        key="settings_dropzone_y",
                    )

                tmp_walls = st.checkbox(
                    "Enable virtual walls",
                    value=st.session_state.virtual_walls_enabled,
                    key="settings_virtual_walls",
                )

                tmp_dev = st.checkbox(
                    "Developer mode",
                    value=st.session_state.dev_mode,
                    help="Shows developer-only panels such as Performance and Communication.",
                    key="settings_dev_mode",
                )

                b1, b2 = st.columns(2)
                if b1.button("Confirm", use_container_width=True):
                    st.session_state.selected_ball_color = tmp_color
                    st.session_state.map_size_cm = tmp_map
                    if CFG.USE_PREDEFINED_GRID:
                        st.session_state.grid = build_predefined_grid(
                            arena_size_cm=int(tmp_map),
                            pad_cm=CFG.GRID_PAD_CM
                        )
                    else:
                        st.session_state.grid = OccupancyGrid(
                            arena_size_cm=int(tmp_map),
                            pad_cm=CFG.GRID_PAD_CM
                        )
                    st.session_state.dropzone_x_cm = float(tmp_dzx)
                    st.session_state.dropzone_y_cm = float(tmp_dzy)
                    st.session_state.virtual_walls_enabled = tmp_walls
                    st.session_state.dev_mode = tmp_dev
                    sync_virtual_walls_with_map_size()
                    st.session_state.show_settings = False
                    st.rerun()

                if b2.button("Cancel", use_container_width=True):
                    st.session_state.show_settings = False
                    st.rerun()

    # Summary panel
    with col_summary:
        st.subheader("📊 SYSTEM SUMMARY")
        colA, colB, colC = st.columns(3)
        colA.metric("Bots Online", f"{swarm.bots_online_count()} / {CFG.NUM_BOTS}")
        colB.metric("Total Objects Collected", f"{swarm.objects_collected} / 5")
        coverage = grid.coverage_percent()
        colC.metric("Area Covered", f"{coverage:.1f}%")

    if mqtt_mgr:
        apply_pause_play_commands(mqtt_mgr, swarm)

    # Process incoming MQTT telemetry
    if mqtt_mgr:
        process_mqtt_queue(mqtt_mgr, swarm, grid, walls)

    # Render UI
    placeholder = st.empty()
    with placeholder.container():
        UIRenderer(swarm=swarm, theme=st.session_state.theme).render()

if __name__ == "__main__":
    main()