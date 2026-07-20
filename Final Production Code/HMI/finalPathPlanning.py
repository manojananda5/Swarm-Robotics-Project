# Author: Manoj Ananda
# Description: A* based path planning module for computing collision-free navigation paths on the occupancy grid and converting them into movement instructions for mBots

import heapq
import numpy as np
from typing import List, Tuple, Dict

GridXY = Tuple[int, int]
WorldXY = Tuple[float, float]

DIR_TO_DEG = {"E": 270, "N": 0, "W": 90, "S": 180}
STEP_TO_DIR = {(1, 0): "E", (0, 1): "N", (-1, 0): "W", (0, -1): "S"}

def _heuristic(a: GridXY, b: GridXY) -> int:
    return abs(a[0] - b[0]) + abs(a[1] - b[1])

def _neighbors(x: int, y: int, w: int, h: int):
    if x > 0: yield (x - 1, y)
    if x < w - 1: yield (x + 1, y)
    if y > 0: yield (x, y - 1)
    if y < h - 1: yield (x, y + 1)

def _is_blocked(v: int) -> bool:
    return v == 0

def _reconstruct(came: Dict[GridXY, GridXY], cur: GridXY) -> List[GridXY]:
    path = [cur]
    while cur in came:
        cur = came[cur]
        path.append(cur)
    return list(reversed(path))

def find_grey_entry(grid: np.ndarray, pad_cm: int, goal: GridXY):
    h, w = grid.shape
    gx, gy = goal

    best = None
    best_dist = 1e9

    for y in range(pad_cm):
        for x in range(w):
            if not _is_blocked(int(grid[y, x])):
                d = abs(x - gx) + abs(y - gy)
                if d < best_dist:
                    best = (x, y)
                    best_dist = d

    for y in range(h - pad_cm, h):
        for x in range(w):
            if not _is_blocked(int(grid[y, x])):
                d = abs(x - gx) + abs(y - gy)
                if d < best_dist:
                    best = (x, y)
                    best_dist = d

    for x in range(pad_cm):
        for y in range(pad_cm, h - pad_cm):
            if not _is_blocked(int(grid[y, x])):
                d = abs(x - gx) + abs(y - gy)
                if d < best_dist:
                    best = (x, y)
                    best_dist = d

    for x in range(w - pad_cm, w):
        for y in range(pad_cm, h - pad_cm):
            if not _is_blocked(int(grid[y, x])):
                d = abs(x - gx) + abs(y - gy)
                if d < best_dist:
                    best = (x, y)
                    best_dist = d

    return best

def _astar_grid(grid: np.ndarray, start: GridXY, goal: GridXY) -> List[GridXY]:
    h, w = grid.shape
    openq = []
    heapq.heappush(openq, (0, start))
    came: Dict[GridXY, GridXY] = {}
    g: Dict[GridXY, int] = {start: 0}
    visited = set()

    while openq:
        _, cur = heapq.heappop(openq)

        if cur in visited:
            continue
        visited.add(cur)

        if cur == goal:
            return _reconstruct(came, cur)

        for nx, ny in _neighbors(cur[0], cur[1], w, h):
            if _is_blocked(int(grid[ny, nx])):
                continue
            ng = g[cur] + 1
            if (nx, ny) not in g or ng < g[(nx, ny)]:
                g[(nx, ny)] = ng
                came[(nx, ny)] = cur
                f = ng + _heuristic((nx, ny), goal)
                heapq.heappush(openq, (f, (nx, ny)))

    return []

def astar_to_instructions(
    grid: np.ndarray,
    start_cm: WorldXY,
    goal_cm: WorldXY,
    *,
    pad_cm: int,
    start_heading_deg: int = 0
) -> Tuple[float, List[dict]]:

    h, w = grid.shape
    sx = int(round(start_cm[0] + pad_cm))
    sy = int(round(start_cm[1] + pad_cm))
    gx = int(round(goal_cm[0] + pad_cm))
    gy = int(round(goal_cm[1] + pad_cm))

    sx = max(0, min(w - 1, sx))
    sy = max(0, min(h - 1, sy))
    gx = max(0, min(w - 1, gx))
    gy = max(0, min(h - 1, gy))

    path = _astar_grid(grid, (sx, sy), (gx, gy))

    # Backup Route
    if not path:

        grey = find_grey_entry(grid, pad_cm, (gx, gy))

        if grey is None:
            return float("inf"), []

        p1 = _astar_grid(grid, (sx, sy), grey)

        if not p1:
            return float("inf"), []

        p2 = _astar_grid(grid, grey, (gx, gy))

        if not p2:
            return float("inf"), []

        path = p1[:-1] + p2

    if len(path) < 2:
        return 0.0, []

    # Convert path to directions
    directions: List[str] = []
    for (x1, y1), (x2, y2) in zip(path, path[1:]):
        dx, dy = x2 - x1, y2 - y1
        d = STEP_TO_DIR.get((dx, dy))
        if d is None:
            return float("inf"), []
        directions.append(d)

    # Compress directions
    segments: List[Tuple[str, int]] = []
    cur = directions[0]
    count = 1
    for d in directions[1:]:
        if d == cur:
            count += 1
        else:
            segments.append((cur, count))
            cur = d
            count = 1
    segments.append((cur, count))

    # Build instruction list
    heading = start_heading_deg % 360
    instructions: List[dict] = []

    for d, length in segments:
        target = DIR_TO_DEG[d]
        delta = (target - heading) % 360

        if delta == 90:
            instructions.append({"cmd": "turn", "dir": "left", "deg": 90})
        elif delta == 270:
            instructions.append({"cmd": "turn", "dir": "right", "deg": 90})
        elif delta == 180:
            instructions.append({"cmd": "turn", "dir": "right", "deg": 90})
            instructions.append({"cmd": "turn", "dir": "right", "deg": 90})

        heading = target
        instructions.append({"cmd": "move", "cm": max(1,int(length)-5)})

    return float(len(path) - 1), instructions