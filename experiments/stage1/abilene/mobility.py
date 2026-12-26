"""Deterministic producer mobility adapted from the original ndnSIM model."""

import json
import math
import random

from abilene import AP_POSITIONS, ROUTER_BY_ID

# Original kite-pull-abilene-real.cpp defaults when real=false.
WALK_BOUNDS = (-30.0, 230.0, -230.0, 230.0)
WALK_DISTANCE_M = 200.0
WIFI_RANGE_M = 100.0
SAMPLE_INTERVAL_S = 0.1


def _reflect(value, lower, upper):
    span = upper - lower
    if span <= 0:
        return lower
    while value < lower or value > upper:
        if value < lower:
            value = lower + (lower - value)
        if value > upper:
            value = upper - (value - upper)
    return min(max(value, lower), upper)


def generate_walk(seed, speed_mps, duration_s):
    rng = random.Random(seed)
    xmin, xmax, ymin, ymax = WALK_BOUNDS
    x = rng.uniform(xmin, xmax)
    y = rng.uniform(ymin, ymax)
    samples = []
    t = 0.0
    remaining = WALK_DISTANCE_M
    direction = rng.uniform(0.0, 2.0 * math.pi)

    while t <= duration_s + 1e-9:
        samples.append({"t": round(t, 3), "x": x, "y": y})
        step = min(speed_mps * SAMPLE_INTERVAL_S, remaining)
        x = _reflect(x + step * math.cos(direction), xmin, xmax)
        y = _reflect(y + step * math.sin(direction), ymin, ymax)
        remaining -= step
        t += SAMPLE_INTERVAL_S
        if remaining <= 1e-9:
            remaining = WALK_DISTANCE_M
            direction = rng.uniform(0.0, 2.0 * math.pi)
    return samples


def nearest_ap(x, y):
    best = None
    for node_id, (ax, ay) in AP_POSITIONS.items():
        dist = math.hypot(x - ax, y - ay)
        if dist <= WIFI_RANGE_M:
            candidate = (dist, node_id)
            if best is None or candidate < best:
                best = candidate
    if best is None:
        return None
    return best[1]


def association_timeline(samples):
    events = []
    current = None
    for sample in samples:
        ap = nearest_ap(sample["x"], sample["y"])
        if ap != current:
            events.append({
                "t": sample["t"],
                "event": "associate" if ap is not None else "disconnect",
                "ap_id": ap,
                "ap_name": None if ap is None else ROUTER_BY_ID[ap],
                "x": sample["x"],
                "y": sample["y"],
            })
            current = ap
    return events


def build_timeline(seed, speed_mps, duration_s):
    samples = generate_walk(seed, speed_mps, duration_s)
    events = association_timeline(samples)
    return {
        "model": "adapted-random-walk-2d",
        "equivalent_to_ndnsim_wifi": False,
        "seed": seed,
        "speed_mps": speed_mps,
        "duration_s": duration_s,
        "bounds": {
            "xmin": WALK_BOUNDS[0],
            "xmax": WALK_BOUNDS[1],
            "ymin": WALK_BOUNDS[2],
            "ymax": WALK_BOUNDS[3],
        },
        "walk_distance_m": WALK_DISTANCE_M,
        "wifi_range_m": WIFI_RANGE_M,
        "sample_interval_s": SAMPLE_INTERVAL_S,
        "ap_positions": {str(k): {"x": v[0], "y": v[1]} for k, v in AP_POSITIONS.items()},
        "association_rule": "nearest reachable AP within 100 m; ties use lowest node id",
        "samples": samples,
        "events": events,
    }


def load_timeline(path):
    with open(path, "r", encoding="utf-8") as handle:
        return json.load(handle)


def save_timeline(path, timeline):
    with open(path, "w", encoding="utf-8") as handle:
        json.dump(timeline, handle, indent=2)
        handle.write("\n")
