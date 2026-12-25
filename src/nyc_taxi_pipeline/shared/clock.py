"""A shared simulation timeline anchored to an absolute wall instant."""

import math
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path


def _instant(value):
    value = value if isinstance(value, datetime) else datetime.fromisoformat(str(value).replace("Z", "+00:00"))
    if value.utcoffset() is None:
        raise ValueError("Clock timestamps must include an explicit UTC offset")
    return value.astimezone(timezone.utc)


class SimulationClock:
    def __init__(self, simulation_start, wall_start, speed=1, *, wall_now=None, monotonic=None, sleep=None):
        self.simulation_start = _instant(simulation_start)
        self.wall_start = _instant(wall_start)
        self.speed = float(speed)
        if isinstance(speed, bool) or not math.isfinite(self.speed) or self.speed <= 0:
            raise ValueError("Simulation clock speed must be finite and positive")
        self._monotonic = monotonic or time.monotonic
        self._sleep = sleep or time.sleep
        self._started = self._monotonic()
        now = wall_now() if wall_now else datetime.now(timezone.utc)
        self._wall_offset = (_instant(now) - self.wall_start).total_seconds()

    def now(self):
        elapsed = self._wall_offset + self._monotonic() - self._started
        return self.simulation_start + timedelta(seconds=elapsed * self.speed)

    def wait_until(self, instant, *, stop=None):
        target = _instant(instant)
        remaining = (target - self.now()).total_seconds() / self.speed
        while remaining > 0:
            if stop is None:
                self._sleep(min(remaining, 60))
            elif stop.wait(min(remaining, 60)):
                return
            remaining = (target - self.now()).total_seconds() / self.speed

    @classmethod
    def from_config(cls, config, *, wall_start=None):
        settings = config["clock"]
        anchor = wall_start or settings.get("wall_start")
        if anchor is None:
            raise ValueError("Set clock.wall_start or use the replay clock saved by run_mvp.py")
        return cls(settings["simulation_start"], anchor, settings.get("speed", 1))


def worker_ready():
    """Signal the supervisor only after this process has initialized its resources."""
    directory = os.getenv("TAXI_READY_DIR")
    if directory:
        Path(directory, str(os.getpid())).touch()


def worker_active(clock):
    return not isinstance(clock, SharedClock) or clock.state()["status"] in ("RUNNING", "STOPPING")


def clock_frozen(clock):
    """True once a shared demo clock has been stopped or reached its configured cutoff."""
    if not isinstance(clock, SharedClock):
        return False
    state = clock.state()
    if state["status"] in ("STOPPING", "STOPPED"):
        return True
    if state["status"] == "RUNNING" and state.get("until"):
        return _at(state, datetime.now(timezone.utc)) >= _instant(state["until"])
    return False


def _at(state, wall):
    instant = _instant(state["simulation_at"])
    if state["status"] == "RUNNING":
        instant += (wall - _instant(state["wall_at"])) * state["speed"]
        if state.get("until"):
            instant = min(instant, _instant(state["until"]))
    return instant


def transition(state, action, wall, speed=None):
    """Re-anchor on every change so changing speed or resuming never jumps the clock."""
    current = state["status"]
    targets = {
        "start": (("READY",), "RUNNING"),
        "pause": (("RUNNING",), "PAUSED"),
        "resume": (("PAUSED",), "RUNNING"),
        "speed": (("READY", "RUNNING", "PAUSED"), current),
        "stop": (("READY", "RUNNING", "PAUSED"), "STOPPING"),
    }
    allowed, target = targets[action]
    if current not in allowed:
        raise RuntimeError(f"Cannot {action} while {current}")
    if action == "speed":
        if type(speed) not in (int, float) or not math.isfinite(speed) or speed <= 0:
            raise ValueError("speed must be a finite positive number")
    return dict(state, status=target, wall_at=wall.isoformat(), simulation_at=_at(state, wall).isoformat(),
                speed=speed if action == "speed" else state["speed"])


class SharedClock:
    """One durable clock per demo. Live and standalone replay keep their own clocks."""

    def __init__(self, store):
        self.store = store

    def state(self):
        return self.store.get("run", "simulation")

    def now(self):
        return _at(self.state(), datetime.now(timezone.utc))

    def initialize(self, start, speed, workers, until=None):
        if type(speed) not in (float, int) or not math.isfinite(speed) or speed <= 0:
            raise ValueError("clock.speed must be finite and positive")
        with self.store.locked("simulation") as conn:
            previous = self.store.get("run", "simulation", conn=conn)
            if previous and previous["status"] == "STOPPED":
                raise ValueError("Simulation already stopped. Use a new replay, scope and topics.")
            state = dict(status="WARMING_UP", simulation_at=start.isoformat(), speed=speed,
                         workers=sorted(workers), ready=[], replay_id=self.store.replay_id)
            if until:
                state["until"] = until.isoformat()
            if previous:
                now_at = _at(previous, datetime.now(timezone.utc)).isoformat()
                state.update(simulation_at=now_at, speed=previous["speed"])
            self._save(conn, state)

    def _save(self, conn, state):
        self.store.put("run", [("simulation", state, None, None)], conn=conn, replace=True)

    def ready(self, workers):
        with self.store.locked("simulation") as conn:
            state = self.store.get("run", "simulation", conn=conn)
            state["ready"] = sorted(workers)
            if state["status"] in ("WARMING_UP", "READY"):
                state["status"] = "READY" if state["ready"] == state["workers"] else "WARMING_UP"
            self._save(conn, state)
            return state["status"]

    def status(self):
        state = self.state()
        return dict(state, now=_at(state, datetime.now(timezone.utc)).isoformat())

    def command(self, action, **params):
        with self.store.locked("simulation") as conn:
            state = self.store.get("run", "simulation", conn=conn)
            state = transition(state, action, datetime.now(timezone.utc), **params)
            self._save(conn, state)
        return state

    def finish(self):
        with self.store.locked("simulation") as conn:
            state = self.store.get("run", "simulation", conn=conn)
            self._save(conn, dict(state, status="STOPPED",
                                  simulation_at=_at(state, datetime.now(timezone.utc)).isoformat()))

    def wait_until(self, instant, *, stop):
        target = _instant(instant)
        while not stop.is_set():
            # A burst of replay events shares one clock read for at most 5 ms.
            if time.monotonic() >= getattr(self, "_refresh", 0):
                self._snapshot = self.state()
                self._refresh = time.monotonic() + 0.005
            state = self._snapshot
            if state["status"] in ("STOPPING", "STOPPED"):
                stop.set()
                return
            wait = 0.1
            if state["status"] == "RUNNING":
                remaining = (target - _at(state, datetime.now(timezone.utc))).total_seconds()
                if remaining <= 0:
                    return
                wait = min(remaining / state["speed"], wait)
            stop.wait(wait)
