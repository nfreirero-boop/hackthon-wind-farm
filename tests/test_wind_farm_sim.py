"""Tests for the wind farm simulator (hackathon-wind-farm/turbine_sim.py)."""

import importlib.util
import json
import math
import random
from pathlib import Path

SIM_PATH = Path(__file__).resolve().parent.parent / "hackathon-wind-farm" / "turbine_sim.py"
spec = importlib.util.spec_from_file_location("turbine_sim", SIM_PATH)
sim = importlib.util.module_from_spec(spec)
spec.loader.exec_module(sim)

DURATION = 20 * 60.0


def replay(seed: int = 42, duration_s: float = DURATION) -> list[tuple[str, str, dict]]:
    clock = sim.VirtualClock()
    out: list[tuple[str, str, dict]] = []
    sim.run(lambda topic, key, value: out.append((topic, key, value)), clock, clock.sleep, duration_s, seed)
    return out


def test_degradation_is_flat_then_accelerates():
    assert sim.degradation(0, DURATION) == 0.0
    assert sim.degradation(DURATION * sim.FAULT_START_FRACTION, DURATION) == 0.0
    mid, late, end = (sim.degradation(DURATION * f, DURATION) for f in (0.6, 0.8, 1.0))
    assert 0 < mid < late < end
    assert math.isclose(end, 1.0)
    assert (late - mid) < (end - late)  # accelerating, not linear


def test_same_seed_gives_identical_runs():
    assert replay(seed=7) == replay(seed=7)
    assert replay(seed=7) != replay(seed=8)


def test_only_the_failing_turbine_drifts():
    rows = replay()
    telemetry = [(key, value) for topic, key, value in rows if topic == sim.TELEMETRY_TOPIC]

    def tail_vibration(turbine: str) -> float:
        values = [v["vibration_mm_s"] for k, v in telemetry if k == turbine]
        return sum(values[-30:]) / 30

    assert tail_vibration(sim.FAILING_TURBINE) > 6.0
    for turbine in sim.TURBINES:
        if turbine != sim.FAILING_TURBINE:
            assert tail_vibration(turbine) < 3.5


def test_healthy_first_third_for_every_turbine():
    rows = replay()
    cutoff_ms = sim.VIRTUAL_EPOCH_S * 1000 + 240_000
    warmup = [v for topic, _, v in rows if topic == sim.TELEMETRY_TOPIC and v["event_time"] < cutoff_ms]
    assert warmup
    assert max(v["vibration_mm_s"] for v in warmup) < 3.5


def test_readings_have_every_column_the_table_expects():
    expected = {
        "turbine_id", "site", "wind_speed_ms", "rotor_rpm", "power_kw",
        "gearbox_oil_temp_c", "vibration_mm_s", "nacelle_temp_c", "event_time",
    }  # fmt: skip
    reading = sim.make_reading("WT-01", 100.0, DURATION, random.Random(1), 1_000)
    assert set(reading) == expected
    sql = (SIM_PATH.parent / "sql" / "01-source-turbine-telemetry.sql").read_text(encoding="utf-8")
    assert all(f"`{column}`" in sql for column in expected)


def test_resources_have_every_column_the_table_expects():
    rows = sim.make_resources(0.0, DURATION, 1_000)
    sql = (SIM_PATH.parent / "sql" / "02-source-maintenance-resources.sql").read_text(encoding="utf-8")
    for key, value in rows:
        assert key
        assert all(f"`{column}`" in sql for column in value)


def test_south_crew_is_unavailable_while_the_fault_is_detected():
    busy_from, busy_to = sim.SOUTH_CREW_BUSY

    def south_units(fraction: float) -> int:
        rows = dict(sim.make_resources(DURATION * fraction, DURATION, 1_000))
        return rows["CREW-SOUTH"]["available_units"]

    assert south_units(busy_from - 0.05) == 1
    assert south_units((busy_from + busy_to) / 2) == 0
    assert south_units(busy_to + 0.02) == 1
    assert sim.SITES[sim.FAILING_TURBINE] == "SOUTH"  # the story: its own crew is busy, so the agent reroutes


def test_run_starts_on_a_window_boundary_and_publishes_every_turbine_each_tick():
    clock = sim.VirtualClock(start_s=sim.VIRTUAL_EPOCH_S + 7)  # not on a 20 s boundary
    out: list[tuple[str, str, dict]] = []
    sim.run(lambda t, k, v: out.append((t, k, v)), clock, clock.sleep, 10.0)
    first_ms = min(v["event_time"] for t, _, v in out if t == sim.TELEMETRY_TOPIC)
    assert (first_ms // 1000) % sim.WINDOW_S == 0
    first_tick = [k for t, k, v in out if t == sim.TELEMETRY_TOPIC and v["event_time"] == first_ms]
    assert first_tick == sim.TURBINES


def test_dry_run_prints_valid_json_lines(capsys):
    sim.main(["--dry-run", "--minutes", "8"])
    lines = capsys.readouterr().out.splitlines()
    assert lines
    for line in lines[:50]:
        message = json.loads(line)
        assert set(message) == {"topic", "key", "value"}


def test_sql_files_are_parseable_by_the_lab_sql_shell():
    import pytest

    sql_shell = pytest.importorskip("scripts.pit_decisions.sql_shell")
    split_statements = sql_shell.split_statements

    for path in sorted((SIM_PATH.parent / "sql").glob("*.sql")):
        statements = split_statements(path.read_text(encoding="utf-8"))
        assert statements, path.name
