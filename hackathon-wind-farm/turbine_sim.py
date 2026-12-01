"""Wind farm simulator: the hackathon's equivalent of `uv run f1-race`.

Publishes two feeds to the Confluent Cloud cluster the Agentic Pit Decisions lab already deployed
(it reuses that lab's credential card, `tmp/agentic-pit-decisions-card.env`):

  - `turbine_telemetry`      12 turbines, one reading each every 2 s (append, Avro)
  - `maintenance_resources`  crews, spare parts and cranes, refreshed every 30 s (upsert, raw key + Avro)

One turbine (WT-07) develops a gearbox-bearing fault: vibration and gearbox oil temperature drift up
slowly, then accelerate. The other eleven stay healthy, so the pipeline has to tell a real fault from
the normal swings that wind causes. The southern crew also becomes unavailable for a while, so the
agent has to adapt its plan to what is available right now.

  uv run python hackathon-wind-farm/turbine_sim.py                     # 20-minute run against your cluster
  uv run python hackathon-wind-farm/turbine_sim.py --dry-run | head    # print messages, no cluster needed
  uv run python hackathon-wind-farm/turbine_sim.py --minutes 12 --loop

The same --seed always produces the same run. The clock is injectable (`run(clock=..., sleep=...)`),
which is how --dry-run and the tests replay a 20-minute run in milliseconds.
"""

from __future__ import annotations

import argparse
import json
import math
import random
import sys
import time
from collections.abc import Callable
from pathlib import Path

TELEMETRY_TOPIC = "turbine_telemetry"
RESOURCES_TOPIC = "maintenance_resources"

TURBINES = [f"WT-{n:02d}" for n in range(1, 13)]
SITES = {turbine: ("NORTH" if n < 6 else "SOUTH") for n, turbine in enumerate(TURBINES)}
FAILING_TURBINE = "WT-07"
RATED_POWER_KW = 3000.0
CUT_IN_WIND_MS = 3.0
RATED_WIND_MS = 12.0

READING_INTERVAL_S = 2.0
RESOURCE_INTERVAL_S = 30.0
WINDOW_S = 20  # turbine_state groups readings into windows this long (sql/04)
DEFAULT_MINUTES = 20.0
DEFAULT_SEED = 42

# The fault starts after this fraction of the run, and the southern crew is busy between these two.
FAULT_START_FRACTION = 0.35
SOUTH_CREW_BUSY = (0.50, 0.90)  # covers when WT-07 (a SOUTH turbine) is first flagged, so the agent must reroute

CARD = Path("tmp") / "agentic-pit-decisions-card.env"
ROOT = Path(__file__).resolve().parent.parent
VIRTUAL_EPOCH_S = 1_798_761_600.0  # 2027-01-01T00:00:00Z, the start of a --dry-run


def degradation(elapsed_s: float, duration_s: float, start_fraction: float = FAULT_START_FRACTION) -> float:
    """Fault severity from 0.0 (healthy) to 1.0 (failure): flat, then slow, then accelerating."""
    start = duration_s * start_fraction
    if elapsed_s <= start:
        return 0.0
    progress = min(1.0, (elapsed_s - start) / (duration_s - start))
    k = 4.0
    return (math.exp(k * progress) - 1.0) / (math.exp(k) - 1.0)


def make_reading(turbine_id: str, elapsed_s: float, duration_s: float, rng: random.Random, now_ms: int) -> dict:
    """One sensor reading. Wind drives power and, a little, vibration; only WT-07 degrades."""
    phase = (TURBINES.index(turbine_id) + 1) * 0.7
    wind = max(CUT_IN_WIND_MS, 9.0 + 3.0 * math.sin(2 * math.pi * elapsed_s / 600.0 + phase) + rng.gauss(0, 0.6))
    power = RATED_POWER_KW * min(1.0, (wind / RATED_WIND_MS) ** 3)
    severity = degradation(elapsed_s, duration_s) if turbine_id == FAILING_TURBINE else 0.0
    return {
        "turbine_id": turbine_id,
        "site": SITES[turbine_id],
        "wind_speed_ms": round(wind, 2),
        "rotor_rpm": round(6.0 + 10.0 * min(1.0, wind / RATED_WIND_MS) + rng.gauss(0, 0.1), 2),
        "power_kw": round(power, 1),
        "gearbox_oil_temp_c": round(52.0 + 0.008 * power + 18.0 * severity + rng.gauss(0, 0.4), 2),
        "vibration_mm_s": round(1.6 + 0.0003 * power + 7.5 * severity + rng.gauss(0, 0.08), 3),
        "nacelle_temp_c": round(28.0 + 0.004 * power + rng.gauss(0, 0.3), 2),
        "event_time": now_ms,
    }


def make_resources(elapsed_s: float, duration_s: float, now_ms: int) -> list[tuple[str, dict]]:
    """What the maintenance team can offer right now, keyed like an upsert table."""
    busy_from, busy_to = (duration_s * fraction for fraction in SOUTH_CREW_BUSY)
    south_free = not (busy_from <= elapsed_s < busy_to)

    def row(resource_type: str, site: str, units: int, lead_hours: int, cost_eur: float) -> dict:
        return {
            "resource_type": resource_type,
            "site": site,
            "available_units": units,
            "lead_time_hours": lead_hours,
            "unit_cost_eur": cost_eur,
            "as_of": now_ms,
        }

    return [
        ("CREW-NORTH", row("crew", "NORTH", 2, 4, 1800.0)),
        ("CREW-SOUTH", row("crew", "SOUTH", 1 if south_free else 0, 6, 2200.0)),
        ("PART-GEARBOX-BEARING", row("part", "CENTRAL", 1, 12, 38000.0)),
        ("CRANE-REGIONAL", row("crane", "CENTRAL", 1, 48, 15000.0)),
    ]


Publish = Callable[[str, str, dict], None]


def run(
    publish: Publish,
    clock: Callable[[], float],
    sleep: Callable[[float], None],
    duration_s: float,
    seed: int = DEFAULT_SEED,
    interval_s: float = READING_INTERVAL_S,
    align_s: int = WINDOW_S,
) -> int:
    """Replay one run. Returns the number of messages published.

    Starts on the next `align_s` wall-clock boundary so every turbine_state window is full, the way
    `uv run f1-race` aligns lap 1.
    """
    rng = random.Random(seed)
    now = clock()
    sleep(math.ceil(now / align_s) * align_s - now)
    start = clock()
    next_resources = 0.0
    sent = 0
    while (elapsed := clock() - start) < duration_s:
        now_ms = int(clock() * 1000)
        if elapsed >= next_resources:
            for key, value in make_resources(elapsed, duration_s, now_ms):
                publish(RESOURCES_TOPIC, key, value)
                sent += 1
            next_resources = elapsed + RESOURCE_INTERVAL_S
        for turbine_id in TURBINES:
            publish(TELEMETRY_TOPIC, turbine_id, make_reading(turbine_id, elapsed, duration_s, rng, now_ms))
            sent += 1
        sleep(interval_s)
    return sent


class VirtualClock:
    """A clock that only moves when something sleeps, so a run replays instantly and identically."""

    def __init__(self, start_s: float = VIRTUAL_EPOCH_S):
        self.now_s = start_s

    def __call__(self) -> float:
        return self.now_s

    def sleep(self, seconds: float) -> None:
        self.now_s += max(0.0, seconds)


class KafkaPublisher:
    """Avro-encode with the schema Flink registered for each topic, then produce. Same recipe as f1-race."""

    def __init__(self, card: dict[str, str]):
        from confluent_kafka import Producer
        from confluent_kafka.schema_registry import SchemaRegistryClient

        self.schema_registry = SchemaRegistryClient(
            {
                "url": card["F1_SCHEMA_REGISTRY_URL"],
                "basic.auth.user.info": f"{card['F1_SR_API_KEY']}:{card['F1_SR_API_SECRET']}",
            }
        )
        self.producer = Producer(
            {
                "bootstrap.servers": card["F1_KAFKA_BOOTSTRAP"].split("://", 1)[-1],
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN",
                "sasl.username": card["F1_KAFKA_API_KEY"],
                "sasl.password": card["F1_KAFKA_API_SECRET"],
                "linger.ms": 20,
            }
        )
        self.serializers: dict[str, object] = {}

    def _serializer(self, topic: str):
        if topic not in self.serializers:
            from confluent_kafka.schema_registry.avro import AvroSerializer

            try:
                latest = self.schema_registry.get_latest_version(f"{topic}-value")
            except Exception as exc:
                raise SystemExit(
                    f"No schema for {topic} in Schema Registry. Create the tables first:\n"
                    "  uv run f1-sql --file hackathon-wind-farm/sql/01-source-turbine-telemetry.sql\n"
                    "  uv run f1-sql --file hackathon-wind-farm/sql/02-source-maintenance-resources.sql"
                ) from exc
            self.serializers[topic] = AvroSerializer(
                self.schema_registry,
                latest.schema.schema_str,
                conf={"auto.register.schemas": False, "use.latest.version": True},
            )
        return self.serializers[topic]

    def __call__(self, topic: str, key: str, value: dict) -> None:
        from confluent_kafka.serialization import MessageField, SerializationContext

        payload = self._serializer(topic)(value, SerializationContext(topic, MessageField.VALUE))
        while True:
            try:
                self.producer.produce(topic, key=key.encode("utf-8"), value=payload)
                break
            except BufferError:
                self.producer.poll(1)
        self.producer.poll(0)

    def flush(self) -> None:
        self.producer.flush(10)


def load_card(explicit: str | None) -> dict[str, str]:
    from dotenv import dotenv_values

    path = Path(explicit) if explicit else ROOT / CARD
    if not path.exists():
        sys.exit(
            f"No credential card at {path}.\n"
            "  Deploy the Agentic Pit Decisions lab first (`uv run deploy`, lab 2), or pass --creds <path>."
        )
    card = {key: value or "" for key, value in dotenv_values(path).items()}
    missing = [
        key
        for key in (
            "F1_KAFKA_BOOTSTRAP",
            "F1_KAFKA_API_KEY",
            "F1_KAFKA_API_SECRET",
            "F1_SCHEMA_REGISTRY_URL",
            "F1_SR_API_KEY",
            "F1_SR_API_SECRET",
        )
        if not card.get(key)
    ]
    if missing:
        sys.exit(f"The credential card is missing {', '.join(missing)}. Regenerate it with `uv run deploy`.")
    return card


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Wind farm telemetry simulator for the maintenance hackathon")
    parser.add_argument("--creds", help="credential card (default: the one `uv run deploy` wrote)")
    parser.add_argument("--minutes", type=float, default=DEFAULT_MINUTES, help="length of one run (default: 20)")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="same seed, same run (default: 42)")
    parser.add_argument("--loop", action="store_true", help="start a new run as soon as one ends")
    parser.add_argument("--dry-run", action="store_true", help="print JSON lines instead of publishing, and don't wait")
    args = parser.parse_args(argv)
    if args.minutes < 8:
        parser.error("--minutes must be at least 8: anomaly detection needs 12 windows of history before the fault")
    return args


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    duration_s = args.minutes * 60.0

    if args.dry_run:
        clock = VirtualClock()

        def publish(topic: str, key: str, value: dict) -> None:
            print(json.dumps({"topic": topic, "key": key, "value": value}))

        run(publish, clock, clock.sleep, duration_s, args.seed)
        return

    publisher = KafkaPublisher(load_card(args.creds))
    print(f"Publishing {len(TURBINES)} turbines for {args.minutes:g} min. {FAILING_TURBINE} will fail. Ctrl-C stops.")
    try:
        while True:
            sent = run(publisher, time.time, time.sleep, duration_s, args.seed)
            publisher.flush()
            print(f"Run finished: {sent} messages.")
            if not args.loop:
                break
    except KeyboardInterrupt:
        publisher.flush()
        print("\nSimulator stopped.")


if __name__ == "__main__":
    main()
