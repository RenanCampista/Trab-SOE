"""Replay de posições sintéticas para demonstração de monitoramento de tráfego aéreo."""

import time
from collections.abc import Iterator

from aeromonitor.broker import POSITIONS, Publisher
from aeromonitor.config import Settings
from aeromonitor.control import apply_selection
from aeromonitor.models import Position
from aeromonitor.patterns import WINDOW_SECONDS


def scenario(cfg: Settings, now: int) -> Iterator[Position]:
    """Gera uma trajetória e tráfego adicional em uma janela já encerrada."""
    region = cfg.monitored_region()
    start = (now // WINDOW_SECONDS - 2) * WINDOW_SECONDS
    low = cfg.low_altitude_m
    near = cfg.proximity_km
    steps = [
        (0, "demo01", near + 3, low + 300, 0),
        (10, "demo01", near + 2, low + 220, -3),
        (20, "demo01", near - 1, low + 150, -3),
        (22, "demo02", near - 1, low + 500, 0),
        (24, "demo03", near - 1, low + 500, 0),
        (30, "demo01", near - 2, low - 30, -3),
        (40, "demo01", near - 3, low - 240, 0),
        (65, "demo01", near - 4, low - 240, 0),
        (80, "demo01", near - 5, low - 240, 0),
        (90, "demo01", near - 6, low - 240, 0),
        # Marca o avanço do tempo sem contribuir para a concentração.
        (now - start, "demo01", near + 2, low + 800, 0),
    ]
    for elapsed, aircraft, distance, altitude, rate in steps:
        ts = start + elapsed
        yield Position(
            event_id=f"replay:{region.id}:{aircraft}:{ts}",
            region_id=region.id,
            region_name=region.name,
            icao24=aircraft,
            callsign=f"[REPLAY] {aircraft}",
            observed_at=ts,
            collected_at=now,
            latitude=region.latitude + min(distance, region.radius_km) / 111.195,
            longitude=region.longitude,
            altitude_m=altitude,
            on_ground=False,
            velocity_ms=90,
            vertical_rate_ms=rate,
            distance_km=distance,
        )


def main():
    """Publica posições sintéticas ordenadas em uma partição para o cenário didático."""
    cfg = Settings()
    apply_selection(cfg, cfg.region)
    publisher = Publisher(cfg)
    for position in scenario(cfg, int(time.time())):
        publisher.send(POSITIONS, f"replay:{position.region_id}", position)
    print(f"Replay publicado para {cfg.monitored_region().name}.")


if __name__ == "__main__":
    main()
