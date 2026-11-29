"""Cenários positivos e limites das regras de streaming."""

from aeromonitor.patterns import (
    CONCENTRATION,
    LOW_AFTER_APPROACH,
    PERSISTENT,
    FlightPatterns,
    concentration,
    event,
)
from aeromonitor.replay import scenario
from aeromonitor.rules import RuleEngine


def test_replay_produces_four_compound_events(settings):
    """Verifica a aproximação original e os três padrões com os mesmos dados do replay."""
    points = list(scenario(settings, 10_000))
    original = RuleEngine(settings)
    patterns = FlightPatterns()
    alerts = []
    nearby = []
    for p in points:
        current = original.process(p)
        alerts.extend(current)
        if p.icao24 == "demo01":
            approach = next((a for a in current if a.kind == "possible_approach"), None)
            alerts.extend(patterns.process(p, settings, approach))
        if p.distance_km <= settings.proximity_km:
            nearby.append(p)
    start = points[0].observed_at
    regional = concentration(nearby, start, start + 120)
    assert regional.kind == CONCENTRATION
    assert len(regional.source_event_ids) == 3
    assert regional.message.startswith("[REPLAY]")
    kinds = {a.kind for a in alerts}
    assert {"possible_approach", PERSISTENT, LOW_AFTER_APPROACH} <= kinds
    assert [a.kind for a in alerts].count(PERSISTENT) == 1
    assert [a.kind for a in alerts].count(LOW_AFTER_APPROACH) == 1


def test_low_altitude_gap_and_duplicate(settings, position):
    """Uma lacuna quebra a sequência e duplicatas não contam como amostras."""
    patterns = FlightPatterns()
    for ts in (1000, 1030, 1030, 1090, 1120):
        assert not patterns.process(position(ts=ts), settings)
    assert [a.kind for a in patterns.process(position(ts=1150), settings)] == [PERSISTENT]


def test_before_joins_intervals_at_sixty_second_boundary(settings, position):
    """Confirma na segunda amostra e preserva as evidências de ambos os intervalos."""
    patterns = FlightPatterns()
    approach_end = position(ts=1000, altitude=1200)
    approach = event("possible_approach", "", approach_end, [approach_end.event_id])
    first = position(ts=1060)
    second = position(ts=1070)

    assert not patterns.process(approach_end, settings, approach)
    assert not patterns.process(first, settings)
    assert not patterns.process(first, settings)
    alerts = patterns.process(second, settings)
    assert [alert.kind for alert in alerts] == [LOW_AFTER_APPROACH]
    assert alerts[0].source_event_ids == [approach_end.event_id, first.event_id, second.event_id]
    assert not patterns.process(position(ts=1080), settings)


def test_before_rejects_simultaneous_or_late_start(settings, position):
    """Exige fim da aproximação estritamente anterior e distância de até 60 s."""
    for start, altitude in [(1000, 900), (1060, 1200)]:
        patterns = FlightPatterns()
        end = position(ts=1000, altitude=altitude)
        approach = event("possible_approach", "", end, [end.event_id])
        assert not patterns.process(end, settings, approach)
        assert not patterns.process(position(ts=start + 1), settings)
        assert not patterns.process(position(ts=start + 11), settings)


def test_before_rejects_interrupted_low_sequence(settings, position):
    """Uma lacuna acima de 45 s impede a confirmação pelas duas amostras."""
    patterns = FlightPatterns()
    end = position(ts=1000, altitude=1200)
    approach = event("possible_approach", "", end, [end.event_id])
    assert not patterns.process(end, settings, approach)
    assert not patterns.process(position(ts=1030), settings)
    assert not patterns.process(position(ts=1076), settings)


def test_concentration_does_not_count_same_aircraft_twice(position):
    """Observações repetidas não atingem o limite de aeronaves distintas."""
    assert concentration([position(ts=t) for t in (1000, 1010, 1020)], 960, 1080) is None
