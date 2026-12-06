"""Detectores de padrões de voo, como baixa altitude persistente e concentração de aeronaves."""

from dataclasses import dataclass

from aeromonitor.config import Settings
from aeromonitor.models import Alert, Position

PERSISTENT = "persistent_low_altitude"
CONCENTRATION = "aircraft_concentration"
LOW_AFTER_APPROACH = "low_altitude_after_approach"
WINDOW_SECONDS = 120
MIN_AIRCRAFT = 3
LOW_SECONDS = 60
APPROACH_TO_LOW_SECONDS = 60
MAX_GAP_SECONDS = 45


@dataclass
class Episode:
    """Intervalo observado, com evidência dos seus extremos."""

    first: Position
    last: Position

    def starts_after(self, previous_end: int) -> bool:
        """Verifica o before estrito de Allen a partir do fim do intervalo anterior."""
        return previous_end < self.first.observed_at < self.last.observed_at


def event(kind: str, message: str, position: Position, sources: list[str]) -> Alert:
    """Usa o contrato de alerta consumido pelo painel e pelo SQLite."""
    return Alert(
        event_id=f"{position.event_id}:{kind}",
        kind=kind,
        region_id=position.region_id,
        region_name=position.region_name,
        icao24=position.icao24,
        callsign=position.callsign,
        observed_at=position.observed_at,
        message=message,
        source_event_ids=list(dict.fromkeys(sources)),
    )


@dataclass
class FlightPatterns:
    """Estado incremental de uma única aeronave, em uma única região."""

    last_at: int | None = None
    low_first: Position | None = None
    low_count: int = 0
    low_emitted: bool = False
    pending_approach: Alert | None = None
    low_approach: Alert | None = None

    def reset(self) -> None:
        """Encerra a sequência observada de baixa altitude."""
        self.low_first = self.low_approach = None
        self.low_count = 0
        self.low_emitted = False

    def process(self, p: Position, cfg: Settings, approach: Alert | None = None) -> list[Alert]:
        """Emite baixa altitude persistente e verifica se uma aproximação a precedeu."""
        if self.last_at is not None:
            # Se a posição recebida for mais antiga que a última, ignora.
            if p.observed_at <= self.last_at:
                return []
            # Se houver um gap grande entre a última posição e a atual, reinicia o estado.
            if p.observed_at - self.last_at > MAX_GAP_SECONDS:
                self.reset()
        self.last_at = p.observed_at
        alerts = []
        # Detecta baixa altitude persistente, com ou sem aproximação anterior.
        low = not p.on_ground and p.altitude_m is not None and p.altitude_m < cfg.low_altitude_m
        if low:
            # A primeira posição baixa observada é a evidência do episódio
            # e a aproximação pendente é a evidência da possível aproximação.
            if self.low_first is None:
                self.low_first = p
                pending = self.pending_approach
                if pending and 0 < p.observed_at - pending.observed_at <= APPROACH_TO_LOW_SECONDS:
                    self.low_approach = pending
            self.low_count += 1
            if self.low_count == 2 and self.low_approach:
                episode = Episode(self.low_first, p)
                matched = self.low_approach
                if episode.starts_after(matched.observed_at):
                    gap = episode.first.observed_at - matched.observed_at
                    alerts.append(
                        event(
                            LOW_AFTER_APPROACH,
                            f"Baixa altitude {gap} s após a possível aproximação (Allen before)",
                            p,
                            [
                                *matched.source_event_ids,
                                episode.first.event_id,
                                episode.last.event_id,
                            ],
                        )
                    )
            duration = p.observed_at - self.low_first.observed_at
            if not self.low_emitted and self.low_count >= 3 and duration >= LOW_SECONDS:
                alerts.append(
                    event(
                        PERSISTENT,
                        f"Baixa altitude em {self.low_count} observações, por {duration} s",
                        p,
                        [self.low_first.event_id, p.event_id],
                    )
                )
                self.low_emitted = True
        else:
            self.reset()

        # A aproximação que termina nesta posição só pode preceder amostras futuras.
        if approach is not None:
            self.pending_approach = approach
        elif (
            self.pending_approach
            and p.observed_at - self.pending_approach.observed_at > APPROACH_TO_LOW_SECONDS
        ):
            self.pending_approach = None
        return alerts


def concentration(positions, window_start: int, window_end: int) -> Alert | None:
    """Conta aeronaves distintas em uma janela e emite um alerta regional."""
    aircraft = {}
    for p in positions:
        previous = aircraft.get(p.icao24)
        if previous is None or (p.observed_at, p.event_id) < (
            previous.observed_at,
            previous.event_id,
        ):
            aircraft[p.icao24] = p
    if len(aircraft) < MIN_AIRCRAFT:
        return None

    # Ordena as aeronaves por observação e preserva a evidência do alerta.
    evidence = sorted(aircraft.values(), key=lambda p: p.icao24)
    # Usa a primeira aeronave como evidência do alerta, para preservar o ID da região.
    first = evidence[0]

    # Emite o alerta de concentração, com contagem de aeronaves distintas.
    return Alert(
        event_id=f"{first.region_id}:{window_start}:{CONCENTRATION}:live",
        kind=CONCENTRATION,
        region_id=first.region_id,
        region_name=first.region_name,
        icao24="",
        callsign=None,
        observed_at=window_end - 1,
        message=f"{len(evidence)} aeronaves distintas perto do aeroporto em 120 s",
        source_event_ids=[p.event_id for p in evidence],
    )
