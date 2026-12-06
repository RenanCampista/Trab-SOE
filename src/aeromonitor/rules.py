"""Regras simples e inferência temporal; nenhum evento confirma pouso ou destino."""

from collections import deque
from itertools import pairwise

from aeromonitor.config import Settings
from aeromonitor.models import Alert, Position


class RuleEngine:
    def __init__(self, settings: Settings):
        """Inicializa históricos e cooldowns em memória com os limites configurados."""
        self.settings = settings
        self.history: dict[tuple[str, str], deque[Position]] = {}
        self.emitted: dict[tuple[str, str, str], int] = {}

    def process(self, p: Position) -> list[Alert]:
        """Atualiza o histórico e retorna alertas simples ou de possível aproximação.

        Ignora posições repetidas ou fora de ordem, reinicia sequências com lacunas
        longas e aplica cooldown por regra, região e aeronave usando o tempo do evento.
        """
        cfg = self.settings
        key = (p.region_id, p.icao24)
        history = self.history.setdefault(key, deque(maxlen=cfg.approach_samples))

        # Se a posição for mais antiga que a última, ignora; se houver lacuna longa, reinicia.
        if history and p.observed_at <= history[-1].observed_at:
            return []
        if history and p.observed_at - history[-1].observed_at > cfg.approach_max_gap_seconds:
            history.clear()
        history.append(p)
        candidates: list[tuple[str, str, list[Position]]] = []

        # Predicados sem efeitos colaterais: cada lambda representa uma regra.
        rules = (
            (
                "proximity",
                "Aeronave próxima ao centro monitorado",
                lambda position: position.distance_km <= cfg.proximity_km,
            ),
            (
                "low_altitude",
                "Altitude barométrica abaixo do limite",
                lambda position: (
                    position.altitude_m is not None and position.altitude_m < cfg.low_altitude_m
                ),
            ),
            (
                "vertical_movement",
                "Taxa vertical acima do limite",
                lambda position: (
                    position.vertical_rate_ms is not None
                    and abs(position.vertical_rate_ms) >= cfg.vertical_rate_threshold_ms
                ),
            ),
        )
        if not p.on_ground:
            # Avalia regras simples e adiciona candidatos para cada regra satisfeita.
            matching = filter(lambda rule: rule[2](p), rules)
            # Adiciona cada regra satisfeita como candidato, com a posição atual como fonte.
            candidates.extend(map(lambda rule: (rule[0], rule[1], [p]), matching))

        # Regra de aproximação: todas as posições recentes devem estar acima do solo e
        # com altitude e distância decrescentes, respeitando os limites mínimos.
        if len(history) == cfg.approach_samples and p.distance_km <= cfg.proximity_km:
            valid = all(map(lambda x: x.altitude_m is not None and not x.on_ground, history))
            # Exige que todos os pares satisfaçam as reduções mínimas
            if valid and all(
                map(
                    lambda pair: (
                        pair[0].distance_km - pair[1].distance_km
                        >= cfg.approach_min_distance_drop_km
                        and pair[0].altitude_m - pair[1].altitude_m
                        >= cfg.approach_min_altitude_drop_m
                    ),
                    # Itera os pares consecutivos de posic p/ verificar a redução de altitude e dist
                    pairwise(history),
                )
            ):
                candidates.append(
                    (
                        "possible_approach",
                        "Possível aproximação; destino não confirmado",
                        list(history),
                    )
                )

        # Aplica cooldown por regra, região e aeronave, retornando apenas alertas válidos.
        alerts = []
        for kind, message, sources in candidates:
            alert_key = (*key, kind)
            previous = self.emitted.get(alert_key)
            if previous is not None and p.observed_at - previous < cfg.alert_cooldown_seconds:
                continue
            self.emitted[alert_key] = p.observed_at
            alerts.append(
                Alert(
                    event_id=f"{p.event_id}:{kind}",
                    kind=kind,
                    region_id=p.region_id,
                    region_name=p.region_name,
                    icao24=p.icao24,
                    callsign=p.callsign,
                    observed_at=p.observed_at,
                    message=message,
                    source_event_ids=list(map(lambda source: source.event_id, sources)),
                )
            )
        return alerts

    def prune(self, now: int):
        """Remove estados antigos em relação a now, expresso em segundos Unix.

        Preserva o maior intervalo entre a janela de aproximação e o cooldown.
        """
        horizon = max(self.settings.approach_max_gap_seconds, self.settings.alert_cooldown_seconds)
        self.history = {
            key: values
            for key, values in self.history.items()
            if values and now - values[-1].observed_at <= horizon
        }
        self.emitted = {key: ts for key, ts in self.emitted.items() if now - ts <= horizon}
