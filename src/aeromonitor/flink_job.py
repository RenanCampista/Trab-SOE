"""Topologia PyFlink que transforma posições Kafka em alertas do AeroMonitor."""

import logging
from collections import deque

from pydantic import ValidationError
from pyflink.common import Configuration, Duration, Time, Types, WatermarkStrategy
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.base import DeliveryGuarantee
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import KeyedProcessFunction, ProcessWindowFunction
from pyflink.datastream.state import StateTtlConfig, ValueStateDescriptor
from pyflink.datastream.window import TumblingEventTimeWindows

from aeromonitor.broker import ALERTS, COLLECTIONS, DERIVED, POSITIONS
from aeromonitor.config import Settings
from aeromonitor.models import CollectionStatus, Position
from aeromonitor.patterns import WINDOW_SECONDS, FlightPatterns, concentration
from aeromonitor.rules import RuleEngine

log = logging.getLogger(__name__)
SIMPLE = {"proximity", "low_altitude", "vertical_movement"}


def decode(raw):
    """Valida posição ou marcador de progresso e descarta mensagens inválidas."""
    try:
        if '"icao24"' in raw:
            yield Position.model_validate_json(raw)
        else:
            yield CollectionStatus.model_validate_json(raw)
    except ValidationError:
        log.warning("Registro Kafka ignorado por contrato inválido")


class ObservationTime(TimestampAssigner):
    """Converte o timestamp do contrato para milissegundos do Flink."""

    def extract_timestamp(self, value, record_timestamp):
        """Usa o instante da observação ou da tentativa de coleta."""
        return value.observed_at * 1000


class AircraftCEP(KeyedProcessFunction):
    """Adapta as regras da Parte 1 e os novos padrões ao estado por chave do Flink."""

    def __init__(self, cfg):
        """Guarda os limites compartilhados com o processador legado."""
        self.cfg = cfg
        self.state = None

    def open(self, runtime_context):
        """Cria estado recuperável por checkpoint, com expiração por inatividade."""
        descriptor = ValueStateDescriptor("aircraft-patterns-v1", Types.PICKLED_BYTE_ARRAY())
        ttl = max(3600, self.cfg.approach_max_gap_seconds, self.cfg.alert_cooldown_seconds)
        descriptor.enable_time_to_live(StateTtlConfig.new_builder(Time.seconds(ttl)).build())
        self.state = runtime_context.get_state(descriptor)

    def process_element(self, position, ctx):
        """Avalia a posição, persiste o estado da chave e emite os alertas."""
        key = (position.region_id, position.icao24)
        # Recupera o histórico e os padrões da chave, ou inicializa se não houver.
        history, emitted, patterns = self.state.value() or ([], {}, FlightPatterns())
        if history and position.observed_at <= history[-1].observed_at:
            return

        # Avalia a posição com as regras e padrões, atualiza o estado e emite os alertas.
        engine = RuleEngine(self.cfg)
        engine.history[key] = deque(history, maxlen=self.cfg.approach_samples)
        engine.emitted = emitted
        # Avalia a posição com as regras e padrões, atualiza o estado e emite os alertas.
        alerts = engine.process(position)

        # Se houver um alerta de aproximação, passa para o processador de padrões
        approach = next((a for a in alerts if a.kind == "possible_approach"), None)
        # Avalia baixa altitude persistente e a relação de Allen
        alerts.extend(patterns.process(position, self.cfg, approach))
        self.state.update((list(engine.history[key]), engine.emitted, patterns))
        yield from alerts


class RegionWindow(ProcessWindowFunction):
    """Agrega posições próximas em janelas fixas por região."""

    def process(self, key, context, elements):
        """Emite no fechamento da janela quando houver aeronaves distintas suficientes."""
        window = context.window()
        alert = concentration(elements, window.start // 1000, window.end // 1000)
        if alert is not None:
            yield alert


def kafka_sink(cfg, topic):
    """Publica JSON com entrega ao menos uma vez após checkpoints."""
    serializer = (
        KafkaRecordSerializationSchema.builder()
        .set_topic(topic)
        .set_value_serialization_schema(SimpleStringSchema())
        .build()
    )
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(cfg.kafka_bootstrap_servers)
        .set_record_serializer(serializer)
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )


def main():
    """Conecta os tópicos e inicia a topologia contínua."""
    cfg = Settings()
    config = Configuration()
    config.set_string("execution.checkpointing.dir", "file:///opt/flink/checkpoints")
    config.set_string(
        "execution.checkpointing.externalized-checkpoint-retention", "RETAIN_ON_CANCELLATION"
    )
    config.set_string("restart-strategy.type", "fixed-delay")
    config.set_string("restart-strategy.fixed-delay.attempts", "5")
    config.set_string("restart-strategy.fixed-delay.delay", "5 s")
    env = StreamExecutionEnvironment.get_execution_environment(config)
    # A atribuição Python de timestamp também cria operadores internos.
    # Mantenha todo o trecho até key_by com um canal, preservando a ordem do Kafka.
    env.set_parallelism(1)
    env.enable_checkpointing(10_000)
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(cfg.kafka_bootstrap_servers)
        .set_topics(POSITIONS, COLLECTIONS)
        .set_group_id("aeromonitor-flink-v1")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    # Um leitor reúne os marcadores do produtor e as posições das diferentes partições.
    strategy = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_seconds(max(30, cfg.max_position_age_seconds + 10))
    ).with_timestamp_assigner(ObservationTime())

    # Atribui timestamps, filtra posições e agrupa por aeronave ou região.
    positions = (
        env.from_source(source, WatermarkStrategy.no_watermarks(), "Kafka AeroMonitor")
        .set_parallelism(1)
        .flat_map(decode)
        .set_parallelism(1)
        .assign_timestamps_and_watermarks(strategy)
        .set_parallelism(1)
        .filter(lambda record: isinstance(record, Position))
    )

    # Agrupa por aeronave e avalia padrões de voo, emitindo alertas.
    per_aircraft = (
        positions.key_by(lambda p: (p.region_id, p.icao24))
        .process(AircraftCEP(cfg))
        .set_parallelism(2)
    )

    # Agrupa por região e avalia concentração de aeronaves próximas.
    nearby = positions.filter(lambda p: not p.on_ground and p.distance_km <= cfg.proximity_km)
    regional = (
        nearby.key_by(lambda p: (p.region_id, p.event_id.startswith("replay:")))
        .window(TumblingEventTimeWindows.of(Time.seconds(WINDOW_SECONDS)))
        .process(RegionWindow())
        .set_parallelism(2)
    )

    # Publica alertas simples e derivados em tópicos separados, preservando a ordem do Kafka.
    per_aircraft.filter(lambda a: a.kind in SIMPLE).map(
        lambda a: a.model_dump_json(), output_type=Types.STRING()
    ).sink_to(kafka_sink(cfg, ALERTS))
    per_aircraft.filter(lambda a: a.kind not in SIMPLE).union(regional).map(
        lambda a: a.model_dump_json(), output_type=Types.STRING()
    ).sink_to(kafka_sink(cfg, DERIVED))
    env.execute("AeroMonitor - Parte 2")


if __name__ == "__main__":
    main()
