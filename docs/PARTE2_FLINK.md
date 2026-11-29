# AeroMonitor — Parte 2 com Apache Flink

O produtor Python continua publicando posições no Kafka. O job PyFlink substitui os dois
processadores do Compose e publica alertas no mesmo formato JSON. Os quatro tópicos da aplicação têm duas partições e fator de replicação 2. O consumidor de visualização
e o Streamlit continuam lendo os mesmos tópicos por meio da projeção em SQLite.

```mermaid
flowchart LR
    P[OpenSky e produtor Python] --> K[Kafka: posições e coletas]
    K --> F[PyFlink: filtros, estado por aeronave e janelas]
    F --> A[Kafka: alertas e eventos derivados]
    A --> S[Consumidor de visualização e SQLite]
    K --> S
    S --> U[Dashboard Streamlit]
```

## Operações e eventos

| Evento | Critério padrão |
| --- | --- |
| Possível aproximação | Regra da Parte 1. Três posições ordenadas em voo com distância e altitude decrescentes, respeitando os limites de proximidade e lacuna. |
| Baixa altitude persistente | Três ou mais posições consecutivas em voo abaixo de 1.000 m, cobrindo pelo menos 60 s. Lacuna superior a 45 s, altitude ausente ou saída da faixa interrompem a sequência. Um alerta por episódio. |
| Concentração de aeronaves | Três ou mais ICAO24 distintos em voo dentro do raio de proximidade em uma janela fixa de 120 s por região. Emite um alerta regional no fechamento da janela. |
| Baixa altitude após possível aproximação | A mesma aeronave inicia um intervalo observado de baixa altitude em voo até 60 s após o fim da aproximação. Emite na segunda observação consecutiva abaixo do limite. |

- **Sem estado** — decodificação de JSON, filtros de posição e região próxima e transformação dos alertas em JSON.
- **Com estado** — `key_by` por região e ICAO24, histórico e cooldown da Parte 1, sequências de baixa altitude e correlação temporal dos episódios. Para concentração, agrupa por região e origem (real ou replay) e conta aeronaves distintas na janela.
- **Allen** — correlação por região e aeronave com `aproximação.fim < baixa_altitude.início` (`before`). O fim da aproximação é o instante do alerta. As duas primeiras posições abaixo do limite formam o intervalo de baixa altitude. Solo, altitude desconhecida ou lacuna acima de 45 s interrompem essa sequência. O alerta inclui IDs da aproximação e das duas posições.
- **Tempo do evento** — usa `observed_at` em segundos, convertido em milissegundos. Eventos de coleta ajudam a avançar a marca de progresso sem entrar nas regras. A tolerância é de pelo menos 30 s e, por padrão, 100 s. A janela fecha quando essa marca ultrapassa seu limite. Posições fora de ordem da mesma aeronave são ignoradas nos padrões sequenciais.
- **Recuperação** — checkpoints a cada 10 s no volume `flink-checkpoints-p2`. O Flink tenta recuperar falhas de tarefas. Ao redeployar o Flink com os mesmos tópicos Kafka, informe `FLINK_RESTORE_PATH=file:///opt/flink/checkpoints/.../chk-N/_metadata` para restaurar um checkpoint disponível. Em uma submissão sem restauração, a leitura começa nos registros retidos mais antigos. O sink é *at least once* e o SQLite deduplica IDs.

## Executar

Se o ambiente ainda usa três partições, siga a [migração no README](../README.md#atualizar-um-ambiente-com-três-partições).

```powershell
docker compose up --build -d --remove-orphans
docker compose logs flink-submit
```

Abra o [dashboard](http://localhost:8501) e a [interface do Flink](http://localhost:8081).
O serviço `flink-submit` deve encerrar com código 0 depois de submeter o job. A interface
do Flink deve mostrar **AeroMonitor - Parte 2** em execução. `--remove-orphans` remove
os containers dos processadores da Parte 1 quando se usa o mesmo nome de projeto.

O padrão de coleta anônima continua em 240 s. Para demonstrar movimentos ao vivo, configure
credenciais OpenSky e `POLL_INTERVAL_SECONDS=10` no `.env`. Para períodos longos, 30 s
dá mais margem na cota de uma conta padrão. Com 240 s, a lacuna de 45 s dos novos padrões
sequenciais será excedida em condições normais.

## Replay para a apresentação

Use um projeto Docker separado, com as portas padrão livres. Isso evita misturar o replay
com a coleta real e permite que o cenário comece com tópicos novos:

```powershell
docker compose -p aeromonitor-demo up --build -d dashboard flink-submit alerts
docker compose -p aeromonitor-demo run --build --rm --no-deps --entrypoint /app/.venv/bin/python producer -m aeromonitor.replay
docker compose -p aeromonitor-demo logs alerts
```

Aguarde a submissão do job e procure os quatro eventos no painel. Os registros sintéticos são
identificados com `[REPLAY]`. A trajetória usa timestamps recentes, de uma janela anterior,
para fechar a agregação sem aguardar dois minutos de coleta ao vivo. A tabela mostra esses
alertas mesmo quando as posições já expiraram no mapa. Para repetir o cenário com novos IDs,
rode novamente depois que começar outra janela de dois minutos. Encerre o ambiente de
demonstração com `docker compose -p aeromonitor-demo down`.

Referência técnica: [Flink 2.2 — conector Kafka](https://nightlies.apache.org/flink/flink-docs-release-2.2/docs/connectors/datastream/kafka/).
