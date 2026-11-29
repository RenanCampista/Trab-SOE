# Arquitetura do AeroMonitor na Parte 1

Este documento registra a arquitetura da Parte 1. O Compose atual usa duas partições por
tópico e um job Flink. Consulte a [arquitetura da Parte 2](PARTE2_FLINK.md).

## Escopo

Monitorar aeronaves em região configurável, inicialmente no entorno de Vitória. O fluxo atende
às três situações simples e à produção de evento derivado do Projeto1.pdf. A ação é persistir
alertas e exibi-los no terminal e em um dashboard Streamlit local.

```mermaid
flowchart LR
    API[OpenSky REST API] -->|HTTP periódico| P[Produtor Python]
    P --> POS[Kafka: aircraft.positions]
    POS --> R[Processador de regras]
    R --> A[Kafka: aircraft.alerts]
    R --> D[Kafka: aircraft.derived]
    A --> C[Consumidor de alertas]
    D --> C
    C --> DB[(SQLite)]
    C --> LOG[Terminal JSON]
    P --> S[Kafka: aircraft.collections]
    POS --> V[Consumidor de visualização]
    A --> V
    D --> V
    S --> V
    V --> VIEW[(SQLite: dashboard.db)]
    VIEW --> UI[Dashboard Streamlit]
```

## Diagrama de sequência

O diagrama mostra a ordem das mensagens e confirmações da implementação da Parte 1. Cada coluna é
um participante; o tempo avança de cima para baixo. Os serviços executam independentemente
(bloco `par`), conectados pelos tópicos do Kafka. Nesta versão, o cluster possui dois brokers,
três partições por tópico e replication factor 2. O grupo de processamento tem duas instâncias;
o diagrama representa uma instância genérica do grupo. As respostas tracejadas indicam retornos
ou confirmações. O fluxo pressupõe os serviços iniciados e os tópicos criados pelo `kafka-init`.

```mermaid
sequenceDiagram
    autonumber
    participant P as Produtor Python
    participant API as OpenSky API
    participant K as Kafka Broker
    participant R as Processador de regras
    participant C as Consumidor de alertas
    participant DB as SQLite
    participant T as Terminal

    Note over P,API: Região selecionada na interface, com padrão inicial no .env
    Note over K,C: Tópicos: aircraft.positions, aircraft.alerts e aircraft.derived

    par Coleta periódica
        loop Enquanto o produtor estiver ativo
            P->>P: Ler seleção persistida antes da consulta
            P->>P: Calcular bounding box da região
            P->>API: GET /states/all com limites geográficos
            alt Consulta bem-sucedida
                API-->>P: Estados das aeronaves em JSON
                P->>P: Normalizar e filtrar posições antigas, inválidas ou fora do círculo
                loop Para cada posição nova e válida
                    P->>K: Publicar posição em aircraft.positions
                    K-->>P: Confirmar entrega
                    P->>P: Registrar posição como publicada em memória
                end
                P->>P: Aguardar intervalo configurado
            else Limite de consultas (HTTP 429)
                API-->>P: Informar prazo para nova tentativa
                P->>P: Aguardar pelo menos o prazo informado
            end
        end
    and Processamento de posições
        loop Enquanto o processador estiver ativo
            R->>K: Consultar aircraft.positions (poll)
            K-->>R: Evento de posição disponível
            R->>R: Validar contrato e atualizar histórico por região e aeronave
            R->>R: Avaliar regras simples, aproximação e cooldown
            loop Para cada alerta gerado
                alt Proximidade, baixa altitude ou taxa vertical
                    R->>K: Publicar alerta em aircraft.alerts
                else Possível aproximação inferida da sequência de posições
                    R->>K: Publicar evento derivado em aircraft.derived
                end
                K-->>R: Confirmar entrega do alerta
            end
            R->>R: Remover estados antigos da memória
            R->>K: Confirmar offset da posição processada
            K-->>R: Confirmar commit do offset
        end
    and Persistência e exibição
        loop Enquanto o consumidor de alertas estiver ativo
            C->>K: Consultar aircraft.alerts e aircraft.derived (poll)
            K-->>C: Alerta disponível
            C->>C: Validar contrato do alerta
            C->>DB: INSERT OR IGNORE por event_id e commit
            DB-->>C: Informar se houve nova inserção
            opt Alerta inserido pela primeira vez
                C->>T: Exibir alerta em JSON
            end
            C->>K: Confirmar offset do alerta processado
            K-->>C: Confirmar commit do offset
        end
    end
```

### Como ler o fluxo

- **Evento primitivo:** uma posição normalizada publicada em `aircraft.positions`.
- **Três situações simples:** proximidade, baixa altitude e taxa vertical. Uma mesma posição
  pode gerar mais de um alerta; o `loop` publica cada um separadamente.
- **Evento derivado:** `possible_approach`, inferido de várias posições consecutivas. Nessa etapa,
  o processador atua como consumidor e também como produtor Kafka.
- **Ação:** o consumidor final grava o alerta no SQLite e exibe novas inserções no terminal.
- **Confirmações:** a confirmação de entrega Kafka não significa que o consumidor já processou
  o registro. O commit do offset registra o avanço de cada grupo de consumidores.

Os retornos de `poll` sem mensagem foram omitidos para facilitar a leitura. Sem alerta, o
processador ainda confirma a posição processada. Em caso de falha na publicação ou persistência,
o fluxo é interrompido antes do commit correspondente, conforme a seção de entrega e recuperação.
A autenticação OAuth2 opcional e os demais tratamentos HTTP estão descritos na seção sobre a API.

## Componentes

### Interface e projeção para leitura

O grupo `aeromonitor-visualization-v1` recebe posições, alertas e resultados de coleta sem disputar
mensagens com os grupos existentes. Armazena a última posição por região/aeronave, alertas
deduplicados e a última tentativa de coleta, preservando o horário do último sucesso.
Upserts não permitem que eventos antigos façam posições ou estado da coleta retrocederem.

O produtor publica `CollectionStatus` em `aircraft.collections` após cada ciclo, inclusive
sem posições válidas e em falhas HTTP. O contrato inclui região, instante, sucesso, quantidade de
posições válidas, descrição sem credenciais e prazo da próxima tentativa. Falha Kafka pode impedir
essa publicação; nesse caso, o painel indica atraso após o prazo informado mais 60 segundos.
Esse estado verifica a atualização da coleta, não garante a saúde de cada componente do sistema.

Streamlit lê um snapshot SQLite a cada cinco segundos, sem consumir Kafka nem consultar OpenSky.
A conexão usa `mode=ro`; WAL permite leituras durante gravações. No Docker, o banco da visualização
é separado do banco do consumidor de terminal. Em execução local, ambos podem compartilhar o banco.
O painel filtra a região configurada, exclui posições antigas e futuras e limita a consulta de alertas
a 1.000 registros. Falta de banco, coleta sem posições, falha de coleta, atraso e erro SQLite têm
mensagens distintas. As posições são exibidas por idade da observação, não por chegada ao painel.

### Sequência da visualização

```mermaid
sequenceDiagram
    participant P as Produtor
    participant K as Kafka
    participant V as Consumidor de visualização
    participant DB as SQLite dashboard.db
    participant UI as Streamlit
    P->>K: Publicar resultado de coleta em aircraft.collections
    K-->>P: Confirmar entrega
    loop Consumo independente
        V->>K: Poll de posições, alertas, derivados e coletas
        K-->>V: Evento disponível
        V->>DB: Atualizar projeção e confirmar transação
        DB-->>V: Gravação concluída
        V->>K: Commit do offset
    end
    loop A cada cinco segundos com painel aberto
        UI->>DB: Ler snapshot da região em transação somente leitura
        DB-->>UI: Posições, alertas e estado da coleta
        UI->>UI: Aplicar filtros e atualizar mapa, indicadores e tabelas
    end
```

### Serviços de coleta e regras

1. **Produtor:** consulta `/states/all` com bounding box; filtra círculo e idade da posição;
   normaliza campos e publica. Usa relógio UTC local para validar idade, portanto mantenha-o
   sincronizado. Posições repetidas são suprimidas em memória após confirmação Kafka.
2. **Kafka:** dois brokers e um controller KRaft (embutido no broker `kafka`), quatro tópicos,
   três partições por tópico, replication factor 2 e retenção de sete dias. Containers recebem
   `kafka:19092,kafka-2:19092` como bootstrap servers; no host, os brokers estão em
   `localhost:9092` e `localhost:9094`. As portas externas ficam vinculadas ao loopback e não há
   autenticação Kafka nesta instalação local. O segundo broker demonstra replicação de dados;
   esta topologia não oferece HA do plano de controle porque há apenas um controller.
3. **Processador:** duas instâncias no grupo `aeromonitor-processor-v1`. Kafka distribui as três
   partições entre elas; cada partição fica atribuída a uma única instância do grupo por vez.
   Ambas mantêm estado local por região/aeronave e publicam alertas simples ou inferência de
   aproximação.
4. **Consumidor final:** grupo `aeromonitor-alerts-v1`; consome os dois tópicos de saída,
   grava SQLite e imprime alertas novos. A chave primária impede duplicar um mesmo ID.

## Topologia Kafka da demonstração

```text
Kafka Cluster
├── kafka (node 1)
│   ├── broker
│   └── controller KRaft
└── kafka-2 (node 2)
    └── broker

Cada tópico:
├── Partition 0  ── replication factor 2
├── Partition 1  ── replication factor 2
└── Partition 2  ── replication factor 2

Consumer group aeromonitor-processor-v1:
├── processor
└── processor-2
```

O producer publica com idempotência e `acks=all`. A key das posições e dos alertas é baseada em
`region_id:icao24`; por isso, eventos da mesma aeronave/região são destinados à mesma partição e
mantêm a ordenação relativa oferecida pelo Kafka dentro dessa partição. Com três partições e dois
consumers no mesmo grupo, uma instância normalmente recebe duas partições e a outra uma, sujeito
a rebalanceamento.

## Contratos JSON, versão 1

### Posição

| Campo | Significado |
| --- | --- |
| `event_id` | Região + ICAO24 + instante da posição; determinístico |
| `region_id`, `region_name` | Identificação (preset, centro, raio) e nome do local |
| `icao24`, `callsign` | Transponder e identificação recebida; callsign opcional |
| `observed_at` | `time_position` da fonte, segundos Unix UTC |
| `collected_at` | Instante de coleta, segundos Unix UTC |
| `latitude`, `longitude` | Graus decimais WGS84 |
| `altitude_m` | Altitude barométrica em metros, opcional |
| `on_ground` | Estado em solo informado pela fonte |
| `velocity_ms`, `vertical_rate_ms` | Velocidade e taxa vertical em m/s, opcionais |
| `distance_km` | Distância haversine ao centro |

Todos os eventos têm `schema_version=1`. Chave Kafka: `region_id:icao24`, para ordenar mensagens
da mesma aeronave/região caso o projeto evolua para mais partições. Números não finitos são rejeitados.
Sem altitude, a posição pode ser publicada, mas as regras dependentes dela não são avaliadas.

### Alerta

Inclui `schema_version`, `event_id`, `kind`, região, aeronave, `observed_at`, mensagem e
`source_event_ids`. ID = evento final + regra. A aproximação referencia as N posições que
sustentam a inferência, permitindo rastrear a evidência.

## Processamento temporal

- Três regras simples: proximidade, baixa altitude e taxa vertical; todas exigem voo.
- Aproximação: N observações distintas e ordenadas, com altitude, em voo, reduzindo distância
  e altitude pelos mínimos configurados. Última posição dentro do raio de proximidade.
- Lacunas maiores que o intervalo máximo reiniciam a sequência; eventos fora de ordem são ignorados.
- Cooldown usa tempo do evento, por tipo de alerta e região/aeronave.
- Histórico/cooldown antigos são removidos para limitar a memória.
- Desaparecimento não confirma saída, pouso ou cancelamento.

## Entrega e recuperação

O produtor Kafka usa idempotência e aguarda confirmação. O processador confirma o offset de entrada
**após** publicar as saídas. O consumidor final confirma o offset **após** o commit SQLite.
Falhas Kafka/SQLite encerram o serviço sem confirmar a entrada pendente; o Compose reinicia-o.
Eventos inválidos também causam falha explícita; não há DLQ nesta versão.

Registros podem ser entregues novamente: não há transação única entre tópicos, offsets e SQLite.
O banco deduplica IDs iguais. A impressão não é transacional: interrupção depois de salvar e antes
de imprimir pode deixar o alerta somente no banco.

**Estado temporal em memória:** reinício/rebalanceamento perde histórico e cooldown. A regra
precisa de N novas observações e pode repetir alertas antes do cooldown anterior. Não há recuperação
exata de janelas nem garantia de todos os eventos derivados durante falhas. Evolução sugerida:
checkpoint de estado coordenado com offsets ou reconstrução controlada por replay. Nesta versão
há duas instâncias do processador para demonstrar consumer groups e paralelismo por partição. A
key `region_id:icao24` mantém a sequência de uma aeronave na mesma partição, mas um rebalanceamento
pode mover essa partição para outra instância e, portanto, perder a janela temporal mantida apenas
em memória. A demonstração continua correta para o modelo de consumo, mas não equivale a estado
distribuído durável.

Volumes preservam Kafka e SQLite entre reinícios. Replication factor 2 mantém uma cópia de cada
partição no outro broker e permite demonstrar redundância. Entretanto, com um único controller
KRaft não há alta disponibilidade completa do cluster se o nó controller falhar. A retenção do
Kafka é limitada e não substitui um arquivo histórico permanente.

## Região configurável

Uma região é coletada por vez. O seletor Streamlit oferece os três presets e salva a escolha no
SQLite de controle (`CONTROL_DATABASE_PATH`), separado das projeções de eventos. O produtor lê
essa seleção antes de cada ciclo, atualiza a configuração compartilhada com o cliente OpenSky e
limpa a deduplicação em memória quando a cidade muda. Uma consulta em andamento mantém sua região.
A espera normal, o backoff e o rate limit são preservados; a interface não dispara consultas extras.

O banco de controle usa um registro único e escrita transacional. A última escolha confirmada
prevalece, vale para todas as sessões e persiste após reinícios. A escolha persistida tem prioridade
sobre o padrão do `.env`. Produtor e painel compartilham o volume `control-data` no Compose.
Falhas de leitura não são tratadas como troca bem-sucedida: a interface informa o erro e o produtor
interrompe a execução, evitando continuar silenciosamente em uma cidade divergente.

O painel muda imediatamente de região, mas mostra o horário da última coleta OK para não confundir
a escolha com uma consulta concluída. Outras sessões sincronizam a escolha na atualização periódica.
Raio, coordenadas customizadas e demais limites continuam no `.env`; exigem recriação dos serviços.
Com `REGION=custom`, a opção personalizada fica disponível junto dos três aeroportos.

```mermaid
sequenceDiagram
    actor U as Usuário
    participant UI as Streamlit
    participant DB as SQLite de controle
    participant P as Produtor
    participant API as OpenSky
    U->>UI: Selecionar cidade e confirmar
    UI->>DB: Salvar seleção global em transação
    DB-->>UI: Commit concluído
    UI->>UI: Exibir mapa e histórico da cidade selecionada
    Note over P,API: Respeitar intervalo ou espera de rate limit
    P->>DB: Ler seleção no início do próximo ciclo
    DB-->>P: Cidade selecionada
    P->>P: Atualizar região e limpar deduplicação se mudou
    P->>API: Consultar bounding box da cidade selecionada
```

O processador usa
região e distância da mensagem, sem recalcular eventos antigos com o centro atual. Os limites das
regras são os da execução atual; não existe versionamento de políticas para replay histórico.

Centros entre -80° e +80°, raio até 200 km, sem cruzar o antimeridiano. Uma região personalizada
não exige código novo. Use centro aeroportuário para dar sentido à inferência de aproximação.
Os presets são pontos aproximados, não geometrias das pistas.

## API, frequência e cobertura

Default anônimo: 240 s; com OAuth2 recomenda-se 30 s para demonstração em uma área pequena.
Até 25 graus quadrados de bounding box custa 1 crédito; áreas maiores custam mais. Regiões
customizadas perto dos polos podem aumentar esse custo. HTTP 429 respeita a espera do servidor;
falhas transitórias usam backoff. Tokens são renovados antes de expirar e uma vez após um 401.

Há lacunas de cobertura, especialmente em baixas altitudes. Um teste com dados recentes não garante
cobertura futura. Não é um sistema oficial de controle de tráfego aéreo. Trajetória e callsign não
confirmam rota comercial/destino. Altitude barométrica não equivale à altura sobre o terreno.

## Validação e próximos passos

Testes offline: dados antigos/nulos, três regras, aproximação, duplicatas, lacunas, regiões,
OAuth2, rate limit e SQLite idempotente. `probe` testa coleta real sem Kafka. CI: Ruff, pytest e
sintaxe do Compose. Possíveis evoluções: mapa, replay identificado, estado persistente, métricas,
DLQ e teste integrado automatizado com broker real.

## Referências

- [OpenSky REST API](https://openskynetwork.github.io/opensky-api/rest.html)
- [OpenSky FAQ](https://opensky-network.org/about/faq)
- [Kafka Docker](https://kafka.apache.org/41/getting-started/docker/)
