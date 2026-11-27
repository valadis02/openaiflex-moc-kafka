# openaiflex-moc-kafka — household flexibility on a mock OpenEnergyTwin (OET) core

Mock of Fraunhofer FIT's OET core (Kafka-centric, as presented at the OpenAIFlex Rome
workshop), built **without their code** so our services can be developed now and moved
onto the real stack later by swapping one compose file.

**Question it answers:** do the data live inside the platform, or does each service pull
them from each partner's app? → **Inside the platform.** Partner apps publish to
`Measurement.Raw` (Lane 1). The measurement service cleans and stores them. Our services
read from the broker (Lane 2) and write results to `Forecast.*`. No service talks to a
partner app directly.

```
partner app / meter ──Lane 1──▶ Measurement.Raw ──▶ [measurement service] ──▶ Measurement.Cleaned
                                                          │  (SQLite here, TimescaleDB in OET)
                         Measurement.Query (req/reply) ◀──┘
Flex.Household.Request ─▶ [flex-household] ──▶ Forecast.Flex.Envelope  (+ reply to caller)
                               │ no submeters?
                               └──▶ NILM.Request ─▶ [nilm]  (private endpoint; stub here)
```

## What is mock vs. what is real

| Part | Here | Real OET | Status |
|---|---|---|---|
| Broker | Kafka 3.9 KRaft, `kafka-1:9092`, network `open-energy-twin_oet` | same names (slides 13–14) | matches slides |
| `Measurement.Raw` / `.Cleaned` | yes | yes | names from slides, **schema guessed** |
| Measurement store | SQLite | TimescaleDB | mock |
| History query | `Measurement.Query` request/reply | unknown | **ask FIT** |
| Topology | `topology/households.json` | Neo4j from CGMES, `Topology.*` | mock |
| Device (behind-the-meter) ids | household mRID + `device` field | not in CGMES | **ask FIT** |
| `Forecast.Flex.Envelope`, `Flex.Household.Request`, `NILM.Request` | ours | — | to agree with FIT |
| mTLS on 9093, cert registration | not used | required for production | later |
| Envelope method | hhflex v0.2, vendored in `hhflex/` from github.com/valadis02/household-flexibility | — | real method; no weather feed in the mock yet, so AC/heat pumps use the non-weather forecasters |

All topic names and message fields are in `common/schemas.py`, so adapting to FIT's
schemas is a change in one file.

## Run (WSL Ubuntu with Docker)

One command for the whole demo: `bash scripts/demo.sh`. Step by step:

```bash
# 1. mock core: Kafka + topics + measurement service
docker compose up -d --build
docker compose ps              # kafka-1 healthy, kafka-init exited 0, measurement-service up

# 2. our services (overlay, joins open-energy-twin_oet)
docker compose -f compose.openaiflex.yaml up -d --build

# 3. Lane 1: replay 60 days of synthetic data (3 houses) into Measurement.Raw
docker compose -f compose.openaiflex.yaml run --rm producer

# 4. ask for day-ahead envelopes
docker compose -f compose.openaiflex.yaml run --rm tools python tools/request_flex.py 2026-03-01

# optional: watch a topic
docker compose -f compose.openaiflex.yaml run --rm tools python tools/watch.py Forecast.Flex.Envelope
```

Expected: House 1 (EV + heat pump submeters) and House 2 (heat pump) get an envelope, with
expected daily energy, rated power and window per device;
House 3 (main meter only) gets an empty one with a note that NILM was asked and is unavailable.

Stop: `docker compose -f compose.openaiflex.yaml down && docker compose down` (add `-v` to wipe stored data).

## Test without Docker

```bash
pip install aiokafka numpy pandas
python data/make_synthetic.py
python tests/test_e2e_memory.py
```
Runs every service in one process on an in-memory bus. The Kafka path runs with
`bash scripts/demo.sh` (first run on 26/11/2026).

## The three houses

| mRID | Submeters | Path |
|---|---|---|
| `_cn-house-001` | EV, heat pump | submetering → envelope |
| `_cn-house-002` | heat pump | submetering → envelope |
| `_cn-house-003` | none | NILM request → (stub) → empty envelope |

Synthetic data only; Pecan Street / REFIT can be fed through the same producer
(long CSV: `mrid,device,source,ts,value_kw`) but **must not be committed**.

## Moving to the real OET

1. `docker compose down` (mock core) and start FIT's stack.
2. Register our services in their `scripts/generate-certs.sh` (PASSWORDS array) and log it in `UPSTREAMS.toml`.
3. Adjust `common/schemas.py` to their topic schemas; replace `Measurement.Query` with their history mechanism.
4. Map households to CGMES ConnectivityNode mRIDs (the HMI matches on these).
5. `docker compose -f compose.openaiflex.yaml up -d --build` — unchanged.

## Licensing

- This repo (new foreground code): EUPL-1.2, per the consortium's draft open-source policy (final confirmation pending; LICENSE file to be added then).
- NILM model: lab background IP. Only the endpoint specification is declared, the code and weights stay private.
- Licensed datasets (Pecan Street): never in the repo or the images.
