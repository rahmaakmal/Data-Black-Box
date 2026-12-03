# Grafana — Data Black Box dashboards

**Owner:** Menna · **Reads:** `obs.*` (Hana, Sara, Menna), `gold.*`, `silver.*`, `bronze.*` (Shahd, Arwa)

Four provisioned dashboards (folder **Data Black Box**) on top of the project PostgreSQL:

| # | Dashboard (uid) | Answers | Main sources |
|---|---|---|---|
| 01 | **Data Health** (`dbb-data-health`) | Which datasets are healthy right now? What broke, when, and how badly? | `obs.dataset_runs`, `obs.anomalies`, `obs.dataset_metrics`, live Bronze/Silver counts |
| 02 | **Incidents & Root Cause** (`dbb-incidents`) | What incidents are open, what is the root cause, what is impacted, who was alerted? | `obs.incidents`, `incident_anomalies`, `incident_rca_*`, `incident_impact`, `incident_status_history`, `notification_outbox`, `fault_injections` |
| 03 | **Lineage & Blast Radius** (`dbb-lineage`) | How does data flow Bronze → Silver → Gold, which node is red, how far does an incident spread? | `obs.lineage_edges` + Node Graph, `obs.incident_impact`, `obs.etl_execution_runs` |
| 04 | **Solar Production (Gold)** (`dbb-solar-production`) | Business KPIs (yield, power, irradiation, efficiency, inverters) — **and can I trust them?** | `gold.*`, `silver.rejected_records`, `obs.v_gold_trust` |

The project's "Dashboard became incorrect" story is visible end to end: a fault
injected in Bronze turns the dataset red in **01**, opens an incident with RCA and
impact in **02**, colours the blast radius in **03**, and flips the *Gold data trust*
banner in **04** from `TRUSTED` to `N open incident(s)`. Every dashboard also shows
injected faults as purple annotation regions.

## Files

```
grafana/
├── docker-compose.grafana.yml      Grafana service on the project network
├── .env.example                    copy to .env (never commit .env)
├── provisioning/
│   ├── datasources/postgres.yaml   datasource uid dbb-postgres (env-driven)
│   └── dashboards/dashboards.yaml  file provider -> folder "Data Black Box"
├── dashboards/                     01..04 *.json (generated, committed)
├── build_dashboards.py             single source of truth for all panels
├── sql/
│   ├── 010_grafana_reader.sql      read-only role grafana_reader (+ default privileges)
│   └── 011_grafana_views.sql       7 reporting views obs.v_*
└── tests/test_dashboards.py        static checks + executes every panel query
```

## Setup (once)

Run from `Documents/` against the project database (container
`arwa_shahd_integrated-postgres-1`, database `bronze_db_incident_it_20261201`):

```bash
# 0. the tables the views read must exist (normally already true after one pipeline run)
python fault_injector/inject.py init          # creates obs.fault_injections (+ rows)

# 1. read-only role for Grafana (run as the database owner, e.g. shahd)
docker exec -i arwa_shahd_integrated-postgres-1 \
  psql -U shahd -d bronze_db_incident_it_20261201 \
  -v reader_password="'CHANGE_ME'" -v owner_role=shahd -f - < grafana/sql/010_grafana_reader.sql

# 2. reporting views
docker exec -i arwa_shahd_integrated-postgres-1 \
  psql -U shahd -d bronze_db_incident_it_20261201 -f - < grafana/sql/011_grafana_views.sql

# 3. start Grafana
cd grafana
cp .env.example .env            # set GF_ADMIN_PASSWORD and GRAFANA_PG_PASSWORD (= CHANGE_ME above)
docker compose --env-file .env -f docker-compose.grafana.yml up -d
# -> http://localhost:3000  (admin / GF_ADMIN_PASSWORD)
```

> **Why default privileges?** Arwa's ETL publishes Silver/Gold with an atomic
> table swap, so every run creates *new* tables. `010_grafana_reader.sql` uses
> `ALTER DEFAULT PRIVILEGES FOR ROLE shahd`, so the new tables are readable by
> Grafana automatically. This was verified: all panel queries still pass as
> `grafana_reader` after several ETL publishes.

If the Postgres container or network has another name on your machine, change
`DBB_PG_HOST` / `PROJECT_NETWORK` in `grafana/.env`.

## Variables

* **01 Data Health:** `layer`, `dataset`, `run_scope` (`all` / `pipeline` / `drills` — hide or isolate fault-drill runs, whose run_id starts with `fault-`).
* **02 Incidents:** `incident` (click any incident id in the table to select it), `status`, `origin` (`pipeline` / `drill`).
* **03 Lineage:** `incident` for the blast-radius graph.
* **04 Solar Production:** `plant`. Default time range is the dataset period (2020‑05‑15 → 2020‑06‑17).

## Changing panels

Edit `build_dashboards.py`, then:

```bash
python grafana/build_dashboards.py
python -m pytest grafana/tests -q          # static checks (no DB needed)
DB_HOST=... DB_NAME=... DB_USER=grafana_reader DB_PASSWORD=... python -m pytest grafana/tests -q
```

The live test executes **every panel, variable and annotation query** (65 queries)
with Grafana-style macro substitution, as the read-only user.

## Verification recorded (2026-12-02)

* Local PostgreSQL 16 with the full Kaggle dataset loaded through Shahd's Bronze DDL,
  Arwa's real Spark ETL (`--write`), Hana's DQ engine and Sara's migrations 002–007.
* `python -m pytest grafana/tests` as `grafana_reader`: **73 passed** (8 static + 65 live SQL).
* `docker compose -f docker-compose.grafana.yml config`: valid.
* Not verified here: rendering inside a running Grafana container (no Docker daemon
  in the build environment). Panel types used are standard in Grafana 11
  (stat, table, timeseries, state-timeline, barchart, bargauge, piechart, nodeGraph).
