# Data Black Box
### Intelligent Data Observability Platform for Solar Energy Data Pipelines

![Project](https://img.shields.io/badge/Project-Data%20Black%20Box-blue)
![Domain](https://img.shields.io/badge/Domain-Solar%20Energy-orange)
![Pipeline](https://img.shields.io/badge/Pipeline-Data%20Observability-green)
![Status](https://img.shields.io/badge/Status-Integrated%20Prototype-success)

## 1. Project Overview

**Data Black Box** is an intelligent data observability platform designed to monitor, validate, and improve the reliability of solar energy data pipelines.

Solar energy systems generate data from multiple sources, including sensors, inverters, weather stations, and power monitoring devices. These data streams may contain missing values, duplicates, invalid measurements, unexpected changes, or pipeline failures.

Data Black Box provides a centralized platform to monitor data quality, detect anomalies, analyze incidents, track data lineage, and validate recovery from data faults.

The platform integrates data ingestion, transformation, orchestration, quality monitoring, incident intelligence, and visualization into one workflow.

## 2. Problem Statement

Solar energy analytics depend on accurate and reliable operational data.

However, data pipelines can experience problems such as:

- Missing or NULL sensor readings.
- Duplicate records.
- Invalid or negative power measurements.
- Unexpected data volume changes.
- Incorrect sensor calibration values.
- Data type corruption.
- Pipeline execution failures.
- Delayed or incomplete data processing.

Without proper observability, these problems may remain undetected and affect downstream analytics and decision-making.

Data Black Box addresses these challenges by providing automated monitoring, data quality validation, anomaly detection, incident analysis, and recovery acceptance checks.

## 3. Project Objectives

The main objectives are to:

1. Build an integrated solar energy data pipeline.
2. Ingest streaming data using Apache Kafka.
3. Transform raw data into structured analytical datasets using Apache Spark.
4. Orchestrate pipeline execution using Apache Airflow.
5. Monitor data quality and detect anomalies.
6. Analyze incidents and investigate possible root causes.
7. Track data lineage and downstream impact.
8. Simulate data faults and validate detection capabilities.
9. Visualize pipeline health and operational metrics through Grafana.

## 4. System Architecture

The platform follows a layered data architecture.

```text
              Solar Energy Data Sources
                         |
                         v
                  Apache Kafka
                         |
                         v
                   Bronze Layer
                  Raw Data Storage
                         |
                         v
                    Apache Spark
                         |
                         v
                   Silver Layer
              Cleaned and Validated Data
                         |
                         v
                    Gold Layer
               Analytical Data Products
                         |
             +-----------+-----------+
             |           |           |
             v           v           v
        Data Quality  Lineage     Incident
        Monitoring    Tracking   Intelligence
             |           |           |
             +-----------+-----------+
                         |
                         v
                  Apache Airflow
                Workflow Orchestration
                         |
                         v
                     PostgreSQL
                Observability Metadata
                         |
                         v
                      Grafana
              Monitoring and Dashboards
```

## 5. Technology Stack

| Technology | Purpose |
|---|---|
| Apache Kafka | Streaming data ingestion and messaging |
| Apache Spark | Data transformation and ETL processing |
| Apache Airflow | Workflow orchestration and scheduling |
| PostgreSQL | Relational storage and observability metadata |
| Grafana | Monitoring and visualization |
| Docker | Containerized services and deployment |
| Python | Data processing, testing, and integration |
| SQL | Data queries and metadata operations |
| YAML / JSON | Configuration and metadata definitions |

## 6. Data Pipeline

The platform uses a Bronze, Silver, and Gold data architecture.

### Bronze Layer
Stores incoming raw data from streaming sources.

Its purpose is to preserve the original ingested records for downstream processing and investigation.

### Silver Layer
Processes and cleans the raw data.

Typical operations include:
- Data validation.
- Handling missing values.
- Type validation.
- Duplicate checks.
- Data transformation.

### Gold Layer
Provides analytical datasets prepared for reporting and solar energy analysis.

The Gold layer supports downstream analytics and visualization.

## 7. Workflow Orchestration

Apache Airflow coordinates the integrated pipeline through the main DAG:

`data_black_box_pipeline`

The workflow includes the following tasks:

1. `publish_etl`
2. `run_data_quality`
3. `apply_sara_migrations`
4. `record_etl_execution_evidence`
5. `load_lineage`
6. `process_incidents`
7. `acceptance_gate`

These tasks coordinate ETL execution, data quality validation, metadata migrations, lineage processing, incident analysis, and acceptance checks.

The integrated workflow has been executed successfully, with all seven tasks reaching the Success state in the verified run.

**Airflow UI:** `http://localhost:8081`

## 8. Data Quality and Anomaly Detection

The Data Quality component checks datasets for potential data problems.

Supported validation scenarios include:

- NULL or missing sensor values.
- Out-of-range measurements.
- Negative power readings.
- Duplicate records.
- Unexpected data volume changes.
- Invalid data types.

The platform records data quality results and supports anomaly detection for identifying suspicious measurements and data patterns.

## 9. Fault Injection and Testing

Fault injection is used to simulate realistic data pipeline problems and evaluate the platform's detection and acceptance capabilities.

The project includes seven documented fault injection scenarios:

| Scenario | Simulated Fault | Expected Detection |
|---|---|---|
| `drill_inverter_outage` | Inverter outage | Volume drop |
| `drill_irradiation_calibration` | Incorrect irradiation sensor calibration | Out-of-range values |
| `drill_negative_power` | Negative power readings | Out-of-range values |
| `drill_partial_load` | Partial data loading | Volume drop |
| `drill_producer_replay` | Replayed producer messages | Duplicate records |
| `drill_sensor_nulls` | NULL sensor readings | NULL injection |
| `drill_text_in_numeric` | Text in a numeric field | Type corruption |

**Recorded test results: 7 PASS out of 7 documented scenarios.**

An additional sensor NULL detection test was evaluated on a test database. The expected anomaly was detected successfully.

> Important: Fault injection and destructive testing must only be performed against designated test databases. Do not run fault injection against the primary production or source database.

## 10. Incident Intelligence

The Incident Intelligence component supports operational investigation and understanding of data pipeline failures.

Its capabilities include:

- Incident processing.
- Root cause analysis support.
- Dataset lineage tracking.
- Downstream impact analysis.
- Incident evidence and metadata management.
- Notifications and incident-related information.

The objective is to help users understand not only that a data problem occurred, but also which datasets and downstream processes may be affected.

## 11. Data Lineage

Data lineage describes how data moves through the platform and how datasets depend on one another.

The project includes a lineage configuration with 14 logical dataset relationships.

Lineage information supports:

- Understanding upstream dependencies.
- Identifying downstream datasets.
- Investigating data issues.
- Assessing potential impact.
- Supporting root cause analysis.

## 12. Grafana Monitoring

Grafana provides a visual monitoring interface for the platform.

The project includes four dashboards:

### 01 — Data Health
Provides an overview of dataset health, data quality anomalies, and pipeline monitoring indicators.

### 02 — Incidents & Root Cause
Supports incident monitoring and investigation.

### 03 — Lineage & Blast Radius
Visualizes dataset dependencies and potential downstream impact.

### 04 — Solar Production (Gold)
Provides a monitoring view for analytical solar production data.

**Grafana UI:** `http://localhost:3000`

Note: The Grafana datasource has been verified as connected. Some Data Health dashboard panels have displayed `No data` during verification and require further query or data-source validation.

## 13. Running the Project

The platform uses Docker-based services for local development and integration.

### Prerequisites

- Docker Desktop.
- Docker Compose.
- Git.
- A compatible Python environment for components that require local execution.

### Start the Services

From the project root directory, where the Docker Compose configuration is located, run:

```bash
docker compose up -d --build
```

Check the running containers:

```bash
docker compose ps
```

To stop the services:

```bash
docker compose down
```

Use the configuration and environment templates provided with the project. Create your own local environment files where required.

**Never commit passwords, API tokens, private keys, or real environment secrets to the repository.**

### Local Service Interfaces

| Service | Local Address |
|---|---|
| Airflow | http://localhost:8081 |
| Grafana | http://localhost:3000 |

Other infrastructure services are configured through the project's Docker Compose and application configuration files.

The exact service credentials and configuration depend on the local environment.

## 14. Project Structure

The repository is organized into functional components.

```text
Data-Black-Box/
│
├── AirflowSetup/
│   └── dags/
│       └── data_black_box_pipeline.py
│
├── ETL/
│   └── Spark transformation and ETL components
│
├── fault_injector/
│   └── Fault simulation and acceptance testing
│
├── incident_intelligence/
│   └── Incident processing, lineage, and analysis
│
├── docker-compose.yml
│
├── README.md
│
└── .gitignore
```

Additional directories contain supporting configurations, tests, database scripts, dashboards, and integration components.

## 15. Team Contributions

The project was developed collaboratively, with responsibilities distributed across the team.

| Team Member | Responsibility |
|---|---|
| Shahd | Kafka Bronze ingestion |
| Arwa | Spark Silver/Gold ETL |
| Hana | Data Quality |
| Sara | Incident Intelligence, lineage, root cause analysis, impact analysis, incidents, and notifications |
| Rahma | Airflow orchestration, system integration, and final delivery |
| Menna | Fault injection, chaos acceptance, recovery validation, and Grafana |

## 16. Verification and Current Status

The following integration checks have been completed:

- Docker-based infrastructure services verified as running.
- Kafka and PostgreSQL services verified.
- Airflow services verified.
- Main Airflow DAG executed successfully.
- All seven DAG tasks reached Success in the verified execution.
- Seven documented fault injection scenarios recorded as PASS.
- Sensor NULL anomaly detection verified on a test database.
- Grafana datasource connection verified.
- Four Grafana dashboards created.
- Fourteen logical lineage relationships configured.

Some monitoring panels still require additional query and data validation.

The project is an integrated prototype intended for local demonstration and further development. Localhost addresses are not public deployment URLs.

## 17. Future Enhancements

Potential future improvements include:

- Deploying the platform to a public or cloud environment.
- Improving Grafana query coverage and dashboard accuracy.
- Expanding automated recovery and validation workflows.
- Adding more anomaly detection algorithms.
- Enhancing incident notifications.
- Improving scalability and production deployment.
- Adding authentication, authorization, and operational security controls.
- Expanding automated integration and regression testing.

## 18. Conclusion

Data Black Box demonstrates an integrated approach to data observability for solar energy pipelines.

By combining streaming ingestion, ETL processing, workflow orchestration, data quality monitoring, incident intelligence, lineage tracking, fault injection, and visualization, the platform helps improve the reliability and trustworthiness of solar energy analytics.

**Data Black Box — Reliable Data. Intelligent Monitoring. Trusted Solar Analytics.**
Do not create a second independent copy of this configuration.

## Security

Database credentials must be supplied through environment configuration.
Never store passwords, tokens, or Telegram secrets in source code.
