#!/usr/bin/env python3
"""Generate the four Data Black Box Grafana dashboards (owner: Menna).

    python build_dashboards.py          # writes dashboards/*.json

The JSON files are committed too, so Grafana works without running this
script; edit the panels here and regenerate to keep all dashboards consistent.

Dashboards
  01 Data Health        - DQ status of every dataset, anomalies, trends, reconciliation
  02 Incidents          - incident list, RCA candidates, impact, history, alerts, fault lab
  03 Lineage            - Node Graph of the pipeline coloured by health + incident blast radius
  04 Solar Production   - business Gold KPIs with a data-trust banner
"""

from __future__ import annotations

import json
from pathlib import Path

OUT = Path(__file__).resolve().parent / "dashboards"
DS = {"type": "grafana-postgresql-datasource", "uid": "dbb-postgres"}

STATUS_MAPPINGS = [{
    "type": "value",
    "options": {
        "clean": {"color": "green", "text": "clean", "index": 0},
        "anomaly": {"color": "red", "text": "anomaly", "index": 1},
        "error": {"color": "orange", "text": "error", "index": 2},
        "never_run": {"color": "text", "text": "never run", "index": 3},
        "0": {"color": "green", "text": "clean", "index": 4},
        "1": {"color": "red", "text": "anomaly", "index": 5},
        "2": {"color": "orange", "text": "error", "index": 6},
        "3": {"color": "text", "text": "never run", "index": 7},
    },
}]
SEVERITY_MAPPINGS = [{
    "type": "value",
    "options": {
        "critical": {"color": "dark-red", "index": 0},
        "high": {"color": "red", "index": 1},
        "medium": {"color": "orange", "index": 2},
        "low": {"color": "yellow", "index": 3},
    },
}]
INCIDENT_STATUS_MAPPINGS = [{
    "type": "value",
    "options": {
        "open": {"color": "red", "index": 0},
        "acknowledged": {"color": "orange", "index": 1},
        "investigating": {"color": "yellow", "index": 2},
        "resolved": {"color": "green", "index": 3},
        "suppressed": {"color": "text", "index": 4},
        "active": {"color": "red", "index": 5},
        "reset": {"color": "green", "index": 6},
        "reset_partial": {"color": "orange", "index": 7},
        "PASS": {"color": "green", "index": 8},
        "FAIL": {"color": "red", "index": 9},
        "pending": {"color": "yellow", "index": 10},
        "sent": {"color": "green", "index": 11},
        "dead": {"color": "red", "index": 12},
        "processing": {"color": "blue", "index": 13},
        "cancelled": {"color": "text", "index": 14},
    },
}]


# ----------------------------------------------------------------- builders

class Layout:
    """Places panels left-to-right on Grafana's 24-column grid."""

    def __init__(self):
        self.x = 0
        self.y = 0
        self.row_h = 0
        self.next_id = 1

    def place(self, w: int, h: int) -> dict:
        if self.x + w > 24:
            self.newline()
        pos = {"x": self.x, "y": self.y, "w": w, "h": h}
        self.x += w
        self.row_h = max(self.row_h, h)
        return pos

    def newline(self):
        self.y += self.row_h
        self.x = 0
        self.row_h = 0

    def pid(self) -> int:
        pid = self.next_id
        self.next_id += 1
        return pid


def target(sql: str, ref: str = "A", fmt: str = "table") -> dict:
    return {"refId": ref, "datasource": DS, "editorMode": "code", "rawQuery": True,
            "format": fmt, "rawSql": " ".join(sql.split())}


def panel(lay: Layout, ptype: str, title: str, w: int, h: int, targets: list,
          description: str = "", options: dict | None = None,
          defaults: dict | None = None, overrides: list | None = None,
          transformations: list | None = None) -> dict:
    return {
        "id": lay.pid(), "type": ptype, "title": title, "description": description,
        "datasource": DS, "gridPos": lay.place(w, h), "targets": targets,
        "options": options or {},
        "fieldConfig": {"defaults": defaults or {}, "overrides": overrides or []},
        "transformations": transformations or [],
    }


def row(lay: Layout, title: str) -> dict:
    lay.newline()
    p = {"id": lay.pid(), "type": "row", "title": title, "collapsed": False,
         "gridPos": {"x": 0, "y": lay.y, "w": 24, "h": 1}, "panels": []}
    lay.y += 1
    return p


def stat(lay, title, sql, w=4, h=4, unit="short", thresholds=None, mappings=None,
         description="", color_mode="background", text_mode="auto", graph=False):
    return panel(
        lay, "stat", title, w, h, [target(sql)], description,
        options={"reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
                 "colorMode": color_mode, "graphMode": "area" if graph else "none",
                 "textMode": text_mode, "justifyMode": "center", "orientation": "auto"},
        defaults={"unit": unit, "mappings": mappings or [],
                  "color": {"mode": "thresholds"},
                  "thresholds": {"mode": "absolute",
                                 "steps": thresholds or [{"color": "blue", "value": None}]}},
    )


def table(lay, title, sql, w=24, h=8, description="", overrides=None, sort=None, links=None):
    defaults = {"custom": {"align": "auto", "cellOptions": {"type": "auto"}, "filterable": True}}
    if links:
        defaults["links"] = links
    opts = {"showHeader": True, "cellHeight": "sm", "footer": {"show": False}}
    if sort:
        opts["sortBy"] = [{"displayName": sort[0], "desc": sort[1]}]
    return panel(lay, "table", title, w, h, [target(sql)], description, options=opts,
                 defaults=defaults, overrides=overrides or [])


def color_col(name: str, mappings: list) -> dict:
    return {"matcher": {"id": "byName", "options": name},
            "properties": [{"id": "mappings", "value": mappings},
                           {"id": "custom.cellOptions", "value": {"type": "color-background",
                                                                 "mode": "basic"}}]}


def timeseries(lay, title, sql, w=12, h=8, unit="short", description="", bars=False,
               stack=False, thresholds=None, overrides=None, fmt="time_series", show_threshold=False):
    custom = {"drawStyle": "bars" if bars else "line", "lineWidth": 2,
              "fillOpacity": 60 if bars else 12, "pointSize": 5, "showPoints": "auto",
              "spanNulls": False, "stacking": {"mode": "normal" if stack else "none", "group": "A"},
              "axisPlacement": "auto", "barAlignment": 0}
    if show_threshold:
        custom["thresholdsStyle"] = {"mode": "line+area"}
    return panel(
        lay, "timeseries", title, w, h, [target(sql, fmt=fmt)], description,
        options={"legend": {"displayMode": "table", "placement": "bottom",
                            "calcs": ["lastNotNull", "max"], "showLegend": True},
                 "tooltip": {"mode": "multi", "sort": "desc"}},
        defaults={"unit": unit, "custom": custom, "color": {"mode": "palette-classic"},
                  "thresholds": {"mode": "absolute",
                                 "steps": thresholds or [{"color": "green", "value": None}]}},
        overrides=overrides or [],
    )


def dashboard(uid, title, description, panels, templating=None, time=None, tags=None,
              annotations=None, refresh="30s", links=None):
    return {
        "uid": uid, "title": title, "description": description,
        "tags": ["data-black-box"] + (tags or []),
        "timezone": "browser", "editable": True, "graphTooltip": 1,
        "schemaVersion": 39, "version": 1, "refresh": refresh,
        "time": time or {"from": "now-24h", "to": "now"},
        "timepicker": {}, "fiscalYearStartMonth": 0, "liveNow": False,
        "templating": {"list": templating or []},
        "annotations": {"list": [{
            "builtIn": 1, "datasource": {"type": "grafana", "uid": "-- Grafana --"},
            "enable": True, "hide": True, "iconColor": "rgba(0, 211, 255, 1)",
            "name": "Annotations & Alerts", "type": "dashboard"}] + (annotations or [])},
        "links": links or [],
        "panels": panels,
    }


def query_var(name, label, sql, multi=True, include_all=True, current_all=True, hide=0):
    v = {"name": name, "label": label, "type": "query", "datasource": DS,
         "query": sql, "definition": sql, "refresh": 2, "sort": 1,
         "multi": multi, "includeAll": include_all, "hide": hide, "options": [],
         "regex": "", "skipUrlSync": False}
    if current_all and include_all:
        v["current"] = {"selected": True, "text": ["All"], "value": ["$__all"]}
    return v


def custom_var(name, label, options, default):
    return {"name": name, "label": label, "type": "custom", "query": ",".join(options),
            "multi": False, "includeAll": False, "hide": 0, "skipUrlSync": False,
            "current": {"selected": True, "text": default, "value": default},
            "options": [{"selected": o == default, "text": o, "value": o} for o in options]}


FAULT_ANNOTATION = {
    "name": "Injected faults", "datasource": DS, "enable": True, "iconColor": "purple",
    "target": target("SELECT time, time_end AS timeend, text, tags FROM obs.v_fault_annotations "
                     "WHERE $__timeFilter(time) OR (time < $__timeTo() AND time_end > $__timeFrom())"),
}

DASH_LINKS = [{"asDropdown": False, "icon": "external link", "includeVars": False,
               "keepTime": False, "tags": ["data-black-box"], "targetBlank": False,
               "title": "Data Black Box", "type": "dashboards"}]

RUN_SCOPE = ("('${run_scope}' = 'all' OR ('${run_scope}' = 'drills') = (r.run_id LIKE 'fault-%'))")


# ===================================================================== 01
def data_health() -> dict:
    lay = Layout()
    P = []
    P.append(row(lay, "Current health (latest Data Quality run per dataset)"))
    P.append(stat(lay, "Healthy datasets",
                  "SELECT count(*) FILTER (WHERE status='clean') || ' / ' || count(*) AS healthy "
                  "FROM obs.v_dataset_latest_status WHERE layer IN (${layer:sqlstring})",
                  thresholds=[{"color": "green", "value": None}], text_mode="value",
                  description="Datasets whose most recent DQ run was clean."))
    P.append(stat(lay, "Datasets with anomalies",
                  "SELECT count(*) FROM obs.v_dataset_latest_status WHERE status='anomaly' "
                  "AND layer IN (${layer:sqlstring})",
                  thresholds=[{"color": "green", "value": None}, {"color": "red", "value": 1}]))
    P.append(stat(lay, "Datasets in engine error",
                  "SELECT count(*) FROM obs.v_dataset_latest_status WHERE status='error' "
                  "AND layer IN (${layer:sqlstring})",
                  thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1}]))
    P.append(stat(lay, "Anomalies in time range",
                  f"SELECT count(*) FROM obs.anomalies a JOIN obs.datasets d USING (dataset_id) "
                  f"JOIN obs.dataset_runs r ON r.run_id=a.run_id AND r.dataset_id=a.dataset_id "
                  f"WHERE $__timeFilter(a.detected_at) AND d.layer IN (${{layer:sqlstring}}) AND {RUN_SCOPE}",
                  thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1}]))
    P.append(stat(lay, "Last DQ run",
                  "SELECT max(finished_at) AS last_run FROM obs.dataset_runs",
                  unit="dateTimeFromNow", color_mode="none"))
    P.append(stat(lay, "Active injected faults",
                  "SELECT count(*) FROM obs.fault_injections WHERE status IN ('active','reset_partial')",
                  thresholds=[{"color": "green", "value": None}, {"color": "purple", "value": 1}],
                  description="Faults currently applied by the Fault Injector (drills). "
                              "Anomalies while this is > 0 are expected."))

    P.append(table(
        lay, "Latest status per dataset",
        "SELECT name AS dataset, layer, status, anomaly_count AS anomalies, error_count AS errors, "
        "last_run_id AS last_run, last_checked_at, CASE WHEN last_run_is_drill THEN 'drill' "
        "ELSE 'pipeline' END AS run_kind FROM obs.v_dataset_latest_status "
        "WHERE layer IN (${layer:sqlstring}) AND name IN (${dataset:sqlstring}) "
        "ORDER BY status_code DESC, layer, name",
        w=12, h=12, overrides=[color_col("status", STATUS_MAPPINGS)]))
    st = panel(
        lay, "state-timeline", "Dataset status per DQ run", 12, 12,
        [target("SELECT r.finished_at AS time, d.name AS metric, CASE r.status WHEN 'clean' THEN 0 "
                "WHEN 'anomaly' THEN 1 ELSE 2 END AS value FROM obs.dataset_runs r JOIN obs.datasets d "
                f"USING (dataset_id) WHERE $__timeFilter(r.finished_at) AND d.name IN (${{dataset:sqlstring}}) "
                f"AND {RUN_SCOPE} ORDER BY 1", fmt="time_series")],
        "Each lane is a dataset; colour is the result of every DQ run (green clean, red anomaly, orange error).",
        options={"showValue": "never", "mergeValues": False, "alignValue": "left", "rowHeight": 0.85,
                 "legend": {"showLegend": False}, "tooltip": {"mode": "single"}},
        defaults={"mappings": STATUS_MAPPINGS, "color": {"mode": "thresholds"},
                  "thresholds": {"mode": "absolute", "steps": [
                      {"color": "green", "value": None}, {"color": "red", "value": 1},
                      {"color": "orange", "value": 2}]},
                  "custom": {"fillOpacity": 80, "lineWidth": 0}})
    P.append(st)

    P.append(row(lay, "Anomalies"))
    P.append(timeseries(
        lay, "Anomalies per DQ run by severity",
        "SELECT r.finished_at AS time, a.severity AS metric, count(*) AS value FROM obs.anomalies a "
        "JOIN obs.dataset_runs r ON r.run_id=a.run_id AND r.dataset_id=a.dataset_id "
        "JOIN obs.datasets d ON d.dataset_id=a.dataset_id "
        f"WHERE $__timeFilter(r.finished_at) AND d.name IN (${{dataset:sqlstring}}) AND {RUN_SCOPE} "
        "GROUP BY 1,2 ORDER BY 1", w=12, bars=True, stack=True,
        overrides=[{"matcher": {"id": "byName", "options": s},
                    "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]}
                   for s, c in (("critical", "dark-red"), ("high", "red"), ("medium", "orange"),
                                ("low", "yellow"))]))
    P.append(panel(
        lay, "barchart", "Anomalies by check type (time range)", 6, 8,
        [target("SELECT a.check_type, count(*) AS anomalies FROM obs.anomalies a "
                "JOIN obs.datasets d USING (dataset_id) JOIN obs.dataset_runs r ON r.run_id=a.run_id "
                f"AND r.dataset_id=a.dataset_id WHERE $__timeFilter(a.detected_at) AND d.name IN "
                f"(${{dataset:sqlstring}}) AND {RUN_SCOPE} GROUP BY 1 ORDER BY 2 DESC")],
        options={"orientation": "horizontal", "showValue": "always", "legend": {"showLegend": False},
                 "xTickLabelRotation": 0, "barWidth": 0.8},
        defaults={"color": {"mode": "fixed", "fixedColor": "orange"}}))
    P.append(panel(
        lay, "piechart", "Anomalies by layer (time range)", 6, 8,
        [target("SELECT d.layer AS metric, count(*) AS value FROM obs.anomalies a JOIN obs.datasets d "
                "USING (dataset_id) JOIN obs.dataset_runs r ON r.run_id=a.run_id AND r.dataset_id=a.dataset_id "
                f"WHERE $__timeFilter(a.detected_at) AND {RUN_SCOPE} GROUP BY 1")],
        options={"reduceOptions": {"values": True, "calcs": ["lastNotNull"], "fields": ""},
                 "pieType": "donut", "legend": {"displayMode": "table", "placement": "right",
                                                "values": ["value"], "showLegend": True},
                 "displayLabels": ["name", "value"]}))
    P.append(table(
        lay, "Recent anomalies",
        "SELECT a.detected_at, a.run_id, d.name AS dataset, a.check_type, a.column_name, a.severity, "
        "a.expected, a.actual, a.message FROM obs.anomalies a JOIN obs.datasets d USING (dataset_id) "
        "JOIN obs.dataset_runs r ON r.run_id=a.run_id AND r.dataset_id=a.dataset_id "
        f"WHERE $__timeFilter(a.detected_at) AND d.name IN (${{dataset:sqlstring}}) AND {RUN_SCOPE} "
        "ORDER BY a.detected_at DESC, a.anomaly_id DESC LIMIT 200",
        h=10, overrides=[color_col("severity", SEVERITY_MAPPINGS)]))

    P.append(row(lay, "Metric trends (from obs.dataset_metrics)"))
    P.append(timeseries(
        lay, "Row count per dataset",
        "SELECT m.measured_at AS time, d.name AS metric, m.metric_value AS value FROM obs.dataset_metrics m "
        "JOIN obs.datasets d USING (dataset_id) JOIN obs.dataset_runs r ON r.run_id=m.run_id AND "
        f"r.dataset_id=m.dataset_id WHERE m.metric_name='row_count' AND $__timeFilter(m.measured_at) "
        f"AND d.name IN (${{dataset:sqlstring}}) AND {RUN_SCOPE} ORDER BY 1"))
    P.append(timeseries(
        lay, "Worst column NULL rate per dataset",
        "SELECT m.measured_at AS time, d.name AS metric, max(m.metric_value) AS value "
        "FROM obs.dataset_metrics m JOIN obs.datasets d USING (dataset_id) JOIN obs.dataset_runs r "
        "ON r.run_id=m.run_id AND r.dataset_id=m.dataset_id WHERE m.metric_name='null_rate' AND "
        f"$__timeFilter(m.measured_at) AND d.name IN (${{dataset:sqlstring}}) AND {RUN_SCOPE} "
        "GROUP BY 1,2 ORDER BY 1", unit="percentunit", show_threshold=True,
        thresholds=[{"color": "transparent", "value": None}, {"color": "red", "value": 0.05}]))
    P.append(timeseries(
        lay, "Duplicate keys per dataset",
        "SELECT m.measured_at AS time, d.name AS metric, m.metric_value AS value FROM obs.dataset_metrics m "
        "JOIN obs.datasets d USING (dataset_id) JOIN obs.dataset_runs r ON r.run_id=m.run_id AND "
        f"r.dataset_id=m.dataset_id WHERE m.metric_name='duplicate_count' AND $__timeFilter(m.measured_at) "
        f"AND d.name IN (${{dataset:sqlstring}}) AND {RUN_SCOPE} ORDER BY 1", bars=True))
    P.append(timeseries(
        lay, "Average of key measurements (drift)",
        "SELECT m.measured_at AS time, d.name || ' · ' || m.column_name AS metric, m.metric_value AS value "
        "FROM obs.dataset_metrics m JOIN obs.datasets d USING (dataset_id) JOIN obs.dataset_runs r ON "
        "r.run_id=m.run_id AND r.dataset_id=m.dataset_id WHERE m.metric_name='avg' AND "
        "lower(m.column_name) IN ('dc_power','irradiation') AND $__timeFilter(m.measured_at) "
        f"AND d.name IN (${{dataset:sqlstring}}) AND {RUN_SCOPE} ORDER BY 1",
        description="Averages used by the distribution_drift checks."))

    P.append(row(lay, "Bronze → Silver reconciliation (live)"))
    P.append(table(
        lay, "Per topic: Bronze = Silver + Rejected ?",
        "WITH b AS (SELECT topic, count(*) n FROM bronze.bronze_records GROUP BY topic), "
        "s AS (SELECT topic, count(*) n FROM silver.generation_clean GROUP BY topic UNION ALL "
        "SELECT topic, count(*) FROM silver.weather_clean GROUP BY topic), "
        "r AS (SELECT topic, count(*) n FROM silver.rejected_records GROUP BY topic) "
        "SELECT b.topic, b.n AS bronze_rows, COALESCE(s.n,0) AS silver_rows, COALESCE(r.n,0) AS rejected_rows, "
        "b.n - COALESCE(s.n,0) - COALESCE(r.n,0) AS difference, CASE WHEN b.n = COALESCE(s.n,0)+COALESCE(r.n,0) "
        "THEN 'balanced' ELSE 'out of sync' END AS reconciliation FROM b LEFT JOIN s USING (topic) "
        "LEFT JOIN r USING (topic) ORDER BY b.topic",
        w=16, h=7,
        description="Live counts. 'out of sync' right after an injection is expected until the ETL re-runs.",
        overrides=[color_col("reconciliation", [{"type": "value", "options": {
            "balanced": {"color": "green", "index": 0}, "out of sync": {"color": "orange", "index": 1}}}])]))
    P.append(table(
        lay, "Rejected records by reason",
        "SELECT topic, reject_reason, count(*) AS rows FROM silver.rejected_records GROUP BY 1,2 ORDER BY 3 DESC",
        w=8, h=7))

    tmpl = [
        query_var("layer", "Layer", "SELECT DISTINCT layer FROM obs.datasets ORDER BY 1"),
        query_var("dataset", "Dataset", "SELECT name FROM obs.datasets WHERE layer IN (${layer:sqlstring}) ORDER BY name"),
        custom_var("run_scope", "Runs", ["all", "pipeline", "drills"], "all"),
    ]
    return dashboard("dbb-data-health", "Data Black Box · 01 Data Health",
                     "Data Quality status of every Bronze/Silver/Gold dataset (Hana's obs tables).",
                     P, tmpl, tags=["data-quality"], annotations=[FAULT_ANNOTATION], links=DASH_LINKS)


# ===================================================================== 02
def incidents() -> dict:
    lay = Layout()
    P = []
    P.append(row(lay, "Incident overview"))
    P.append(stat(lay, "Open incidents",
                  "SELECT count(*) FROM obs.incidents WHERE status IN ('open','acknowledged','investigating')",
                  thresholds=[{"color": "green", "value": None}, {"color": "red", "value": 1}]))
    P.append(stat(lay, "Open critical / high",
                  "SELECT count(*) FROM obs.incidents WHERE status IN ('open','acknowledged','investigating') "
                  "AND severity IN ('critical','high')",
                  thresholds=[{"color": "green", "value": None}, {"color": "dark-red", "value": 1}]))
    P.append(stat(lay, "Opened in time range",
                  "SELECT count(*) FROM obs.incidents WHERE $__timeFilter(first_seen_at)"))
    P.append(stat(lay, "Resolved in time range",
                  "SELECT count(*) FROM obs.incidents WHERE status='resolved' AND $__timeFilter(resolved_at)",
                  thresholds=[{"color": "green", "value": None}]))
    P.append(stat(lay, "Mean time to resolve",
                  "SELECT COALESCE(avg(EXTRACT(EPOCH FROM resolved_at - first_seen_at)), 0) AS mttr "
                  "FROM obs.incidents WHERE status='resolved' AND $__timeFilter(resolved_at)",
                  unit="s", color_mode="none"))
    P.append(stat(lay, "Alerts pending delivery",
                  "SELECT count(*) FROM obs.notification_outbox WHERE status IN ('pending','processing')",
                  thresholds=[{"color": "green", "value": None}, {"color": "yellow", "value": 1}],
                  description="Telegram notifications waiting in Sara's outbox."))

    P.append(table(
        lay, "Incidents (click an ID to inspect it below)",
        "SELECT incident_id, title, severity, status, root_dataset, evidence_score, occurrence_count, "
        "impacted_datasets, origin, drill_scenario, first_seen_at, last_seen_at, resolved_at "
        "FROM obs.v_incident_overview WHERE ($__timeFilter(last_seen_at) OR status IN "
        "('open','acknowledged','investigating')) AND status IN (${status:sqlstring}) "
        "AND origin IN (${origin:sqlstring}) ORDER BY (status IN ('open','acknowledged','investigating')) DESC, "
        "severity_rank DESC, last_seen_at DESC LIMIT 300",
        h=11,
        overrides=[color_col("severity", SEVERITY_MAPPINGS), color_col("status", INCIDENT_STATUS_MAPPINGS),
                   {"matcher": {"id": "byName", "options": "incident_id"},
                    "properties": [{"id": "links", "value": [{
                        "title": "Inspect incident ${__value.raw}",
                        "url": "/d/dbb-incidents/?var-incident=${__value.raw}&${__url_time_range}"}]}]}]))

    P.append(timeseries(
        lay, "Incidents opened by severity", "SELECT date_trunc('hour', first_seen_at) AS time, severity AS metric, "
        "count(*) AS value FROM obs.incidents WHERE $__timeFilter(first_seen_at) GROUP BY 1,2 ORDER BY 1",
        w=12, bars=True, stack=True,
        overrides=[{"matcher": {"id": "byName", "options": s},
                    "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": c}}]}
                   for s, c in (("critical", "dark-red"), ("high", "red"), ("medium", "orange"),
                                ("low", "yellow"))]))
    P.append(panel(
        lay, "bargauge", "Incidents by root dataset (time range)", 12, 8,
        [target("SELECT root_dataset AS metric, count(*) AS value FROM obs.v_incident_overview "
                "WHERE $__timeFilter(first_seen_at) GROUP BY 1 ORDER BY 2 DESC")],
        options={"orientation": "horizontal", "displayMode": "gradient", "showUnfilled": True,
                 "reduceOptions": {"values": True, "calcs": ["lastNotNull"], "fields": ""}},
        defaults={"color": {"mode": "continuous-YlRd"}, "min": 0}))

    P.append(row(lay, "Selected incident: $incident"))
    P.append(table(
        lay, "Incident summary",
        "SELECT incident_id, title, severity, status, root_dataset, evidence_score, occurrence_count, "
        "evidence_count, impacted_datasets, origin, fault_key, round(open_minutes::numeric,1) AS open_minutes, "
        "first_seen_at, resolved_at FROM obs.v_incident_overview WHERE incident_id = NULLIF('${incident:raw}', '')::bigint",
        h=4, overrides=[color_col("severity", SEVERITY_MAPPINGS),
                        color_col("status", INCIDENT_STATUS_MAPPINGS)]))
    P.append(table(
        lay, "Evidence (anomaly snapshots)",
        "SELECT ia.detected_at, ia.source_run_id AS run_id, d.name AS dataset, ia.check_type, ia.column_name, "
        "ia.severity, ia.expected, ia.actual, ia.relationship_type, ia.is_current FROM obs.incident_anomalies ia "
        "JOIN obs.datasets d ON d.dataset_id = ia.source_dataset_id WHERE ia.incident_id = NULLIF('${incident:raw}', '')::bigint "
        "ORDER BY ia.detected_at DESC", w=12, h=8,
        overrides=[color_col("severity", SEVERITY_MAPPINGS)]))
    P.append(table(
        lay, "Root-cause candidates (latest RCA assessment)",
        "WITH a AS (SELECT assessment_id, run_id, created_at FROM obs.incident_rca_assessments "
        "WHERE incident_id = NULLIF('${incident:raw}', '')::bigint ORDER BY created_at DESC, assessment_id DESC LIMIT 1) "
        "SELECT c.evidence_rank AS rank, c.dataset_name, c.evidence_score, c.depth, c.max_severity, "
        "array_to_string(c.check_types, ', ') AS checks, c.run_anomaly_count AS anomalies, a.run_id "
        "FROM a JOIN obs.incident_rca_candidates c USING (assessment_id) ORDER BY c.evidence_rank",
        w=12, h=8,
        description="Upstream datasets with anomalies in the same run, scored by Sara's RCA engine. "
                    "Empty means the incident dataset itself is the most upstream evidence."))
    P.append(table(
        lay, "Downstream impact",
        "SELECT ii.impact_depth AS depth, d.name AS dataset, d.layer, ii.physical_status, "
        "ii.lineage_path::text AS lineage_path, ii.impact_reason, ii.calculated_at FROM obs.incident_impact ii "
        "JOIN obs.datasets d ON d.dataset_id = ii.dataset_id WHERE ii.incident_id = NULLIF('${incident:raw}', '')::bigint "
        "ORDER BY ii.impact_depth, d.name", w=12, h=8))
    P.append(table(
        lay, "Status history (audit trail)",
        "SELECT changed_at, previous_status, new_status, changed_by, change_reason FROM obs.incident_status_history "
        "WHERE incident_id = NULLIF('${incident:raw}', '')::bigint ORDER BY changed_at, status_history_id", w=12, h=8,
        overrides=[color_col("new_status", INCIDENT_STATUS_MAPPINGS)]))

    P.append(row(lay, "Alerts (Telegram outbox)"))
    P.append(panel(
        lay, "piechart", "Notification status", 6, 8,
        [target("SELECT status AS metric, count(*) AS value FROM obs.notification_outbox "
                "WHERE $__timeFilter(created_at) GROUP BY 1")],
        options={"reduceOptions": {"values": True, "calcs": ["lastNotNull"], "fields": ""},
                 "pieType": "donut", "legend": {"displayMode": "table", "placement": "right",
                                                "values": ["value"], "showLegend": True}}))
    P.append(table(
        lay, "Recent notifications",
        "SELECT created_at, incident_id, event_type, recipient_key, status, attempt_count, sent_at, "
        "left(last_error, 120) AS last_error FROM obs.notification_outbox WHERE $__timeFilter(created_at) "
        "ORDER BY created_at DESC LIMIT 100", w=18, h=8,
        overrides=[color_col("status", INCIDENT_STATUS_MAPPINGS)]))

    P.append(row(lay, "Fault lab (controlled drills by the Fault Injector)"))
    P.append(table(
        lay, "Injected faults",
        "SELECT injected_at, fault_key, scenario, fault_type, dataset_name, mode, affected_rows, status, "
        "evaluation->>'verdict' AS verdict, evaluation->>'detection' AS detection, "
        "evaluation->>'root_cause' AS root_cause, evaluation->>'recovery' AS recovery, reset_at, injected_by "
        "FROM obs.fault_injections WHERE $__timeFilter(injected_at) OR status <> 'reset' "
        "ORDER BY injected_at DESC LIMIT 100", h=9,
        overrides=[color_col("status", INCIDENT_STATUS_MAPPINGS), color_col("verdict", INCIDENT_STATUS_MAPPINGS)]))

    tmpl = [
        query_var("incident", "Incident",
                  "SELECT incident_id AS __value, '#' || incident_id || ' ' || left(title, 70) AS __text "
                  "FROM obs.incidents ORDER BY incident_id DESC LIMIT 300",
                  multi=False, include_all=False, current_all=False),
        query_var("status", "Status", "SELECT unnest(ARRAY['open','acknowledged','investigating','resolved','suppressed'])"),
        query_var("origin", "Origin", "SELECT unnest(ARRAY['pipeline','drill'])"),
    ]
    tmpl[1]["sort"] = 0
    tmpl[2]["sort"] = 0
    return dashboard("dbb-incidents", "Data Black Box · 02 Incidents & Root Cause",
                     "Incidents, RCA evidence, downstream impact, audit trail, alerts and fault drills (Sara + Menna).",
                     P, tmpl, time={"from": "now-7d", "to": "now"}, tags=["incidents", "rca"],
                     annotations=[FAULT_ANNOTATION], links=DASH_LINKS)


# ===================================================================== 03
NODE_OVERRIDES = [
    {"matcher": {"id": "byName", "options": name},
     "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": color}}]}
    for name, color in (("arc__clean", "green"), ("arc__anomaly", "red"), ("arc__error", "orange"),
                        ("arc__never_run", "text"), ("arc__root", "dark-red"),
                        ("arc__impacted", "orange"), ("arc__unaffected", "green"))
]


def lineage() -> dict:
    lay = Layout()
    P = []
    P.append(panel(
        lay, "nodeGraph", "Pipeline lineage coloured by latest Data Quality status", 24, 16,
        [target("SELECT * FROM obs.v_lineage_nodes", ref="nodes"),
         target("SELECT * FROM obs.v_lineage_edges", ref="edges")],
        "Bronze → Silver → Gold. Ring colour = latest DQ result (green clean, red anomaly, orange error). "
        "Hover a node for its table, topic, last run and incidents.",
        options={"nodes": {"mainStatUnit": "", "secondaryStatUnit": ""}, "edges": {},
                 "layoutAlgorithm": "layered", "zoomMode": "cooperative"},
        overrides=NODE_OVERRIDES))
    P.append(panel(
        lay, "nodeGraph", "Blast radius of incident $incident (root = dark red, impacted = orange)", 24, 16,
        [target("WITH inc AS (SELECT incident_id, root_dataset_id FROM obs.incidents WHERE incident_id = "
                "NULLIF('${incident:raw}', '')::bigint), imp AS (SELECT dataset_id, impact_depth FROM obs.incident_impact WHERE "
                "incident_id = NULLIF('${incident:raw}', '')::bigint) SELECT d.dataset_id::text AS id, d.name AS title, "
                "upper(d.layer) AS subtitle, CASE WHEN d.dataset_id = (SELECT root_dataset_id FROM inc) THEN "
                "'ROOT' WHEN imp.dataset_id IS NOT NULL THEN 'impacted (depth ' || imp.impact_depth || ')' "
                "ELSE 'not affected' END AS mainstat, CASE WHEN d.dataset_id = (SELECT root_dataset_id FROM inc) "
                "THEN 1.0 ELSE 0.0 END AS arc__root, CASE WHEN imp.dataset_id IS NOT NULL AND d.dataset_id <> "
                "COALESCE((SELECT root_dataset_id FROM inc), -1) THEN 1.0 ELSE 0.0 END AS arc__impacted, "
                "CASE WHEN imp.dataset_id IS NULL AND d.dataset_id <> COALESCE((SELECT root_dataset_id FROM inc), -1) "
                "THEN 1.0 ELSE 0.0 END AS arc__unaffected FROM obs.datasets d LEFT JOIN imp ON imp.dataset_id = "
                "d.dataset_id", ref="nodes"),
         target("SELECT * FROM obs.v_lineage_edges", ref="edges")],
        "Downstream impact computed by Sara's impact analyzer (obs.incident_impact) for the selected incident.",
        options={"nodes": {}, "edges": {}, "layoutAlgorithm": "layered", "zoomMode": "cooperative"},
        overrides=NODE_OVERRIDES))
    P.append(table(
        lay, "Lineage edges",
        "SELECT src.layer AS from_layer, src.name AS source_dataset, tgt.name AS target_dataset, "
        "tgt.layer AS to_layer, e.created_at FROM obs.lineage_edges e JOIN obs.datasets src ON "
        "src.dataset_id=e.source_dataset_id JOIN obs.datasets tgt ON tgt.dataset_id=e.target_dataset_id "
        "ORDER BY src.layer, src.name, tgt.name", w=12, h=10))
    P.append(table(
        lay, "Runtime ETL executions (evidence recorded by Airflow)",
        "SELECT started_at, finished_at, airflow_run_id, execution_mode, execution_status, published, "
        "bronze_rows_before, bronze_rows_after, left(error_message, 120) AS error FROM obs.etl_execution_runs "
        "ORDER BY started_at DESC LIMIT 50", w=12, h=10,
        overrides=[color_col("execution_status", [{"type": "value", "options": {
            "succeeded": {"color": "green", "index": 0}, "failed": {"color": "red", "index": 1},
            "running": {"color": "blue", "index": 2}}}])]))
    tmpl = [query_var("incident", "Incident",
                      "SELECT incident_id AS __value, '#' || incident_id || ' ' || left(title, 70) AS __text "
                      "FROM obs.incidents ORDER BY incident_id DESC LIMIT 300",
                      multi=False, include_all=False, current_all=False)]
    return dashboard("dbb-lineage", "Data Black Box · 03 Lineage & Blast Radius",
                     "Node Graph of the 15 logical datasets and 14 lineage edges (obs.lineage_edges).",
                     P, tmpl, time={"from": "now-7d", "to": "now"}, tags=["lineage"], links=DASH_LINKS)


# ===================================================================== 04
def solar() -> dict:
    lay = Layout()
    P = []
    P.append(row(lay, "Can I trust these numbers?"))
    P.append(stat(lay, "Gold data trust",
                  "SELECT CASE WHEN COALESCE(sum(open_incidents),0) = 0 THEN 'TRUSTED' ELSE "
                  "sum(open_incidents) || ' open incident(s)' END AS trust FROM obs.v_gold_trust",
                  w=8, text_mode="value",
                  mappings=[{"type": "value", "options": {"TRUSTED": {"color": "green", "index": 0}}},
                            {"type": "regex", "options": {"pattern": ".*incident.*",
                                                          "result": {"color": "red", "index": 1}}}],
                  thresholds=[{"color": "red", "value": None}],
                  description="Open incidents whose root or downstream impact reaches a Gold table."))
    P.append(stat(lay, "Gold DQ status (latest run)",
                  "SELECT CASE WHEN count(*) FILTER (WHERE status <> 'clean') = 0 THEN 'clean' "
                  "WHEN count(*) FILTER (WHERE status = 'error') > 0 THEN 'error' ELSE 'anomaly' END "
                  "FROM obs.v_dataset_latest_status WHERE layer = 'gold'",
                  w=8, text_mode="value", mappings=STATUS_MAPPINGS))
    P.append(stat(lay, "Rejected Silver records",
                  "SELECT count(*) FROM silver.rejected_records", w=8,
                  thresholds=[{"color": "green", "value": None}, {"color": "orange", "value": 1}],
                  description="Rows quarantined by the ETL; > 0 means Gold was built on less data."))

    P.append(row(lay, "Production KPIs (Gold)"))
    P.append(stat(lay, "Total energy yield", "SELECT sum(total_daily_yield) FROM gold.daily_generation "
                  "WHERE $__timeFilter(event_date) AND plant_id IN (${plant:sqlstring})", w=6,
                  unit="kwatth", color_mode="none"))
    P.append(stat(lay, "Avg daily yield per plant", "SELECT avg(total_daily_yield) FROM gold.daily_generation "
                  "WHERE $__timeFilter(event_date) AND plant_id IN (${plant:sqlstring})", w=6,
                  unit="kwatth", color_mode="none"))
    P.append(stat(lay, "Plant-days covered", "SELECT count(*) FROM gold.daily_generation "
                  "WHERE $__timeFilter(event_date) AND plant_id IN (${plant:sqlstring})", w=6, color_mode="none"))
    P.append(stat(lay, "Avg irradiation", "SELECT avg(avg_irradiation) FROM gold.daily_weather "
                  "WHERE $__timeFilter(event_date) AND plant_id IN (${plant:sqlstring})", w=6,
                  unit="none", color_mode="none", description="kW/m² (sensor units)"))

    P.append(timeseries(
        lay, "Daily energy yield per plant",
        "SELECT event_date::timestamp AS time, 'Plant ' || plant_id AS metric, total_daily_yield AS value "
        "FROM gold.daily_generation WHERE $__timeFilter(event_date) AND plant_id IN (${plant:sqlstring}) ORDER BY 1",
        unit="kwatth", bars=True))
    P.append(timeseries(
        lay, "Average AC power (sum of inverter averages)",
        "SELECT event_date::timestamp AS time, 'Plant ' || plant_id AS metric, sum_inverter_avg_ac_power AS value "
        "FROM gold.daily_generation WHERE $__timeFilter(event_date) AND plant_id IN (${plant:sqlstring}) ORDER BY 1",
        unit="kwatt"))
    P.append(timeseries(
        lay, "Daily average irradiation",
        "SELECT event_date::timestamp AS time, 'Plant ' || plant_id AS metric, avg_irradiation AS value "
        "FROM gold.daily_weather WHERE $__timeFilter(event_date) AND plant_id IN (${plant:sqlstring}) ORDER BY 1",
        description="A calibration fault (scenario irradiation_calibration) shows up here as a spike."))
    P.append(timeseries(
        lay, "Yield per unit of irradiation (efficiency)",
        "SELECT event_date::timestamp AS time, 'Plant ' || plant_id AS metric, yield_per_irradiation AS value "
        "FROM gold.daily_plant_performance WHERE $__timeFilter(event_date) AND plant_id IN (${plant:sqlstring}) "
        "ORDER BY 1"))
    P.append(timeseries(
        lay, "Temperatures",
        "SELECT event_date::timestamp AS time, 'Plant ' || plant_id || ' ambient' AS metric, "
        "avg_ambient_temperature AS value FROM gold.daily_weather WHERE $__timeFilter(event_date) AND plant_id "
        "IN (${plant:sqlstring}) UNION ALL SELECT event_date::timestamp, 'Plant ' || plant_id || ' module', "
        "avg_module_temperature FROM gold.daily_weather WHERE $__timeFilter(event_date) AND plant_id IN "
        "(${plant:sqlstring}) ORDER BY 1", unit="celsius"))
    P.append(timeseries(
        lay, "Active inverters per day (expected 22)",
        "SELECT event_date::timestamp AS time, 'Plant ' || plant_id AS metric, inverter_count AS value "
        "FROM gold.daily_generation WHERE $__timeFilter(event_date) AND plant_id IN (${plant:sqlstring}) ORDER BY 1",
        show_threshold=True,
        thresholds=[{"color": "red", "value": None}, {"color": "transparent", "value": 22}]))
    P.append(table(
        lay, "Plant-days with fewer than 22 inverters",
        "SELECT plant_id, event_date, inverter_count, CASE WHEN plant_id = '4136001' AND event_date BETWEEN "
        "'2020-05-21' AND '2020-05-28' AND inverter_count = 18 THEN 'known source exception' ELSE "
        "'UNEXPECTED' END AS classification FROM gold.daily_generation WHERE inverter_count <> 22 "
        "ORDER BY event_date, plant_id", w=12, h=8,
        overrides=[color_col("classification", [{"type": "value", "options": {
            "known source exception": {"color": "blue", "index": 0},
            "UNEXPECTED": {"color": "red", "index": 1}}}])]))
    P.append(table(
        lay, "Daily plant performance",
        "SELECT event_date, plant_id, round(total_daily_yield::numeric, 0) AS total_daily_yield, "
        "round(avg_irradiation::numeric, 4) AS avg_irradiation, round(avg_module_temperature::numeric, 2) AS "
        "avg_module_temperature, inverter_count, round(yield_per_irradiation::numeric, 0) AS yield_per_irradiation "
        "FROM gold.daily_plant_performance WHERE $__timeFilter(event_date) AND plant_id IN (${plant:sqlstring}) "
        "ORDER BY event_date DESC, plant_id", w=12, h=8))
    tmpl = [query_var("plant", "Plant", "SELECT DISTINCT plant_id FROM gold.daily_generation ORDER BY 1")]
    return dashboard("dbb-solar-production", "Data Black Box · 04 Solar Production (Gold)",
                     "Business view of the Gold layer, with a banner that says whether the numbers can be trusted.",
                     P, tmpl, time={"from": "2020-05-14T00:00:00.000Z", "to": "2020-06-19T00:00:00.000Z"},
                     tags=["gold", "business"], annotations=[], refresh="5m", links=DASH_LINKS)


BUILDERS = {
    "01_data_health.json": data_health,
    "02_incidents.json": incidents,
    "03_lineage.json": lineage,
    "04_solar_production.json": solar,
}


def build_all() -> dict[str, dict]:
    return {name: fn() for name, fn in BUILDERS.items()}


def main() -> None:
    OUT.mkdir(parents=True, exist_ok=True)
    for name, dash in build_all().items():
        (OUT / name).write_text(json.dumps(dash, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
        print(f"wrote dashboards/{name}: {sum(1 for p in dash['panels'] if p['type'] != 'row')} panels")


if __name__ == "__main__":
    main()
