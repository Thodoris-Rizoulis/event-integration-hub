"""Builds deploy/helm/event-hub/files/grafana/dashboards/event-hub.json (dashboard as code).

    uv run python deploy/grafana/build_dashboard.py

Edit the panels here, not in the Grafana UI (provisioned dashboards are read-only there). A test checks that the
committed JSON matches this script and that every metric it queries exists. Compose and the Helm chart both load
the generated file.
"""

import json
from pathlib import Path

OUT = Path(__file__).parents[1] / "helm" / "event-hub" / "files" / "grafana" / "dashboards" / "event-hub.json"
DS = {"type": "prometheus", "uid": "prometheus"}

_panels: list[dict] = []
_y = 0
_next_id = 1


def _id() -> int:
    global _next_id
    _next_id += 1
    return _next_id - 1


def row(title: str) -> None:
    global _y
    _panels.append({"type": "row", "title": title, "id": _id(), "collapsed": False,
                    "gridPos": {"h": 1, "w": 24, "x": 0, "y": _y}, "panels": []})
    _y += 1


def _target(expr: str, legend: str, ref: str, exemplar: bool) -> dict:
    return {"datasource": DS, "expr": expr, "legendFormat": legend, "refId": ref, "exemplar": exemplar}


def panels(*specs: dict, h: int = 8) -> None:
    """One line of panels, sharing the width."""
    global _y
    w = 24 // len(specs)
    for i, spec in enumerate(specs):
        spec["gridPos"] = {"h": h, "w": w, "x": i * w, "y": _y}
        _panels.append(spec)
    _y += h


def timeseries(title: str, queries: list[tuple[str, str]], unit: str = "short", stack: bool = False,
               exemplar: bool = False, description: str = "") -> dict:
    return {
        "type": "timeseries", "title": title, "id": _id(), "datasource": DS, "description": description,
        "targets": [_target(q, legend, chr(65 + i), exemplar) for i, (q, legend) in enumerate(queries)],
        "fieldConfig": {"defaults": {"unit": unit, "custom": {
            "drawStyle": "line", "lineWidth": 1, "fillOpacity": 15 if stack else 0, "showPoints": "never",
            "stacking": {"mode": "normal" if stack else "none", "group": "A"}}}, "overrides": []},
        "options": {"legend": {"displayMode": "list", "placement": "bottom"},
                    "tooltip": {"mode": "multi", "sort": "desc"}},
    }


def stat(title: str, expr: str, unit: str = "short", thresholds: tuple[float, float] | None = None,
         description: str = "") -> dict:
    steps = [{"color": "green", "value": None}]
    if thresholds:
        steps += [{"color": "orange", "value": thresholds[0]}, {"color": "red", "value": thresholds[1]}]
    return {
        "type": "stat", "title": title, "id": _id(), "datasource": DS, "description": description,
        "targets": [_target(expr, "", "A", False)],
        "fieldConfig": {"defaults": {"unit": unit, "decimals": 2 if unit == "s" else 0,
                                     "thresholds": {"mode": "absolute", "steps": steps}}, "overrides": []},
        "options": {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "background", "graphMode": "area"},
    }


def quantiles(metric: str, by: str = "", qs: tuple[float, ...] = (0.5, 0.95, 0.99)) -> list[tuple[str, str]]:
    group = f"le{', ' + by if by else ''}"
    label = f" {{{{{by}}}}}" if by else ""
    return [(f"histogram_quantile({q}, sum by ({group}) (rate({metric}_bucket[$__rate_interval])))",
             f"p{int(q * 100)}{label}") for q in qs]


def build() -> dict:
    global _panels, _y, _next_id
    _panels, _y, _next_id = [], 0, 1

    row("Overview")
    panels(
        stat("Webhooks accepted /s", 'sum(rate(hub_webhooks_total{outcome="accepted"}[1m]))', "reqps"),
        stat("Events applied /s", 'sum(rate(hub_consumer_events_total{outcome="applied"}[1m]))', "ops"),
        stat("End-to-end p95", "histogram_quantile(0.95, sum by (le) (rate(hub_end_to_end_seconds_bucket[5m])))",
             "s", (2, 5), "Webhook received / item polled -> applied by the consumer"),
        stat("Outbox backlog", "sum(hub_outbox_backlog)", "short", (1000, 5000)),
        stat("Consumer lag", "sum(hub_consumer_lag)", "short", (100, 1000)),
        stat("DLQ (1h)", "sum(increase(hub_dlq_messages_total[1h]))", "short", (1, 10)),
        h=4,
    )

    row("Ingest")
    panels(
        timeseries("Webhooks by outcome", [("sum by (outcome) (rate(hub_webhooks_total[$__rate_interval]))",
                                            "{{outcome}}")], "reqps", stack=True,
                   description="shed = 503 from outbox backpressure"),
        timeseries("Ingest latency", quantiles("hub_ingest_request_seconds"), "s"),
    )

    row("Outbox and relay")
    panels(
        timeseries("Outbox backlog and oldest row", [("sum(hub_outbox_backlog)", "unpublished rows"),
                                                    ("max(hub_outbox_oldest_age_seconds)", "oldest (s)")]),
        timeseries("Time in outbox before publish", quantiles("hub_outbox_publish_delay_seconds"), "s"),
        timeseries("Relay throughput and batch size", [
            ("sum(rate(hub_relay_published_total[$__rate_interval]))", "published /s"),
            ("max(hub_relay_batch_size)", "batch size"),
            ("sum(rate(hub_relay_publish_failures_total[$__rate_interval]))", "failed batches /s")]),
    )

    row("Consumer")
    panels(
        timeseries("Consumer lag by partition", [("sum by (topic, partition) (hub_consumer_lag)",
                                                  "{{topic}}-{{partition}}")]),
        timeseries("Queue depth and paused partitions", [
            ("sum by (topic, partition) (hub_consumer_queue_depth)", "queued {{topic}}-{{partition}}"),
            ("sum(hub_consumer_paused)", "paused partitions")],
            description="A full queue pauses its partition (backpressure); Kafka keeps the backlog"),
        timeseries("Records by outcome", [("sum by (outcome) (rate(hub_consumer_events_total[$__rate_interval]))",
                                           "{{outcome}}")], "ops", stack=True),
    )
    panels(
        timeseries("Processing time per record", quantiles("hub_consumer_process_seconds"), "s", exemplar=True,
                   description="Dots are exemplars: click one to open its trace in Jaeger"),
        timeseries("End to end: received -> applied", quantiles("hub_end_to_end_seconds", by="source"), "s",
                   exemplar=True),
    )
    panels(
        timeseries("Partitions per consumer instance", [
            ('count by (instance) (hub_consumer_lag{topic="events.v1"})', "{{instance}}")], stack=True,
            description="Scale the consumer and watch the group rebalance: each partition belongs to one instance"),
        timeseries("Applied per consumer instance", [
            ('sum by (instance) (rate(hub_consumer_events_total{outcome="applied"}[$__rate_interval]))',
             "{{instance}}")], "ops", stack=True),
    )

    row("Retries, DLQ and downstream")
    panels(
        timeseries("Retries", [
            ("sum(rate(hub_consumer_in_place_retries_total[$__rate_interval]))", "in-place /s"),
            ('sum(rate(hub_consumer_events_total{outcome="retry"}[$__rate_interval]))', "to retry topic /s"),
            ("sum(rate(hub_consumer_infra_errors_total[$__rate_interval]))", "infra rewinds /s")], "ops"),
        timeseries("Dead letters by error", [("sum by (error_type) (increase(hub_dlq_messages_total[5m]))",
                                              "{{error_type}}")]),
        timeseries("ERP latency by outcome", quantiles("hub_erp_request_seconds", by="outcome", qs=(0.5, 0.95)),
                   "s", exemplar=True),
    )

    row("Pollers")
    panels(
        timeseries("Polled events", [("sum by (poller) (rate(hub_poller_events_total[$__rate_interval]))",
                                      "{{poller}}")], "ops"),
        timeseries("Polls by outcome", [("sum by (poller, outcome) (rate(hub_poller_polls_total[$__rate_interval]))",
                                         "{{poller}} {{outcome}}")], "ops", stack=True),
        timeseries("Seconds since last good poll", [("min by (poller) (time() - hub_poller_last_success_timestamp_seconds)",
                                                     "{{poller}}")], "s"),
    )

    row("Alerts, targets and trace pipeline")
    firing = stat("Firing alerts (Prometheus rules)", 'sum by (alertname) (ALERTS{alertstate="firing"})', "short",
                  (1, 1), "Rules in deploy/helm/event-hub/files/prometheus/alerts.yml; empty = nothing firing")
    firing["targets"][0]["legendFormat"] = "{{alertname}}"
    firing["options"] |= {"textMode": "value_and_name", "graphMode": "none"}
    firing["fieldConfig"]["defaults"]["noValue"] = "none firing"
    panels(
        firing,
        timeseries("Scrape targets up", [("up", "{{job}}")]),
        timeseries("Spans through the OTel Collector", [
            ("sum(rate(otelcol_receiver_accepted_spans[$__rate_interval]))", "accepted /s"),
            ("sum(rate(otelcol_receiver_refused_spans[$__rate_interval]))", "refused /s"),
            ("sum(rate(otelcol_exporter_sent_spans[$__rate_interval]))", "sent to Jaeger /s")], "ops"),
        h=6,
    )

    return {
        "uid": "event-hub", "title": "Event hub", "tags": ["event-hub"], "timezone": "browser",
        "schemaVersion": 39, "version": 1, "editable": False, "refresh": "5s",
        "time": {"from": "now-15m", "to": "now"}, "panels": _panels, "templating": {"list": []},
        "annotations": {"list": []},
    }


def render() -> str:
    return json.dumps(build(), indent=2) + "\n"


if __name__ == "__main__":
    OUT.write_text(render(), encoding="utf-8", newline="\n")
    print(f"wrote {OUT}")
