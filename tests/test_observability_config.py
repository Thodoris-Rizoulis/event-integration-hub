"""Dashboards and alerts are code: the committed dashboard matches its generator, and every metric that a
dashboard panel or alert rule queries is one the services actually export (catches typos and renames)."""

import importlib.util
import json
import re
from pathlib import Path

from prometheus_client import REGISTRY

import hub.metrics  # noqa: F401  (registers the metrics)

ROOT = Path(__file__).parent.parent
DASHBOARD = ROOT / "deploy/helm/event-hub/files/grafana/dashboards/event-hub.json"
ALERTS = ROOT / "deploy/helm/event-hub/files/prometheus/alerts.yml"


def exported_names() -> set[str]:
    names = set()
    for family in REGISTRY.collect():
        if family.type == "counter":
            names.add(f"{family.name}_total")
        elif family.type == "histogram":
            names |= {f"{family.name}_bucket", f"{family.name}_count", f"{family.name}_sum"}
        else:
            names.add(family.name)
    return names


def queried(text: str) -> set[str]:
    return set(re.findall(r"\bhub_[a-z_]+", text))


def load_builder():
    spec = importlib.util.spec_from_file_location("build_dashboard", ROOT / "deploy/grafana/build_dashboard.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_committed_dashboard_matches_generator():
    assert json.loads(DASHBOARD.read_text(encoding="utf-8")) == load_builder().build(), \
        "run: uv run python deploy/grafana/build_dashboard.py"


def test_dashboard_queries_only_exported_metrics():
    used = queried(DASHBOARD.read_text(encoding="utf-8"))
    assert used and used <= exported_names(), used - exported_names()


def test_alerts_query_only_exported_metrics():
    used = queried(ALERTS.read_text(encoding="utf-8"))
    assert used and used <= exported_names(), used - exported_names()


def test_dashboard_panels_do_not_overlap():
    cells = set()
    for panel in json.loads(DASHBOARD.read_text(encoding="utf-8"))["panels"]:
        g = panel["gridPos"]
        assert g["x"] + g["w"] <= 24
        for x in range(g["x"], g["x"] + g["w"]):
            for y in range(g["y"], g["y"] + g["h"]):
                assert (x, y) not in cells, panel["title"]
                cells.add((x, y))
