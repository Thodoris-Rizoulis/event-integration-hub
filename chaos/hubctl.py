#!/usr/bin/env python3
"""Chaos scenarios and the load test, run against the hub on Kubernetes. Standard library only: it runs on the
k3s node (or anywhere kubectl reaches the cluster) and drives everything through kubectl.

    python3 chaos/hubctl.py scenario all            # or: consumer-kill relay-kill duplicates slow-erp kafka-restart
    python3 chaos/hubctl.py load --rates 25,50,100,150 --duration 120

Process kills need the chart's `chaos.shareProcessNamespace=true` (see values.yaml).

Traffic comes from k6 (loadtest/webhooks.js) running as a Job in the cluster. Every scenario uses a fresh run id,
so its events (`evt_<run>_*`) and customers (`cus_<run>_*`) are separate from everything else, and ends with
`python -m hub.chaos verify` inside the cluster: every webhook the hub acknowledged was processed exactly once,
the projection counted it once, and the ERP applied no idempotency key twice.

Results are appended as JSON lines to chaos/results/<date>.jsonl and printed as a Markdown table.
"""

import argparse
import json
import os
import statistics
import subprocess
import sys
import threading
import time
import urllib.parse
from datetime import UTC, datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
NS = os.environ.get("HUB_NAMESPACE", "event-hub")
K6_IMAGE = os.environ.get("K6_IMAGE", "grafana/k6:1.8.3")
SECRET = os.environ.get("HUB_SECRET", "event-hub")
SITE_URL = os.environ.get("SITE_URL")  # optional: a neighbour site to time while the load runs
RESULTS = ROOT / "chaos" / "results"


def log(msg: str) -> None:
    print(f"[{datetime.now(UTC):%H:%M:%S}] {msg}", flush=True)


def kubectl(*args: str, input: str | None = None, check: bool = True) -> str:
    res = subprocess.run(["kubectl", "-n", NS, *args], input=input, capture_output=True, text=True)
    if check and res.returncode != 0:
        raise RuntimeError(f"kubectl {' '.join(args)}: {res.stderr.strip()}")
    return res.stdout


def hub(*args: str) -> dict:
    """Run `python -m hub.chaos ...` in the relay pod (it has the DB URL, Kafka and the ERP URL)."""
    out = kubectl("exec", "deploy/relay", "--", "python", "-m", "hub.chaos", *args, check=False)
    lines = [ln for ln in out.splitlines() if ln.startswith("{")]
    if not lines:
        raise RuntimeError(f"hub.chaos {args[0]} printed no JSON: {out[-500:]}")
    return json.loads(lines[-1])


def prom(query: str) -> float:
    url = "http://localhost:9090/api/v1/query?query=" + urllib.parse.quote(query)
    out = kubectl("exec", "deploy/prometheus", "--", "wget", "-qO-", url, check=False)
    try:
        result = json.loads(out)["data"]["result"]
        return float(result[0]["value"][1]) if result else 0.0
    except (ValueError, KeyError, IndexError):
        return float("nan")


def prom_vec(query: str) -> dict[str, float]:
    url = "http://localhost:9090/api/v1/query?query=" + urllib.parse.quote(query)
    out = kubectl("exec", "deploy/prometheus", "--", "wget", "-qO-", url, check=False)
    try:
        # key by labels without __name__: max_over_time() drops it, a plain selector keeps it
        return {json.dumps({k: v for k, v in r["metric"].items() if k != "__name__"}, sort_keys=True): float(r["value"][1])
                for r in json.loads(out)["data"]["result"]}
    except (ValueError, KeyError):
        return {}


# Counters summed over pods. increase() misses what a new pod counted before its first scrape (a pod replaced
# by a kill starts at 0 and is already at 40 when first seen), so each series is read as: highest value in the
# window minus its value when the run started (0 for pods that did not exist yet).
COUNTERS = {
    "consumer_duplicates": 'hub_consumer_events_total{outcome="duplicate"}',
    "webhook_duplicates": 'hub_webhooks_total{outcome="duplicate"}',
    "webhooks_shed": 'hub_webhooks_total{outcome="shed"}',
    "relay_publish_failures": "hub_relay_publish_failures_total",
    "in_place_retries": "hub_consumer_in_place_retries_total",
    "redeliveries": 'hub_consumer_events_total{outcome="retry"}',
    "dead_lettered": "hub_dlq_messages_total",
    "infra_errors": "hub_consumer_infra_errors_total",
}


def counters_snapshot() -> dict[str, dict[str, float]]:
    return {name: prom_vec(sel) for name, sel in COUNTERS.items()}


def counters_delta(start: dict[str, dict[str, float]], seconds: int) -> dict[str, float]:
    w = f"{max(seconds, 30)}s"
    out = {}
    for name, sel in COUNTERS.items():
        end = prom_vec(f"max_over_time({sel}[{w}])")
        out[name] = sum(max(0.0, v - start.get(name, {}).get(k, 0.0)) for k, v in end.items())
    return out


def erp(method: str, path: str, body: dict | None = None) -> dict:
    code = (
        "import json,sys,urllib.request as u;"
        "b=sys.argv[3].encode() if sys.argv[3] else None;"
        "r=u.Request('http://localhost:8080'+sys.argv[2],data=b,method=sys.argv[1],"
        "headers={'Content-Type':'application/json'});"
        "print(u.urlopen(r).read().decode())"
    )
    out = kubectl("exec", "deploy/erp-mock", "--", "python", "-c", code, method, path,
                  json.dumps(body) if body is not None else "")
    return json.loads(out or "{}")


# ---------------------------------------------------------------- k6

def ensure_k6_script() -> None:
    script = (ROOT / "loadtest" / "webhooks.js").read_text()
    cm = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": "k6-webhooks", "namespace": NS},
          "data": {"webhooks.js": script}}
    kubectl("apply", "-f", "-", input=json.dumps(cm))


def start_k6(run: str, rate: int, duration_s: int, dup_ratio: float = 0.0, customers: int = 300) -> str:
    name = f"k6-{run}".lower()
    env = {"RUN": run, "RATE": str(rate), "DURATION": f"{duration_s}s", "DUP_RATIO": str(dup_ratio),
           "CUSTOMERS": str(customers), "TARGET": "http://ingest:8000"}
    job = {
        "apiVersion": "batch/v1", "kind": "Job",
        "metadata": {"name": name, "namespace": NS, "labels": {"app.kubernetes.io/component": "k6"}},
        "spec": {
            "backoffLimit": 0, "ttlSecondsAfterFinished": 3600,
            "template": {"spec": {
                "restartPolicy": "Never",
                "securityContext": {"runAsNonRoot": True, "runAsUser": 12345, "seccompProfile": {"type": "RuntimeDefault"}},
                "containers": [{
                    "name": "k6", "image": K6_IMAGE,
                    "args": ["run", "--quiet", "--no-color", "/scripts/webhooks.js"],
                    "env": [{"name": k, "value": v} for k, v in env.items()]
                    + [{"name": "SECRET", "valueFrom": {"secretKeyRef": {"name": SECRET, "key": "stripe-webhook-secret"}}}],
                    "resources": {"requests": {"cpu": "100m", "memory": "128Mi"},
                                  "limits": {"cpu": "1", "memory": "512Mi"}},
                    "securityContext": {"allowPrivilegeEscalation": False, "capabilities": {"drop": ["ALL"]}},
                    "volumeMounts": [{"name": "scripts", "mountPath": "/scripts"}],
                }],
                "volumes": [{"name": "scripts", "configMap": {"name": "k6-webhooks"}}],
            }},
        },
    }
    kubectl("delete", "job", name, "--ignore-not-found", "--wait")
    kubectl("apply", "-f", "-", input=json.dumps(job))
    return name


def wait_k6(name: str, timeout_s: int) -> dict:
    deadline = time.time() + timeout_s
    while time.time() < deadline:
        status = json.loads(kubectl("get", "job", name, "-o", "json"))["status"]
        if status.get("succeeded") or status.get("failed"):
            break
        time.sleep(3)
    out = kubectl("logs", f"job/{name}", check=False)
    for line in out.splitlines():
        if line.startswith("K6_SUMMARY "):
            return json.loads(line[len("K6_SUMMARY "):])
    raise RuntimeError(f"k6 job {name} gave no summary: {out[-800:]}")


# ---------------------------------------------------------------- checks

def wait_settled(run: str, expected: int, timeout_s: int = 600) -> tuple[dict, float]:
    """Poll the verifier until the run has drained (nothing unpublished, everything processed)."""
    t0 = time.time()
    last = None
    while time.time() - t0 < timeout_s:
        last = hub("verify", "--run", run, "--expect", str(expected))
        if last["settled"] and last["processed"] >= expected:
            # one more read after a short pause: processed must not move (no late duplicates applied)
            time.sleep(5)
            last = hub("verify", "--run", run, "--expect", str(expected))
            return last, time.time() - t0
        time.sleep(3)
    return last, time.time() - t0


def wait_lag_zero(timeout_s: int = 300) -> float:
    """Wait until the consumer group has caught up on the main and retry topics (two zero readings in a row)."""
    t0, zeros = time.time(), 0
    time.sleep(10)
    while time.time() - t0 < timeout_s and zeros < 2:
        lag = prom('sum(hub_consumer_lag)')
        zeros = zeros + 1 if lag == 0 else 0
        time.sleep(5)
    return time.time() - t0


def window_metrics(seconds: int, start: dict[str, dict[str, float]]) -> dict:
    w = f"{max(seconds, 30)}s"
    time.sleep(20)  # let Prometheus scrape the final counter values
    return {
        **counters_delta(start, seconds + 20),
        "e2e_p95_s": prom(f'histogram_quantile(0.95, sum by (le) '
                          f'(increase(hub_end_to_end_seconds_bucket{{source="stripe"}}[{w}])))'),
        "max_lag": prom(f'max_over_time(sum(hub_consumer_lag{{topic="events.v1"}})[{w}:5s])'),
    }


# ---------------------------------------------------------------- faults

# Runs inside the target pod (shared process namespace): SIGKILL the app process, never the shell itself.
KILL_SH = (
    'for d in /proc/[0-9]*; do c=$(tr "\\0" " " < "$d/cmdline" 2>/dev/null); '
    'case "$c" in "python "*|*"bin/java "*) kill -9 "${d#/proc/}" && echo "killed ${d#/proc/}: ${c%% -*}";; esac; done'
)


def kill(selector: str) -> list[str]:
    """SIGKILL the app process in every pod matching `selector`; the container restarts in place."""
    pods = kubectl("get", "pods", "-l", selector, "-o", "jsonpath={.items[*].metadata.name}").split()
    killed = []
    for pod in pods:
        out = kubectl("exec", pod, "--", "sh", "-c", KILL_SH, check=False).strip()
        if "killed" in out:
            killed.append(f"{pod} ({out.splitlines()[0]})")
        else:
            raise RuntimeError(f"nothing killed in {pod}: is chaos.shareProcessNamespace on? {out[-200:]}")
    return killed


def restarts(selector: str) -> int:
    out = kubectl("get", "pods", "-l", selector, "-o", "jsonpath={.items[*].status.containerStatuses[0].restartCount}")
    return sum(int(x) for x in out.split())


def at(delay_s: float, fn, *args) -> threading.Thread:
    def run():
        time.sleep(delay_s)
        try:
            fn(*args)
        except Exception as exc:  # report and continue: the verifier decides whether the run is good
            log(f"fault failed: {exc}")
    t = threading.Thread(target=run, daemon=True)
    t.start()
    return t


def fault_kill(component: str):
    def go():
        pods = kill(f"app.kubernetes.io/component={component}")
        log(f"SIGKILL {component}: {', '.join(pods) or '(no pod)'}")
    return go


def fault_kafka_restart():
    pods = kill("app.kubernetes.io/component=kafka")
    log(f"SIGKILL kafka: {', '.join(pods)}")


def wait_rollout() -> None:
    for kind in ("deploy/consumer", "deploy/relay", "statefulset/kafka", "deploy/ingest"):
        kubectl("rollout", "status", kind, "--timeout=300s", check=False)


SCENARIOS = {
    "consumer-kill": "SIGKILL the consumer process in every consumer pod, twice, mid-batch (offsets not committed)",
    "relay-kill": "SIGKILL the relay process twice while it is publishing outbox batches",
    "duplicates": "30% of webhooks delivered again (half concurrently), then every Kafka record of the run "
                  "re-produced to the topic (broker-level replay)",
    "slow-erp": "ERP at 300 ms latency and 20% 503s for 45 s; whatever reaches the DLQ is replayed",
    "kafka-restart": "SIGKILL the Kafka broker (JVM) mid-run; relay and consumer reconnect",
}


def run_scenario(name: str, rate: int, duration_s: int) -> dict:
    run = f"{name.replace('-', '')[:6]}{int(time.time()) % 1_000_000:06d}"
    log(f"== {name}: {SCENARIOS[name]} (run {run}, {rate}/s for {duration_s}s)")
    snap = counters_snapshot()
    t_start = time.time()
    extra: dict = {}
    dup_ratio = 0.3 if name == "duplicates" else 0.0
    job = start_k6(run, rate, duration_s, dup_ratio=dup_ratio)
    faults = []
    if name == "consumer-kill":
        faults += [at(20, fault_kill("consumer")), at(45, fault_kill("consumer"))]
    elif name == "relay-kill":
        faults += [at(20, fault_kill("relay")), at(45, fault_kill("relay"))]
    elif name == "kafka-restart":
        faults += [at(25, fault_kafka_restart)]
    elif name == "slow-erp":
        before = erp("GET", "/admin/stats").get("faults", {})
        extra["erp_faults_before"] = before
        faults += [at(15, lambda: (erp("POST", "/admin/faults", {**before, "latency_ms": 300, "failure_rate": 0.2}),
                                   log("ERP slowed: 300 ms, 20% 503")))]
        faults += [at(60, lambda: (erp("POST", "/admin/faults", before), log("ERP restored")))]
    k6 = wait_k6(job, duration_s + 400)
    for f in faults:
        f.join()
    log(f"k6 done: {k6['accepted']} accepted, {k6['retries']} retried, {k6['duplicates_sent']} duplicates sent")
    wait_rollout()

    if name == "duplicates":
        # wait for the originals, then replay every record of the run that is on the topic
        wait_settled(run, k6["accepted"])
        replay = hub("replay", "--since-ms", str(int(t_start * 1000) - 5000), "--limit", "100000")
        extra["kafka_records_replayed"] = replay["replayed"]
        log(f"re-produced {replay['replayed']} Kafka records")
        wait_lag_zero()

    verdict, drain_s = wait_settled(run, k6["accepted"], timeout_s=300)
    if name == "slow-erp" and not verdict["settled"]:
        # events that ran out of retries are in the DLQ by design; replaying them is the recovery path
        out = kubectl("exec", "deploy/relay", "--", "python", "-m", "hub.dlq", "replay", "--all", check=False)
        extra["dlq_replay"] = out.strip().splitlines()[-1] if out.strip() else ""
        log(f"DLQ replay: {extra['dlq_replay']}")
        verdict, more = wait_settled(run, k6["accepted"], timeout_s=300)
        drain_s += more
    elapsed = int(time.time() - t_start) + 15
    result = {"kind": "scenario", "scenario": name, "description": SCENARIOS[name], "run": run,
              "at": datetime.now(UTC).isoformat(timespec="seconds"), "k6": k6, "verify": verdict,
              "drain_s": round(drain_s, 1), "metrics": window_metrics(elapsed, snap), **extra}
    log(f"{'PASS' if verdict['ok'] else 'FAIL'} {name}: accepted={verdict['accepted']} processed="
        f"{verdict['processed']} applied={verdict['applied']} erp_max={verdict['erp_max_applies']} "
        f"{verdict['failures']}")
    return result


# ---------------------------------------------------------------- load

class SiteProbe(threading.Thread):
    """Times a neighbour site every 0.5 s, to show what the load does to the other tenants of the VPS."""

    def __init__(self, url: str):
        super().__init__(daemon=True)
        self.url, self.samples, self.stop = url, [], threading.Event()

    def run(self):
        while not self.stop.is_set():
            res = subprocess.run(["curl", "-s", "-o", "/dev/null", "-m", "10", "-w", "%{time_total}", self.url],
                                 capture_output=True, text=True)
            try:
                self.samples.append(float(res.stdout) * 1000)
            except ValueError:
                pass
            time.sleep(0.5)

    def summary(self) -> dict:
        s = sorted(self.samples)
        if not s:
            return {}
        return {"n": len(s), "p50_ms": round(statistics.median(s), 1), "p95_ms": round(s[int(len(s) * 0.95) - 1], 1)}


def probe(seconds: int) -> dict:
    if not SITE_URL:
        return {}
    p = SiteProbe(SITE_URL)
    p.start()
    time.sleep(seconds)
    p.stop.set()
    p.join()
    return p.summary()


def node_cpu() -> str:
    res = subprocess.run(["kubectl", "top", "node", "--no-headers"], capture_output=True, text=True)
    return " ".join(res.stdout.split()[1:3]) if res.returncode == 0 else ""


def run_load(rate: int, duration_s: int) -> dict:
    run = f"load{rate}x{int(time.time()) % 100_000:05d}"
    log(f"== load {rate}/s for {duration_s}s (run {run})")
    snap = counters_snapshot()
    job = start_k6(run, rate, duration_s, customers=2000)
    site = SiteProbe(SITE_URL) if SITE_URL else None
    if site:
        site.start()
    cpu = []
    t0 = time.time()
    while time.time() - t0 < duration_s:
        time.sleep(min(20, max(1, duration_s - (time.time() - t0))))
        cpu.append(node_cpu())
    k6 = wait_k6(job, duration_s + 400)
    if site:
        site.stop.set()
        site.join()
    metrics = window_metrics(duration_s, snap)
    verdict, drain_s = wait_settled(run, k6["accepted"], timeout_s=600)
    replicas = kubectl("get", "deploy/consumer", "-o", "jsonpath={.status.replicas}")
    result = {"kind": "load", "rate": rate, "duration_s": duration_s, "run": run,
              "at": datetime.now(UTC).isoformat(timespec="seconds"), "k6": k6, "verify": verdict,
              "drain_after_s": round(drain_s, 1), "metrics": metrics,
              "consumer_replicas": replicas, "node_cpu_samples": cpu,
              "site": site.summary() if site else {}}
    t = verdict.get("timing") or {}
    log(f"rate {rate}/s: accepted {k6['accepted']} (ack p95 {k6['ack_p95_ms']:.0f} ms), processed "
        f"{t.get('processed_per_s')}/s, e2e p50/p95 {t.get('e2e_p50_s')}/{t.get('e2e_p95_s')} s, "
        f"max lag {metrics['max_lag']:.0f}, "
        f"drain {drain_s:.0f}s, {'zero loss/dup' if verdict['ok'] else verdict['failures']}")
    return result


def run_tests(image: str) -> int:
    """Run the pytest suite as a pod next to the stack (unit tests on a scratch DB, e2e against the live services)."""
    env = json.loads(kubectl("get", "deploy/consumer", "-o", "json"))["spec"]["template"]["spec"]["containers"][0]["env"]
    env = [e for e in env if not e["name"].startswith("OTEL_")] + [{"name": k, "value": v} for k, v in {
        "TEST_ADMIN_DATABASE_URL": "postgresql://hub:$(POSTGRES_PASSWORD)@postgres:5432/postgres",
        "E2E_BASE_URL": "http://ingest:8000", "E2E_ERP_URL": "http://erp-mock:8080",
        "E2E_GMAIL_URL": "http://gmail-mock:8081", "E2E_PROMETHEUS_URL": "http://prometheus:9090",
        "OTEL_SDK_DISABLED": "true"}.items()]
    pod = {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": "hub-tests", "namespace": NS},
           "spec": {"restartPolicy": "Never", "containers": [{
               "name": "tests", "image": image, "env": env,
               "resources": {"requests": {"cpu": "100m", "memory": "256Mi"}, "limits": {"cpu": "1", "memory": "768Mi"}}}]}}
    kubectl("delete", "pod", "hub-tests", "--ignore-not-found", "--wait")
    kubectl("apply", "-f", "-", input=json.dumps(pod))
    phase = ""
    for _ in range(240):
        phase = kubectl("get", "pod", "hub-tests", "-o", "jsonpath={.status.phase}")
        if phase in ("Succeeded", "Failed"):
            break
        time.sleep(5)
    print("\n".join(kubectl("logs", "hub-tests", check=False).splitlines()[-15:]))
    return 0 if phase == "Succeeded" else 1


def save(results: list[dict]) -> Path:
    RESULTS.mkdir(parents=True, exist_ok=True)
    path = RESULTS / f"{datetime.now(UTC):%Y-%m-%d}.jsonl"
    with path.open("a") as f:
        for r in results:
            f.write(json.dumps(r) + "\n")
    return path


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("scenario")
    s.add_argument("names", nargs="+", help=f"'all' or any of: {', '.join(SCENARIOS)}")
    s.add_argument("--rate", type=int, default=30)
    s.add_argument("--duration", type=int, default=75)
    ld = sub.add_parser("load")
    ld.add_argument("--rates", default="25,50,100")
    ld.add_argument("--duration", type=int, default=120)
    ld.add_argument("--baseline", type=int, default=30, help="seconds of idle site timing first")
    t = sub.add_parser("tests", help="run the pytest suite as a pod in the cluster")
    t.add_argument("--image", required=True)
    args = parser.parse_args()

    if args.cmd == "tests":
        sys.exit(run_tests(args.image))
    ensure_k6_script()
    results = []
    if args.cmd == "scenario":
        names = list(SCENARIOS) if args.names == ["all"] else args.names
        for name in names:
            results.append(run_scenario(name, args.rate, args.duration))
            save([results[-1]])
            time.sleep(10)
        print("\n| scenario | accepted | processed | applied | duplicates dropped | result |")
        print("|---|---|---|---|---|---|")
        for r in results:
            v, m = r["verify"], r["metrics"]
            print(f"| {r['scenario']} | {v['accepted']} | {v['processed']} | {v['applied']} | "
                  f"{m['consumer_duplicates'] + m['webhook_duplicates']:.0f} | {'PASS' if v['ok'] else 'FAIL'} |")
        sys.exit(0 if all(r["verify"]["ok"] for r in results) else 1)
    else:
        if SITE_URL and args.baseline:
            base = probe(args.baseline)
            log(f"site baseline: {base}")
            results.append({"kind": "site-baseline", "site": base, "at": datetime.now(UTC).isoformat(timespec="seconds")})
            save([results[-1]])
        for rate in [int(r) for r in args.rates.split(",")]:
            results.append(run_load(rate, args.duration))
            save([results[-1]])
            time.sleep(15)


if __name__ == "__main__":
    main()
