// k6 load for the hub: signed Stripe-style webhooks at a constant arrival rate.
//
// Every iteration is one new event `evt_<RUN>_<n>` for one of CUSTOMERS customers. With probability DUP_RATIO the
// same event is delivered again (half of those as two concurrent requests), the way Stripe redelivers. A request
// answered 503 (backpressure) or failing at the network level is retried after Retry-After, so every event is
// eventually accepted unless the hub stays down longer than MAX_RETRIES.
//
// Env: TARGET (ingest base URL), SECRET (stripe webhook secret), RUN (unique run id), RATE (events/s),
// DURATION (e.g. 90s), CUSTOMERS, DUP_RATIO, MAX_RETRIES.
// The end-of-test summary is one line on stdout: `K6_SUMMARY {...}` (read by chaos/hubctl.py).
import http from 'k6/http';
import crypto from 'k6/crypto';
import exec from 'k6/execution';
import { sleep } from 'k6';
import { Counter, Trend } from 'k6/metrics';

const TARGET = __ENV.TARGET || 'http://ingest:8000';
const SECRET = __ENV.SECRET;
const RUN = __ENV.RUN || 'k6';
const RATE = parseInt(__ENV.RATE || '20');
const DURATION = __ENV.DURATION || '60s';
const CUSTOMERS = parseInt(__ENV.CUSTOMERS || '500');
const DUP_RATIO = parseFloat(__ENV.DUP_RATIO || '0');
const MAX_RETRIES = parseInt(__ENV.MAX_RETRIES || '60');

const accepted = new Counter('events_accepted');      // unique events the hub acknowledged (2xx)
const gaveUp = new Counter('events_gave_up');         // unique events never acknowledged
const duplicatesSent = new Counter('duplicates_sent');
const retries = new Counter('webhook_retries');       // 503 / network error, retried
const ackLatency = new Trend('webhook_ack_ms', true); // first-attempt latency of accepted requests

export const options = {
  discardResponseBodies: true,
  scenarios: {
    webhooks: {
      executor: 'constant-arrival-rate',
      rate: RATE,
      timeUnit: '1s',
      duration: DURATION,
      preAllocatedVUs: Math.max(20, RATE),
      maxVUs: Math.max(200, RATE * 4),
      gracefulStop: '120s',
    },
  },
};

function signedRequest(body) {
  const ts = Math.floor(Date.now() / 1000);
  const v1 = crypto.hmac('sha256', SECRET, `${ts}.${body}`, 'hex');
  return {
    method: 'POST',
    url: `${TARGET}/webhooks/stripe`,
    body,
    params: { headers: { 'Content-Type': 'application/json', 'Stripe-Signature': `t=${ts},v1=${v1}` },
              tags: { name: 'webhook' }, timeout: '10s' },
  };
}

function ok(res) {
  return res.status === 200 || res.status === 202;
}

// Send until acknowledged; returns true when the hub took the event.
function deliver(body, recordLatency) {
  for (let attempt = 0; attempt <= MAX_RETRIES; attempt++) {
    const r = signedRequest(body);
    const res = http.request(r.method, r.url, r.body, r.params);
    if (ok(res)) {
      if (recordLatency && attempt === 0) ackLatency.add(res.timings.duration);
      return true;
    }
    if (res.status !== 503 && res.status !== 0 && res.status < 500) return false; // a real rejection: give up
    retries.add(1);
    sleep(parseFloat(res.headers['Retry-After'] || '1'));
  }
  return false;
}

export default function () {
  const n = exec.scenario.iterationInTest;
  const body = JSON.stringify({
    id: `evt_${RUN}_${n}`,
    object: 'event',
    type: 'customer.updated',
    created: Math.floor(Date.now() / 1000),
    livemode: false,
    data: { object: { id: `cus_${RUN}_${n % CUSTOMERS}`, object: 'customer', metadata: { n: String(n) } } },
  });

  if (!deliver(body, true)) {
    gaveUp.add(1);
    return;
  }
  accepted.add(1);

  if (Math.random() < DUP_RATIO) {
    if (Math.random() < 0.5) {
      const a = signedRequest(body);
      http.batch([[a.method, a.url, a.body, a.params], [a.method, a.url, a.body, a.params]]);
      duplicatesSent.add(2);
    } else {
      deliver(body, false);
      duplicatesSent.add(1);
    }
  }
}

function metric(data, name, field) {
  const m = data.metrics[name];
  return m && m.values[field] !== undefined ? m.values[field] : 0;
}

export function handleSummary(data) {
  const summary = {
    run: RUN,
    rate: RATE,
    duration: DURATION,
    accepted: metric(data, 'events_accepted', 'count'),
    gave_up: metric(data, 'events_gave_up', 'count'),
    duplicates_sent: metric(data, 'duplicates_sent', 'count'),
    retries: metric(data, 'webhook_retries', 'count'),
    requests: metric(data, 'http_reqs', 'count'),
    achieved_rate: metric(data, 'events_accepted', 'rate'),
    ack_p50_ms: metric(data, 'webhook_ack_ms', 'med'),
    ack_p95_ms: metric(data, 'webhook_ack_ms', 'p(95)'),
    ack_max_ms: metric(data, 'webhook_ack_ms', 'max'),
    dropped_iterations: metric(data, 'dropped_iterations', 'count'),
  };
  return { stdout: `K6_SUMMARY ${JSON.stringify(summary)}\n` };
}
