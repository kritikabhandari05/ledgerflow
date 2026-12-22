// k6 load test: realistic money movement with idempotency keys and retries.
//
//   docker run --rm -i -e BASE_URL=http://host.docker.internal:3000 grafana/k6 run - < loadtest/transfers.js
//   (Linux: add --network host and use BASE_URL=http://localhost:3000)
//
// Raise RATE_LIMIT_PER_MINUTE in .env first, or every VU will hit 429.
import http from "k6/http";
import { check, sleep } from "k6";
import { Trend, Counter } from "k6/metrics";

const BASE = __ENV.BASE_URL || "http://localhost:3000";
const USERS = Number(__ENV.USERS || 50);

export const options = {
  scenarios: {
    transfers: { executor: "ramping-vus", startVUs: 1, stages: [
      { duration: "20s", target: USERS },
      { duration: "60s", target: USERS },
      { duration: "10s", target: 0 },
    ] },
  },
  thresholds: {
    http_req_failed: ["rate<0.01"],
    "http_req_duration{name:create_transfer}": ["p(95)<150", "p(99)<300"],
  },
};

const settleTime = new Trend("transfer_settle_ms", true);
const completed = new Counter("transfers_completed");

const json = (token, extra = {}) => ({
  headers: Object.assign({ "Content-Type": "application/json", Authorization: `Bearer ${token}` }, extra),
});

export function setup() {
  const users = [];
  for (let i = 0; i < USERS; i++) {
    const token = http.post(`${BASE}/v1/dev/token`, JSON.stringify({ userId: `k6-user-${i}` }),
      { headers: { "Content-Type": "application/json" } }).json("token");
    const a = http.post(`${BASE}/v1/accounts`, JSON.stringify({ currency: "INR" }), json(token)).json("id");
    const b = http.post(`${BASE}/v1/accounts`, JSON.stringify({ currency: "INR" }), json(token)).json("id");
    http.post(`${BASE}/v1/accounts/${a}/deposits`, JSON.stringify({ amount: "10000000", currency: "INR" }),
      json(token, { "Idempotency-Key": `seed-${i}` }));
    users.push({ token, a, b });
  }
  return { users };
}

export default function (data) {
  const u = data.users[(__VU - 1) % data.users.length];
  const [from, to] = Math.random() < 0.5 ? [u.a, u.b] : [u.b, u.a];
  const key = `${__VU}-${__ITER}-${Date.now()}`;
  const body = JSON.stringify({ fromAccountId: from, toAccountId: to, amount: String(1 + Math.floor(Math.random() * 500)), currency: "INR" });
  const t0 = Date.now();
  let res = http.post(`${BASE}/v1/transfers`, body, Object.assign(json(u.token, { "Idempotency-Key": key }), { tags: { name: "create_transfer" } }));
  if (res.status >= 500) {
    // Safe to retry: the idempotency key guarantees at-most-once execution.
    res = http.post(`${BASE}/v1/transfers`, body, Object.assign(json(u.token, { "Idempotency-Key": key }), { tags: { name: "create_transfer" } }));
  }
  check(res, { "accepted": (r) => r.status === 202 });
  const id = res.json("id");
  for (let i = 0; i < 40 && id; i++) {
    const s = http.get(`${BASE}/v1/transfers/${id}`, Object.assign(json(u.token), { tags: { name: "poll_transfer" } })).json("status");
    if (s !== "PENDING") {
      settleTime.add(Date.now() - t0);
      if (s === "COMPLETED") completed.add(1);
      break;
    }
    sleep(0.05);
  }
  sleep(0.2);
}
