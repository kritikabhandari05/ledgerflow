// k6 load test: realistic money movement with idempotency keys and retries.
//
// The easy way is `npm run bench`, which starts a clean stack with the right
// limits, runs this three times and fills in docs/BENCHMARKS.md.
//
// To run it by hand against a stack that is already up, first raise
// RATE_LIMIT_PER_MINUTE, RISK_MAX_TRANSFERS_PER_MINUTE and RISK_MAX_DAILY_AMOUNT
// in .env, or most transfers will be rejected. See docs/BENCHMARKS.md.
import http from "k6/http";
import { check, fail, sleep } from "k6";
import { Trend, Counter } from "k6/metrics";

const BASE = __ENV.BASE_URL || "http://localhost:3000";
const USERS = Number(__ENV.USERS || 50);
const HOLD = __ENV.HOLD || "60s"; // time at full load

export const options = {
  scenarios: {
    transfers: { executor: "ramping-vus", startVUs: 1, stages: [
      { duration: "20s", target: USERS },
      { duration: HOLD, target: USERS },
      { duration: "10s", target: 0 },
    ] },
  },
  summaryTrendStats: ["avg", "med", "p(95)", "p(99)", "max"],
  thresholds: {
    checks: ["rate>0.99"],
    http_req_failed: ["rate<0.01"],
    "http_req_duration{name:create_transfer}": ["p(95)<150", "p(99)<300"],
  },
};

const settleTime = new Trend("transfer_settle_ms", true);
const completed = new Counter("transfers_completed");
const notCompleted = new Counter("transfers_not_completed"); // rejected, failed, or still pending after the wait

const json = (token, extra = {}) => ({
  headers: Object.assign({ "Content-Type": "application/json", Authorization: `Bearer ${token}` }, extra),
});

export function setup() {
  const run = Date.now(); // new users and keys every run, so runs don't affect each other
  const users = [];
  for (let i = 0; i < USERS; i++) {
    const token = http.post(`${BASE}/v1/dev/token`, JSON.stringify({ userId: `k6-${run}-${i}` }),
      { headers: { "Content-Type": "application/json" } }).json("token");
    const a = http.post(`${BASE}/v1/accounts`, JSON.stringify({ currency: "INR" }), json(token)).json("id");
    const b = http.post(`${BASE}/v1/accounts`, JSON.stringify({ currency: "INR" }), json(token)).json("id");
    // Fund both accounts: money moves in both directions, so an empty one would cause insufficient_funds.
    for (const acc of [a, b]) {
      const dep = http.post(`${BASE}/v1/accounts/${acc}/deposits`, JSON.stringify({ amount: "10000000", currency: "INR" }),
        json(token, { "Idempotency-Key": `seed-${acc}` }));
      if (dep.status !== 201) fail(`could not fund account: ${dep.status} ${dep.body}`);
    }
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
  let status = "PENDING";
  for (let i = 0; i < 100 && id && status === "PENDING"; i++) {
    status = http.get(`${BASE}/v1/transfers/${id}`, Object.assign(json(u.token), { tags: { name: "poll_transfer" } })).json("status");
    if (status === "PENDING") sleep(0.05);
  }
  if (status !== "PENDING") settleTime.add(Date.now() - t0);
  (status === "COMPLETED" ? completed : notCompleted).add(1);
  sleep(0.2);
}

export function handleSummary({ metrics: m }) {
  const v = (name, stat) => (m[name] && m[name].values[stat]) || 0;
  const result = {
    users: USERS,
    requestsPerSec: v("http_reqs", "rate"),
    transfersPerSec: v("transfers_completed", "rate"),
    createP95: v("http_req_duration{name:create_transfer}", "p(95)"),
    createP99: v("http_req_duration{name:create_transfer}", "p(99)"),
    settleP50: v("transfer_settle_ms", "med"),
    settleP95: v("transfer_settle_ms", "p(95)"),
    completed: v("transfers_completed", "count"),
    notCompleted: v("transfers_not_completed", "count"),
    errorRate: v("http_req_failed", "rate"),
  };
  // `npm run bench` reads the RESULT line
  return { stdout: `\n${JSON.stringify(result, null, 2)}\nRESULT ${JSON.stringify(result)}\n` };
}
