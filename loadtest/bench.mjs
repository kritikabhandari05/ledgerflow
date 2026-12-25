// Load test in one command:  npm run bench            (50 users)
//                            node loadtest/bench.mjs 100   (100 users)
//
// 1. Starts a separate, empty copy of the stack (project "ledgerflow-bench") with
//    the rate and risk limits raised. Your normal stack is stopped, not deleted.
// 2. Fires 50 deposits at the same instant (the case that used to deadlock).
// 3. Runs the k6 load test three times.
// 4. Checks that the books still balance.
// 5. Writes the results and your machine's specs into docs/BENCHMARKS.md.
import { spawn, spawnSync } from "node:child_process";
import { readFileSync, writeFileSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const PROJECT = "ledgerflow-bench";
const API = "http://localhost:3000";
const USERS = Number(process.argv[2] ?? 50);
const RUNS = Number(process.env.RUNS ?? 3);
const DEPOSITS = 50;
const SERVICES = ["postgres", "kafka", "migrate", "api", "worker", "risk"];

if (!Number.isInteger(USERS) || USERS < 1) {
  console.error("Usage: node loadtest/bench.mjs [number of users]");
  process.exit(1);
}

// These override .env for this run only.
const env = {
  ...process.env,
  ENABLE_DEV_TOKENS: "true",
  RATE_LIMIT_PER_MINUTE: "1000000",
  RISK_MAX_TRANSFERS_PER_MINUTE: "1000000",
  RISK_MAX_DAILY_AMOUNT: "1000000000000",
};

const step = (msg) => console.log(`\n=== ${msg}`);
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function docker(args, { allowFail = false } = {}) {
  const r = spawnSync("docker", args, { cwd: root, env, stdio: "inherit" });
  if (r.status !== 0 && !allowFail) throw new Error(`docker ${args.join(" ")} failed`);
}
const compose = (...args) => docker(["compose", "-p", PROJECT, ...args]);

async function call(method, url, { token, key, body } = {}) {
  const res = await fetch(API + url, {
    method,
    headers: {
      ...(body && { "content-type": "application/json" }),
      ...(token && { authorization: `Bearer ${token}` }),
      ...(key && { "idempotency-key": key }),
    },
    body: body && JSON.stringify(body),
  });
  return { status: res.status, body: await res.json() };
}
const tokenFor = async (userId, role = "user") => (await call("POST", "/v1/dev/token", { body: { userId, role } })).body.token;

async function newAccount(userId) {
  const token = await tokenFor(userId);
  const { body } = await call("POST", "/v1/accounts", { token, body: { currency: "INR" } });
  return { token, id: body.id };
}
const deposit = (acc, key, amount) =>
  call("POST", `/v1/accounts/${acc.id}/deposits`, { token: acc.token, key, body: { amount, currency: "INR" } });

async function waitForApi() {
  for (let i = 0; i < 90; i++) {
    try {
      if ((await fetch(`${API}/readyz`)).ok) return;
    } catch {
      /* not up yet */
    }
    await sleep(1000);
  }
  throw new Error("the API did not start; see: docker compose -p ledgerflow-bench logs api");
}

/** One transfer all the way through Kafka, so the first k6 run doesn't include start-up time. */
async function warmUp() {
  const a = await newAccount("warmup");
  const b = await newAccount("warmup");
  await deposit(a, "warmup-deposit", "1000");
  const body = { fromAccountId: a.id, toAccountId: b.id, amount: "10", currency: "INR" };
  const { id } = (await call("POST", "/v1/transfers", { token: a.token, key: "warmup-transfer", body })).body;
  for (let i = 0; i < 60; i++) {
    const { status } = (await call("GET", `/v1/transfers/${id}`, { token: a.token })).body;
    if (status === "COMPLETED") return;
    if (status !== "PENDING") throw new Error(`warm-up transfer was ${status}`);
    await sleep(1000);
  }
  throw new Error("warm-up transfer never completed; see: docker compose -p ledgerflow-bench logs worker risk");
}

async function depositBurst() {
  const accounts = [];
  for (let i = 0; i < DEPOSITS; i++) accounts.push(await newAccount(`burst-${i}`));
  const started = performance.now();
  const results = await Promise.all(accounts.map((a, i) => deposit(a, `burst-${i}`, "500")));
  return { ok: results.filter((r) => r.status === 201).length, ms: Math.round(performance.now() - started) };
}

/** Runs k6 inside the stack's own network, so it works the same on Windows, macOS and Linux. */
function k6() {
  return new Promise((resolve, reject) => {
    const args = ["run", "--rm", "-i", "--network", `${PROJECT}_default`, "-e", "BASE_URL=http://api:3000", "-e", `USERS=${USERS}`];
    if (process.env.HOLD) args.push("-e", `HOLD=${process.env.HOLD}`);
    const p = spawn("docker", [...args, "grafana/k6:0.54.0", "run", "--quiet", "-"], { cwd: root, stdio: ["pipe", "pipe", "inherit"] });
    let out = "";
    p.stdout.on("data", (d) => (out += d));
    p.on("error", reject);
    p.on("close", () => {
      const line = out.split(/\r?\n/).find((l) => l.startsWith("RESULT "));
      if (line) resolve(JSON.parse(line.slice(7)));
      else reject(new Error(`k6 gave no result:\n${out}`));
    });
    p.stdin.end(readFileSync(path.join(root, "loadtest/transfers.js")));
  });
}

const ms = (n) => `${Math.round(n)} ms`;

function report(runs, burst, transfers) {
  const rows = [
    ["Requests per second", (r) => r.requestsPerSec.toFixed(0)],
    ["Transfers completed per second", (r) => r.transfersPerSec.toFixed(1)],
    ["Create transfer, p95 / p99", (r) => `${ms(r.createP95)} / ${ms(r.createP99)}`],
    ["Request to COMPLETED, median / p95", (r) => `${ms(r.settleP50)} / ${ms(r.settleP95)}`],
    ["Transfers completed", (r) => String(r.completed)],
    ["Transfers not completed", (r) => String(r.notCompleted)],
    ["Failed HTTP requests", (r) => `${(r.errorRate * 100).toFixed(2)}%`],
  ];
  const middle = [...runs].sort((a, b) => a.createP95 - b.createP95)[Math.floor((runs.length - 1) / 2)];
  return [
    `Measured ${new Date().toISOString().slice(0, 10)} with \`npm run bench\`, ${USERS} virtual users.`,
    "",
    `- Machine: ${os.cpus()[0]?.model.trim() ?? "unknown CPU"} (${os.cpus().length} threads), ${Math.round(os.totalmem() / 2 ** 30)} GB RAM, ${process.platform === "win32" ? os.version() : `${os.type()} ${os.release()}`}`,
    "- Everything, including k6, ran on this one machine and shared its CPU.",
    "",
    `| Metric | ${runs.map((r, i) => `Run ${i + 1}${r === middle ? " (middle)" : ""}`).join(" | ")} |`,
    `|---|${runs.map(() => "---").join("|")}|`,
    ...rows.map(([name, f]) => `| ${name} | ${runs.map(f).join(" | ")} |`),
    "",
    `- ${DEPOSITS} deposits at the same instant: ${burst.ok} succeeded, ${burst.ms} ms in total.`,
    `- Reconciliation afterwards: \`"ok": true\` with ${transfers} completed transfers in the books.`,
  ].join("\n");
}

function save(text) {
  const file = path.join(root, "docs/BENCHMARKS.md");
  const doc = readFileSync(file, "utf8");
  const [start, end] = ["<!-- bench:start -->", "<!-- bench:end -->"];
  const i = doc.indexOf(start);
  const j = doc.indexOf(end);
  if (i < 0 || j < i) throw new Error(`${start} / ${end} markers are missing from docs/BENCHMARKS.md`);
  writeFileSync(file, `${doc.slice(0, i + start.length)}\n${text}\n${doc.slice(j)}`);
}

async function main() {
  if (spawnSync("docker", ["info"], { stdio: "ignore" }).status !== 0) {
    throw new Error("Docker isn't running. Open Docker Desktop, wait until it says the engine is running, and try again.");
  }
  step("Stopping your normal stack (its data is kept)");
  docker(["compose", "stop"], { allowFail: true });

  try {
    step("Starting a clean stack for the benchmark");
    compose("down", "-v", "--remove-orphans");
    compose("up", "--build", "-d", ...SERVICES);
    await waitForApi();
    await warmUp();

    step(`${DEPOSITS} deposits at the same instant`);
    const burst = await depositBurst();
    console.log(`${burst.ok} of ${DEPOSITS} succeeded in ${burst.ms} ms`);

    const runs = [];
    for (let i = 1; i <= RUNS; i++) {
      step(`Load test ${i} of ${RUNS}: ${USERS} users, about a minute and a half`);
      const r = await k6();
      runs.push(r);
      console.log(`create p95 ${ms(r.createP95)}, settle p95 ${ms(r.settleP95)}, ${r.completed} completed, ${r.notCompleted} not completed`);
    }

    step("Checking the books");
    const books = (await call("GET", "/v1/admin/reconciliation", { token: await tokenFor("ops", "admin") })).body;
    console.log(JSON.stringify(books, null, 2));
    if (!books.ok) throw new Error("reconciliation failed, so the results were not saved");
    const completed = runs.reduce((n, r) => n + r.completed, 0);
    if (completed === 0) throw new Error("no transfer completed, so the results were not saved");

    const text = report(runs, burst, completed);
    save(text);
    step("Saved to docs/BENCHMARKS.md");
    console.log(text);
  } finally {
    step("Removing the benchmark stack");
    docker(["compose", "-p", PROJECT, "down", "-v"], { allowFail: true });
  }
  console.log("\nTo start your normal stack again: docker compose up -d");
}

main().catch((err) => {
  console.error(`\nBenchmark stopped: ${err.message}`);
  process.exit(1);
});
