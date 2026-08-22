export const GATEWAY = process.env.GATEWAY_URL ?? 'http://localhost:3000';
export const INVENTORY = process.env.INVENTORY_URL ?? 'http://localhost:3001';
export const PAYMENTS = process.env.PAYMENTS_URL ?? 'http://localhost:3002';
export const SHIPPING = process.env.SHIPPING_URL ?? 'http://localhost:3003';
export const NOTIFICATIONS = process.env.NOTIFICATIONS_URL ?? 'http://localhost:3004';

export const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

export async function json(url, options = {}) {
  const res = await fetch(url, {
    ...options,
    headers: { 'content-type': 'application/json', ...(options.headers ?? {}) },
  });
  const text = await res.text();
  let body;
  try {
    body = text ? JSON.parse(text) : null;
  } catch {
    body = text;
  }
  return { status: res.status, body };
}

export async function waitForHealth(urls, timeoutMs = 120000) {
  const deadline = Date.now() + timeoutMs;
  const pending = new Set(urls);
  while (pending.size && Date.now() < deadline) {
    for (const url of [...pending]) {
      try {
        const res = await fetch(`${url}/readyz`);
        if (res.ok) pending.delete(url);
      } catch {
        /* not up yet */
      }
    }
    if (pending.size) await sleep(1000);
  }
  if (pending.size) throw new Error(`services not ready: ${[...pending].join(', ')}`);
}

export async function placeOrder(body, headers = {}) {
  const res = await json(`${GATEWAY}/orders`, { method: 'POST', body: JSON.stringify(body), headers });
  if (res.status >= 400) throw new Error(`POST /orders failed: ${res.status} ${JSON.stringify(res.body)}`);
  return res.body;
}

const TERMINAL = new Set(['CONFIRMED', 'FAILED']);

export async function waitForTerminal(orderId, timeoutMs = 30000) {
  const deadline = Date.now() + timeoutMs;
  let last = null;
  while (Date.now() < deadline) {
    const { body } = await json(`${GATEWAY}/orders/${orderId}`);
    last = body;
    if (TERMINAL.has(body?.status)) return body;
    await sleep(100);
  }
  throw new Error(`order ${orderId} never reached a terminal state (last: ${last?.status})`);
}

export async function scrapeMetric(baseUrl, metric, labelFilter = '') {
  const res = await fetch(`${baseUrl}/metrics`);
  const text = await res.text();
  let total = 0;
  for (const line of text.split('\n')) {
    if (!line.startsWith(metric)) continue;
    if (labelFilter && !line.includes(labelFilter)) continue;
    const value = Number(line.trim().split(/\s+/).pop());
    if (Number.isFinite(value)) total += value;
  }
  return total;
}

export const ORDER_ITEMS = [
  { sku: 'SKU-KEYBOARD', quantity: 1, unitPriceCents: 12900 },
  { sku: 'SKU-CABLE', quantity: 2, unitPriceCents: 1900 },
];

export function percentile(values, p) {
  if (!values.length) return null;
  const sorted = [...values].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1);
  return sorted[Math.max(idx, 0)];
}

const GREEN = '\x1b[32m';
const RED = '\x1b[31m';
const DIM = '\x1b[2m';
const RESET = '\x1b[0m';

export function makeChecker() {
  const results = [];
  return {
    check(name, condition, detail = '') {
      results.push({ name, ok: Boolean(condition), detail });
      const mark = condition ? `${GREEN}PASS${RESET}` : `${RED}FAIL${RESET}`;
      console.log(`  ${mark}  ${name}${detail ? ` ${DIM}(${detail})${RESET}` : ''}`);
      return Boolean(condition);
    },
    summary() {
      const failed = results.filter((r) => !r.ok);
      console.log(
        `\n${results.length - failed.length}/${results.length} checks passed` +
          (failed.length ? ` ${RED}-- ${failed.map((f) => f.name).join(', ')}${RESET}` : ''),
      );
      return failed.length === 0;
    },
  };
}
