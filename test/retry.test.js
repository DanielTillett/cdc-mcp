import assert from "node:assert/strict";
import { test } from "node:test";
import axios from "axios";
import { CDCClient } from "../build/cdc-client.js";

function client(t, get) {
  t.mock.method(axios, "create", () => ({ get }));
  return new CDCClient();
}

test("YRBSS pages use a stable order and a bounded lookup", async (t) => {
  const api = client(t, async (url, config) => {
    assert.match(url, /svam-8dhg\.json$/);
    assert.ok(config.signal instanceof AbortSignal);
    assert.equal(config.signal.aborted, false);
    assert.equal(config.params.$order, ":id");
    assert.equal(config.params.$limit, 1);
    assert.equal(config.params.$offset, 0);
    return { data: [{ locationabbr: "CA" }] };
  });
  const result = await api.getYRBSSData("CA", undefined, undefined, 1);
  assert.equal(result.data[0].locationabbr, "CA");
});

test("a shared CDC deadline stops backoff before another request", async (t) => {
  const deadline = new AbortController();
  t.mock.method(AbortSignal, "timeout", (ms) => {
    assert.equal(ms, 115000);
    return deadline.signal;
  });
  let attempts = 0;
  const api = client(t, async () => {
    if (++attempts > 1) return { data: [] };
    setImmediate(() => deadline.abort());
    throw new axios.AxiosError("reset", "ECONNRESET");
  });
  await assert.rejects(api.getYRBSSData(), /deadline exceeded/i);
  assert.equal(attempts, 1);
});

test("an unrelated cancellation is not retried", async (t) => {
  let attempts = 0;
  const api = client(t, async () => {
    if (++attempts > 1) return { data: [] };
    throw new axios.CanceledError();
  });
  await assert.rejects(api.getYRBSSData(), /canceled/);
  assert.equal(attempts, 1);
});

test("YRBSS can wait for a slow first byte while keeping the same query on retry", async (t) => {
  const calls = [];
  t.mock.method(axios, "create", (options) => {
    assert.ok(options.timeout > 85318 && options.timeout < 115000);
    return {
      async get(url, config) {
        calls.push([url, config.params, config.signal]);
        if (calls.length === 1)
          throw new axios.AxiosError("reset", "ECONNRESET");
        return { data: [{ locationabbr: "CA" }] };
      },
    };
  });
  const result = await new CDCClient().getYRBSSData(
    "CA",
    undefined,
    2021,
    10,
    20,
  );
  assert.equal(result.count, 1);
  assert.equal(calls.length, 2);
  assert.deepEqual(calls[0], calls[1]);
  assert.equal(calls[1][1].$offset, 20);
  assert.equal(calls[1][1].$order, ":id");
  assert.equal(calls[0][2], calls[1][2]);
});

test("both air quality requests share the same deadline", async (t) => {
  const signals = [];
  const api = client(t, async (url, config) => {
    signals.push(config.signal);
    return { data: [] };
  });
  await api.getEnvironmentalHealth("combined");
  assert.equal(signals.length, 2);
  assert.ok(signals[0] instanceof AbortSignal);
  assert.equal(signals[0], signals[1]);
});

test("a long HTTP-date Retry-After does not trigger an early retry", async (t) => {
  let attempts = 0;
  const api = client(t, async () => {
    if (++attempts > 1) return { data: [] };
    const headers = {
      "retry-after": new Date(Date.now() + 90000).toUTCString(),
    };
    throw new axios.AxiosError(
      "busy",
      "ERR_BAD_REQUEST",
      undefined,
      undefined,
      { status: 429, headers },
    );
  });
  await assert.rejects(api.getYRBSSData(), /rate limit/);
  assert.equal(attempts, 1);
});

test("a late timer cannot release two CDC requests at once", async (t) => {
  const starts = [];
  const api = client(t, async () => {
    starts.push(performance.now());
    return { data: [] };
  });
  const all = Promise.all(Array.from({ length: 3 }, () => api.getYRBSSData()));
  await new Promise((resolve) => setTimeout(resolve, 50));
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 1100);
  await all;
  assert.equal(starts.length, 3);
  assert.ok(starts[2] - starts[1] >= 490);
});
