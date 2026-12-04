import test from "node:test";
import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

test("private subscriptions honor granted lifetimes, survive a restart, and stay revoked after unsubscribe", () => {
  const dir = mkdtempSync(path.join(tmpdir(), "qq-subscriptions-"));
  const configFile = path.join(dir, "config.json");
  const params = {
    name: "qq.message_received",
    delivery: {
      mode: "webhook",
      url: "https://connectors.api.openai.com/webhook/mcp-events/offline_fixture",
      secret: "whsec_" + Buffer.alloc(32, 1).toString("base64"),
    },
  };
  const status = ["tools/call", { name: "qq_status" }];
  const subscribe = (opts) => ["events/subscribe", { ...params, ...opts }];
  function run(...calls) {
    const input = calls.map(([method, params], id) =>
      JSON.stringify({ jsonrpc: "2.0", id, method, params })).join("\n") + "\n";
    const r = spawnSync(process.execPath,
      ["--import", "./fixtures/offline-loader.mjs", "bridge.mjs"],
      { env: { ...process.env, QQ_DOT_CONFIG: configFile, QQ_TEST_EVENT_FILE: "" },
        input, encoding: "utf8", timeout: 5000 });
    assert.equal(r.status, 0, r.stderr);
    return r.stdout.trim().split("\n").map(JSON.parse);
  }
  try {
    writeFileSync(configFile, JSON.stringify({
      qq: { appId: "123456", appSecret: "fixture" },
      openai: { tunnelId: "tunnel_" + "1".repeat(32), apiKey: "fixture" },
      stateDir: path.join(dir, "state"),
    }), { mode: 0o600 });
    const now = Date.now();
    const [bad, standard, short, forever] = run(
      subscribe({ ttlMs: -1 }), subscribe({}),
      subscribe({ ttlMs: 60_000 }), subscribe({ ttlMs: null }));
    assert.equal(bad.error.code, -32602);
    assert.ok(Date.parse(standard.result.refreshBefore) > now + 6 * 86_400_000);
    assert.ok(Date.parse(short.result.refreshBefore) < now + 70_000);
    assert.equal(forever.result.refreshBefore, null);
    assert.equal(forever.result.id, standard.result.id);
    const [restored] = run(status, ["events/unsubscribe", params]);
    assert.equal(restored.result.structuredContent.subscribed, true);
    const [revoked] = run(status);
    assert.equal(revoked.result.structuredContent.subscribed, false);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
