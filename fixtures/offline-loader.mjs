import { registerHooks } from "node:module";
import {readFileSync} from "node:fs";
if(process.env.QQ_TEST_CLOCK_FILE){
 const file=process.env.QQ_TEST_CLOCK_FILE, realNow=Date.now;
 Date.now=()=>{try{return Number(readFileSync(file,"utf8"))||realNow()}catch{return realNow()}};
}
registerHooks({
  resolve(s, c, n) {
    const x = {
      "@tencent-connect/qqbot-nodejs": "offline-sdk.mjs",
      "node:https": "offline-https.mjs",
    }[s];
    if (x) return { url: new URL(x, import.meta.url).href, shortCircuit: true };
    return n(s, c);
  },
});
globalThis.fetch = async (url, opts) => {
  const body = JSON.parse(opts.body);
  if (new URL(url).hostname === "connectors.api.openai.com") {
    if (opts.redirect !== "error" || !opts.headers["webhook-signature"]?.startsWith("v1,"))
      throw Error("unsafe callback");
    if (body.eventId) process.stderr.write("OFFLINE_EVENT " + JSON.stringify({name:body.name,receipt:body.data.receipt,data:body.data}) + "\n");
    return new Response(body.challenge ? JSON.stringify({challenge:body.challenge}) : null, {status:200});
  }
  process.stderr.write(
    "OFFLINE_SEND " +
      JSON.stringify({ path: new URL(url).pathname, hasMsgId: !!body.msg_id, seq:body.msg_seq }) +
      "\n",
  );
  return { ok: true, status: 200, json: async () => ({ id: "fake-accepted" }) };
};
const tick = setInterval(() => {
  const b = globalThis.fakeQQ,
    call = b?.handlers.get("message");
  if (!call) return;
  const spec = process.env.QQ_TEST_EVENT_FILE;
  if (!spec) return;
  void import("node:fs/promises").then(async (f) => {
    try {
      const m = JSON.parse(await f.readFile(spec, "utf8"));
      await f.unlink(spec);
      await call({}, m);
    } catch {}
  });
}, 25);
tick.unref();
