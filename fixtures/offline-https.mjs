import { EventEmitter } from "node:events";
export function request(_url, _opts, cb) {
  const q = new EventEmitter();
  q.destroy = (e) => q.emit("error", e);
  q.end = (b) =>
    queueMicrotask(() => {
      const obj = JSON.parse(b);
      if (obj.eventId)
        process.stderr.write(
          "OFFLINE_EVENT " +
            JSON.stringify({
              name: obj.name,
              receipt: obj.data.receipt,
              data: obj.data,
            }) +
            "\n",
        );
      const r = new EventEmitter();
      r.statusCode = 200;
      cb(r);
      if (obj.challenge)
        r.emit(
          "data",
          Buffer.from(JSON.stringify({ challenge: obj.challenge })),
        );
      r.emit("end");
      q.emit("close");
    });
  return q;
}
