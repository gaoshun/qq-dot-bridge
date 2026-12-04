export class QQBot {
  constructor() {
    this.handlers = new Map();
    this.api = { getToken: async () => "fake-token" };
    globalThis.fakeQQ = this;
  }
  on(k, fn) {
    this.handlers.set(k, fn);
    return this;
  }
  async start() {
    this.handlers.get("ready")?.();
  }
  stop() {}
}
