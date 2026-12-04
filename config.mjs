import fs from "node:fs";
import path from "node:path";
import os from "node:os";
import { fileURLToPath } from "node:url";
const root = path.dirname(fileURLToPath(import.meta.url));
export const defaultConfig = path.join(root, "config.json");
export const defaultState = path.join(
  os.homedir(),
  ".local",
  "state",
  "qq-dot-bridge",
);
const goodObj = (x) => x !== null && typeof x === "object" && !Array.isArray(x);
const keys = (o, set) =>
  goodObj(o) && Object.keys(o).every((x) => set.includes(x));
const value = (v, max) =>
  typeof v === "string" &&
  v.length > 0 &&
  v.length <= max &&
  !/[\x00-\x20\x7f]/.test(v);
const fail = (field) => {
  throw Error("配置项无效：" + field);
};
export function validateConfig(c) {
  if (
    !keys(c, [
      "qq",
      "openai",
      "groups",
      "trustedQQ",
      "publicTasks",
      "managedNetwork",
      "publicTaskLimits",
      "stateDir",
      "tunnelClient",
    ])
  )
    fail("根对象");
  if (c.publicTasks !== undefined && typeof c.publicTasks !== "boolean")
    fail("publicTasks");
  if (c.managedNetwork !== undefined && typeof c.managedNetwork !== "boolean")
    fail("managedNetwork");
  const limits = c.publicTaskLimits === undefined ? {} : c.publicTaskLimits;
  if (
    !keys(limits, ["maxPerMinute", "maxActiveReceipts"]) ||
    Object.values(limits).some((n) => !Number.isSafeInteger(n) || n < 0)
  )
    fail("publicTaskLimits");
  if (
    !keys(c.qq, ["appId", "appSecret"]) ||
    typeof c.qq.appId !== "string" ||
    !/^\d{5,32}$/.test(c.qq.appId) ||
    !value(c.qq.appSecret, 512)
  )
    fail("qq");
  if (
    !keys(c.openai, ["tunnelId", "apiKey"]) ||
    typeof c.openai.tunnelId !== "string" ||
    !/^tunnel_[a-f0-9]{32}$/.test(c.openai.tunnelId) ||
    !value(c.openai.apiKey, 512)
  )
    fail("openai");
  const g = c.groups ?? {},
    rules = g.rules ?? {};
  if (
    !keys(g, ["rules", "discover", "researchGroup", "researchDiscoveryCode", "allowScheduledTasks", "scheduledBackend"]) ||
    !goodObj(rules) ||
    Object.keys(rules).length > 50 ||
    (g.discover !== undefined && typeof g.discover !== "boolean")
  )
    fail("groups");
  if (g.researchGroup !== undefined &&
      (typeof g.researchGroup !== "string" || !/^g_[0-9a-f]{24}$/.test(g.researchGroup)))
    fail("groups.researchGroup");
  if (g.researchDiscoveryCode !== undefined &&
      (typeof g.researchDiscoveryCode !== "string" || !/^[0-9a-f]{16}$/.test(g.researchDiscoveryCode)))
    fail("groups.researchDiscoveryCode");
  if (g.allowScheduledTasks !== undefined &&
      (typeof g.allowScheduledTasks !== "boolean" || (g.allowScheduledTasks && (!c.publicTasks || !g.researchGroup))))
    fail("groups.allowScheduledTasks (需要指定研究群和公开任务通道)");
  if (g.scheduledBackend !== undefined &&
      (!["local", "dot"].includes(g.scheduledBackend) || (g.scheduledBackend === "dot" && !g.allowScheduledTasks)))
    fail("groups.scheduledBackend (dot 需要开启指定群定时任务)");
  for (const [id, r] of Object.entries(rules)) {
    if (
      !/^g_[a-f0-9]{24}$/.test(id) ||
      !keys(r, ["mode", "members"]) ||
      !["allowlist", "all"].includes(r.mode)
    )
      fail("groups.rules");
    if (
      r.members !== undefined &&
      (!Array.isArray(r.members) ||
        r.members.length > 500 ||
        r.members.some(
          (x) => typeof x !== "string" || !/^m_[a-f0-9]{24}$/.test(x),
        ))
    )
      fail("groups.rules.members");
    if (r.mode === "all" && r.members?.length)
      fail("groups.rules.members (all 不接受名单)");
  }
  if (
    c.stateDir !== undefined &&
    (typeof c.stateDir !== "string" ||
      !path.isAbsolute(c.stateDir) ||
      /[\x00-\x1f]/.test(c.stateDir))
  )
    fail("stateDir");
  if (
    c.tunnelClient !== undefined &&
    (typeof c.tunnelClient !== "string" ||
      !path.isAbsolute(c.tunnelClient) ||
      /[\x00-\x1f]/.test(c.tunnelClient))
  )
    fail("tunnelClient");
  const d = c.trustedQQ ?? {},
    allowlist = d.allowlist ?? [];
  if (
    !keys(d, ["discoveryCode", "allowlist"]) ||
    (d.discoveryCode !== undefined &&
      (typeof d.discoveryCode !== "string" ||
        !/^[0-9a-f]{32}$/.test(d.discoveryCode))) ||
    !Array.isArray(allowlist) ||
    allowlist.length > 100 ||
    allowlist.some((x) => typeof x !== "string" || !/^d_[a-f0-9]{24}$/.test(x))
  )
    fail("trustedQQ");
  return {
    ...c,
    publicTasks: c.publicTasks ?? false,
    managedNetwork: c.managedNetwork ?? false,
    publicTaskLimits: { maxPerMinute: 12, maxActiveReceipts: 30, ...limits },
    stateDir: c.stateDir ?? defaultState,
    groups: { ...g, discover: g.discover ?? false, rules, scheduledBackend: g.scheduledBackend ?? "local", allowScheduledTasks: g.allowScheduledTasks ?? false },
    trustedQQ: { discoveryCode: d.discoveryCode, allowlist },
  };
}
export function readConfig(f = defaultConfig) {
  const fd = fs.openSync(
    f,
    fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK,
  );
  try {
    const st = fs.fstatSync(fd);
    if (
      !st.isFile() ||
      st.size < 2 ||
      st.size > 65536 ||
      st.uid !== process.getuid() ||
      (st.mode & 0o077) !== 0 ||
      st.nlink !== 1
    )
      throw Error(
        "配置必须是当前用户的单一普通文件，权限 0600，且不超过 64 KiB",
      );
    const b = Buffer.alloc(65537),
      n = fs.readSync(fd, b, 0, b.length, 0);
    if (n > 65536) throw Error("配置超过 64 KiB");
    let cfg;
    try {
      cfg = JSON.parse(b.toString("utf8", 0, n));
    } catch {
      throw Error("配置文件不是有效 JSON");
    }
    return validateConfig(cfg);
  } finally {
    fs.closeSync(fd);
  }
}
export function stateDirectory(f) {
  fs.mkdirSync(f, { recursive: true, mode: 0o700 });
  const st = fs.lstatSync(f);
  if (
    !st.isDirectory() ||
    st.uid !== process.getuid() ||
    (st.mode & 0o077) !== 0
  )
    throw Error("状态目录必须由当前用户独占，权限 0700");
  const target = fs.realpathSync(f),
    repo = fs.realpathSync(root);
  if (target === repo || target.startsWith(repo + path.sep))
    throw Error("运行目录必须放在源码目录外");
  return target;
}
