import { createHash } from "node:crypto";
export const safePeer = (x) =>
  typeof x === "string" && /^[A-Za-z0-9_-]{1,256}$/.test(x);
export const safeMessageId = (x) =>
  typeof x === "string" && /^[\x21-\x7e]{1,512}$/.test(x);
export const delegateId = (app, peer) =>
  "d_" +
  createHash("sha256")
    .update(JSON.stringify(["delegate", app, peer]))
    .digest("hex")
    .slice(0, 24);
export const fingerprint = (type, id, group = "") =>
  (type === "group" ? "g_" : "m_") +
  createHash("sha256")
    .update(JSON.stringify([type, group, id]))
    .digest("hex")
    .slice(0, 24);
export function groupCandidate(m) {
  const t = m?.replyTarget;
  if (
    m?.rawEventType !== "GROUP_AT_MESSAGE_CREATE" ||
    m.kind !== "group" ||
    t?.scope !== "group" ||
    t.targetId !== m.groupOpenid ||
    !safePeer(t.targetId) ||
    !safePeer(m.senderId) ||
    !safeMessageId(t.msgId)
  )
    return null;
  return {
    group: fingerprint("group", t.targetId),
    member: fingerprint("member", m.senderId, t.targetId),
    peer: t.targetId,
    msgId: t.msgId,
  };
}
export function groupRoute(m, settings) {
  const c = groupCandidate(m);
  if (!c) return null;
  const rule = settings?.rules?.[c.group];
  if (
    !rule ||
    (rule.mode !== "all" &&
      (rule.mode !== "allowlist" || !rule.members?.includes(c.member)))
  )
    return null;
  return { scope: "group", peer: c.peer, msgId: c.msgId };
}
export const groupScope = (scope) =>
  scope === "group" || scope === "public_group" || scope === "research_group";
export const receiptAge = (scope) => (groupScope(scope) ? 4 : 55) * 60_000;
export function replyRoute(entry, expectedScope, phase, now = Date.now()) {
  if (
    !entry?.delivered ||
    entry.route?.scope !== expectedScope ||
    now - entry.at > receiptAge(expectedScope)
  )
    return null;
  if (groupScope(expectedScope) && expectedScope !== "research_group" && phase !== "final") return null;
  return entry.route;
}
