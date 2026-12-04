const minute = 60_000,
  day = 1440 * minute,
  beijing = 8 * 60 * minute;
export const groupScheduleGrace = 10 * minute;
export const groupScheduleHelp =
  "北京时间：@机器人 定时任务 每天 09:00 内容；或 @机器人 定时任务 2026-12-05 09:00 内容。查看：我的定时任务；取消：取消定时任务 编号。";
const spoken =
  /^(?:请帮我|请|帮我)?\s*(每天|今天|明天|后天)\s*(凌晨|早上|上午|中午|下午|傍晚|晚上)?\s*(\d{1,2}|[零一二两三四五六七八九十]{1,3})(?:[:：]([0-5]\d)|[点时]\s*(?:(半)|([0-5]?\d)分)?)\s*[,，]?\s*((?:帮我|给我)?(?:推送|提醒|通知|播报|查询|查一下|查|发送|总结|整理)[^\r\n]{1,280})$/;
const smallNumbers = "零一二三四五六七八九";
function spokenHour(s) {
  if (/^\d+$/.test(s)) return Number(s);
  s = s.replace("两", "二");
  if (s.length === 1 && s !== "十") return smallNumbers.indexOf(s);
  const pair = /^([一二])?十([一二三四五六七八九])?$/.exec(s);
  return pair
    ? (pair[1] ? smallNumbers.indexOf(pair[1]) : 1) * 10 +
        (pair[2] ? smallNumbers.indexOf(pair[2]) : 0)
    : -1;
}

export function groupScheduleCommand(text, now = Date.now()) {
  // The SDK may retain the leading @ markup.
  text = text.replace(/^<@!?[A-Za-z0-9_-]+>\s*/, "").trim();
  if (text === "我的定时任务") return { kind: "list" };
  const cancel = /^取消定时任务\s+([a-f0-9]{12})$/.exec(text);
  if (cancel) return { kind: "cancel", id: cancel[1] };
  const formal = /^(定时任务|取消定时任务)(?:\s|$)/.test(text);
  const m =
    /^定时任务\s+(每天|\d{4}-\d{2}-\d{2})\s+([01]\d|2[0-3]):([0-5]\d)\s+([^\r\n]{1,300})$/.exec(
      text,
    );
  let when, hour, min, body;
  if (m) [when, hour, min, body] = [m[1], Number(m[2]), Number(m[3]), m[4]];
  else if (formal) return { kind: "help" };
  else {
    // Do not turn questions, examples or quoted text into schedules.
    if (/[?？]$/.test(text)) return null;
    const v = spoken.exec(text);
    if (!v) {
      if (
        /^(?:请帮我|请|帮我)?\s*(?:每天|今天|明天|后天)\s*(?:凌晨|早上|上午|中午|下午|傍晚|晚上)?\s*(?:推送|提醒|通知|播报|发送).+/.test(
          text,
        )
      )
        return { kind: "ambiguous_time" };
      return null;
    }
    const part = v[2];
    when = v[1];
    hour = spokenHour(v[3]);
    min = v[5] ? 30 : Number(v[4] ?? v[6] ?? 0);
    body = v[7];
    if (hour < 0 || hour > 23) return { kind: "ambiguous_time" };
    if (["下午", "傍晚", "晚上"].includes(part) && hour > 0 && hour < 12)
      hour += 12;
    if (
      (["凌晨", "早上", "上午"].includes(part) && hour >= 12) ||
      (part === "中午" && (hour < 11 || hour > 13)) ||
      (["下午", "傍晚", "晚上"].includes(part) && (hour === 0 || hour === 12))
    )
      return { kind: "ambiguous_time" };
  }
  const daily = when === "每天";
  const offset = when === "明天" ? day : when === "后天" ? 2 * day : 0;
  const date =
    daily || ["今天", "明天", "后天"].includes(when)
      ? new Date(now + beijing + offset).toISOString().slice(0, 10)
      : when;
  const base = Date.parse(date + "T00:00:00Z");
  if (
    !Number.isFinite(base) ||
    new Date(base).toISOString().slice(0, 10) !== date
  )
    return { kind: "help" };
  let at = base - beijing + (hour * 60 + min) * minute;
  if (daily && at <= now) at += day;
  if (at <= now || at > now + 30 * day) return { kind: "invalid_time" };
  return { kind: "create", daily, at, text: body };
}

export const formatBeijing = (ts) =>
  new Date(ts + beijing).toISOString().slice(0, 16).replace("T", " ");
export const advanceDaily = (due, now) =>
  due + (Math.floor((now - due) / day) + 1) * day;
