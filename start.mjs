import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { spawn, spawnSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { defaultConfig, readConfig, stateDirectory } from "./config.mjs";

process.umask(0o077);
const root = path.dirname(fileURLToPath(import.meta.url));
const args = process.argv.slice(2);
const check = args[0] === "--check";
if (check) args.shift();
if (args.length > 1) {
  console.error("用法：node start.mjs [--check] [/path/to/config.json]");
  process.exit(2);
}
let lock,
  child,
  logFd,
  ownLock = false;
const cleanup = () => {
  if (!ownLock) return;
  try {
    fs.unlinkSync(lock);
  } catch {}
  ownLock = false;
};
function shellArg(s) {
  if (/[\x00-\x1f'\\]/.test(s))
    throw Error("启动路径不能包含控制字符、单引号或反斜杠");
  return "'" + s + "'";
}
try {
  const file = path.resolve(args[0] ?? defaultConfig),
    cfg = readConfig(file);
  if (
    cfg.qq.appId === "000000" ||
    cfg.openai.tunnelId === "tunnel_" + "0".repeat(32) ||
    cfg.qq.appSecret.startsWith("REPLACE_WITH_") ||
    cfg.openai.apiKey.startsWith("REPLACE_WITH_")
  )
    throw Error("请先把配置中的示例值替换成你的真实凭据。");
  const command =
    shellArg(process.execPath) + " " + shellArg(path.join(root, "bridge.mjs"));
  if (check) {
    console.log("配置格式和读取权限通过；未启动服务或连接 QQ。");
    process.exit(0);
  }
  const localBin = path.join(root, ".tools", "tunnel-client");
  const bin =
    cfg.tunnelClient ?? (fs.existsSync(localBin) ? localBin : "tunnel-client");
  const state = stateDirectory(cfg.stateDir);
  lock = path.join(state, "launch.lock");
  try {
    const fd = fs.openSync(lock, "wx", 0o600);
    ownLock = true;
    try {
      fs.writeFileSync(fd, String(process.pid) + "\n");
    } finally {
      fs.closeSync(fd);
    }
  } catch {
    throw Error(
      "运行目录已锁定。请先停止旧实例；确认无旧进程后才能移除残留 launch.lock。",
    );
  }
  const logName = "./bridge.log";
  const logPath = new URL(logName, import.meta.url);
  try {
    logFd = fs.openSync(logPath, fs.constants.O_WRONLY | fs.constants.O_CREAT |
      fs.constants.O_APPEND | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK, 0o600);
    const logStat = fs.fstatSync(logFd);
    if (!logStat.isFile() || logStat.uid !== process.getuid() ||
        (logStat.mode & 0o077) || logStat.nlink !== 1)
      throw Error("日志文件不安全");
    fs.writeSync(logFd, "\n[" + new Date().toISOString() + "] QQ Dot Bridge 启动\n");
  } catch {
    throw Error("无法写入私有日志文件，请检查项目目录下的 " + logName);
  }
  console.log("运行日志（相对于项目根目录）：" + logName);
  const stdio = ["inherit", logFd, logFd];
  const pdir = path.join(state, "profiles");
  fs.mkdirSync(pdir, { recursive: true, mode: 0o700 });
  if (!fs.lstatSync(pdir).isDirectory() || fs.lstatSync(pdir).mode & 0o077)
    throw Error("隧道配置目录权限不安全");
  const profile = "qq-dot-bridge";
  const profileFile = path.join(pdir, profile + ".yaml");
  const env = {
    ...process.env,
    QQ_DOT_CONFIG: file,
    CONTROL_PLANE_API_KEY: cfg.openai.apiKey,
    QQ_DOT_PAIR_CODE: randomBytes(16).toString("hex"),
  };
  if (cfg.managedNetwork) env.NODE_USE_ENV_PROXY = "1";
  const initEnv = { ...env };
  delete initEnv.CONTROL_PLANE_API_KEY;
  delete initEnv.QQ_DOT_PAIR_CODE;
  const init = spawnSync(
    bin,
    [
      "init",
      "--force",
      "--sample",
      "sample_mcp_stdio_local",
      "--profile",
      profile,
      "--profile-dir",
      pdir,
      "--health-listen-addr",
      "127.0.0.1:0",
      "--tunnel-id",
      cfg.openai.tunnelId,
      "--mcp-command",
      command,
    ],
    { stdio, env: initEnv },
  );
  if (init.error?.code === "ENOENT")
    throw Error(
      "找不到 tunnel-client；请按 README 安装到项目的 .tools/，或检查配置中显式指定的路径。",
    );
  if (init.error?.code === "EACCES" || init.error?.code === "EPERM")
    throw Error("无法执行 tunnel-client；请检查文件执行权限和系统限制。");
  if (init.error || init.status !== 0)
    throw Error("tunnel-client init 执行失败；详细原因见运行日志。");
  if (!fs.existsSync(profileFile))
    throw Error("tunnel-client init 未生成配置文件；请核对客户端版本。");
  console.log(
    "\n仅在首次绑定时，在 QQ 私聊向自己的机器人发送以下临时配对码（5 分钟内有效，勿转发）：\n绑定 " +
      env.QQ_DOT_PAIR_CODE +
      "\n",
  );
  child = spawn(bin, ["run", "--profile-file", profileFile], {
    stdio,
    env,
  });
  for (const sig of ["SIGINT", "SIGTERM"])
    process.on(sig, () => child?.kill(sig));
  child.once("error", () => {
    console.error("隧道客户端启动失败，详细信息见运行日志。");
    cleanup();
    process.exitCode = 1;
  });
  child.once("exit", (code, signal) => {
    cleanup();
    process.exitCode = code ?? (signal === "SIGINT" ? 130 : 1);
    if ((code && code !== 130) || (signal && !["SIGINT", "SIGTERM"].includes(signal)))
      console.error("隧道客户端异常退出，详细信息见运行日志。");
  });
} catch (e) {
  cleanup();
  console.error(
    e?.code === "ENOENT"
      ? "找不到配置文件；请按 README 在项目根目录创建 config.json。"
      : e?.code
        ? "本地配置或文件权限检查失败。"
        : e.message,
  );
  process.exitCode = 1;
} finally {
  if (logFd !== undefined) fs.closeSync(logFd);
}
