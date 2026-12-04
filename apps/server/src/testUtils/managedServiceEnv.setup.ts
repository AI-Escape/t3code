import { SERVICE_LAUNCHER_CONTEXT_ENV } from "../cloud/serviceProtocol.ts";

// Agents inside a managed T3 service inherit its home, t4 flags and launcher context; CI has none.
for (const name of [
  "T3CODE_HOME",
  "T3_BOOT_SERVICE_UNIT",
  "T4_SERVER_CONFIG",
  "T4_CODEX_DEVELOPER_INSTRUCTIONS",
  SERVICE_LAUNCHER_CONTEXT_ENV,
]) {
  delete process.env[name];
}
