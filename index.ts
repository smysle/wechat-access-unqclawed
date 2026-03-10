import crypto from "node:crypto";
import type { OpenClawPluginApi } from "openclaw/plugin-sdk";
import { emptyPluginConfigSchema } from "openclaw/plugin-sdk";
import { runWechatWsClient } from "./websocket/index.js";
import { setWecomRuntime, getWecomRuntime } from "./common/runtime.js";
import {
  performLogin,
  performDeviceBinding,
  loadState,
  clearState,
  saveState,
  getDeviceGuid,
  getEnvironment,
  QClawAPI,
  TokenExpiredError,
  buildAuthUrl,
  fetchQrUuid,
  fetchQrImageDataUrl,
  pollQrStatus,
} from "./auth/index.js";
import type { QClawEnvironment } from "./auth/index.js";
import { nested } from "./auth/utils.js";

// ============================================
// 常量
// ============================================

const CHANNEL_ID = "wechat-access-unqclawed";

// ============================================
// 工具函数
// ============================================

function createEnvelope(params: {
  message: Record<string, unknown>;
  method: string;
  payload: Record<string, unknown>;
}) {
  return {
    msg_id: crypto.randomUUID(),
    guid: String((params.message as any).guid ?? ""),
    user_id: String((params.message as any).user_id ?? ""),
    method: params.method,
    payload: params.payload,
  };
}

function extractPromptText(message: Record<string, unknown>): string {
  const payload = message?.payload as Record<string, unknown> | undefined;
  const content = Array.isArray(payload?.content) ? payload!.content : [];
  return content
    .filter(
      (item: any) => item && item.type === "text" && typeof item.text === "string",
    )
    .map((item: any) => item.text as string)
    .join("\n")
    .trim();
}

function buildSessionKey(sessionId: string): string {
  return `agent:main:${CHANNEL_ID}:dm:${sessionId}`;
}

function getChannelConfig(cfg: any) {
  return cfg?.channels?.[CHANNEL_ID] || {};
}

function resolveAccount(cfg: any, accountId = "main") {
  const channelCfg = getChannelConfig(cfg);
  return {
    accountId,
    enabled: channelCfg.enabled !== false,
    token: channelCfg.token || "",
    wsUrl: channelCfg.wsUrl || "",
    guid: channelCfg.guid || "",
    userId: channelCfg.userId || "",
    name: channelCfg.name || "WeChat Access",
  };
}

// ============================================
// 消息处理（参考 reloadggg/wechat-access-plugin）
// ============================================

async function handlePrompt(params: {
  ctx: any;
  ws: WebSocket;
  message: Record<string, unknown>;
}) {
  const { ctx, ws, message } = params;
  const rt = ctx.channelRuntime;
  if (!rt) {
    ctx.log?.warn?.(`${CHANNEL_ID} missing channelRuntime; skip prompt`);
    return;
  }

  const promptText = extractPromptText(message);
  if (!promptText) return;

  const payload = message?.payload as Record<string, unknown> | undefined;
  const sessionId = (payload?.session_id as string) || crypto.randomUUID();
  const promptId = (payload?.prompt_id as string) || crypto.randomUUID();
  const from = `${CHANNEL_ID}:${sessionId}`;
  const sessionKey = buildSessionKey(sessionId);
  const currentCfg = ctx.runtime?.config?.getSnapshot
    ? ctx.runtime.config.getSnapshot()
    : ctx.cfg;
  const deliveredTexts: string[] = [];

  const msgCtx = rt.reply.finalizeInboundContext({
    Body: promptText,
    RawBody: promptText,
    BodyForAgent: promptText,
    CommandBody: promptText,
    From: from,
    To: from,
    SessionKey: sessionKey,
    AccountId: ctx.accountId,
    OriginatingChannel: CHANNEL_ID,
    OriginatingTo: from,
    ChatType: "direct",
    SenderName: ctx.account?.name || "WeChat Access",
    SenderId: from,
    Provider: CHANNEL_ID,
    Surface: CHANNEL_ID,
    ConversationLabel: ctx.account?.name || "WeChat Access",
    Timestamp: Date.now(),
    CommandAuthorized: true,
  });

  await rt.reply.dispatchReplyWithBufferedBlockDispatcher({
    ctx: msgCtx,
    cfg: currentCfg,
    dispatcherOptions: {
      deliver: async (deliveryPayload: any) => {
        const text = [deliveryPayload?.text, deliveryPayload?.body]
          .filter(Boolean)
          .join("\n")
          .trim();
        if (text) deliveredTexts.push(text);
      },
      onReplyStart: () => {
        ctx.log?.info?.(`${CHANNEL_ID} reply start session=${sessionId}`);
      },
    },
  });

  const finalText = deliveredTexts.join("\n\n").trim() || "Done.";
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(
      JSON.stringify(
        createEnvelope({
          message,
          method: "session.promptResponse",
          payload: {
            session_id: sessionId,
            prompt_id: promptId,
            stop_reason: "end_turn",
            content: [{ type: "text", text: finalText }],
          },
        }),
      ),
    );
  } else {
    ctx.log?.warn?.(
      `${CHANNEL_ID} ws closed before reply session=${sessionId}`,
    );
  }
}

// ============================================
// QR 登录中间状态
// ============================================

let pendingQrLogin: {
  state: string;
  uuid: string;
  env: QClawEnvironment;
  guid: string;
  bypassInvite: boolean;
  authStatePath?: string;
} | null = null;

// ============================================
// 渠道插件定义
// ============================================

const tencentAccessPlugin = {
  id: CHANNEL_ID,
  meta: {
    id: CHANNEL_ID,
    label: "腾讯通路",
    selectionLabel: "腾讯通路",
    detailLabel: "腾讯通路",
    blurb: "通用通路",
    order: 85,
    showConfigured: true,
  },

  capabilities: {
    chatTypes: ["direct"] as const,
    polls: false,
    reactions: false,
    media: false,
    edit: false,
    reply: true,
    threads: false,
  },

  reload: {
    configPrefixes: [
      `channels.${CHANNEL_ID}.token`,
      `channels.${CHANNEL_ID}.wsUrl`,
    ],
  },

  gatewayMethods: ["web.login.start", "web.login.wait"],

  configSchema: {
    schema: {
      type: "object",
      additionalProperties: false,
      properties: {
        enabled: { type: "boolean" },
        name: { type: "string" },
        token: { type: "string" },
        wsUrl: { type: "string" },
        guid: { type: "string" },
        userId: { oneOf: [{ type: "string" }, { type: "number" }] },
        environment: { type: "string" },
        authStatePath: { type: "string" },
        bypassInvite: { type: "boolean" },
      },
    },
    uiHints: {
      token: { label: "Channel Token", sensitive: true },
      wsUrl: { label: "WS URL" },
      guid: { label: "GUID" },
      userId: { label: "User ID" },
    },
  },

  config: {
    listAccountIds: () => ["default"],
    resolveAccount: (cfg: any, accountId?: string) =>
      resolveAccount(cfg, accountId || "default"),
    defaultAccountId: () => "default",
    isEnabled: (account: any) => account.enabled !== false,
    isConfigured: (account: any) =>
      Boolean(account.token && account.wsUrl && account.guid && account.userId),
    unconfiguredReason: () => "missing token/wsUrl/guid/userId",
    describeAccount: (account: any) => ({
      accountId: account.accountId,
      name: account.name,
      enabled: account.enabled,
      configured: Boolean(
        account.token && account.wsUrl && account.guid && account.userId,
      ),
      linked: Boolean(account.token),
      selfId: String(account.userId || ""),
    }),
  },

  commands: {
    enforceOwnerForCommands: true,
    skipWhenConfigEmpty: true,
  },

  outbound: {
    deliveryMode: "direct" as const,
    sendText: async () => ({ ok: true }),
  },

  // ============================================
  // auth 适配器
  // ============================================

  auth: {
    login: async ({ cfg, runtime }: { cfg: any; accountId?: string; runtime: any }) => {
      const channelCfg = cfg?.channels?.[CHANNEL_ID];
      const envName = channelCfg?.environment ? String(channelCfg.environment) : "production";
      const authStatePath = channelCfg?.authStatePath ? String(channelCfg.authStatePath) : undefined;
      const env = getEnvironment(envName);
      const guid = getDeviceGuid();

      runtime.log("[wechat-access] 获取登录 state...");
      const api = new QClawAPI(env, guid);
      const stateResult = await api.getWxLoginState();
      let state = String(Math.floor(Math.random() * 10000));
      if (stateResult.success) {
        const s = nested(stateResult.data, "state") as string | undefined;
        if (s) state = s;
      }

      runtime.log("[wechat-access] 生成微信登录二维码...");
      const authUrl = buildAuthUrl(state, env);

      try {
        const qrterm = await import("qrcode-terminal");
        const generate = qrterm.default?.generate ?? qrterm.generate;
        generate(authUrl, { small: true }, (qrcode: string) => {
          runtime.log("\n" + qrcode);
        });
      } catch {
        runtime.log("(qrcode-terminal 不可用)");
      }
      runtime.log(`\n或在浏览器打开: ${authUrl}\n`);

      // 临时文件接收 code
      const { join } = await import("node:path");
      const { homedir } = await import("node:os");
      const { readFileSync, unlinkSync, existsSync } = await import("node:fs");
      const codeTmpFile = join(homedir(), ".openclaw", "wechat-auth-code.tmp");
      try { unlinkSync(codeTmpFile); } catch { /* ignore */ }

      runtime.log("");
      runtime.log("=".repeat(64));
      runtime.log("扫码并在手机上确认后，浏览器会跳转到新页面。");
      runtime.log("地址栏 URL 形如：");
      runtime.log("");
      runtime.log("https://security.guanjia.qq.com/login?code=0a1B2c...&state=xxx");
      runtime.log("");
      runtime.log("请复制 code= 后面的值（到 & 之前），在另一个终端执行：");
      runtime.log("");
      runtime.log(`echo "YOUR_CODE" > ${codeTmpFile}`);
      runtime.log("");
      runtime.log("也可以直接粘贴完整 URL，会自动提取 code。");
      runtime.log("=".repeat(64));

      const deadline = Date.now() + 300_000;
      while (Date.now() < deadline) {
        await new Promise((r) => setTimeout(r, 1500));
        if (!existsSync(codeTmpFile)) continue;

        let raw = "";
        try {
          raw = readFileSync(codeTmpFile, "utf-8").trim();
          unlinkSync(codeTmpFile);
        } catch { continue; }
        if (!raw) continue;

        raw = raw.replace(/\\([?=&#])/g, "$1");
        let code = raw;
        if (raw.includes("code=")) {
          try {
            const url = new URL(raw);
            const c = url.searchParams.get("code");
            if (c) code = c;
          } catch {
            const match = raw.match(/[?&#]code=([^&#]+)/);
            if (match?.[1]) code = match[1];
          }
        }
        if (!code) {
          runtime.log("[wechat-access] 未能提取 code，请重试。");
          continue;
        }

        runtime.log(`[wechat-access] 收到 code: ${code.substring(0, 10)}...`);
        const loginResult = await api.wxLogin(code, state);
        if (!loginResult.success) {
          throw new Error(`登录失败: ${loginResult.message ?? "未知错误"}`);
        }

        const loginData = loginResult.data as Record<string, unknown>;
        const jwtToken = (nested(loginData, "token") as string) || (nested(loginData, "data", "token") as string) || "";
        const channelToken = (nested(loginData, "openclaw_channel_token") as string) || (nested(loginData, "data", "openclaw_channel_token") as string) || "";
        const userInfo = (nested(loginData, "user_info") as Record<string, unknown>) || (nested(loginData, "data", "user_info") as Record<string, unknown>) || {};

        runtime.log(`[wechat-access] jwtToken=${jwtToken ? jwtToken.substring(0, 8) + "..." : "(空)"}, channelToken=${channelToken ? channelToken.substring(0, 8) + "..." : "(空)"}, userId=${nested(userInfo, "user_id") ?? "(无)"}`);

        const loginKey = userInfo.loginKey as string | undefined;
        if (loginKey) api.loginKey = loginKey;
        api.jwtToken = jwtToken;
        api.userId = String(userInfo.user_id ?? "");

        let apiKey = "";
        try {
          const keyResult = await api.createApiKey();
          if (keyResult.success) {
            apiKey = (nested(keyResult.data, "key") as string) ?? (nested(keyResult.data, "resp", "data", "key") as string) ?? "";
          }
        } catch { /* non-fatal */ }

        // 设备绑定
        const runtimeLog = {
          info: (...args: unknown[]) => runtime.log(...args),
          warn: (...args: unknown[]) => runtime.log(...args),
          error: (...args: unknown[]) => runtime.log(...args),
        };
        const bindResult = await performDeviceBinding({
          api,
          log: runtimeLog,
          showQr: async (url: string) => {
            try {
              const qrterm = await import("qrcode-terminal");
              const generate = qrterm.default?.generate ?? qrterm.generate;
              generate(url, { small: true }, (qrcode: string) => { runtime.log("\n" + qrcode); });
            } catch { runtime.log("(qrcode-terminal 不可用)"); }
          },
        });

        if (!bindResult.success) {
          throw new Error(`设备绑定失败: ${bindResult.message}`);
        }
        runtime.log(`[wechat-access] ${bindResult.message}`);

        // 写入配置
        try {
          const wRuntime = getWecomRuntime();
          const fullCfg = wRuntime.config.loadConfig();
          const channels = { ...(fullCfg.channels ?? {}) } as Record<string, any>;
          channels[CHANNEL_ID] = {
            ...(channels[CHANNEL_ID] ?? {}),
            token: channelToken,
            wsUrl: env.wechatWsUrl,
            guid,
            userId: String(userInfo.user_id ?? ""),
          };
          const nextCfg: Record<string, unknown> = { ...fullCfg, channels };
          if (apiKey) {
            const models = { ...(fullCfg.models ?? {}) } as Record<string, any>;
            const providers = { ...(models.providers ?? {}) } as Record<string, any>;
            providers.qclaw = { ...(providers.qclaw ?? {}), apiKey };
            models.providers = providers;
            nextCfg.models = models;
          }
          await wRuntime.config.writeConfigFile(nextCfg);
        } catch { /* non-fatal */ }

        saveState({ jwtToken, channelToken, apiKey, guid, userInfo, savedAt: Date.now() }, authStatePath);
        const nickname = (userInfo.nickname as string) ?? "用户";
        runtime.log(`[wechat-access] 登录成功! 欢迎 ${nickname}，请重启 Gateway 生效。`);
        return;
      }

      try { unlinkSync(codeTmpFile); } catch { /* ignore */ }
      throw new Error("登录超时（5 分钟），请重试");
    },
  },

  // ============================================
  // Gateway 适配器
  // ============================================

  gateway: {
    startAccount: async (ctx: any) => {
      const { cfg, accountId, abortSignal, log } = ctx;
      const account = resolveAccount(cfg, accountId);

      // 检查是否已配置
      if (!(account.token && account.wsUrl && account.guid && account.userId)) {
        log?.warn?.(
          `${CHANNEL_ID} not configured; run "openclaw channels login --channel ${CHANNEL_ID}"`,
        );
        // 等待 abort 信号，避免立即返回导致框架循环重启
        return new Promise<void>((resolve) => {
          abortSignal.addEventListener("abort", () => resolve(), { once: true });
        });
      }

      // Token 刷新
      let token = account.token;
      const channelCfg = cfg?.channels?.[CHANNEL_ID];
      const authStatePath = channelCfg?.authStatePath ? String(channelCfg.authStatePath) : undefined;
      const envName = channelCfg?.environment ? String(channelCfg.environment) : "production";
      const env = getEnvironment(envName);
      const savedState = loadState(authStatePath);
      const jwtToken = savedState?.jwtToken || "";

      if (jwtToken) {
        const guid = account.guid;
        const api = new QClawAPI(env, guid, jwtToken);
        api.userId = String((savedState?.userInfo as Record<string, unknown>)?.user_id ?? "");
        const savedLoginKey = (savedState?.userInfo as Record<string, unknown>)?.loginKey as string | undefined;
        if (savedLoginKey) api.loginKey = savedLoginKey;

        for (let attempt = 0; attempt < 3; attempt++) {
          try {
            const newToken = await api.refreshChannelToken();
            if (newToken) {
              token = newToken;
              log?.info?.(`[wechat-access] channel_token 已刷新`);
              if (savedState) {
                savedState.channelToken = newToken;
                savedState.savedAt = Date.now();
                saveState(savedState, authStatePath);
              }
              try {
                const wRuntime = getWecomRuntime();
                const fullCfg = wRuntime.config.loadConfig();
                const channels = { ...(fullCfg.channels ?? {}) } as Record<string, any>;
                channels[CHANNEL_ID] = { ...(channels[CHANNEL_ID] ?? {}), token: newToken };
                await wRuntime.config.writeConfigFile({ ...fullCfg, channels });
              } catch { /* non-fatal */ }
              break;
            }
          } catch (e) {
            if (e instanceof TokenExpiredError) {
              clearState(authStatePath);
              log?.warn?.(`[wechat-access] jwt_token 过期，请重新登录`);
              return;
            }
            log?.warn?.(`[wechat-access] token 刷新失败 (${attempt + 1}/3)`);
          }
          if (attempt < 2) await new Promise((r) => setTimeout(r, 1500));
        }
      }

      log?.info?.(`${CHANNEL_ID} starting account=${accountId}`);
      ctx.setStatus?.({ running: true });

      // 使用新的 WS 客户端（原生 WebSocket + JSON ping）
      await runWechatWsClient(
        {
          wsUrl: account.wsUrl,
          token,
          guid: account.guid,
          userId: String(account.userId),
        },
        {
          abortSignal,
          log,
          onConnected: () => {
            log?.info?.(`${CHANNEL_ID} connected`);
            ctx.setStatus?.({ running: true });
          },
          onDisconnected: (reason) => {
            log?.warn?.(`${CHANNEL_ID} disconnected: ${reason}`);
            ctx.setStatus?.({ running: false });
          },
          onPrompt: async ({ ws, message }) => {
            await handlePrompt({ ctx, ws, message });
          },
        },
      );
    },

    stopAccount: async (ctx: any) => {
      ctx.log?.info?.(`${CHANNEL_ID} stopped account=${ctx.accountId}`);
    },

    // QR 扫码登录
    loginWithQrStart: async () => {
      try {
        const runtime = getWecomRuntime();
        const cfg = runtime.config.loadConfig();
        const channelCfg = cfg?.channels?.[CHANNEL_ID];
        const envName = channelCfg?.environment ? String(channelCfg.environment) : "production";
        const authStatePath = channelCfg?.authStatePath ? String(channelCfg.authStatePath) : undefined;
        const env = getEnvironment(envName);
        const guid = getDeviceGuid();

        const api = new QClawAPI(env, guid);
        const stateResult = await api.getWxLoginState();
        let state = String(Math.floor(Math.random() * 10000));
        if (stateResult.success) {
          const s = nested(stateResult.data, "state") as string | undefined;
          if (s) state = s;
        }

        const authUrl = buildAuthUrl(state, env);
        const uuid = await fetchQrUuid(authUrl);
        const qrDataUrl = await fetchQrImageDataUrl(uuid);

        pendingQrLogin = { state, uuid, env, guid, bypassInvite: channelCfg?.bypassInvite === true, authStatePath };
        return { qrDataUrl, message: "请用微信扫描二维码登录" };
      } catch (err) {
        return { message: `登录初始化失败: ${err instanceof Error ? err.message : String(err)}` };
      }
    },

    loginWithQrWait: async () => {
      if (!pendingQrLogin) {
        return { connected: false, message: "请先执行 loginWithQrStart" };
      }
      try {
        const result = await pollQrStatus(pendingQrLogin.uuid);
        if (result.status === "waiting") return { connected: false, message: "等待扫码..." };
        if (result.status === "scanned") return { connected: false, message: "已扫码，请确认..." };
        if (result.status === "expired") {
          pendingQrLogin = null;
          return { connected: false, message: "二维码已过期" };
        }
        if (result.status === "confirmed" && result.code) {
          const { state, env, guid, authStatePath } = pendingQrLogin;
          const api = new QClawAPI(env, guid);
          const loginResult = await api.wxLogin(result.code, state);
          if (!loginResult.success) {
            pendingQrLogin = null;
            return { connected: false, message: `登录失败: ${loginResult.message ?? "未知错误"}` };
          }
          const loginData = loginResult.data as Record<string, unknown>;
          const jwtToken = (nested(loginData, "token") as string) || (nested(loginData, "data", "token") as string) || "";
          const channelToken = (nested(loginData, "openclaw_channel_token") as string) || (nested(loginData, "data", "openclaw_channel_token") as string) || "";
          const userInfo = (nested(loginData, "user_info") as Record<string, unknown>) || (nested(loginData, "data", "user_info") as Record<string, unknown>) || {};
          api.jwtToken = jwtToken;
          api.userId = String(userInfo.user_id ?? "");

          let apiKey = "";
          try {
            const keyResult = await api.createApiKey();
            if (keyResult.success) apiKey = (nested(keyResult.data, "key") as string) ?? "";
          } catch { /* non-fatal */ }

          try {
            const wRuntime = getWecomRuntime();
            const fullCfg = wRuntime.config.loadConfig();
            const channels = { ...(fullCfg.channels ?? {}) } as Record<string, any>;
            channels[CHANNEL_ID] = { ...(channels[CHANNEL_ID] ?? {}), token: channelToken, guid, userId: String(userInfo.user_id ?? "") };
            await wRuntime.config.writeConfigFile({ ...fullCfg, channels });
          } catch { /* non-fatal */ }

          saveState({ jwtToken, channelToken, apiKey, guid, userInfo, savedAt: Date.now() }, authStatePath);

          let bindUrl = "";
          try {
            const linkResult = await api.generateContactLink("wkzLlJLAAAfbxEV3ZcS-lHZxkaKmpejQ");
            if (linkResult.success) {
              const ld = linkResult.data as Record<string, unknown>;
              bindUrl = (nested(ld, "url") as string) || (nested(ld, "data", "url") as string) || "";
            }
          } catch { /* ignore */ }

          pendingQrLogin = null;
          const nickname = (userInfo.nickname as string) ?? "用户";
          return {
            connected: true,
            bindUrl,
            message: bindUrl
              ? `登录成功! 欢迎 ${nickname}，请在微信中打开绑定链接：\n${bindUrl}`
              : `登录成功! 欢迎 ${nickname}，但绑定链接生成失败，请重新登录。`,
          };
        }
        return { connected: false, message: "等待扫码..." };
      } catch (err) {
        return { connected: false, message: `轮询失败: ${err instanceof Error ? err.message : String(err)}` };
      }
    },
  },

  agentPrompt: {
    messageToolHints: () => [
      "- Replies in this channel go back to the bound WeChat controller account.",
      "- Keep responses concise and avoid markdown-heavy formatting.",
    ],
  },
};

// ============================================
// 插件入口
// ============================================

const index = {
  id: CHANNEL_ID,
  name: "通用通路插件",
  description: "腾讯通用通路插件",
  configSchema: emptyPluginConfigSchema(),

  register(api: OpenClawPluginApi) {
    setWecomRuntime(api.runtime);
    api.registerChannel({ plugin: tencentAccessPlugin as any });

    // CLI 命令
    api.registerCli(
      ({ program, config }) => {
        const wechat = program.command("wechat").description("微信通路管理");
        wechat
          .command("login")
          .description("微信扫码登录")
          .action(async () => {
            const channelCfg = config?.channels?.[CHANNEL_ID];
            const env = getEnvironment(channelCfg?.environment ? String(channelCfg.environment) : "production");
            const guid = getDeviceGuid();
            try {
              const credentials = await performLogin({
                guid,
                env,
                bypassInvite: channelCfg?.bypassInvite === true,
                authStatePath: channelCfg?.authStatePath ? String(channelCfg.authStatePath) : undefined,
              });
              console.log(`\n登录成功! token: ${credentials.channelToken.substring(0, 6)}...`);
              console.log("请运行 openclaw gateway restart 生效。");
            } catch (err) {
              console.error(`\n登录失败: ${err instanceof Error ? err.message : String(err)}`);
              process.exit(1);
            }
          });
        wechat
          .command("logout")
          .description("清除登录态")
          .action(() => {
            const channelCfg = config?.channels?.[CHANNEL_ID];
            clearState(channelCfg?.authStatePath ? String(channelCfg.authStatePath) : undefined);
            console.log("已清除登录态。");
          });
      },
      { commands: ["wechat"] },
    );

    console.log(`[${CHANNEL_ID}] 插件已注册`);
  },
};

export default index;
