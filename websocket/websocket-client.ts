/**
 * WebSocket 客户端 — 使用 Node.js 原生 WebSocket + JSON ping 心跳
 * 参考 reloadggg/wechat-access-plugin 的 ws-client.js
 */

const PING_INTERVAL_MS = 20_000;
const RETRY_DELAY_MS = 5_000;
const LOG_PREFIX = "[wechat-access-ws]";

export interface WsAccount {
  wsUrl: string;
  token: string;
  guid: string;
  userId: string;
}

export interface WsCallbacks {
  abortSignal: AbortSignal;
  log?: {
    info?: (...args: unknown[]) => void;
    warn?: (...args: unknown[]) => void;
    error?: (...args: unknown[]) => void;
  };
  onPrompt: (params: { ws: WebSocket; message: Record<string, unknown> }) => Promise<void>;
  onConnected?: () => void;
  onDisconnected?: (reason: string) => void;
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    const onAbort = () => {
      clearTimeout(timer);
      resolve();
    };
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

function buildUrl(account: WsAccount): URL {
  const url = new URL(account.wsUrl);
  url.searchParams.set("token", account.token);
  url.searchParams.set("guid", String(account.guid));
  url.searchParams.set("user_id", String(account.userId));
  return url;
}

/**
 * 运行 WebSocket 客户端，自动重连直到 abortSignal 触发
 */
export async function runWechatWsClient(
  account: WsAccount,
  callbacks: WsCallbacks,
): Promise<void> {
  const { abortSignal, log, onPrompt, onConnected, onDisconnected } = callbacks;

  while (!abortSignal.aborted) {
    let ws: WebSocket | null = null;
    let heartbeat: ReturnType<typeof setInterval> | null = null;

    try {
      const wsUrl = buildUrl(account);
      log?.info?.(`${LOG_PREFIX} 正在连接: ${wsUrl}`);

      ws = new WebSocket(wsUrl);

      // 等待连接建立
      await new Promise<void>((resolve, reject) => {
        const onOpen = () => { cleanup(); resolve(); };
        const onError = (event: Event) => {
          cleanup();
          reject((event as ErrorEvent).error || new Error("WebSocket connection failed"));
        };
        const onAbort = () => {
          cleanup();
          try { ws?.close(1000, "aborted"); } catch { /* ignore */ }
          resolve();
        };
        const cleanup = () => {
          ws?.removeEventListener("open", onOpen);
          ws?.removeEventListener("error", onError);
          abortSignal.removeEventListener("abort", onAbort);
        };
        ws!.addEventListener("open", onOpen, { once: true });
        ws!.addEventListener("error", onError, { once: true });
        abortSignal.addEventListener("abort", onAbort, { once: true });
      });

      if (abortSignal.aborted) break;

      log?.info?.(`${LOG_PREFIX} 连接成功`);
      onConnected?.();

      // JSON 应用层心跳（不是 WS 协议级 ping！）
      heartbeat = setInterval(() => {
        if (ws?.readyState === WebSocket.OPEN) {
          ws.send(JSON.stringify({ type: "ping", ts: Date.now() }));
        }
      }, PING_INTERVAL_MS);

      // 消息循环
      await new Promise<void>((resolve) => {
        const onMessage = async (event: MessageEvent) => {
          const raw = String(event.data || "");
          log?.info?.(`${LOG_PREFIX} 收到消息: ${raw.substring(0, 200)}`);
          let message: Record<string, unknown> | null = null;
          try {
            message = JSON.parse(raw);
          } catch {
            return;
          }
          if (message?.method === "session.prompt") {
            await onPrompt({ ws: ws!, message });
          }
        };
        const onClose = (event: CloseEvent) => {
          cleanup();
          const reason = `code=${event.code} reason=${event.reason || ""}`;
          log?.warn?.(`${LOG_PREFIX} 连接关闭: ${reason}`);
          onDisconnected?.(reason);
          resolve();
        };
        const onError = (event: Event) => {
          log?.error?.(`${LOG_PREFIX} 连接错误: ${(event as ErrorEvent).message || "unknown"}`);
        };
        const onAbort = () => {
          cleanup();
          try { ws?.close(1000, "aborted"); } catch { /* ignore */ }
          resolve();
        };
        const cleanup = () => {
          ws?.removeEventListener("message", onMessage);
          ws?.removeEventListener("close", onClose);
          ws?.removeEventListener("error", onError);
          abortSignal.removeEventListener("abort", onAbort);
        };
        ws!.addEventListener("message", onMessage);
        ws!.addEventListener("close", onClose, { once: true });
        ws!.addEventListener("error", onError);
        abortSignal.addEventListener("abort", onAbort, { once: true });
      });
    } catch (error) {
      log?.error?.(
        `${LOG_PREFIX} 连接失败: ${error instanceof Error ? error.message : String(error)}`,
      );
      onDisconnected?.("connect failed");
    } finally {
      if (heartbeat) clearInterval(heartbeat);
      try { ws?.close(); } catch { /* ignore */ }
    }

    if (!abortSignal.aborted) {
      log?.info?.(`${LOG_PREFIX} ${RETRY_DELAY_MS}ms 后重连...`);
      await sleep(RETRY_DELAY_MS, abortSignal);
    }
  }
}
