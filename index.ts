import {
  createAssistantMessageEventStream,
  type AssistantMessage,
  type AssistantMessageEventStream,
  type Context,
  type Model,
  type SimpleStreamOptions,
  type TextContent,
  type ToolCall,
  type StopReason,
} from "@mariozechner/pi-ai";
import type { ExtensionAPI } from "@mariozechner/pi-coding-agent";

type BlackboxModelsResponse = {
  data?: Array<{
    id?: string;
    name?: string;
    context_window?: number;
    max_tokens?: number;
    max_completion_tokens?: number;
  }>;
};

const PROVIDER_ID = "blackboxai";
const BASE_URL = "https://api.blackbox.ai";
const API_KEY_ENV = "BLACKBOX_API_KEY";
const FALLBACK_MODEL_ENV = "BLACKBOX_FALLBACK_MODEL";
const MODELS_ENDPOINT = "https://api.blackbox.ai/v1/models";

function resolveModelIds(primaryId: string): string[] {
  const fallback = process.env[FALLBACK_MODEL_ENV]?.trim();
  if (fallback && fallback.length > 0 && fallback !== primaryId) {
    return [primaryId, fallback];
  }
  return [primaryId];
}

// Retry settings for streaming requests
const STREAM_RETRY_CONFIG = {
  maxRetries: 3, // Reduced from 5 - faster failover
  baseDelayMs: 500, // Reduced from 2000 - faster initial retry
  maxDelayMs: 15000, // Reduced from 60000 - cap wait time
  timeoutMs: 60000, // 60 second per-request timeout (was 120s)
  connectTimeoutMs: 10000, // 10 second connection timeout
};

function resolveApiKey(): string | undefined {
  const value = process.env[API_KEY_ENV];
  if (!value) return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const timeout = setTimeout(resolve, ms);
    if (signal) {
      signal.addEventListener("abort", () => {
        clearTimeout(timeout);
        reject(new Error("Aborted"));
      });
    }
  });
}

/**
 * Wrap fetch with explicit connection and read timeouts.
 * This prevents indefinite hangs on slow/unresponsive endpoints.
 */
function fetchWithTimeout(
  url: string,
  options: RequestInit & { timeoutMs?: number; connectTimeoutMs?: number },
): Promise<Response> {
  const { timeoutMs = STREAM_RETRY_CONFIG.timeoutMs, connectTimeoutMs = STREAM_RETRY_CONFIG.connectTimeoutMs, ...fetchOptions } = options;
  
  const controller = new AbortController();
  const requestTimeout = setTimeout(() => controller.abort(), timeoutMs);
  
  // Use the provided signal or our controller's signal
  const signal = options.signal || controller.signal;
  
  return fetch(url, { ...fetchOptions, signal }).finally(() => {
    clearTimeout(requestTimeout);
  });
}

function isRetriableError(error: Error | string): boolean {
  const errStr = error instanceof Error ? error.message : String(error);
  return /connection|timeout|reset|503|502|504|429|network|ECONNRESET|ETIMEDOUT|timed out/i.test(errStr);
}

function isRetriableStatus(status: number): boolean {
  return status === 429 || status === 503 || status === 502 || status === 504;
}

async function fetchAvailableModels(apiKey: string): Promise<string[]> {
  const maxAttempts = 3;
  const baseDelayMs = 500;
  let lastError: Error | undefined;

  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      const response = await fetch(MODELS_ENDPOINT, {
        method: "GET",
        headers: {
          Authorization: `Bearer ${apiKey}`,
          "Content-Type": "application/json",
        },
      });

      if (!response.ok) {
        const body = await response.text().catch(() => "");
        const message =
          `Blackbox model discovery failed (${response.status} ${response.statusText}) at ${MODELS_ENDPOINT}${
            body ? `: ${body}` : ""
          }`;

        if (isRetriableStatus(response.status) && attempt < maxAttempts) {
          const delayMs = baseDelayMs * Math.pow(2, attempt - 1);
          console.warn(
            `[blackbox extension] Retriable model discovery error (${response.status}). ` +
              `Retrying in ${delayMs}ms (attempt ${attempt + 1}/${maxAttempts}).`,
          );
          await sleep(delayMs);
          continue;
        }

        throw new Error(message);
      }

      const payload = (await response.json()) as BlackboxModelsResponse;
      const ids = (payload.data ?? [])
        .map((m) => (m.id ?? "").trim())
        .filter((id) => id.length > 0);

      return Array.from(new Set(ids));
    } catch (error) {
      lastError = error instanceof Error ? error : new Error(String(error));
      if (attempt < maxAttempts) {
        const delayMs = baseDelayMs * Math.pow(2, attempt - 1);
        console.warn(
          `[blackbox extension] Model discovery request error. ` +
            `Retrying in ${delayMs}ms (attempt ${attempt + 1}/${maxAttempts}). Details: ${lastError.message}`,
        );
        await sleep(delayMs);
        continue;
      }
    }
  }

  throw lastError ?? new Error("Blackbox model discovery failed after retries.");
}

function parseStreamingJson(jsonStr: string): Record<string, unknown> {
  try {
    return JSON.parse(jsonStr);
  } catch {
    return {};
  }
}

function mapStopReason(reason: string | null): { stopReason: StopReason; errorMessage?: string } {
  if (!reason) return { stopReason: "stop" };
  switch (reason) {
    case "stop":
    case "end":
    case "eos":
    case "end_of_text":
      return { stopReason: "stop" };
    case "length":
    case "max_tokens":
      return { stopReason: "length" };
    case "function_call":
    case "tool_calls":
      return { stopReason: "toolUse" };
    case "content_filter":
      return { stopReason: "stop", errorMessage: "Provider finish_reason: content_filter" };
    default:
      console.warn(`[blackbox extension] Unrecognized finish_reason: "${reason}", treating as stop`);
      return { stopReason: "stop" };
  }
}

/**
 * Custom streaming function for Blackbox with retry/timeout handling.
 * This handles the full request/response cycle with proper error recovery.
 */
function streamBlackbox(
  model: Model<any>,
  context: Context,
  options?: SimpleStreamOptions,
): AssistantMessageEventStream {
  const stream = createAssistantMessageEventStream();

  (async () => {
    const output: AssistantMessage = {
      role: "assistant",
      content: [],
      api: model.api,
      provider: model.provider,
      model: model.id,
      usage: {
        input: 0,
        output: 0,
        cacheRead: 0,
        cacheWrite: 0,
        totalTokens: 0,
        cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 },
      },
      stopReason: "stop",
      timestamp: Date.now(),
    };

    const apiKey = options?.apiKey || resolveApiKey() || "";
    let lastError: Error | undefined;
    let startEmitted = false;
    const { maxRetries, baseDelayMs, maxDelayMs } = STREAM_RETRY_CONFIG;
    const modelIds = resolveModelIds(model.id);

    outer: for (let modelIndex = 0; modelIndex < modelIds.length; modelIndex++) {
      const currentModelId = modelIds[modelIndex];

      if (modelIndex > 0) {
        console.warn(`[blackbox extension] Switching to fallback model: ${currentModelId}`);
        output.content = [];
        output.stopReason = "stop";
        output.model = currentModelId;
        delete output.errorMessage;
      }

      let attempt = 0;

      while (attempt <= maxRetries) {
        if (attempt > 0) {
          const delayMs = Math.min(baseDelayMs * Math.pow(2, attempt - 1), maxDelayMs);
          console.warn(
            `[blackbox extension] ${currentModelId} attempt ${attempt}/${maxRetries}. Retrying in ${delayMs}ms. Last error: ${lastError?.message}`,
          );
          // Log retry start timestamp for visibility
          console.warn(`[blackbox extension] Retry delay started at ${new Date().toISOString()}`);
          // Reset output content so retries don't accumulate partial data
          output.content = [];
          output.stopReason = "stop";
          delete output.errorMessage;
        }

        try {
        // Check if already aborted before starting
        if (options?.signal?.aborted) {
          throw new Error("Request was aborted");
        }

        // Build messages for the request
        const messages = buildMessages(context);

        // Build tools payload if tools are available
        const toolsPayload =
          context.tools && context.tools.length > 0
            ? context.tools.map((t) => ({
                type: "function" as const,
                function: {
                  name: t.name,
                  description: t.description,
                  parameters: t.parameters,
                },
              }))
            : undefined;

        // Make the streaming request with explicit timeout
        const response = await fetchWithTimeout(
          `${model.baseUrl || BASE_URL}/v1/chat/completions`,
          {
            method: "POST",
            headers: {
              "Content-Type": "application/json",
              Authorization: `Bearer ${apiKey}`,
            },
            body: JSON.stringify({
              model: currentModelId,
              messages,
              stream: true,
              max_tokens: options?.maxTokens || 8192,
              ...(options?.temperature !== undefined ? { temperature: options.temperature } : {}),
              ...(toolsPayload ? { tools: toolsPayload } : {}),
            }),
            signal: options?.signal,
            timeoutMs: STREAM_RETRY_CONFIG.timeoutMs,
            connectTimeoutMs: STREAM_RETRY_CONFIG.connectTimeoutMs,
          },
        );

        if (!response.ok) {
          const body = await response.text().catch(() => "");
          throw new Error(`${response.status} ${response.statusText}: ${body}`);
        }

        if (!response.body) {
          throw new Error("Response body is null");
        }

        const reader = response.body.getReader();
        const decoder = new TextDecoder();
        let buffer = "";
        let lastLogTime = Date.now();
        let chunkCount = 0;

        const logIfSlow = (label: string, now: number = Date.now()) => {
          const elapsed = now - lastLogTime;
          if (elapsed > 2000) { // Log if more than 2s since last chunk
            console.warn(`[blackbox extension] ${label}: ${elapsed}ms elapsed (${chunkCount} chunks processed)`);
          }
          lastLogTime = now;
        };

        interface StreamingToolCallBlock extends ToolCall {
          partialArgs?: string;
          streamIndex?: number;
        }

        let currentBlock: TextContent | StreamingToolCallBlock | null = null;
        const blocks = output.content;

        const getContentIndex = (block: typeof currentBlock) => (block ? blocks.indexOf(block) : -1);
        const finishCurrentBlock = (block?: typeof currentBlock) => {
          if (block) {
            const contentIndex = getContentIndex(block);
            if (contentIndex === -1) return;

            if (block.type === "text") {
              stream.push({
                type: "text_end",
                contentIndex,
                content: block.text,
                partial: output,
              });
            } else if (block.type === "toolCall") {
              const tcBlock = block as StreamingToolCallBlock;
              tcBlock.arguments = parseStreamingJson(tcBlock.partialArgs || "");
              delete tcBlock.partialArgs;
              delete tcBlock.streamIndex;
              stream.push({
                type: "toolcall_end",
                contentIndex,
                toolCall: tcBlock,
                partial: output,
              });
            }
          }
        };

        // Emit start only once across all retry attempts
        if (!startEmitted) {
          stream.push({ type: "start", partial: output });
          startEmitted = true;
        }

        console.warn(`[blackbox extension] Stream started at ${new Date().toISOString()}`);
        while (true) {
          logIfSlow("Pre-read stall detected");
          const result = await reader.read();
          logIfSlow("Post-read stall");

          if (result.done) break;
          if (!result.value) {
            logIfSlow("Empty value received");
            continue;
          }

          buffer += decoder.decode(result.value, { stream: true });
          const lines = buffer.split("\n");
          buffer = lines.pop() || "";
          chunkCount++;
          logIfSlow("Chunk processing time");

          for (const line of lines) {
            if (!line.startsWith("data: ")) continue;
            const data = line.slice(6).trim();
            if (data === "[DONE]") continue;

            try {
              const chunk = JSON.parse(data);
              const choice = Array.isArray(chunk.choices) ? chunk.choices[0] : null;
              if (!choice) continue;

              if (choice.finish_reason) {
                const result = mapStopReason(choice.finish_reason);
                output.stopReason = result.stopReason;
                if (result.errorMessage) {
                  output.errorMessage = result.errorMessage;
                }
              }

              if (choice.delta) {
                // Text content
                if (choice.delta.content) {
                  if (!currentBlock || currentBlock.type !== "text") {
                    finishCurrentBlock(currentBlock);
                    currentBlock = { type: "text", text: "" };
                    output.content.push(currentBlock as TextContent);
                    stream.push({
                      type: "text_start",
                      contentIndex: getContentIndex(currentBlock),
                      partial: output,
                    });
                  }
                  if (currentBlock.type === "text") {
                    currentBlock.text += choice.delta.content;
                    stream.push({
                      type: "text_delta",
                      contentIndex: getContentIndex(currentBlock),
                      delta: choice.delta.content,
                      partial: output,
                    });
                  }
                }

                // Tool calls
                if (choice.delta.tool_calls) {
                  for (const tc of choice.delta.tool_calls) {
                    const streamIndex = typeof tc.index === "number" ? tc.index : undefined;
                    const sameTc =
                      currentBlock?.type === "toolCall" &&
                      ((streamIndex !== undefined && (currentBlock as StreamingToolCallBlock).streamIndex === streamIndex) ||
                        (streamIndex === undefined && tc.id && currentBlock.id === tc.id));

                    if (!sameTc) {
                      finishCurrentBlock(currentBlock);
                      currentBlock = {
                        type: "toolCall",
                        id: tc.id || "",
                        name: tc.function?.name || "",
                        arguments: {},
                        partialArgs: "",
                        streamIndex,
                      } as StreamingToolCallBlock;
                      output.content.push(currentBlock as StreamingToolCallBlock);
                      stream.push({
                        type: "toolcall_start",
                        contentIndex: getContentIndex(currentBlock),
                        partial: output,
                      });
                    }

                    const tcBlock = currentBlock as StreamingToolCallBlock;
                    if (tcBlock.type === "toolCall") {
                      if (!tcBlock.id && tc.id) tcBlock.id = tc.id;
                      if (!tcBlock.name && tc.function?.name) tcBlock.name = tc.function.name;
                      if (tcBlock.streamIndex === undefined && streamIndex !== undefined) {
                        tcBlock.streamIndex = streamIndex;
                      }
                      if (tc.function?.arguments) {
                        tcBlock.partialArgs = (tcBlock.partialArgs || "") + tc.function.arguments;
                        tcBlock.arguments = parseStreamingJson(tcBlock.partialArgs);
                        stream.push({
                          type: "toolcall_delta",
                          contentIndex: getContentIndex(currentBlock),
                          delta: tc.function.arguments,
                          partial: output,
                        });
                      }
                    }
                  }
                }
              }

              // Usage from chunk
              if (chunk.usage) {
                output.usage.input = chunk.usage.prompt_tokens || 0;
                output.usage.output = chunk.usage.completion_tokens || 0;
                output.usage.totalTokens = chunk.usage.total_tokens || 0;
              }
            } catch (parseError) {
              // Skip malformed JSON lines
              console.warn(`[blackbox extension] Failed to parse chunk: ${parseError}`);
            }
          }
        }

        console.warn(`[blackbox extension] Stream completed normally at ${new Date().toISOString()}, ${chunkCount} chunks`);

        // Check for abort after stream completes
        if (options?.signal?.aborted) {
          throw new Error("Request was aborted");
        }

        finishCurrentBlock(currentBlock);
        stream.push({ type: "done", reason: output.stopReason, message: output });
        stream.end();
        return;

        } catch (error) {
          lastError = error instanceof Error ? error : new Error(String(error));

          // Don't retry if aborted
          if (lastError.message === "Request was aborted" || lastError.message === "Aborted") {
            output.stopReason = "aborted";
            output.errorMessage = lastError.message;
            stream.push({ type: "error", reason: "aborted", error: output });
            stream.end();
            return;
          }

          // Exhausted retries — if retriable, outer loop may try fallback
          if (attempt >= maxRetries) {
            if (isRetriableError(lastError)) continue outer;
            break outer;
          }

          // Non-transient errors don't benefit from retrying or fallback
          if (!isRetriableError(lastError)) {
            console.warn(`[blackbox extension] Non-retriable error: ${lastError.message}`);
            break outer;
          }

          attempt++;

          // Wait before retry with exponential backoff
          const retryDelayMs = Math.min(baseDelayMs * Math.pow(2, attempt - 1), maxDelayMs);
          console.warn(`[blackbox extension] Waiting ${retryDelayMs}ms before retry (attempt ${attempt + 1})...`);
          try {
            const delayStart = Date.now();
            await sleep(retryDelayMs, options?.signal);
            console.warn(`[blackbox extension] Retry delay complete after ${Date.now() - delayStart}ms`);
          } catch {
            // Aborted during retry delay
            output.stopReason = "aborted";
            output.errorMessage = "Retry aborted";
            stream.push({ type: "error", reason: "aborted", error: output });
            stream.end();
            return;
          }
        }
      }
    }

    // All models and retries exhausted
    output.stopReason = "error";
    output.errorMessage = lastError?.message || "Unknown error";
    stream.push({ type: "error", reason: "error", error: output });
    stream.end();
  })();

  return stream;
}

function buildMessages(context: Context): any[] {
  const messages: any[] = [];

  // Add system prompt
  if (context.systemPrompt) {
    messages.push({ role: "system", content: context.systemPrompt });
  }

  // Add conversation messages
  for (const msg of context.messages) {
    if (msg.role === "user") {
      const content = typeof msg.content === "string" ? msg.content : extractTextFromContent(msg.content);
      messages.push({ role: "user", content });
    } else if (msg.role === "assistant") {
      const content = extractTextFromContent(msg.content);
      const toolCalls = msg.content.filter((c) => c.type === "toolCall");

      if (toolCalls.length > 0) {
        messages.push({
          role: "assistant",
          content: content || "",
          tool_calls: toolCalls.map((tc) => ({
            id: tc.id,
            type: "function",
            function: { name: tc.name, arguments: JSON.stringify(tc.arguments) },
          })),
        });
      } else {
        messages.push({ role: "assistant", content: content || "" });
      }
    } else if (msg.role === "toolResult") {
      const content = extractTextFromContent(msg.content);
      messages.push({
        role: "tool",
        content: content || "",
        tool_call_id: msg.toolCallId,
      });
    }
  }

  return messages;
}

function extractTextFromContent(content: any[]): string {
  return content
    .filter((c) => c.type === "text")
    .map((c) => c.text)
    .join("");
}

function registerProviderWithModels(pi: ExtensionAPI, modelIds: string[]): void {
  const models =
    modelIds.length > 0
      ? modelIds.map((id) => ({
          id,
          name: id,
          api: "openai-completions" as const,
          reasoning: false,
          input: ["text"] as ("text" | "image")[],
          cost: {
            input: 0,
            output: 0,
            cacheRead: 0,
            cacheWrite: 0,
          },
          contextWindow: 128000,
          maxTokens: 8192,
          compat: {
            supportsDeveloperRole: false,
            supportsReasoningEffort: false,
            maxTokensField: "max_tokens" as const,
            supportsUsageInStreaming: false, // Blackbox may not support stream_options
          },
        }))
      : [
          {
            id: "replace-with-blackbox-model-id",
            name: "Blackbox (configure model id)",
            api: "openai-completions" as const,
            reasoning: false,
            input: ["text"] as ("text" | "image")[],
            cost: {
              input: 0,
              output: 0,
              cacheRead: 0,
              cacheWrite: 0,
            },
            contextWindow: 128000,
            maxTokens: 8192,
            compat: {
              supportsDeveloperRole: false,
              supportsReasoningEffort: false,
              maxTokensField: "max_tokens" as const,
              supportsUsageInStreaming: false,
            },
          },
        ];

  pi.registerProvider(PROVIDER_ID, {
    baseUrl: BASE_URL,
    apiKey: API_KEY_ENV,
    api: "openai-completions",
    authHeader: true,
    models,
    streamSimple: streamBlackbox,
  });
}

function registerBootstrapFallback(pi: ExtensionAPI): void {
  registerProviderWithModels(pi, []);
  console.warn(
    `[blackbox extension] No ${API_KEY_ENV} provided. Registered placeholder model. ` +
      `Set ${API_KEY_ENV} and reload extension to dynamically discover /v1/models.`,
  );
}

/**
 * Blackbox.ai custom provider extension with dynamic model discovery.
 * Includes custom streamSimple with retry/timeout handling optimized for large models.
 */
export default function registerBlackboxProvider(pi: ExtensionAPI) {
  pi.on("session_start", async () => {
    const apiKey = resolveApiKey();
    if (!apiKey) {
      registerBootstrapFallback(pi);
      return;
    }

    try {
      const discoveredModelIds = await fetchAvailableModels(apiKey);
      if (discoveredModelIds.length === 0) {
        registerProviderWithModels(pi, []);
        console.warn(
          `[blackbox extension] ${MODELS_ENDPOINT} returned no models for current token. ` +
            `Provider registered with placeholder model.`,
        );
        return;
      }

      registerProviderWithModels(pi, discoveredModelIds);
      console.warn(
        `[blackbox extension] Registered ${discoveredModelIds.length} model(s) from /v1/models.`,
      );
      console.warn(
        `[blackbox extension] Custom streamSimple enabled with ${STREAM_RETRY_CONFIG.maxRetries} retries, ` +
          `${STREAM_RETRY_CONFIG.timeoutMs}ms timeout, and exponential backoff.`,
      );
    } catch (error) {
      registerProviderWithModels(pi, []);
      const message = error instanceof Error ? error.message : String(error);
      console.warn(
        `[blackbox extension] Dynamic model discovery failed. Provider registered with placeholder model. Details: ${message}`,
      );
    }
  });
}