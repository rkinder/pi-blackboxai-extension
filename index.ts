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
const MODELS_ENDPOINT = "https://api.blackbox.ai/v1/models";

function resolveApiKey(): string | undefined {
  const value = process.env[API_KEY_ENV];
  if (!value) return undefined;
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : undefined;
}

async function fetchAvailableModels(apiKey: string): Promise<string[]> {
  const response = await fetch(MODELS_ENDPOINT, {
    method: "GET",
    headers: {
      Authorization: `Bearer ${apiKey}`,
      "Content-Type": "application/json",
    },
  });

  if (!response.ok) {
    const body = await response.text().catch(() => "");
    throw new Error(
      `Blackbox model discovery failed (${response.status} ${response.statusText}) at ${MODELS_ENDPOINT}${
        body ? `: ${body}` : ""
      }`,
    );
  }

  const payload = (await response.json()) as BlackboxModelsResponse;
  const ids = (payload.data ?? [])
    .map((m) => (m.id ?? "").trim())
    .filter((id) => id.length > 0);

  return Array.from(new Set(ids));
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
            },
          },
        ];

  pi.registerProvider(PROVIDER_ID, {
    baseUrl: BASE_URL,
    apiKey: API_KEY_ENV,
    api: "openai-completions",
    authHeader: true,
    models,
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
 *
 * Behavior:
 * - On startup, attempts GET /v1/models using BLACKBOX_API_KEY.
 * - Registers discovered model IDs into provider config.
 * - Falls back to a placeholder model with diagnostics on missing key/fetch failure.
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
      console.error(
        `[blackbox extension] Registered ${discoveredModelIds.length} model(s) from /v1/models.`,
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