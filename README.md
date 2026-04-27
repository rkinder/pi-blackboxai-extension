# Blackbox.ai Custom Provider Extension (Dynamic Model Discovery)

This extension registers `blackboxai` as a custom provider and dynamically discovers valid models from `GET /v1/models` at session startup.

## What this does

- Registers provider name: `blackboxai`
- Uses OpenAI-compatible API routing (`api: "openai-completions"`)
- Uses `BLACKBOX_API_KEY` for auth
- Fetches available models from `https://api.blackbox.ai/v1/models`
- Registers discovered model IDs into pi so `/model` lists real provider models
- Falls back to a placeholder model when key is missing or discovery fails (with diagnostic warning)

## Files

- `index.ts` – extension entry and dynamic model registration logic

## Install into your default client config (recommended)

Clone this repo, then install via local path:

```bash
# Clone the repo
git clone https://github.com/rkinder/pi-blackboxai-extension.git
cd pi-blackboxai-extension

# Install the extension
pi install ./index.ts
pi list
```

Now run `pi` from your actual project directory as usual.

## Configuration

Set API key:

```bash
export BLACKBOX_API_KEY="your-api-key"
```

## Runtime behavior

On `session_start`, extension attempts:

```http
GET https://api.blackbox.ai/v1/models
Authorization: Bearer $BLACKBOX_API_KEY
```

- If successful and non-empty: registers returned model IDs
- If empty/error: registers placeholder model and logs warning

## Selecting the model

After startup, use `/model` and pick a model listed under `blackboxai`.

If you still see a placeholder model, model discovery did not succeed. Check API key, endpoint, and auth contract.

## Curl verification

```bash
curl -sS https://api.blackbox.ai/v1/models \
  -H "Authorization: Bearer $BLACKBOX_API_KEY" | jq
```

Expected: JSON with `data[].id` entries.

## Compatibility notes

This extension assumes Blackbox chat/completions behavior is OpenAI-compatible.  
If streaming/tool-call protocol differs, implement custom `streamSimple` (see `docs/custom-provider.md`).

Important: this extension currently handles **model discovery + registration only**.  
It does **not** add custom stream transport handling, retry logic, timeout tuning, or model-group fallback orchestration.

## Troubleshooting

- `Invalid model name`: discovery failed or provider returned no models for your key.
- `Authentication Error`: token type/header/endpoint mismatch for your account.
- Placeholder model shown in `/model`: inspect startup warning logs and re-check `BLACKBOX_API_KEY`.
- `503 ... MidStreamFallbackError ... APIConnectionError ... Stream error occurred ... Fallbacks=None`:
  - Usually indicates a stream interruption in the host LiteLLM path with **no configured model-group fallback**.
  - This extension is unlikely to be the direct cause unless it registered an invalid model ID.
  - Verify selected model ID exists in `GET /v1/models`.
  - Configure fallback model groups in your LiteLLM host/proxy layer.
  - Configure retry/timeout policies in LiteLLM host/proxy for transient upstream failures.
  - If instability persists, temporarily test non-stream requests to isolate stream transport issues.
