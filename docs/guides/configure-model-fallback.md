# How to Configure Model Fallback in nanobot

Model fallback lets nanobot try a primary model first, then fall back to one or more named presets when the primary provider fails or rate-limits.

## What you will build

- two or more `modelPresets`
- a primary `agents.defaults.modelPreset`
- an ordered `agents.defaults.fallbackModels` chain

## When to use this

Use fallback when you want better reliability across rate limits, provider outages, local model downtime, or cost-sensitive routing.

## Before you start

Complete [Quick Start](../quick-start.md) if nanobot is not installed or cannot reply yet. If you already have a working WebUI or CLI session, continue here using that instance; no reinstall or second gateway is needed.

Verify each provider works before adding it as a fallback.

## Minimal working example

In **Settings → Models**, create the primary and backup presets, then use **Enable preset** and arrange their order. The first enabled preset is primary; later entries are tried as fallbacks. Save and test each preset before relying on the chain.

<details>
<summary>Manual configuration</summary>

Merge this shape into `~/.nanobot/config.json` and replace provider/model names with ones you control:

```json
{
  "modelPresets": {
    "Fast": {
      "provider": "primary-provider",
      "model": "primary-model-id",
      "maxTokens": 4096,
      "contextWindowTokens": 65536,
      "temperature": 0.1
    },
    "Deep": {
      "provider": "fallback-provider",
      "model": "fallback-model-id",
      "maxTokens": 4096,
      "contextWindowTokens": 200000,
      "temperature": 0.1
    }
  },
  "agents": {
    "defaults": {
      "modelPreset": "Fast",
      "fallbackModels": ["Deep"]
    }
  }
}
```

String entries in `fallbackModels` are preset names, not raw model IDs. Replace the placeholder model IDs with currently supported model IDs from your provider. The [Provider Cookbook](../provider-cookbook.md) has concrete recipes for common providers.

To disable fallback for a specific preset, set `"fallbackModels": []` inside
that preset. Omit the field to inherit the global chain. A preset can also
specify a different list; the WebUI call order changes only the global chain.

</details>

## Production notes

- In the WebUI, a reply produced by a named fallback preset shows its provider logo and preset name next to the reply timestamp. Hover, focus, or click the badge for an explanation. The composer still shows your selected preset; primary replies have no fallback badge. Saved replies retain the name used for that invocation, even after a preset is renamed or deleted. Older replies without recorded attribution and unnamed inline fallback objects are not labeled.
- Keep fallback context windows realistic; smaller fallback windows constrain how much context can fit.
- Put cheaper or faster fallbacks before expensive ones when acceptable.
- Use `/model <preset>` for runtime switching without editing config.
- Keep preset names human-readable; the same name appears in the WebUI and `/model`.

## Security notes

- Different providers may have different data handling policies.
- Do not put provider keys directly in shared config files.
- Confirm fallback models can safely receive the same prompts and files.
- The provider quota table in Settings shows account-wide Codex and Copilot
  limits when exposed by their APIs. OrcaRouter shows its workspace wallet and
  the amount available to the configured key for tools; these are not model
  subscription quotas. Gemini API quotas are unavailable; Nanobot does not
  infer a remaining balance from token usage.
- OpenRouter exposes the configured API key's budget and free-model request
  allowance, when present; DeepSeek exposes account balances; Novita exposes
  available credit and the remaining top-up balance. These are not
  interchangeable with subscription quotas. Other configured providers are
  shown as unavailable until a compatible quota API has been verified.
  Custom OpenAI-compatible endpoints do not imply a standard quota API.
  When a custom connection's base URL exactly matches a supported official
  endpoint, the corresponding adapter uses that connection's key; otherwise
  its quota is unavailable. Removed custom connections and those without a
  configured base URL are excluded; a configured endpoint without a key remains
  visible as unavailable. Credentials are not sent to an official endpoint
  when an unrelated base is configured.
  The quota panel refreshes every minute while the page is visible; the
  existing token-usage overview remains separate from provider-reported data.
  Lookups that do not finish within 15 seconds are reported as errors rather
  than blocking the whole panel. They can be retried on the next refresh.
- **Settings → Activity** shows configured providers and actual in-progress
  calls through authenticated live WebSocket events. Reconnecting reloads the
  current state. Completed attempts,
  including fallback attempts, are read from the local usage history; the
  50 most recent by start time are shown. Only metadata and token usage are displayed, not
  conversation content or estimated costs. In-progress calls belong to the
  current gateway process and disappear when it restarts.
- Activity also offers a filterable, paginated history and comparisons by
  provider and model. The token total covers all calls matching the filters,
  not just the current page; missing usage and estimated tokens are identified.
  A fallback chain groups recorded physical attempts from
  one execution; retries share a candidate number, and skipped candidates
  have no attempt. Older calls cannot be correlated retroactively. History
  stores metadata rather than prompts or responses and retains at most 400
  days and approximately 100,000 calls.

## Signal quota alerts

**Settings → Notifications** can enable Signal quota alerts and configure the recipient or group
ID, remaining-percentage threshold and polling interval. The Signal channel
must already be enabled and connected. Alerts are disabled by default; the
default threshold is 20% and the default interval is 300 seconds. A change can
take up to the previous polling interval to be observed.

The same settings can be changed through the CLI:

```bash
nanobot quota-alerts --enabled --recipient "+41000000000" --threshold 20 --interval 300
nanobot quota-alerts --disabled
nanobot quota-alerts
```

Use `--config` for a non-default configuration. The equivalent configuration
file section is:

```json
{
  "gateway": {
    "quotaAlerts": {
      "enabled": true,
      "signalRecipient": "+41000000000",
      "thresholdPercent": 20,
      "intervalS": 300
    }
  }
}
```

Each measurable quota window alerts below the threshold and is rearmed after
it is observed at or above the threshold. Unavailable, unlimited and
balance-only values do not trigger percentage alerts. The alert state is kept
beside the configuration file and survives gateway restarts; transient Signal
or quota failures are logged and retried. Delivery is at least once: a crash
after Signal accepts a message but before its state is saved can cause a
duplicate. Never delete the state file to troubleshoot without considering
that existing low quotas may alert again.

## Troubleshooting

- If a fallback never triggers, confirm the primary error is treated as retryable/fallbackable.
- If startup fails, check that each fallback string matches a key under `modelPresets`.
- If output is truncated after fallback, review `maxTokens` and `contextWindowTokens`.

## Related nanobot docs

- [Providers and Models](../providers.md)
- [Provider Cookbook: Fallback Presets](../provider-cookbook.md#recipe-fallback-presets)
- [Configuration: Model Fallbacks](../configuration.md#model-fallbacks)
