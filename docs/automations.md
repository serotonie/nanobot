# Automations

<!-- Meta description: Create, run, and manage nanobot scheduled automations, local triggers, and heartbeat-backed background checks. -->

Automations let nanobot run tasks on its own—reminders, daily summaries, CI follow-ups, local script reports, or quiet background checks.

Always create an automation from the WebUI topic or chat channel where you want its replies to appear. Keep `nanobot gateway` running (your WebUI or TUI already runs one; use `nanobot gateway --background` to keep it alive after closing the terminal).

## Choose an Automation Type

| Type | Starts from | Best for | How to create |
|---|---|---|---|
| **Scheduled automation** | A time, interval, or cron schedule | Reminders, daily reports, one-time future tasks | Ask nanobot in the target chat |
| **Local trigger** | Running `nanobot trigger ...` from a script or webhook | CI failures, local scripts, external event alerts | Send `/trigger <name>` in the target chat |
| **Heartbeat** | Built-in periodic check | Quiet background monitoring that only messages you when action is needed | Edit `<workspace>/HEARTBEAT.md` |

## Scheduled Automations

To create a scheduled task, just ask nanobot in the chat where you want the results delivered:

```text
Every weekday at 9am, check open pull requests and summarize blockers here.
```

```text
Tomorrow at 4pm, remind me to send the release notes.
```

- **Schedules:** Supports one-time dates, recurring intervals, and cron expressions (with optional IANA timezones like `America/Vancouver`).
- **Delivery:** By default, nanobot sends the final reply back to the chat where the task was created—you do not need to mention a chat ID or channel name. If you want a task to send to additional chats or recipients, say so explicitly in the instructions.
- **Edit, pause, or inspect runs:** You can manage tasks right in chat—for example, *"Move my daily report from 9am to 10am"*, *"Pause my daily report"*, or *"Show the last five runs of my daily report"*—or use the WebUI **Automations** view.

### Change the chat for a scheduled task

To move a scheduled task to a different chat:

1. Open the task in WebUI **Automations**.
2. Pick a new destination under **Run and reply in** (chat-app destinations appear once their channel is running and nanobot has received a message there).
3. Review the task instructions—click **Edit instructions** if you need to update any hardcoded destination text.
4. Click **Confirm change** (or **Save and change**).

Future runs will use the new chat's history and reply there. Previous messages stay in the original chat. Note that members of the new chat will see future results, and moving a task does not isolate workspace files or shared memory.

## Local Triggers

Local triggers let a shell script, CI job, or external webhook wake nanobot inside a specific chat.

1. In the target chat or WebUI topic, create a trigger:

```text
/trigger PR review
```

2. In the WebUI, copy the command from the creation notification or from the trigger's details in **Automations**. In text channels, nanobot replies with the trigger ID and command:

```bash
nanobot trigger trg_8K4P2Q9X "Review PR #4502"
```

3. Run that command whenever an event happens, or pipe longer output through stdin:

```bash
generate-report | nanobot trigger trg_8K4P2Q9X
```

Keep the selectors in the copied command when you use it in a script. If the named home already pins the gateway's workspace, `--home` is enough:

```bash
nanobot --home ~/.nanobot-work trigger trg_8K4P2Q9X "Nightly report"
```

When the workspace comes from config, the copied command includes its absolute `--workspace` path so a different working directory or a config edit won't redirect the message. Without `--home`, you can also specify the workspace directly:

```bash
nanobot trigger --workspace ./bot-a/workspace trg_8K4P2Q9X "Nightly report"
```

For checks that only sometimes need to notify, an administrator can opt an individual local trigger or session-bound cron job into silent completion through the `automation.update` API with `{"id": "AUTOMATION_ID", "values": {"allow_silent_completion": true}}`, or set `allow_silent_completion=True` when creating or updating it with `LocalTriggerStore` or `CronService`. The default is off, including for reminders. When enabled, the agent can finish with the exact final response `NO_REPLY`; it is recorded as a successful silent run and is not delivered to the chat. Other responses are delivered normally. Empty responses and failed runs are not silent successes. Automation instructions must still explain what needs a notification, and any relevant work must be saved before finishing. Run records indicate silent completions with `silent: true`.

Silent-enabled automation turns run independently of incoming chat messages and do not stream their response or publish progress updates, so neither the marker nor another user's answer is swallowed or sent prematurely. This does not prevent explicit sends by tools, and interrupted trigger deliveries may still be replayed; make writes replay-safe and verify uncertain results.

> [!NOTE]
> Generic local triggers remain CLI-only. Nextcloud Mail has the opt-in webhook integration below.

### Nextcloud Mail webhook

The WebSocket gateway accepts `POST /api/triggers/<trigger-id>/nextcloud-mail` for a local trigger whose trusted `origin_metadata` includes `{"_nextcloud_mail_webhook": true, "_local_trigger_durable_delivery": true}`. The destination remains the trigger's saved chat. Authentication uses a trigger-specific HMAC-SHA256 credential derived from the gateway's bootstrap secret (`tokenIssueSecret`, or the static `token` as in the existing bootstrap route): `HMAC(secret, "nextcloud-mail:<trigger-id>:v1")`, sent as `Authorization: Bearer <hex digest>`. Keep it private; it permits waking that trigger, not using the gateway API. Rotating the bootstrap secret requires updating the webhook credential. If neither secret is configured, this endpoint is disabled. Do not expose the endpoint without authentication or store credentials in URLs.

Register Nextcloud's native `OCA\Mail\Events\NewMessageReceivedEvent` with `webhook_listeners`, filtering `event.accountId` and `event.mailboxId` to the folders authorized for the agent. Do not filter on the session user: background synchronization can have no user session. The gateway rechecks live access through its registered `mcp_nextcloud_mail_list_mailboxes` tool, including pagination, before enqueueing. This avoids reading message content or relying on a message cache that synchronization may still lock. Missing tools and unavailable policies produce HTTP 503, not a successful delivery. Only the numeric account, folder and message identifiers enter the agent turn; email subjects, bodies, URLs and sender-supplied instructions from the webhook are discarded.

Accepted events use the existing durable trigger queue and channel outbox. Repeated account/folder/message identifiers return the same delivery ID, including after restart. Acceptance receipts are retained under `triggers/receipts` until the trigger is deleted; monitor their growth. This is not exactly-once execution: an interrupted agent turn can replay, and a process crash during acceptance can still produce a duplicate. The prompt instructs the agent to avoid repeating handled messages or uncertain writes and to preserve existing confirmation rules; instructions alone do not enforce human approval.

The webhook fires only after Nextcloud Mail synchronizes. Configure Nextcloud's webhook worker for prompt dispatch if needed; this does not accelerate IMAP synchronization. Keep Heartbeat's existing inbox scan as reconciliation after missed events or failed webhook delivery. Nextcloud's native delivery/retry behavior depends on its installed version; the integration does not promise recovery of emails removed before synchronization. Refresh the registered folder filter after granting additional folders, and verify both the trigger run and channel outbox when testing delivery.

## Heartbeat

Use **Heartbeat** for recurring checks that should stay silent unless something needs your attention—for example, watching a repo for failures or scanning an inbox for urgent messages. (Use a scheduled automation instead when you want a reminder at a specific time every day.)

Edit `~/.nanobot/workspace/HEARTBEAT.md` (or ask nanobot to add a periodic check):

```markdown
## Active Tasks

- Check weather forecast and notify me only if storms are expected
- Scan inbox for urgent emails and notify me if any are found
```

Heartbeat is enabled by default while `nanobot gateway` is running and sends actionable results to your most recently active chat. Configure its interval or disable it in [`configuration.md#gateway-heartbeat`](./configuration.md#gateway-heartbeat).

## Manage Automations in WebUI

Open **Automations** in the WebUI to:

- Filter by all, active, paused, needs-attention, or system jobs.
- Search by name, instructions, chat, schedule, or status (e.g. `chat:WeChat`, `status:paused`).
- Run a scheduled automation immediately, pause/resume it, rename it, or delete it.
- Copy the `nanobot trigger ...` command for a local trigger.

Protected system jobs (such as Heartbeat and Dream) appear as read-only.

## Delivery and Reliability

Keep these behaviors in mind when relying on automations:

- **Missed schedules after downtime:** If the gateway was stopped during a scheduled time, nanobot does **not** replay missed runs when it restarts. Recurring schedules simply wait for their next future run; one-time tasks in the past will not run automatically.
- **Exact clock times:** Use a cron expression (not an interval) when exact wall-clock timing matters, since intervals recalculate after a run finishes.
- **Retry on channel failure:** If a chat app is temporarily unreachable before a scheduled reply is sent, the gateway automatically retries for up to one hour (without re-running the model). If a send times out mid-flight, nanobot will not auto-retry to avoid duplicate messages—check the destination first.
- **Local triggers:** Trigger messages wait in a durable workspace queue if the gateway is offline or if the target chat is busy. Delivery is **at-least-once** (a restart mid-run can replay a trigger), so external scripts should tolerate duplicate messages safely.
- Integrations creating a trigger through `LocalTriggerStore.create` can set
  `origin_metadata={"_local_trigger_durable_delivery": True}` to put its
  resulting messages in the scheduled channel delivery outbox, using the
  trigger delivery ID as the run ID. This is opt-in and does not change
  ordinary triggers. A completed trigger is not itself proof of channel
  delivery: inspect the channel outbox status. Interrupted or uncertain sends
  become `unknown` and are not retried by that outbox.

## Troubleshooting

- **Automation never runs:** Confirm `nanobot gateway` is running, the automation is enabled, and it is linked to a chat.
- **Local trigger sits waiting:** Make sure `nanobot trigger` uses the same `--config` or `--workspace` as the running gateway.
- **Scheduled message did not arrive:** Check the task's run history in **Automations** and `nanobot gateway logs` for channel errors.

## Related Docs

- [WebUI Automations](./webui.md#automations)
- [In-Chat Commands: Local Triggers](./chat-commands.md#local-triggers)
- [CLI Reference: Local Triggers](./cli-reference.md#local-triggers)
- [Configuration: Heartbeat](./configuration.md#gateway-heartbeat)
- [Long-Running AI Agent Guide](./guides/long-running-ai-agent.md)
