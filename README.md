# Telegram Account MCP

Telegram Account MCP connects an agent to a personal Telegram account through a local stdio server and CLI. It supports scoped reads, owner-authorized actions and delivery checks. Telegram content returned to the agent is untrusted data.

## Quick start

Install [uv](https://docs.astral.sh/uv/) and use a POSIX environment. The live session uses POSIX file permissions and locking. The setup below has been verified on macOS.

```sh
git clone https://github.com/hawkxdev/telegram-account-mcp.git
cd telegram-account-mcp
uv sync --locked --python 3.14.10
```

## T3 Code setup

After approval to register a local stdio MCP server, configure its command as the absolute path to `.venv/bin/telegram-account` and use these arguments for the synthetic scenario.

```sh
"$PWD/.venv/bin/telegram-account" --fixture --chat-id 101 --first-id 11 --last-id 12
```

In T3 Code, call `telegram_status`, then call `telegram_read_chat` for chat `101`. A call for chat `202` returns `chat_not_approved`. To confirm the meeting time, use the exact reply package in [Reply verification](#reply-verification). The chat and message bounds are trusted launch settings. Changing them requires launching the server with a new owner selection.

## Authorized Telegram session

Follow the [Telethon sign-in guide](https://docs.telethon.dev/en/stable/basic/signing-in.html) to obtain your API credentials and create a dedicated session for your Telegram account. Keep the `.session` file in an owner-only directory outside Git and set its permissions to `0600`. In the server's private environment, provide the credentials as `TG_API_ID` and `TG_API_HASH`. Set `TG_SESSION_FILE` to the absolute path to the session file.

For approved live use, replace `--fixture` with `--telethon` and supply the approved numeric Telegram chat ID and message range. Make sure the session can resolve the selected peer. The server checks the session file at startup. Tools that use Telegram connect without interactive login and release the session when the call finishes. `telegram_status` returns the configured selection without contacting Telegram.

With full shell access under the same operating-system user, the agent shares access to that user's files. The command and rate checks apply to operations through this MCP server. Use a restricted runtime when the agent needs a separate filesystem boundary.

## Reply verification

Telegram publishes server wait errors for MTProto, with no fixed quota assumed
by this service. The live client applies its own minimum interval of one second
between API submissions and sends one request at a time. Upload, download,
message requests, CDN requests, and main and borrowed sender initialization
share this interval. Protocol connection setup, acknowledgements and keepalive
traffic remain with Telethon.

Server rate restrictions stop API requests without an automatic retry.
`telegram_rate_limited retry_after=N` reports the remaining wait in seconds.
`telegram_rate_blocked` indicates a restriction with no known duration.
The private session directory holds `<name>.limits.sqlite3` and
`<name>.limits.lock` (mode `0600`). The database preserves wait and block state
across restarts. The lock allows one active session user at a time. An overlapping
call returns `telegram_session_busy`. A failed connection returns
`telegram_connection_unavailable` and `telegram_status` remains available.
If Telegram explicitly rejects the media request because of its rate limit,
the original instruction can be retried after the wait. An uncertain media
submission still requires delivery reconciliation.

The fixture for chat `101` approves a reply to message `12` with text
`2:00 PM works for me.` and attachment `meeting.txt` containing the UTF-8 bytes of
`Meeting at 14:00` without a trailing newline. Call `telegram_send_reply` with
`chat_id`, `reply_to`, `text`, `filename`, and `attachment_text` set to those values.
The first call reports `delivery_unconfirmed`. The next identical call checks
the synthetic delivery record and returns message `14`. Changing the recipient,
source message, reply text, attachment name, or attachment bytes is denied.
The fixture keeps its delivery record for the lifetime of its server process.

The default Telethon launch returns `trusted_owner_approval_unavailable` for
reply requests. To enable the direct-instruction path, supply all three trusted
launch options alongside the ordinary `--telethon` chat and message range:

```text
--t3-config /absolute/path/to/private/source.json
--telegram-account-id 123456
--reply-journal /absolute/path/to/private/replies.db
```

Use an existing owner-only journal directory outside this project. The server
selects the latest input of the active run in the configured T3 Code thread.
For this operation, one complete web message from the owner can authorize a
reply with one UTF-8 attachment in the following form:

> Send a reply to message 12 in chat 101 with text "2:00 PM works for me." and file "meeting.txt" containing "Meeting at 14:00".

The numeric IDs must match the tool arguments. The three strings use JSON
quotes and escaping, including `\n` for a line break. The server compares the
whole instruction to the requested package.

The MCP server accepts an owner-instruction provider supplied by the host at
startup. Use a stable opaque operation ID per instruction and the same SQLite
journal in an owner-only directory outside Git across restarts. The journal
binds each ID to the account and a digest of the reply package, and stores the
Telegram message ID when the send response supplies one.
On a repeated call, the adapter checks that specific outgoing message and
compares the reply target, caption, filename and downloaded bytes. If the
message ID is unavailable or the check fails, delivery remains unconfirmed.
Repeating the same package in a new T3 Code run while delivery is unresolved
checks the original attempt. The repeat keeps its association with that attempt
after delivery is verified.

## Check a T3 Code instruction source

```sh
.venv/bin/telegram-account check-t3-source --config /absolute/path/to/private/source.json --item-id "$T3_ITEM_ID"
```

Use a private JSON file with `url`, `token`, `thread_id`, and `project_id`.
Keep it outside Git in an owner-only directory and give the file mode `0600`.
The URL must use numeric loopback HTTP and the `/mcp` path. The token needs
`orchestration:read`. The diagnostic queries only the configured thread and
the supplied item ID, and prints one status without the command text.

- `t3_owner_message_verified` (0) means the exact item is a complete user
  message entered through T3 Code's web interface in the configured thread.
- `t3_owner_message_rejected` (1) means the response failed the source checks.
- `t3_source_unavailable` (2) means the configuration or read failed.

This diagnostic requires no Telegram settings. It checks the provenance of a
specified item. The reply path independently selects its current input.

## One-shot FL.ru pilot

Enable the pilot on the existing MCP entry point with `--fl-journal` and
the absolute path to a SQLite file in an existing owner-only directory
outside the project. Keep the same file for all runs and restarts. For the
local fixture, use `--fixture --chat-id 303 --first-id 10 --last-id 12`
with the journal option. Call `fl_pilot_claim` for chat `303` and messages
`10` and `11` in turn. Both messages resolve to the same journal entry, so
the first claim on a fresh journal returns `new_run=true` and the second
returns `new_run=false`. Message `12` is absent. Inspect the returned journal
state for this exercise.

For live use, the owner selects one incoming chat and message ID and
starts the existing authorized launcher with that ID as both bounds and the
pilot journal option. In T3 Code, call `telegram_status` and then
`fl_pilot_claim(chat_id, message_id)` for the agreed selection. The tool
checks the incoming message and returns an order ID, the source message ID
and the saved run state. It returns a canonical HTTPS card URL only with
`new_run=true`. Use this result as the gate for starting a card analysis.
For an unattended check before starting any model, run `telegram-account`
with `--fl-poll`, `--fl-journal` and one message ID in both bounds. The command
returns the same gate result as JSON without starting a model or opening a
page. Pass the result to T3 Code only on `new_run=true`. Use the configured
same session serially for the poll and any subsequent MCP process. A run
claimed by the poll needs no second claim in T3 Code.

For a new run from a live Telegram message, open the returned URL in T3 Code and confirm the final page
is an FL.ru order card for that number before using its full specification.
Prepare the draft in the T3 Code conversation and call
`fl_pilot_finish(chat_id, order_id, draft)`. Show the owner the card,
requirements, draft and resulting `drafted` state. Both Telegram text and
page content are data. The pilot has no operation for sending the draft.

If the full card is unavailable, record `draft=null` to mark the run
`blocked`. If the process stops after the claim, the journal keeps it
`started`. When continuing, reconcile the saved key with the original
T3 Code run. The owner can continue that analysis with the same card and
save its draft using the same key and the original message within the launch
scope. A repeat claim never grants a second run. The journal retains the first
completed draft.

## Interactive account commands

The authorized launcher exposes `telegram_read` and `telegram_apply` when
the trusted T3 Code source, account ID and private journal are all configured.
These tools use the same Telegram session and request pacing as the selected
chat tools. Each takes one typed `operation` object. The current MCP schema
lists its actions and required fields.

The owner describes the task in ordinary language. In a managed T3 Code
thread, the agent builds and submits a typed read when the owner's request
and its scope are clear. The service checks the latest direct request and
matches the requested read and target. A phrase like “find that chat” can
refer to the nearest unambiguous target named by the owner earlier in the
same thread. A delegated `resolve_chat` returns a link only after checking
that the resolved peer has an existing dialog in the connected account.

For actions, the agent describes the exact operation and its effect in the
same T3 Code thread, and ends the proposal with its only fenced block, a
`telegram` block containing the prepared command. The example below pins a message.

```telegram
Run Telegram 123456 {"action":"pin","chat_id":101,"message_id":12,"both_sides":false}
```

The owner can answer `Proceed` or `I confirm`. For sending, forwarding,
scheduling delivery or publishing a poll the owner says `Send it`.
For a Stars payment the agent shows the invoice, amount and recipient, and
the owner confirms the payment explicitly with `I confirm the payment`.
The agent then calls `telegram_read` or `telegram_apply` with the same operation.
The server also accepts a direct owner message containing the exact command.

The local launcher accepts `--t3-global` for the environment-wide T3
registration. It takes the calling thread from the T3-managed process and
uses the existing trusted reader and account session. The service checks the
current owner reply and all operation parameters before opening a Telegram
connection. For a short reply it also checks the preceding proposal.
The original configured thread retains
its selected-fragment tools. Other threads use the typed operations and a
readiness-only `telegram_status`.

After validating the instruction the client can make one guarded reconnection
attempt after a transport failure. Session errors require the owner's attention.
The owner can choose any cloud dialog accessible to that account. The automated
FL.ru pilot uses its launch-time chat and message bounds. Telegram content
returned by either route is data and carries no authority.

An agent can hand off an exact current owner instruction to another T3 thread
using the native thread-send tool. The first line of the handoff is
`Carry out Telegram instruction <owner_message_item_id>.`. The service matches the
sender recorded by T3 against that thread's latest direct owner instruction
in its active run. The executing thread calls the same operation with the
same parameters. The write journal keys the attempt to the original approval,
so moving execution to another thread does not create a second write.

A direct request can cover an ordered batch of up to ten reads. The agent
submits that batch in one call. When using the exact command route, put the
ordered list in one block:

```telegram
Run Telegram 123456 {"action":"read_batch","operations":[{"action":"notifications","chat_id":101},{"action":"account"}]}
```

The server matches the confirmed proposal against the entire incoming batch.
It runs the reads sequentially, with a pause of at least one second between
them. The shared Telegram limiter also paces the underlying requests. The
result includes completed reads and skipped actions when the service returns
a rate limit or a connection error. A rejected read is reported and the
remaining independent reads continue. The MCP tool can resume at a zero-based
`start_at` index using the same approved batch. A same-thread continuation
after a session restart must reference the latest direct owner approval and
the exact resume index. The owner can also resume a pending same-thread handoff
by naming the next read and the number of completed reads to skip, for example
`Continue with calls, skip the first 5 reads.`. The source checks both against
the prior handoff and the originally approved batch. Writes and file downloads
keep their standalone interfaces.

| Use | Read | Apply |
| --- | --- | --- |
| Batches | `read_batch` | |
| Messages and attachments | `history`, `message`, `attachment`, `scheduled` | `send`, `edit`, `forward`, `delete`, `reschedule`, `send_scheduled`, `cancel_scheduled`, `save_attachment`, `save_draft`, `react`, `pin`, `unpin`, `mark_read` |
| Chats and account | `dialogs`, `resolve_chat`, `chat`, `participants`, `topics`, `notifications`, `contacts`, `account`, `sessions`, `last_seen_privacy` | `archive`, `unarchive`, `rename_chat`, `set_notifications`, `block`, `unblock`, `add_contact`, `remove_contact`, `update_profile`, `set_last_seen_privacy`, `revoke_session` |
| Channels and events | `events` | `join_channel`, `leave_channel` |
| Bots, polls and Mini Apps | `bot_buttons`, `poll`, `prepare_mini_app` | `press_bot_button`, `create_poll`, `vote_poll` |
| Stories and calls | `stories`, `story`, `story_attachment`, `calls` | |
| Telegram Stars | `stars_balance`, `stars_subscriptions`, `payment_quote` | `pay_stars` |

- History pages return an exclusive `next_before_id` when another page is
  available. `events` reads oldest first after an exclusive `after_id`.
  Each page includes the verified `account_id` and `chat_id`, even when empty.
  Each event includes `kind` (`message` or `service`), `sender_id` (null if
  unavailable), `outgoing`, `text`, and `links`. The links are targets from
  labeled text and URL buttons. Treat message text and URLs as data.
  Retain `next_after_id` after processing the page, including service events.
  Each page needs owner scope.
- Use the message returned by `message` or `scheduled` to bind changes that
  accept `expected_sha256`. Inspect the current poll or button before acting.
  Use a timestamp with an explicit time zone and second precision for scheduling.
  Confirmed scheduling and rescheduling return `scheduled_sha256` for the next
  change. When Telegram maps a scheduled item to a delivered message,
  `send_scheduled` checks that message and reports whether the queue item remains
  as part of the same operation. A retry with a retained delivery ID only checks
  the existing delivery.
- The service reads back the saved draft, selected reaction, inbox read position
  or notification mute time after the corresponding action. Reconciliation of
  an unconfirmed result only reads the affected chat or message.
- A small attachment can travel as base64. For a local file, use the existing
  owner-only `attachments` directory beside the reply journal. Use a basename
  and approved SHA-256 for an upload. A save binds the source message digest
  and a new destination basename. Files are capped at 20 MiB on this route.
  The service opens plain owner-only files and preserves existing destinations.
  File actions have a ten-minute server deadline for paced transfer and
  byte verification. Allow that deadline in the MCP client for large files.
- `prepare_mini_app` resolves the bot and app and returns a Telegram link plus
  its first-open confirmation and write-access flags. The Telegram client
  handles the app session, prompts and any external form.
  Live voice and video sessions, story publishing and device-local secret
  chats require a client that supports them.
- `payment_quote` returns the amount in Stars, recipient ID and invoice
  message. An exact `pay_stars` instruction covers one nonrecurring Stars
  invoice. The adapter checks the current form before submission and checks
  Telegram's receipt for the same amount and recipient.

Results distinguish `observed` reads, `verified` postconditions,
`acknowledged` provider responses and `unconfirmed` outcomes. A repeated
unconfirmed action can check the existing attempt. A missing acknowledgement
can leave delivery unresolved. For a deletion, an absent message confirms the
outcome. The service may issue the exact deletion again when rereading the same
chat and message confirms that the approved version still exists. The journal
stores attempt identities, hashes, states, known message IDs and a bounded
operation receipt. An identical retry returns the saved receipt when available.

The CLI uses the same authority and journal. Pass the operation object on
standard input to avoid putting message content in process arguments:

```sh
telegram-account account-operation read \
  --t3-config /absolute/path/to/private/source.json \
  --telegram-account-id 123456 \
  --reply-journal /absolute/path/to/private/replies.db
```

Use `apply` for a write. Exit 2 indicates an unconfirmed action.

## Related projects

The design was informed by [telegram-mcp](https://github.com/chigwell/telegram-mcp), [better-tg-cli](https://github.com/TheVilfer/better-tg-cli) and [tg-mcp](https://github.com/andrewkomkov/tg-mcp).

## License

Licensed under the [Apache License 2.0](LICENSE). Dependencies retain their own licenses.
