# WhatsApp channel

Connect QwenPaw to WhatsApp through a self-hosted
[WAHA](https://waha.devlike.pro/) gateway (WhatsApp HTTP API).

The driver uses the WAHA REST API for outbound messages and the WAHA
WebSocket event stream for inbound messages. Nothing has to be exposed to the
public internet: there is no webhook URL, tunnel or port-forwarding step.

```
WhatsApp <-> WhatsApp Web session <-> WAHA <-> this driver <-> QwenPaw
```

WAHA owns the WhatsApp session, the QR pairing and the retry policy towards
WhatsApp. This plugin owns only the mapping between WAHA payloads and the
public `qwenpaw.plugins` channel contract, so agent execution, access policy,
queues and delivery receipts stay in the host.

## Requirements

| Requirement | Notes |
| --- | --- |
| QwenPaw | `>= 2.3.1` (process channel SDK `1.2.0`) |
| WAHA | A reachable gateway, e.g. `docker run -it --rm -p 3000:3000 devlikeapro/waha` |
| WhatsApp account | A number you are willing to link as a WhatsApp Web device |
| Python extra | `websockets>=15.0.1,<16` (installed from the `transport` dependency group) |

> **Before you link a number:** WAHA drives WhatsApp Web. WhatsApp's terms of
> service do not formally allow automation of personal accounts, and accounts
> can be limited or banned. Use a secondary number when possible, keep the send
> rate human, and use the official WhatsApp Cloud API for production traffic
> that requires a guarantee.

## Quick start

1. Start WAHA and give it an API key:

   ```sh
   docker run -it --rm -p 127.0.0.1:3000:3000 \
     -e WHATSAPP_API_KEY=change-me \
     -e WHATSAPP_DEFAULT_ENGINE=WEBJS \
     devlikeapro/waha
   ```

   Keep the port bound to `127.0.0.1`. The plugin talks to WAHA over the same
   machine, and WAHA should not be reachable from the network.

2. Install the plugin from this directory in the Console
   (`Settings → Plugins → Install`, choose the folder) or with the CLI, then
   open the channel settings and fill in:

   | Field | Value |
   | --- | --- |
   | `waha_url` | `http://127.0.0.1:3000` |
   | `waha_api_key` | the same key you passed to WAHA |
   | `session` | `default` (any name; one WhatsApp account per session) |
   | `enabled` | on |

3. Save the settings, then press **Show pairing QR code** in the same panel
   and scan it with the phone that owns the number (WhatsApp → Linked devices →
   Link a device). The QR is served by WAHA and rendered by the Console; it
   expires after about a minute, so press the button again if the scan is late.
   The WAHA dashboard (`http://127.0.0.1:3000/dashboard`) shows the same code if
   you prefer it. The channel reports `connecting` until WAHA reports `WORKING`.

4. Send a WhatsApp message to the linked number. In groups the bot only answers
   when it is mentioned, unless `require_mention` is turned off.

Use **Verify connection** in the channel settings to check the gateway and the
session state without sending a message.

## Configuration

| Field | Default | Meaning |
| --- | --- | --- |
| `waha_url` | `http://127.0.0.1:3000` | Gateway base URL |
| `waha_api_key` | empty | Sent as `X-Api-Key`; required when WAHA has an API key |
| `session` | `default` | WAHA session to run and send from |
| `auto_start` | on | Create the session and start it when it is stopped |
| `require_mention` | on | In groups, answer only when the bot is mentioned or replied to |
| `download_media` | on | Store inbound media in plugin media storage instead of leaving it on WAHA |
| `max_media_mb` | `25` | Download ceiling for inbound media |
| `request_timeout_seconds` | `30` | Per-request REST timeout |
| `reconnect_max_seconds` | `60` | Upper bound of the WebSocket reconnect backoff |

The usual channel fields (`bot_prefix`, `show_tool_calls`, `dm_policy`,
`allow_from`, `deny_message`, …) are declared so the host can apply its normal
display and access policy.

## Behaviour

* **Direct and group chats.** Direct messages use a per-sender session; groups
  share one session per chat, so the whole group sees one conversation.
* **Inbound content.** Text plus image, video, audio and document attachments.
  Audio is passed through as an `audio` block, everything else as its matching
  block type.
* **Outbound content.** Replies are split into one WAHA call per text chunk
  (paragraph-aware, 4000 characters) or per attachment; a short trailing text
  block becomes the media caption. Markdown from the model is translated to
  WhatsApp markup (`*bold*`, `_italic_`, `~strike~`, fenced code, `•` bullets).
* **Delivery journal.** Every platform effect is a journaled delivery step, so a
  retry after a partial failure resends only the parts that were never
  confirmed. A step whose result is unknown raises instead of repeating the
  side effect.
* **Idempotency.** Inbound message IDs come from WhatsApp, and the host drops
  duplicates, so a WebSocket reconnect cannot double-answer a message.
* **Reconnect.** The event stream retries with exponential backoff (1s up to
  `reconnect_max_seconds`) and reports `connected` again when WAHA returns to
  `WORKING`.

## Limitations

* Pairing needs a running WAHA session. The Console asks the driver to create
  and start the session when `auto_start` is on; with `auto_start` off you must
  create it yourself in the WAHA dashboard. WAHA issues at most six QR codes per
  session and then marks the session `FAILED`, so restart the session if the
  codes run out.
* The Console QR panel only appears once the channel configuration is saved
  (it polls the saved `session` and gateway URL).
* No streaming or edit-in-place: WhatsApp has no streaming primitive. Text
  `message.update` operations are supported when the host sends one.
* Read receipts, typing indicators, reactions and polls are not implemented
  yet; the driver returns an explicit unsupported error rather than pretending
  success.
* Mention detection is a phone-number/`@` heuristic plus reply-to matching. It
  is deliberately conservative: if a mention cannot be recognised, the group
  message is ignored when `require_mention` is on.
* Engine differences live in WAHA (`WEBJS`, `WPP`, `NOWEB`, `GOWS`). The plugin
  only depends on documented REST paths and event names, but attachment
  download and LID addressing behave differently between engines.

## Security notes

* Give WAHA an API key and bind it to `127.0.0.1`; the plugin never exposes it.
* Anyone who can message the number can reach the agent unless the host access
  policy (`dm_policy`, `allow_from`, access control) restricts them.
* Group messages are untrusted input. Treat them like any other prompt
  injection source, and keep dangerous tools behind the host's guard settings.
* Inbound media is downloaded with a size ceiling and stored under
  `plugin-data/`; delete it with the rest of the plugin data if needed.

## Tests

```sh
pytest tests/unit/channels/test_whatsapp*.py -q
python -m qwenpaw.plugins.check plugins/channel/whatsapp
```

The tests use `httpx.MockTransport` and fake host callbacks, so they never need
a running WAHA instance or a WhatsApp account. `check --runtime` additionally
installs the plugin into a temporary host; it needs a full QwenPaw runtime.

## Layout

| File | Purpose |
| --- | --- |
| `driver.py` | `ChannelDriver`: lifecycle, inbound admission, outbound delivery, verify |
| `waha.py` | REST client, error mapping, media download |
| `events.py` | WebSocket subscription with bounded reconnects |
| `inbound.py` | WAHA `message` payload → `ChannelMessage` parts (no I/O) |
| `outbound.py` | Host content blocks → WhatsApp effects (no I/O) |
| `formatting.py` | Markdown conversion and chunking |
| `config.py` | Validated configuration values |
