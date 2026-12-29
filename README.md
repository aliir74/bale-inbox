# Bale Inbox

> [!WARNING]
> **Running Bale Inbox can get your personal Bale account permanently banned.**
> Bale prohibits automation on personal accounts. This bridge uses an unofficial client and checks chats in the background even if you never send a reply.
>
> An account running this bridge received a warning from Bale that continued automation would lead to a permanent ban. Bale did not identify the specific program or action that triggered it.
>
> Avoid running the bridge on a personal account. If you already run it, stop the service, disable automatic restarts, and end its session in Bale in the list of connected devices under privacy and security settings. Use Bale’s official bot API for bot development.

[![GitHub Sponsors](https://img.shields.io/badge/sponsor-30363D?style=for-the-badge&logo=GitHub-Sponsors&logoColor=#EA4AAA)](https://github.com/sponsors/aliir74)
[![Buy Me a Coffee](https://img.shields.io/badge/Buy%20Me%20a%20Coffee-ffdd00?style=for-the-badge&logo=buy-me-a-coffee&logoColor=black)](https://www.buymeacoffee.com/aliir74)

Bale Inbox is a self-hosted bridge for reading and replying to Bale conversations in a private Telegram bot chat.

**Status** · First working version. It copies from Bale to Telegram with real accounts. For limits on what has been verified, see [Not verified live](#not-verified-live).

## How it works

1. When someone writes to you on Bale, the bot creates a Telegram topic with the name of that person or group, and the icon 💬 for a person or 🗣 for a group. It asks whether to sync the chat. The messages stay on Bale until you press **Sync**.
2. **Sync** copies the waiting messages and everything after them into the topic. **Ignore** keeps the chat on Bale and does not ask again. You press Sync once for each chat; after that, new messages arrive by themselves. You can change the choice at any time. Ignoring a synced chat also cancels everything that is still waiting, in both directions. **Delete topic** ignores the chat and removes its topic with all copies, after you confirm. The messages stay on Bale, and `/chats` can bring the chat back.
3. What you send in a synced topic goes out at once from your own Bale account, exactly as written. Use Telegram's Reply to quote a message.

Text, photos, videos, GIFs, voice messages, audio and files work in both directions. Stickers arrive from Bale too. Messages you send from the Bale app appear in the topic too. Reactions on Bale appear as buttons under the copy, with names; tap one for the full list. For a message you sent from Telegram they arrive as a silent reply, because a bot cannot add buttons to your message. A copy that comes more than ten minutes late shows when the message was written, and when several messages arrive together only the newest makes a sound. Chats that existed before the first start are offered only when a new message arrives. Bots, channels and accounts with Bale's official badge are never offered.

Your message shows its state:

| Mark | Meaning |
|---|---|
| 👀 | Received, on its way |
| 👍 | Bale has it |
| ⏳ note | Waiting for Bale, or checking whether it arrived. You can cancel a message that was never tried. |
| ❌ note | Not sent, with the reason. A failed send also has **Try again** and **Dismiss**. |
| ⚠️ note | You turned syncing off before Bale confirmed this message. Check it in Bale. |

If Bale is offline, messages wait on disk and go out in order when it returns. If the connection drops during a send, the bridge looks for the message in the chat's history. It sends again only if the message is still missing after 30 seconds. Later messages in that chat wait until this is settled.

| Command | Where | What it does |
|---|---|---|
| `/chats` | anywhere | Lists chats, with a button to change each choice |
| `/status` | anywhere | Shows the connection and the queues |
| `/sync`, `/ignore` | in a topic | Same as the buttons |
| `/delete` | in a topic | Asks, then stops syncing and deletes the topic |
| `/read` | in a topic | Marks the chat read on Bale, up to the newest message shown in the topic |

The bridge marks nothing read on Bale unless you ask for it.

Set `AUTO_SYNC_PEOPLE=yes` to skip the question for people: a new person's first message arrives at once, with a topic that is already synced. Groups still ask. A person you ignored stays ignored.

## Setup

You need a Mac that stays awake, [uv](https://docs.astral.sh/uv/), a Bale account and a Telegram account.

1. Create a new bot with [@BotFather](https://t.me/BotFather). Use it for nothing else. Open its chat and press Start.
2. Install the bridge:

   ```bash
   git clone https://github.com/aliir74/bale-inbox.git
   cd bale-inbox
   uv sync --locked --no-dev
   mkdir -m 700 ~/.bale-inbox
   cp config.example.env ~/.bale-inbox/config.env
   chmod 600 ~/.bale-inbox/config.env
   ```

3. Put the bot token and your numeric Telegram user id in `~/.bale-inbox/config.env`.
4. Prepare the bot, log in to Bale, check the setup and start:

   ```bash
   uv run --no-dev bale-inbox setup-bot
   uv run --no-dev bale-inbox login
   uv run --no-dev bale-inbox check
   uv run --no-dev bale-inbox run
   ```

   `setup-bot` turns on topics and stops others from adding the bot to groups. `login` adds a new linked device to your Bale account. `check` sends no message and does not connect to Bale.

5. To keep it running, copy `ops/bale-inbox.plist.example` to `~/Library/LaunchAgents/bale-inbox.plist`, replace `REPO` and `HOME`, and load it:

   ```bash
   launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/bale-inbox.plist
   ```

Set `BALE_INBOX_HOME` to use another folder than `~/.bale-inbox`. Run one bridge per bot.

## Privacy and risks

- **Synced chats are copied to Telegram's cloud.** Bot chats are not end-to-end encrypted. The other people in the chat do not know about the copy.
- **Names reach Telegram before you choose.** The topic is named after the person or group. Message text and media are not copied before Sync. With `AUTO_SYNC_PEOPLE=yes`, messages from anyone who writes to you, strangers too, are copied without asking.
- **The Bale client is unofficial.** The bridge uses [aiobale](https://github.com/aminmadaniofficial/aiobale), pinned to one commit. Bale could limit or block an account that uses it.
- **`session.bale` gives full access to your Bale account**, and the bot token gives access to the bot chat. Never share or commit `~/.bale-inbox`. To revoke access, end the linked device in Bale and reset the token in BotFather.
- **Stored on the Mac:** ids, dates, names, reactions, choices and queues. Message text is cleared after delivery, and the database file is rewritten within minutes so that no trace stays in it. The text of a failed message stays until you dismiss it. Media files are deleted after each transfer. The bridge writes no message text to its log.
- **Anyone who can use your Telegram account can write from your Bale account** in synced chats.

## Limits

- Edits and deletions are not synced. Editing a message that is still waiting corrects it.
- Reactions come from Bale only. What you react with in Telegram stays there. If Bale announces no change, the bridge finds it within `SWEEP_SECONDS`, on the newest 50 messages of each chat; if only the person changed and not the number, within about an hour.
- Profile pictures are not shown, only Telegram's own topic icons. Telegram accepts a bot's own images as topic icons and next to names only if the bot's owner has Telegram Premium.
- Telegram bots can fetch files up to 20 MB and send files up to 50 MB. Larger ones are named in the topic but not copied.
- Stickers are copied from Bale but cannot be sent. One that needs a label, such as the sender's name in a group, arrives as a photo.
- Polls and other special types are announced but not copied, and cannot be sent.
- The first Sync and a long outage copy at most `CATCH_UP_LIMIT` messages for each chat. The topic says when older ones were left out.
- Sync after Ignore starts about two seconds after the bridge reads your press, because the two clocks never agree exactly. The message with the buttons shows the exact time. Everything from before it stays on Bale, also when a later message quotes it. Nothing is copied until Bale's server has told its time, and until then that message says so.
- Keep the Mac's clock set automatically. If it runs ahead of Bale's, messages from the first moments after the first start are skipped.
- Telegram keeps unread bot updates for 24 hours. If the Mac is off for longer, older messages you wrote are lost and get no mark.
- A deleted topic cannot be restored. Bringing the chat back starts a new topic from that moment. A topic cannot be deleted while a message from it may still be on its way to Bale.
- If you delete a synced chat's topic in Telegram itself, the chat stays synced and its next message opens a new topic. Use **Delete topic** to stop both.
- Ignore and Cancel stop everything that has not left yet. A message that is on its way at that moment cannot be called back.
- Chats are checked for bots and official accounts once, when they first appear. An id in `BALE_EXCLUDED_USER_IDS` also applies to known chats, and removing it later does not bring such a chat back.
- If you replace a waiting file while the old one is uploading and Bale refuses the old one, the new one is marked as not sent too. Send it again.
- More than 4,000 blank characters in a row are shortened in Telegram.
- If the Mac stops in the moment between showing a Bale message and recording it, that message can appear twice in Telegram.

## Development

```bash
uv sync --locked
uv run pytest
uv run ruff check .
```

The tests need no account and no token. They run the whole bridge against a fake Bale server that speaks the real WebSocket and protobuf framing, and a fake Bot API. All people and messages in them are invented.

### Not verified live

Checked with real accounts: login and connections of up to two hours from outside Iran, the order and paging of Bale's history and chat list, reading forwarded messages, topics, buttons, read marks, and deleting a topic.

These points come from aiobale's source and Telegram's documentation, and still need a check:

- Whether Bale ignores a second message with an id it already has. The bridge does not rely on it, but it would make retries safer.
- Whether Bale announces other people's reactions in the same way as your own. If not, the regular check finds them.
- Which update announces your own messages from another device.
- Whether history can show a message much later than newer ones. The bridge reads two minutes back again each time. A message that appears later than that could be missed, or covered by a read mark.
- Whether a read mark with a date covers only messages up to that date.
- Delivery of text, quoted replies, and attachments in the receiving Bale app, including in large groups. The bridge recorded seven sends, but it clears the text and file details after sending.
- Bale's text length limit and error codes.
- Whether the servers that date messages always agree with Bale's web server within a second. The start of a chat that is synced again depends on it.
- Whether the official badge covers every service account. Add missed ones to `BALE_EXCLUDED_USER_IDS`.
- Telegram's error for a message to a topic that was deleted.

## Support This Project

If you find this project useful, consider supporting its development:

- Star this repo
- Report bugs and submit PRs
- [Sponsor on GitHub](https://github.com/sponsors/aliir74) or [Buy me a coffee](https://www.buymeacoffee.com/aliir74)
