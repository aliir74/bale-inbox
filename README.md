# Bale Inbox

[![GitHub Sponsors](https://img.shields.io/badge/sponsor-30363D?style=for-the-badge&logo=GitHub-Sponsors&logoColor=#EA4AAA)](https://github.com/sponsors/aliir74)
[![Buy Me a Coffee](https://img.shields.io/badge/Buy%20Me%20a%20Coffee-ffdd00?style=for-the-badge&logo=buy-me-a-coffee&logoColor=black)](https://www.buymeacoffee.com/aliir74)

Bale Inbox is a self-hosted bridge for reading and replying to Bale conversations in a private Telegram bot chat.

**Status** · In development. No release is available yet.

## How it will work

1. When a new message arrives from a Bale contact or group, the bot creates a Telegram topic and asks whether to sync that conversation. The message stays on Bale until you opt in.
2. Choose **Sync** to bring the conversation into that topic. Choose **Ignore** to keep it on Bale and skip future prompts.
3. Send a message in an enabled topic to send it immediately from your Bale account. Use Telegram’s Reply gesture to quote a specific message.

If Bale is offline, the bridge will queue replies and show their status. It will check for missed messages when the connection returns.

## Privacy

Syncing creates a copy of the selected conversation in Telegram’s cloud. The bridge needs access to your personal Bale account through an unofficial client. Keep session files, bot tokens, logs and message databases private.

## Support This Project

If you find this project useful, consider supporting its development:

- Star this repo
- Report bugs and submit PRs
- [Sponsor on GitHub](https://github.com/sponsors/aliir74) or [Buy me a coffee](https://www.buymeacoffee.com/aliir74)
