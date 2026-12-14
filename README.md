# aespary bots — naevis & æ

Two Discord bots that run **aespary**, a small Chinese-language fan
community for the K-pop group aespa (48 members and growing slowly).
This is the actual production code, sanitized for publication: tokens,
server/channel/role IDs and deployment-specific paths are read from
environment variables instead of being hardcoded. Everything else —
the retry ladders, the dedupe state machines, the comments recording
*why* each workaround exists — is as it runs in production every day.

The bots split the work:

| Bot | Job |
| --- | --- |
| **naevis** (`naevis/bot.py`, ~5,500 lines) | 24/7 music loop + Telegram→Discord news relay + Weverse live watch |
| **æ** (`ae/ae_bot.py` + `ae/community.py` + `ae/daily_content.py`, ~3,900 lines) | Community interaction: gacha, games, scheduled channel content, Gemini-powered Q&A |

## naevis — music & relay

- **24/7 music loop.** Joins the music voice channel and loops the
  group's discography forever. Track order is popularity-weighted
  (official YouTube view counts × member preference) with a 12-track
  cooldown so nothing repeats too soon; `/hot` shows the ranking.
  Local library files are preferred, with yt-dlp stream resolution as
  fallback. The now-playing message is replaced at the channel bottom
  on every track change.
- **Built to never die quietly.** Voice connections on Discord break
  in many distinct ways (DAVE/MLS encryption stalls, wedged UDP
  discovery, dead proxy nodes, gateway desync). naevis carries a
  layered recovery system: join-recovery windows, encrypt-stall
  detection, connect-stall escalation (restart the relay stack, then
  full self-restart under a supervisor), and proxy-node failover with
  probing and switch budgets. Each layer exists because production
  hit that exact failure; the comments cite dates and symptoms.
- **Telegram → Discord relay.** Fan update channels on Telegram are
  mirrored into per-member Discord channels. Posts are translated to
  Chinese with song titles, artist names and album titles
  placeholder-protected so machine translation can't mangle them
  (Korean titles stay Korean; Russian transliterations are mapped
  back to English originals). Dedupe is **per channel** — the same
  post may legitimately appear in the general feed and a member
  channel, but never twice in one channel, across restarts. Videos
  and photos are re-uploaded natively, with size-aware fallbacks.
- **Weverse live watch.** Polls for member livestreams and posts an
  alert when one starts.

## æ — community

- **Gacha.** A card-pull game over member photo cards with rarity
  tiers, daily limits, pity/rate-up mechanics and task rewards
  (`community.py` also hosts check-ins, fortune, quizzes, polls,
  birthday roles, reaction roles and event reminders).
- **海龟汤 (lateral-thinking puzzles).** æ hosts the game: posts a
  puzzle face from `soups.json` (24 puzzles included), answers
  yes/no/irrelevant to player questions, reveals on surrender.
- **Daily scheduled content.** Quiet channels get one scheduled post
  a day each — photo wall, member trivia, gacha prompt, game-night
  call, icebreaker, song requests, star wall (`daily_content.py`).
- **Gemini Q&A.** Mention æ with a question in any channel and it
  answers via Gemini with recent-message context (YouTube links are
  watched and summarized). Guardrails keep the free-tier quota alive
  in a fan community: per-user cooldown, daily public cap, keyword
  guides answered instantly without an API call, model fallback on
  503. A private roundtable channel answers every message.
- **Voice companion.** æ sits in the voice channel as listening
  company, with the same half-dead-connection self-healing
  (supervision loop, forced rejoin with backoff and budget).

## Architecture notes

- Python 3.11+, discord.py, yt-dlp; ffmpeg + libopus for voice.
- State is deliberately boring: small JSON files next to each bot
  (dedupe sets, cooldowns, daily counters), written atomically enough
  for a single-host deployment and surviving restarts.
- Both bots run under supervisors with watchdogs in production;
  the bots themselves assume they may be restarted at any time and
  recover their state from disk.
- The egress-proxy failover in naevis is optional: it only activates
  if a `proxy-nodes.txt` file exists next to `bot.py`. Without it,
  the bot uses direct egress (or whatever `https_proxy` you set).

## Setup

```bash
pip install -r requirements.txt
cp .env.example .env   # fill in tokens and your server's IDs
```

naevis:

```bash
cd naevis
cp ../config.example.json config.json   # playlist, volume, channel keywords
DISCORD_BOT_TOKEN=... python3 bot.py    # or put the token in ./token.txt
```

æ:

```bash
cd ae
AE_BOT_TOKEN=... GUILD_ID=... CHAT_CHANNEL_ID=... python3 ae_bot.py
```

æ's Gemini answers shell out to a small local helper CLI
(`GEMINI_HELPER`, default `gemini-helper`) that accepts
`text <prompt>` and `youtube <url> <prompt>` and prints the reply —
in production it's a thin wrapper around the Gemini API. Point it at
your own wrapper, or stub it out; the rest of æ works without it.

All IDs default to `0` (feature unconfigured) so the bots start
cleanly before every channel is wired up. See `.env.example` for the
full list.

## Honest scope

This serves one 48-member fan server, not thousands of guilds. There
is no sharding, no database, and plenty of Chinese-language community
content baked in (trivia, puzzle text, keyword guides) because that
is who it serves. It is published as a record of real, maintained,
production community infrastructure — and because the failure-mode
comments may save someone else a 3 a.m. debugging session.

## License

MIT — see [LICENSE](LICENSE).
