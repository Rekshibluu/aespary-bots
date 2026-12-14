#!/usr/bin/env python3
"""aespary 社区功能（2026-12-12 从 naevis bot.py 迁移到 ae）。

naevis 只留音乐循环 + TG 搬运 + Weverse 直播盯梢；抽卡/问答/运势/
签到/生日组/活动提醒/任务发奖/反应身份组都在这里，由 ae 运行。

第一阶段数据目录仍指向 naevis 原目录（绝对路径，零数据移动、易回滚）：
gacha 资产与 state、quiz/qotd、各 .xxx_state.json 防重文件都在
the state directory 下。两进程禁止同时写 state —— 硬切换，
naevis 侧已删除对应命令与 handler。

装配：ae_bot.py 创建 bot/tree 后调用 setup(bot, tree, logger) 注册
命令与事件，on_ready 里调用 start_loops()。
"""

import asyncio
import io
import json
import logging
import os
import random
import threading
import time
from pathlib import Path

import discord
from discord import app_commands

# Phase-1: data stays in the naevis directory (no data move, easy rollback).
# State/config directory (gacha assets, quiz data, dedupe state).
# Defaults to ./state next to this file; point COMMUNITY_STATE_DIR
# elsewhere to share state with another deployment.
BASE_DIR = Path(os.environ.get("COMMUNITY_STATE_DIR",
                               Path(__file__).resolve().parent / "state"))
CONFIG_PATH = BASE_DIR / "config.json"
def _env_id(name: str) -> int:
    try:
        return int(os.environ.get(name, "0"))
    except ValueError:
        return 0


GUILD_ID = _env_id("GUILD_ID")
# The companion music bot's user ID (dedupe: accept its posts too).
NAEVIS_ID = _env_id("NAEVIS_ID")

logger = logging.getLogger("ae-community")

_DEFAULT_CONFIG = {
    "guild_name": "aespary",
    "playlist": ["Supernova", "Next Level", "Black Mamba"],
}


def load_config() -> dict:
    cfg = dict(_DEFAULT_CONFIG)
    try:
        with open(CONFIG_PATH, encoding="utf-8") as f:
            cfg.update(json.load(f))
    except FileNotFoundError:
        logger.warning("config.json not found, using defaults")
    except Exception:
        logger.exception("config.json unreadable, using defaults")
    return cfg


CONFIG = load_config()

# Injected by ae_bot.py via setup(); pure helpers below don't need them.
bot = None
tree = None


def reminder_role_id(key: str):
    """Configured role id for a reminder key (None when unset)."""
    roles = CONFIG.get("reminder_role_ids") or {}
    rid = roles.get(key)
    return int(rid) if rid else None


def role_mention(key: str) -> str:
    rid = reminder_role_id(key)
    return f"<@&{rid}>" if rid else ""


def mention_allowed(*keys: str):
    """AllowedMentions permitting only the named reminder roles."""
    ids = [reminder_role_id(k) for k in keys]
    ids = [i for i in ids if i]
    if not ids:
        return discord.AllowedMentions.none()
    return discord.AllowedMentions(
        everyone=False, users=False, roles=[discord.Object(id=i) for i in ids]
    )


def with_role_mentions(text: str, *keys: str) -> str:
    """Append role mentions for keys to a post text (once each)."""
    mentions = [role_mention(k) for k in keys]
    mentions = [m for m in mentions if m and m not in text]
    if not mentions:
        return text
    return text.rstrip() + "\n" + " ".join(mentions)


WEEKLY_REMINDERS = (
    (
        4,  # Friday
        "🎶 **周五点歌之夜** 🎶\n今晚 8 点，🎵・æ Music 见！"
        "想听什么歌先想好，点歌区 m!play 点起来 💜",
        ("activity", "songnight"),
    ),
    (
        6,  # Sunday
        "🎬 **周日 MV 马拉松** 🎬\n今晚 8 点，🎬・首播舞台 一起看 MV！",
        ("activity",),
    ),
)


def next_weekly_reminder(now):
    """Return (target_datetime, message, reminder_keys) for the next one."""
    import datetime as _dt

    best = None
    for weekday, text, keys in WEEKLY_REMINDERS:
        target = now.replace(hour=19, minute=30, second=0, microsecond=0)
        target += _dt.timedelta(days=(weekday - now.weekday()) % 7)
        if target <= now:
            target += _dt.timedelta(days=7)
        if best is None or target < best[0]:
            best = (target, text, keys)
    return best


async def _already_posted_today(channel, needle: str) -> bool:
    """Idempotency guard: True if the bot already posted `needle` today (HKT)."""
    import datetime as _dt

    try:
        today = _dt.datetime.now(
            _dt.timezone(_dt.timedelta(hours=8))
        ).date()
        async for m in channel.history(limit=20):
            if m.author.id not in (bot.user.id, NAEVIS_ID):
                continue
            created = m.created_at.astimezone(
                _dt.timezone(_dt.timedelta(hours=8))
            ).date()
            if created != today:
                continue
            if needle in (m.content or ""):
                return True
            poll = getattr(m, "poll", None)
            if poll is not None and needle in (poll.question or ""):
                return True
            for e in m.embeds or []:
                if needle in (e.description or "") or needle in (
                    e.title or ""
                ):
                    return True
    except Exception:  # noqa: BLE001 - guard must never block posting
        logger.exception("already-posted check failed")
    return False


async def weekly_reminders_loop() -> None:
    """Friday song-night + Sunday MV-marathon reminders at 19:30 HKT."""
    import datetime as _dt

    while True:
        try:
            now = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8)))
            target, text, keys = next_weekly_reminder(now)
            await asyncio.sleep((target - now).total_seconds())
            channel_id = CONFIG.get("np_channel_id") or CONFIG.get("qotd_channel_id")
            channel = bot.get_channel(int(channel_id)) if channel_id else None
            if channel is not None and not await _already_posted_today(
                channel, text[:24]
            ):
                await channel.send(
                    with_role_mentions(text, *keys),
                    allowed_mentions=mention_allowed(*keys),
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Weekly reminder error")
            await asyncio.sleep(300)


# ---------------------------------------------------------------- qotd
QOTD_PATH = BASE_DIR / "qotd.json"
QOTD_STATE_PATH = BASE_DIR / ".qotd_state.json"


async def qotd_loop() -> None:
    """Post the daily question at 20:00 HKT to the configured channel."""
    import datetime as _dt

    while True:
        try:
            now = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8)))
            target = now.replace(hour=20, minute=0, second=0, microsecond=0)
            if now >= target:
                target += _dt.timedelta(days=1)
            await asyncio.sleep((target - now).total_seconds())
            channel_id = CONFIG.get("qotd_channel_id")
            if not channel_id:
                continue
            channel = bot.get_channel(int(channel_id))
            if channel is None:
                logger.warning("QOTD channel %s not found", channel_id)
                continue
            questions = json.loads(QOTD_PATH.read_text(encoding="utf-8"))
            state = {}
            if QOTD_STATE_PATH.exists():
                state = json.loads(QOTD_STATE_PATH.read_text(encoding="utf-8"))
            idx = int(state.get("index", 0)) % len(questions)
            today = _dt.datetime.now(
                _dt.timezone(_dt.timedelta(hours=8))
            ).strftime("%Y-%m-%d")
            if state.get("last_date") == today:
                continue
            # Needle is the full bold header: a bare "每日一问" also
            # matches the channel explainer post, which swallowed the
            # 2026-12-06 question (cleanup explainer posted that day).
            if await _already_posted_today(channel, "🎲 **每日一问** 🎲"):
                state = {"index": idx + 1, "last_date": today}
                QOTD_STATE_PATH.write_text(
                    json.dumps(state), encoding="utf-8"
                )
                continue
            _qmsg = await channel.send(f"🎲 **每日一问** 🎲\n\n{questions[idx]}")
            _task_target_set("qotd_msg", _qmsg.id)
            state = {"index": idx + 1, "last_date": today}
            QOTD_STATE_PATH.write_text(json.dumps(state), encoding="utf-8")
            logger.info("QOTD posted #%d", idx)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("QOTD loop error")
            await asyncio.sleep(300)


# ---------------------------------------------------------------- milestone
MILESTONE_STATE_PATH = BASE_DIR / ".milestone_state.json"
MILESTONE_THRESHOLDS = (50, 100, 200, 500, 1000)


def milestone_crossed(count: int, announced: list[int]) -> tuple[int | None, list[int]]:
    """Return (milestone to announce or None, new announced list).

    Only the highest newly-crossed threshold is announced; lower ones
    are marked announced silently so a late start never spams old news.
    """
    done = set(announced)
    crossed = [t for t in MILESTONE_THRESHOLDS if count >= t and t not in done]
    if not crossed:
        return None, sorted(done)
    return max(crossed), sorted(done | set(crossed))


async def _guild_member_count() -> int | None:
    """Best-effort member count without the privileged members intent."""
    guild = bot.get_guild(GUILD_ID)
    if guild is None:
        name = CONFIG.get("guild_name")
        guild = next((g for g in bot.guilds if g.name == name), None)
    if guild is None and bot.guilds:
        guild = bot.guilds[0]
    if guild is None:
        return None
    try:
        fetched = await bot.fetch_guild(guild.id, with_counts=True)
        if fetched.approximate_member_count:
            return int(fetched.approximate_member_count)
    except Exception:
        logger.exception("Milestone: fetch_guild failed")
    if guild.member_count:
        return int(guild.member_count)
    return len(guild.members)


async def milestone_loop() -> None:
    """Announce member-count milestones (50/100/200/500/1000), hourly."""
    while True:
        try:
            await asyncio.sleep(3600)
            count = await _guild_member_count()
            if count is None:
                continue
            state = {}
            if MILESTONE_STATE_PATH.exists():
                state = json.loads(
                    MILESTONE_STATE_PATH.read_text(encoding="utf-8")
                )
            announce, announced = milestone_crossed(
                count, [int(x) for x in state.get("announced", [])]
            )
            if announce is None:
                continue
            channel_id = CONFIG.get("np_channel_id")
            channel = bot.get_channel(int(channel_id)) if channel_id else None
            if channel is None:
                continue
            if not await _already_posted_today(
                channel, f"成员突破 {announce} 人"
            ):
                await channel.send(
                    f"🎉 aespary 成员突破 {announce} 人！感谢每一位 MY 💜"
                )
            MILESTONE_STATE_PATH.write_text(
                json.dumps({"announced": announced}), encoding="utf-8"
            )
            logger.info("Milestone announced: %d (count=%d)", announce, count)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Milestone loop error")
            await asyncio.sleep(300)



def _last_occurrence(now, weekday, hour):
    """Most recent weekday/hour (HKT) at or before now."""
    import datetime as _dt
    target = now.replace(hour=hour, minute=0, second=0, microsecond=0)
    target -= _dt.timedelta(days=(now.weekday() - weekday) % 7)
    if target > now:
        target -= _dt.timedelta(days=7)
    return target

# ---------------------------------------------------------------- weekly poll
POLL_STATE_PATH = BASE_DIR / ".poll_state.json"
POLL_QUESTIONS = (
    ("你最喜欢的 aespa 收录曲是？", ("Illusion", "Lucid Dream", "Thirsty", "'Til We Die")),
    ("你心中的本命直拍成员是？", ("Karina", "Giselle", "Winter", "Ningning")),
    ("你觉得 aespa 最佳 MV 是？", ("Black Mamba", "Next Level", "Supernova", "Whiplash")),
    ("下次回归最想要的概念是？", ("甜美可爱", "酷飒 Girl Crush", "复古 Y2K", "抒情慢歌")),
    ("aespa 应援色你最喜欢哪种？", ("极光紫", "银河银", "粉色", "蓝色")),
    ("你最爱的舞台造型是？", ("Black Mamba 出道造型", "Next Level 未来感", "Supernova 银发", "Whiplash 赛车手")),
    ("最想看 aespa 的合作舞台是？", ("乐队现场", "舞团合作", "交响乐", "四人 solo 串烧")),
    ("巡演最想去哪一站？", ("首尔", "台北", "东京", "香港")),
)


def next_poll_time(now):
    """Next Monday 20:00 HKT strictly after now."""
    import datetime as _dt

    target = now.replace(hour=20, minute=0, second=0, microsecond=0)
    target += _dt.timedelta(days=(0 - now.weekday()) % 7)
    if target <= now:
        target += _dt.timedelta(days=7)
    return target


async def weekly_poll_loop() -> None:
    """Post a native poll every Monday 20:00 HKT, 8 questions rotating."""
    import datetime as _dt

    while True:
        try:
            now = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8)))
            # Catch-up (2026-12-14 patrol): restarts near Mon 20:00 used
            # to skip the whole week; run late within 48h instead.
            _last = _last_occurrence(now, 0, 20)
            _st = {}
            if POLL_STATE_PATH.exists():
                _st = json.loads(POLL_STATE_PATH.read_text(encoding="utf-8"))
            _due = (now - _last).total_seconds() <= 48 * 3600 and _st.get("last_date") not in (_last.strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d"))
            if not _due:
                await asyncio.sleep((next_poll_time(now) - now).total_seconds())
            channel_id = CONFIG.get("poll_channel_id")
            if not channel_id:
                continue
            channel = bot.get_channel(int(channel_id))
            if channel is None:
                logger.warning("Poll channel %s not found", channel_id)
                continue
            state = {}
            if POLL_STATE_PATH.exists():
                state = json.loads(POLL_STATE_PATH.read_text(encoding="utf-8"))
            today = _dt.datetime.now(
                _dt.timezone(_dt.timedelta(hours=8))
            ).strftime("%Y-%m-%d")
            if state.get("last_date") == today:
                continue
            idx = int(state.get("index", 0)) % len(POLL_QUESTIONS)
            question, answers = POLL_QUESTIONS[idx]
            if await _already_posted_today(channel, question):
                POLL_STATE_PATH.write_text(
                    json.dumps({"index": idx + 1, "last_date": today}),
                    encoding="utf-8",
                )
                continue
            poll = discord.Poll(
                question=question, duration=_dt.timedelta(days=7)
            )
            for text in answers:
                poll.add_answer(text=text)
            _pmsg = await channel.send(
                content=with_role_mentions("🗳️ 本周投票开啦，投你的一票 👇", "poll"),
                poll=poll,
                allowed_mentions=mention_allowed("poll"),
            )
            _task_target_set("poll_msg", _pmsg.id)
            POLL_STATE_PATH.write_text(
                json.dumps({"index": idx + 1, "last_date": today}),
                encoding="utf-8",
            )
            logger.info("Weekly poll posted #%d", idx)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Weekly poll loop error")
            await asyncio.sleep(300)


# ---------------------------------------------------------------- star digest
STAR_DIGEST_STATE_PATH = BASE_DIR / ".star_digest_state.json"


def next_star_digest_time(now):
    """Next Sunday 21:00 HKT strictly after now."""
    import datetime as _dt

    target = now.replace(hour=21, minute=0, second=0, microsecond=0)
    target += _dt.timedelta(days=(6 - now.weekday()) % 7)
    if target <= now:
        target += _dt.timedelta(days=7)
    return target


def star_count(message) -> int:
    """⭐ reaction count on a message (0 when none)."""
    for reaction in getattr(message, "reactions", []) or []:
        if str(reaction.emoji) == "⭐":
            return int(reaction.count)
    return 0


def pick_star_digest(messages):
    """Pick the most-starred message; ties go to the most recent."""
    best = None
    best_key = None
    for message in messages:
        stars = star_count(message)
        if stars < 1:
            continue
        key = (stars, getattr(message, "created_at", None))
        if best is None or key[0] > best_key[0] or (
            key[0] == best_key[0]
            and key[1] is not None
            and (best_key[1] is None or key[1] > best_key[1])
        ):
            best = message
            best_key = key
    return best


def star_digest_text(message) -> str:
    """Weekly star-digest post text for a starboard message."""
    import re as _re

    author = None
    link = None
    embeds = getattr(message, "embeds", []) or []
    if embeds:
        embed = embeds[0]
        if getattr(embed, "author", None) is not None:
            author = getattr(embed.author, "name", None)
        if getattr(embed, "url", None):
            link = embed.url
        if not link:
            haystacks = [getattr(embed, "description", "") or ""]
            for field in getattr(embed, "fields", []) or []:
                haystacks.append(getattr(field, "value", "") or "")
            for text in haystacks:
                m = _re.search(r"https://discord\.com/channels/\S+", text)
                if m:
                    link = m.group(0)
                    break
    if not author:
        author = getattr(getattr(message, "author", None), "display_name", None) or "一位 MY"
    if not link:
        link = getattr(message, "jump_url", "")
    return (
        f"⭐ **本周星标精选** ⭐\n"
        f"{author} 的消息本周最受欢迎（{star_count(message)}⭐）：{link}"
    )


async def star_digest_loop() -> None:
    """Sunday 21:00 HKT: repost the week's most-starred message."""
    import datetime as _dt

    while True:
        try:
            now = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8)))
            # Catch-up (2026-12-14 patrol): 2026-12-13 21:00 digest was
            # lost to a restart at 20:57; run late within 48h instead.
            _last = _last_occurrence(now, 6, 21)
            _st = {}
            if STAR_DIGEST_STATE_PATH.exists():
                _st = json.loads(STAR_DIGEST_STATE_PATH.read_text(encoding="utf-8"))
            _due = (now - _last).total_seconds() <= 48 * 3600 and _st.get("last_date") not in (_last.strftime("%Y-%m-%d"), now.strftime("%Y-%m-%d"))
            if not _due:
                await asyncio.sleep((next_star_digest_time(now) - now).total_seconds())
            today = _dt.datetime.now(
                _dt.timezone(_dt.timedelta(hours=8))
            ).strftime("%Y-%m-%d")
            state = {}
            if STAR_DIGEST_STATE_PATH.exists():
                state = json.loads(
                    STAR_DIGEST_STATE_PATH.read_text(encoding="utf-8")
                )
            if state.get("last_date") == today:
                continue
            starboard_id = CONFIG.get("starboard_channel_id")
            np_id = CONFIG.get("np_channel_id")
            starboard = bot.get_channel(int(starboard_id)) if starboard_id else None
            target = bot.get_channel(int(np_id)) if np_id else None
            if starboard is None or target is None:
                logger.warning("Star digest: channel missing")
                continue
            since = _dt.datetime.now(_dt.timezone.utc) - _dt.timedelta(days=7)
            messages = [
                m async for m in starboard.history(limit=200, after=since)
            ]
            best = pick_star_digest(messages)
            if best is not None and not await _already_posted_today(
                target, "本周星标精选"
            ):
                await target.send(
                    with_role_mentions(star_digest_text(best), "activity"),
                    allowed_mentions=mention_allowed("activity"),
                )
                logger.info("Star digest posted (%d stars)", star_count(best))
            STAR_DIGEST_STATE_PATH.write_text(
                json.dumps({"last_date": today}), encoding="utf-8"
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Star digest loop error")
            await asyncio.sleep(300)


# ---------------------------------------------------------------- birthday
BIRTHDAY_STATE_PATH = BASE_DIR / ".birthday_state.json"
# (name, month, day, kind) — kind is "birthday" or "debut".
BIRTHDAY_EVENTS = (
    ("Karina", 4, 11, "birthday"),
    ("Giselle", 10, 30, "birthday"),
    ("Winter", 1, 1, "birthday"),
    ("Ningning", 10, 23, "birthday"),
    ("aespa", 11, 17, "debut"),
)
BIRTHDAY_TIERS = (7, 3, 1, 0)


def birthday_due(today) -> list[dict]:
    """Countdown events due on a date: tiers 7/3/1 days before + day-of."""
    import datetime as _dt

    due: list[dict] = []
    for name, month, day, kind in BIRTHDAY_EVENTS:
        event = _dt.date(today.year, month, day)
        if event < today:
            event = _dt.date(today.year + 1, month, day)
        days = (event - today).days
        if days in BIRTHDAY_TIERS:
            due.append(
                {"name": name, "kind": kind, "days": days, "date": event.isoformat()}
            )
    return due


def birthday_text(ev: dict) -> str:
    """Signal-station post text for one due birthday event."""
    name = ev["name"]
    days = int(ev["days"])
    if ev["kind"] == "debut":
        if days == 0:
            years = int(ev["date"][:4]) - 2020
            return f"🎉 今天是 aespa 出道纪念日！{years} 周年快乐 🎂"
        return f"🎉 距离 aespa 出道纪念日还有 {days} 天！"
    if name == "Winter" and ev.get("date") == "2027-01-01":
        # 2026 birthday week: the limited role is claimable 12-25..01-01.
        if days == 0:
            return (
                "🎂 今天是 Winter 的生日！生日快乐 🎉\n"
                "❄️ 生日周身份组最后一天啦，没领的快用 /birthdayrole 领上 💙"
            )
        if days == 7:
            return (
                "🎂 距离 Winter 生日还有 7 天！\n"
                "❄️ 生日周身份组今天开放领取啦，用 /birthdayrole 领上，"
                "陪 Winter 一起过生日周 💙"
            )
        return (
            f"🎂 距离 Winter 生日还有 {days} 天！\n"
            "❄️ 生日周身份组开放领取中，/birthdayrole 就能领 💙"
        )
    if days == 0:
        return f"🎂 今天是 {name} 的生日！生日快乐 🎉"
    return f"🎂 距离 {name} 生日还有 {days} 天！"


async def _birthday_check(today_str: str) -> None:
    """Post any due countdowns once; state file dedupes restarts."""
    import datetime as _dt

    today = _dt.date.fromisoformat(today_str)
    state = {}
    if BIRTHDAY_STATE_PATH.exists():
        state = json.loads(BIRTHDAY_STATE_PATH.read_text(encoding="utf-8"))
    announced = set(state.get("announced", []))
    channel_id = CONFIG.get("signal_channel_id")
    channel = bot.get_channel(int(channel_id)) if channel_id else None
    if channel is None:
        logger.warning("Birthday: signal channel missing")
    else:
        for ev in birthday_due(today):
            key = f"{ev['name']}:{ev['date']}:{ev['days']}"
            if key in announced:
                continue
            text = birthday_text(ev)
            if await _already_posted_today(channel, text[:24]):
                announced.add(key)
                continue
            await channel.send(
                with_role_mentions(text, "birthday"),
                allowed_mentions=mention_allowed("birthday"),
            )
            announced.add(key)
            # Persist per-send so a restart cannot repost this event.
            BIRTHDAY_STATE_PATH.write_text(
                json.dumps(
                    {
                        "last_date": today_str,
                        "announced": sorted(announced),
                    }
                ),
                encoding="utf-8",
            )
            logger.info("Birthday posted: %s", key)
    # Prune keys for events already past so the list stays small.
    announced = {
        k for k in announced if k.split(":")[1] >= today_str
    }
    BIRTHDAY_STATE_PATH.write_text(
        json.dumps({"last_date": today_str, "announced": sorted(announced)}),
        encoding="utf-8",
    )


async def birthday_loop() -> None:
    """Daily 20:00 HKT: member-birthday / debut-anniversary countdowns."""
    import datetime as _dt

    while True:
        try:
            now = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8)))
            today = now.strftime("%Y-%m-%d")
            state = {}
            if BIRTHDAY_STATE_PATH.exists():
                state = json.loads(
                    BIRTHDAY_STATE_PATH.read_text(encoding="utf-8")
                )
            if now.hour >= 20 and state.get("last_date") != today:
                await _birthday_check(today)
            target = now.replace(hour=20, minute=0, second=0, microsecond=0)
            if now >= target:
                target += _dt.timedelta(days=1)
            await asyncio.sleep((target - now).total_seconds())
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Birthday loop error")
            await asyncio.sleep(300)


# ------------------------------------------------- winter birthday role
# Limited-time role for Winter's 2027-01-01 birthday week: claimable
# 2026-12-25 00:00 HKT .. 2027-01-02 00:00 HKT via /birthdayrole, then
# removed from everyone once (state file makes the cleanup restart-safe
# and records claimants, so removal works even without the privileged
# members intent).
import datetime as _dt

HKT = _dt.timezone(_dt.timedelta(hours=8))
WINTER_BDAY_ROLE_NAME = "❄️ Winter 生日周"
WINTER_BDAY_OPEN = _dt.datetime(2026, 12, 25, 0, 0, tzinfo=HKT)
WINTER_BDAY_CLOSE = _dt.datetime(2027, 1, 2, 0, 0, tzinfo=HKT)
WINTER_BDAY_STATE_PATH = BASE_DIR / ".winter_birthday_role_state.json"

WINTER_BDAY_TEXT_BEFORE = (
    "❄️ 还没到时间哦～ Winter 生日周身份组 12 月 25 日开放领取，"
    "1 月 1 日是 Winter 的生日，到时候来领，陪她一起过生日周 💙"
)
WINTER_BDAY_TEXT_AFTER = (
    "❄️ 生日周结束啦，身份组已经收回啦，谢谢你陪 Winter 过生日 💙"
)
WINTER_BDAY_TEXT_CLAIMED = (
    "❄️ 领好啦！你现在是「Winter 生日周」的一员啦，"
    "名字变天蓝色了没？生日过完（1 月 2 日）会自动收回，"
    "就当是今年生日周的纪念 💙"
)
WINTER_BDAY_TEXT_ALREADY = "❄️ 已经领过啦，你身上就有「Winter 生日周」哦 💙"
WINTER_BDAY_TEXT_NOT_READY = "❄️ 身份组还没准备好，稍后再来试试哦"
WINTER_BDAY_TEXT_RETRY = "❄️ 刚才没领上，再试一次哦"


def winter_bday_now() -> _dt.datetime:
    return _dt.datetime.now(HKT)


def winter_bday_phase(now: _dt.datetime) -> str:
    """Claim window phase for a moment: before / open / after."""
    if now < WINTER_BDAY_OPEN:
        return "before"
    if now < WINTER_BDAY_CLOSE:
        return "open"
    return "after"


def _winter_bday_load_state(state_path=None) -> dict:
    path = Path(state_path) if state_path else WINTER_BDAY_STATE_PATH
    if path.exists():
        try:
            return json.loads(path.read_text(encoding="utf-8"))
        except Exception:
            logger.exception("Winter birthday role state unreadable")
    return {}


def _winter_bday_save_state(state: dict, state_path=None) -> None:
    path = Path(state_path) if state_path else WINTER_BDAY_STATE_PATH
    path.write_text(json.dumps(state, ensure_ascii=False), encoding="utf-8")


def _winter_bday_role(guild):
    """Resolve the birthday role by configured id, else by name."""
    role_id = CONFIG.get("winter_birthday_role_id")
    if role_id:
        role = guild.get_role(int(role_id))
        if role is not None:
            return role
    for role in getattr(guild, "roles", []) or []:
        if getattr(role, "name", None) == WINTER_BDAY_ROLE_NAME:
            return role
    return None


def _member_has_role(member, role) -> bool:
    return any(getattr(r, "id", None) == role.id for r in member.roles)


async def winter_bday_claim(member, now=None, state_path=None) -> str:
    """Claim/remove logic behind /birthdayrole; returns the reply text."""
    now = now or winter_bday_now()
    phase = winter_bday_phase(now)
    if phase == "before":
        return WINTER_BDAY_TEXT_BEFORE
    role = _winter_bday_role(member.guild)
    if phase == "after":
        if role is not None and _member_has_role(member, role):
            try:
                await member.remove_roles(role, reason="Winter 生日周结束回收")
            except Exception:
                logger.exception("Winter birthday role late remove failed")
        return WINTER_BDAY_TEXT_AFTER
    if role is None:
        logger.warning("Winter birthday role missing in guild")
        return WINTER_BDAY_TEXT_NOT_READY
    if _member_has_role(member, role):
        return WINTER_BDAY_TEXT_ALREADY
    try:
        await member.add_roles(role, reason="Winter 生日周领取")
    except Exception:
        logger.exception("Winter birthday role add failed")
        return WINTER_BDAY_TEXT_RETRY
    state = _winter_bday_load_state(state_path)
    claimed = set(state.get("claimed_user_ids", []))
    claimed.add(str(member.id))
    state["claimed_user_ids"] = sorted(claimed)
    _winter_bday_save_state(state, state_path)
    logger.info("Winter birthday role claimed by %s", member.id)
    return WINTER_BDAY_TEXT_CLAIMED


async def winter_bday_cleanup(guild, now=None, state_path=None) -> dict:
    """Remove the birthday role from everyone, once, after the window.

    Targets = recorded claimants merged with a full member scan when the
    scan is available, so untracked holders are caught too. Members who
    left the server count as done. Failures keep cleaned_up unset so the
    hourly loop retries; success persists cleaned_up so restarts do not
    repeat the sweep.
    """
    now = now or winter_bday_now()
    state = _winter_bday_load_state(state_path)
    if state.get("cleaned_up"):
        return {"removed": 0, "failed": [], "done": True}
    role = _winter_bday_role(guild)
    if role is None:
        state["cleaned_up"] = True
        state["cleaned_at"] = now.isoformat()
        state["cleanup_note"] = "role missing"
        _winter_bday_save_state(state, state_path)
        return {"removed": 0, "failed": [], "done": True}
    holders: dict[int, object] = {}
    fetch_members = getattr(guild, "fetch_members", None)
    if fetch_members is not None:
        try:
            async for m in fetch_members(limit=None):
                if _member_has_role(m, role):
                    holders[int(m.id)] = m
        except Exception:
            logger.warning(
                "Winter birthday cleanup member scan unavailable; "
                "falling back to recorded claimants"
            )
    target_ids = {int(u) for u in state.get("claimed_user_ids", [])}
    target_ids |= set(holders)
    removed = 0
    failed: list[int] = []
    for uid in sorted(target_ids):
        member = holders.get(uid)
        if member is None:
            member = guild.get_member(uid)
        if member is None:
            try:
                member = await guild.fetch_member(uid)
            except discord.NotFound:
                continue  # left the server; nothing to remove
            except Exception:
                failed.append(uid)
                continue
        if not _member_has_role(member, role):
            continue
        try:
            await member.remove_roles(role, reason="Winter 生日周结束回收")
            removed += 1
        except Exception:
            logger.exception("Winter birthday role remove failed for %s", uid)
            failed.append(uid)
    state["last_cleanup_attempt"] = now.isoformat()
    state["removed_total"] = int(state.get("removed_total", 0)) + removed
    if not failed:
        state["cleaned_up"] = True
        state["cleaned_at"] = now.isoformat()
    _winter_bday_save_state(state, state_path)
    logger.info(
        "Winter birthday role cleanup: removed=%d failed=%s done=%s",
        removed,
        failed,
        not failed,
    )
    return {"removed": removed, "failed": failed, "done": not failed}


async def _keep_video_threads_alive() -> None:
    """Unarchive the long-lived video topic threads if they archived."""
    for key in ("video_fancam_thread_id", "video_sub_thread_id"):
        tid = CONFIG.get(key)
        if not tid:
            continue
        try:
            channel = bot.get_channel(int(tid))
            if channel is None:
                channel = await bot.fetch_channel(int(tid))
            if isinstance(channel, discord.Thread) and channel.archived:
                await channel.edit(archived=False)
                logger.info("Video topic thread unarchived: %s", tid)
        except Exception:
            logger.exception("Video thread keep-alive failed: %s", tid)


async def winter_birthday_role_loop() -> None:
    """Hourly: keep video topic threads alive; after 2027-01-02 remove
    the Winter birthday role from everyone (once, restart-safe)."""
    while True:
        try:
            await _keep_video_threads_alive()
            now = winter_bday_now()
            if now >= WINTER_BDAY_CLOSE:
                state = _winter_bday_load_state()
                if not state.get("cleaned_up"):
                    guild = bot.get_guild(GUILD_ID)
                    if guild is not None:
                        await winter_bday_cleanup(guild, now)
            await asyncio.sleep(3600)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Winter birthday role loop error")
            await asyncio.sleep(300)


# ------------------------------------------------- sub / booster / vote
SUB_WATCH_STATE_PATH = BASE_DIR / ".sub_watch_state.json"
SUB_PING_COOLDOWN = 3600  # at most one 中字 ping per hour


def sub_ping_due(last_msg_id: int, newest_id: int, author_is_bot: bool,
                 last_ping_ts: float, now: float) -> bool:
    """True when a fresh non-bot message in the 中字楼 deserves a ping."""
    if author_is_bot or newest_id <= last_msg_id:
        return False
    return now - last_ping_ts >= SUB_PING_COOLDOWN


def _load_sub_state() -> dict:
    try:
        return json.loads(SUB_WATCH_STATE_PATH.read_text())
    except Exception:
        return {}


def _save_sub_state(state: dict) -> None:
    try:
        SUB_WATCH_STATE_PATH.write_text(json.dumps(state))
    except Exception:
        logger.exception("Sub watch state save failed")


async def sub_watch_loop() -> None:
    """Ping 🔤 中字提醒 when the 中字楼 thread gets fresh content."""
    while True:
        try:
            thread_id = CONFIG.get("video_sub_thread_id")
            role_id = CONFIG.get("sub_role_id")
            if thread_id and role_id:
                thread = bot.get_channel(int(thread_id))
                if thread is None:
                    thread = await bot.fetch_channel(int(thread_id))
                state = _load_sub_state()
                last_id = int(state.get("last_msg_id") or 0)
                last_ping = float(state.get("last_ping_ts") or 0)
                newest = None
                async for m in thread.history(limit=5):
                    newest = m
                    break
                if newest is not None:
                    is_bot = bot.user is not None and newest.author.id == bot.user.id
                    if last_id == 0:
                        # First run: baseline only, never ping history.
                        state["last_msg_id"] = newest.id
                        _save_sub_state(state)
                    elif sub_ping_due(last_id, newest.id, is_bot, last_ping, time.time()):
                        await thread.send(
                            with_role_mentions(
                                "🔤 中字楼有新内容啦，点进来看看 👆", "sub"
                            ),
                            allowed_mentions=mention_allowed("sub"),
                        )
                        state["last_msg_id"] = newest.id
                        state["last_ping_ts"] = time.time()
                        _save_sub_state(state)
                    elif newest.id > last_id:
                        state["last_msg_id"] = newest.id
                        _save_sub_state(state)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Sub watch loop error")
        await asyncio.sleep(300)


async def booster_sync_loop() -> None:
    """Keep 💎 助力者 on current boosters (search sweep, 6h cadence)."""
    await asyncio.sleep(120)
    while True:
        try:
            role_id = CONFIG.get("booster_role_id")
            guild = bot.get_guild(GUILD_ID) or (bot.guilds[0] if bot.guilds else None)
            if role_id and guild is not None:
                found: dict[int, dict] = {}
                for q in "abcdefghijklmnopqrstuvwxyz0123456789":
                    route = discord.http.Route(
                        "GET", "/guilds/{guild_id}/members/search",
                        guild_id=guild.id,
                    )
                    data = await bot.http.request(
                        route, params={"query": q, "limit": 20}
                    )
                    for m in data or []:
                        found[int(m["user"]["id"])] = m
                role_id = int(role_id)
                for uid, m in found.items():
                    has_role = str(role_id) in (m.get("roles") or [])
                    boosting = bool(m.get("premium_since"))
                    if boosting and not has_role:
                        await guild.get_member(uid).add_roles(
                            discord.Object(id=role_id), reason="助力者色组"
                        ) if guild.get_member(uid) else await (
                            await guild.fetch_member(uid)
                        ).add_roles(discord.Object(id=role_id), reason="助力者色组")
                    elif has_role and not boosting:
                        member = guild.get_member(uid) or await guild.fetch_member(uid)
                        await member.remove_roles(
                            discord.Object(id=role_id), reason="助力结束"
                        )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Booster sync loop error")
        await asyncio.sleep(21600)


_VOTE_LINES = {
    0: "周一：Mnet Plus 预投票开投，本周先投起来",
    1: "周二：Idol Champ 心心攒起来，Show Champion 投票别落下",
    2: "周三：Mubeat 心心检查一下，Music Bank 投票窗口",
    3: "周四：M Countdown 直播投票日，晚上记得投",
    4: "周五：Music Bank 直播投票 + 刷一轮音源",
    5: "周六：Show! Music Core 投票，顺手把心心补满",
    6: "周日：Inkigayo 投票日，投票截图发投票区晒一下",
}


def vote_reminder_text(weekday: int) -> str:
    """Daily 19:30 打投 reminder body (weekday: Mon=0)."""
    line = _VOTE_LINES.get(weekday, _VOTE_LINES[0])
    return (
        "📈 **今日打投提醒**\n"
        f"{line}\n"
        "完整清单看本频道置顶，投完的来 🗳️・投票区 晒截图打气 💪"
    )


async def vote_reminder_loop() -> None:
    """Post the daily 打投 reminder at 19:30 HKT in 打榜指南."""
    import datetime as _dt

    while True:
        try:
            now = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8)))
            target = now.replace(hour=19, minute=30, second=0, microsecond=0)
            if target <= now:
                target += _dt.timedelta(days=1)
            await asyncio.sleep((target - now).total_seconds())
            ch_id = CONFIG.get("vote_guide_channel_id")
            channel = bot.get_channel(int(ch_id)) if ch_id else None
            if channel is not None and not await _already_posted_today(
                channel, "📈 **今日打投提醒**"
            ):
                now = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8)))
                _vmsg = await channel.send(
                    with_role_mentions(vote_reminder_text(now.weekday()), "poll"),
                    allowed_mentions=mention_allowed("poll"),
                )
                _task_target_set("vote_msg", _vmsg.id)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Vote reminder loop error")
            await asyncio.sleep(300)


# Daily task targets (message ids that task reactions must land on).
TASK_TARGETS_PATH = BASE_DIR / ".gacha_task_targets.json"


def _task_targets_load() -> dict:
    try:
        return json.loads(TASK_TARGETS_PATH.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _task_target_set(key: str, message_id: int) -> None:
    import datetime as _dt

    data = _task_targets_load()
    data[key] = int(message_id)
    data["date"] = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8))).strftime("%Y-%m-%d")
    try:
        TASK_TARGETS_PATH.write_text(json.dumps(data), encoding="utf-8")
    except Exception:
        logger.exception("Task target save failed")


def _task_target_get(key: str) -> int | None:
    import datetime as _dt

    data = _task_targets_load()
    today = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8))).strftime("%Y-%m-%d")
    if key != "poll_msg" and data.get("date") != today:
        return None
    value = data.get(key)
    return int(value) if value else None


async def _find_today_message_id(channel, needle: str) -> int | None:
    """Today's bot message containing needle (for task-target backfill)."""
    import datetime as _dt

    try:
        today = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8))).date()
        async for m in channel.history(limit=80):
            if m.author.id not in (bot.user.id, NAEVIS_ID):
                continue
            created = m.created_at.astimezone(
                _dt.timezone(_dt.timedelta(hours=8))
            ).date()
            if created != today:
                continue
            if needle in (m.content or ""):
                return m.id
            poll = getattr(m, "poll", None)
            if poll is not None:
                return m.id
    except Exception:
        logger.exception("Task target backfill scan failed")
    return None


async def _backfill_task_targets() -> None:
    """On startup, rediscover today's QOTD / vote-reminder / poll ids."""
    try:
        qid = CONFIG.get("qotd_channel_id")
        if qid and (ch := bot.get_channel(int(qid))) is not None:
            mid = await _find_today_message_id(ch, "🎲 **每日一问** 🎲")
            if mid:
                _task_target_set("qotd_msg", mid)
        vid = CONFIG.get("vote_guide_channel_id")
        if vid and (ch := bot.get_channel(int(vid))) is not None:
            mid = await _find_today_message_id(ch, "📈 **今日打投提醒**")
            if mid:
                _task_target_set("vote_msg", mid)
        pid = CONFIG.get("poll_channel_id")
        if pid and (ch := bot.get_channel(int(pid))) is not None:
            # The weekly poll runs 7 days; find the latest poll message
            # regardless of date (it is not reposted daily).
            try:
                async for m in ch.history(limit=50):
                    if m.author.id in (bot.user.id, NAEVIS_ID) and getattr(m, "poll", None) is not None:
                        _task_target_set("poll_msg", m.id)
                        break
            except Exception:
                logger.exception("Poll target backfill failed")
    except Exception:
        logger.exception("Task target backfill failed")


_REACTION_ROLE_CLAIMS = (
    # (config msg key, config role key, emoji, reason)
    ("era_role_msg_id", "era_role_id", "💜", "时代限定组"),
    ("sub_role_msg_id", "sub_role_id", "🔤", "中字提醒组"),
)


async def on_raw_reaction_add(payload: discord.RawReactionActionEvent) -> None:
    """Reaction role claims first, then gacha task reactions.

    Order matters: role claims (era 💜 / sub 🔤 pins) are handled
    before task grants, and the ❤️ claim watch listens separately
    via wait_for, so task handling never swallows a claim click.
    Task failures are isolated and never affect role claims.
    """
    if payload.member is None:
        return
    for msg_key, role_key, emoji, label in _REACTION_ROLE_CLAIMS:
        msg_id = CONFIG.get(msg_key)
        if not msg_id or payload.message_id != int(msg_id):
            continue
        if str(payload.emoji) != emoji:
            return
        role = payload.member.guild.get_role(int(CONFIG[role_key]))
        if role is not None and role not in payload.member.roles:
            try:
                await payload.member.add_roles(role, reason=f"{label}自选")
            except Exception:
                logger.exception("%s add failed", label)
        return
    try:
        await _gacha_task_reaction(payload)
    except Exception:
        logger.exception("Gacha task reaction failed")


def _gacha_grant_task(uid: int, source: str) -> int:
    with _gacha_lock:
        state = _gacha_load_state()
        granted = gacha_grant_bonus(state, str(uid), _gacha_today(), source)
        if granted:
            _gacha_save_state(state)
    return granted


async def _gacha_task_reaction(payload: discord.RawReactionActionEvent) -> None:
    """Daily task grants from reactions (QOTD / vote ✅ / ⭐ give).

    QOTD and vote-confirm are participation proxies: naevis has no
    MESSAGE_CONTENT intent, so answers and off-platform votes cannot
    be verified — reacting to today's designated message is the
    agreed signal, capped at 1/day each.
    """
    member = payload.member
    if member is None or member.bot:
        return
    emoji = str(payload.emoji)
    if payload.message_id == _task_target_get("qotd_msg"):
        _gacha_grant_task(payload.user_id, "qotd_react")
        return
    if emoji == "✅" and payload.message_id == _task_target_get("vote_msg"):
        _gacha_grant_task(payload.user_id, "vote_confirm")
        return
    if emoji != "⭐":
        return
    # ⭐ give-star: not own/bot messages, not in gacha or starboard channels.
    gacha_channels = {
        int(CONFIG[k]) for k in ("gacha_channel_id", "game_channel_id") if CONFIG.get(k)
    }
    if payload.channel_id in gacha_channels:
        return
    starboard_id = CONFIG.get("starboard_channel_id")
    if starboard_id and payload.channel_id == int(starboard_id):
        return
    channel = bot.get_channel(payload.channel_id)
    if channel is None:
        return
    try:
        message = await channel.fetch_message(payload.message_id)
    except Exception:
        return
    if message.author.bot or message.author.id == payload.user_id:
        return
    _gacha_grant_task(payload.user_id, "star_give")


async def on_raw_poll_vote_add(payload: discord.RawPollVoteActionEvent) -> None:
    """Weekly poll participation grants one task roll per poll."""
    try:
        if payload.message_id != _task_target_get("poll_msg"):
            return
        guild = bot.get_guild(payload.guild_id) if payload.guild_id else None
        member = guild.get_member(payload.user_id) if guild else None
        if member is not None and member.bot:
            return
        with _gacha_lock:
            state = _gacha_load_state()
            user = _gacha_user(state, str(payload.user_id), _gacha_today())
            claimed = user.setdefault("poll_claims", [])
            if str(payload.message_id) in claimed:
                return
            claimed.append(str(payload.message_id))
            granted = gacha_grant_bonus(
                state, str(payload.user_id), _gacha_today(), "poll_vote"
            )
            _gacha_save_state(state)
        _ = granted
    except Exception:
        logger.exception("Gacha poll-vote task failed")


async def on_raw_reaction_remove(
    payload: discord.RawReactionActionEvent,
) -> None:
    if payload.guild_id is None:
        return
    for msg_key, role_key, emoji, label in _REACTION_ROLE_CLAIMS:
        msg_id = CONFIG.get(msg_key)
        if not msg_id or payload.message_id != int(msg_id):
            continue
        if str(payload.emoji) != emoji:
            return
        guild = bot.get_guild(payload.guild_id)
        if guild is None:
            return
        member = guild.get_member(payload.user_id)
        if member is None:
            try:
                member = await guild.fetch_member(payload.user_id)
            except Exception:
                return
        role = guild.get_role(int(CONFIG[role_key]))
        if role is not None and role in member.roles:
            try:
                await member.remove_roles(role, reason=f"{label}取消")
            except Exception:
                logger.exception("%s remove failed", label)
        return


# ---------------------------------------------------------------- gacha
# aespa gacha: /roll draws a card, ❤️ within 30s collects it.
# State lives in gacha/state.json; card faces in gacha/cards/.
GACHA_DIR = BASE_DIR / "gacha"
GACHA_POOL_PATH = GACHA_DIR / "pool.json"
GACHA_STATE_PATH = GACHA_DIR / "state.json"
GACHA_RATES = (("SSR", 0.03), ("SR", 0.12), ("R", 0.35), ("N", 0.50))
GACHA_DAILY_LIMIT = 10
GACHA_PITY_LIMIT = 30  # 30th draw without SR+ is guaranteed SR+
GACHA_CLAIM_SECONDS = 30
GACHA_COLORS = {"SSR": 0xFFC400, "SR": 0xBA68FF, "R": 0x54A0FF, "N": 0x96969E}
_gacha_lock = threading.Lock()
_gacha_pending: dict[int, tuple[int, str]] = {}  # message_id -> (user_id, card_id)


def _gacha_load_pool() -> list[dict]:
    try:
        return json.loads(GACHA_POOL_PATH.read_text(encoding="utf-8"))
    except Exception:
        logger.exception("Gacha pool load failed")
        return []


_gacha_pool = _gacha_load_pool()


def _gacha_today() -> str:
    import datetime as _dt

    return _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8))).strftime("%Y-%m-%d")


def _gacha_load_state() -> dict:
    try:
        if GACHA_STATE_PATH.exists():
            return json.loads(GACHA_STATE_PATH.read_text(encoding="utf-8"))
    except Exception:
        logger.exception("Gacha state load failed; starting fresh")
    return {}


def _gacha_save_state(state: dict) -> None:
    tmp = GACHA_STATE_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(GACHA_STATE_PATH)


def _gacha_user(state: dict, uid: str, today: str) -> dict:
    user = state.setdefault(
        uid, {"collection": {}, "date": today, "rolls_today": 0, "pity": 0}
    )
    # Phase-8 fields; setdefault keeps pre-phase-8 state compatible.
    user.setdefault("wishlist", [])
    user.setdefault("last_checkin", "")
    user.setdefault("streak", 0)
    user.setdefault("bonus_today", 0)
    # Phase-9 fields; same setdefault pattern.
    user.setdefault("quiz_points", 0)
    user.setdefault("quiz_today", 0)
    # Batch-2 fields; same setdefault pattern keeps old state compatible.
    user.setdefault("task_claims", {})
    user.setdefault("special_tickets", 0)
    user.setdefault("badges", [])
    user.setdefault("poll_claims", [])
    if user.get("date") != today:
        user["date"] = today
        user["rolls_today"] = 0
        user["bonus_today"] = 0
        user["quiz_today"] = 0
        user["task_claims"] = {}
    return user


def _gacha_daily_limit(user: dict) -> int:
    """Base daily rolls plus today's granted bonus rolls."""
    return GACHA_DAILY_LIMIT + int(user.get("bonus_today", 0))


# --- batch-2 (2026-12-11): tasks, album sets, special packs ---
GACHA_SETS_PATH = GACHA_DIR / "sets.json"
GACHA_TASK_CAPS = {
    "quiz_correct": 3,
    "qotd_react": 1,
    "poll_vote": 1,
    "star_give": 1,
    "vote_confirm": 1,
}
GACHA_TASK_TOTAL_CAP = 5
GACHA_TASK_LABELS = {
    "quiz_correct": "答对问答",
    "qotd_react": "每日一问点反应",
    "poll_vote": "参与本周投票",
    "star_give": "给消息点 ⭐",
    "vote_confirm": "打投提醒点 ✅",
}
GACHA_SPECIAL_SSR_RATE = 0.30  # special pack: SR 70% / SSR 30%, SR+ guaranteed
GACHA_SET_COMPLETE_BONUS = 2


def _gacha_load_sets() -> list[dict]:
    try:
        return json.loads(GACHA_SETS_PATH.read_text(encoding="utf-8"))
    except Exception:
        return []


_gacha_sets = _gacha_load_sets()


def gacha_task_total(user: dict) -> int:
    claims = user.get("task_claims", {})
    return sum(int(claims.get(k, 0)) for k in GACHA_TASK_CAPS)


def gacha_grant_bonus(
    state: dict,
    uid: str,
    today: str,
    source: str,
    amount: int = 1,
    *,
    counts_toward_total: bool = True,
) -> int:
    """Grant daily bonus rolls from one source; returns rolls granted.

    Task sources are capped per source (GACHA_TASK_CAPS) and by the
    daily task total cap; check-in and set-complete bonuses pass
    counts_toward_total=False and keep their own once-only guards.
    All grants accumulate into bonus_today (never assign), so grant
    order can no longer erase earlier rewards.
    """
    user = _gacha_user(state, uid, today)
    claims = user.setdefault("task_claims", {})
    granted = amount
    if source in GACHA_TASK_CAPS:
        granted = min(granted, GACHA_TASK_CAPS[source] - int(claims.get(source, 0)))
    if counts_toward_total:
        granted = min(granted, GACHA_TASK_TOTAL_CAP - gacha_task_total(user))
    granted = max(0, granted)
    if granted:
        claims[source] = int(claims.get(source, 0)) + granted
        user["bonus_today"] = int(user.get("bonus_today", 0)) + granted
    return granted


def gacha_set_progress(collection: dict, sets: list[dict]) -> list[tuple[dict, int, int]]:
    """(set, owned_kinds, total_kinds) for each active set."""
    rows = []
    for st in sets:
        if not st.get("active", True):
            continue
        ids = st.get("card_ids", [])
        owned = sum(1 for cid in ids if int(collection.get(cid, 0)) > 0)
        rows.append((st, owned, len(ids)))
    return rows


def gacha_check_set_complete(state: dict, uid: str, today: str) -> list[dict]:
    """Award badges (+bonus rolls) for newly completed sets.

    A badge, once earned, is kept even if a set card is traded away,
    and the +2 bonus is paid only on first completion. Returns the
    newly completed set dicts.
    """
    user = _gacha_user(state, uid, today)
    collection = user.get("collection", {})
    badges = user.setdefault("badges", [])
    newly = []
    for st, owned, total in gacha_set_progress(collection, _gacha_sets):
        if total and owned == total and st["set_id"] not in badges:
            badges.append(st["set_id"])
            gacha_grant_bonus(
                state, uid, today, "set_complete",
                amount=GACHA_SET_COMPLETE_BONUS, counts_toward_total=False,
            )
            newly.append(st)
    return newly


def gacha_special_pool(pool: list[dict], now=None) -> list[dict]:
    """Special-pack pool: special cards inside their limited window."""
    return [c for c in gacha_active_pool(pool, now) if c.get("special")]


def gacha_special_draw(pool: list[dict], rng: random.Random, now=None) -> dict | None:
    """Draw from the special pool; SR+ guaranteed, main pity untouched."""
    special = gacha_special_pool(pool, now)
    if not special:
        return None
    rarity = "SSR" if rng.random() < GACHA_SPECIAL_SSR_RATE else "SR"
    candidates = [c for c in special if c["rarity"] == rarity] or special
    return rng.choice(candidates)


def gacha_apply_pack(
    state: dict, uid: str, today: str, rng: random.Random
) -> tuple[dict | None, str]:
    """Open one special pack. Returns (card, error).

    Errors: "no_ticket" / "empty_pool" (ticket kept). On success the
    ticket is spent and the card goes straight into the collection.
    """
    user = _gacha_user(state, uid, today)
    if int(user.get("special_tickets", 0)) < 1:
        return None, "no_ticket"
    card = gacha_special_draw(_gacha_pool, rng)
    if card is None:
        return None, "empty_pool"
    user["special_tickets"] = int(user["special_tickets"]) - 1
    collection = user.setdefault("collection", {})
    collection[card["id"]] = int(collection.get(card["id"], 0)) + 1
    return card, ""


def gacha_task_progress_text(user: dict) -> str:
    claims = user.get("task_claims", {})
    parts = [
        f"{GACHA_TASK_LABELS[k]} {int(claims.get(k, 0))}/{cap}"
        for k, cap in GACHA_TASK_CAPS.items()
    ]
    return f"今日任务奖励 {gacha_task_total(user)}/{GACHA_TASK_TOTAL_CAP} 抽（" + " · ".join(parts) + "）"


def gacha_sets_text(collection: dict, badges: list) -> str:
    lines = ["💿 **专辑套组**（集齐一套得徽章 +2 抽）"]
    for st, owned, total in gacha_set_progress(collection, _gacha_sets):
        mark = "🏅" if st["set_id"] in badges else "▫️"
        lines.append(f"{mark} {st['album']}：{owned}/{total}")
    if badges:
        names = {st["set_id"]: st["album"] for st in _gacha_sets}
        lines.append("已获徽章：" + "、".join(names.get(b, b) for b in badges))
    return "\n".join(lines)


GACHA_UP_MEMBERS = ("Karina", "Giselle", "Winter", "Ningning")


def gacha_up_member(now=None) -> str:
    """Weekly UP member by ISO week (HKT); rotates Monday 00:00."""
    import datetime as _dt

    if now is None:
        now = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8)))
    week = now.isocalendar()[1]
    return GACHA_UP_MEMBERS[(week - 1) % len(GACHA_UP_MEMBERS)]


def gacha_pick_card(candidates, rarity, up_member, rng):
    """Pick within a rarity; UP member's SSR/SR cards weigh double."""
    if up_member and rarity in ("SSR", "SR"):
        weights = [2.0 if c["member"] == up_member else 1.0 for c in candidates]
        return rng.choices(candidates, weights=weights, k=1)[0]
    return rng.choice(candidates)


GACHA_UP_STATE_PATH = BASE_DIR / ".gacha_up_state.json"


def gacha_up_text(member: str) -> str:
    """Weekly UP announcement text (pings 抽卡玩家)."""
    return with_role_mentions(
        f"✨ **本周 UP：{member}** ✨\n"
        f"{member} 的 SSR/SR 卡概率翻倍，/roll 抽起来，"
        "抽到记得 30 秒内点 ❤️ 收藏！",
        "gacha",
    )


def next_gacha_up_time(now):
    """Next Monday 00:05 HKT strictly after now."""
    import datetime as _dt

    target = now.replace(hour=0, minute=5, second=0, microsecond=0)
    target += _dt.timedelta(days=(0 - now.weekday()) % 7)
    if target <= now:
        target += _dt.timedelta(days=7)
    return target


async def gacha_up_loop() -> None:
    """Monday 00:05 HKT: announce the week's UP member to 抽卡玩家."""
    import datetime as _dt

    while True:
        try:
            now = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8)))
            await asyncio.sleep((next_gacha_up_time(now) - now).total_seconds())
            now = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8)))
            week_key = f"{now.isocalendar()[0]}-W{now.isocalendar()[1]:02d}"
            state = {}
            if GACHA_UP_STATE_PATH.exists():
                state = json.loads(GACHA_UP_STATE_PATH.read_text(encoding="utf-8"))
            if state.get("week") == week_key:
                continue
            channel_id = CONFIG.get("gacha_channel_id")
            channel = bot.get_channel(int(channel_id)) if channel_id else None
            if channel is None:
                continue
            member = gacha_up_member(now)
            if not await _already_posted_today(channel, "本周 UP"):
                await channel.send(
                    gacha_up_text(member),
                    allowed_mentions=mention_allowed("gacha"),
                )
                logger.info("Gacha UP posted: %s (%s)", member, week_key)
            GACHA_UP_STATE_PATH.write_text(
                json.dumps({"week": week_key}), encoding="utf-8"
            )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Gacha UP loop error")
            await asyncio.sleep(300)


def gacha_draw_card(
    pool: list[dict], pity: int, rng: random.Random, up_member: str | None = None
) -> tuple[dict, int]:
    """Draw one card. Returns (card, new_pity).

    pity counts consecutive draws without SR or better; when the next
    draw would be the GACHA_PITY_LIMIT-th without SR+, it is forced
    to SR+ (SSR keeps its relative share of the SR+ band).
    """
    if pity + 1 >= GACHA_PITY_LIMIT:
        ssr_share = 0.03 / 0.15
        rarity = "SSR" if rng.random() < ssr_share else "SR"
    else:
        r = rng.random()
        acc = 0.0
        rarity = "N"
        for name, rate in GACHA_RATES:
            acc += rate
            if r < acc:
                rarity = name
                break
    candidates = [c for c in pool if c["rarity"] == rarity] or pool
    card = gacha_pick_card(candidates, rarity, up_member, rng)
    new_pity = 0 if rarity in ("SR", "SSR") else pity + 1
    return card, new_pity


def gacha_active_pool(pool: list[dict], now=None) -> list[dict]:
    """Pool filtered by limited-card windows (HKT). Cards without a
    'limited' window are always active."""
    import datetime as _dt

    if now is None:
        now = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8)))
    active = []
    for c in pool:
        lim = c.get("limited")
        if lim:
            start = _dt.datetime.fromisoformat(lim["start"])
            end = _dt.datetime.fromisoformat(lim["end"])
            if not (start <= now < end):
                continue
        active.append(c)
    return active


def gacha_apply_roll(
    state: dict, uid: str, today: str, rng: random.Random
) -> tuple[dict | None, str]:
    """Consume one daily roll. Returns (card, error). Mutates state."""
    user = _gacha_user(state, uid, today)
    if user["rolls_today"] >= _gacha_daily_limit(user):
        return None, "daily_limit"
    card, user["pity"] = gacha_draw_card(
        gacha_active_pool(_gacha_pool), int(user["pity"]), rng, gacha_up_member()
    )
    user["rolls_today"] += 1
    return card, ""


def gacha_apply_claim(state: dict, uid: str, today: str, card_id: str) -> int:
    """Add a card to the collection. Returns the new count of that card."""
    user = _gacha_user(state, uid, today)
    collection = user.setdefault("collection", {})
    collection[card_id] = int(collection.get(card_id, 0)) + 1
    return collection[card_id]


def gacha_status(state: dict, uid: str, today: str) -> tuple[int, int, dict]:
    """Returns (rolls_left_today, pity, collection)."""
    user = _gacha_user(state, uid, today)
    left = max(0, _gacha_daily_limit(user) - int(user["rolls_today"]))
    return left, int(user["pity"]), dict(user.get("collection", {}))


# --- batch-1 (2026-12-11) display helpers: NEW marks, progress, pity ---
GACHA_CARD_BACK_PATH = GACHA_DIR / "card_back.png"
GACHA_FLIP_TIMEOUT = 120  # seconds to flip before the card auto-reveals


def gacha_pity_left(pity: int) -> int:
    """Draws until the guaranteed SR+ draw (1 = next draw is guaranteed)."""
    return max(1, GACHA_PITY_LIMIT - int(pity))


def gacha_rates_text() -> str:
    """Public odds line built from GACHA_RATES (single source of truth)."""
    return " · ".join(f"{name} {rate:.0%}" for name, rate in GACHA_RATES)


def gacha_collection_kinds(collection: dict, pool: list[dict]) -> int:
    """Distinct pool cards owned at least once."""
    ids = {c["id"] for c in pool}
    return sum(1 for cid, n in collection.items() if cid in ids and int(n) > 0)


def gacha_reveal_info(collection: dict, card: dict, pool: list[dict]) -> dict:
    """NEW/dupe judgement + dex progress for a freshly drawn card.

    kinds counts the collection before claiming this card; kinds_after
    is the progress once the roller claims it.
    """
    owned = int(collection.get(card["id"], 0))
    kinds = gacha_collection_kinds(collection, pool)
    is_new = owned == 0
    return {
        "is_new": is_new,
        "owned": owned,
        "kinds": kinds,
        "kinds_after": kinds + (1 if is_new else 0),
        "total": len(pool),
    }


def gacha_reveal_lines(
    card: dict, info: dict, *, wish_hit: bool, up_member: str, left: int, pity: int
) -> str:
    """Embed description for the flipped card."""
    stars = "★" * ({"SSR": 4, "SR": 3, "R": 2, "N": 1}[card["rarity"]])
    up_mark = (
        " ✨ 本周 UP"
        if card["member"] == up_member and card["rarity"] in ("SSR", "SR")
        else ""
    )
    lines = []
    if wish_hit:
        lines.append("💖 **心愿达成！**")
    if info["is_new"]:
        lines.append(
            f"🆕 **NEW!** 新卡！图鉴 {info['kinds_after']}/{info['total']}（收藏后）"
        )
    else:
        lines.append(
            f"已有 {info['owned']} 张 · 收藏后第 {info['owned'] + 1} 张"
            f" · 图鉴 {info['kinds']}/{info['total']}"
        )
    lines.append(f"**{card['rarity']}** {stars}{up_mark}")
    lines.append("30 秒内点 ❤️ 收藏入库！")
    lines.append(
        f"今日剩余 {left} 抽 · 距保底 SR+ 还差 {gacha_pity_left(pity)} 抽"
        f"（保底进度 {pity}/{GACHA_PITY_LIMIT}）"
    )
    return "\n".join(lines)


def gacha_gray_image_path(card: dict) -> Path:
    return GACHA_DIR / "cards_gray" / f"{card['id']}.png"


def gacha_thumb_path(card: dict, owned: bool) -> Path:
    folder = "thumbs" if owned else "thumbs_gray"
    return GACHA_DIR / folder / f"{card['id']}.png"


def gacha_album_grid(collection: dict, pool: list[dict]):
    """Dex contact sheet: owned cards in colour, locked ones grey.

    Ordered SSR→N, then member, then name. Returns a PIL Image.
    """
    from PIL import Image

    order = {"SSR": 0, "SR": 1, "R": 2, "N": 3}
    cards = sorted(pool, key=lambda c: (order[c["rarity"]], c["member"], c["name"]))
    tw, th, pad, cols = 120, 168, 6, 8
    rows = (len(cards) + cols - 1) // cols
    sheet = Image.new(
        "RGB", (cols * (tw + pad) + pad, rows * (th + pad) + pad), (24, 24, 32)
    )
    for i, card in enumerate(cards):
        owned = int(collection.get(card["id"], 0)) > 0
        path = gacha_thumb_path(card, owned)
        if not path.exists():
            continue
        thumb = Image.open(path).convert("RGB")
        x = pad + (i % cols) * (tw + pad)
        y = pad + (i // cols) * (th + pad)
        sheet.paste(thumb, (x, y))
    return sheet


def gacha_album_text(collection: dict, pool: list[dict], left: int, pity: int) -> str:
    """Album body: owned cards by rarity + locked list + progress."""
    by_id = {c["id"]: c for c in pool}
    lines: list[str] = []
    total = 0
    for rarity in ("SSR", "SR", "R", "N"):
        rows = []
        for cid, n in sorted(collection.items()):
            card = by_id.get(cid)
            if card and card["rarity"] == rarity and int(n) > 0:
                rows.append(f"{card['member']} · {card['name']} ×{n}")
                total += int(n)
        if rows:
            lines.append(f"**{rarity}**：" + "、".join(rows))
    kinds = gacha_collection_kinds(collection, pool)
    missing = [c for c in pool if int(collection.get(c["id"], 0)) == 0]
    if missing:
        names = "、".join(f"{c['member']} · {c['name']}" for c in missing)
        lines.append(f"\n🔒 **未收集**（{len(missing)} 张）：{names}")
    pct = round(kinds * 100 / max(1, len(pool)))
    lines.append(
        f"\n共 {total} 张 · 图鉴 {kinds}/{len(pool)}（{pct}%）"
        f"\n今日剩余 {left} 抽 · 距保底 SR+ 还差 {gacha_pity_left(pity)} 抽"
        f"（保底进度 {pity}/{GACHA_PITY_LIMIT}）"
    )
    return "\n".join(lines)


def gacha_find_card(pool: list[dict], query: str) -> tuple[dict | None, str]:
    """Resolve a user-typed card name. Returns (card, error)."""
    q = (query or "").strip().lower()
    if not q:
        return None, "empty"
    for c in pool:
        if c["id"].lower() == q:
            return c, ""
    exact = [
        c
        for c in pool
        if f"{c['member']} · {c['name']}".lower() == q or c["name"].lower() == q
    ]
    if len(exact) == 1:
        return exact[0], ""
    if len(exact) > 1:
        return None, "ambiguous"
    part = [c for c in pool if q in f"{c['member']} · {c['name']}".lower()]
    if len(part) == 1:
        return part[0], ""
    if len(part) > 1:
        return None, "ambiguous"
    return None, "not_found"


def gacha_apply_trade(
    state: dict,
    uid_a: str,
    card_a_id: str,
    uid_b: str,
    card_b_id: str,
    today: str,
) -> str:
    """Swap one card each between two users. Returns "" or an error code.

    Mutates state only on success; caller saves under _gacha_lock.
    """
    if uid_a == uid_b:
        return "same_user"
    if card_a_id == card_b_id:
        return "same_card"
    user_a = _gacha_user(state, uid_a, today)
    user_b = _gacha_user(state, uid_b, today)
    col_a = user_a.setdefault("collection", {})
    col_b = user_b.setdefault("collection", {})
    if int(col_a.get(card_a_id, 0)) < 1:
        return "a_missing"
    if int(col_b.get(card_b_id, 0)) < 1:
        return "b_missing"

    def _dec(col: dict, cid: str) -> None:
        n = int(col.get(cid, 0)) - 1
        if n <= 0:
            col.pop(cid, None)
        else:
            col[cid] = n

    _dec(col_a, card_a_id)
    _dec(col_b, card_b_id)
    col_a[card_b_id] = int(col_a.get(card_b_id, 0)) + 1
    col_b[card_a_id] = int(col_b.get(card_a_id, 0)) + 1
    return ""


GACHA_WISH_MAX = 3


def gacha_wish_add(state: dict, uid: str, today: str, card_id: str) -> str:
    """Add a card to the wishlist. Returns "" or an error code."""
    user = _gacha_user(state, uid, today)
    wish = user.setdefault("wishlist", [])
    if card_id in wish:
        return "already"
    if len(wish) >= GACHA_WISH_MAX:
        return "full"
    wish.append(card_id)
    return ""


def gacha_wish_remove(state: dict, uid: str, today: str, card_id: str) -> bool:
    """Remove a card from the wishlist. Returns True if it was there."""
    user = _gacha_user(state, uid, today)
    wish = user.setdefault("wishlist", [])
    if card_id in wish:
        wish.remove(card_id)
        return True
    return False


def gacha_wish_hit(state: dict, uid: str, today: str, card_id: str) -> bool:
    """True (and auto-remove) when a drawn card is on the wishlist."""
    return gacha_wish_remove(state, uid, today, card_id)


def gacha_checkin(state: dict, uid: str, today: str) -> tuple[str, int, int]:
    """Daily check-in: +1 roll today. Returns (error, streak, rolls_left)."""
    import datetime as _dt

    user = _gacha_user(state, uid, today)
    if user.get("last_checkin") == today:
        left = max(0, _gacha_daily_limit(user) - int(user["rolls_today"]))
        return "already", int(user.get("streak", 0)), left
    yesterday = (
        _dt.date.fromisoformat(today) - _dt.timedelta(days=1)
    ).isoformat()
    if user.get("last_checkin") == yesterday:
        user["streak"] = int(user.get("streak", 0)) + 1
    else:
        user["streak"] = 1
    user["last_checkin"] = today
    gacha_grant_bonus(state, uid, today, "checkin", counts_toward_total=False)
    if int(user["streak"]) % 7 == 0:
        # Every 7th consecutive day earns a special-pack ticket;
        # tickets persist and are never revoked by a broken streak.
        user["special_tickets"] = int(user.get("special_tickets", 0)) + 1
    left = max(0, _gacha_daily_limit(user) - int(user["rolls_today"]))
    return "", int(user["streak"]), left


def gacha_rank(state: dict, pool: list[dict]) -> list[tuple[str, int, int, int]]:
    """Collection leaderboard rows: (uid, kinds, pct, ssr_kinds).

    Sorted by kinds desc, then SSR kinds desc, then uid for stability.
    Only users owning at least one card are included.
    """
    by_id = {c["id"]: c for c in pool}
    rows: list[tuple[str, int, int, int]] = []
    for uid, user in state.items():
        collection = user.get("collection", {}) if isinstance(user, dict) else {}
        kinds = 0
        ssr = 0
        for cid, n in collection.items():
            card = by_id.get(cid)
            if card and int(n) > 0:
                kinds += 1
                if card["rarity"] == "SSR":
                    ssr += 1
        if kinds > 0:
            pct = round(kinds * 100 / max(1, len(pool)))
            rows.append((str(uid), kinds, pct, ssr))
    rows.sort(key=lambda r: (-r[1], -r[3], r[0]))
    return rows


# ---------------------------------------------------------------- quiz
QUIZ_PATH = BASE_DIR / "quiz.json"
QUIZ_DAILY_LIMIT = 10
QUIZ_POINTS = 10
QUIZ_SECONDS = 30
QUIZ_LETTERS = ("A", "B", "C", "D")


def _quiz_load() -> list[dict]:
    try:
        return json.loads(QUIZ_PATH.read_text(encoding="utf-8"))
    except Exception:
        logger.exception("Quiz bank load failed")
        return []


_quiz_bank = _quiz_load()


def quiz_shuffle_options(question: dict, rng) -> tuple[list[str], int]:
    """Shuffle a question's options. Returns (options, correct_index)."""
    options = list(question["options"])
    correct_text = options[int(question["answer"])]
    rng.shuffle(options)
    return options, options.index(correct_text)


def quiz_start(state: dict, uid: str, today: str) -> str:
    """Consume one daily quiz slot. Returns "" or "daily_limit"."""
    user = _gacha_user(state, uid, today)
    if int(user.get("quiz_today", 0)) >= QUIZ_DAILY_LIMIT:
        return "daily_limit"
    user["quiz_today"] = int(user.get("quiz_today", 0)) + 1
    return ""


def quiz_left(state: dict, uid: str, today: str) -> int:
    user = _gacha_user(state, uid, today)
    return max(0, QUIZ_DAILY_LIMIT - int(user.get("quiz_today", 0)))


def quiz_award(state: dict, uid: str, today: str, correct: bool) -> int:
    """Add points for a correct answer. Returns the new total.

    A correct answer also grants a task bonus roll (capped daily);
    points are awarded regardless of the roll cap.
    """
    user = _gacha_user(state, uid, today)
    if correct:
        user["quiz_points"] = int(user.get("quiz_points", 0)) + QUIZ_POINTS
        gacha_grant_bonus(state, uid, today, "quiz_correct")
    return int(user.get("quiz_points", 0))


def quiz_rank(state: dict) -> list[tuple[str, int]]:
    """Quiz leaderboard rows: (uid, points), points desc then uid."""
    rows: list[tuple[str, int]] = []
    for uid, user in state.items():
        if not isinstance(user, dict):
            continue
        points = int(user.get("quiz_points", 0))
        if points > 0:
            rows.append((str(uid), points))
    rows.sort(key=lambda r: (-r[1], r[0]))
    return rows


# ---------------------------------------------------------------- fortune
FORTUNE_MEMBERS = (
    ("Karina", "💙"),
    ("Giselle", "🌙"),
    ("Winter", "❄️"),
    ("Ningning", "🦋"),
)
FORTUNE_TEXTS = (
    "今天适合循环播放新歌，灵感会跟着旋律来",
    "抽卡运不错，试试今天的 /roll",
    "幸运色是极光紫，穿点紫色出门吧",
    "今天适合补 aespa 的舞台直拍",
    "和朋友聊聊本命，会有意外的安利成功",
    "今天的你气场全开，适合拍一组帅气的照片",
    "适合整理歌单，把冷门收录曲翻出来听",
    "今天适合学习新东西，SYNK 满格",
    "小确幸在路上，留意身边的粉色东西",
    "今天适合早睡，明天以满格状态回归",
    "适合给本命投票打榜，应援值 +1",
    "今天宜大胆尝试新风格，Whiplash 一下",
)


def fortune_for(uid: str, today: str, playlist) -> tuple[str, str, str, str]:
    """(member, emoji, song, text) — deterministic per uid + date."""
    import hashlib

    seed = int.from_bytes(
        hashlib.sha256(f"{uid}:{today}".encode("utf-8")).digest()[:8], "big"
    )
    rng = random.Random(seed)
    member, emoji = rng.choice(FORTUNE_MEMBERS)
    songs = list(playlist) if playlist else ["Black Mamba"]
    song = rng.choice(songs)
    text = rng.choice(FORTUNE_TEXTS)
    return member, emoji, song, text


def _gacha_channel_ok(interaction: discord.Interaction) -> bool:
    allowed = set()
    for key in ("gacha_channel_id", "game_channel_id"):
        cid = CONFIG.get(key)
        if cid:
            allowed.add(int(cid))
    if not allowed:
        return True
    return interaction.channel_id in allowed


async def _gacha_claim_watch(
    message: discord.Message, user_id: int, card: dict
) -> None:
    """Wait 30s for the roller to ❤️ the card; collect it if they do."""
    _gacha_pending[message.id] = (user_id, card["id"])

    def check(payload: discord.RawReactionActionEvent) -> bool:
        return (
            payload.message_id == message.id
            and payload.user_id == user_id
            and str(payload.emoji) == "❤️"
        )

    try:
        await bot.wait_for(
            "raw_reaction_add", check=check, timeout=GACHA_CLAIM_SECONDS
        )
    except asyncio.TimeoutError:
        _gacha_pending.pop(message.id, None)
        try:
            await message.edit(
                content="⏰ 30 秒过了，这张卡溜走了……下次记得点 ❤️ 收藏！"
            )
        except Exception:
            pass
        return
    _gacha_pending.pop(message.id, None)
    with _gacha_lock:
        state = _gacha_load_state()
        count = gacha_apply_claim(state, str(user_id), _gacha_today(), card["id"])
        newly = gacha_check_set_complete(state, str(user_id), _gacha_today())
        _gacha_save_state(state)
    suffix = f"（第 {count} 张）" if count > 1 else ""
    try:
        await message.edit(
            content=f"✅ 已收藏 **{card['member']} · {card['name']}**{suffix}，用 /album 查看收藏"
        )
    except Exception:
        pass
    for st in newly:
        try:
            badge = discord.File(BASE_DIR / st["badge_image"], filename="badge.png")
            await message.channel.send(
                f"🏅 <@{user_id}> 集齐 **{st['album']}** 全套！专辑徽章到手，今日 +{GACHA_SET_COMPLETE_BONUS} 抽 🎉",
                file=badge,
            )
        except Exception:
            logger.exception("Gacha: set-complete badge send failed")


async def _gacha_flip_reveal(
    message: discord.Message,
    user_id: int,
    card: dict,
    info: dict,
    *,
    wish_hit: bool,
    left: int,
    pity: int,
) -> None:
    """Flip a card-back message to the face and start the ❤️ claim window.

    The claim timer starts at the flip (not at /roll) so the 30s window
    always measures from when the card is actually visible.
    """
    embed = discord.Embed(
        title=f"{card['member']} · {card['name']}",
        description=gacha_reveal_lines(
            card,
            info,
            wish_hit=wish_hit,
            up_member=gacha_up_member(),
            left=left,
            pity=pity,
        ),
        color=GACHA_COLORS[card["rarity"]],
    )
    file = discord.File(BASE_DIR / card["image"], filename=f"{card['id']}.png")
    embed.set_image(url=f"attachment://{card['id']}.png")
    await message.edit(embed=embed, attachments=[file], view=None)
    try:
        await message.add_reaction("❤️")
    except Exception:
        logger.exception("Gacha: add_reaction failed")
    asyncio.create_task(_gacha_claim_watch(message, user_id, card))


class _GachaFlipView(discord.ui.View):
    """「翻开」 button on the card-back message; only the roller may flip.

    Auto-flips on timeout so a drawn card is never stranded face-down.
    """

    def __init__(
        self,
        user_id: int,
        card: dict,
        info: dict,
        *,
        wish_hit: bool,
        left: int,
        pity: int,
    ) -> None:
        super().__init__(timeout=GACHA_FLIP_TIMEOUT)
        self.user_id = user_id
        self.card = card
        self.info = info
        self.wish_hit = wish_hit
        self.left = left
        self.pity = pity
        self.flipped = False
        button = discord.ui.Button(
            label="翻开", emoji="🃏", style=discord.ButtonStyle.primary
        )
        button.callback = self._on_flip
        self.add_item(button)

    async def _flip(self, message: discord.Message) -> None:
        if self.flipped:
            return
        self.flipped = True
        self.stop()
        await _gacha_flip_reveal(
            message,
            self.user_id,
            self.card,
            self.info,
            wish_hit=self.wish_hit,
            left=self.left,
            pity=self.pity,
        )

    async def _on_flip(self, interaction: discord.Interaction) -> None:
        if interaction.user.id != self.user_id:
            await interaction.response.send_message(
                "这是别人的卡哦，用 /roll 抽自己的 🎰", ephemeral=True
            )
            return
        await interaction.response.defer()
        await self._flip(interaction.message)

    async def on_timeout(self) -> None:
        if self.flipped or self.message is None:
            return
        try:
            await self._flip(self.message)
        except Exception:
            logger.exception("Gacha: auto-flip failed")


async def roll_cmd(interaction: discord.Interaction) -> None:
    if not _gacha_channel_ok(interaction):
        await interaction.response.send_message(
            "🎰 抽卡请去「🎰・抽卡区」或「🎮・游戏区」哦", ephemeral=True
        )
        return
    if not _gacha_pool:
        await interaction.response.send_message(
            "卡池还没准备好，稍后再来", ephemeral=True
        )
        return
    await interaction.response.defer()
    wish_hit = False
    info: dict = {}
    active_pool = gacha_active_pool(_gacha_pool)
    with _gacha_lock:
        state = _gacha_load_state()
        card, err = gacha_apply_roll(
            state, str(interaction.user.id), _gacha_today(), random
        )
        if card is not None:
            wish_hit = gacha_wish_hit(
                state, str(interaction.user.id), _gacha_today(), card["id"]
            )
            _gacha_save_state(state)
        left, pity, collection = gacha_status(
            state, str(interaction.user.id), _gacha_today()
        )
        if card is not None:
            info = gacha_reveal_info(collection, card, active_pool)
    if card is None:
        await interaction.followup.send(
            "今天的抽数用完啦（/checkin 签到可 +1 抽），明天 0 点刷新 🎰",
            ephemeral=True,
        )
        return
    # Stage 1: card back + flip button. Stage 2 (flip) reveals the face
    # and only then starts the 30s ❤️ claim window.
    back_embed = discord.Embed(
        title="🎰 抽到一张卡！",
        description=(
            f"点「翻开」看看是什么卡 🃏\n"
            f"（{GACHA_FLIP_TIMEOUT} 秒内不翻开会自动翻开，翻开后 30 秒内点 ❤️ 收藏）\n"
            f"今日剩余 {left} 抽 · 距保底 SR+ 还差 {gacha_pity_left(pity)} 抽"
        ),
        color=0xBA68FF,
    )
    back_file = discord.File(GACHA_CARD_BACK_PATH, filename="card_back.png")
    back_embed.set_image(url="attachment://card_back.png")
    view = _GachaFlipView(
        interaction.user.id, card, info, wish_hit=wish_hit, left=left, pity=pity
    )
    message = await interaction.followup.send(
        content=f"{interaction.user.mention} 抽到了：",
        embed=back_embed,
        file=back_file,
        view=view,
    )
    view.message = message


async def album_cmd(interaction: discord.Interaction) -> None:
    with _gacha_lock:
        state = _gacha_load_state()
        left, pity, collection = gacha_status(
            state, str(interaction.user.id), _gacha_today()
        )
    active_pool = gacha_active_pool(_gacha_pool)
    with _gacha_lock:
        _state = _gacha_load_state()
        _user = _gacha_user(_state, str(interaction.user.id), _gacha_today())
        extra = (
            "\n\n" + gacha_sets_text(collection, list(_user.get("badges", [])))
            + f"\n{gacha_task_progress_text(_user)} · 特典包券 ×{int(_user.get('special_tickets', 0))}"
        )
    kinds = gacha_collection_kinds(collection, active_pool)
    if kinds == 0:
        text = "收藏还是空的，去「🎰・抽卡区」用 /roll 抽第一张吧！" + extra
        await interaction.response.send_message(text, ephemeral=True)
        return
    text = gacha_album_text(collection, active_pool, left, pity) + extra
    if len(text) > 1900:  # Discord message cap; the grid still shows all
        text = text[:1900].rsplit("、", 1)[0] + "…（完整图鉴见下方图）"
    file = None
    try:
        import io as _io

        sheet = gacha_album_grid(collection, active_pool)
        buf = _io.BytesIO()
        sheet.save(buf, format="PNG")
        buf.seek(0)
        file = discord.File(buf, filename="album.png")
    except Exception:
        logger.exception("Gacha: album grid build failed")
    if file is not None:
        await interaction.response.send_message(text, file=file, ephemeral=True)
    else:
        await interaction.response.send_message(text, ephemeral=True)


async def gacha_cmd(interaction: discord.Interaction) -> None:
    with _gacha_lock:
        state = _gacha_load_state()
        left, pity, collection = gacha_status(state, str(interaction.user.id), _gacha_today())
        user = _gacha_user(state, str(interaction.user.id), _gacha_today())
        tickets = int(user.get("special_tickets", 0))
        task_line = gacha_task_progress_text(user)
        sets_line = " · ".join(
            f"{st['album']} {owned}/{total}"
            for st, owned, total in gacha_set_progress(collection, _gacha_sets)
        )
    text = (
        "🎰 **aespa 抽卡** 🎰\n"
        f"/roll 抽卡（每天 {GACHA_DAILY_LIMIT} 抽，/checkin 签到 +1，0 点刷新）\n"
        "抽到先翻开卡面，翻开后 30 秒内点 ❤️ 收藏入库，/album 看收藏图鉴\n"
        "/wish 心愿单（最多 3 张，抽中自动达成）· /rank 收藏排行榜\n"
        "/quiz 知识问答（答对 +10 分）· /fortune 今日运势\n"
        "🎯 做任务赚抽数：答对问答（每日最多 3）、每日一问点反应、参与本周投票、"
        "给消息点 ⭐、打投提醒点 ✅，每日任务奖励最多 5 抽\n"
        f"💿 专辑套组：{sets_line}（集齐一套得徽章 +2 抽）\n"
        f"🎁 连续签到每满 7 天得特典包券，/pack 开包必出 SR+（SR 70% · SSR 30%）\n"
        f"本周 UP：{gacha_up_member()}（SSR/SR 概率翻倍）\n"
        f"概率：{gacha_rates_text()}\n"
        f"保底：连续 {GACHA_PITY_LIMIT} 抽没出 SR 以上，第 {GACHA_PITY_LIMIT} 抽必出 SR+\n"
        f"你今日剩余 {left} 抽 · 距保底 SR+ 还差 {gacha_pity_left(pity)} 抽"
        f"（保底进度 {pity}/{GACHA_PITY_LIMIT}）\n"
        f"{task_line} · 特典包券 ×{tickets}"
    )
    await interaction.response.send_message(text, ephemeral=True)


async def _trade_card_autocomplete(
    interaction: discord.Interaction, current: str
) -> list[app_commands.Choice[str]]:
    q = (current or "").lower()
    choices: list[app_commands.Choice[str]] = []
    for c in _gacha_pool:
        label = f"{c['member']} · {c['name']}"
        if q in label.lower():
            choices.append(
                app_commands.Choice(name=f"{label}（{c['rarity']}）", value=label)
            )
        if len(choices) >= 25:
            break
    return choices


@app_commands.describe(
    member="交换对象", my_card="我出的卡（卡名）", their_card="对方出的卡（卡名）"
)
@app_commands.autocomplete(
    my_card=_trade_card_autocomplete, their_card=_trade_card_autocomplete
)
async def trade_cmd(
    interaction: discord.Interaction,
    member: discord.Member,
    my_card: str,
    their_card: str,
) -> None:
    if not _gacha_channel_ok(interaction):
        await interaction.response.send_message(
            "🎰 交换请去「🎰・抽卡区」或「🎮・游戏区」哦", ephemeral=True
        )
        return
    if member.bot or member.id == interaction.user.id:
        await interaction.response.send_message(
            "不能和自己或机器人交换哦", ephemeral=True
        )
        return
    card_a, err_a = gacha_find_card(_gacha_pool, my_card)
    card_b, err_b = gacha_find_card(_gacha_pool, their_card)
    if card_a is None or card_b is None:
        hint = "卡名没对上" if "not_found" in (err_a, err_b) else "卡名有歧义"
        await interaction.response.send_message(
            f"{hint}，请写全称「成员 · 卡名」（/album 可看自己的卡）",
            ephemeral=True,
        )
        return
    if card_a["id"] == card_b["id"]:
        await interaction.response.send_message(
            "两边是同一张卡，不用换啦", ephemeral=True
        )
        return
    with _gacha_lock:
        state = _gacha_load_state()
        today = _gacha_today()
        ua = _gacha_user(state, str(interaction.user.id), today)
        ub = _gacha_user(state, str(member.id), today)
        a_has = int(ua.get("collection", {}).get(card_a["id"], 0)) >= 1
        b_has = int(ub.get("collection", {}).get(card_b["id"], 0)) >= 1
    if not a_has:
        await interaction.response.send_message(
            f"你还没有 **{card_a['member']} · {card_a['name']}** 这张卡",
            ephemeral=True,
        )
        return
    if not b_has:
        await interaction.response.send_message(
            f"对方还没有 **{card_b['member']} · {card_b['name']}** 这张卡",
            ephemeral=True,
        )
        return
    await interaction.response.send_message(
        f"🔄 {member.mention}，{interaction.user.mention} 想用 "
        f"**{card_a['member']} · {card_a['name']}**（{card_a['rarity']}）"
        f"换你的 **{card_b['member']} · {card_b['name']}**（{card_b['rarity']}）\n"
        "30 秒内点 ✅ 确认交换，点 ❌ 拒绝"
    )
    message = await interaction.original_response()
    for emoji in ("✅", "❌"):
        try:
            await message.add_reaction(emoji)
        except Exception:
            logger.exception("Trade: add_reaction failed")

    def check(payload: discord.RawReactionActionEvent) -> bool:
        return (
            payload.message_id == message.id
            and payload.user_id == member.id
            and str(payload.emoji) in ("✅", "❌")
        )

    try:
        payload = await bot.wait_for(
            "raw_reaction_add", check=check, timeout=GACHA_CLAIM_SECONDS
        )
    except asyncio.TimeoutError:
        try:
            await message.edit(content="⏰ 交换超时，已取消（没扣卡）")
        except Exception:
            pass
        return
    if str(payload.emoji) == "❌":
        try:
            await message.edit(content="❌ 对方拒绝了这次交换（没扣卡）")
        except Exception:
            pass
        return
    newly_a: list = []
    newly_b: list = []
    with _gacha_lock:
        state = _gacha_load_state()
        err = gacha_apply_trade(
            state,
            str(interaction.user.id),
            card_a["id"],
            str(member.id),
            card_b["id"],
            _gacha_today(),
        )
        if err == "":
            newly_a = gacha_check_set_complete(state, str(interaction.user.id), _gacha_today())
            newly_b = gacha_check_set_complete(state, str(member.id), _gacha_today())
            _gacha_save_state(state)
    if err == "":
        text = (
            f"✅ 交换成功！{interaction.user.mention} 得到 "
            f"**{card_b['member']} · {card_b['name']}**，"
            f"{member.mention} 得到 **{card_a['member']} · {card_a['name']}**"
        )
    else:
        text = "⚠️ 交换失败：有一方的卡已经不在了（没扣卡）"
    try:
        await message.edit(content=text)
    except Exception:
        pass
    for uid_done, newly in ((interaction.user.id, newly_a), (member.id, newly_b)):
        for st in newly:
            try:
                badge = discord.File(BASE_DIR / st["badge_image"], filename="badge.png")
                await message.channel.send(
                    f"🏅 <@{uid_done}> 集齐 **{st['album']}** 全套！专辑徽章到手，今日 +{GACHA_SET_COMPLETE_BONUS} 抽 🎉",
                    file=badge,
                )
            except Exception:
                logger.exception("Gacha: trade set-complete badge send failed")


def _wish_card_text(card: dict) -> str:
    return f"{card['member']} · {card['name']}（{card['rarity']}）"


@app_commands.describe(card="想许愿的卡（卡名，可留空）")
@app_commands.autocomplete(card=_trade_card_autocomplete)
async def wish_cmd(
    interaction: discord.Interaction, card: str | None = None
) -> None:
    if not _gacha_channel_ok(interaction):
        await interaction.response.send_message(
            "🎰 心愿单请去「🎰・抽卡区」或「🎮・游戏区」哦", ephemeral=True
        )
        return
    uid = str(interaction.user.id)
    today = _gacha_today()
    if not card:
        with _gacha_lock:
            state = _gacha_load_state()
            user = _gacha_user(state, uid, today)
            wish_ids = list(user.get("wishlist", []))
        by_id = {c["id"]: c for c in _gacha_pool}
        rows = [_wish_card_text(by_id[cid]) for cid in wish_ids if cid in by_id]
        text = (
            "💖 你的心愿单：\n" + "\n".join(f"· {r}" for r in rows)
            if rows
            else "心愿单是空的，用 /wish <卡名> 把想要的卡加进来（最多 3 张）"
        )
        await interaction.response.send_message(text, ephemeral=True)
        return
    found, err = gacha_find_card(_gacha_pool, card)
    if found is None:
        hint = "卡名没对上" if err == "not_found" else "卡名有歧义"
        await interaction.response.send_message(
            f"{hint}，请写全称「成员 · 卡名」", ephemeral=True
        )
        return
    with _gacha_lock:
        state = _gacha_load_state()
        err = gacha_wish_add(state, uid, today, found["id"])
        if err == "":
            _gacha_save_state(state)
    if err == "already":
        text = f"**{_wish_card_text(found)}** 已经在你的心愿单里啦"
    elif err == "full":
        text = "心愿单满啦（最多 3 张），先用 /unwish 移除一张再许愿"
    else:
        text = f"💖 已把 **{_wish_card_text(found)}** 加入心愿单，抽中它会亮「心愿达成」！"
    await interaction.response.send_message(text, ephemeral=True)


@app_commands.describe(card="要移除的卡（卡名）")
@app_commands.autocomplete(card=_trade_card_autocomplete)
async def unwish_cmd(interaction: discord.Interaction, card: str) -> None:
    if not _gacha_channel_ok(interaction):
        await interaction.response.send_message(
            "🎰 心愿单请去「🎰・抽卡区」或「🎮・游戏区」哦", ephemeral=True
        )
        return
    found, err = gacha_find_card(_gacha_pool, card)
    if found is None:
        hint = "卡名没对上" if err == "not_found" else "卡名有歧义"
        await interaction.response.send_message(
            f"{hint}，请写全称「成员 · 卡名」", ephemeral=True
        )
        return
    with _gacha_lock:
        state = _gacha_load_state()
        removed = gacha_wish_remove(
            state, str(interaction.user.id), _gacha_today(), found["id"]
        )
        if removed:
            _gacha_save_state(state)
    text = (
        f"已把 **{_wish_card_text(found)}** 从心愿单移除"
        if removed
        else f"**{_wish_card_text(found)}** 不在你的心愿单里"
    )
    await interaction.response.send_message(text, ephemeral=True)


async def pack_cmd(interaction: discord.Interaction) -> None:
    if not _gacha_channel_ok(interaction):
        await interaction.response.send_message(
            "🎰 特典包请去「🎰・抽卡区」或「🎮・游戏区」哦", ephemeral=True
        )
        return
    uid = str(interaction.user.id)
    today = _gacha_today()
    with _gacha_lock:
        state = _gacha_load_state()
        user_before = _gacha_user(state, uid, today)
        collection_before = dict(user_before.get("collection", {}))
        card, err = gacha_apply_pack(state, uid, today, random)
        newly = []
        tickets_left = int(_gacha_user(state, uid, today).get("special_tickets", 0))
        if card is not None:
            newly = gacha_check_set_complete(state, uid, today)
            _gacha_save_state(state)
    if err == "no_ticket":
        await interaction.response.send_message(
            "还没有特典包券哦——连续签到满 7 天（/checkin）就能得一张 🎁",
            ephemeral=True,
        )
        return
    if err == "empty_pool":
        await interaction.response.send_message(
            "特典包筹备中（当前没有开放的特典卡），券已保留，之后再来开 🎁",
            ephemeral=True,
        )
        return
    info = gacha_reveal_info(collection_before, card, gacha_active_pool(_gacha_pool))
    new_mark = "🆕 NEW! " if info["is_new"] else ""
    embed = discord.Embed(
        title=f"🎁 特典包 · {card['member']} · {card['name']}",
        description=(
            f"{new_mark}**{card['rarity']}** · 已直接入库\n"
            f"图鉴 {info['kinds_after']}/{info['pool_size']} · 特典包券还剩 ×{tickets_left}"
        ),
        color=GACHA_COLORS[card["rarity"]],
    )
    file = discord.File(BASE_DIR / card["image"], filename=f"{card['id']}.png")
    embed.set_image(url=f"attachment://{card['id']}.png")
    await interaction.response.send_message(
        content=f"{interaction.user.mention} 开出了特典卡：", embed=embed, file=file
    )
    for st in newly:
        try:
            badge = discord.File(BASE_DIR / st["badge_image"], filename="badge.png")
            await interaction.channel.send(
                f"🏅 <@{interaction.user.id}> 集齐 **{st['album']}** 全套！专辑徽章到手，今日 +{GACHA_SET_COMPLETE_BONUS} 抽 🎉",
                file=badge,
            )
        except Exception:
            logger.exception("Gacha: pack set-complete badge send failed")


async def checkin_cmd(interaction: discord.Interaction) -> None:
    if not _gacha_channel_ok(interaction):
        await interaction.response.send_message(
            "🎰 签到请去「🎰・抽卡区」或「🎮・游戏区」哦", ephemeral=True
        )
        return
    with _gacha_lock:
        state = _gacha_load_state()
        err, streak, left = gacha_checkin(
            state, str(interaction.user.id), _gacha_today()
        )
        if err == "":
            _gacha_save_state(state)
    with _gacha_lock:
        _state = _gacha_load_state()
        _user = _gacha_user(_state, str(interaction.user.id), _gacha_today())
        tickets = int(_user.get("special_tickets", 0))
    dots = "●" * (streak % 7 or 7) + "○" * (7 - (streak % 7 or 7))
    if err == "already":
        await interaction.response.send_message(
            f"今天已经签到过啦（连续 {streak} 天），今日剩余 {left} 抽\n"
            f"连签进度 {dots} · 特典包券 ×{tickets}",
            ephemeral=True,
        )
        return
    ticket_line = (
        f"\n🎁 连签满 7 天！特典包券 +1（共 ×{tickets}），用 /pack 开特典包！"
        if streak % 7 == 0
        else f"\n连签进度 {dots}（满 7 天得特典包券）· 特典包券 ×{tickets}"
    )
    await interaction.response.send_message(
        f"✅ {interaction.user.mention} 签到成功！连续签到 **{streak}** 天，"
        f"今日抽数 +1，剩余 {left} 抽 🎰{ticket_line}"
    )


async def rank_cmd(interaction: discord.Interaction) -> None:
    with _gacha_lock:
        state = _gacha_load_state()
        rows = gacha_rank(state, _gacha_pool)
    if not rows:
        await interaction.response.send_message(
            "🏆 还没有人收藏卡片，快去「🎰・抽卡区」/roll 成为第一名！"
        )
        return
    medals = ("🥇", "🥈", "🥉")
    lines = ["🏆 **aespa 收藏排行榜** 🏆"]
    for i, (uid, kinds, pct, ssr) in enumerate(rows[:10]):
        medal = medals[i] if i < len(medals) else f"{i + 1}."
        lines.append(
            f"{medal} <@{uid}> — 图鉴 {kinds}/{len(_gacha_pool)}（{pct}%）· SSR {ssr}"
        )
    await interaction.response.send_message("\n".join(lines))


class _QuizView(discord.ui.View):
    """A/B/C/D answer buttons; only the quiz taker may answer."""

    def __init__(self, user_id: int) -> None:
        super().__init__(timeout=QUIZ_SECONDS)
        self.user_id = user_id
        self.picked: int | None = None
        for i, letter in enumerate(QUIZ_LETTERS):
            button = discord.ui.Button(
                label=letter, style=discord.ButtonStyle.secondary
            )
            button.callback = self._make_callback(i)
            self.add_item(button)

    def _make_callback(self, idx: int):
        async def _callback(interaction: discord.Interaction) -> None:
            if interaction.user.id != self.user_id:
                await interaction.response.send_message(
                    "这是别人的题目哦，用 /quiz 出自己的题 📝", ephemeral=True
                )
                return
            self.picked = idx
            await interaction.response.defer()
            self.stop()

        return _callback


async def quiz_cmd(interaction: discord.Interaction) -> None:
    if not _gacha_channel_ok(interaction):
        await interaction.response.send_message(
            "🎰 问答请去「🎰・抽卡区」或「🎮・游戏区」哦", ephemeral=True
        )
        return
    if not _quiz_bank:
        await interaction.response.send_message(
            "题库还没准备好，稍后再来", ephemeral=True
        )
        return
    uid = str(interaction.user.id)
    today = _gacha_today()
    with _gacha_lock:
        state = _gacha_load_state()
        err = quiz_start(state, uid, today)
        if err == "":
            _gacha_save_state(state)
        left = quiz_left(state, uid, today)
    if err == "daily_limit":
        await interaction.response.send_message(
            f"今天的 {QUIZ_DAILY_LIMIT} 题答完啦，明天 0 点刷新 📝",
            ephemeral=True,
        )
        return
    question = random.choice(_quiz_bank)
    options, correct_idx = quiz_shuffle_options(question, random)
    option_lines = "\n".join(
        f"**{QUIZ_LETTERS[i]}.** {text}" for i, text in enumerate(options)
    )
    embed = discord.Embed(
        title="📝 aespa 知识问答",
        description=(
            f"{question['q']}\n\n{option_lines}\n\n"
            f"{QUIZ_SECONDS} 秒内点按钮作答 · 答对 +{QUIZ_POINTS} 分 · "
            f"今日还剩 {left} 题"
        ),
        color=0x54A0FF,
    )
    view = _QuizView(interaction.user.id)
    await interaction.response.send_message(
        content=f"{interaction.user.mention} 的题目：", embed=embed, view=view
    )
    await view.wait()
    correct = view.picked is not None and view.picked == correct_idx
    granted = 0
    with _gacha_lock:
        state = _gacha_load_state()
        before = gacha_task_total(_gacha_user(state, uid, _gacha_today()))
        points = quiz_award(state, uid, _gacha_today(), correct)
        if correct:
            granted = gacha_task_total(_gacha_user(state, uid, _gacha_today())) - before
            _gacha_save_state(state)
    answer_line = f"正确答案是 **{QUIZ_LETTERS[correct_idx]}. {options[correct_idx]}**"
    if view.picked is None:
        result = f"⏰ 时间到！{answer_line}"
    elif correct:
        bonus = f" · 任务奖励 +{granted} 抽 🎰" if granted else ""
        result = f"✅ 答对啦！+{QUIZ_POINTS} 分（总积分 {points}）{bonus}"
    else:
        result = f"❌ 答错了，{answer_line}（总积分 {points}）"
    for child in view.children:
        child.disabled = True
    try:
        message = await interaction.original_response()
        await message.edit(content=result, view=view)
    except Exception:
        logger.exception("Quiz: result edit failed")


async def quizrank_cmd(interaction: discord.Interaction) -> None:
    if not _gacha_channel_ok(interaction):
        await interaction.response.send_message(
            "🎰 排行榜请去「🎰・抽卡区」或「🎮・游戏区」哦", ephemeral=True
        )
        return
    with _gacha_lock:
        state = _gacha_load_state()
        rows = quiz_rank(state)
    if not rows:
        await interaction.response.send_message(
            "📝 还没有人得分，快去「🎰・抽卡区」/quiz 成为第一名！"
        )
        return
    medals = ("🥇", "🥈", "🥉")
    lines = ["📝 **aespa 知识问答排行榜** 📝"]
    for i, (uid, points) in enumerate(rows[:10]):
        medal = medals[i] if i < len(medals) else f"{i + 1}."
        lines.append(f"{medal} <@{uid}> — {points} 分")
    await interaction.response.send_message("\n".join(lines))


async def fortune_cmd(interaction: discord.Interaction) -> None:
    if not _gacha_channel_ok(interaction):
        await interaction.response.send_message(
            "🎰 运势请去「🎰・抽卡区」或「🎮・游戏区」哦", ephemeral=True
        )
        return
    member, emoji, song, text = fortune_for(
        str(interaction.user.id), _gacha_today(), CONFIG.get("playlist", [])
    )
    embed = discord.Embed(
        title="🔮 今日运势",
        description=text,
        color=0x9B7EDE,
    )
    embed.add_field(name="今日幸运成员", value=f"{emoji} {member}", inline=True)
    embed.add_field(name="今日幸运歌", value=f"🎵 {song}", inline=True)
    embed.set_footer(text="运势每天 0 点刷新，明天再来看看")
    await interaction.response.send_message(
        content=f"{interaction.user.mention} 的今日运势：", embed=embed
    )


async def birthdayrole_cmd(interaction: discord.Interaction) -> None:
    member = interaction.user
    if interaction.guild is None or not isinstance(member, discord.Member):
        await interaction.response.send_message(
            "来服务器里领哦，私聊领不了 ❄️", ephemeral=True
        )
        return
    text = await winter_bday_claim(member)
    await interaction.response.send_message(text, ephemeral=True)


# ---------------------------------------------------------------- assembly
_COMMANDS = (
    ("roll", "抽一张 aespa 卡", roll_cmd),
    ("album", "查看我的 aespa 卡收藏", album_cmd),
    ("gacha", "aespa 抽卡玩法说明", gacha_cmd),
    ("trade", "和别人交换 aespa 卡", trade_cmd),
    ("wish", "把卡加入心愿单（不带参数看心愿单）", wish_cmd),
    ("unwish", "把卡从心愿单移除", unwish_cmd),
    ("pack", "用特典包券开特典包（必出 SR+）", pack_cmd),
    ("checkin", "每日签到，今日抽数 +1", checkin_cmd),
    ("rank", "aespa 收藏排行榜", rank_cmd),
    ("quiz", "aespa 知识问答，答对 +10 分", quiz_cmd),
    ("quizrank", "aespa 知识问答积分排行榜", quizrank_cmd),
    ("fortune", "今日运势：幸运成员 + 幸运歌", fortune_cmd),
    ("birthdayrole", "领取 Winter 生日周身份组（12 月 25 日开放）", birthdayrole_cmd),
)

_LOOPS = (
    qotd_loop,
    weekly_reminders_loop,
    milestone_loop,
    weekly_poll_loop,
    star_digest_loop,
    birthday_loop,
    winter_birthday_role_loop,
    gacha_up_loop,
    sub_watch_loop,
    booster_sync_loop,
    vote_reminder_loop,
    _backfill_task_targets,
)

_loops_started = False


def setup(bot_, tree_, logger_=None) -> None:
    """Inject bot/tree/logger and register commands + event handlers."""
    global bot, tree, logger
    bot = bot_
    tree = tree_
    if logger_ is not None:
        logger = logger_
    for name, description, func in _COMMANDS:
        tree.command(name=name, description=description)(func)
    bot.event(on_raw_reaction_add)
    bot.event(on_raw_poll_vote_add)
    bot.event(on_raw_reaction_remove)


def start_loops() -> None:
    """Start community loops once (call from ae on_ready)."""
    global _loops_started
    if _loops_started:
        return
    _loops_started = True
    for loop in _LOOPS:
        bot.loop.create_task(loop())
    logger.info("Community loops started (%d)", len(_LOOPS))
