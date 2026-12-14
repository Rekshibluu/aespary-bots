"""每日冷清频道内容 (2026-12-14 the owner: 没人发言的频道 æ 每天多发点)."""
import datetime, json, os, random
from pathlib import Path
BASE = Path(__file__).resolve().parent
STATE = BASE / "daily_content_state.json"
IMG_DIR = Path(os.environ.get("DAILY_IMAGE_DIR",
                              Path(__file__).resolve().parent / "images" / "member"))
# (hour in UTC+8, channel_id, kind) — set your own channel IDs;
# entries left at 0 are skipped at runtime.
SCHEDULE = [
    (11, 0, "photo"),    # 美图墙
    (13, 0, "trivia"),   # 成员档案
    (15, 0, "gacha"),    # 抽卡区
    (17, 0, "game"),     # 游戏区
    (19, 0, "ice"),      # 闲聊
    (20, 0, "song"),     # 点歌区 (周五点歌夜前)
    (21, 0, "star"),     # 星标墙
]
TRIVIA = [
 "aespa 的团名是 æ（Avatar X Experience）+ aspect，每位成员都有虚拟分身 æ ꒰⑅ᵕ༚ᵕ꒱ 你最喜欢谁的 æ？",
 "MY 这个粉丝名，原意是成员与 æ 之间「最珍贵的朋友」💜",
 "Karina 本名柳智敏，2000-04-11 出生，队长兼主舞，号码 24 💙",
 "Giselle 本名内永枝利，首尔出生东京长大，日韩混血，号码 22 🌙",
 "Winter 本名金旼炡，生日是 1 月 1 日，新年宝宝 ❄️",
 "Ningning 本名宁艺卓，来自哈尔滨，是队里最小的 🦋",
 "aespa 2020-11-17 以《Black Mamba》出道，是 SM 自 Red Velvet 后第一个女团 🐍",
 "æ 读作 \"ai\"，aespa 风格化写作 æspa ✨",
]
ICE = [
 "今天循环最多的是哪首？交出你的单曲循环 🎧",
 "如果只能安利一首 aespa 给路人，你选哪首？",
 "本命的哪个舞台你刷了最多遍？",
 "冬天听 aespa 你 pick 哪首？❄️",
 "抽卡今天出货了吗？晒出来让我酸一下 🎰",
 "海龟汤开局了吗？🍲 去盘 æ！",
]
GAME = [
 "今天开黑吗？🎮 想玩什么报个名，凑人一起",
 "瓦/CS2/PUBG/原神，今天宠幸哪个？",
 "游戏区集合 ꒰⑅ᵕ༚ᵕ꒱ 晒一下你最近的战绩",
]
def _state():
    try: return json.loads(STATE.read_text())
    except Exception: return {}
def _save(s): STATE.write_text(json.dumps(s, ensure_ascii=False))
async def run_due(bot, logger, force_kind=None):
    now = datetime.datetime.now(datetime.timezone(datetime.timedelta(hours=8)))
    today = now.strftime("%Y-%m-%d")
    st = _state()
    for hour, cid, kind in SCHEDULE:
        if force_kind and kind != force_kind: continue
        if not force_kind and (now.hour < hour or st.get(kind) == today): continue
        ch = bot.get_channel(cid)
        if ch is None: continue
        try:
            if kind == "photo":
                imgs = sorted(IMG_DIR.glob("*.jpg"))
                if not imgs: continue
                img = imgs[now.timetuple().tm_yday % len(imgs)]
                import discord
                await ch.send("📸 今日美图 ꒰⑅ᵕ༚ᵕ꒱ 存图党集合，好看的图也欢迎往这发", file=discord.File(img))
            elif kind == "trivia":
                await ch.send("💡 今日冷知识：" + TRIVIA[now.timetuple().tm_yday % len(TRIVIA)])
            elif kind == "gacha":
                await ch.send("🎰 今日运势测了吗？/fortune 看看今天和哪首歌有缘，/roll 抽卡晒出来比比谁欧 ꒰⑅ᵕ༚ᵕ꒱")
            elif kind == "game":
                await ch.send(GAME[now.timetuple().tm_yday % len(GAME)])
            elif kind == "ice":
                await ch.send(ICE[now.timetuple().tm_yday % len(ICE)])
            elif kind == "song":
                await ch.send("🎶 点歌区开张啦，想听什么打出来，周五点歌之夜优先安排 ꒰⑅ᵕ༚ᵕ꒱ æ Music 24 小时放歌中")
            elif kind == "star":
                await ch.send("⭐ 看到神图神帖记得点 ⭐，攒够星星就上星标墙啦 ꒰⑅ᵕ༚ᵕ꒱")
            st[kind] = today; _save(st)
            logger.info("daily content %s -> %s", kind, cid)
        except Exception:
            logger.exception("daily content %s failed", kind)
