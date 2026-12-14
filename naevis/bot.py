#!/usr/bin/env python3
"""
aespary 24/7 music bot.

Joins the music voice channel in the "aespary" server and loops an
aespa playlist (shuffle) forever. Built to never die on a single failure:
every loop retries with backoff, voice drops trigger an automatic rejoin.

Token: env var DISCORD_BOT_TOKEN, else ./token.txt next to this file.
The token is never logged or printed.
"""

import asyncio
import ctypes.util
import io
import json
import logging
import logging.handlers
import os
import random
import re
import signal
import socket
import ssl
import struct
import subprocess
import sys
import threading
import io
import time
import urllib.parse
from pathlib import Path
from typing import NamedTuple

import discord
from discord import app_commands
from discord.opus import OPUS_SILENCE
from yt_dlp import YoutubeDL

BASE_DIR = Path(__file__).resolve().parent
CONFIG_PATH = BASE_DIR / "config.json"
LOG_PATH = BASE_DIR / "bot.log"
TOKEN_PATH = BASE_DIR / "token.txt"

# ---------------------------------------------------------------- logging
logger = logging.getLogger("aespa-bot")
logger.setLevel(logging.INFO)
_fmt = logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s")
_file_handler = logging.handlers.RotatingFileHandler(
    LOG_PATH, maxBytes=5 * 1024 * 1024, backupCount=3, encoding="utf-8"
)
_file_handler.setFormatter(_fmt)
logger.addHandler(_file_handler)
# Only mirror to console when attached to a terminal; under nohup/cron the
# console copy would land in bot.log too and duplicate every line.
if sys.stdout.isatty():
    _console = logging.StreamHandler(sys.stdout)
    _console.setFormatter(_fmt)
    logger.addHandler(_console)

# ---------------------------------------------------------------- config
DEFAULT_CONFIG = {
    "guild_name": "aespary",
    "channel_keywords": ["Music", "音乐"],
    "volume": 0.5,
    "search_suffix": "official audio",
    "playlist": ["Supernova", "Next Level", "Black Mamba"],
}

# ------------------------------------------------- DAVE recovery tuning
# Join recovery (2026-12-02 rejoin-silence fix): when a human joins
# while MLS is not encryptable, send one fresh key package and give
# proposals/commit/welcome this long to complete before taking the
# proven fresh-join path (voice rejoin -> MLS_WELCOME /
# MLS_ANNOUNCE_COMMIT_TRANSITION).
JOIN_RECOVERY_WINDOW = 20.0
# Wedge (ready=True, epoch=0, status=pending, can_encrypt=False):
# transition 0 was prepared with no group state to execute against
# and the server never resends EXECUTE(0); rejoin after this long
# instead of looping execute_transition(0) forever.
WEDGE_REJOIN_AFTER = 30.0
# Minimum spacing between encrypt-driven voice rejoins (join
# recovery / wedge); the circuit breaker keeps its own 120s gate.
ENCRYPT_REJOIN_MIN_GAP = 60.0

# ------------------------------------------------- connect-stall tuning
# Connect stall (2026-12-02 relay-upstream wedge): the xray mux pipe
# to the proxy node died (01:55:55 "read/write on closed pipe"),
# relay reconnected, but every new mux session died instantly after
# the VLESS response header, so UDP IP-discovery replies never came
# back and channel.connect hung forever after "Voice UDP redirected"
# (no SESSION_DESCRIPTION, no failure, connect lock held). A bot-only
# rejoin reuses the wedged xray/relay state and hangs the same way;
# only fresh relay+xray processes recover. Escalate: restart
# relay+xray, then full restart (bot self-exit; supervisor restarts
# all three), at most ESCALATION_MAX in ESCALATION_WINDOW seconds
# (persisted across bot restarts), then plain connect backoff.
CONNECT_STALL_AFTER = 30.0
CONNECT_NO_REDIRECT_STALL_AFTER = 60.0
ESCALATION_WINDOW = 300.0
ESCALATION_MAX = 2
ESCALATION_STATE_PATH = BASE_DIR / ".escalation_state.json"


def connect_stalled(
    now: float,
    attempt_started_at: float | None,
    redirect_at: float | None,
    session_desc_at: float | None,
    connected: bool,
) -> bool:
    """True when a voice connect attempt is wedged: UDP IP discovery
    was sent (redirect) but no SESSION_DESCRIPTION came back, or the
    attempt never even reached discovery. A received
    SESSION_DESCRIPTION means the remaining handshake is
    discord.py's and the 90s connect timeout governs it."""
    if connected or attempt_started_at is None:
        return False
    if session_desc_at is not None:
        return False
    if redirect_at is not None:
        return now - redirect_at > CONNECT_STALL_AFTER
    return now - attempt_started_at > CONNECT_NO_REDIRECT_STALL_AFTER


# ------------------------------------------------- proxy node failover
# Node failover (2026-12-02 evening): proxy nodes some nodes went
# unreachable (egress-proxy CONNECT timed out) while some nodes
# stayed up. The level-1 relay-stack restart cannot help when the
# node itself is dead -- fresh xray/relay processes redial the same
# dead host and the connect stalls again. So the escalation ladder
# now probes the current node first (HTTP CONNECT through the same
# egress proxy xray uses: a 200 means the node host accepted TCP;
# TLS nodes must also pass a cert-verifying handshake against the
# subscription SNI -- nodeX accepted TCP while xray's dial failed
# cert verification, 2026-12-02). A dead current node
# fails over to the next live node in region order (Japan, then
# Singapore, then US), regenerating xray/config.json and restarting
# the relay stack. Switches have their own budget (NODE_SWITCH_MAX
# per NODE_SWITCH_WINDOW, persisted in .relay_node.json alongside
# the current node name) so a flapping node set cannot loop. If the
# current node probes alive the original ladder runs unchanged
# (level 1 stack restart, level 2 full restart); only when the
# escalation budget is exhausted does a TCP-alive-but-still-stalling
# node get treated as suspect and switched away from.
NODE_PROBE_TIMEOUT = 9.0
NODE_SWITCH_WINDOW = 600.0
NODE_SWITCH_MAX = 3
NODE_REGION_RANK = {"日本": 0, "新加坡": 1, "美国": 2}
DEFAULT_EGRESS_PROXY = (os.environ.get("EGRESS_PROXY_HOST", "127.0.0.1"),
                        int(os.environ.get("EGRESS_PROXY_PORT", "3128")))


class NodeInfo(NamedTuple):
    name: str  # full fragment name from the subscription line
    base: str  # name before "|" (display + gen_xray_config key)
    host: str
    port: int
    region: str
    num: int
    index: int  # order among kept nodes in the file
    security: str = "none"  # vless security param (tls/reality/none)
    sni: str = ""  # TLS/Reality serverName from the link, if any


def parse_proxy_nodes(text: str) -> list[NodeInfo]:
    """Parse vless:// lines from proxy-nodes.txt into NodeInfo.

    Subscription info lines (traffic/expiry notices whose fragment
    contains a fullwidth colon) are skipped. Only names/hosts/ports
    are kept; credentials in the links are never read out."""
    nodes: list[NodeInfo] = []
    seen: set[str] = set()
    for raw in text.splitlines():
        line = raw.strip()
        if not line.startswith("vless://"):
            continue
        try:
            u = urllib.parse.urlparse(line)
        except Exception:
            continue
        name = urllib.parse.unquote(u.fragment or "")
        if not name or "：" in name or not u.hostname:
            continue
        base = name.split("|")[0].strip()
        if not base or base in seen:
            continue
        seen.add(base)
        m = re.match(r"^([^\d|]+?)(\d+)", base)
        if m:
            region, num = m.group(1), int(m.group(2))
        else:
            region, num = base, 0
        q = {k: v[0] for k, v in urllib.parse.parse_qs(u.query).items()}
        nodes.append(
            NodeInfo(
                name=name,
                base=base,
                host=u.hostname,
                port=u.port or 443,
                region=region,
                num=num,
                index=len(nodes),
                security=q.get("security", "none"),
                sni=q.get("sni", ""),
            )
        )
    return nodes


def ordered_nodes(nodes: list[NodeInfo]) -> list[NodeInfo]:
    """Failover priority order: Japan, Singapore, US, then anything
    else; numeric order inside a region."""
    return sorted(
        nodes,
        key=lambda n: (NODE_REGION_RANK.get(n.region, 3), n.num, n.index),
    )


def failover_candidates(
    nodes: list[NodeInfo], current_base: str | None
) -> list[NodeInfo]:
    """Nodes to try after `current_base`, in priority order, wrapping
    around past the end (current excluded). With no known current
    node, plain priority order."""
    ordered = ordered_nodes(nodes)
    if current_base is None:
        return ordered
    for i, node in enumerate(ordered):
        if node.base == current_base:
            return ordered[i + 1 :] + ordered[:i]
    return [n for n in ordered if n.base != current_base]


def proxy_from_env() -> tuple[str, int]:
    """Egress proxy for node probes. The bot may run under cron with
    no proxy env vars, so fall back to the VM egress proxy (the same
    host baked into xray's dialerProxy outbound)."""
    for var in ("https_proxy", "HTTPS_PROXY", "http_proxy", "HTTP_PROXY"):
        raw = os.environ.get(var, "")
        if not raw:
            continue
        p = urllib.parse.urlparse(raw)
        if p.hostname:
            return p.hostname, p.port or 3128
    return DEFAULT_EGRESS_PROXY


def _probe_node_sync(
    host: str,
    port: int,
    timeout: float,
    security: str,
    sni: str,
    ssl_context: ssl.SSLContext | None,
) -> bool:
    """Blocking probe (run in a thread): CONNECT through the egress
    proxy, then -- for TLS nodes -- a real TLS handshake with the
    subscription SNI and full cert verification, mirroring what
    xray's outbound does. A bare CONNECT 200 is not enough for TLS
    nodes: nodeX.421421.xyz accepts TCP but its cert covers only
    *.444014.xyz, so a TCP-only probe called it alive while every
    xray dial failed cert verification (2026-12-02). Reality nodes
    keep the CONNECT-only check (their handshake is not plain TLS
    cert verification against the SNI)."""
    proxy_host, proxy_port = proxy_from_env()
    sock: socket.socket | None = None
    try:
        sock = socket.create_connection((proxy_host, proxy_port), timeout=timeout)
        sock.settimeout(timeout)
        sock.sendall(
            (
                f"CONNECT {host}:{port} HTTP/1.1\r\n"
                f"Host: {host}:{port}\r\n"
                "Proxy-Connection: close\r\n\r\n"
            ).encode()
        )
        # Read the response headers one byte at a time so no bytes
        # past the header block are consumed before a TLS handshake.
        header = bytearray()
        while not header.endswith(b"\r\n\r\n"):
            chunk = sock.recv(1)
            if not chunk:
                return False
            header += chunk
            if len(header) > 8192:
                return False
        status_line = header.split(b"\r\n", 1)[0].decode("iso-8859-1", "replace")
        parts = status_line.split()
        if len(parts) < 2 or parts[1] != "200":
            return False
        if security != "tls":
            return True
        ctx = ssl_context or ssl.create_default_context()
        tls_sock = ctx.wrap_socket(sock, server_hostname=sni or host)
        sock = None  # owned by tls_sock now
        tls_sock.close()
        return True
    except Exception:
        return False
    finally:
        if sock is not None:
            try:
                sock.close()
            except Exception:
                pass


async def probe_node(
    host: str,
    port: int,
    timeout: float = NODE_PROBE_TIMEOUT,
    *,
    security: str = "none",
    sni: str = "",
    ssl_context: ssl.SSLContext | None = None,
) -> bool:
    """True when the node is usable through the egress proxy:
    CONNECT returns 200 (tunnel established = target accepted TCP)
    and, for TLS nodes, the TLS handshake verifies against the
    node SNI. Timeout, non-200, handshake failure, or any error
    means dead. Mirrors the path xray's dialerProxy outbound
    takes to reach the node."""
    return await asyncio.to_thread(
        _probe_node_sync, host, port, timeout, security, sni, ssl_context
    )


def load_config() -> dict:
    cfg = dict(DEFAULT_CONFIG)
    try:
        with open(CONFIG_PATH, encoding="utf-8") as f:
            cfg.update(json.load(f))
    except FileNotFoundError:
        logger.warning("config.json not found, using defaults")
    except Exception:
        logger.exception("config.json unreadable, using defaults")
    return cfg


CONFIG = load_config()


# ------------------------------------------------------- reminder roles
# Onboarding reminder/interest roles must actually ping: every trigger
# below attaches exactly its own role mention with a matching
# allowed_mentions so members who opted in get notified (and only them).
REMINDER_KEYWORDS = ("回归", "comeback", "新专辑", "新单曲", "预告片", "teaser")
COMEBACK_STATE_PATH = BASE_DIR / ".comeback_state.json"
COMEBACK_DEDUPE_DAYS = 7
VIDEO_REMINDER_STATE_PATH = BASE_DIR / ".video_reminder_state.json"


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


def comeback_keyword_hit(text: str) -> str | None:
    """First comeback keyword found in text (case-insensitive)."""
    if not text:
        return None
    low = text.lower()
    for kw in REMINDER_KEYWORDS:
        if kw.lower() in low:
            return kw
    return None


def comeback_due(keyword: str, today, state: dict) -> bool:
    """True when keyword has not triggered within the dedupe window."""
    import datetime as _dt

    last = (state.get("hits") or {}).get(keyword)
    if not last:
        return True
    try:
        last_date = _dt.date.fromisoformat(last)
    except ValueError:
        return True
    return (today - last_date).days >= COMEBACK_DEDUPE_DAYS


def comeback_text(url: str) -> str:
    return (
        f"📢 {role_mention('comeback')} 好像有回归动静，"
        f"去成员频道看看 👉 {url}"
    ).strip()


async def maybe_comeback_alert(original_text: str, url: str) -> bool:
    """Ping 回归提醒 in the signal channel on comeback keywords (7d dedupe)."""
    import datetime as _dt

    keyword = comeback_keyword_hit(original_text or "")
    if not keyword:
        return False
    today = _dt.datetime.now(_dt.timezone(_dt.timedelta(hours=8))).date()
    state = {}
    if COMEBACK_STATE_PATH.exists():
        try:
            state = json.loads(COMEBACK_STATE_PATH.read_text(encoding="utf-8"))
        except Exception:
            state = {}
    if not comeback_due(keyword, today, state):
        return False
    channel_id = CONFIG.get("signal_channel_id")
    channel = bot.get_channel(int(channel_id)) if channel_id else None
    if channel is None:
        return False
    await channel.send(
        comeback_text(url), allowed_mentions=mention_allowed("comeback")
    )
    hits = state.get("hits") or {}
    hits[keyword] = today.isoformat()
    COMEBACK_STATE_PATH.write_text(
        json.dumps({"hits": hits}, ensure_ascii=False), encoding="utf-8"
    )
    logger.info("Comeback alert posted (keyword=%s)", keyword)
    return True


VIDEO_IMPORTANT_DEDUPE_SECONDS = 600

# A relayed video only earns an @视频提醒 ping when it looks official
# or genuinely important (MV / teaser / official stage / comeback).
# Routine fan content (proxy clips, fancams, edits) never pings --
# the owner 2026-12-09: 「以后这种就不要@视频提醒了吧，提醒官方的或者很重要的视频」.
_VIDEO_STRONG_KW = (
    "music video", "m/v", "mv teaser", "teaser", "official",
    "comeback", "highlight medley", "trailer",
    "뮤직비디오", "티저", "공식", "컴백",
    "官方", "预告", "回归", "预告片",
    "клип", "тизер", "официальн", "камбэк",
)
_VIDEO_MEDIUM_KW = (
    "dance practice", "performance video", "stage",
    "inkigayo", "music bank", "m countdown", "music core",
    "the show", "show champion",
    "안무", "무대", "음악방송",
    "练习室", "舞台", "打歌", "音乐节目", "幕后",
    "выступлени",
)
_VIDEO_ROUTINE_KW = (
    "proxy", "fancam", "fan cam", "fan edit",
    "공항", "직캠",
    "机场", "饭拍", "饭制", "粉丝剪辑", "路透",
    "аэропорт", "фанкам",
)


def video_is_important(text: str = "", zh: str = "") -> bool:
    """True when a relayed video looks official / important enough to ping.

    Strong keywords (MV, teaser, official, comeback...) always count.
    Medium keywords (stage, dance practice, music shows) count unless
    a routine marker (proxy, fancam...) is present without a strong
    keyword. A bare ``mv`` token also counts as strong."""
    blob = f"{text}\n{zh}".lower()
    if not blob.strip():
        return False
    strong = any(kw in blob for kw in _VIDEO_STRONG_KW) or bool(
        re.search(r"(?<![a-z])mv(?![a-z])", blob)
    )
    if strong:
        return True
    if any(kw in blob for kw in _VIDEO_ROUTINE_KW):
        return False
    return any(kw in blob for kw in _VIDEO_MEDIUM_KW)


def video_reminder_text(important: bool, pending: int = 0) -> str:
    """Video-reminder ping text, only for official/important videos.

    ``pending`` counts important videos skipped inside the dedupe
    window; when > 0 the ping mentions them."""
    if not important:
        return ""
    mention = role_mention("video")
    if not mention:
        return ""
    if pending > 0:
        return f"🎬 {mention} 重要视频到啦（这段时间还有 {pending} 条，往上翻翻）"
    return f"🎬 {mention} 重要视频到啦"


def video_reminder_decide(has_video: bool, important: bool,
                          now_ts: float, state: dict):
    """Ping decision for one relay post.

    Only official/important videos ping @视频提醒 (the owner 2026-12-09);
    routine videos never ping and never count. Important pings dedupe
    within VIDEO_IMPORTANT_DEDUPE_SECONDS so a burst of channels
    posting the same MV does not ping twice; skipped important videos
    bump ``pending_count`` for the next ping's note."""
    if not has_video or not important or not role_mention("video"):
        return "", state
    last = float(state.get("last_ping_ts") or 0)
    pending = int(state.get("pending_count") or 0)
    if now_ts - last >= VIDEO_IMPORTANT_DEDUPE_SECONDS:
        return video_reminder_text(True, pending), {
            "last_ping_ts": now_ts,
            "pending_count": 0,
        }
    return "", {"last_ping_ts": last, "pending_count": pending + 1}


def _video_reminder_load_state() -> dict:
    if VIDEO_REMINDER_STATE_PATH.exists():
        try:
            return json.loads(
                VIDEO_REMINDER_STATE_PATH.read_text(encoding="utf-8")
            )
        except Exception:
            return {}
    return {}


_video_reminder_lock: "asyncio.Lock | None" = None


def _get_video_reminder_lock() -> "asyncio.Lock":
    """Serialize plan->send->commit so concurrent relays cannot both ping.

    2026-12-08 audit: two relays 2s apart both planned from the same
    pre-ping state and both @视频提醒. The lock is held across the
    send so the second relay re-decides from the committed state."""
    global _video_reminder_lock
    if _video_reminder_lock is None:
        _video_reminder_lock = asyncio.Lock()
    return _video_reminder_lock


def video_reminder_plan(has_video: bool, important: bool = False,
                        now_ts: float | None = None):
    """Plan the video-reminder note for one post.

    Returns ``(text, commit)``; call ``commit()`` only after the post
    actually landed, so a failed send does not consume the dedupe
    window or the pending count (the retry re-decides from the old
    state). Routine videos (``important=False``) never ping."""
    import time as _time

    ts = _time.time() if now_ts is None else now_ts
    state = _video_reminder_load_state()
    text, new_state = video_reminder_decide(has_video, important, ts, state)
    pending_was = int(state.get("pending_count") or 0)

    def commit() -> None:
        if not has_video or not important:
            return
        VIDEO_REMINDER_STATE_PATH.write_text(
            json.dumps(new_state), encoding="utf-8"
        )
        if text:
            logger.info("Video reminder pinged (pending was %s)", pending_was)

    return text, commit


def load_token() -> str:
    token = os.environ.get("DISCORD_BOT_TOKEN", "").strip()
    if token:
        return token
    try:
        return TOKEN_PATH.read_text(encoding="utf-8").strip()
    except FileNotFoundError:
        return ""


# ---------------------------------------------------------------- opus
def ensure_opus() -> None:
    if discord.opus.is_loaded():
        return
    for candidate in (ctypes.util.find_library("opus"), "libopus.so.0", "libopus.so"):
        if not candidate:
            continue
        try:
            discord.opus.load_opus(candidate)
            if discord.opus.is_loaded():
                logger.info("Loaded opus library: %s", candidate)
                return
        except Exception:
            logger.exception("Failed to load opus candidate %s", candidate)
    logger.warning("Opus library not loaded; voice playback may fail")


ensure_opus()

# ---------------------------------------------------------------- UDP relay
# This VM cannot send UDP to the internet (sandbox seccomp + gateway drop),
# so voice datagrams are bridged through relay.py (XUDP over VLESS+WS).
# When relay.enabled is true, DGRAM socket connects are redirected to the
# local relay; everything else about the socket stays real, so discord.py's
# nonblocking I/O and add_reader keep working.
RELAY_STATE = {"restarted": False}
# Connect-handshake stage timestamps for stall detection: the relay
# shim stamps redirect_at when IP discovery is sent through the
# relay; the DAVE signaling patch stamps session_desc_at when the
# voice SESSION_DESCRIPTION arrives.
CONNECT_STATE: dict[str, float | None] = {
    "redirect_at": None,
    "session_desc_at": None,
}
_RELAY_CFG = CONFIG.get("relay", {}) if isinstance(CONFIG.get("relay"), dict) else {}


def _relay_handshake(endpoint_ip: str, endpoint_port: int):
    """Open the relay control channel; returns (udp_port, control_socket)."""
    control_port = int(_RELAY_CFG.get("control_port", 18080))
    ctrl = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    # Relay pre-connects its upstream before replying; the WS handshake
    # through the egress proxy can take ~10s+, so allow generous time.
    ctrl.settimeout(35)
    ctrl.connect(("127.0.0.1", control_port))
    ctrl.sendall(
        json.dumps(
            {"endpoint_ip": endpoint_ip, "endpoint_port": int(endpoint_port)}
        ).encode()
        + b"\n"
    )
    buf = b""
    while b"\n" not in buf:
        chunk = ctrl.recv(4096)
        if not chunk:
            raise ConnectionError("relay control channel closed")
        buf += chunk
    reply = json.loads(buf.split(b"\n", 1)[0].decode())
    # The 35s timeout was only for the handshake reply. Clear it: the
    # control reader must block indefinitely, otherwise the socket
    # times out 35s after every handshake and looks like a relay death.
    ctrl.settimeout(None)
    return int(reply["udp_port"]), ctrl


def _relay_ctrl_reader(ctrl: socket.socket) -> None:
    try:
        f = ctrl.makefile("rb")
        while True:
            try:
                line = f.readline()
            except (TimeoutError, socket.timeout):
                continue  # idle control channel; not a relay death
            if not line:
                break
            try:
                msg = json.loads(line.decode())
            except Exception:
                continue
            if msg.get("event") == "session_restarted" and RELAY_STATE.get(
                "ctrl"
            ) is ctrl:
                logger.warning("Relay upstream restarted; voice will rejoin")
                RELAY_STATE["restarted"] = True
    except Exception:
        pass
    # Control channel EOF/error means the relay process died or the
    # session is gone: our UDP socket now points at a dead local port
    # and audio is black-holed while the voice websocket stays up.
    # Flag a rejoin so a fresh handshake happens against the new relay.
    # Only the CURRENT control channel counts: a stale reader exiting
    # after an intentional rejoin must not trigger another rejoin.
    if RELAY_STATE.get("ctrl") is ctrl:
        logger.warning("Relay control channel closed; voice will rejoin")
        RELAY_STATE["restarted"] = True


class RelaySocket(socket.socket):
    """UDP socket whose connect() is redirected through the local relay."""

    def connect(self, address):  # noqa: D102 - mirrors socket API
        try:
            if (
                self.type == socket.SOCK_DGRAM
                and isinstance(address, tuple)
                and len(address) >= 2
            ):
                ip, port = str(address[0]), int(address[1])
                udp_port, ctrl = _relay_handshake(ip, port)
                self._relay_ctrl = ctrl  # keep control channel alive
                RELAY_STATE["ctrl"] = ctrl  # current control channel
                threading.Thread(
                    target=_relay_ctrl_reader, args=(ctrl,), daemon=True
                ).start()
                logger.info(
                    "Voice UDP %s:%d redirected via relay port %d",
                    ip,
                    port,
                    udp_port,
                )
                CONNECT_STATE["redirect_at"] = time.time()
                CONNECT_STATE["session_desc_at"] = None
                return super().connect(("127.0.0.1", udp_port))
        except Exception:
            logger.exception("Relay handshake failed; direct connect fallback")
        return super().connect(address)


if _RELAY_CFG.get("enabled"):
    socket.socket = RelaySocket  # type: ignore[misc]
    logger.info("UDP relay shim installed (control port %s)", _RELAY_CFG.get("control_port", 18080))

# ---------------------------------------------------------------- yt-dlp
# This VM's egress IP gets YouTube's "sign in to confirm you're not a bot"
# check on the default web client. Player-client combos like android+web
# pass without cookies (verified 2026-12-02), so we try combos in order
# until one resolves. If all fail, the player skips the track.
# The bot check is per-video, not per-client (verified 2026-12-02
# evening: every client set failed on the official "Girls" audio while
# the lyrics upload resolved on the first client set), so resolving
# walks several search candidates per client set instead of burning
# all client sets on the single top search result.
PLAYER_CLIENT_SETS = [
    ["android", "web"],
    ["android"],
    ["android_vr"],
    ["tv", "web"],
    ["ios", "web"],
    ["web"],
]

YTDL_BASE_OPTS = {
    "format": "bestaudio/best",
    "quiet": True,
    "no_warnings": True,
    "noplaylist": True,
    "skip_download": True,
    "socket_timeout": 20,
    "retries": 2,
    # YouTube via the proxy exit (xray http-in), not the VM egress
    # proxy: the egress IP is bot-walled ("Sign in to confirm you're
    # not a bot") and its responses truncate (IncompleteRead), which
    # drove the 2026-12-02 crash-loop. Stream URLs are IP-bound, so
    # ffmpeg fetches through the same proxy (FFMPEG_BEFORE).
    "proxy": os.environ.get("LOCAL_PROXY", "http://127.0.0.1:10809"),
}

# 2026-12-03: SoundCloud is the primary source and its URLs fetch
# through the VM egress proxy env (ffmpeg honors http_proxy env), so
# no proxy http_proxy here. YouTube fallback URLs are IP-bound to
# the proxy exit and would need the old -http_proxy; that path is
# currently walled anyway.
FFMPEG_BEFORE = "-reconnect 1 -reconnect_streamed 1 -reconnect_delay_max 5"
FFMPEG_OPTS = "-vn"

_url_cache: dict[str, tuple[float, str, str]] = {}  # title -> (ts, url, resolved_title)
CACHE_TTL = 1800  # 30 min; YouTube stream URLs live ~6h, stay well inside


def _resolve_with_clients(query: str, clients: list[str]) -> tuple[str, str, int]:
    opts = dict(YTDL_BASE_OPTS)
    opts["extractor_args"] = {"youtube": {"player_client": clients}}
    with YoutubeDL(opts) as ydl:
        info = ydl.extract_info(f"ytsearch1:{query}", download=False)
    entries = info.get("entries") or []
    if not entries:
        raise RuntimeError(f"no search result for {query!r}")
    entry = entries[0]
    url = entry.get("url")
    if not url:
        raise RuntimeError(f"no stream url for {query!r}")
    return url, entry.get("title") or query, int(entry.get("duration") or 0)


def _normalize(text: str) -> str:
    return "".join(ch for ch in text.lower() if ch.isalnum())


# Search candidates per resolve. The bot check hits official uploads
# hardest; lyrics/fan uploads of the same song usually pass.
SEARCH_CANDIDATES = 6

# Candidate titles carrying these markers are a different rendition of
# the song (or not the song at all), never an acceptable substitute.
# "live" alone is not banned: "Live My Life" is a playlist title.
_CANDIDATE_BANNED_MARKERS = (
    "reimagined",
    "performance stage",
    "performance video",
    "live stage",
    "live performance",
    "live clip",
    "remix",
    "instrumental",
    "karaoke",
    "dance cover",
    "vocal cover",
    "reaction",
    "teaser",
    "trailer",
    "sped up",
    "slowed",
    "nightcore",
    "mashup",
    "1 hour",
    "hour loop",
    "piano version",
    "acoustic version",
)


def _candidate_ok(track_title: str, video_title: str) -> bool:
    """True when a search candidate is the wanted song, plain version."""
    if _normalize(track_title) not in _normalize(video_title):
        return False
    lowered = video_title.lower()
    return not any(marker in lowered for marker in _CANDIDATE_BANNED_MARKERS)


def _search_candidates(query: str) -> list[tuple[str, str]]:
    """Flat ytsearch: (video_id, video_title) pairs, best first.

    Flat extraction lists candidates without resolving each video, so
    one search request feeds the whole candidate walk below.
    """
    opts = dict(YTDL_BASE_OPTS)
    opts["extract_flat"] = True
    with YoutubeDL(opts) as ydl:
        info = ydl.extract_info(f"ytsearch{SEARCH_CANDIDATES}:{query}", download=False)
    candidates: list[tuple[str, str]] = []
    for entry in info.get("entries") or []:
        video_id = entry.get("id")
        if video_id:
            candidates.append((video_id, entry.get("title") or ""))
    return candidates


def _resolve_video(video_id: str, clients: list[str]) -> tuple[str, str, int]:
    opts = dict(YTDL_BASE_OPTS)
    opts["extractor_args"] = {"youtube": {"player_client": clients}}
    with YoutubeDL(opts) as ydl:
        info = ydl.extract_info(
            f"https://www.youtube.com/watch?v={video_id}", download=False
        )
    url = info.get("url")
    if not url:
        raise RuntimeError(f"no stream url for video {video_id}")
    return url, info.get("title") or video_id, int(info.get("duration") or 0)


def _resolve_soundcloud(title: str) -> tuple[str, str, int]:
    """Resolve via SoundCloud search (2026-12-03: every YouTube path is
    walled tonight -- proxy exits reset/time out on Google TCP and
    the VM egress is 429/bot-walled -- while SoundCloud resolves and
    streams fine through the egress proxy). No proxy proxy here:
    stream URLs are fetched by ffmpeg through the same egress env."""
    opts = {
        "format": "bestaudio/best",
        "quiet": True,
        "no_warnings": True,
        "noplaylist": True,
        "skip_download": True,
        "socket_timeout": 20,
        "retries": 2,
    }
    # Optional proxy override (2026-12-03: the VM egress intermittently
    # connection-closes SoundCloud's API; the Cloady exit works).
    sc_proxy = os.environ.get("SC_PROXY")
    if sc_proxy:
        opts["proxy"] = sc_proxy
    # Flat search first: a DRM-protected official upload in the result
    # set aborts a full extraction, so list candidates flat and
    # resolve them one by one, skipping DRM/errors.
    flat_opts = dict(opts)
    flat_opts["extract_flat"] = True
    with YoutubeDL(flat_opts) as ydl:
        info = ydl.extract_info(f"scsearch10:aespa {title}", download=False)
    entries = [e for e in (info.get("entries") or []) if e]
    last_error: Exception | None = None
    for entry in entries:
        entry_title = entry.get("title") or ""
        duration = int(entry.get("duration") or 0)
        if not _candidate_ok(title, entry_title):
            continue
        if duration and not (60 <= duration <= 900):
            continue
        page_url = entry.get("webpage_url") or entry.get("url")
        if not page_url:
            continue
        try:
            with YoutubeDL(opts) as ydl:
                full = ydl.extract_info(page_url, download=False)
        except Exception as exc:  # DRM-protected, region-locked, ...
            last_error = exc
            continue
        url = full.get("url")
        if not url:
            continue
        return url, full.get("title") or entry_title, int(
            full.get("duration") or duration or 0
        )
    raise RuntimeError(
        f"no usable SoundCloud result for {title!r}: "
        f"{[e.get('title') for e in entries]!r} (last error: {last_error})"
    )


LIBRARY_DIR = Path(__file__).resolve().parent / "library"


def _library_file(title: str) -> Path | None:
    """Local library copy of a track, if downloaded (2026-12-03:
    live resolve paths are all flaky tonight; the local library
    makes playback immune to API weather)."""
    safe = "".join(
        ch if ch.isalnum() or ch in " -_" else "_" for ch in title
    ).strip()
    # 2026-12-13 re-source: YouTube opus preferred over old SoundCloud m4a
    for ext in (".opus", ".m4a"):
        path = LIBRARY_DIR / f"{safe}{ext}"
        if path.exists() and path.stat().st_size > 100_000:
            return path
    return None


def _resolve_sync(title: str) -> tuple[str, str, int]:
    """Resolve a playlist title to (stream_url, video_title, duration_s)."""
    local = _library_file(title)
    if local is not None:
        return str(local), f"aespa - {title}", 0
    # SoundCloud first, with retries: its API page occasionally times
    # out once (2026-12-03 01:13 HKT) and a single failure used to
    # drop the track into the multi-minute YouTube walk below.
    for attempt in range(3):
        try:
            return _resolve_soundcloud(title)
        except Exception as exc:
            logger.warning(
                "SoundCloud resolve failed for %r (attempt %d): %s",
                title,
                attempt + 1,
                exc,
            )
            if attempt < 2:
                time.sleep(3)
    query = f"aespa {title} {CONFIG['search_suffix']}".strip()
    last_error: Exception | None = None

    candidates: list[tuple[str, str]] = []
    try:
        candidates = _search_candidates(query)
    except Exception as exc:  # search itself failed; old path below
        logger.warning("yt-dlp candidate search failed for %r: %s", title, exc)
        last_error = exc

    if candidates:
        usable = [c for c in candidates if _candidate_ok(title, c[1])]
        if not usable:
            # Guard against search variance returning a different song:
            # retry once with a quoted query before giving up.
            try:
                quoted = _search_candidates(
                    f'aespa "{title}" {CONFIG["search_suffix"]}'
                )
                usable = [c for c in quoted if _candidate_ok(title, c[1])]
            except Exception as exc:
                last_error = exc
        if not usable:
            raise RuntimeError(
                f"no search candidate matches {title!r}: "
                f"{[c[1] for c in candidates]!r}"
            )
        # Client sets outer, candidates inner: the bot check is
        # per-video, so a blocked top result should not burn every
        # client set before the next candidate gets a try. Bounded
        # (2026-12-03): SoundCloud is primary now and the full walk
        # burned minutes per track while YouTube is walled.
        for clients in PLAYER_CLIENT_SETS[:2]:
            for video_id, _video_title in usable[:3]:
                try:
                    return _resolve_video(video_id, clients)
                except Exception as exc:  # bot-check, format, network...
                    logger.warning(
                        "yt-dlp clients %s failed for %r (video %s): %s",
                        "+".join(clients),
                        title,
                        video_id,
                        exc,
                    )
                    last_error = exc
        raise RuntimeError(
            f"all yt-dlp clients/candidates failed for {title!r}: {last_error}"
        )

    # Flat search unavailable: original top-result walk.
    for clients in PLAYER_CLIENT_SETS:
        try:
            result = _resolve_with_clients(query, clients)
            if _normalize(title) not in _normalize(result[1]):
                logger.warning(
                    "Resolved title %r doesn't match %r; retrying quoted",
                    result[1],
                    title,
                )
                try:
                    retry = _resolve_with_clients(
                        f'aespa "{title}" {CONFIG["search_suffix"]}', clients
                    )
                    if _normalize(title) in _normalize(retry[1]):
                        return retry
                except Exception:
                    pass
            return result
        except Exception as exc:  # bot-check, missing format, network...
            logger.warning(
                "yt-dlp clients %s failed for %r: %s",
                "+".join(clients),
                title,
                exc,
            )
            last_error = exc
    raise RuntimeError(f"all yt-dlp clients failed for {title!r}: {last_error}")


async def resolve_track(title: str) -> tuple[str, str, int]:
    now = time.time()
    cached = _url_cache.get(title)
    if cached and now - cached[0] < CACHE_TTL:
        return cached[1], cached[2], 0
    # Bounded: a hung resolve thread must not stall the player
    # forever (2026-12-03 01:23 HKT: 3+ min of silence after DAVE
    # recovery with no resolve outcome logged).
    url, resolved_title, duration = await asyncio.wait_for(
        asyncio.to_thread(_resolve_sync, title), timeout=120
    )
    _url_cache[title] = (now, url, resolved_title)
    return url, resolved_title, duration


# ---------------------------------------------------------------- bot
intents = discord.Intents(guilds=True, voice_states=True, reactions=True)
bot = discord.Client(intents=intents)
tree = app_commands.CommandTree(bot)


def connect_backoff_delay(failures: int) -> float:
    """Seconds to wait before the next voice connect attempt after
    `failures` consecutive failures. Fast first retry, then widen:
    repeated immediate rejoins churn gateway voice sessions and
    can keep a 4006 loop alive."""
    if failures <= 0:
        return 0.0
    return (10.0, 30.0, 60.0, 120.0)[min(failures, 4) - 1] if failures < 5 else 180.0


class Player:
    """Endless shuffle-loop player bound to one voice channel."""

    def __init__(self) -> None:
        self.guild: discord.Guild | None = None
        self.channel: discord.VoiceChannel | None = None
        self.vc: discord.VoiceClient | None = None
        self.queue: list[str] = []
        self.current_title: str | None = None
        self.current_resolved: str | None = None
        self.started_at: float = 0.0
        self.paused: bool = False
        self._track_done = asyncio.Event()
        self._backoff = 5.0
        self._connect_lock = asyncio.Lock()
        # --- voice connect failure backoff (2026-12-02 4006 fix) ---
        # Voice handshake phases (gateway voice updates + voice WS +
        # UDP IP discovery via relay) can legitimately take >30s, and
        # a session_id minted at join time can expire before a slow
        # handshake finishes -> voice WS closes 4006. Track failures
        # and space retries out instead of hammering the gateway.
        self._connect_failures = 0
        self._next_connect_at = 0.0
        self._disconnect_rejoin_pending = False
        # --- DAVE encrypt-failure state (2026-12-02 NotReady fix) ---
        # discord.py's can_encrypt only checks session.ready; davey's
        # session.can_encrypt is the real encryptor state. ready can be
        # True while can_encrypt is False (e.g. right after a voice
        # reconnect / epoch transition), and encrypt_opus then raises
        # "Failed to encrypt: NotReady". Track that explicitly.
        self._encrypt_lock = threading.Lock()
        self._encrypt_failed = threading.Event()
        self._encrypt_state_ok = True
        self._encrypt_fail_since: float | None = None
        self._encrypt_episode_times: list[float] = []
        self._encrypt_last_ok_at = time.time()
        self._auto_paused = False
        self._replay_title: str | None = None
        self._recovery_lock = asyncio.Lock()
        self._last_execute_try = 0.0
        self._last_reinit_try = 0.0
        self._last_rejoin_try = 0.0
        # --- join-recovery / wedge state (2026-12-02 rejoin-silence
        # fix) ---
        # Alone in the channel MLS cannot complete (it needs another
        # member's commit/welcome), so the recovery ladder must not
        # churn reinits or accumulate failure time while alone: the
        # 09:06/09:10/09:15 alone-time reinits invalidated the
        # server-side pending transition, and when the human rejoined
        # the session wedged at ready=True/epoch=0/pending with
        # execute_transition(0) returning False forever.
        self._humans_were_present = False
        self._join_recovery_deadline: float | None = None
        self._join_recovery_consumed = False
        self._wedge_since: float | None = None
        # --- connect-stall escalation state (2026-12-02 relay
        # upstream wedge): a connect wedged after UDP redirect
        # (discovery replies black-holed by a dead xray mux pipe)
        # never raises, so the failure backoff never fires and the
        # connect lock stays held. Track the attempt so the
        # watchdog can cancel it and escalate to relay+xray /
        # full restarts. Escalation timestamps persist to disk so
        # the budget survives the full restart it triggers.
        self._connect_task: asyncio.Task | None = None
        self._connect_attempt_started_at: float | None = None
        self._stall_cancel = False
        self._stall_handling = False
        self._relay_restart_suppress_until = 0.0
        self._escalation_times: list[float] = self._load_escalation_state()
        # --- proxy node failover state (2026-12-02 evening):
        # current node + switch timestamps persist in
        # .relay_node.json; the live xray config wins over the
        # state file so manual node switches are adopted.
        self._node_failover_enabled = True
        self._node_probe = probe_node
        self._relay_node: str | None = None
        self._node_switch_times: list[float] = []
        self._load_relay_node_state()
        self._track_started_at = 0.0
        self._fast_fail_count = 0
        self._burn_guard_until = 0.0

    # ---------------------------------------------------------- targeting
    def find_targets(self) -> bool:
        guilds = bot.guilds
        if not guilds:
            return False
        name = CONFIG["guild_name"].lower()
        self.guild = next(
            (g for g in guilds if g.name.lower() == name), guilds[0]
        )
        keywords = [k.lower() for k in CONFIG["channel_keywords"]]
        voice_channels = [
            c for c in self.guild.channels if isinstance(c, discord.VoiceChannel)
        ]
        if not voice_channels:
            return False
        self.channel = next(
            (
                c
                for c in voice_channels
                if any(k in c.name.lower() for k in keywords)
            ),
            voice_channels[0],
        )
        return True

    # ---------------------------------------------------------- voice
    async def ensure_connected(self) -> bool:
        """Make sure we are connected to the target channel. Returns success.

        Single-flight: every connect/rejoin path (player loop,
        watchdog, disconnect event, encrypt breaker, relay restart)
        funnels through _connect_lock, and no code outside this
        section may call vc.disconnect() directly. Concurrent
        disconnect/connect pairs invalidate each other's gateway
        voice session (voice WS 4006)."""
        async with self._connect_lock:
            return await self._ensure_connected_locked()

    async def rejoin_voice(self, reason: str) -> bool:
        """Disconnect + reconnect as one locked operation."""
        async with self._connect_lock:
            logger.warning("Rejoining voice (%s)", reason)
            await self._disconnect_locked()
            return await self._ensure_connected_locked()

    async def _disconnect_locked(self) -> None:
        """Disconnect the current voice client. Caller holds the lock.

        discord.py's disconnect(wait=True) waits for the gateway
        voice_state_update(channel=None) confirmation, which is what
        makes an immediate reconnect safe; bound it so a missed
        confirmation cannot stall the lock for the full connect
        timeout."""
        vc = self.guild.voice_client if self.guild is not None else self.vc
        if vc is None:
            vc = self.vc
        if vc is not None:
            try:
                await asyncio.wait_for(vc.disconnect(force=True), timeout=15)
            except TimeoutError:
                logger.warning("Voice disconnect confirmation timed out")
            except Exception:
                logger.exception("Voice disconnect failed")
        self.vc = None
        # Wait until the guild no longer reports a voice client so
        # the next connect starts from a clean registration.
        if self.guild is not None:
            for _ in range(10):
                if self.guild.voice_client is None:
                    break
                await asyncio.sleep(0.5)

    async def _clear_gateway_voice_state(self) -> None:
        """After a failed connect, make sure the gateway does not
        still hold a join for us; a stale join leaves a session_id
        the next handshake may trip over (4006)."""
        if self.guild is None:
            return
        me_voice = getattr(self.guild.me, "voice", None)
        if me_voice is not None and me_voice.channel is not None:
            try:
                await self.guild.change_voice_state(channel=None)
                await asyncio.sleep(2)
            except Exception:
                logger.exception("Clearing gateway voice state failed")

    async def _ensure_connected_locked(self) -> bool:
        if self.guild is None or self.channel is None:
            if not self.find_targets():
                return False
        assert self.guild is not None and self.channel is not None

        vc = self.guild.voice_client
        if vc is not None and vc.is_connected():
            self.vc = vc
            self._connect_failures = 0
            self._next_connect_at = 0.0
            if vc.channel is not None and vc.channel.id != self.channel.id:
                logger.info(
                    "In wrong channel (%s), moving back to %s",
                    vc.channel.name,
                    self.channel.name,
                )
                try:
                    await vc.move_to(self.channel)
                except Exception:
                    logger.exception("move_to failed")
            return True

        # Backoff gate: after failed connects, space attempts out
        # (10s/30s/60s/120s/180s). Callers loop and will retry.
        now = time.time()
        if now < self._next_connect_at:
            return False

        if vc is not None:
            self.vc = vc
            # A VoiceClient exists but is not connected. If
            # discord.py still has a connector task running (its
            # internal reconnect), give it a window to finish;
            # force-disconnecting mid-handshake resets MLS and can
            # invalidate the session. A finished connector means a
            # dead client: disconnect immediately instead of
            # burning 30s polling a corpse.
            conn = getattr(vc, "_connection", None)
            connector = getattr(conn, "_connector", None)
            if connector is not None and not connector.done():
                for _ in range(20):
                    await asyncio.sleep(1)
                    if vc.is_connected():
                        self._connect_failures = 0
                        self._next_connect_at = 0.0
                        return True
            logger.warning("Stale voice client; disconnecting before reconnect")
            await self._disconnect_locked()

        started = time.time()
        self._connect_attempt_started_at = started
        self._stall_cancel = False
        CONNECT_STATE["redirect_at"] = None
        CONNECT_STATE["session_desc_at"] = None
        try:
            logger.info(
                "Connecting to voice channel %s in %s",
                self.channel.name,
                self.guild.name,
            )
            # timeout covers gateway voice updates + voice WS +
            # UDP IP discovery via the relay; 30s proved too tight
            # (slow handshakes expired the session -> 4006).
            # reconnect=True lets discord.py retry the handshake
            # with a fresh voice session and auto-reconnect the
            # voice WS on later drops; our watchdog stays as
            # backstop. The connect runs as a task so the stall
            # monitor can cancel a handshake wedged in IP
            # discovery (dead relay/xray mux pipe: discovery
            # replies never return and connect neither succeeds
            # nor raises, holding the connect lock forever).
            self._connect_task = asyncio.ensure_future(
                self.channel.connect(
                    timeout=90.0, reconnect=True, self_deaf=True
                )
            )
            self.vc = await self._connect_task
            self._backoff = 5.0
            self._connect_failures = 0
            self._next_connect_at = 0.0
            CONNECT_STATE["redirect_at"] = None
            CONNECT_STATE["session_desc_at"] = None
            logger.info(
                "Voice connected in %.1fs", time.time() - started
            )
            return True
        except asyncio.CancelledError:
            if not self._stall_cancel:
                raise
            self._connect_failures += 1
            delay = connect_backoff_delay(self._connect_failures)
            self._next_connect_at = time.time() + delay
            logger.warning(
                "Voice connect cancelled by stall monitor "
                "(failure #%d, %.0fs); next attempt in %.0fs "
                "unless escalation overrides",
                self._connect_failures,
                time.time() - started,
                delay,
            )
            await self._disconnect_locked()
            await self._clear_gateway_voice_state()
            return False
        except Exception:
            self._connect_failures += 1
            delay = connect_backoff_delay(self._connect_failures)
            self._next_connect_at = time.time() + delay
            logger.exception(
                "Voice connect failed (failure #%d, %.0fs); "
                "next attempt in %.0fs",
                self._connect_failures,
                time.time() - started,
                delay,
            )
            await self._disconnect_locked()
            await self._clear_gateway_voice_state()
            return False
        finally:
            self._connect_task = None
            self._connect_attempt_started_at = None

    # ------------------------------------------ connect-stall escalation
    @staticmethod
    def _load_escalation_state() -> list[float]:
        try:
            data = json.loads(ESCALATION_STATE_PATH.read_text())
            times = [float(t) for t in data.get("escalations", [])]
        except Exception:
            return []
        cutoff = time.time() - ESCALATION_WINDOW
        return sorted(t for t in times if t >= cutoff)

    def _save_escalation_state(self) -> None:
        try:
            ESCALATION_STATE_PATH.write_text(
                json.dumps({"escalations": self._escalation_times})
            )
        except Exception:
            logger.exception("Saving escalation state failed")

    def _escalations_in_window(self) -> int:
        cutoff = time.time() - ESCALATION_WINDOW
        self._escalation_times = [
            t for t in self._escalation_times if t >= cutoff
        ]
        return len(self._escalation_times)

    def _record_escalation(self) -> int:
        """Record one escalation; returns its level (1-based count
        in the current window, capped by ESCALATION_MAX checks at
        the call site)."""
        self._escalations_in_window()  # prune expired before saving
        self._escalation_times.append(time.time())
        self._save_escalation_state()
        return len(self._escalation_times)

    @staticmethod
    def _read_pid(pid_file: Path) -> int | None:
        try:
            return int(pid_file.read_text().strip())
        except Exception:
            return None

    @staticmethod
    def _pid_matches(pid: int, marker: str) -> bool:
        try:
            cmdline = Path(f"/proc/{pid}/cmdline").read_bytes()
        except Exception:
            return False
        return marker.encode() in cmdline

    @staticmethod
    def _pid_alive(pid: int) -> bool:
        try:
            os.kill(pid, 0)
            return True
        except OSError:
            return False

    async def _restart_relay_stack(self) -> bool:
        """Restart relay (+ xray on the proxy route) by killing
        the pid-file processes; the run.sh supervisor restarts
        them within seconds with fresh mux state. Returns True
        when fresh processes are up. Suppresses the
        upstream-restarted flag our own kill causes (relay
        control-channel EOF) so the watchdog does not immediately
        re-escalate."""
        self._relay_restart_suppress_until = time.time() + 45
        targets: list[tuple[Path, str, str]] = []
        xray_pid_file = BASE_DIR / "xray.pid"
        relay_pid_file = BASE_DIR / "relay.pid"
        if xray_pid_file.exists():
            targets.append((xray_pid_file, "xray-patched", "xray"))
        if relay_pid_file.exists():
            targets.append((relay_pid_file, "relay.py", "relay"))
        if not targets:
            logger.warning("Relay stack restart: no pid files found")
            return False
        killed: dict[str, int] = {}
        for pid_file, marker, name in targets:
            pid = self._read_pid(pid_file)
            if pid is None or not self._pid_alive(pid):
                logger.warning(
                    "Relay stack restart: %s pid file stale (%s)",
                    name,
                    pid,
                )
                continue
            if not self._pid_matches(pid, marker):
                logger.warning(
                    "Relay stack restart: pid %d is not %s; not killing",
                    pid,
                    name,
                )
                continue
            try:
                os.kill(pid, signal.SIGTERM)
                killed[name] = pid
                logger.warning(
                    "Relay stack restart: sent SIGTERM to %s (pid %d)",
                    name,
                    pid,
                )
            except OSError:
                logger.exception("Relay stack restart: killing %s failed", name)
        if not killed:
            return False
        # Supervisor cadence is 2s + 2s settle per child; allow 25s.
        deadline = time.time() + 25
        ready = False
        while time.time() < deadline:
            await asyncio.sleep(1)
            ready = True
            for pid_file, marker, name in targets:
                if name not in killed:
                    continue
                pid = self._read_pid(pid_file)
                if (
                    pid is None
                    or pid == killed[name]
                    or not self._pid_alive(pid)
                    or not self._pid_matches(pid, marker)
                ):
                    ready = False
                    break
            if ready:
                break
        if ready:
            await asyncio.sleep(2)  # let relay bind its control port
            logger.warning("Relay stack restarted; fresh processes up")
        else:
            logger.warning(
                "Relay stack restart: fresh processes not confirmed "
                "within 25s; proceeding anyway"
            )
        RELAY_STATE["restarted"] = False
        return ready

    def _full_restart(self) -> None:
        """Full restart: relay+xray are killed by the caller path
        and the bot exits itself; the supervisor (untouched)
        restarts all three with fresh state. Escalation budget
        was persisted before this runs, so the new process cannot
        loop full restarts."""
        logger.warning(
            "Full restart: bot exiting for supervisor restart "
            "(relay+xray already killed)"
        )
        for handler in logger.handlers:
            try:
                handler.flush()
            except Exception:
                pass
        os._exit(1)

    async def _escalate(self, reason: str) -> None:
        """One escalation step for a wedged voice path. A dead
        proxy node fails over first (fresh relay+xray processes
        cannot fix a dead host). Otherwise level 1: restart
        relay+xray, then rejoin. Level 2: full restart. Budget
        exhausted: suspect-node failover, else plain rejoin under
        connect backoff."""
        if await self._maybe_node_failover(reason):
            return
        count = self._escalations_in_window()
        if count >= ESCALATION_MAX:
            if await self._maybe_node_failover(reason, suspect=True):
                return
            logger.warning(
                "Escalation budget exhausted (%d in %.0fs); "
                "falling back to connect backoff (%s)",
                count,
                ESCALATION_WINDOW,
                reason,
            )
            await self.rejoin_voice(f"{reason}; escalation budget exhausted")
            return
        level = self._record_escalation()
        logger.warning(
            "Escalating voice recovery level %d/%d (%s)",
            level,
            ESCALATION_MAX,
            reason,
        )
        await self._restart_relay_stack()
        if level >= ESCALATION_MAX:
            self._full_restart()
            return
        self._next_connect_at = 0.0
        self._connect_failures = 0
        await self.rejoin_voice(f"{reason}; relay stack restarted")

    async def _cancel_connect_task(self) -> None:
        task = getattr(self, "_connect_task", None)
        if task is None or task.done():
            return
        self._stall_cancel = True
        task.cancel()
        try:
            await asyncio.wait_for(asyncio.shield(task), timeout=20)
        except (asyncio.CancelledError, TimeoutError):
            pass
        except Exception:
            pass

    async def _handle_connect_stall(self) -> None:
        if self._stall_handling:
            return
        self._stall_handling = True
        try:
            now = time.time()
            redirect_at = CONNECT_STATE.get("redirect_at")
            attempt_at = self._connect_attempt_started_at
            logger.warning(
                "Voice connect stalled: attempt age %.0fs, "
                "redirect age %s, no SESSION_DESCRIPTION; "
                "cancelling connect and escalating",
                now - attempt_at if attempt_at else -1,
                f"{now - redirect_at:.0f}s" if redirect_at else "none",
            )
            await self._cancel_connect_task()
            await self._escalate("connect stall (IP discovery black-holed)")
        finally:
            self._stall_handling = False

    async def _connect_stall_step(self) -> None:
        """Watchdog-driven stall check; runs outside the connect
        lock so it can act while a wedged connect holds it."""
        if self._stall_handling:
            return
        vc = self.guild.voice_client if self.guild is not None else None
        connected = vc is not None and vc.is_connected()
        if connect_stalled(
            time.time(),
            getattr(self, "_connect_attempt_started_at", None),
            CONNECT_STATE.get("redirect_at"),
            CONNECT_STATE.get("session_desc_at"),
            connected,
        ):
            await self._handle_connect_stall()

    async def _escalate_relay_restart(self, reason: str) -> None:
        """Relay upstream session restarted (xray closed the WS
        after its mux pipe died). A bot-only rejoin reuses the
        wedged xray mux state and hangs in IP discovery, so go
        straight to the escalation ladder: fresh relay+xray,
        then rejoin."""
        if self._stall_handling:
            return
        self._stall_handling = True
        try:
            await self._cancel_connect_task()
            await self._escalate(reason)
        finally:
            self._stall_handling = False

    # ------------------------------------------ proxy node failover
    @staticmethod
    def _node_state_path() -> Path:
        return BASE_DIR / ".relay_node.json"

    @staticmethod
    def _proxy_route_active() -> bool:
        """Failover only applies on the proxy route (relay pointed
        at the local xray). On the Cloady route there is no node to
        switch."""
        relay_cfg = CONFIG.get("relay", {})
        if not isinstance(relay_cfg, dict):
            return False
        if not relay_cfg.get("enabled"):
            return False
        if relay_cfg.get("server") != "127.0.0.1":
            return False
        return (BASE_DIR / "proxy-nodes.txt").exists()

    @staticmethod
    def _load_proxy_nodes() -> list[NodeInfo]:
        try:
            text = (BASE_DIR / "proxy-nodes.txt").read_text(encoding="utf-8")
        except Exception:
            return []
        return parse_proxy_nodes(text)

    @staticmethod
    def _node_from_xray_config(nodes: list[NodeInfo]) -> NodeInfo | None:
        """Which node the live xray/config.json points at (matched by
        host+port; credentials in the config are never read out)."""
        try:
            cfg = json.loads(
                (BASE_DIR / "xray" / "config.json").read_text(encoding="utf-8")
            )
            for outbound in cfg.get("outbounds", []):
                if outbound.get("tag") != "proxy":
                    continue
                vnext = outbound["settings"]["vnext"][0]
                host, port = vnext["address"], int(vnext["port"])
                for node in nodes:
                    if node.host == host and node.port == port:
                        return node
        except Exception:
            pass
        return None

    def _load_relay_node_state(self) -> None:
        """Load .relay_node.json, then reconcile with the live xray
        config: a manual node switch (gen_xray_config by hand) wins
        over the state file and is adopted into it."""
        try:
            data = json.loads(self._node_state_path().read_text())
            node = data.get("node")
            self._relay_node = node if isinstance(node, str) else None
            times = [float(t) for t in data.get("switches", [])]
            cutoff = time.time() - NODE_SWITCH_WINDOW
            self._node_switch_times = sorted(t for t in times if t >= cutoff)
        except Exception:
            self._relay_node = None
            self._node_switch_times = []
        try:
            nodes = self._load_proxy_nodes()
            cfg_node = self._node_from_xray_config(nodes) if nodes else None
            if cfg_node is not None and cfg_node.base != self._relay_node:
                logger.info(
                    "Relay node: adopting %s from live xray config "
                    "(state file had %s)",
                    cfg_node.base,
                    self._relay_node,
                )
                self._relay_node = cfg_node.base
                self._save_relay_node_state()
        except Exception:
            logger.exception("Relay node state reconcile failed")

    def _save_relay_node_state(self) -> None:
        try:
            self._node_state_path().write_text(
                json.dumps(
                    {
                        "node": self._relay_node,
                        "switches": self._node_switch_times,
                    }
                )
            )
        except Exception:
            logger.exception("Saving relay node state failed")

    def _current_node(self, nodes: list[NodeInfo]) -> NodeInfo | None:
        """Current node, reconciled with the live xray config (a
        manual switch since startup is adopted)."""
        cfg_node = self._node_from_xray_config(nodes)
        if cfg_node is not None:
            if cfg_node.base != self._relay_node:
                logger.info(
                    "Relay node: adopting %s from live xray config "
                    "(state had %s)",
                    cfg_node.base,
                    self._relay_node,
                )
                self._relay_node = cfg_node.base
                self._save_relay_node_state()
            return cfg_node
        for node in nodes:
            if node.base == self._relay_node:
                return node
        return None

    def _switch_budget_available(self) -> bool:
        cutoff = time.time() - NODE_SWITCH_WINDOW
        self._node_switch_times = [
            t for t in self._node_switch_times if t >= cutoff
        ]
        return len(self._node_switch_times) < NODE_SWITCH_MAX

    def _record_switch(self) -> None:
        self._switch_budget_available()  # prune expired before saving
        self._node_switch_times.append(time.time())
        self._save_relay_node_state()

    async def _probe_node(self, node: NodeInfo) -> bool:
        try:
            return bool(
                await self._node_probe(
                    node.host,
                    node.port,
                    security=node.security,
                    sni=node.sni,
                )
            )
        except Exception:
            return False

    async def _probe_candidates(
        self, candidates: list[NodeInfo]
    ) -> dict[str, bool]:
        if not candidates:
            return {}
        results = await asyncio.gather(
            *(self._probe_node(n) for n in candidates)
        )
        out: dict[str, bool] = {}
        for node, alive in zip(candidates, results):
            out[node.base] = alive
            logger.warning(
                "Node probe: %s -> %s", node.base, "alive" if alive else "DEAD"
            )
        return out

    async def _apply_node_config(self, node: NodeInfo) -> bool:
        """Regenerate xray/config.json for `node` via
        gen_xray_config.py and verify the written config points at
        the node. GEN_DIALER_PROXY=1 keeps the egress-proxy chaining
        the Reality nodes need; the proxy env falls back to the VM
        egress proxy when the bot runs without proxy env vars."""

        def _run() -> subprocess.CompletedProcess:
            env = dict(os.environ)
            env["GEN_DIALER_PROXY"] = "1"
            if not (env.get("https_proxy") or env.get("HTTPS_PROXY")):
                ph, pp = DEFAULT_EGRESS_PROXY
                env["https_proxy"] = f"http://{ph}:{pp}"
            return subprocess.run(
                [sys.executable, str(BASE_DIR / "gen_xray_config.py"), node.base],
                cwd=str(BASE_DIR),
                env=env,
                capture_output=True,
                text=True,
                timeout=30,
            )

        try:
            proc = await asyncio.to_thread(_run)
        except Exception:
            logger.exception("Node switch: gen_xray_config failed to run")
            return False
        if proc.returncode != 0:
            logger.warning(
                "Node switch: gen_xray_config exited %d for %s",
                proc.returncode,
                node.base,
            )
            return False
        applied = self._node_from_xray_config(self._load_proxy_nodes())
        if applied is None or applied.base != node.base:
            logger.warning(
                "Node switch: xray config does not point at %s after gen",
                node.base,
            )
            return False
        logger.warning("Node switch: xray config regenerated for %s", node.base)
        return True

    async def _do_switch_node(
        self,
        target: NodeInfo,
        reason: str,
        *,
        old_name: str,
        suspect: bool,
        rejoin: bool,
    ) -> bool:
        """Switch the relay stack to `target`: record the switch
        (budget counts even if gen fails, so a broken config cannot
        loop), regenerate xray config, persist, restart relay+xray,
        and rejoin voice when asked."""
        self._record_switch()
        logger.warning(
            "Node failover: %s -> %s (%s%s)",
            old_name,
            target.base,
            reason,
            "; current node suspect (TCP-alive but stalling)" if suspect else "",
        )
        if not await self._apply_node_config(target):
            return False
        self._relay_node = target.base
        self._save_relay_node_state()
        await self._restart_relay_stack()
        self._next_connect_at = 0.0
        self._connect_failures = 0
        if rejoin:
            await self.rejoin_voice(
                f"{reason}; node failover {old_name} -> {target.base}"
            )
        return True

    async def _maybe_node_failover(
        self, reason: str, *, suspect: bool = False
    ) -> bool:
        """Probe the current proxy node; fail over to the next
        live node when it is dead (or, with suspect=True, when it
        probes alive but the voice path keeps stalling on it and
        the escalation budget is spent). Returns True when a switch
        handled the escalation."""
        if not getattr(self, "_node_failover_enabled", False):
            return False
        try:
            if not self._proxy_route_active():
                return False
            nodes = self._load_proxy_nodes()
            if not nodes:
                return False
            current = self._current_node(nodes)
            current_alive = False
            if current is not None:
                current_alive = await self._probe_node(current)
                logger.warning(
                    "Node probe: %s (current) -> %s",
                    current.base,
                    "alive" if current_alive else "DEAD",
                )
                if current_alive and not suspect:
                    return False
            if not self._switch_budget_available():
                logger.warning(
                    "Node failover: switch budget exhausted "
                    "(%d in %.0fs); not switching (%s)",
                    len(self._node_switch_times),
                    NODE_SWITCH_WINDOW,
                    reason,
                )
                return False
            candidates = failover_candidates(
                nodes, current.base if current is not None else None
            )
            results = await self._probe_candidates(candidates)
            target = next(
                (n for n in candidates if results.get(n.base)), None
            )
            if target is None:
                logger.warning(
                    "Node failover: no live alternative node (%s)", reason
                )
                return False
            return await self._do_switch_node(
                target,
                reason,
                old_name=current.base if current is not None else "?",
                suspect=suspect and current_alive,
                rejoin=True,
            )
        except Exception:
            logger.exception("Node failover check failed")
            return False

    async def ensure_live_node(self) -> None:
        """Startup node check: if the configured proxy node is
        dead, switch to a live one before the first voice connect
        (xray may already be running the dead node's config, so the
        stack restarts to pick the new one up)."""
        if not getattr(self, "_node_failover_enabled", False):
            return
        try:
            if not self._proxy_route_active():
                return
            nodes = self._load_proxy_nodes()
            if not nodes:
                return
            current = self._current_node(nodes)
            if current is not None:
                alive = await self._probe_node(current)
                logger.warning(
                    "Node probe (startup): %s -> %s",
                    current.base,
                    "alive" if alive else "DEAD",
                )
                if alive:
                    return
            if not self._switch_budget_available():
                logger.warning(
                    "Node failover (startup): switch budget exhausted; "
                    "keeping current node"
                )
                return
            candidates = failover_candidates(
                nodes, current.base if current is not None else None
            )
            results = await self._probe_candidates(candidates)
            target = next(
                (n for n in candidates if results.get(n.base)), None
            )
            if target is None:
                logger.warning(
                    "Node failover (startup): no live node found; "
                    "keeping current config"
                )
                return
            await self._do_switch_node(
                target,
                "startup node check",
                old_name=current.base if current is not None else "?",
                suspect=False,
                rejoin=False,
            )
        except Exception:
            logger.exception("Startup node check failed")

    # ---------------------------------------------------------- queue
    def refill_queue(self) -> None:
        titles = list(CONFIG["playlist"])
        weights = load_track_weights()
        # Weighted sampling with replacement: popular/loved tracks
        # recur sooner; a 12-track cooldown prevents back-to-back
        # repeats of the same song.
        queue: list[str] = []
        recent: list[str] = [self.current_title] if self.current_title else []
        pool = [t for t in titles if _library_file(t) is not None] or titles
        wlist = [weights.get(t, 1.0) for t in pool]
        for _ in range(len(pool)):
            choices = [
                (t, w) for t, w in zip(pool, wlist) if t not in recent[-12:]
            ] or list(zip(pool, wlist))
            total = sum(w for _, w in choices)
            r = random.uniform(0, total)
            picked = choices[-1][0]
            acc = 0.0
            for t, w in choices:
                acc += w
                if r <= acc:
                    picked = t
                    break
            queue.append(picked)
            recent.append(picked)
        self.queue = queue
        logger.info("Queue refilled with %d tracks (weighted)", len(self.queue))

    def next_title(self) -> str:
        if not self.queue:
            self.refill_queue()
        # Prefer library-downloaded tracks (2026-12-03): live resolve
        # is flaky tonight, local files always play. Order within the
        # library subset stays queue order (shuffled at refill).
        for i, title in enumerate(self.queue):
            if _library_file(title) is not None:
                return self.queue.pop(i)
        return self.queue.pop(0)

    # ---------------------------------------------------------- DAVE encrypt state
    def _voice_client(self):  # noqa: ANN202
        if self.vc is not None:
            return self.vc
        if self.guild is not None:
            return self.guild.voice_client
        return None

    def _conn(self):  # noqa: ANN202
        vc = self._voice_client()
        return getattr(vc, "_connection", None) if vc is not None else None

    def _sess_can_encrypt(self) -> bool:
        """Real encryptor state (davey session.can_encrypt), not the
        ready flag discord.py's can_encrypt checks."""
        conn = self._conn()
        if conn is None:
            return False
        if getattr(conn, "dave_protocol_version", 0) == 0:
            return True  # DAVE not in use; plain opus is correct
        sess = getattr(conn, "dave_session", None)
        if sess is None:
            return False
        try:
            if sess.can_encrypt:
                return True
        except Exception:
            return False
        # Passthrough (downgrade window): plain opus is accepted.
        try:
            uid = bot.user.id if bot.user else None
            return bool(uid and sess.can_passthrough(uid))
        except Exception:
            return False

    def _test_encrypt(self) -> bool:
        """Actually encrypt one silence frame through davey. Advances
        the sender ratchet by one generation (equivalent to one lost
        packet for receivers), so call it to confirm, not in a hot
        loop."""
        conn = self._conn()
        if conn is None:
            return False
        if getattr(conn, "dave_protocol_version", 0) == 0:
            return True
        sess = getattr(conn, "dave_session", None)
        if sess is None:
            return False
        try:
            sess.encrypt_opus(OPUS_SILENCE)
            return True
        except Exception:
            return False

    def encryption_works(self) -> bool:
        return self._sess_can_encrypt() and self._test_encrypt()

    @property
    def _encrypt_episodes(self) -> int:
        now = time.time()
        with self._encrypt_lock:
            return len([t for t in self._encrypt_episode_times if now - t < 600])

    def _note_encrypt_failure(self, why: str) -> None:
        """Record an encrypt failure (safe from the player thread).

        The state flags (pause/guard semantics) always flip, but
        failure *accounting* — the ladder clock and breaker episodes
        — only accumulates while a human is in the channel. Alone,
        MLS cannot complete, and counting alone-time made the ladder
        churn reinits that poisoned the server-side transition state
        (2026-12-02 rejoin-silence bug)."""
        first = False
        humans = self._humans_present()
        with self._encrypt_lock:
            if self._encrypt_state_ok:
                first = True
                self._encrypt_state_ok = False
            if humans and self._encrypt_fail_since is None:
                now = time.time()
                self._encrypt_fail_since = now
                self._encrypt_episode_times = [
                    t for t in self._encrypt_episode_times if now - t < 600
                ]
                self._encrypt_episode_times.append(now)
            self._encrypt_failed.set()
        if first:
            logger.warning(
                "DAVE encryption failing (%s); pausing playback and recovering",
                why,
            )

    def _note_encrypt_ok(self) -> None:
        recovered_for = None
        with self._encrypt_lock:
            if not self._encrypt_state_ok:
                recovered_for = time.time() - (self._encrypt_fail_since or time.time())
            self._encrypt_state_ok = True
            self._encrypt_fail_since = None
            self._encrypt_failed.clear()
            self._encrypt_last_ok_at = time.time()
        if recovered_for is not None:
            logger.info(
                "DAVE encryption recovered after %.0fs", recovered_for
            )
        if self._auto_paused:
            self._auto_paused = False
            vc = self._voice_client()
            if vc is not None and vc.is_paused() and not self.paused:
                vc.resume()
                logger.info("Resumed track after DAVE encrypt recovery")

    def _human_count(self) -> int:
        """Non-bot members in our voice channel (voice-state based)."""
        vc = self._voice_client()
        channel = getattr(vc, "channel", None) if vc is not None else None
        members = getattr(channel, "members", None) if channel else None
        if not members:
            return 0
        return sum(1 for m in members if not getattr(m, "bot", False))

    def _humans_present(self) -> bool:
        return self._human_count() > 0

    def _dave_wedged(self, sess) -> bool:  # noqa: ANN001
        """ready=True but epoch=0 / status=pending / can_encrypt
        False: transition 0 was prepared with no MLS group state to
        execute against, and the server never resends EXECUTE(0)
        (2026-12-02 09:17-09:20: execute_transition(0) -> False in a
        loop while the human sat in silence). Only a fresh voice
        join (MLS_WELCOME / MLS_ANNOUNCE_COMMIT_TRANSITION) recovers
        this state; executing (0) locally never will."""
        if sess is None:
            return False
        try:
            if not sess.ready:
                return False
        except Exception:
            return False
        if getattr(sess, "epoch", None) != 0:
            return False
        if not _dave_status_name(sess).endswith("pending"):
            return False
        return not self._sess_can_encrypt()

    def _execute_pending_transitions(self, conn, skip_initial: bool) -> bool:  # noqa: ANN001
        """Rung 1: signal prepared/initial transitions to the davey
        session. Returns True if encryption demonstrably works now.
        While wedged, transition 0 is skipped: executing it is the
        useless False-loop this fix removes."""
        candidates = ([] if skip_initial else [0]) + [
            t
            for t in list(getattr(conn, "dave_pending_transitions", {}))
            if t != 0
        ]
        for tid in candidates:
            _dave_execute_session(conn, tid, "encrypt-recovery")
        return self.encryption_works()

    async def _rejoin_for_encrypt(self, reason: str) -> None:
        """Shared tail of every encrypt-driven rejoin (breaker,
        wedge, join-recovery timeout): hold the current track for
        replay, reset the ladder clocks, take the fresh-join path."""
        self._last_rejoin_try = time.time()
        if self.current_title:
            self._replay_title = self.current_title
        self._auto_paused = False
        with self._encrypt_lock:
            self._encrypt_episode_times = []
            self._encrypt_fail_since = time.time()
        self._last_execute_try = 0.0
        self._last_reinit_try = 0.0
        self._join_recovery_deadline = None
        self._join_recovery_consumed = True
        self._wedge_since = None
        await self.rejoin_voice(reason)

    async def _start_join_recovery(self) -> None:
        """A human just joined our channel. If MLS is not
        encryptable, send one fresh key package and give
        proposals/commit/welcome JOIN_RECOVERY_WINDOW seconds to
        bring the session to active+encrypt_ok; the recovery step
        rejoins voice on timeout. At most one window per join
        event; a human leaving mid-window cancels it."""
        if self._join_recovery_consumed or self._join_recovery_deadline is not None:
            return
        async with self._recovery_lock:
            if (
                self._join_recovery_consumed
                or self._join_recovery_deadline is not None
            ):
                return
            vc = self._voice_client()
            conn = self._conn()
            if vc is None or conn is None or not vc.is_connected():
                return
            if self._sess_can_encrypt():
                # Healthy at join time; nothing to recover. Later
                # failures belong to the wedge/breaker paths.
                self._join_recovery_consumed = True
                return
            self._join_recovery_deadline = time.time() + JOIN_RECOVERY_WINDOW
            logger.info(
                "Human joined with MLS not encryptable; join recovery: "
                "fresh key package, %.0fs window",
                JOIN_RECOVERY_WINDOW,
            )
            try:
                await conn.reinit_dave_session()
            except Exception:
                logger.exception("join-recovery reinit_dave_session failed")
            self._last_reinit_try = time.time()

    def _on_humans_gone(self) -> None:
        """Last human left: MLS cannot complete alone. Stop the
        ladder clock and cancel any join-recovery window so
        alone-time never churns reinits or poisons the server-side
        transition state. discord.py's PREPARE_EPOCH key package
        (sent on the leave) stays as the alone-time state."""
        with self._encrypt_lock:
            self._encrypt_fail_since = None
            self._encrypt_episode_times = []
        self._join_recovery_deadline = None
        self._join_recovery_consumed = False
        self._wedge_since = None
        logger.info(
            "Alone in voice; MLS recovery paused (no reinit/breaker churn)"
        )

    async def _encryption_recovery_step(self) -> None:
        """One throttled rung of the encrypt recovery ladder.

        The ladder only runs with >=1 human in the channel: MLS
        cannot complete while the bot is alone (it needs another
        member's commit/welcome), and alone-time reinits invalidate
        the server-side pending transition, wedging the session for
        the next human who joins (2026-12-02 rejoin-silence bug).
        Alone-time just waits; discord.py's PREPARE_EPOCH key
        package is the alone-time state.

        With humans present, in order: join-recovery window (fresh
        key package already sent at join; rejoin on timeout) ->
        wedge rejoin (ready/epoch0/pending) -> execute pending
        transitions -> reinit MLS -> circuit-breaker rejoin."""
        if self._recovery_lock.locked():
            return
        async with self._recovery_lock:
            if self.encryption_works():
                self._note_encrypt_ok()
                if self._join_recovery_deadline is not None:
                    logger.info("Join recovery succeeded; MLS active")
                    self._join_recovery_deadline = None
                    self._join_recovery_consumed = True
                self._wedge_since = None
                return
            vc = self._voice_client()
            conn = self._conn()
            if vc is None or conn is None or not vc.is_connected():
                return
            if not self._humans_present():
                # Alone: no reinit, no breaker, no failure churn.
                # Cancel any join window (human left mid-window).
                self._join_recovery_deadline = None
                self._wedge_since = None
                return
            now = time.time()
            fail_for = now - (self._encrypt_fail_since or now)
            sess = getattr(conn, "dave_session", None)
            wedged = self._dave_wedged(sess)
            if wedged:
                if self._wedge_since is None:
                    self._wedge_since = now
                    logger.warning(
                        "DAVE wedge detected (ready=True epoch=0 "
                        "pending, can_encrypt=False); watching %.0fs",
                        WEDGE_REJOIN_AFTER,
                    )
            else:
                self._wedge_since = None
            # Join-recovery window: one fresh key package was sent
            # when the human joined. While it is open, only nudge
            # prepared transitions (another reinit would invalidate
            # in-flight proposals); on timeout take the proven
            # fresh-join path.
            if self._join_recovery_deadline is not None:
                if now >= self._join_recovery_deadline:
                    if now - self._last_rejoin_try >= ENCRYPT_REJOIN_MIN_GAP:
                        logger.warning(
                            "Join recovery timed out (%.0fs window, "
                            "still not encryptable); rejoining voice "
                            "for a fresh MLS join flow",
                            JOIN_RECOVERY_WINDOW,
                        )
                        await self._rejoin_for_encrypt(
                            "join recovery timeout"
                        )
                    return
                if now - self._last_execute_try >= 10:
                    self._last_execute_try = now
                    if self._execute_pending_transitions(
                        conn, skip_initial=wedged
                    ):
                        self._note_encrypt_ok()
                        logger.info("Join recovery succeeded; MLS active")
                        self._join_recovery_deadline = None
                        self._join_recovery_consumed = True
                        self._wedge_since = None
                return
            # Wedge: executing transition 0 loops False forever and
            # the server never resends EXECUTE(0); rejoin instead.
            if (
                wedged
                and self._wedge_since is not None
                and now - self._wedge_since > WEDGE_REJOIN_AFTER
            ):
                if now - self._last_rejoin_try >= ENCRYPT_REJOIN_MIN_GAP:
                    logger.warning(
                        "DAVE wedge persisted %.0fs with humans "
                        "present; rejoining voice with fresh MLS "
                        "session",
                        now - self._wedge_since,
                    )
                    await self._rejoin_for_encrypt(
                        "dave wedge ready/epoch0/pending"
                    )
                return
            # Rung 1: execute any prepared/initial transitions
            # (skipping id 0 while wedged — see _dave_wedged).
            if now - self._last_execute_try >= 10:
                self._last_execute_try = now
                if self._execute_pending_transitions(
                    conn, skip_initial=wedged
                ):
                    self._note_encrypt_ok()
                    self._wedge_since = None
                    return
            # Rung 2: reinit the MLS session (resends our key
            # package). Keep this slow: reinit invalidates any
            # in-flight proposals/commit for the previous key
            # package. Skipped while wedged: the wedge path above
            # rejoins, and a reinit would only churn the poisoned
            # transition state further.
            if (
                not wedged
                and fail_for > 45
                and now - self._last_reinit_try >= 60
            ):
                self._last_reinit_try = now
                logger.warning(
                    "DAVE encrypt failing for %.0fs; reinit MLS session",
                    fail_for,
                )
                try:
                    await conn.reinit_dave_session()
                except Exception:
                    logger.exception("reinit_dave_session failed")
                if self.encryption_works():
                    self._note_encrypt_ok()
                    self._wedge_since = None
                    return
            # Rung 3 (circuit breaker): 3 failure episodes in 10 min,
            # or one episode over 60s -> full voice rejoin, fresh
            # MLS. Humans are guaranteed present here (alone-time
            # returned above): alone, rejoining fixes nothing and
            # just churns gateway voice sessions (the 2026-12-02
            # 4006 incident started with an alone-time rejoin
            # disconnecting a healthy voice connection).
            breaker = fail_for > 60 or self._encrypt_episodes >= 3
            if breaker and now - self._last_rejoin_try >= 120:
                logger.warning(
                    "DAVE encrypt breaker tripped (episodes=%d fail_for=%.0fs); "
                    "rejoining voice with fresh MLS session",
                    self._encrypt_episodes,
                    fail_for,
                )
                await self._rejoin_for_encrypt("encrypt breaker")

    async def _wait_encryptable(self, timeout: float = 300.0) -> bool:
        """Gate: do not start a track until encryption demonstrably
        works (session.can_encrypt + a real test encrypt)."""
        start = time.time()
        last_test = 0.0
        while not bot.is_closed():
            vc = self._voice_client()
            if vc is None or not vc.is_connected():
                if not await self.ensure_connected():
                    await asyncio.sleep(5)
                    if time.time() - start > timeout:
                        return False
                    continue
                vc = self._voice_client()
            if self._sess_can_encrypt():
                if time.time() - last_test >= 5:
                    last_test = time.time()
                    if self._test_encrypt():
                        self._note_encrypt_ok()
                        return True
                    self._note_encrypt_failure("test encrypt failed at gate")
            else:
                self._note_encrypt_failure("gate: session.can_encrypt False")
            await self._encryption_recovery_step()
            if time.time() - start > timeout:
                return False
            await asyncio.sleep(2)
        return False

    async def encrypt_monitor(self) -> None:
        """Watch real encryptor state; pause on failure, drive the
        recovery ladder, resume when encryption works again."""
        while not bot.is_closed():
            try:
                await asyncio.sleep(2)
                vc = self._voice_client()
                if vc is None or not vc.is_connected():
                    continue
                self.vc = vc
                humans = self._humans_present()
                if humans and not self._humans_were_present:
                    # A member just joined: MLS can now complete.
                    # Alone-time was never counted against the ladder
                    # (failure accounting is humans-gated), so just
                    # open the join-recovery window: one fresh key
                    # package, JOIN_RECOVERY_WINDOW seconds for
                    # proposals/commit/welcome, rejoin on timeout.
                    self._last_execute_try = 0.0
                    logger.info(
                        "Member present in voice; MLS recovery window reset"
                    )
                    await self._start_join_recovery()
                elif not humans and self._humans_were_present:
                    # Last human left: stop the ladder clock and
                    # cancel any join-recovery window.
                    self._on_humans_gone()
                self._humans_were_present = humans
                if self._sess_can_encrypt():
                    if not self._encrypt_state_ok or self._encrypt_failed.is_set():
                        if self._test_encrypt():
                            self._note_encrypt_ok()
                        else:
                            self._note_encrypt_failure(
                                "test encrypt failed despite can_encrypt"
                            )
                    # Decay the breaker after 5 healthy minutes.
                    if (
                        self._encrypt_state_ok
                        and time.time() - self._encrypt_last_ok_at > 300
                    ):
                        with self._encrypt_lock:
                            self._encrypt_episode_times = []
                else:
                    self._note_encrypt_failure("session.can_encrypt False")
                    if vc.is_playing() and not self.paused:
                        vc.pause()
                        self._auto_paused = True
                        logger.warning(
                            "Paused track %r for DAVE encrypt recovery",
                            self.current_title,
                        )
                if not self._encrypt_state_ok:
                    await self._encryption_recovery_step()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Encrypt monitor error")

    # ---------------------------------------------------------- playback
    def _after(self, error: Exception | None) -> None:
        if error is not None:
            if _is_encrypt_error(error):
                # Never burn the queue on encrypt failure: replay the
                # same track once encryption recovers.
                logger.warning(
                    "Playback hit DAVE encrypt failure (%s); "
                    "holding %r for replay after recovery",
                    error,
                    self.current_title,
                )
                self._note_encrypt_failure(f"playback error: {error}")
                if self.current_title:
                    self._replay_title = self.current_title
                self._auto_paused = False
            else:
                logger.error("Playback error: %s", error)
                if time.time() - self._track_started_at < 5:
                    self._fast_fail_count += 1
                    if self._fast_fail_count >= 3:
                        self._burn_guard_until = time.time() + 30
                        self._fast_fail_count = 0
                        logger.warning(
                            "3 fast playback failures; cooling down 30s "
                            "instead of burning the queue"
                        )
                else:
                    self._fast_fail_count = 0
        else:
            self._fast_fail_count = 0
        loop = getattr(self, "_loop", None)
        try:
            if loop is not None:
                loop.call_soon_threadsafe(self._track_done.set)
            else:
                bot.loop.call_soon_threadsafe(self._track_done.set)
        except Exception:
            self._track_done.set()

    async def play_one(self) -> None:
        title = self._replay_title or self.next_title()
        self._replay_title = None
        # Gate before resolving: alone in voice, MLS cannot complete
        # and encryption stays pending by design, so resolving first
        # only hammers YouTube (up to 30 yt-dlp attempts per track
        # walk, plus prefetch) for a track that cannot play yet. The
        # churn keeps the VM egress IP bot-checked -- 2026-12-02
        # evening every candidate failed with "Sign in to confirm
        # you're not a bot" / IncompleteRead while the channel sat
        # empty and the player looped resolve walks back to back.
        # Wait for encryptable first; resolve only when playback can
        # actually start. The held title is preserved for replay, so
        # the queue is untouched while waiting.
        if not await self._wait_encryptable():
            self._replay_title = title
            logger.warning(
                "Encryption still not working; holding %r for replay", title
            )
            if not getattr(self, "_np_standby_shown", False):
                self._np_standby_shown = True
                asyncio.create_task(_np_set_standby())
            await asyncio.sleep(5)
            return
        self._np_standby_shown = False
        logger.info("Gate passed; resolving %r", title)
        url, resolved, duration = await resolve_track(title)
        logger.info("Resolved %r -> %r (%ss)", title, resolved, duration)
        source = discord.PCMVolumeTransformer(
            discord.FFmpegPCMAudio(
                url,
                before_options=FFMPEG_BEFORE if url.startswith("http") else "",
                options=FFMPEG_OPTS,
            ),
            volume=float(CONFIG["volume"]),
        )
        self.current_title = title
        self.current_resolved = resolved
        self.started_at = time.time()
        self._track_started_at = time.time()
        self.paused = False
        self._track_done.clear()
        self._loop = asyncio.get_running_loop()
        assert self.vc is not None
        self.vc.play(source, after=self._after)
        logger.info("Now playing: %s (%s, %ss)", title, resolved, duration)
        asyncio.create_task(post_now_playing(title))
        # Warm the cache for the next track so the gap between songs is short.
        if self.queue:
            asyncio.create_task(self._prefetch(self.queue[0]))
        await self._track_done.wait()

    async def _prefetch(self, title: str) -> None:
        try:
            await resolve_track(title)
        except Exception:
            logger.warning("Prefetch failed for %r (will retry at play time)", title)

    async def run(self) -> None:
        """Main loop: connect, play forever, recover from anything."""
        while not bot.is_closed():
            try:
                if not await self.ensure_connected():
                    logger.warning(
                        "Not connected; retrying in %.0fs", self._backoff
                    )
                    await asyncio.sleep(self._backoff)
                    self._backoff = min(self._backoff * 2, 60.0)
                    continue
                assert self.vc is not None
                if self.vc.is_playing() or self.vc.is_paused():
                    await asyncio.sleep(2)
                    continue
                cooldown = self._burn_guard_until - time.time()
                if cooldown > 0:
                    await asyncio.sleep(min(cooldown, 5))
                    continue
                await self.play_one()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("Player loop error; backing off")
                await asyncio.sleep(self._backoff)
                self._backoff = min(self._backoff * 2, 60.0)

    # ---------------------------------------------------------- controls
    def skip(self) -> bool:
        # A user skip cancels any encrypt-recovery replay of this track.
        self._replay_title = None
        self._auto_paused = False
        if self.vc and (self.vc.is_playing() or self.vc.is_paused()):
            self.vc.stop()
            return True
        return False

    def pause(self) -> bool:
        if self.vc and self.vc.is_playing():
            self.vc.pause()
            self.paused = True
            return True
        if self.vc and self.vc.is_paused():
            # Already auto-paused for encrypt recovery; the user now
            # owns the pause, so recovery must not auto-resume.
            self.paused = True
            return True
        return False

    def resume(self) -> bool:
        if self.vc and self.vc.is_paused():
            self.paused = False
            self._auto_paused = False
            self.vc.resume()
            return True
        return False

    def reshuffle(self) -> None:
        random.shuffle(self.queue)

    def now_playing_text(self) -> str:
        if not self.current_title:
            return "还没开始放歌，稍等一下 🎵"
        elapsed = int(time.time() - self.started_at)
        if self._auto_paused:
            state = "⏳ 加密恢复中，稍等一下"
        elif self.paused:
            state = "⏸️ 已暂停"
        else:
            state = "▶️ 正在播放"
        return (
            f"{state}：**aespa - {self.current_title}**"
            f"（{elapsed // 60}:{elapsed % 60:02d}）\n"
            f"队列里还剩 {len(self.queue)} 首，播完自动洗牌重来"
        )


player = Player()


def _is_encrypt_error(exc: BaseException | None) -> bool:
    if exc is None:
        return False
    text = str(exc)
    return "Failed to encrypt" in text or "NotReady" in text


def _fallback_packet(vc) -> bytes:  # noqa: ANN001
    """Transport-encrypted silence packet, built like
    VoiceClient._get_voice_packet but skipping DAVE. Keeps the
    player thread alive while playback is auto-paused for encrypt
    recovery (DAVE clients drop it, which is fine: we are paused)."""
    header = bytearray(12)
    header[0] = 0x80
    header[1] = 0x78
    struct.pack_into(">H", header, 2, vc.sequence)
    struct.pack_into(">I", header, 4, vc.timestamp)
    struct.pack_into(">I", header, 8, vc.ssrc)
    return getattr(vc, "_encrypt_" + vc.mode)(header, OPUS_SILENCE)


def _pause_for_encrypt(vc) -> None:  # noqa: ANN001
    try:
        if vc.is_playing():
            vc.pause()
            player._auto_paused = True
    except Exception:
        pass


def _install_encrypt_guard() -> None:
    """Stop DAVE NotReady from killing the player thread.

    discord.py checks session.ready before calling encrypt_opus, but
    davey's encryptor has its own can_encrypt state; ready=True with
    can_encrypt=False (seen after voice reconnects / epoch
    transitions) makes encrypt_opus raise "Failed to encrypt:
    NotReady", which used to end the track and burn the queue.
    Here: detect it, pause the track, emit silence, and let the
    async recovery ladder fix MLS; playback resumes in place."""
    orig = discord.VoiceClient._get_voice_packet

    def wrapper(self, data):  # noqa: ANN001, ANN202
        conn = self._connection
        sess = getattr(conn, "dave_session", None)
        version = getattr(conn, "dave_protocol_version", 0)
        if sess is not None and version != 0:
            try:
                can = bool(sess.can_encrypt)
            except Exception:
                can = False
            if not can:
                passthrough = False
                try:
                    uid = self.user.id if self.user else None
                    passthrough = bool(uid and sess.can_passthrough(uid))
                except Exception:
                    passthrough = False
                if not passthrough:
                    player._note_encrypt_failure(
                        "session.can_encrypt False at packet time"
                    )
                    _pause_for_encrypt(self)
                    try:
                        return _fallback_packet(self)
                    except Exception:
                        raise RuntimeError(
                            "Failed to encrypt: NotReady (fallback failed)"
                        ) from None
        try:
            return orig(self, data)
        except Exception as exc:
            if _is_encrypt_error(exc):
                player._note_encrypt_failure(f"encrypt raised: {exc}")
                _pause_for_encrypt(self)
                try:
                    return _fallback_packet(self)
                except Exception:
                    raise RuntimeError(
                        "Failed to encrypt: NotReady (fallback failed)"
                    ) from None
            raise

    discord.VoiceClient._get_voice_packet = wrapper
    logger.info("DAVE encrypt guard installed")


_install_encrypt_guard()

# ---------------------------------------------------------------- diagnostics
# Verify the plaintext opus stream (post-encode, pre-transport-encryption)
# actually decodes to loud audio, and log DAVE/encryption state. Added
# 2026-12-02 while debugging "speaking ring but silent" reports.
_DIAG = {"n": 0, "ok": 0, "peak": 0, "tocs": {}}
try:
    import ctypes as _ct

    _opus_lib = _ct.CDLL(ctypes.util.find_library("opus"))
    _opus_lib.opus_decoder_create.restype = _ct.c_void_p
    _opus_lib.opus_decoder_create.argtypes = [_ct.c_int, _ct.c_int, _ct.POINTER(_ct.c_int)]
    _opus_lib.opus_decode.argtypes = [_ct.c_void_p, _ct.c_char_p, _ct.c_int, _ct.POINTER(_ct.c_int16), _ct.c_int, _ct.c_int]
    _opus_lib.opus_decode.restype = _ct.c_int
    _diag_err = _ct.c_int(0)
    _diag_dec = _opus_lib.opus_decoder_create(48000, 2, _ct.byref(_diag_err))
    _diag_pcm = (_ct.c_int16 * (960 * 2))()
except Exception:
    _opus_lib = None
    logger.exception("Diagnostics opus decoder unavailable")


def _diag_check_opus(data: bytes) -> None:
    if _opus_lib is None or not data:
        return
    _DIAG["n"] += 1
    _DIAG["tocs"][data[0]] = _DIAG["tocs"].get(data[0], 0) + 1
    if _DIAG["n"] % 250 == 1:
        n = _opus_lib.opus_decode(_diag_dec, data, len(data), _diag_pcm, 960, 0)
        if n > 0:
            _DIAG["ok"] += 1
            _DIAG["peak"] = max(_DIAG["peak"], max(abs(x) for x in _diag_pcm[: n * 2]))
        if _DIAG["n"] % 1000 == 1:
            top_tocs = sorted(_DIAG["tocs"].items(), key=lambda kv: -kv[1])[:4]
            logger.info(
                "DIAG opus checked=%d decode_ok=%d peak=%d top_tocs=%s",
                _DIAG["n"],
                _DIAG["ok"],
                _DIAG["peak"],
                [(hex(k), v) for k, v in top_tocs],
            )


def _install_diag() -> None:
    for name in (
        "_encrypt_xsalsa20_poly1305",
        "_encrypt_xsalsa20_poly1305_lite",
        "_encrypt_xsalsa20_poly1305_suffix",
        "_encrypt_aead_xchacha20_poly1305_rtpsize",
    ):
        orig = getattr(discord.VoiceClient, name, None)
        if orig is None:
            continue

        def make_wrapper(fn):
            def wrapper(self, header, data):  # noqa: ANN001
                try:
                    _diag_check_opus(data)
                except Exception:
                    pass
                return fn(self, header, data)

            return wrapper

        setattr(discord.VoiceClient, name, make_wrapper(orig))
    logger.info("Diagnostics opus checker installed")


_install_diag()


def _dave_status_name(sess) -> str:  # noqa: ANN001
    """Lowercase davey SessionStatus name ("pending", "active", ...)
    for enum or string statuses; "" when unknown."""
    status = getattr(sess, "status", None)
    name = getattr(status, "name", None)
    if isinstance(name, str):
        return name.lower()
    return str(status).lower() if status is not None else ""


def _dave_execute_session(state, transition_id: int, why: str) -> bool:  # noqa: ANN001
    """Signal a prepared DAVE transition to the davey session.

    Returns True if the session executed the transition. Safe to call
    when the session has no group state yet (returns False)."""
    sess = getattr(state, "dave_session", None)
    if sess is None:
        return False
    try:
        executed = bool(sess.execute_transition(transition_id))
    except Exception:
        logger.exception("davey execute_transition(%s) failed", transition_id)
        return False
    if not executed:
        # Prepare may have been missed (e.g. welcome arrived before the
        # prepare was signaled); prepare once and retry.
        try:
            version = getattr(state, "dave_protocol_version", 1) or 1
            sess.prepare_transition(transition_id, version)
            executed = bool(sess.execute_transition(transition_id))
        except Exception:
            logger.exception(
                "davey prepare+execute_transition(%s) failed", transition_id
            )
    logger.info(
        "DAVE session execute_transition(%s) via %s -> %s ready=%s epoch=%s status=%s",
        transition_id,
        why,
        executed,
        getattr(sess, "ready", "?"),
        getattr(sess, "epoch", "?"),
        getattr(sess, "status", "?"),
    )
    return executed


def _patch_dave_signaling() -> None:
    """discord.py 2.7.1 never signals the davey session on DAVE
    transitions (see the "In the future, the session should be signaled
    too" comment in VoiceConnectionState._execute_transition), so
    session.ready stays False and plain opus is sent; DAVE clients
    drop it -> green ring but silence.

    Signal the session the way libdave expects:
    - PREPARE_TRANSITION(id, version): session.prepare_transition.
      For id 0 with version > 0, do NOT execute yet: discord.py
      executes id 0 immediately at prepare time, before the MLS
      welcome/commit has been processed, so the execute returns False
      and nothing ever executes id 0 again (no TRANSITION_READY is
      sent for id 0, so the server never sends EXECUTE_TRANSITION(0)).
      The session then sits at epoch>=1 / status active / ready False
      forever. Instead, execute id 0 locally right after the welcome
      or commit for id 0 is processed.
    - EXECUTE_TRANSITION(id): session.execute_transition(id).
    """
    import struct as _struct

    from discord.gateway import DiscordVoiceWebSocket
    from discord.voice_state import VoiceConnectionState

    orig_execute = VoiceConnectionState._execute_transition

    async def patched_execute(self, transition_id: int) -> None:  # noqa: ANN001
        await orig_execute(self, transition_id)
        _dave_execute_session(self, transition_id, "execute_transition")

    VoiceConnectionState._execute_transition = patched_execute

    orig_reinit = VoiceConnectionState.reinit_dave_session

    async def patched_reinit(self) -> None:  # noqa: ANN001
        await orig_reinit(self)
        sess = getattr(self, "dave_session", None)
        logger.info(
            "DAVE session (re)init: version=%s epoch=%s status=%s (key package sent)",
            getattr(self, "dave_protocol_version", "?"),
            getattr(sess, "epoch", "?") if sess else "-",
            getattr(sess, "status", "?") if sess else "-",
        )

    VoiceConnectionState.reinit_dave_session = patched_reinit

    orig_ready = DiscordVoiceWebSocket.send_transition_ready

    async def patched_ready(self, transition_id: int):  # noqa: ANN001
        logger.info("DAVE TRANSITION_READY sent id=%s", transition_id)
        await orig_ready(self, transition_id)

    DiscordVoiceWebSocket.send_transition_ready = patched_ready

    orig_received = DiscordVoiceWebSocket.received_message

    async def patched_received(self, msg) -> None:  # noqa: ANN001
        op = msg.get("op")
        data = msg.get("d") or {}
        state = self._connection
        sess = getattr(state, "dave_session", None)
        if op == DiscordVoiceWebSocket.DAVE_PREPARE_TRANSITION and sess is not None:
            transition_id = data["transition_id"]
            version = data["protocol_version"]
            logger.info(
                "DAVE PREPARE_TRANSITION id=%s version=%s", transition_id, version
            )
            state.dave_pending_transitions[transition_id] = version
            try:
                sess.prepare_transition(transition_id, version)
            except Exception:
                logger.exception("davey prepare_transition failed")
            if transition_id == 0 and version > 0:
                # Initial transition: executed locally once the MLS
                # welcome/commit for id 0 has been processed (see the
                # binary-message patch below). Executing now, before
                # MLS completes, wedges the session.
                await self._hook(self, msg)
                return
            if version == 0:
                try:
                    sess.set_passthrough_mode(True, 120)
                except Exception:
                    logger.exception("davey set_passthrough_mode failed")
            await self.send_transition_ready(transition_id)
            await self._hook(self, msg)
            return
        if op == DiscordVoiceWebSocket.DAVE_EXECUTE_TRANSITION:
            logger.info(
                "DAVE EXECUTE_TRANSITION id=%s", data.get("transition_id")
            )
        elif op == DiscordVoiceWebSocket.DAVE_PREPARE_EPOCH:
            logger.info(
                "DAVE PREPARE_EPOCH epoch=%s version=%s",
                data.get("epoch"),
                data.get("protocol_version"),
            )
        elif op == DiscordVoiceWebSocket.SESSION_DESCRIPTION:
            logger.info(
                "Voice SESSION_DESCRIPTION dave_version=%s",
                data.get("dave_protocol_version"),
            )
            CONNECT_STATE["session_desc_at"] = time.time()
        await orig_received(self, msg)

    DiscordVoiceWebSocket.received_message = patched_received

    orig_binary = DiscordVoiceWebSocket.received_binary_message

    async def patched_binary(self, msg: bytes) -> None:  # noqa: ANN001
        op = msg[2] if len(msg) > 2 else None
        state = self._connection
        logger.info("DAVE binary op=%s len=%d", op, len(msg))
        await orig_binary(self, msg)
        sess = getattr(state, "dave_session", None)
        if sess is None:
            return
        if op == DiscordVoiceWebSocket.MLS_EXTERNAL_SENDER:
            logger.info("DAVE MLS_EXTERNAL_SENDER set")
        elif op == DiscordVoiceWebSocket.MLS_PROPOSALS:
            logger.info(
                "DAVE MLS_PROPOSALS processed: ready=%s epoch=%s status=%s",
                getattr(sess, "ready", "?"),
                getattr(sess, "epoch", "?"),
                getattr(sess, "status", "?"),
            )
        elif op in (
            DiscordVoiceWebSocket.MLS_WELCOME,
            DiscordVoiceWebSocket.MLS_ANNOUNCE_COMMIT_TRANSITION,
        ):
            transition_id = _struct.unpack_from(">H", msg, 3)[0]
            name = (
                "MLS_WELCOME"
                if op == DiscordVoiceWebSocket.MLS_WELCOME
                else "MLS_ANNOUNCE_COMMIT_TRANSITION"
            )
            logger.info(
                "DAVE %s transition=%s processed: ready=%s epoch=%s status=%s",
                name,
                transition_id,
                getattr(sess, "ready", "?"),
                getattr(sess, "epoch", "?"),
                getattr(sess, "status", "?"),
            )
            if (
                transition_id == 0
                and getattr(sess, "epoch", None) is not None
                and not getattr(sess, "can_encrypt", False)
            ):
                # Transition 0 has no TRANSITION_READY/EXECUTE roundtrip;
                # execute it locally now that MLS group state exists.
                # Gate on can_encrypt, not ready: the MLS_WELCOME path
                # lands at ready=True / epoch=1 / active with
                # can_encrypt=False (2026-12-14 ae-restart wedge,
                # bots-only room, ladder humans-gated so nothing else
                # executed it), while the commit path lands
                # ready=False. Executing an already executed
                # transition just returns False.
                await state._execute_transition(0)
                logger.info(
                    "DAVE initial transition executed after %s: ready=%s epoch=%s can_encrypt=%s",
                    name,
                    getattr(sess, "ready", "?"),
                    getattr(sess, "epoch", "?"),
                    getattr(state, "can_encrypt", "?"),
                )

    DiscordVoiceWebSocket.received_binary_message = patched_binary
    logger.info("DAVE signaling patch installed")


_patch_dave_signaling()

def _patch_voice_ws_connect() -> None:
    """Voice gateway WS connects (*.discord.media) intermittently
    stall through the VM proxy tap (aiohttp ConnectionTimeoutError
    after ~30s, observed 2026-12-02). discord.py's handshake retry
    only covers ConnectionClosed, not connect timeouts, so retry
    the WS connect itself with a longer budget. IDENTIFY has not
    been sent yet at this layer, so reusing the session is safe;
    if the session expired meanwhile, the IDENTIFY gets a 4006
    and discord.py's reconnect loop re-mints a fresh one."""
    import aiohttp
    from discord.gateway import DiscordClientWebSocketResponse
    from discord.http import HTTPClient

    orig = HTTPClient.ws_connect

    def voice_session(self):  # noqa: ANN001, ANN202
        # Dedicated session: discord.py's session caps the connect
        # phase at ~30s (sock_connect), which the proxy tap
        # sometimes exceeds. Give voice connects a 60s budget.
        sess = getattr(self, "_voice_ws_session", None)
        if sess is None or sess.closed:
            sess = aiohttp.ClientSession(
                connector=aiohttp.TCPConnector(limit=0),
                ws_response_class=DiscordClientWebSocketResponse,
                timeout=aiohttp.ClientTimeout(
                    total=180, sock_connect=60, sock_read=60
                ),
                cookie_jar=aiohttp.DummyCookieJar(),
            )
            self._voice_ws_session = sess
        return sess

    async def patched(self, url: str, *, compress: int = 0):  # noqa: ANN001, ANN202
        if "discord.media" not in url:
            return await orig(self, url, compress=compress)
        session = voice_session(self)
        last_exc: Exception | None = None
        # Voice signaling route (2026-12-03): http-in ONLY, no
        # direct fallback. Direct dials to c-*.discord.media each
        # trigger a runtime egress approval card (per host:port,
        # unbounded gateway hostnames -- 10+ cards on 2026-12-02/03;
        # the owner asked for a guarantee they stop). The direct
        # fallback bought nothing: voice UDP rides the same xray
        # process, so if http-in is down the relay is down too and
        # a direct WS alone cannot restore playback. Desktop-join
        # DAVE over http-in verified 3s (06:47 HKT); the earlier
        # http-in DAVE failures were iPhone-client MLS blocks.
        paths = [os.environ.get("LOCAL_PROXY", "http://127.0.0.1:10809")] * 3
        for attempt, proxy in enumerate(paths):
            try:
                ws = await session.ws_connect(
                    url,
                    proxy_auth=None if proxy else self.proxy_auth,
                    proxy=proxy if proxy else self.proxy,
                    max_msg_size=0,
                    timeout=aiohttp.ClientWSTimeout(ws_close=30.0),
                    autoclose=False,
                    headers={"User-Agent": self.user_agent},
                    compress=compress,
                )
                logger.info(
                    "Voice WS connected via %s",
                    "proxy http-in" if proxy else "direct",
                )
                return ws
            except (
                aiohttp.ServerConnectionError,
                TimeoutError,
                OSError,
            ) as exc:
                last_exc = exc
                logger.warning(
                    "Voice WS connect attempt %d failed (%s); retrying",
                    attempt + 1,
                    exc,
                )
                await asyncio.sleep(1)
        assert last_exc is not None
        raise last_exc

    HTTPClient.ws_connect = patched  # type: ignore[method-assign]
    logger.info("Voice WS connect patch installed")


_patch_voice_ws_connect()

# Voice gateway debug (DAVE/MLS flow) into bot.log.
# NOTE: gateway DEBUG logs voice tokens/secret keys; keep it OFF in
# steady state. Re-enable temporarily only when debugging MLS.
# for _name in ("discord.gateway", "discord.voice_state", "discord.voice_client"):
#     _lg = logging.getLogger(_name)
#     _lg.setLevel(logging.DEBUG)
#     _lg.addHandler(_file_handler)
#     _lg.propagate = False


async def watchdog() -> None:
    """Belt-and-suspenders: if voice drops, rejoin within ~10s."""
    while not bot.is_closed():
        try:
            await asyncio.sleep(10)
            if player.guild is None:
                continue
            # Connect-stall check runs before the lock check: a
            # wedged connect holds the lock, and only cancelling
            # it + restarting the relay stack recovers.
            await player._connect_stall_step()
            if RELAY_STATE.get("restarted"):
                RELAY_STATE["restarted"] = False
                if time.time() < player._relay_restart_suppress_until:
                    # Our own escalation kill caused this flag
                    # (relay control EOF); the escalation path is
                    # already handling recovery.
                    continue
                await player._escalate_relay_restart(
                    "relay session restarted; fresh IP discovery"
                )
                continue
            vc = player.guild.voice_client
            if vc is None or not vc.is_connected():
                if player._connect_lock.locked():
                    # A connect/rejoin is already in flight; do not
                    # queue another one behind it.
                    continue
                logger.warning("Watchdog: voice disconnected, rejoining")
                await player.ensure_connected()
            elif vc is not None:
                # Periodic voice-state diagnostics (DAVE / encryption mode).
                try:
                    conn = vc._connection  # noqa: SLF001
                    _ds = getattr(conn, "dave_session", None)
                    _members = (
                        ",".join(
                            f"{m.display_name}{'B' if m.bot else ''}"
                            for m in vc.channel.members
                        )
                        if vc.channel
                        else "-"
                    )
                    logger.info(
                        "DIAG voice mode=%s dave_version=%s dave_session=%s dave_ready=%s can_encrypt=%s sess_can_encrypt=%s encrypt_ok=%s episodes=%d epoch=%s status=%s users=%s members=[%s] humans=%d dave_downgraded=%s gw=%s endpoint=%s:%s discovered=%s:%s",
                        getattr(conn, "mode", "?"),
                        getattr(conn, "dave_protocol_version", "?"),
                        _ds is not None,
                        getattr(_ds, "ready", "?") if _ds else "-",
                        getattr(conn, "can_encrypt", "?"),
                        (getattr(_ds, "can_encrypt", "?") if _ds else "-"),
                        player._encrypt_state_ok,
                        player._encrypt_episodes,
                        getattr(_ds, "epoch", "?") if _ds else "-",
                        getattr(_ds, "status", "?") if _ds else "-",
                        (len(_ds.get_user_ids()) if _ds else "-"),
                        _members,
                        player._human_count(),
                        getattr(conn, "dave_downgraded", "?"),
                        getattr(conn, "endpoint", "?"),
                        getattr(conn, "endpoint_ip", "?"),
                        getattr(conn, "voice_port", "?"),
                        getattr(conn, "ip", "?"),
                        getattr(conn, "port", "?"),
                    )
                    # DAVE recovery is driven by the encrypt monitor +
                    # the shared ladder in Player (keyed off the real
                    # session.can_encrypt, not the ready flag). The
                    # watchdog only nudges the same ladder as a
                    # backstop; throttles/lock make double-driving safe.
                    try:
                        if not player._sess_can_encrypt():
                            player._note_encrypt_failure(
                                "watchdog: session.can_encrypt False"
                            )
                            await player._encryption_recovery_step()
                    except Exception:
                        logger.exception("DAVE nudge failed")
                except Exception:
                    logger.exception("DIAG voice state read failed")
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Watchdog error")


# ---------------------------------------------------------------- events


# ---------------------------------------------------------------- track weights
WEIGHTS_PATH = BASE_DIR / "weights.json"
_weights_cache: dict = {}
_weights_mtime: float = 0.0


def _weight_from_views(views: float) -> float:
    import math

    w = 0.6 + 0.55 * math.log10(views / 1_000_000 + 1)
    return max(0.6, min(3.2, w))


def load_track_weights() -> dict:
    """Effective weights: popularity (YouTube views) x community love."""
    global _weights_cache, _weights_mtime
    try:
        mtime = WEIGHTS_PATH.stat().st_mtime
    except OSError:
        return {}
    if mtime != _weights_mtime:
        try:
            raw = json.loads(WEIGHTS_PATH.read_text(encoding="utf-8"))
            eff = {}
            for title, info in raw.items():
                w = _weight_from_views(float(info.get("views", 0)))
                love = min(int(info.get("love", 0)), 30)
                eff[title] = w * (1 + love * 0.05)
            _weights_cache = eff
            _weights_mtime = mtime
        except Exception:
            logger.exception("weights load failed")
    return _weights_cache


def add_track_love(title: str, hearts: int) -> None:
    if hearts <= 0:
        return
    try:
        raw = {}
        if WEIGHTS_PATH.exists():
            raw = json.loads(WEIGHTS_PATH.read_text(encoding="utf-8"))
        entry = raw.setdefault(title, {"views": 0, "love": 0})
        entry["love"] = int(entry.get("love", 0)) + hearts
        WEIGHTS_PATH.write_text(
            json.dumps(raw, ensure_ascii=False, indent=1), encoding="utf-8"
        )
        logger.info("Love +%d for %s (total %d)", hearts, title, entry["love"])
    except Exception:
        logger.exception("add_track_love failed")


# ---------------------------------------------------------------- now playing post
NP_STATE_PATH = BASE_DIR / ".np_state.json"
_np_current_title: str | None = None


async def _np_set_standby() -> None:
    """NP message while the gate holds playback (empty channel).

    Audit 2026-12-08: the NP message kept saying 正在播放 for 18h
    while playback was held waiting for a listener. Show standby
    instead; the next real play reposts via post_now_playing."""
    channel_id = CONFIG.get("np_channel_id")
    if not channel_id:
        return
    try:
        channel = bot.get_channel(int(channel_id))
        if channel is None or not NP_STATE_PATH.exists():
            return
        msg_id = json.loads(NP_STATE_PATH.read_text(encoding="utf-8")).get("msg_id")
        if not msg_id:
            return
        msg = await channel.fetch_message(int(msg_id))
        await msg.edit(
            content=(
                "🎵 **待机中**：进 🎵・ae Music 就开播 💜\n"
                "24 小时歌单随时待命，有人来听就继续放"
            )
        )
    except Exception:
        logger.exception("NP standby edit failed")


async def post_now_playing(title: str) -> None:
    """Keep one editable message in the NP channel with the current track.

    Hearts (❤️/💜) left on the message while a song plays are counted
    as community love for that song and boost its future play weight.
    """
    global _np_current_title
    channel_id = CONFIG.get("np_channel_id")
    if not channel_id:
        return
    try:
        channel = bot.get_channel(int(channel_id))
        if channel is None:
            return
        text = (
            f"🎵 **正在播放**：aespa — {title}\n"
            "喜欢这首就点 ❤️，点得越多，以后播得越勤 💜"
        )
        msg_id = None
        if NP_STATE_PATH.exists():
            msg_id = json.loads(NP_STATE_PATH.read_text(encoding="utf-8")).get("msg_id")
        if msg_id:
            try:
                msg = await channel.fetch_message(int(msg_id))
                if _np_current_title and _np_current_title != title:
                    hearts = 0
                    for reaction in msg.reactions:
                        if str(reaction.emoji) in ("❤️", "💜"):
                            hearts += reaction.count
                    if hearts:
                        add_track_love(_np_current_title, hearts)
                    # Delete and repost so the NP message always sits at
                    # the bottom of the channel instead of being buried
                    # under newer messages.
                    try:
                        await msg.delete()
                    except Exception:
                        pass
                    msg = await channel.send(text)
                    NP_STATE_PATH.write_text(
                        json.dumps({"msg_id": msg.id}), encoding="utf-8"
                    )
                    _np_current_title = title
                    return
                await msg.edit(content=text)
                _np_current_title = title
                return
            except Exception:
                pass
        msg = await channel.send(text)
        NP_STATE_PATH.write_text(json.dumps({"msg_id": msg.id}), encoding="utf-8")
        _np_current_title = title
    except Exception:
        logger.exception("NP post failed")



async def _already_posted_today(channel, needle: str) -> bool:
    """Idempotency guard: True if the bot already posted `needle` today (HKT)."""
    import datetime as _dt

    try:
        today = _dt.datetime.now(
            _dt.timezone(_dt.timedelta(hours=8))
        ).date()
        async for m in channel.history(limit=20):
            if m.author.id != bot.user.id:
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



WEVERSE_STATE_PATH = Path(__file__).with_name(".weverse_live_state.json")
WEVERSE_UA = "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)"


def _weverse_fetch(url: str) -> str:
    import http.client as _hc
    import time as _t
    import urllib.request as _u

    proxy = os.environ.get("https_proxy", "")
    opener = _u.build_opener(
        _u.ProxyHandler({"http": proxy, "https": proxy})
    )
    last_exc: Exception | None = None
    for attempt in range(3):
        req = _u.Request(
            url,
            headers={"User-Agent": WEVERSE_UA, "Accept-Encoding": "identity"},
        )
        try:
            with opener.open(req, timeout=20) as resp:
                return resp.read().decode("utf-8", "ignore")
        except _hc.IncompleteRead as e:
            # Proxy sometimes truncates the chunked body; the SSR live
            # links sit near the top, so partial HTML is usually enough.
            if e.partial:
                return e.partial.decode("utf-8", "ignore")
            last_exc = e
        except Exception as e:  # noqa: BLE001 - retry transient fetch errors
            last_exc = e
        _t.sleep(2 * (attempt + 1))
    raise last_exc  # type: ignore[misc]


def _weverse_latest_lives() -> list[dict]:
    """Newest-first [{seq, live_id, title, url}] from the public SSR list."""
    import re as _re

    html = _weverse_fetch("https://weverse.io/aespa/live")
    out = []
    for seq, live_id, title in _re.findall(
        r'href="https://weverse\.io/aespa/live/(\d+)-(\d+)"[^>]*>([^<]*)</a>',
        html,
    ):
        out.append(
            {
                "seq": seq,
                "live_id": live_id,
                "title": title.strip() or "Weverse LIVE",
                "url": f"https://weverse.io/aespa/live/{seq}-{live_id}",
            }
        )
    return out


def _weverse_live_status(url: str) -> dict:
    """{live: bool, artist: str, start: str} from detail-page JSON-LD."""
    import datetime as _dt
    import re as _re

    html = _weverse_fetch(url)
    live = False
    start = ""
    m = _re.search(r'"@type":"BroadcastEvent"[^}]*\}', html)
    if m:
        blob = m.group(0)
        sm = _re.search(r'"startDate":"([^"]+)"', blob)
        em = _re.search(r'"endDate":"([^"]+)"', blob)
        start = sm.group(1) if sm else ""
        if not em:
            live = True
        else:
            end = _dt.datetime.fromisoformat(em.group(1).replace("Z", "+00:00"))
            live = end > _dt.datetime.now(_dt.timezone.utc)
    artist = ""
    am = _re.search(r'og:description" content="[^"]*?-\s*([A-Za-z ]+)"', html)
    if am:
        artist = am.group(1).strip().title()
    if not artist:
        nm = _re.search(r'"name":"(WINTER|KARINA|GISELLE|NINGNING)"', html)
        if nm:
            artist = nm.group(1).title()
    return {"live": live, "artist": artist, "start": start}


async def _weverse_set_live_chat(open_: bool) -> None:
    ch_id = CONFIG.get("live_chat_channel_id")
    if not ch_id or player.guild is None:
        return
    channel = player.guild.get_channel(int(ch_id))
    if channel is None:
        return
    try:
        await channel.set_permissions(
            player.guild.default_role, send_messages=open_
        )
    except Exception:
        logger.exception("Weverse live-chat permission toggle failed")


async def weverse_live_loop() -> None:
    """Poll Weverse aespa LIVE every 3 min; alert + unlock chat on air."""
    while True:
        try:
            state = {}
            if WEVERSE_STATE_PATH.exists():
                state = json.loads(
                    WEVERSE_STATE_PATH.read_text(encoding="utf-8")
                )
            lives = await asyncio.get_event_loop().run_in_executor(
                None, _weverse_latest_lives
            )
            if lives:
                top = lives[0]
                status = await asyncio.get_event_loop().run_in_executor(
                    None, _weverse_live_status, top["url"]
                )
                if status["live"] and state.get("live_id") != top["live_id"]:
                    artist = status["artist"] or "aespa"
                    role_id = CONFIG.get("live_role_id")
                    mention = f"<@&{role_id}> " if role_id else ""
                    text = (
                        f"📺 {mention}**{artist} 开播啦！**\n"
                        f"🎬 {top['title']}\n"
                        f"👉 直播链接：{top['url']}\n"
                        f"📺 直播通知已解锁，一起去 📺・直播通知 实时尖叫～"
                    )
                    # Record first so a restart cannot double-ping; if
                    # sending fails, roll back so the next round retries.
                    WEVERSE_STATE_PATH.write_text(
                        json.dumps(
                            {"live_id": top["live_id"], "on_air": True}
                        ),
                        encoding="utf-8",
                    )
                    try:
                        for key in (
                            "signal_channel_id",
                            "live_chat_channel_id",
                        ):
                            cid = CONFIG.get(key)
                            if cid and player.guild is not None:
                                ch = player.guild.get_channel(int(cid))
                                if ch is not None and not (
                                    await _already_posted_today(
                                        ch, top["url"]
                                    )
                                ):
                                    await ch.send(
                                        text,
                                        allowed_mentions=discord.AllowedMentions(
                                            roles=True
                                        ),
                                    )
                    except Exception:
                        WEVERSE_STATE_PATH.write_text(
                            json.dumps(state), encoding="utf-8"
                        )
                        raise
                    await _weverse_set_live_chat(True)
                    logger.info("Weverse live alert sent: %s", top["live_id"])
                elif not status["live"] and state.get("on_air"):
                    await _weverse_set_live_chat(False)
                    cid = CONFIG.get("live_chat_channel_id")
                    if cid and player.guild is not None:
                        ch = player.guild.get_channel(int(cid))
                        if ch is not None:
                            await ch.send(
                                "📺 本场直播结束啦，直播通知重新锁定。回放去 Weverse 看～"
                            )
                    state = {"live_id": state.get("live_id"), "on_air": False}
                    WEVERSE_STATE_PATH.write_text(
                        json.dumps(state), encoding="utf-8"
                    )
                    logger.info("Weverse live ended: %s", state["live_id"])
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Weverse live loop error")
        await asyncio.sleep(60)


TG_STATE_PATH = Path(__file__).with_name(".tg_relay_state.json")
# Telegram channel username -> (display label, Discord channel ID).
# Channel IDs are zeroed in this public copy: set your own.
TG_SOURCES = {
    "aespa_karina_sm": ("💙 Karina", 0),
    "aespa_giselle_sm": ("🌙 Giselle", 0),
    "aespa_winter_sm": ("⭐ Winter", 0),
    "aespa_ningning_sm": ("🦋 Ningning", 0),
    "aespa_sm": ("💜 aespa", 0),
    # 2026-12-12 the owner: more sources for member channels.
    # aespaupdate4 (36k subs, EN update feed) routed by member hashtag;
    # aespabubble4 (11k subs) bubble updates -> kiss-n-tell.
    "aespaupdate4": ("💜 aespa", 0),
    "aespabubble4": ("💜 aespa", 0),
}
# Multi-member sources: route each post to the member channel whose
# hashtag it carries; no member hashtag -> the TG_SOURCES default.
TG_ROUTES = {
    "aespaupdate4": [
        ("#KARINA", "💙 Karina", 0),
        ("#GISELLE", "🌙 Giselle", 0),
        ("#WINTER", "⭐ Winter", 0),
        ("#NINGNING", "🦋 Ningning", 0),
    ],
}
# Sources shared by several artists: relay only posts matching these.
TG_FILTERS = {}
TG_COLORS = {}


def _tg_fetch_posts(username: str) -> list[dict]:
    import html as _html
    import re as _re

    proxy = os.environ.get("https_proxy", "")
    page = ""
    last_exc: Exception | None = None
    # Primary: requests/urllib3. Plain urllib through the egress proxy
    # gets its connection closed mid-body on these pages (declared
    # Content-Length ~90KB, EOF at 16-81KB, verified 2026-12-05),
    # and an IncompleteRead partial silently drops the page tail --
    # which is where the newest posts live (karina partial max id
    # 31886 vs real 31900; aespa_sm partial had zero posts).
    # requests fetches the full page reliably.
    try:
        import requests as _rq

        resp = _rq.get(
            f"https://t.me/s/{username}",
            proxies={"http": proxy, "https": proxy},
            headers={"User-Agent": "Mozilla/5.0"},
            timeout=20,
        )
        resp.raise_for_status()
        page = resp.text
    except Exception as e:  # noqa: BLE001 - fall back to urllib below
        last_exc = e
    if not page:
        import urllib.request as _u

        opener = _u.build_opener(
            _u.ProxyHandler({"http": proxy, "https": proxy})
        )
        for _attempt in range(3):
            req = _u.Request(
                f"https://t.me/s/{username}",
                headers={
                    "User-Agent": "Mozilla/5.0",
                    "Accept-Encoding": "identity",
                },
            )
            try:
                page = (
                    opener.open(req, timeout=20)
                    .read()
                    .decode("utf-8", "ignore")
                )
                break
            except Exception as e:  # noqa: BLE001 - proxy truncation etc.
                import http.client as _hc

                if isinstance(e, _hc.IncompleteRead) and e.partial:
                    page = e.partial.decode("utf-8", "ignore")
                    break
                last_exc = e
    if not page:
        raise last_exc  # type: ignore[misc]
    posts = []
    for block in _re.split(r"tgme_widget_message_wrap", page)[1:]:
        mid = _re.search(rf'data-post="{username}/(\d+)"', block)
        if not mid:
            continue
        tm = _re.search(
            r'tgme_widget_message_text[^>]*>(.*?)</div>', block, _re.S
        )
        text = ""
        if tm:
            raw = _re.sub(r"<br\s*/?>", "\n", tm.group(1))
            # Preserve external link URLs (telegra.ph translations,
            # Instagram posts...): stripping tags alone silently drops
            # the href, so "перевод здесь" lost its link (2026-12-07
            # audit). Hashtag (?q=) and t.me attribution links keep
            # only their visible text.
            def _anchor(m: _re.Match) -> str:
                href, inner = m.group(1), m.group(2)
                inner_text = _re.sub(r"<[^>]+>", "", inner)
                if (
                    href.startswith("http")
                    and "t.me" not in href
                    and href not in inner_text
                ):
                    return f"{inner_text} {href}"
                return inner_text

            raw = _re.sub(
                r'<a[^>]*href="([^"]+)"[^>]*>(.*?)</a>',
                _anchor,
                raw,
                flags=_re.S,
            )
            text = _html.unescape(_re.sub(r"<[^>]+>", "", raw)).strip()
            text = _re.sub(r"[▫️⟢◇◆•]{2,}", "", text)
            text = _re.sub(r"\s*⟢?\s*@aespa_\w+", "", text).strip()
        photos = []
        for ph in _re.findall(
            r'tgme_widget_message_photo_wrap[^>]*background-image:url\(\'([^\']+)\'\)',
            block,
        ):
            if "telesco.pe" in ph and ph not in photos:
                photos.append(ph)
        videos = []
        for vd in _re.findall(r'<video[^>]*src="([^"]+)"', block):
            vd = _html.unescape(vd)
            if "telesco.pe" in vd and vd not in videos:
                videos.append(vd)
        posts.append(
            {
                "id": int(mid.group(1)),
                "text": text,
                "photos": photos[:10],
                "videos": videos[:3],
                "url": f"https://t.me/{username}/{mid.group(1)}",
                # Rich-message / unsupported-media posts render in the
                # web widget as "Please open Telegram to view this
                # post" with no text or media URLs (2026-12-07:
                # aespa_sm/124349 relayed as an empty placeholder).
                # Flag them for the Telethon fallback path.
                "unsupported": (
                    "text_not_supported_wrap" in block
                    or "message_media_not_supported_label" in block
                ),
            }
        )
    return posts


# --- TG translation proper-noun protection (2026-12-07) -------------------
# the owner caught a relayed Winter Weverse playlist where machine translation
# destroyed every song/artist name (NASA -> 美国宇航局, ICU -> 重症监护室,
# Priority -> 优先, 태연 -> 泰妍). Rule: song titles, artist names, album /
# work titles are NEVER translated. _tg_protect swaps them for ZZQ<n>QZZ
# placeholders (verified to survive Google and Bing MT untouched) before
# translating, then _tg_restore puts the originals back.

# Russian transliterations used by the TG fan channels -> canonical name.
_TG_RU_TERMS = {
    "винтер": "Winter",
    "карина": "Karina",
    "карины": "Karina",
    "карине": "Karina",
    "карину": "Karina",
    "жизель": "Giselle",
    "жизели": "Giselle",
    "ниннин": "Ningning",
    "эспа": "aespa",
    "эспы": "aespa",
    "веверс": "Weverse",
    "бабл": "Bubble",
    "баббл": "Bubble",
    "твиттер": "Twitter",
    "инстаграм": "Instagram",
    "инста": "Instagram",
    "тикток": "TikTok",
    "ютуб": "YouTube",
    "спотифай": "Spotify",
    "куланг": "Coupang",
    "купанг": "Coupang",
    "тэён": "Taeyeon",
    "тэёна": "Taeyeon",
    "нин": "Ningning",
    "эри": "Aeri",
    "сары бустани": "Sarah Boustani",
    "сара бустани": "Sarah Boustani",
    # inflected forms (2026-12-07 audit)
    "винтера": "Winter",
    "винтеру": "Winter",
    "винтером": "Winter",
    "кариной": "Karina",
    "жизелью": "Giselle",
    "эспой": "aespa",
    "минджон": "Minjeong",
    "джимин": "Jimin",
    "юдзимин": "Yu Jimin",
    "чат гпт": "ChatGPT",
    "чатгпт": "ChatGPT",
    "чата gpt": "ChatGPT",
    "чат gpt": "ChatGPT",
    "гпт": "GPT",
    "хеллоу китти": "Hello Kitty",
    "поньоток": "Ponyotok",
    "поньотока": "Ponyotok",
    "марвел": "Marvel",
    "мстители: судный день": "Avengers: Doomsday",
    "мстители": "Avengers",
    "крис хемсворт": "Chris Hemsworth",
    "крис эванс": "Chris Evans",
    "тор": "Thor",
}

# Korean member names -> canonical forms used in Chinese posts.
# (Other Korean artist names stay Korean per the keep-original rule.)
_TG_KO_TERMS = {
    "윈터": "Winter",
    "카리나": "Karina",
    "지젤": "Giselle",
    "닝닝": "Ningning",
    "에스파": "aespa",
    "김민정": "旼炡",
    "민정": "旼炡",
    "지민정": "Jiminjeong",
    "유지민": "Yu Jimin",
    "닝이줘": "Ning Yizhuo",
    "우치나가 애리": "Aeri Uchinaga",
}

# Names/titles kept exactly as written (matched case-insensitively,
# restored with the original casing from the post).
_TG_KEEP_TERMS = (
    # group & members
    "aespa", "Karina", "Giselle", "Winter", "Ningning", "naevis", "nævis",
    "KWANGYA", "SMTOWN", "SMCU",
    "윈터", "카리나", "지젤", "닝닝", "에스파",
    # Korean artist names (keep Korean originals, never sinicize)
    "태연", "최강창민", "백예린", "카더가든", "크러쉬", "콜드", "넬", "리즈",
    # Korean song titles seen in relayed posts (2026-12-07 audit)
    "기억을 걷는 시간", "그대 작은 나의 세상이 되어", "내 머리가 나빠서",
    "체포하겠어", "와르르",
    # frequent artists / collaborators
    "Taeyeon", "Max Changmin", "Changmin", "ILLIT", "BIGBANG", "2NE1",
    "SS501", "NELL", "Yerin Baek", "Billie Eilish", "Justin Bieber",
    "Ariana Grande", "Shawn Mendes", "Stephanie Poetri", "Kendrick Lamar",
    "Daniel Caesar", "Brandy", "Victoria Monét", "Victoria Monet",
    "Mac Ayres", "Rachael Yamagata", "DEAN", "FKJ", "Adéla",
    "Car, the Garden", "Crush", "Colde", "IVE", "Jiminjeong",
    "TOKiMONSTA", "Flo Milli", "Becky G", "G-DRAGON", "Anderson .Paak",
    "Ty Dolla $ign", "Jacob Collier", "Chris Martin", "Red Velvet",
    "GOT the beat", "BOL4", "BANG YEDAM", "YESUNG", "SOYEON",
    "Yim Siwan", "j-hope", "BTS", "BLACKPINK", "TWICE", "NewJeans",
    "LE SSERAFIM", "Stray Kids", "SEVENTEEN", "NCT", "Red Velvet",
    # platforms / media / brands
    "Weverse", "TikTok", "YouTube", "Instagram", "Spotify", "Bubble",
    "Twitter", "Coupang", "GQ", "Netflix", "Melon", "Hanteo",
    "Circle Chart", "Apple Music", "YouTube Music", "Billboard",
    "Music Bank", "Inkigayo", "Music Core", "Show Champion", "The Show",
    "M Countdown", "Gayo Daejeon", "Gayo Daejejeon", "SBS", "KBS", "MBC",
    "Mnet", "FNS", "Vogue", "Elle", "W Korea", "Dazed", "Nylon",
    "Marie Claire", "Cosmopolitan", "Rolling Stone", "Chanel",
    "Boucheron", "Bvlgari", "Prada", "Gucci", "Dior", "Cartier", "Loewe",
    "Versace", "Givenchy", "Balenciaga", "Miu Miu", "Gentle Monster",
    "Tamburins", "Louis Vuitton", "Saint Laurent",
    # well-known titles not necessarily in the local library files
    "Kiss and Tell", "Kiss N Tell", "Speed of Summer", "NASA",
    "birds of a feather", "I love you 3000", "Santa Tell Me",
    "Love Again", "Hear Me Out", "Heart Pt. 6", "Something to Feel",
    "Aeri", "Looks Can Kill", "Bang Bang", "Bansanka", "The Body",
    "Sarah Boustani", "Coupang Play", "Hello Kitty",
    # member real names / variants (2026-12-07 audit)
    "Jiminjeong", "Kim Minjeong", "Minjeong", "Yu Jimin", "Ning Yizhuo",
    "Aeri Uchinaga", "김민정", "지민정", "유지민", "민정", "닝이줘",
    "우치나가 애리", "æspa", "SYNK", "COMPLæXITY", "ChatGPT", "GPT",
    "Marvel", "Avengers", "Chris Hemsworth", "Chris Evans", "Thor",
    "C-bar", "Maison Boucheron",
    # IVE members (Liz source posts name them)
    "Wonyoung", "Yujin", "Gaeul", "Leeseo", "장원영", "안유진", "가을",
    "이서", "아이브",
    # SM family / frequent mentions
    "BoA", "TVXQ", "SHINee", "EXO", "f(x)", "Hearts2Hearts", "RIIZE",
    "NCT WISH", "WayV", "Super Junior", "Girls' Generation", "소녀시대",
    "Knowing Bros", "Running Man", "Radio Star", "Amazing Saturday",
    "You Quiz on the Block", "아는 형님",
    # single-word titles, unambiguous in fan-post context (lowercase safe)
    "supernova", "whiplash", "armageddon", "licorice", "switchblade",
    "aenergy", "byeb4hello", "skrr", "keychain", "fangirl", "lollipop",
    "dopamine", "camouflage", "serenade", "prologue", "tornado", "bahama",
    "lemonade", "thirsty", "lingo", "spicy", "shakin'", "bored!",
)

# Case-sensitive terms (uppercase fandom names that collide with words,
# plus capitalized single-word song/album titles from the library --
# 2026-12-07 audit: these previously relied on the Latin-run heuristic
# and were translated inside English prose lines).
_TG_KEEP_TERMS_CS = (
    "MY", "Liz", "ICU", "UP",
    "ATTITUDE", "Armageddon", "BAHAMA", "BLUE", "BYEB4HELLO", "Bite",
    "Bored!", "Camouflage", "Dopamine", "Drama", "Drift", "Fangirl",
    "Flowers", "Forever", "Girls", "ICONIC", "Iconic", "Illusion", "Jet",
    "Keychain", "LEMONADE", "Licorice", "Lingo", "Lips", "Lollipop",
    "Melody", "Mine", "NOBODY", "Nobody", "Priority", "Prologue", "Roll",
    "SHAKIN'", "Savage", "Serenade", "Skrr", "Spark", "Spicy",
    "Supernova", "Switchblade", "Thirsty", "Tornado", "Voyage", "WDA",
    "WYA", "Whiplash", "YOLO", "Zoo", "aenergy",
)

_TG_EN_STOP = {
    "the", "a", "an", "and", "or", "of", "to", "in", "on", "at", "by",
    "for", "with", "is", "are", "was", "were", "be", "been", "it", "its",
    "this", "that", "these", "those", "i", "you", "he", "she", "we",
    "they", "my", "your", "her", "his", "our", "their", "me", "him",
    "us", "them", "not", "no", "so", "but", "if", "when", "what", "who",
    "how", "all", "any", "more", "most", "other", "some", "such", "only",
    "own", "same", "than", "too", "very", "just", "about", "into",
    "over", "after", "before", "between", "through", "during", "each",
    "few", "both", "under", "again", "once", "here", "there", "why",
    "now", "out", "up", "down", "off", "am", "do", "does", "did", "done",
    "get", "got", "let", "make", "made", "take", "see", "say", "says",
    "said", "go", "goes", "come", "know", "think", "feel", "look",
    "want", "need", "love", "loves", "loved", "like", "good", "great",
    "new", "first", "last", "long", "way", "day", "man", "thing",
    "woman", "life", "child", "world", "school", "state", "family",
    "student", "group", "country", "problem", "hand", "part", "place",
    "case", "week", "company", "system", "program", "question", "work",
    "government", "number", "night", "point", "home", "water", "room",
    "mother", "area", "money", "story", "fact", "month", "lot", "right",
    "study", "book", "eye", "job", "word", "business", "issue", "side",
    "kind", "head", "house", "service", "friend", "father", "power",
    "hour", "game", "line", "end", "member", "law", "car", "city",
    "community", "name", "team", "minute", "idea", "kid", "body",
    "information", "back", "parent", "face", "others", "level",
    "office", "door", "health", "person", "art", "war", "history",
    "party", "result", "change", "morning", "reason", "research",
    "girl", "boy", "moment", "air", "teacher", "force", "education",
    "song", "songs", "music", "live", "show", "video", "photo",
    "photos", "update", "updates", "today", "yesterday", "tomorrow",
    "please", "thank", "thanks", "hello", "hi", "yes", "ok", "okay",
    "really", "much", "many", "well", "also", "even", "still", "already",
    "always", "never", "ever", "every", "one", "two", "three", "will",
    "would", "can", "could", "has", "have", "had", "from", "as", "an",
}

_TG_TITLE_CACHE: list[str] | None = None


def _tg_title_terms() -> list[str]:
    """Multi-word song/album titles from the local library data files."""
    global _TG_TITLE_CACHE
    if _TG_TITLE_CACHE is not None:
        return _TG_TITLE_CACHE
    titles: set[str] = set()
    base = Path(__file__).parent
    try:
        w = json.loads((base / "weights.json").read_text(encoding="utf-8"))
        titles.update(w.keys())
    except Exception:  # noqa: BLE001
        pass
    try:
        d = json.loads(
            (base / "discography.json").read_text(encoding="utf-8")
        )
        for card in d.get("cards", []):
            titles.add(card.get("album", ""))
            titles.update(card.get("tracks", []))
    except Exception:  # noqa: BLE001
        pass
    out = []
    for t in titles:
        t = re.sub(r"\s*\([^)]*\)\s*$", "", str(t)).replace(" ★", "").strip()
        if " " in t and len(t) >= 4:
            out.append(t)
    _TG_TITLE_CACHE = sorted(out, key=len, reverse=True)
    return _TG_TITLE_CACHE


def _tg_protect(text: str) -> tuple[str, list[str], set[int]]:
    """Swap proper nouns for ZZQ<n>QZZ placeholders before MT.

    Returns (protected_text, store, full_line_indices)."""
    store: list[str] = []
    full_line: set[int] = set()

    def stash(s: str) -> str:
        store.append(s)
        return f"ZZQ{len(store) - 1}QZZ"

    lines = text.split("\n")
    for i, ln in enumerate(lines):
        # Playlist / tracklist lines: "00:00 - title - artist" stay verbatim.
        if re.match(r"\s*\d{1,3}:\d{2}(:\d{2})?\s*[-–—]", ln):
            lines[i] = stash(ln.strip())
            full_line.add(len(store) - 1)
    text = "\n".join(lines)

    # URLs, mentions, hashtags.
    text = re.sub(
        r"https?://\S+|@[\w.]+|#[\w]+",
        lambda m: stash(m.group(0)),
        text,
    )
    # Russian transliterations -> canonical English names. Runs BEFORE
    # quote protection so quoted Russian work titles («мстители: судный
    # день») map to their canonical title instead of being stashed raw.
    for ru, canon in sorted(
        _TG_RU_TERMS.items(), key=lambda kv: len(kv[0]), reverse=True
    ):
        text = re.sub(
            rf"(?<!\w){re.escape(ru)}(?!\w)",
            lambda m, c=canon: stash(c),
            text,
            flags=re.IGNORECASE,
        )
    # Korean member names -> canonical forms (particle-aware).
    _KO_PARTICLES_EARLY = (
        "가|는|이|을|를|의|와|과|도|에|에서|으로|로|에게|한테|부터|까지|"
        "처럼|보다|만|이나|나|이랑|랑|하고|께|께서|이다|입니다|예요|이에요|"
        "였다|합니다|해요|했어요|해서|하면|지만|는데|은데|거든|니까|으니까|"
        "어서|아서|여서|도록|려고|으려고|면서|으며|면|으면|야|이야|요|죠|"
        "네|군|구나|다|니다|습니다|세요|게|겠|겠다|겠어요|겠죠|겠네|겠군|"
        "겠구나|겠지|은|인|일|임|뿐|조차|마저|밖에|대로|만큼|마다|씩|"
        "에게서|한테서|으로부터|로부터|에게로|한테로|으로의|로의|"
        "와의|과의|에서의|에의|으로서|로서|으로써|로써|이에|예|이여|여|"
        "이시|시|셔|셨어요|셨|실|심|신|시는|시네|시죠|세요|셔서|시며|"
        "시면|시면서|시지만|시는데|시거든|시니까|시어서|시도록|시려고|"
        "시면서|시으며|시면|시야|시요|시죠|시네|시군|시구나|시다|십니다|"
        "시세요|시게|시겠|시겠다|시겠어요|시겠죠|시겠네|시겠군|시겠구나|"
        "시겠지"
    )
    for ko, canon in sorted(
        _TG_KO_TERMS.items(), key=lambda kv: len(kv[0]), reverse=True
    ):
        text = re.sub(
            rf"(?<!\w){re.escape(ko)}"
            rf"(?=(?:{_KO_PARTICLES_EARLY})(?!\w)|(?!\w))",
            lambda m, c=canon: stash(c),
            text,
        )
    # Quoted work titles («...», 《...》, “...”, "...", '...').
    text = re.sub(
        r"«[^»]{1,80}»|《[^》]{1,80}》|“[^”]{1,80}”|\"[^\"]{1,80}\""
        r"|'[^'\n]{2,60}'",
        lambda m: stash(m.group(0)),
        text,
    )
    # Known names/titles (longest first so multi-word wins). Hangul
    # terms get a particle lookahead: Korean names carry particles
    # (윈터가/윈터는/윈터를) that a plain (?!\w) boundary would reject,
    # leaving the name unprotected for MT to sinicize.
    _KO_PARTICLES = (
        "가|는|이|을|를|의|와|과|도|에|에서|으로|로|에게|한테|부터|까지|"
        "처럼|보다|만|이나|나|이랑|랑|하고|께|께서|이다|입니다|예요|이에요|"
        "였다|합니다|해요|했어요|해서|하면|지만|는데|은데|거든|니까|으니까|"
        "어서|아서|여서|도록|려고|으려고|면서|으며|면|으면|야|이야|요|죠|"
        "네|군|구나|다|니다|습니다|세요|게|겠|겠다|겠어요|겠죠|겠네|겠군|"
        "겠구나|겠지|은|인|일|임|뿐|조차|마저|밖에|대로|만큼|마다|씩|"
        "께서|에게서|한테서|으로부터|로부터|에게로|한테로|으로의|로의|"
        "와의|과의|에서의|에의|으로서|로서|으로써|로써|이에|예|이여|여|"
        "이시|시|셔|셨어요|셨|실|심|신|시는|시네|시죠|세요|셔서|시며|"
        "시면|시면서|시지만|시는데|시거든|시니까|시어서|시도록|시려고|"
        "시면서|시으며|시면|시야|시요|시죠|시네|시군|시구나|시다|십니다|"
        "시세요|시게|시겠|시겠다|시겠어요|시겠죠|시겠네|시겠군|시겠구나|"
        "시겠지|시겠어요|시겠네|시겠군|시겠구나|시겠지|시겠어요"
    )
    terms = sorted(
        set(_TG_KEEP_TERMS) | set(_tg_title_terms()),
        key=len,
        reverse=True,
    )
    for term in terms:
        if re.search(r"[가-힣]", term):
            text = re.sub(
                rf"(?<!\w){re.escape(term)}"
                rf"(?=(?:{_KO_PARTICLES})(?!\w)|(?!\w))",
                lambda m: stash(m.group(0)),
                text,
                flags=re.IGNORECASE,
            )
        else:
            text = re.sub(
                rf"(?<!\w){re.escape(term)}(?!\w)",
                lambda m: stash(m.group(0)),
                text,
                flags=re.IGNORECASE,
            )
    for term in _TG_KEEP_TERMS_CS:
        text = re.sub(
            rf"(?<!\w){re.escape(term)}(?!\w)",
            lambda m: stash(m.group(0)),
            text,
        )

    # Per-line Latin/Hangul runs: titles & names embedded in RU/KO prose.
    out_lines = []
    for ln in text.split("\n"):
        # Judge prose/script on the residue: placeholders are Latin
        # letters and otherwise poison both checks (2026-12-07 audit:
        # a 16-word English sentence read as non-prose and was stashed
        # whole; a pure-Korean line read as mixed-script).
        ln_clean = re.sub(r"ZZQ\d+QZZ", " ", ln)
        words = re.findall(r"[A-Za-zÀ-ÖØ-öø-ÿ']+", ln_clean)
        # English-prose lines translate normally (known terms already kept).
        # Short lines stay protected: lyric captions like "yeah we like it
        # spicy" are titles/quotes, not prose. A short line counts as
        # prose only with a verb signal (aux/irregular past/-ed/-s verb),
        # so "unnie took it, didn't they?" and "Winter looks stunning
        # today" translate while lyric fragments stay verbatim
        # (2026-12-07 audit).
        _AUX = {
            "is", "are", "was", "were", "am", "did", "does", "do", "has",
            "have", "had", "will", "would", "can", "could", "took", "sang",
            "went", "came", "met", "got", "made", "said", "saw", "looks",
            "seems", "feels", "performed", "posted", "shared", "updated",
            "announced", "released", "attended", "visited", "joined",
            "played", "danced", "arrived", "won", "lost", "reached",
            "surpassed", "exceeded", "charted", "ranked", "peaked",
            "debuted", "sold", "bought", "wore", "shot", "filmed",
            "recorded", "covered", "mentioned", "liked", "followed",
            "commented", "replied", "asked", "told", "showed", "gave",
            "brought", "sent", "received", "watched", "listened", "read",
            "wrote", "spoke", "talked", "called", "featured", "included",
            "opened", "closed", "held", "hosted", "organized", "prepared",
            "planned", "decided", "chose", "picked", "voted", "awarded",
            "presented", "introduced", "launched", "unveiled", "revealed",
            "confirmed", "denied", "reported", "claimed", "stated",
            "noted", "added", "continued", "remained", "became", "grew",
            "turned", "kept", "allowed", "helped", "worked", "lived",
            "died", "graduated", "studied", "taught", "learned", "trained",
            "practiced", "rehearsed", "smiled", "laughed", "cried",
            "celebrating", "celebrates", "celebrated",
        }
        _stop_n = sum(1 for w in words if w.lower() in _TG_EN_STOP)
        prose = (
            len(words) >= 6
            and _stop_n >= max(4, len(words) * 0.4)
        ) or (
            len(words) >= 3
            and _stop_n >= 1
            and any(
                w.lower() in _AUX or w.lower().endswith("ed")
                for w in words
            )
        )
        if not prose:
            def _latin(m: re.Match) -> str:
                run = m.group(0)
                # Never re-stash our own placeholders (would nest them).
                if re.fullmatch(r"ZZQ\d+QZZ[.,!?]?", run):
                    return run
                if "ZZQ" in run:
                    parts = re.split(r"(ZZQ\d+QZZ)", run)
                    return "".join(
                        p if p.startswith("ZZQ") else _latin_word(p)
                        for p in parts
                    )
                return _latin_word(run)

            def _latin_word(run: str) -> str:
                ws = run.split()
                # All-stopword runs are ordinary prose fragments
                # ("update from"), not titles: leave them for MT
                # (2026-12-07 audit).
                if ws and all(w.lower() in _TG_EN_STOP for w in ws):
                    return run
                if any(c.isupper() for c in run) or len(ws) >= 2:
                    return stash(run)
                if len(run) >= 3 and run.lower() not in _TG_EN_STOP:
                    return stash(run)
                return run

            ln = re.sub(
                r"[A-Za-zÀ-ÖØ-öø-ÿ][A-Za-zÀ-ÖØ-öø-ÿ0-9&.'’-]*"
                r"(?:[ \t]+(?:[A-Za-zÀ-ÖØ-öø-ÿ][A-Za-zÀ-ÖØ-öø-ÿ0-9&.'’-]*|&))*",
                _latin,
                ln,
            )
            # Hangul runs embedded in Latin/Cyrillic prose are titles or
            # names and stay verbatim. A pure-Korean line is a sentence
            # and goes to MT (known Korean names/titles are already
            # stashed by the KEEP pass above); stashing its runs posted
            # short Korean sentences untranslated (2026-12-07 audit).
            _has_other_script = bool(
                re.search(r"[A-Za-zÀ-ÖØ-öø-ÿ\u0400-\u04ff]", ln_clean)
            )
            if _has_other_script:
                ln = re.sub(
                    r"[가-힣]+(?:[ \t]+[가-힣]+)*",
                    lambda m: stash(m.group(0))
                    if len(m.group(0)) <= 25
                    else m.group(0),
                    ln,
                )
        out_lines.append(ln)
    return "\n".join(out_lines), store, full_line


def _tg_restore(text: str, store: list[str], full_line: set[int]) -> str:
    def _sub(m: re.Match) -> str:
        idx = int(m.group(1))
        if idx >= len(store):
            return m.group(0)
        val = store[idx]
        if idx in full_line:
            return f"\n{val}\n"
        return val

    out = text
    # Iterate: a stored value may itself contain a placeholder if a later
    # protection pass wrapped an earlier one.
    for _ in range(5):
        new = re.sub(
            r"ZZ\s*(?:Q|KEEP|保留|保持)\s*(\d+)\s*(?:QZZ|ZZ)", _sub, out, flags=re.IGNORECASE
        )
        if new == out:
            break
        out = new
    out = re.sub(r"\n{3,}", "\n\n", out)
    # Playlist lines sit on consecutive lines, not blank-line separated.
    for _ in range(3):
        out = re.sub(
            r"(\n\d{1,3}:\d{2}[^\n]*)\n\n(?=\d{1,3}:\d{2})", r"\1\n", out
        )
    # No blank line between a lead-in line ending in ':' and the
    # playlist's first line either (MT may pad the gap with spaces).
    out = re.sub(
        r"([:\uff1a])[ \t]*\n[ \t]*\n(?=\d{1,3}:\d{2})", r"\1\n", out
    )
    return out.strip()


# Fan-channel header lines MT often leaves in English when the rest of
# the post is placeholders; normalize deterministically (2026-12-07).
_TG_HEADER_FIXES = (
    (r"#tiktok\s+update", "#TikTok 更新"),
    (r"#insta\s+update", "#Instagram 更新"),
    (r"#instagram\s+update", "#Instagram 更新"),
    (r"#bubble\s+update", "#Bubble 更新"),
    (r"#stats\s+update", "#数据更新"),
    (r"#membership\s+update", "#会员更新"),
    (r"#coop\s+update", "#合作更新"),
    (r"#mention\b", "#提及"),
)


def _tg_mt(text: str, engine: str, from_language: str) -> str:
    import time as _t

    import translators as _ts

    last_exc: Exception | None = None
    for attempt in range(2):
        try:
            out = _ts.translate_text(
                text, translator=engine, from_language=from_language, to_language="zh"
            )
            if out and any("\u0400" <= c <= "\u04ff" for c in out):
                out = _ts.translate_text(
                    out, translator=engine, from_language="ru", to_language="zh"
                )
            return out or ""
        except Exception as e:  # noqa: BLE001 - retry transient MT errors
            last_exc = e
            _t.sleep(3 * (attempt + 1))
    raise last_exc  # type: ignore[misc]


def _tg_translate_segments(
    protected: str, engine: str, from_language: str
) -> str:
    """Fallback: translate each non-placeholder span separately.

    Whole-text MT sometimes returns placeholder-heavy English posts
    unchanged; per-span translation guarantees the residue converts."""
    parts = re.split(r"(ZZQ\d+QZZ)", protected)
    out_parts = []
    for p in parts:
        if re.fullmatch(r"ZZQ\d+QZZ", p):
            out_parts.append(p)
            continue
        words = re.findall(r"[A-Za-zÀ-ÖØ-öø-ÿ\u0400-\u04ff가-힣]+", p)
        if sum(len(w) for w in words) >= 2:
            try:
                out_parts.append(_tg_mt(p, engine, from_language))
                continue
            except Exception:  # noqa: BLE001 - keep span verbatim
                pass
        out_parts.append(p)
    return "".join(out_parts)



def _tg_strip_footer(text: str) -> str:
    """Drop fan-channel footer junk (2026-12-12 the owner): source
    t.me links, do-not-repost lines, admin signatures like -jc."""
    if not text:
        return text
    lines = []
    for ln in text.split("\n"):
        s = ln.strip()
        low = s.lower()
        if re.fullmatch(r"(https?://)?t\.me/[\w/]+", low):
            continue
        if "do not repost" in low or "请勿转载" in s or "禁止转载" in s:
            continue
        if re.fullmatch(r"[-—–]\s*[a-z]{1,12}", low):
            continue
        if "aespa update" in low and ("💜" in s or "🩵" in s or "｡" in s):
            continue
        lines.append(ln)
    out = "\n".join(lines).strip()
    out = re.sub(r"\n{3,}", "\n\n", out)
    return out


def _tg_translate(text: str) -> str:
    text = _tg_strip_footer(text)
    if not text:
        return ""
    # Skip translation when the text is already mostly Chinese.
    # Threshold 0.15 (was 0.3): mixed CN/EN fan posts at ~0.18 CJK were
    # auto-detected as English and translated INTO English
    # (2026-12-07 audit).
    cjk = sum(1 for c in text if "\u4e00" <= c <= "\u9fff")
    if cjk > len(text) * 0.15:
        return text
    # https_proxy / http_proxy: set in the environment if your
    # deployment needs an egress proxy (production runs behind one).
    
    protected, store, full_line = _tg_protect(text)
    # Nothing translatable left (pure titles/playlist): post the original,
    # with fan-channel headers still normalized.
    residue = re.sub(r"ZZQ\d+QZZ", "", protected)
    if sum(1 for c in residue if c.isalpha()) < 3:
        out = text
        for pat, repl in _TG_HEADER_FIXES:
            out = re.sub(pat, repl, out, flags=re.IGNORECASE)
        return out
    # Pick the source language by dominant script instead of "auto",
    # which misfires on placeholder-heavy short posts.
    n_cyr = sum(1 for c in residue if "\u0400" <= c <= "\u04ff")
    n_han = sum(1 for c in residue if "\uac00" <= c <= "\ud7a3")
    if n_cyr > n_han and n_cyr > 0:
        from_language = "ru"
    elif n_han > n_cyr and n_han > 0:
        from_language = "ko"
    else:
        from_language = "auto"
    try:
        # Engine chain (2026-12-09): google 429 + bing 401 both died at
        # 02:44 HKT and 5 Russian posts went out untranslated; sogou
        # verified working as the fallback.
        for engine in ("google", "iciba", "sogou", "bing"):  # iciba best ru/en/ko->zh in 2026-12-09 engine test
            try:
                out = _tg_mt(protected, engine, from_language)
                # Sanity guard: MT sometimes "translates" mixed posts
                # into English. If the output has almost no CJK while
                # the residue had real text, fall back to segments.
                out_cjk = sum(
                    1 for c in (out or "") if "\u4e00" <= c <= "\u9fff"
                )
                residue_alpha = sum(
                    1 for c in residue if c.isalpha()
                )
                if out and out.strip() == protected.strip() or (
                    out_cjk < 3 and residue_alpha >= 10
                ):
                    seg = _tg_translate_segments(
                        protected, engine, from_language
                    )
                    if seg and seg.strip() != protected.strip():
                        out = seg
                if out and out.strip() != protected.strip():
                    out = _tg_restore(out, store, full_line)
                    # Hard leak fallback: never post placeholder garbage.
                    leak = bool(re.search(r"ZZ\s*Q\s*\d+", out, re.I))
                    missing = any(
                        store[i] not in out for i in full_line
                    )
                    if leak or missing:
                        logger.warning(
                            "TG translate placeholder leak, posting "
                            "original: %.80s",
                            out,
                        )
                        return text
                    for bad, good in (
                        ("敏静", "旼炡"),
                        ("卡琳娜", "Karina"),
                        ("卡里娜", "Karina"),
                        ("卡丽娜", "Karina"),
                        ("宁宁", "Ningning"),
                        ("吉赛尔", "Giselle"),
                        ("温特", "Winter"),
                        ("韦弗斯", "Weverse"),
                        ("泰妍", "Taeyeon"),
                        ("我向我们推荐", "MY 们推荐"),
                        ("抖音", "TikTok"),
                        ("油管", "YouTube"),
                        ("照片墙", "Instagram"),
                        ("Tiktok", "TikTok"),
                        ("tiktok", "TikTok"),
                        ("埃斯帕", "aespa"),
        ("sm entertainment", "SM Entertainment"),
                        ("艾维", "IVE"),
                        ("伊塞奥", "Leeseo"),
                        ("莉兹", "Liz"),
                        ("IVE更新", "IVEUPDATES"),
                        ("宝诗龙", "Boucheron"),
                        ("宝格丽", "Bvlgari"),
                        ("香奈儿", "Chanel"),
                        # MT register fixes seen in audit (2026-12-07):
                        # глупышка is affectionate, never 愚蠢的;
                        # Bubble-line "я живу" is not 我住.
                        ("愚蠢的", "小傻瓜"),
                        ("- 我住\n", "- 我活得好好的\n"),
                        ("#bubble更新", "#Bubble 更新"),
                        ("#tiktok更新", "#TikTok 更新"),
        ("#TikTok更新", "#TikTok 更新"),
        ("#TIKTOK更新", "#TikTok 更新"),
                        ("#insta更新", "#Instagram 更新"),
                    ):
                        out = out.replace(bad, good)
                    for pat, repl in _TG_HEADER_FIXES:
                        out = re.sub(pat, repl, out, flags=re.IGNORECASE)
                    # Final Cyrillic guard (2026-12-09): never ship a
                    # relay still carrying Russian prose.
                    if sum(1 for c in out if "\u0400" <= c <= "\u04ff") >= 8:
                        try:
                            seg = _tg_translate_segments(
                                _tg_protect(out)[0], "sogou", "ru"
                            )
                            seg = _tg_restore(seg, *_tg_protect(out)[1:])
                            if sum(
                                1 for c in seg if "\u0400" <= c <= "\u04ff"
                            ) < 8:
                                out = seg
                        except Exception:  # noqa: BLE001
                            pass
                    return out
            except Exception:  # noqa: BLE001 - try next engine
                continue
    except Exception:  # noqa: BLE001
        pass
    logger.warning("TG translate failed, posting original: %.60s", text)
    return text


def _tg_download(url: str, max_bytes: int = 48 * 1024 * 1024) -> bytes | None:
    """Download a TG media file via proxy with retries; compress if oversize.

    2026-12-05: single-attempt urllib silently failed on an 11.6MB video
    (proxy truncation) and the relay fell back to a bare link. Now: 3
    attempts via requests streaming, length-verified; oversize videos are
    ffmpeg-compressed to fit instead of dropping to a link."""
    import requests as _rq

    proxy = os.environ.get("https_proxy", "")
    proxies = {"http": proxy, "https": proxy}
    for attempt in range(3):
        try:
            with _rq.get(url, proxies=proxies, timeout=(15, 120),
                         headers={"User-Agent": "Mozilla/5.0"},
                         stream=True) as r:
                r.raise_for_status()
                want = int(r.headers.get("Content-Length") or 0)
                chunks = []
                got = 0
                for chunk in r.iter_content(chunk_size=1 << 18):
                    chunks.append(chunk)
                    got += len(chunk)
                    if got > 200 * 1024 * 1024:
                        break
                data = b"".join(chunks)
            if want and len(data) != want:
                logger.warning("TG download truncated %s/%s (attempt %s)",
                               len(data), want, attempt)
                continue
            if not data:
                continue
            if len(data) <= max_bytes:
                return data
            squeezed = _tg_compress_video(data, max_bytes)
            if squeezed:
                return squeezed
            logger.warning("TG media oversize %s bytes, compress failed",
                           len(data))
            return None
        except Exception:  # noqa: BLE001
            logger.warning("TG download attempt %s failed for %.80s",
                           attempt, url)
            time.sleep(3 * (attempt + 1))
    return None


def _tg_compress_video(data: bytes, max_bytes: int) -> bytes | None:
    """ffmpeg-squeeze a video to fit max_bytes (720p, crf 28)."""
    import subprocess as _sp
    import tempfile as _tf

    if len(data) > 200 * 1024 * 1024:
        # Full-length VODs cannot squeeze to 24MB usefully; caller
        # falls back to a link instead of burning minutes of ffmpeg.
        logger.warning("TG video %s bytes too large to compress",
                       len(data))
        return None
    try:
        # /tmp is a 512MB tmpfs here: a 936MB video wrote ENOSPC
        # (2026-12-07). Keep temp files on the real disk.
        tmp_root = Path(__file__).with_name(".tmp_media")
        tmp_root.mkdir(exist_ok=True)
        with _tf.TemporaryDirectory(dir=tmp_root) as td:
            src = os.path.join(td, "in.mp4")
            dst = os.path.join(td, "out.mp4")
            with open(src, "wb") as f:
                f.write(data)
            # Bitrate-targeted encode so the output actually fits
            # max_bytes (crf alone overshot and Discord 413'd).
            dur = 0.0
            try:
                probe = _sp.run(
                    ["ffprobe", "-v", "error", "-show_entries",
                     "format=duration", "-of", "csv=p=0", src],
                    capture_output=True, timeout=60)
                dur = float(probe.stdout.decode().strip() or 0)
            except Exception:  # noqa: BLE001
                dur = 0.0
            if dur > 0:
                vbr = int(max_bytes * 8 / dur * 0.92) - 96000
                vbr = max(200_000, min(vbr, 2_500_000))
                enc = ["-b:v", str(vbr), "-maxrate", str(int(vbr * 1.15)),
                       "-bufsize", str(vbr * 2)]
            else:
                enc = ["-crf", "30"]
            _sp.run(["ffmpeg", "-y", "-i", src, "-vf",
                     "scale='min(720,iw)':-2", "-c:v", "libx264",
                     *enc, "-preset", "veryfast",
                     "-c:a", "aac", "-b:a", "96k", dst],
                    capture_output=True, timeout=600)
            if os.path.exists(dst):
                out = open(dst, "rb").read()
                if 0 < len(out) <= max_bytes:
                    return out
    except Exception:  # noqa: BLE001
        logger.exception("TG video compress failed")
    return None


def _tg_wants_comments(text: str) -> bool:
    """True only when the post itself points to more photos in comments."""
    t = (text or "").lower()
    hints = (
        "в комментариях",
        "комментариях",
        "больше фото",
        "фото в коммент",
        "ещё фото",
        "еще фото",
        "больше в коммент",
        "в коммах",
        "коммах",
        "комментах",
        "评论区",
        "评论中",
        "more photos in",
        "photos in comments",
        "in the comments",
    )
    return any(h in t for h in hints)


def _tg_rich_text(node) -> str:
    """Extract plain text from a Telegram RichMessage block tree."""
    if node is None:
        return ""
    if isinstance(node, list):
        return "".join(_tg_rich_text(x) for x in node)
    if not isinstance(node, dict):
        return ""
    t = node.get("_")
    if t == "TextPlain":
        return node.get("text", "")
    if t == "TextEmpty":
        return ""
    if t in (
        "PageBlockParagraph", "PageBlockTitle", "PageBlockHeader",
        "PageBlockSubheader", "PageBlockBlockquote",
        "PageBlockPreformatted", "PageBlockFooter",
    ):
        return _tg_rich_text(node.get("text")) + "\n\n"
    if t in (
        "PageBlockBlockquoteBlocks", "PageBlockDetails",
        "PageBlockCollage", "PageBlockSlideshow",
    ):
        return "".join(_tg_rich_text(b) for b in node.get("blocks", []))
    if t == "PageBlockList":
        return "".join(
            "• " + _tg_rich_text(
                i.get("text") if isinstance(i, dict) else i
            ) + "\n"
            for i in node.get("items", [])
        ) + "\n"
    if t in (
        "PageBlockPhoto", "PageBlockVideo", "PageBlockDivider",
        "PageBlockAnchor",
    ):
        return ""
    if "text" in node:
        return _tg_rich_text(node["text"])
    out = ""
    for v in node.values():
        if isinstance(v, (dict, list)):
            out += _tg_rich_text(v)
    return out


TG_VIDEO_MAX_BYTES = 10 * 1024 * 1024  # observed 413 at 21MB; 9.5MB passes (2026-12-10)
TG_DEFER_MAX_ATTEMPTS = 12


async def _tg_fetch_via_telethon(username: str, pid: int):
    """Fetch one TG post via Telethon (rich messages, albums, media).

    Returns {text, photos:[bytes], videos:[bytes], video_failed:bool,
    gone:bool}, or None when the fetch itself failed (caller defers)."""
    try:
        client = await _tg_get_client()
        m = await client.get_messages(username, ids=pid)
    except Exception:  # noqa: BLE001
        logger.exception("TG telethon fetch failed %s/%s", username, pid)
        return None
    if m is None:
        return {"text": "", "photos": [], "videos": [],
                "video_failed": False, "gone": True}
    msgs = [m]
    if m.grouped_id:
        try:
            sibs = []
            async for x in client.iter_messages(
                username, min_id=pid - 15, max_id=pid + 15
            ):
                if x.grouped_id == m.grouped_id:
                    sibs.append(x)
            if sibs:
                msgs = sorted(sibs, key=lambda x: x.id)
        except Exception:  # noqa: BLE001
            logger.exception("TG album fetch failed %s/%s", username, pid)
    text = ""
    photos: list[bytes] = []
    videos: list[bytes] = []
    video_failed = False
    loop = asyncio.get_event_loop()
    for mm in msgs:
        try:
            rm = mm.rich_message
            if rm is not None:
                text = _tg_rich_text(mm.to_dict().get("rich_message"))
                text = re.sub(r"\n{3,}", "\n\n", text).strip()
                for ph in rm.photos or []:
                    data = await client.download_media(ph, bytes)
                    if data:
                        photos.append(data)
                for doc in rm.documents or []:
                    data = await client.download_media(doc, bytes)
                    if not data:
                        video_failed = True
                    elif (doc.mime_type or "").startswith("image/"):
                        photos.append(data)
                    else:
                        videos.append(data)
                continue
            if mm.message and not text:
                text = mm.message
            if mm.photo:
                data = await client.download_media(mm, bytes)
                if data:
                    photos.append(data)
            elif mm.document:
                mime = mm.document.mime_type or ""
                data = await client.download_media(mm, bytes)
                if not data:
                    video_failed = True
                elif mime.startswith("image/") and mime != "image/gif":
                    photos.append(data)
                else:
                    videos.append(data)
        except Exception:  # noqa: BLE001
            logger.exception(
                "TG telethon media failed %s/%s", username, mm.id
            )
            return None
    out_videos = []
    for v in videos:
        if len(v) > TG_VIDEO_MAX_BYTES:
            sq = await loop.run_in_executor(
                None, _tg_compress_video, v, TG_VIDEO_MAX_BYTES
            )
            if sq:
                out_videos.append(sq)
            else:
                video_failed = True
        else:
            out_videos.append(v)
    return {"text": text, "photos": photos, "videos": out_videos,
            "video_failed": video_failed, "gone": False}


def _tg_photo_filename(data: bytes, idx: int) -> str:
    if data[:8] == b"\x89PNG\r\n\x1a\n":
        return f"photo{idx}.png"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return f"photo{idx}.webp"
    if data[:3] == b"GIF":
        return f"photo{idx}.gif"
    return f"photo{idx}.jpg"



def _attachments_ok(msg) -> bool:
    """True when every attachment on a sent message has nonzero size."""
    atts = getattr(msg, "attachments", None) or []
    return bool(atts) and all((a.size or 0) > 0 for a in atts)


async def _tg_send_post(channel, label, color, url, zh,
                        photo_datas, video_datas,
                        important_video: bool = False) -> str:
    """Send one relayed post. Returns 'full', 'embed_only' or 'fail'.

    Never silently drops files: if the combined send fails, the embed
    and the files go in separate messages; 'embed_only' means the
    embed landed but files still need a retry."""
    desc = zh or "（图片/视频动态）"
    embed = discord.Embed(
        title=f"{label} 新动态",
        description=desc[:3500],
        color=color,
        url=url,
    )
    overflow = desc[3500:]
    # File objects are single-use streams: a failed send consumes them,
    # so every attempt must build fresh ones from the bytes. Reusing
    # them after the combined send failed uploaded 0-byte videos
    # (2026-12-09/10: five broken video0.mp4 posts).
    def _make_files(photo_slice, video_slice, p0=0, v0=0):
        return [
            discord.File(io.BytesIO(d), filename=_tg_photo_filename(d, p0 + i))
            for i, d in enumerate(photo_slice)
        ] + [
            discord.File(io.BytesIO(d), filename=f"video{v0 + i}.mp4")
            for i, d in enumerate(video_slice)
        ]

    first_pairs = (photo_datas[:10], video_datas[: max(0, 10 - len(photo_datas))])
    rest_pairs = (
        photo_datas[len(first_pairs[0]):],
        video_datas[len(first_pairs[1]):],
    )
    has_first = bool(first_pairs[0] or first_pairs[1])
    _vr_lock = _get_video_reminder_lock() if video_datas else None
    if _vr_lock is not None:
        await _vr_lock.acquire()
    try:
        video_note, video_commit = video_reminder_plan(
            bool(video_datas), important_video
        )
    except Exception:
        if _vr_lock is not None:
            _vr_lock.release()
        raise
    video_allowed = mention_allowed("video") if video_note else None
    try:
        sent = await channel.send(
            content=video_note or None,
            embeds=[embed],
            files=_make_files(*first_pairs),
            allowed_mentions=video_allowed,
        )
        if has_first and not _attachments_ok(sent):
            logger.warning("TG send produced bad attachments for %s; redoing", url)
            try:
                await sent.delete()
            except Exception:  # noqa: BLE001
                pass
            raise RuntimeError("bad attachments")
        video_commit()
        if _vr_lock is not None:
            _vr_lock.release()
            _vr_lock = None
    except (discord.HTTPException, RuntimeError) as exc:
        logger.warning(
            "TG send combined failed for %s (code=%s status=%s); splitting",
            url, getattr(exc, "code", None), getattr(exc, "status", None),
        )
        try:
            await channel.send(
                content=video_note or None,
                embeds=[embed],
                allowed_mentions=video_allowed,
            )
            video_commit()
            if _vr_lock is not None:
                _vr_lock.release()
                _vr_lock = None
        except discord.HTTPException:
            logger.exception("TG send embed failed for %s", url)
            if _vr_lock is not None:
                _vr_lock.release()
                _vr_lock = None
            return "fail"
        if has_first:
            try:
                sent = await channel.send(files=_make_files(*first_pairs))
                if not _attachments_ok(sent):
                    logger.warning("TG split files bad for %s", url)
                    try:
                        await sent.delete()
                    except Exception:  # noqa: BLE001
                        pass
                    return "embed_only"
            except discord.HTTPException:
                logger.exception("TG send files failed for %s", url)
                return "embed_only"
    rest_photos, rest_videos = rest_pairs
    p_off, v_off = len(first_pairs[0]), len(first_pairs[1])
    while rest_photos or rest_videos:
        take_p = rest_photos[:10]
        take_v = rest_videos[: max(0, 10 - len(take_p))]
        rest_photos = rest_photos[len(take_p):]
        rest_videos = rest_videos[len(take_v):]
        try:
            sent = await channel.send(
                files=_make_files(take_p, take_v, p_off, v_off)
            )
            if not _attachments_ok(sent):
                logger.warning("TG extra files bad for %s", url)
                try:
                    await sent.delete()
                except Exception:  # noqa: BLE001
                    pass
                return "embed_only"
        except discord.HTTPException:
            logger.exception("TG send extra files failed for %s", url)
            return "embed_only"
        p_off += len(take_p)
        v_off += len(take_v)
    while overflow:
        chunk, overflow = overflow[:1900], overflow[1900:]
        try:
            await channel.send(f"（续）{chunk}")
        except discord.HTTPException:
            logger.exception("TG send overflow failed for %s", url)
            return "embed_only"
    return "full"


async def _tg_relay_one(username, label, ch_id, channel, p, state) -> str:
    """Relay one post. Returns 'sent', 'defer', 'defer_files' or 'skip'.

    'defer' = retry whole post next round; 'defer_files' = embed is
    posted, retry media only. A post with neither text nor media after
    every fallback is skipped with a log line -- never posted empty."""
    loop = asyncio.get_event_loop()
    url = p["url"]
    # Idempotency: skip if this TG post is already in the channel.
    try:
        recent = [m async for m in channel.history(limit=15)]
        seen_urls = {e.url for m in recent for e in m.embeds if e.url}
        if url in seen_urls:
            return "sent"
    except Exception:  # noqa: BLE001
        pass
    text = p.get("text") or ""
    photo_datas: list[bytes] = []
    video_datas: list[bytes] = []
    video_failed = False
    need_telethon = bool(p.get("unsupported")) or (
        not text and not p.get("photos") and not p.get("videos")
    )
    if need_telethon:
        res = await _tg_fetch_via_telethon(username, p["id"])
        if res is None:
            return "defer"
        if res["gone"] or (
            not res["text"] and not res["photos"] and not res["videos"]
        ):
            logger.warning(
                "TG post %s has no text/media via Telethon; skipping",
                url,
            )
            return "skip"
        text = res["text"]
        photo_datas = res["photos"]
        video_datas = res["videos"]
        video_failed = res["video_failed"]
    else:
        for ph in p.get("photos", []):
            data = await loop.run_in_executor(None, _tg_download, ph)
            if not data:
                logger.warning(
                    "TG photo download failed for %s; deferring", url
                )
                return "defer"
            photo_datas.append(data)
        for vurl in p.get("videos", []):
            data = await loop.run_in_executor(
                None, _tg_download, vurl, TG_VIDEO_MAX_BYTES
            )
            if data:
                video_datas.append(data)
            else:
                # Web download failed: one Telethon attempt before the
                # link fallback.
                res = await _tg_fetch_via_telethon(username, p["id"])
                if res and res["videos"]:
                    video_datas.extend(res["videos"])
                else:
                    video_failed = True
    zh = await loop.run_in_executor(None, _tg_translate, text)
    if video_failed:
        logger.warning("TG video unavailable for %s; link fallback", url)
        zh = ((zh or "") + f"\n🎬 视频：{url}")[:3500]
    if not zh and not photo_datas and not video_datas:
        logger.warning("TG post %s empty after fallbacks; skipping", url)
        return "skip"
    # Cross-source dedupe (2026-12-12): the same IG/X update often
    # arrives via several TG sources; fingerprint by first media
    # bytes, else normalized text, and skip repeats.
    import hashlib as _hl
    if photo_datas:
        _fp = _hl.sha1(photo_datas[0]).hexdigest()
    elif video_datas:
        _fp = _hl.sha1(video_datas[0][:262144]).hexdigest()
    else:
        _norm = "".join((text or "").lower().split())[:200]
        _fp = _hl.sha1(_norm.encode()).hexdigest() if _norm else ""
    # Dedupe scoped per channel (2026-12-14 the owner): kiss-n-tell and
    # member channels may carry the same post; only same-channel
    # repeats are skipped.
    if _fp:
        _fp = f"{channel.id}:{_fp}"
    _fps = state.setdefault("fingerprints", [])
    if _fp and _fp in _fps:
        logger.info("TG duplicate across sources, skipping %s", url)
        return "skip"
    color = TG_COLORS.get(username, 0xEB459E)
    result = await _tg_send_post(
        channel, label, color, url, zh, photo_datas, video_datas,
        important_video=video_is_important(text, zh),
    )
    if _fp:
        _fps.append(_fp)
        del _fps[:-600]
    if result == "fail":
        return "defer"
    if result == "embed_only":
        return "defer_files"
    try:
        await maybe_comeback_alert(text, url)
    except Exception:  # noqa: BLE001 - alert must never break relay
        logger.exception("Comeback alert failed for %s", url)
    if _tg_wants_comments(text):
        pend = state.setdefault("pending", [])
        pend.append(
            {"u": username, "pid": p["id"], "ch": ch_id,
             "ts": int(time.time()), "sent": []}
        )
        state["pending"] = pend[-40:]
    return "sent"


async def tg_relay_loop() -> None:
    """Relay aespa Telegram fan-channel updates into member channels (RU->ZH)."""
    while True:
        try:
            state = {}
            if TG_STATE_PATH.exists():
                state = json.loads(TG_STATE_PATH.read_text(encoding="utf-8"))
            loop = asyncio.get_event_loop()
            for username, (label, ch_id) in TG_SOURCES.items():
                try:
                    posts = await loop.run_in_executor(
                        None, _tg_fetch_posts, username
                    )
                except Exception:  # noqa: BLE001 - one source must not abort the round
                    logger.exception(
                        "TG fetch failed for %s; skipping this round",
                        username,
                    )
                    continue
                if not posts:
                    continue
                last = state.get(username)
                if last is None:
                    fresh = posts[-1:]
                else:
                    # Cap 10 (was 3): a burst of >3 posts inside one
                    # 5-min round silently skipped the middle ones
                    # forever, since state jumps to the last relayed.
                    fresh = [p for p in posts if p["id"] > last][-10:]
                keywords = TG_FILTERS.get(username)
                if keywords:
                    kept = []
                    for p in fresh:
                        if any(k in p["text"] for k in keywords):
                            kept.append(p)
                        else:
                            state[username] = max(
                                state.get(username) or 0, p["id"]
                            )
                    fresh = kept
                channel = (
                    player.guild.get_channel(ch_id)
                    if player.guild is not None
                    else None
                )
                if channel is None:
                    # Never advance state past posts we cannot send:
                    # the old code marked them relayed anyway and they
                    # were lost forever (2026-12-07 audit).
                    logger.warning(
                        "TG relay channel unavailable for %s; deferring",
                        username,
                    )
                    continue
                deferred = state.setdefault("deferred", [])

                def _persist() -> None:
                    try:
                        disk = {}
                        if TG_STATE_PATH.exists():
                            disk = json.loads(
                                TG_STATE_PATH.read_text(encoding="utf-8")
                            )
                        disk[username] = state.get(username)
                        disk["pending"] = state.get(
                            "pending", disk.get("pending", [])
                        )
                        disk["deferred"] = state.get(
                            "deferred", disk.get("deferred", [])
                        )
                        disk["fingerprints"] = state.get(
                            "fingerprints", disk.get("fingerprints", [])
                        )
                        TG_STATE_PATH.write_text(
                            json.dumps(disk), encoding="utf-8"
                        )
                    except Exception:  # noqa: BLE001
                        logger.exception("TG state persist failed")

                def _defer(pid: int, mode: str) -> None:
                    for d in deferred:
                        if d["u"] == username and d["pid"] == pid:
                            d["mode"] = mode
                            return
                    deferred.append(
                        {"u": username, "pid": pid, "mode": mode,
                         "attempts": 0, "ts": int(time.time())}
                    )

                # Retry deferred posts first (media failures, send
                # failures, unsupported-media posts from earlier rounds).
                for d in [x for x in deferred if x["u"] == username]:
                    p = {
                        "id": d["pid"],
                        "text": "",
                        "photos": [],
                        "videos": [],
                        "url": f"https://t.me/{username}/{d['pid']}",
                        "unsupported": True,
                    }
                    if d.get("mode") == "files":
                        res = await _tg_fetch_via_telethon(
                            username, d["pid"]
                        )
                        ok = False
                        if res and (res["photos"] or res["videos"]):
                            files = [
                                discord.File(
                                    io.BytesIO(x),
                                    filename=_tg_photo_filename(x, i),
                                )
                                for i, x in enumerate(res["photos"])
                            ] + [
                                discord.File(
                                    io.BytesIO(x),
                                    filename=f"video{i}.mp4",
                                )
                                for i, x in enumerate(res["videos"])
                            ]
                            try:
                                await channel.send(files=files[:10])
                                ok = True
                            except discord.HTTPException:
                                logger.exception(
                                    "TG deferred files send failed %s",
                                    p["url"],
                                )
                        status = "sent" if ok else "defer_files"
                    else:
                        status = await _tg_relay_one(
                            username, label, ch_id, channel, p, state
                        )
                    if status in ("sent", "skip"):
                        deferred.remove(d)
                    else:
                        d["mode"] = (
                            "files" if status == "defer_files" else "full"
                        )
                        d["attempts"] = d.get("attempts", 0) + 1
                        if d["attempts"] >= TG_DEFER_MAX_ATTEMPTS:
                            logger.error(
                                "TG post %s/%s deferred %d times; "
                                "giving up",
                                username, d["pid"], d["attempts"],
                            )
                            deferred.remove(d)
                    _persist()
                sent_count = 0
                for p in fresh:
                    p_label, p_ch_id, p_channel = label, ch_id, channel
                    for kw, r_label, r_ch in TG_ROUTES.get(username, []):
                        if kw in (p.get("text") or "").upper():
                            rc = (
                                player.guild.get_channel(r_ch)
                                if player.guild is not None
                                else None
                            )
                            if rc is not None:
                                p_label, p_ch_id, p_channel = (
                                    r_label, r_ch, rc,
                                )
                            break
                    status = await _tg_relay_one(
                        username, p_label, p_ch_id, p_channel, p, state
                    )
                    if status == "defer":
                        _defer(p["id"], "full")
                    elif status == "defer_files":
                        _defer(p["id"], "files")
                    else:
                        sent_count += 1
                    state[username] = p["id"]
                    # Persist immediately: a restart between send and
                    # round-end write must not repost this item.
                    _persist()
                if fresh or deferred:
                    latest = {}
                    if TG_STATE_PATH.exists():
                        latest = json.loads(
                            TG_STATE_PATH.read_text(encoding="utf-8")
                        )
                    for k, v in state.items():
                        if k not in ("pending", "deferred"):
                            latest[k] = v
                    # Merge pending: keep comment-loop sent/bad updates
                    # written to disk during this round.
                    by_key = {
                        (x["u"], x["pid"]): x
                        for x in latest.get("pending", [])
                    }
                    for item in state.get("pending", []):
                        cur = by_key.get((item["u"], item["pid"]))
                        if cur is None:
                            by_key[(item["u"], item["pid"])] = item
                        else:
                            cur["sent"] = sorted(
                                set(cur.get("sent", []))
                                | set(item.get("sent", []))
                            )
                            if item.get("bad"):
                                cur["bad"] = True
                    latest["pending"] = list(by_key.values())[-40:]
                    latest["deferred"] = state.get("deferred", [])
                    TG_STATE_PATH.write_text(
                        json.dumps(latest), encoding="utf-8"
                    )
                    if sent_count:
                        logger.info(
                            "TG relay %s: %d post(s)",
                            username, sent_count,
                        )
                await asyncio.sleep(2)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("TG relay loop error")
        await asyncio.sleep(300)


_tg_client = None


async def _tg_get_client():
    global _tg_client
    if _tg_client is None:
        from telethon import TelegramClient

        _tg_client = TelegramClient(
            str(Path(__file__).with_name("tg_session")),
            2040,
            "b18441a1ff607e10a989891a5462e627",
        )
        await _tg_client.connect()
    return _tg_client


async def tg_comment_loop() -> None:
    """Fetch comment-section photos for relayed TG posts and post them."""
    from telethon.tl.functions.messages import GetRepliesRequest

    while True:
        try:
            state = {}
            if TG_STATE_PATH.exists():
                state = json.loads(TG_STATE_PATH.read_text(encoding="utf-8"))
            pend = state.get("pending", [])
            now = int(time.time())
            fresh_pend = [x for x in pend if now - x.get("ts", 0) < 48 * 3600]
            if len(fresh_pend) != len(pend):
                # Persist the 48h expiry even when nothing fresh remains:
                # otherwise expired entries sit in the state file forever
                # (found 2026-12-10: a 2026-12-05 entry still on disk).
                state["pending"] = fresh_pend
                TG_STATE_PATH.write_text(json.dumps(state), encoding="utf-8")
            pend = fresh_pend
            if pend and player.guild is not None:
                client = await _tg_get_client()
                for item in pend:
                    if item.get("bad"):
                        continue
                    ent = await client.get_entity(item["u"])
                    try:
                        r = await client(
                            GetRepliesRequest(
                                peer=ent,
                                msg_id=item["pid"],
                                offset_id=0,
                                offset_date=None,
                                add_offset=0,
                                limit=50,
                                max_id=0,
                                min_id=0,
                                hash=0,
                            )
                        )
                    except Exception as e:  # noqa: BLE001
                        # MsgIdInvalid etc.: this post has no usable
                        # discussion thread; skip it permanently instead
                        # of aborting every round.
                        logger.warning(
                            "TG comments skip %s/%d: %s",
                            item["u"],
                            item["pid"],
                            e,
                        )
                        item["bad"] = True
                        continue
                    fresh = [
                        m
                        for m in r.messages
                        if getattr(m, "photo", None)
                        and m.id not in item["sent"]
                    ]
                    if not fresh:
                        continue
                    channel = player.guild.get_channel(item["ch"])
                    if channel is None:
                        continue
                    files = []
                    for m in sorted(fresh, key=lambda x: x.id)[:10]:
                        buf = io.BytesIO()
                        await client.download_media(m.photo, file=buf)
                        buf.seek(0)
                        files.append(
                            discord.File(buf, filename=f"tg_{m.id}.jpg")
                        )
                        item["sent"].append(m.id)
                    if files:
                        await channel.send(
                            content="📸 评论区更多图", files=files
                        )
                        logger.info(
                            "TG comments %s/%d: %d photo(s)",
                            item["u"],
                            item["pid"],
                            len(files),
                        )
                    await asyncio.sleep(2)
                # Merge into a fresh read so relay-loop additions made
                # during this round are not clobbered.
                fresh_state = {}
                if TG_STATE_PATH.exists():
                    fresh_state = json.loads(
                        TG_STATE_PATH.read_text(encoding="utf-8")
                    )
                by_key = {
                    (x["u"], x["pid"]): x
                    for x in fresh_state.get("pending", [])
                }
                for item in pend:
                    cur = by_key.get((item["u"], item["pid"]))
                    if cur is None:
                        by_key[(item["u"], item["pid"])] = item
                    else:
                        cur["sent"] = sorted(
                            set(cur.get("sent", [])) | set(item["sent"])
                        )
                        if item.get("bad"):
                            cur["bad"] = True
                fresh_state["pending"] = [
                    x
                    for x in by_key.values()
                    if now - x.get("ts", 0) < 48 * 3600
                ]
                TG_STATE_PATH.write_text(
                    json.dumps(fresh_state), encoding="utf-8"
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("TG comment loop error")
        await asyncio.sleep(240)




@bot.event
async def on_ready() -> None:
    logger.info("Logged in as %s (id=%s)", bot.user, bot.user.id if bot.user else "?")
    await bot.change_presence(
        activity=discord.Activity(
            type=discord.ActivityType.listening, name="aespa 🎵"
        )
    )
    # Guild-scoped sync = slash commands appear instantly.
    try:
        if player.find_targets() and player.guild is not None:
            tree.copy_global_to(guild=player.guild)
            synced = await tree.sync(guild=player.guild)
            logger.info(
                "Synced %d slash commands to %s", len(synced), player.guild.name
            )
        else:
            synced = await tree.sync()
            logger.info("Synced %d slash commands globally", len(synced))
    except Exception:
        logger.exception("Slash command sync failed")
    # Proxy node check before the first voice connect: a dead
    # configured node would stall the connect and burn escalation
    # cycles before failover kicked in.
    try:
        await player.ensure_live_node()
    except Exception:
        logger.exception("Startup node check failed")
    bot.loop.create_task(player.run())
    bot.loop.create_task(player.encrypt_monitor())
    bot.loop.create_task(watchdog())
    bot.loop.create_task(weverse_live_loop())
    bot.loop.create_task(tg_relay_loop())
    bot.loop.create_task(tg_comment_loop())



@bot.event
async def on_voice_state_update(
    member: discord.Member,
    before: discord.VoiceState,
    after: discord.VoiceState,
) -> None:
    if bot.user is not None and member.id == bot.user.id:
        if before.channel is not None and after.channel is None:
            if player._disconnect_rejoin_pending:
                return
            player._disconnect_rejoin_pending = True
            try:
                logger.warning(
                    "Bot was disconnected from voice; rejoining in 5s"
                )
                await asyncio.sleep(5)
                await player.ensure_connected()
            finally:
                player._disconnect_rejoin_pending = False
        return
    if member.bot or player.channel is None:
        return
    target_id = player.channel.id
    joined = after.channel is not None and after.channel.id == target_id and (
        before.channel is None or before.channel.id != target_id
    )
    left = before.channel is not None and before.channel.id == target_id and (
        after.channel is None or after.channel.id != target_id
    )
    if joined:
        # Fresh join event: open the join-recovery window now
        # instead of waiting for the monitor's next poll. The
        # monitor transition is the backstop if this races.
        player._join_recovery_consumed = False
        await player._start_join_recovery()
    elif left and not player._humans_present():
        # Last human left: cancel the window immediately.
        player._on_humans_gone()



# Community features (gacha/quiz/fortune/reminders/tasks) moved to
# the ae bot on 2026-12-12: ae/community.py
# naevis keeps music + TG relay + Weverse live watch only.


# ---------------------------------------------------------------- commands
@tree.command(name="skip", description="切到下一首")
async def skip_cmd(interaction: discord.Interaction) -> None:
    ok = player.skip()
    await interaction.response.send_message(
        "⏭️ 已切歌" if ok else "现在没在放歌", ephemeral=True
    )


@tree.command(name="np", description="正在放哪首歌")
async def np_cmd(interaction: discord.Interaction) -> None:
    await interaction.response.send_message(player.now_playing_text(), ephemeral=True)


@tree.command(name="hot", description="看看哪些歌最受欢迎、播得最勤")
async def hot_cmd(interaction: discord.Interaction) -> None:
    weights = load_track_weights()
    raw = {}
    if WEIGHTS_PATH.exists():
        raw = json.loads(WEIGHTS_PATH.read_text(encoding="utf-8"))
    ranked = sorted(weights.items(), key=lambda kv: -kv[1])[:10]
    if not ranked:
        await interaction.response.send_message(
            "权重数据还在生成中，稍后再来看看 💜", ephemeral=True
        )
        return
    lines = ["🔥 **最受欢迎的歌**（越靠前播得越勤）"]
    for i, (title, w) in enumerate(ranked, 1):
        info = raw.get(title, {})
        views = int(info.get("views", 0))
        love = int(info.get("love", 0))
        lines.append(
            f"{i}. {title} · 权重 {w:.1f} · 播放量 {views/1e6:.0f}M · ❤️ {love}"
        )
    lines.append("\n在「正在播放」给喜欢的歌点 ❤️，它以后会播得更勤哦 💜")
    await interaction.response.send_message("\n".join(lines), ephemeral=True)


@tree.command(name="pause", description="暂停播放")
async def pause_cmd(interaction: discord.Interaction) -> None:
    ok = player.pause()
    await interaction.response.send_message(
        "⏸️ 已暂停" if ok else "现在没在放歌", ephemeral=True
    )


@tree.command(name="resume", description="继续播放")
async def resume_cmd(interaction: discord.Interaction) -> None:
    ok = player.resume()
    await interaction.response.send_message(
        "▶️ 继续播放" if ok else "现在不是暂停状态", ephemeral=True
    )


@tree.command(name="shuffle", description="把剩下的队列重新洗牌")
async def shuffle_cmd(interaction: discord.Interaction) -> None:
    player.reshuffle()
    await interaction.response.send_message(
        f"🔀 已洗牌，队列还剩 {len(player.queue)} 首", ephemeral=True
    )


@tree.command(name="join", description="让机器人重新进入音乐频道")
async def join_cmd(interaction: discord.Interaction) -> None:
    await interaction.response.defer(ephemeral=True)
    ok = await player.ensure_connected()
    name = player.channel.name if player.channel else "?"
    await interaction.followup.send(
        f"✅ 已进入 {name}" if ok else "❌ 进不去，稍后再试", ephemeral=True
    )





# ---------------------------------------------------------------- main
def main() -> None:
    token = load_token()
    if not token:
        logger.error(
            "No token found. Set DISCORD_BOT_TOKEN or create %s", TOKEN_PATH
        )
        sys.exit(2)
    logger.info("Starting aespary 24/7 music bot")
    bot.run(token, log_handler=None)


if __name__ == "__main__":
    main()
