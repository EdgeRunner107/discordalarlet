"""Discord attendance bot — Render Web Service / Background Worker + Supabase Data API.

Render build: pip install 'discord.py>=2.4,<3' 'supabase>=2,<3' tzdata
Render start: python -u bot.py
Environment: DISCORD_BOT_TOKEN, SUPABASE_URL, SUPABASE_KEY (server-only secret or service_role)
Run only one instance against this database; the v2 RPCs must already be installed.
"""

import asyncio
import logging
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import discord
from supabase import AsyncClient, acreate_client
from discord import app_commands
from discord.ext import commands, tasks

KST = ZoneInfo("Asia/Seoul")
MIN_SECONDS = 3600
TOKEN = os.environ.get("DISCORD_BOT_TOKEN", "").strip()
SUPABASE_URL = os.environ.get("SUPABASE_URL", "").strip()
SUPABASE_KEY = os.environ.get("SUPABASE_KEY", "").strip()
supabase: AsyncClient | None = None

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("attendance")
logging.getLogger("httpx").setLevel(logging.WARNING)

intents = discord.Intents.default()
intents.guilds = True
intents.members = True
intents.voice_states = True

# Serialize session mutations within a single worker. Read-only stats queries
# use separate connections and see committed data.
session_lock = asyncio.Lock()
initialized = asyncio.Event()
gateway_connected = False
connection_generation = 0
# All observed human voice states, including channels outside tracked categories.
# These let a snapshot reconcile a move whose event is still waiting for the lock.
observed_states = {}
snapshot_times = {}


def api():
    if supabase is None:
        raise RuntimeError("Supabase client is not initialized")
    return supabase


async def rpc(name, params):
    try:
        result = await api().rpc(name, params).execute()
        return result.data
    except Exception as error:
        # Do not log exception bodies/headers: they can contain credentials.
        log.error("RPC failed operation=%s guild=%s error=%s", name,
                  params.get("p_guild_id"), type(error).__name__)
        raise


async def setup_database():
    global supabase
    supabase = await acreate_client(SUPABASE_URL, SUPABASE_KEY)
    # Read-only checks; never run migrations or modify attendance at startup here.
    for table in ("discord_settings", "discord_daily_stats", "discord_active_sessions"):
        await api().table(table).select("guild_id").limit(1).execute()
    await rpc("discord_monthly_stats", {
        "p_guild_id": 0, "p_start": "2000-01-01", "p_end": "2000-02-01",
        "p_user_id": None,
    })
    await rpc("discord_categories_v2", {"p_guild_id": 0})
    await rpc("discord_recent_sessions_v2", {"p_guild_id": 0})
    await rpc("discord_today_progress_v2", {"p_guild_id": 0, "p_user_id": 0})
    log.info("Supabase API connected; tables and stats RPC ready")


class AttendanceBot(commands.Bot):
    async def setup_hook(self):
        await setup_database()
        synced = await self.tree.sync()
        log.info("Slash commands synced: %s", len(synced))
        if not checkpoint_sessions.is_running():
            checkpoint_sessions.start()

    async def close(self):
        checkpoint_sessions.cancel()
        await super().close()


bot = AttendanceBot(command_prefix="!", intents=intents)


def snapshot(guild):
    # Keep Discord snowflakes as Python integers, including inside jsonb arrays.
    return [
        {"user_id": member.id, "channel_id": channel.id,
         "category_id": channel.category_id}
        for channel in (*guild.voice_channels, *guild.stage_channels)
        for member in channel.members if not member.bot
    ]


def remember_snapshot(guild_id, sessions, at):
    observed_states[guild_id] = {s["user_id"]: s for s in sessions}
    snapshot_times[guild_id] = at


async def voice_transition(guild_id, user_id, before_channel, after, at):
    await rpc("discord_voice_event_v2", {
        "p_guild_id": guild_id, "p_user_id": user_id,
        "p_before_channel": before_channel,
        "p_after_category": after["category_id"] if after else None,
        "p_after_channel": after["channel_id"] if after else None,
        "p_event_at": at.isoformat(),
    })


async def reconcile_snapshot(guild_id, sessions, at):
    # sync_v2 only checkpoints identical channel/category tuples. Reconcile any
    # missed move first, through the voice RPC, so a move cannot drop its tail.
    previous = observed_states.get(guild_id, {})
    current = {s["user_id"]: s for s in sessions}
    for user_id in previous.keys() | current.keys():
        before, after = previous.get(user_id), current.get(user_id)
        if before != after:
            await voice_transition(guild_id, user_id,
                                   before["channel_id"] if before else None, after, at)


async def sync_sessions(guild_id, sessions, at, reset=False):
    return await rpc("discord_sync_sessions_v2", {
        "p_guild_id": guild_id, "p_at": at.isoformat(),
        "p_sessions": sessions, "p_reset": reset,
    })


def tracking_ready():
    return gateway_connected and bot.is_ready() and initialized.is_set()


@bot.event
async def on_voice_state_update(member, before, after):
    if member.bot or before.channel == after.channel:
        return
    now = datetime.now(KST)
    generation = connection_generation
    async with session_lock:
        if generation != connection_generation or not tracking_ready():
            return
        if now <= snapshot_times.get(member.guild.id, datetime.min.replace(tzinfo=KST)):
            return  # A newer snapshot has already incorporated this event.
        states = observed_states.setdefault(member.guild.id, {})
        known = states.get(member.id)
        next_state = ({"user_id": member.id, "channel_id": after.channel.id,
                       "category_id": after.channel.category_id} if after.channel else None)
        if known == next_state:
            return
        if (known["channel_id"] if known else None) != getattr(before.channel, "id", None):
            return  # Stale event; the next live snapshot reconciles current state.
        try:
            await voice_transition(member.guild.id, member.id,
                                   getattr(before.channel, "id", None), next_state, now)
            if next_state:
                states[member.id] = next_state
            else:
                states.pop(member.id, None)
        except Exception:
            initialized.clear()  # Reset from live state before any further credit.


async def configure_category(interaction, category, add):
    async with session_lock:
        if not tracking_ready() or interaction.guild.unavailable:
            return None
        at = datetime.now(KST)
        sessions = snapshot(interaction.guild)
        try:
            await reconcile_snapshot(interaction.guild_id, sessions, at)
            result = await rpc("discord_configure_category_v2", {
                "p_guild_id": interaction.guild_id, "p_category_id": category.id,
                "p_at": at.isoformat(), "p_sessions": sessions, "p_add": add,
            })
            remember_snapshot(interaction.guild_id, sessions, at)
            return result
        except Exception:
            initialized.clear()
            raise


@bot.tree.command(name="setcategory", description="음성 이용 기록 카테고리 설정")
@app_commands.guild_only()
@app_commands.checks.has_permissions(administrator=True)
async def setcategory(interaction: discord.Interaction, category: discord.CategoryChannel):
    await interaction.response.defer(ephemeral=True, thinking=True)
    result = await configure_category(interaction, category, False)
    if result is None:
        await interaction.followup.send("음성 상태를 재연결 중입니다. 잠시 후 다시 시도해 주세요.", ephemeral=True)
        return
    log.info("CATEGORY guild=%s category=%s", interaction.guild_id, category.id)
    await interaction.followup.send(
        f"기록 카테고리가 **{category.name}**으로 설정됐습니다.", ephemeral=True
    )


@bot.tree.command(name="addcategory", description="음성 이용 기록 카테고리 추가")
@app_commands.guild_only()
@app_commands.checks.has_permissions(administrator=True)
async def addcategory(interaction: discord.Interaction, category: discord.CategoryChannel):
    await interaction.response.defer(ephemeral=True, thinking=True)
    result = await configure_category(interaction, category, True)
    if result is None:
        message = "음성 상태를 재연결 중입니다. 잠시 후 다시 시도해 주세요."
    else:
        name = discord.utils.escape_markdown(category.name)
        status = "추가 목록에 등록했습니다" if result["added"] else "이미 추가 목록에 등록되어 있습니다"
        message = f"**{name}**: {status}. 현재 추적 인원: {int(result['active'])}명"
    await interaction.followup.send(message, ephemeral=True)


def month_bounds(year, month):
    start = date(year, month, 1)
    end = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
    return start, end


async def monthly_rows(guild_id, year, month, user_id=None):
    start, end = month_bounds(year, month)
    return await rpc("discord_monthly_stats", {
        "p_guild_id": guild_id, "p_start": start.isoformat(),
        "p_end": end.isoformat(), "p_user_id": user_id,
    })


async def get_stats(guild_id, user_id, year, month):
    rows = await monthly_rows(guild_id, year, month, user_id)
    if not rows:
        return 0, 0
    return int(rows[0]["attended"]), int(rows[0]["seconds"])


def format_time(seconds):
    seconds = int(seconds)
    return f"{seconds // 3600}시간 {(seconds % 3600) // 60}분"


def format_duration_ms(milliseconds):
    seconds = max(0, int(milliseconds)) // 1000
    return f"{seconds // 60}분 {seconds % 60}초"


@bot.tree.command(name="mystats", description="나의 이번 달 음성 이용 기록")
@app_commands.guild_only()
async def mystats(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True, thinking=True)
    today = datetime.now(KST)
    count, seconds = await get_stats(interaction.guild_id, interaction.user.id, today.year, today.month)
    rows = await rpc("discord_today_progress_v2", {
        "p_guild_id": interaction.guild_id, "p_user_id": interaction.user.id,
    })
    progress = rows[0] if rows else {"tracked_ms": 0, "attended": False}
    tracked_ms = int(progress["tracked_ms"])
    attended = progress["attended"]
    # Only persisted daily progress determines attendance and the remaining time.
    remaining_ms = 0 if attended else max(0, MIN_SECONDS * 1000 - tracked_ms)
    await interaction.followup.send(
        f"**{today.year}년 {today.month}월 내 이용 기록**\n"
        f"이용 횟수: {count}회\n총 이용 시간: {format_time(seconds)}\n"
        f"오늘 DB에 저장된 인정 시간: {format_duration_ms(tracked_ms)}\n"
        f"오늘 출석: {'완료' if attended else '미완료'}\n"
        f"출석까지 남은 시간: {format_duration_ms(remaining_ms + 999 if remaining_ms else 0)}",
        ephemeral=True,
    )


def cached_name(guild, object_id, member=False):
    if object_id is None:
        return "없음"
    object_id = int(object_id)
    obj = guild.get_member(object_id) if member else guild.get_channel(object_id)
    name = (obj.display_name if member else obj.name) if obj else str(object_id)
    # Names are user controlled. Bound each line even after Markdown escaping.
    return discord.utils.escape_markdown(name[:100]).replace("\n", " ").replace("\r", " ")


def recent_pages(guild, rows, now):
    groups = {}
    for row in rows:
        key = (int(row["category_id"]) if row["category_id"] is not None else None,
               int(row["channel_id"]))
        groups.setdefault(key, []).append(row)
    pages, lines = [], []
    size = 0
    for (category_id, channel_id), members in groups.items():
        heading = (f"**{cached_name(guild, category_id)} / "
                   f"{cached_name(guild, channel_id)}**")
        for index, row in enumerate(members):
            started_at = datetime.fromisoformat(row["started_at"].replace("Z", "+00:00"))
            elapsed_ms = max(0, (now - started_at).total_seconds() * 1000)
            line = (f"• {cached_name(guild, row['user_id'], member=True)} | "
                    f"세션 {format_duration_ms(elapsed_ms)} | "
                    f"오늘 저장 {format_duration_ms(row['today_tracked_ms'])} | "
                    f"출석 {'완료' if row['today_attended'] else '미완료'}")
            prefix = [heading] if index == 0 else []
            # Count UTF-16 code units too (e.g. emoji), leaving room below 4096.
            addition = "\n".join(prefix + [line])
            units = len(addition.encode("utf-16-le")) // 2 + 1
            if lines and size + units > 3600:
                pages.append("\n".join(lines))
                lines, size = [], 0
                prefix = [heading]  # Repeat group context on continuation pages.
                addition = "\n".join(prefix + [line])
                units = len(addition.encode("utf-16-le")) // 2 + 1
            lines.append(addition)
            size += units
    if lines:
        pages.append("\n".join(lines))
    return pages


@bot.tree.command(name="recentlist", description="현재 추적 중인 음성 이용 현황")
@app_commands.guild_only()
@app_commands.checks.has_permissions(manage_guild=True)
async def recentlist(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True, thinking=True)
    try:
        rows = await rpc("discord_recent_sessions_v2", {"p_guild_id": interaction.guild_id})
    except Exception:
        await interaction.followup.send("DB 조회 오류로 현재 추적 현황을 불러오지 못했습니다.", ephemeral=True)
        return
    if not rows:
        await interaction.followup.send("현재 추적 중인 인원이 없습니다.", ephemeral=True)
        return
    pages = recent_pages(interaction.guild, rows, datetime.now(KST))
    for index, page in enumerate(pages, 1):
        embed = discord.Embed(title=f"현재 추적 중: 총 {len(rows)}명", description=page,
                              color=discord.Color.blue())
        embed.set_footer(text=f"{index}/{len(pages)} · 최근 확인된 DB 세션 기준")
        await interaction.followup.send(embed=embed, ephemeral=True,
                                        allowed_mentions=discord.AllowedMentions.none())


async def show_monthly(interaction, year, month):
    await interaction.response.defer(ephemeral=True, thinking=True)
    rows = await monthly_rows(interaction.guild_id, year, month)
    if not rows:
        await interaction.followup.send("해당 월의 기록이 없습니다.", ephemeral=True)
        return

    pages = []
    lines = []
    size = 0
    for rank, row in enumerate(rows, 1):
        user_id, count, seconds = int(row["user_id"]), int(row["attended"]), int(row["seconds"])
        member = interaction.guild.get_member(user_id)
        name = member.display_name if member else "탈퇴한 회원"
        line = f"{rank}. **{discord.utils.escape_markdown(name)}** | {count}회 | {format_time(seconds)}"
        # Keep each embed below Discord's description size limit.
        if lines and size + len(line) + 1 > 3800:
            pages.append("\n".join(lines))
            lines, size = [], 0
        lines.append(line)
        size += len(line) + 1
    if lines:
        pages.append("\n".join(lines))

    for i, page in enumerate(pages, 1):
        embed = discord.Embed(
            title=f"{year}년 {month}월 음성 이용 통계",
            description=page, color=discord.Color.blue(),
        )
        if len(pages) > 1:
            embed.set_footer(text=f"{i}/{len(pages)}")
        await interaction.followup.send(embed=embed, ephemeral=True)


@bot.tree.command(name="monthly", description="이번 달 전체 이용 통계")
@app_commands.guild_only()
@app_commands.checks.has_permissions(manage_guild=True)
async def monthly(interaction: discord.Interaction):
    today = datetime.now(KST)
    await show_monthly(interaction, today.year, today.month)


@bot.tree.command(name="lastmonth", description="지난달 전체 이용 통계")
@app_commands.guild_only()
@app_commands.checks.has_permissions(manage_guild=True)
async def lastmonth(interaction: discord.Interaction):
    last = datetime.now(KST).replace(day=1) - timedelta(days=1)
    await show_monthly(interaction, last.year, last.month)


@bot.tree.command(name="userstats", description="특정 회원의 이번 달 이용 기록")
@app_commands.guild_only()
@app_commands.checks.has_permissions(manage_guild=True)
async def userstats(interaction: discord.Interaction, member: discord.Member):
    await interaction.response.defer(ephemeral=True, thinking=True)
    today = datetime.now(KST)
    count, seconds = await get_stats(interaction.guild_id, member.id, today.year, today.month)
    await interaction.followup.send(
        f"**{member.display_name} 이용 기록**\n"
        f"이용 횟수: {count}회\n총 이용 시간: {format_time(seconds)}",
        ephemeral=True,
    )


@bot.tree.error
async def on_app_command_error(interaction: discord.Interaction, error: app_commands.AppCommandError):
    if isinstance(error, app_commands.MissingPermissions):
        message = "이 명령어를 사용할 권한이 없습니다."
    else:
        log.error("Command failed operation=%s error=%s", interaction.command, type(error).__name__)
        message = "명령어 처리 중 오류가 발생했습니다. 관리자에게 문의하세요."
    if interaction.response.is_done():
        await interaction.followup.send(message, ephemeral=True)
    else:
        await interaction.response.send_message(message, ephemeral=True)


async def restore_sessions_locked(generation):
    total = 0
    for guild in bot.guilds:
        if generation != connection_generation or not gateway_connected or not bot.is_ready():
            return
        if guild.unavailable:
            return  # Retry after Discord has supplied a complete voice snapshot.
        at = datetime.now(KST)
        sessions = snapshot(guild)
        total += int(await sync_sessions(guild.id, sessions, at, reset=True))
        remember_snapshot(guild.id, sessions, at)
    if generation == connection_generation and gateway_connected and bot.is_ready():
        initialized.set()
        log.info("Voice sessions initialized guilds=%s active=%s", len(bot.guilds), total)


async def restore_connection():
    global gateway_connected, connection_generation
    gateway_connected = True
    connection_generation += 1
    generation = connection_generation
    initialized.clear()
    try:
        async with session_lock:
            await restore_sessions_locked(generation)
    except Exception as error:
        log.error("Session initialization failed; periodic retry pending error=%s", type(error).__name__)


@tasks.loop(minutes=10)
async def checkpoint_sessions():
    try:
        async with session_lock:
            if not gateway_connected or not bot.is_ready():
                return
            generation = connection_generation
            if not initialized.is_set():
                await restore_sessions_locked(generation)
                return
            for guild in bot.guilds:
                if generation != connection_generation or not tracking_ready():
                    return
                if guild.unavailable:
                    initialized.clear()
                    return
                at = datetime.now(KST)
                sessions = snapshot(guild)
                await reconcile_snapshot(guild.id, sessions, at)
                await sync_sessions(guild.id, sessions, at)
                remember_snapshot(guild.id, sessions, at)
    except Exception as error:
        initialized.clear()
        log.error("Periodic checkpoint failed; retry pending error=%s", type(error).__name__)


@bot.event
async def on_ready():
    await restore_connection()


@bot.event
async def on_disconnect():
    global gateway_connected, connection_generation
    gateway_connected = False
    connection_generation += 1
    generation = connection_generation
    initialized.clear()
    at = datetime.now(KST)
    log.warning("Discord Gateway disconnected")
    async with session_lock:
        if generation != connection_generation:
            return  # A newer reconnect owns the sessions; never erase them late.
        for guild in bot.guilds:
            if generation != connection_generation:
                return
            try:
                await sync_sessions(guild.id, [], at, reset=True)
                remember_snapshot(guild.id, [], at)
            except Exception as error:
                log.error("Disconnect cleanup failed guild=%s error=%s", guild.id, type(error).__name__)


@bot.event
async def on_resumed():
    log.info("Discord Gateway session resumed")
    await restore_connection()


# Render Web Service HTTP endpoint (liveness only; no attendance data exposed).
class HealthHandler(BaseHTTPRequestHandler):
    def _respond(self, include_body=True):
        path = self.path.split("?", 1)[0]
        if path in ("/", "/health"):
            status, body = 200, b"Discord attendance bot HTTP server is running\n"
        else:
            status, body = 404, b"Not found\n"
        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        if include_body:
            self.wfile.write(body)

    def do_GET(self):
        self._respond()

    def do_HEAD(self):
        self._respond(include_body=False)

    def log_message(self, format, *args):
        pass


def start_web_server():
    port = int(os.environ.get("PORT", "10000"))
    # Bind synchronously so a port error stops startup instead of going unnoticed.
    server = ThreadingHTTPServer(("0.0.0.0", port), HealthHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True, name="render-http")
    thread.start()
    log.info("HTTP server listening on 0.0.0.0:%s | GET /health", server.server_port)
    return server


if __name__ == "__main__":
    if not TOKEN or not SUPABASE_URL or not SUPABASE_KEY:
        raise SystemExit("Set DISCORD_BOT_TOKEN, SUPABASE_URL and SUPABASE_KEY in the environment.")
    http_server = start_web_server()
    try:
        bot.run(TOKEN, log_handler=None)
    finally:
        http_server.shutdown()
        http_server.server_close()
    if not initialized.is_set():
        raise SystemExit(1)
