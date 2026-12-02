"""Discord attendance bot — Render Web Service / Background Worker + Supabase Data API.

Render build: pip install 'discord.py>=2.4,<3' 'supabase>=2,<3' tzdata
Render start: python -u bot.py
Environment: DISCORD_BOT_TOKEN, SUPABASE_URL, SUPABASE_KEY (server-only secret or service_role)
Run only one instance of this bot against this database. Run discord_attendance_setup.sql first.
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
from discord.ext import commands

KST = ZoneInfo("Asia/Seoul")
MIN_SECONDS = 1800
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


def api():
    if supabase is None:
        raise RuntimeError("Supabase client is not initialized")
    return supabase


async def rpc(name, params):
    result = await api().rpc(name, params).execute()
    return result.data


async def setup_database():
    global supabase
    supabase = await acreate_client(SUPABASE_URL, SUPABASE_KEY)
    # Check the new tables and RPC, without touching existing project data.
    for table in ("discord_settings", "discord_daily_stats", "discord_active_sessions"):
        await api().table(table).select("guild_id").limit(1).execute()
    await rpc("discord_monthly_stats", {
        "p_guild_id": 0, "p_start": "2000-01-01", "p_end": "2000-02-01",
        "p_user_id": None,
    })
    log.info("Supabase API connected; tables and stats RPC ready")


class AttendanceBot(commands.Bot):
    async def setup_hook(self):
        await setup_database()
        synced = await self.tree.sync()
        log.info("Slash commands synced: %s", len(synced))


bot = AttendanceBot(command_prefix="!", intents=intents)


async def get_category(guild_id):
    result = await api().table("discord_settings").select("category_id").eq(
        "guild_id", guild_id
    ).limit(1).execute()
    return int(result.data[0]["category_id"]) if result.data else None


def snapshot(guild, category_id):
    return [
        {"user_id": member.id, "channel_id": channel.id}
        for channel in guild.voice_channels if channel.category_id == category_id
        for member in channel.members if not member.bot
    ]


async def reset_sessions(guild, category_id, now, count_existing):
    return await rpc("discord_reset_sessions", {
        "p_guild_id": guild.id, "p_category_id": category_id,
        "p_event_at": now.isoformat(), "p_sessions": snapshot(guild, category_id),
        "p_count_existing": count_existing,
    })


@bot.event
async def on_voice_state_update(member, before, after):
    if member.bot or before.channel == after.channel:
        return
    if not initialized.is_set():
        return
    now = datetime.now(KST)
    async with session_lock:
        result = await rpc("discord_voice_event", {
            "p_guild_id": member.guild.id, "p_user_id": member.id,
            "p_before_category": getattr(before.channel, "category_id", None),
            "p_after_category": getattr(after.channel, "category_id", None),
            "p_after_channel": getattr(after.channel, "id", None),
            "p_event_at": now.isoformat(),
        })
        if result["was_inside"]:
            seconds = result.get("seconds")
            log.info("EXIT guild=%s user=%s channel=%s seconds=%s counted=%s",
                     member.guild.id, member.id, before.channel.id, seconds,
                     seconds is not None and seconds >= MIN_SECONDS)
        if result["is_inside"]:
            log.info("JOIN guild=%s user=%s channel=%s",
                     member.guild.id, member.id, after.channel.id)


@bot.tree.command(name="setcategory", description="음성 이용 기록 카테고리 설정")
@app_commands.guild_only()
@app_commands.checks.has_permissions(administrator=True)
async def setcategory(interaction: discord.Interaction, category: discord.CategoryChannel):
    await interaction.response.defer(ephemeral=True, thinking=True)
    async with session_lock:
        await reset_sessions(interaction.guild, category.id, datetime.now(KST), True)
    log.info("CATEGORY guild=%s category=%s", interaction.guild_id, category.id)
    await interaction.followup.send(
        f"기록 카테고리가 **{category.name}**으로 설정됐습니다.", ephemeral=True
    )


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


@bot.tree.command(name="mystats", description="나의 이번 달 음성 이용 기록")
@app_commands.guild_only()
async def mystats(interaction: discord.Interaction):
    await interaction.response.defer(ephemeral=True, thinking=True)
    today = datetime.now(KST)
    count, seconds = await get_stats(interaction.guild_id, interaction.user.id, today.year, today.month)
    await interaction.followup.send(
        f"**{today.year}년 {today.month}월 내 이용 기록**\n"
        f"이용 횟수: {count}회\n총 이용 시간: {format_time(seconds)}",
        ephemeral=True,
    )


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
        log.error("Command failed: %s", interaction.command, exc_info=error)
        message = "명령어 처리 중 오류가 발생했습니다. 관리자에게 문의하세요."
    if interaction.response.is_done():
        await interaction.followup.send(message, ephemeral=True)
    else:
        await interaction.response.send_message(message, ephemeral=True)


@bot.event
async def on_ready():
    # Preserve original restart behavior: discard unfinished sessions and
    # begin measuring users who are currently in configured voice channels.
    initialized.clear()
    try:
        async with session_lock:
            total = 0
            for guild in bot.guilds:
                category_id = await get_category(guild.id)
                if category_id is not None:
                    total += int(await reset_sessions(guild, category_id, datetime.now(KST), False))
            initialized.set()
        log.info("봇 로그인 성공: %s | guilds=%s | active=%s", bot.user, len(bot.guilds), total)
    except Exception:
        log.exception("Session initialization failed; stopping worker")
        await bot.close()


@bot.event
async def on_disconnect():
    log.warning("Discord Gateway disconnected")


@bot.event
async def on_resumed():
    log.info("Discord Gateway session resumed")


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
