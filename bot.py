"""Discord attendance bot — Render Background Worker + Supabase PostgreSQL.

Render build: pip install 'discord.py>=2.4,<3' 'psycopg[binary]>=3.2,<4' tzdata
Render start: python -u bot.py
Environment: DISCORD_BOT_TOKEN, DATABASE_URL (Supabase session pooler, SSL)
Run only one instance of this bot against this database/schema.
"""

import asyncio
import logging
import os
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import discord
import psycopg
from discord import app_commands
from discord.ext import commands

KST = ZoneInfo("Asia/Seoul")
MIN_SECONDS = 1800
TOKEN = os.environ.get("DISCORD_BOT_TOKEN", "").strip()
DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
log = logging.getLogger("attendance")

intents = discord.Intents.default()
intents.guilds = True
intents.members = True
intents.voice_states = True

# Serialize session mutations within a single worker. Read-only stats queries
# use separate connections and see committed data.
session_lock = asyncio.Lock()
initialized = asyncio.Event()


@asynccontextmanager
async def db_connect():
    # Each operation commits on successful exit; rolls back on error.
    async with await psycopg.AsyncConnection.connect(
        DATABASE_URL, sslmode="require", connect_timeout=10,
        prepare_threshold=None,
    ) as db:
        yield db


async def setup_database():
    # Dedicated schema avoids collisions with existing Supabase project tables.
    async with db_connect() as db:
        await db.execute("CREATE SCHEMA IF NOT EXISTS discord_attendance")
        await db.execute("REVOKE ALL ON SCHEMA discord_attendance FROM PUBLIC, anon, authenticated")
        await db.execute("""
            CREATE TABLE IF NOT EXISTS discord_attendance.settings (
                guild_id BIGINT PRIMARY KEY,
                category_id BIGINT
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS discord_attendance.daily_stats (
                guild_id BIGINT NOT NULL,
                user_id BIGINT NOT NULL,
                day DATE NOT NULL,
                attended INTEGER NOT NULL DEFAULT 1,
                seconds BIGINT NOT NULL DEFAULT 0,
                PRIMARY KEY (guild_id, user_id, day)
            )
        """)
        await db.execute("""
            CREATE TABLE IF NOT EXISTS discord_attendance.active_sessions (
                guild_id BIGINT NOT NULL,
                user_id BIGINT NOT NULL,
                channel_id BIGINT NOT NULL,
                started_at TIMESTAMPTZ NOT NULL,
                PRIMARY KEY (guild_id, user_id)
            )
        """)
        await db.execute("""
            CREATE INDEX IF NOT EXISTS daily_stats_guild_day_idx
            ON discord_attendance.daily_stats (guild_id, day)
        """)
    log.info("Supabase DB connected; tables ready")


class AttendanceBot(commands.Bot):
    async def setup_hook(self):
        await setup_database()
        synced = await self.tree.sync()
        log.info("Slash commands synced: %s", len(synced))


bot = AttendanceBot(command_prefix="!", intents=intents)


async def get_category(db, guild_id):
    cursor = await db.execute("""
        SELECT category_id FROM discord_attendance.settings WHERE guild_id=%s
    """, (guild_id,))
    row = await cursor.fetchone()
    return row[0] if row else None


async def start_session(db, member, channel, started_at):
    await db.execute("""
        INSERT INTO discord_attendance.active_sessions
            (guild_id, user_id, channel_id, started_at)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (guild_id, user_id) DO UPDATE SET
            channel_id=EXCLUDED.channel_id,
            started_at=EXCLUDED.started_at
    """, (member.guild.id, member.id, channel.id, started_at))


async def stop_session(db, guild_id, user_id, ended_at):
    cursor = await db.execute("""
        SELECT started_at FROM discord_attendance.active_sessions
        WHERE guild_id=%s AND user_id=%s FOR UPDATE
    """, (guild_id, user_id))
    session = await cursor.fetchone()
    if not session:
        return None

    seconds = int((ended_at - session[0]).total_seconds())
    # Preserve original rule: each individual session must reach 30 minutes.
    # Entire qualifying duration belongs to the exit date in Korea time.
    if seconds >= MIN_SECONDS:
        await db.execute("""
            INSERT INTO discord_attendance.daily_stats AS stats
                (guild_id, user_id, day, attended, seconds)
            VALUES (%s, %s, %s, 1, %s)
            ON CONFLICT (guild_id, user_id, day) DO UPDATE SET
                seconds=stats.seconds + EXCLUDED.seconds,
                attended=1
        """, (guild_id, user_id, ended_at.astimezone(KST).date(), seconds))

    await db.execute("""
        DELETE FROM discord_attendance.active_sessions
        WHERE guild_id=%s AND user_id=%s
    """, (guild_id, user_id))
    return seconds


def is_target(channel, category_id):
    return channel is not None and channel.category_id == category_id


@bot.event
async def on_voice_state_update(member, before, after):
    if member.bot:
        return
    # Mute/deafen/video changes are not entry/exit events.
    if before.channel == after.channel:
        return
    if not initialized.is_set():
        return

    now = datetime.now(KST)
    async with session_lock:
        async with db_connect() as db:
            category_id = await get_category(db, member.guild.id)
            if category_id is None:
                return
            was_inside = is_target(before.channel, category_id)
            is_inside = is_target(after.channel, category_id)
            if not was_inside and not is_inside:
                return

            seconds = None
            if was_inside:
                seconds = await stop_session(db, member.guild.id, member.id, now)
            if is_inside:
                await start_session(db, member, after.channel, now)

        # Only log success after the DB transaction has committed.
        if was_inside:
            log.info("EXIT guild=%s user=%s channel=%s seconds=%s counted=%s",
                     member.guild.id, member.id, before.channel.id, seconds,
                     seconds is not None and seconds >= MIN_SECONDS)
        if is_inside:
            log.info("JOIN guild=%s user=%s channel=%s",
                     member.guild.id, member.id, after.channel.id)


@bot.tree.command(name="setcategory", description="음성 이용 기록 카테고리 설정")
@app_commands.guild_only()
@app_commands.checks.has_permissions(administrator=True)
async def setcategory(interaction: discord.Interaction, category: discord.CategoryChannel):
    await interaction.response.defer(ephemeral=True, thinking=True)
    async with session_lock:
        now = datetime.now(KST)
        async with db_connect() as db:
            cursor = await db.execute("""
                SELECT user_id FROM discord_attendance.active_sessions WHERE guild_id=%s
            """, (interaction.guild_id,))
            for (user_id,) in await cursor.fetchall():
                await stop_session(db, interaction.guild_id, user_id, now)
            await db.execute("""
                INSERT INTO discord_attendance.settings (guild_id, category_id)
                VALUES (%s, %s)
                ON CONFLICT (guild_id) DO UPDATE SET category_id=EXCLUDED.category_id
            """, (interaction.guild_id, category.id))
            for channel in interaction.guild.voice_channels:
                if channel.category_id == category.id:
                    for member in channel.members:
                        if not member.bot:
                            await start_session(db, member, channel, now)
    log.info("CATEGORY guild=%s category=%s", interaction.guild_id, category.id)
    await interaction.followup.send(
        f"기록 카테고리가 **{category.name}**으로 설정됐습니다.", ephemeral=True
    )


def month_bounds(year, month):
    start = date(year, month, 1)
    end = date(year + 1, 1, 1) if month == 12 else date(year, month + 1, 1)
    return start, end


async def get_stats(guild_id, user_id, year, month):
    start, end = month_bounds(year, month)
    async with db_connect() as db:
        cursor = await db.execute("""
            SELECT COALESCE(SUM(attended), 0), COALESCE(SUM(seconds), 0)
            FROM discord_attendance.daily_stats
            WHERE guild_id=%s AND user_id=%s AND day >= %s AND day < %s
        """, (guild_id, user_id, start, end))
        count, seconds = await cursor.fetchone()
    return int(count), int(seconds)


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
    start, end = month_bounds(year, month)
    async with db_connect() as db:
        cursor = await db.execute("""
            SELECT user_id, SUM(attended), SUM(seconds)
            FROM discord_attendance.daily_stats
            WHERE guild_id=%s AND day >= %s AND day < %s
            GROUP BY user_id
            ORDER BY SUM(attended) DESC, SUM(seconds) DESC
        """, (interaction.guild_id, start, end))
        rows = await cursor.fetchall()

    if not rows:
        await interaction.followup.send("해당 월의 기록이 없습니다.", ephemeral=True)
        return

    pages = []
    lines = []
    size = 0
    for rank, (user_id, count, seconds) in enumerate(rows, 1):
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
            now = datetime.now(KST)
            async with db_connect() as db:
                await db.execute("DELETE FROM discord_attendance.active_sessions")
                total = 0
                for guild in bot.guilds:
                    category_id = await get_category(db, guild.id)
                    if category_id is None:
                        continue
                    for channel in guild.voice_channels:
                        if channel.category_id == category_id:
                            for member in channel.members:
                                if not member.bot:
                                    await start_session(db, member, channel, now)
                                    total += 1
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


if __name__ == "__main__":
    if not TOKEN or not DATABASE_URL:
        raise SystemExit("Set DISCORD_BOT_TOKEN and DATABASE_URL in the environment.")
    bot.run(TOKEN, log_handler=None)
    if not initialized.is_set():
        raise SystemExit(1)
