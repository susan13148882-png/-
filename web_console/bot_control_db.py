"""
bot_control_db.py
─────────────────────────────────────────────────────────────
Bot 端的两个职责：
  1. bot_heartbeat_loop   — 每 30 秒写一次心跳到 bot_status 表
  2. bot_command_worker   — 每 3 秒轮询 bot_commands 表，执行 pending 指令

使用方法（在 bot.py 的 post_init 里加两行）：
    from bot_control_db import bot_heartbeat_loop, bot_command_worker
    asyncio.create_task(bot_heartbeat_loop(app))
    asyncio.create_task(bot_command_worker(app))
─────────────────────────────────────────────────────────────
"""

import asyncio
import json
import time
from datetime import datetime, timezone

from telegram.ext import Application

# 复用你现有的 get_pool 和 logger
from database import get_pool
from bot_modules.config import logger   # 按你实际路径调整

# ── 模块级计数器（与 bot.py 里的 inc_recv 共用）─────────────────
_start_time = time.time()
_msg_recv   = 0
_msg_sent   = 0

def inc_recv():
    global _msg_recv
    _msg_recv += 1

def inc_sent():
    global _msg_sent
    _msg_sent += 1


# ════════════════════════════════════════════════════════════
#  1. 心跳 Loop — 每 30 秒更新 bot_status 表
# ════════════════════════════════════════════════════════════
async def bot_heartbeat_loop(app: Application) -> None:
    """照抄你现有的 worker_loop 模式"""
    await asyncio.sleep(5)   # 启动延迟，等 DB 连接池就绪

    # 尝试获取 bot username（只做一次）
    bot_username = "unknown"
    try:
        me = await app.bot.get_me()
        bot_username = f"@{me.username}"
    except Exception:
        pass

    while True:
        try:
            pool = await get_pool()
            uptime = int(time.time() - _start_time)

            async with pool.acquire() as conn:
                await conn.execute("""
                    UPDATE bot_status SET
                        is_online      = TRUE,
                        bot_username   = $1,
                        uptime_seconds = $2,
                        msg_recv       = $3,
                        msg_sent       = $4,
                        last_heartbeat = NOW()
                    WHERE id = 1
                """, bot_username, uptime, _msg_recv, _msg_sent)

        except Exception:
            logger.exception("[bot_heartbeat] 心跳写入失败")

        await asyncio.sleep(30)


# ════════════════════════════════════════════════════════════
#  2. 指令 Worker — 每 3 秒轮询 bot_commands 表
# ════════════════════════════════════════════════════════════
async def bot_command_worker(app: Application) -> None:
    """照抄你现有的 worker_loop 模式"""
    await asyncio.sleep(10)  # 启动延迟

    while True:
        try:
            await _process_pending_commands(app)
        except Exception:
            logger.exception("[bot_command_worker] 处理指令时出错")

        await asyncio.sleep(3)   # 每 3 秒检查一次


async def _process_pending_commands(app: Application) -> None:
    pool = await get_pool()

    async with pool.acquire() as conn:
        # 取出所有 pending 指令（一次最多处理 20 条）
        rows = await conn.fetch("""
            SELECT id, command_type, payload
            FROM bot_commands
            WHERE status = 'pending'
            ORDER BY created_at ASC
            LIMIT 20
        """)

        for row in rows:
            cmd_id   = row["id"]
            cmd_type = row["command_type"]
            payload  = row["payload"]   # asyncpg 自动反序列化 JSONB 为 dict

            try:
                await _execute_command(app, conn, cmd_type, payload)

                # 标记成功
                await conn.execute("""
                    UPDATE bot_commands
                    SET status = 'done', executed_at = NOW()
                    WHERE id = $1
                """, cmd_id)

                logger.info(f"[bot_command] ✓ id={cmd_id} type={cmd_type}")

            except Exception as e:
                # 标记失败，记录错误
                await conn.execute("""
                    UPDATE bot_commands
                    SET status = 'failed',
                        executed_at = NOW(),
                        error_msg = $1
                    WHERE id = $2
                """, str(e)[:500], cmd_id)

                logger.error(f"[bot_command] ✗ id={cmd_id} type={cmd_type} err={e}")


async def _execute_command(app: Application, conn, cmd_type: str, payload: dict) -> None:
    """
    根据 command_type 执行具体操作
    新增指令类型时，在这里加 elif 即可
    """

    if cmd_type == "send_message":
        # payload: { "user_id": 123456789, "message": "...", "parse_mode": "HTML" }
        user_id    = int(payload["user_id"])
        message    = payload["message"]
        parse_mode = payload.get("parse_mode", "HTML")

        await app.bot.send_message(
            chat_id    = user_id,
            text       = message,
            parse_mode = parse_mode,
        )
        inc_sent()

    elif cmd_type == "broadcast":
        # payload: { "message": "...", "user_ids": [111, 222, 333] }
        message  = payload["message"]
        user_ids = payload.get("user_ids", [])

        for uid in user_ids:
            try:
                await app.bot.send_message(
                    chat_id    = int(uid),
                    text       = message,
                    parse_mode = "HTML",
                )
                inc_sent()
                await asyncio.sleep(0.05)   # 避免触发 Telegram 频率限制
            except Exception as e:
                logger.warning(f"[broadcast] uid={uid} 发送失败: {e}")

    elif cmd_type == "clear_sessions":
        # payload: {} （无需参数）
        # 清空你 bot.py 里的 user_sessions 字典
        # 如果 user_sessions 在其他模块，改成对应的 import
        try:
            import bot as bot_module
            sessions = getattr(bot_module, "user_sessions", {})
            count = len(sessions)
            sessions.clear()
            logger.info(f"[clear_sessions] 已清空 {count} 个会话")
        except Exception as e:
            raise RuntimeError(f"清空会话失败: {e}")

    else:
        raise ValueError(f"未知指令类型: {cmd_type}")
