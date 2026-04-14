"""
bot_routes.py — Web 端 Bot 控制路由
"""

import json
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

from database import get_pool
from bot_modules.config import logger
from admin_routes import SESSION_KEY

class SendMessageBody(BaseModel):
    user_id:    int
    message:    str
    parse_mode: str = "HTML"


class BroadcastBody(BaseModel):
    message:  str
    user_ids: list[int]


class BotCommandBody(BaseModel):
    command: str


def register_bot_routes(fastapi_app, templates=None):

    router = APIRouter(prefix="/api/bot", tags=["bot-control"])

    @router.get("/status")
    async def bot_status(request: Request):
        if not request.session.get("web_console_user"):
            return JSONResponse({"online": False}, status_code=401)
        try:
            pool = await get_pool()
            async with pool.acquire() as conn:
                row = await conn.fetchrow("SELECT * FROM bot_status WHERE id = 1")
            if not row:
                return JSONResponse({"online": False, "error": "no_status_row"})
            last_hb = row["last_heartbeat"]
            if last_hb.tzinfo is None:
                last_hb = last_hb.replace(tzinfo=timezone.utc)
            is_online = (datetime.now(timezone.utc) - last_hb).total_seconds() < 60
            uptime = row["uptime_seconds"] or 0
            h, rem = divmod(uptime, 3600)
            m, s = divmod(rem, 60)
            return JSONResponse({
                "online":         is_online,
                "uptime_seconds": uptime,
                "uptime_human":   f"{h}h {m}m" if h else f"{m}m {s}s",
                "msg_recv":       row["msg_recv"] or 0,
                "msg_sent":       row["msg_sent"] or 0,
                "bot_username":   row["bot_username"] or "—",
                "last_heartbeat": last_hb.isoformat(),
            })
        except Exception as e:
            logger.error(f"[bot/status] {e}")
            return JSONResponse({"online": False, "error": str(e)}, status_code=500)

    @router.post("/message")
    async def send_message(request: Request, body: SendMessageBody):
        user = request.session.get("web_console_user")
        if not user:
            raise HTTPException(401, "未登录")
        if not body.message.strip():
            raise HTTPException(400, "消息内容不能为空")
        if len(body.message) > 4096:
            raise HTTPException(400, "消息超过 4096 字符限制")
        try:
            pool = await get_pool()
            async with pool.acquire() as conn:
                cmd_id = await conn.fetchval("""
                    INSERT INTO bot_commands (command_type, payload, status, created_by)
                    VALUES ('send_message', $1::jsonb, 'pending', $2)
                    RETURNING id
                """,
                    json.dumps({
                        "user_id":    body.user_id,
                        "message":    body.message,
                        "parse_mode": body.parse_mode,
                    }),
                    user["username"],
                )
            await _log_audit(user["username"], "BOT_SEND_MESSAGE", str(body.user_id), body.message[:80])
            return JSONResponse({"status": "queued", "command_id": cmd_id})
        except HTTPException:
            raise
        except Exception as e:
            logger.error(f"[bot/message] {e}")
            raise HTTPException(500, str(e))

    @router.post("/broadcast")
    async def broadcast(request: Request, body: BroadcastBody):
        user = request.session.get("web_console_user")
        if not user:
            raise HTTPException(401, "未登录")
        if not body.user_ids:
            raise HTTPException(400, "user_ids 不能为空")
        try:
            pool = await get_pool()
            async with pool.acquire() as conn:
                cmd_id = await conn.fetchval("""
                    INSERT INTO bot_commands (command_type, payload, status, created_by)
                    VALUES ('broadcast', $1::jsonb, 'pending', $2)
                    RETURNING id
                """,
                    json.dumps({"message": body.message, "user_ids": body.user_ids}),
                    user["username"],
                )
            await _log_audit(user["username"], "BOT_BROADCAST",
                             f"{len(body.user_ids)} users", body.message[:80])
            return JSONResponse({"status": "queued", "command_id": cmd_id,
                                 "recipients": len(body.user_ids)})
        except Exception as e:
            raise HTTPException(500, str(e))

    @router.post("/command")
    async def bot_command(request: Request, body: BotCommandBody):
        user = request.session.get("web_console_user")
        if not user:
            raise HTTPException(401, "未登录")
        if body.command not in {"clear_sessions"}:
            raise HTTPException(400, f"不支持的指令: {body.command}")
        try:
            pool = await get_pool()
            async with pool.acquire() as conn:
                cmd_id = await conn.fetchval("""
                    INSERT INTO bot_commands (command_type, payload, status, created_by)
                    VALUES ($1, '{}', 'pending', $2)
                    RETURNING id
                """, body.command, user["username"])
            await _log_audit(user["username"], f"BOT_CMD_{body.command.upper()}", "bot", "")
            return JSONResponse({"status": "queued", "command_id": cmd_id})
        except Exception as e:
            raise HTTPException(500, str(e))

    @router.get("/commands/recent")
    async def recent_commands(request: Request):
        user = request.session.get("web_console_user")
        if not user:
            raise HTTPException(401, "未登录")
        try:
            pool = await get_pool()
            async with pool.acquire() as conn:
                rows = await conn.fetch("""
                    SELECT id, command_type, status, created_by,
                           created_at, executed_at, error_msg,
                           payload->>'user_id' AS user_id
                    FROM bot_commands
                    ORDER BY created_at DESC LIMIT 20
                """)
            return JSONResponse({"commands": [
                {
                    "id":          r["id"],
                    "type":        r["command_type"],
                    "status":      r["status"],
                    "created_by":  r["created_by"],
                    "created_at":  r["created_at"].isoformat() if r["created_at"] else None,
                    "executed_at": r["executed_at"].isoformat() if r["executed_at"] else None,
                    "user_id":     r["user_id"],
                    "error":       r["error_msg"],
                }
                for r in rows
            ]})
        except Exception as e:
            raise HTTPException(500, str(e))

    fastapi_app.include_router(router)
    logger.info("[bot_routes] 路由已注册：/api/bot/*")


async def _log_audit(actor, action, target, detail):
    try:
        from admin_routes import log_audit
        await log_audit(actor=actor, actor_type="ADMIN",
                        action=action, target=target, detail=detail)
    except Exception:
        pass