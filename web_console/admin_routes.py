from __future__ import annotations

from dotenv import load_dotenv
load_dotenv()

import json
import os
import uuid
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import bcrypt
from fastapi import APIRouter, Form, HTTPException, Query, Request
from fastapi.responses import JSONResponse, RedirectResponse
from fastapi.templating import Jinja2Templates
import database as db
from bot_modules.config import logger

BASE_DIR = Path(__file__).resolve().parent
WEB_DATA = BASE_DIR / "web_data"
TEMPLATES_FILE = WEB_DATA / "message_templates.json"
ACCOUNTS_FILE = WEB_DATA / "console_accounts.json"

SESSION_KEY = "web_console_user"

STATUS_GROUPS = {
    "pending": (
        "Pending Initial Review",
        "待初步审核",
        "SUBMITTED",
        "VALIDATING",
    ),
    "under_review": ("Under Review", "REFERRED", "UNDER REVIEW"),
    "closed": ("Case Closed", "CLOSED"),
}

SORT_COLS = {
    "created_at": "c.created_at",
    "updated_at": "c.updated_at",
    "amount": "c.amount",
    "status": "c.status",
    "case_no": "COALESCE(c.case_no, c.case_number)",
}

LEVEL_RANK = {"L1": 1, "L2": 2, "L3": 3}


def _env_creds() -> tuple[str, str, str]:
    user = (os.getenv("WEB_CONSOLE_USER") or os.getenv("WEB_ADMIN_USER") or "admin").strip()
    pw = os.getenv("WEB_CONSOLE_PASSWORD") or os.getenv("WEB_ADMIN_PASSWORD") or ""
    level = (os.getenv("WEB_CONSOLE_LEVEL") or "L3").strip().upper()
    if level not in LEVEL_RANK:
        level = "L3"
    return user, pw, level


def _level_ok(sess: dict, need: str) -> bool:
    lv = (sess.get("level") or "L3").upper()
    return LEVEL_RANK.get(lv, 1) >= LEVEL_RANK.get(need, 3)


def _json_safe(obj):
    if obj is None:
        return None
    if isinstance(obj, dict):
        return {k: _json_safe(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_json_safe(x) for x in obj]
    if isinstance(obj, datetime):
        return obj.astimezone(timezone.utc).isoformat()
    if isinstance(obj, Decimal):
        return float(obj)
    return obj


def _ensure_web_data() -> None:
    WEB_DATA.mkdir(parents=True, exist_ok=True)


def _load_templates_store() -> dict:
    _ensure_web_data()
    if not TEMPLATES_FILE.is_file():
        seed = {
            "welcome_case": {
                "message_key": "welcome_case",
                "category": "通用",
                "content": "案号 {{case_no}} 当前状态：{{status}}。",
            }
        }
        TEMPLATES_FILE.write_text(json.dumps(seed, ensure_ascii=False, indent=2), encoding="utf-8")
        return seed
    try:
        return json.loads(TEMPLATES_FILE.read_text(encoding="utf-8"))
    except Exception:
        return {}


def _save_templates_store(data: dict) -> None:
    _ensure_web_data()
    TEMPLATES_FILE.write_text(json.dumps(data, ensure_ascii=False, indent=2), encoding="utf-8")


def _load_accounts_store() -> list[dict]:
    _ensure_web_data()
    if not ACCOUNTS_FILE.is_file():
        ACCOUNTS_FILE.write_text("[]", encoding="utf-8")
        return []
    try:
        return json.loads(ACCOUNTS_FILE.read_text(encoding="utf-8"))
    except Exception:
        return []


def _save_accounts_store(rows: list[dict]) -> None:
    _ensure_web_data()
    ACCOUNTS_FILE.write_text(json.dumps(rows, ensure_ascii=False, indent=2), encoding="utf-8")


def register_admin_routes(app, templates: Jinja2Templates) -> None:
    router = APIRouter()

    def sess_user(request: Request) -> dict | None:
        raw = request.session.get(SESSION_KEY)
        return raw if isinstance(raw, dict) else None

    def require_sess(request: Request) -> dict:
        u = sess_user(request)
        if not u:
            raise HTTPException(status_code=401, detail="未登录")
        return u

    def require_level(request: Request, need: str) -> dict:
        u = require_sess(request)
        if not _level_ok(u, need):
            raise HTTPException(status_code=403, detail="权限不足")
        return u

    @router.get("/login")
    async def page_login(request: Request):
        if sess_user(request):
            return RedirectResponse("/dashboard", status_code=302)
        return templates.TemplateResponse(
            "login.html",
            {"request": request, "error": None},
        )

    @router.get("/")
    async def root(request: Request):
        if sess_user(request):
            return RedirectResponse("/dashboard", status_code=302)
        return RedirectResponse("/login", status_code=302)

    @router.get("/dashboard")
    async def page_dashboard(request: Request):
        if not sess_user(request):
            return RedirectResponse("/login", status_code=302)
        u = sess_user(request)
        return templates.TemplateResponse(
            "dashboard.html",
            {"request": request, "user": u, "active_page": "dashboard"},
        )

    @router.get("/cases")
    async def page_cases(request: Request):
        if not sess_user(request):
            return RedirectResponse("/login", status_code=302)
        u = sess_user(request)
        return templates.TemplateResponse(
            "cases.html",
            {"request": request, "user": u, "active_page": "cases"},
        )

    @router.get("/cases/{case_no:path}")
    async def page_case_detail(request: Request, case_no: str):
        if not sess_user(request):
            return RedirectResponse("/login", status_code=302)
        u = sess_user(request)
        return templates.TemplateResponse(
            "case_detail.html",
            {"request": request, "user": u, "active_page": "cases", "case_no": case_no},
        )

    @router.get("/audit-logs")
    async def page_audit_logs(request: Request):
        u = sess_user(request)
        if not u:
            return RedirectResponse("/login", status_code=302)
        if not _level_ok(u, "L2"):
            return RedirectResponse("/dashboard", status_code=302)
        return templates.TemplateResponse(
            "audit_logs.html",
            {"request": request, "user": u, "active_page": "audit"},
        )

    @router.get("/message-editor")
    async def page_message_editor(request: Request):
        u = sess_user(request)
        if not u:
            return RedirectResponse("/login", status_code=302)
        if not _level_ok(u, "L2"):
            return RedirectResponse("/dashboard", status_code=302)
        return templates.TemplateResponse(
            "message_editor.html",
            {"request": request, "user": u, "active_page": "message-editor"},
        )

    @router.get("/accounts")
    async def page_accounts(request: Request):
        u = sess_user(request)
        if not u:
            return RedirectResponse("/login", status_code=302)
        if not _level_ok(u, "L2"):
            return RedirectResponse("/dashboard", status_code=302)
        return templates.TemplateResponse(
            "accounts.html",
            {"request": request, "user": u, "active_page": "accounts"},
        )

    def _placeholder(request: Request, page_key: str, name: str, icon: str):
        if not sess_user(request):
            return RedirectResponse("/login", status_code=302)
        u = sess_user(request)
        return templates.TemplateResponse(
            "placeholder.html",
            {"request": request, "user": u, "active_page": page_key,
             "page_name": name, "page_icon": icon},
        )

    @router.get("/users")
    async def page_users(request: Request):
        return _placeholder(request, "users", "用户管理", "◎")

    @router.get("/billing")
    async def page_billing(request: Request):
        return _placeholder(request, "billing", "费用控制台", "◆")

    @router.get("/monitor")
    async def page_monitor(request: Request):
        return _placeholder(request, "monitor", "地址监控", "◉")

    @router.get("/whitelist")
    async def page_whitelist(request: Request):
        return _placeholder(request, "whitelist", "黑白名单", "▨")

    @router.get("/settings")
    async def page_settings(request: Request):
        return _placeholder(request, "settings", "系统设置", "⚙")

    @router.post("/api/login")
    async def api_login(request: Request):
        try:
            body = await request.json()
        except Exception:
            body = {}
        username = (body.get("username") or "").strip()
        password = body.get("password") or ""
        eu, ep, el = _env_creds()
        if not ep:
            return JSONResponse(
                {"detail": "服务器未配置 WEB_CONSOLE_PASSWORD，拒绝登录"},
                status_code=503,
            )
        if username != eu or password != ep:
            return JSONResponse({"detail": "用户名或密码错误"}, status_code=401)
        request.session[SESSION_KEY] = {
            "username": username,
            "level": el,
            "id": "main",
        }
        return JSONResponse({"status": "success"})

    @router.post("/api/logout")
    async def api_logout(request: Request):
        request.session.clear()
        return JSONResponse({"status": "ok"})

    @router.get("/api/dashboard/stats")
    async def api_dashboard_stats(request: Request):
        require_sess(request)
        pool = await db.get_pool()
        async with pool.acquire() as conn:
            total = await conn.fetchval("SELECT COUNT(*) FROM cases")
            pending = await conn.fetchval(
                "SELECT COUNT(*) FROM cases WHERE status = ANY($1::text[])",
                list(STATUS_GROUPS["pending"]),
            )
            review = await conn.fetchval(
                "SELECT COUNT(*) FROM cases WHERE status = ANY($1::text[])",
                list(STATUS_GROUPS["under_review"]),
            )
            closed = await conn.fetchval(
                "SELECT COUNT(*) FROM cases WHERE status = ANY($1::text[])",
                list(STATUS_GROUPS["closed"]),
            )
            amt = await conn.fetchval("SELECT COALESCE(SUM(amount), 0) FROM cases")
        return JSONResponse({
            "total_cases": int(total or 0),
            "pending_cases": int(pending or 0),
            "in_review_cases": int(review or 0),
            "closed_cases": int(closed or 0),
            "total_amount_usd": float(amt or 0),
        })

    @router.get("/api/cases")
    async def api_cases_list(
        request: Request,
        limit: int = Query(15, ge=1, le=500),
        offset: int = Query(0, ge=0),
        sort_by: str = Query("created_at"),
        sort_dir: str = Query("desc"),
        q: str | None = None,
        status: str | None = None,
    ):
        require_sess(request)
        # 字段名映射（前端下划线 → 数据库驼峰）
        col_map = {
            "created_at": '"createdAt"',
            "updated_at": '"updatedAt"',
            "amount": "amount",
            "status": "status",
        }
        col = col_map.get(sort_by, '"createdAt"')  # 默认 createdAt
        direction = "ASC" if (sort_dir or "").lower() == "asc" else "DESC"
        pool = await db.get_pool()
        params: list = []
        where_parts = ["1=1"]
        if q and q.strip():
            params.append(f"%{q.strip()}%")
            n = len(params)
            where_parts.append(
                f"(c.case_no ILIKE ${n} OR COALESCE(c.case_number,'') ILIKE ${n} "
                f"OR c.platform ILIKE ${n} OR COALESCE(c.contact,'') ILIKE ${n})"
            )
        if status and status in STATUS_GROUPS:
            params.append(list(STATUS_GROUPS[status]))
            n = len(params)
            where_parts.append(f"c.status = ANY(${n}::text[])")
        where_sql = " AND ".join(where_parts)
        np = len(params)
        count_sql = f"SELECT COUNT(*) FROM cases c WHERE {where_sql}"
        list_sql = f"""
            SELECT COALESCE(c.case_no, c.case_number) AS case_no, c.platform, c.amount, c.coin,
                   c.status, c."createdAt", c."updatedAt"
            FROM cases c
            WHERE {where_sql}
            ORDER BY {col} {direction} NULLS LAST
            LIMIT ${np + 1} OFFSET ${np + 2}
        """
        async with pool.acquire() as conn:
            total = await conn.fetchval(count_sql, *params)
            rows = await conn.fetch(list_sql, *params, limit, offset)
        cases = []
        for r in rows:
            d = dict(r)
            d["case_no"] = d.get("case_no") or ""
            cases.append(_json_safe(d))
        return JSONResponse({"cases": cases, "total": int(total or 0)})

    @router.get("/api/cases/{case_no:path}")
    async def api_case_one(request: Request, case_no: str):
        require_sess(request)
        row = await db.get_case_by_no(case_no)
        if not row:
            raise HTTPException(status_code=404, detail="案件不存在")
        pool = await db.get_pool()
        async with pool.acquire() as conn:
            cid = row.get("id")
            ev = 0
            if cid:
                ev = await conn.fetchval(
                    "SELECT COUNT(*) FROM evidences WHERE case_id = $1::uuid", cid,
                )
        out = dict(row)
        out["case_no"] = out.get("case_no") or out.get("case_number") or case_no
        out["tg_user_id"] = out.get("tg_user_id") or out.get("user_id")
        out["evidence_count"] = int(ev or 0)
        return JSONResponse(_json_safe(out))

    @router.post("/api/cases/{case_no:path}/status")
    async def api_case_status(
        request: Request,
        case_no: str,
        new_status: str = Query(..., alias="new_status"),
    ):
        su = require_sess(request)
        ok = await db.update_case_status(
            case_no, new_status, str(su.get("username", "web")), "",
        )
        if not ok:
            raise HTTPException(status_code=400, detail="更新失败")
        return JSONResponse({"status": "ok"})

    @router.delete("/api/cases/{case_no:path}")
    async def api_case_delete(request: Request, case_no: str):
        require_sess(request)
        ok = await db.delete_case_fully(case_no)
        if not ok:
            raise HTTPException(status_code=404, detail="删除失败或案件不存在")
        return JSONResponse({"status": "ok"})

    @router.get("/api/cases/{case_no:path}/messages")
    async def api_case_messages(
        request: Request,
        case_no: str,
        limit: int = Query(30, ge=1, le=200),
    ):
        require_sess(request)
        rows = await db.get_liaison_messages(case_no, limit)
        rows = list(reversed(rows))
        return JSONResponse({"messages": [
            {
                "sender_type": (r.get("sender_type") or "").lower(),
                "sender_id": r.get("sender_id"),
                "message_text": r.get("message_text"),
                "created_at": _json_safe(r.get("created_at")),
            }
            for r in rows
        ]})

    @router.post("/api/cases/{case_no:path}/messages")
    async def api_case_messages_post(request: Request, case_no: str):
        su = require_sess(request)
        try:
            body = await request.json()
        except Exception:
            body = {}
        text = (body.get("message_text") or "").strip()
        st = (body.get("sender_type") or "agent").lower()
        if not text:
            raise HTTPException(status_code=400, detail="消息为空")
        sender_id = str(su.get("username", "web"))
        ok = await db.save_liaison_message(
            case_no,
            "AGENT" if st == "agent" else st.upper(),
            sender_id,
            text,
        )
        if not ok:
            raise HTTPException(status_code=400, detail="保存失败")
        return JSONResponse({"status": "ok"})

    @router.get("/api/audit-logs")
    async def api_audit_logs(request: Request, limit: int = Query(50, ge=1, le=500)):
        require_level(request, "L2")
        rows = await db.get_audit_logs(limit)
        return JSONResponse({"logs": [_json_safe(dict(r)) for r in rows]})

    @router.get("/api/message-templates")
    async def api_msg_tpl_list(request: Request):
        require_level(request, "L2")
        store = _load_templates_store()
        templates_out = []
        for _k, v in store.items():
            if isinstance(v, dict):
                templates_out.append({
                    "message_key": v.get("message_key", _k),
                    "category": v.get("category", "—"),
                })
        return JSONResponse({"templates": templates_out})

    @router.get("/api/message-templates/{key:path}")
    async def api_msg_tpl_one(request: Request, key: str):
        require_level(request, "L2")
        store = _load_templates_store()
        ent = store.get(key)
        if not ent:
            raise HTTPException(status_code=404, detail="未找到模板")
        return JSONResponse({"template": ent})

    @router.post("/api/message-templates")
    async def api_msg_tpl_save(request: Request):
        require_level(request, "L2")
        try:
            body = await request.json()
        except Exception:
            body = {}
        mk = (body.get("message_key") or "").strip()
        if not mk:
            raise HTTPException(status_code=400, detail="缺少 message_key")
        store = _load_templates_store()
        store[mk] = {
            "message_key": mk,
            "category": body.get("category") or "通用",
            "content": body.get("content") or "",
        }
        _save_templates_store(store)
        return JSONResponse({"status": "ok"})

    @router.get("/api/accounts")
    async def api_accounts_list(request: Request):
        require_level(request, "L2")
        rows = _load_accounts_store()
        out = []
        for r in rows:
            out.append({
                "id": r["id"],
                "username": r["username"],
                "level": r.get("level", "L2"),
                "data_scope": r.get("data_scope", "own"),
                "status": r.get("status", "active"),
                "last_login": r.get("last_login"),
            })
        return JSONResponse({"accounts": out})

    @router.get("/api/accounts/{account_id:int}")
    async def api_accounts_one(request: Request, account_id: int):
        require_level(request, "L2")
        rows = _load_accounts_store()
        for r in rows:
            if int(r["id"]) == account_id:
                return JSONResponse({
                    "user": {
                        "id": r["id"],
                        "username": r["username"],
                        "level": r.get("level", "L2"),
                        "data_scope": r.get("data_scope", "own"),
                        "status": r.get("status", "active"),
                    },
                    "sub_accounts": [],
                })
        raise HTTPException(status_code=404, detail="账号不存在")

    @router.post("/api/accounts")
    async def api_accounts_create(
        request: Request,
        username: str = Form(...),
        password: str = Form(...),
        level: str = Form("L2"),
        data_scope: str = Form("own"),
        permissions: str = Form("[]"),
    ):
        require_level(request, "L2")
        _ = permissions
        rows = _load_accounts_store()
        if any((r.get("username") or "").lower() == username.strip().lower() for r in rows):
            return JSONResponse({"detail": "用户名已存在"}, status_code=400)
        lv = (level or "L2").upper()
        if lv not in ("L2", "L3"):
            lv = "L2"
        h = bcrypt.hashpw(password.encode("utf-8"), bcrypt.gensalt()).decode("utf-8")
        nid = max((int(r["id"]) for r in rows), default=0) + 1
        rows.append({
            "id": nid,
            "username": username.strip(),
            "password_hash": h,
            "level": lv,
            "data_scope": data_scope or "own",
            "status": "active",
            "last_login": None,
        })
        _save_accounts_store(rows)
        return JSONResponse({"status": "ok", "id": nid})

    @router.post("/api/accounts/{account_id:int}/permissions")
    async def api_accounts_perm(
        request: Request,
        account_id: int,
        data_scope: str = Form("own"),
        permissions: str = Form("[]"),
    ):
        require_level(request, "L2")
        _ = permissions
        rows = _load_accounts_store()
        for r in rows:
            if int(r["id"]) == account_id:
                r["data_scope"] = data_scope or "own"
                _save_accounts_store(rows)
                return JSONResponse({"status": "ok"})
        raise HTTPException(status_code=404, detail="账号不存在")

    app.include_router(router)


async def log_audit(
    actor: str,
    actor_type: str,
    action: str,
    target: str = "",
    detail: str = "",
) -> None:
    try:
        pool = await db.get_pool()
        async with pool.acquire() as conn:
            await conn.execute(
                """INSERT INTO audit_logs (actor_type, actor_id, action, target_id, detail)
                   VALUES ($1, $2, $3, $4, $5)""",
                actor_type, actor, action, target, detail,
            )
    except Exception as e:
        logger.error(f"log_audit failed: {e}")


def apply_routes_patch(app, templates: Jinja2Templates) -> None:
    register_admin_routes(app, templates)