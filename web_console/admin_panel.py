"""
CivicEye Web 管理台入口：Session、Jinja2 模板目录、路由注册。

启动:
  pip install fastapi uvicorn jinja2 python-multipart
  uvicorn admin_panel:app --host 0.0.0.0 --port 8000

环境变量:
  WEB_CONSOLE_USER / WEB_CONSOLE_PASSWORD — 登录凭据（必填密码）
  WEB_CONSOLE_LEVEL — 主账号权限 L1|L2|L3，默认 L3
  WEB_SESSION_SECRET — Session 签名密钥（生产环境务必修改）
"""

from pathlib import Path

from fastapi import FastAPI
from fastapi.templating import Jinja2Templates
from starlette.middleware.sessions import SessionMiddleware

from admin_routes import register_admin_routes

BASE_DIR = Path(__file__).resolve().parent
templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))

app = FastAPI(title="CivicEye 指挥控制台", docs_url=None, redoc_url=None)

import os
_secret = os.getenv("WEB_SESSION_SECRET") or "dev-insecure-change-me"
if len(_secret) < 32:
    _secret = _secret + ("x" * (32 - len(_secret)))

app.add_middleware(
    SessionMiddleware,
    secret_key=_secret,
    session_cookie="ce_web_session",
    max_age=86400 * 7,
    same_site="lax",
)

register_admin_routes(app, templates)

from bot_routes import register_bot_routes
register_bot_routes(app, templates)

if __name__ == "__main__":
    import uvicorn
    host = os.getenv("ADMIN_PANEL_HOST", "0.0.0.0")
    port = int(os.getenv("ADMIN_PANEL_PORT", "8000"))
    uvicorn.run("admin_panel:app", host=host, port=port, reload=False)