from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, JSONResponse
from fastapi.templating import Jinja2Templates
import os
import json
from pathlib import Path
from dotenv import load_dotenv

from client.Client import Client

load_dotenv(override=True)
DB_DIR    = Path(os.getenv("DB_DIR", "data/database"))
UI_PORT   = int(os.getenv("UI_PORT", "8007"))
SRC_DIR   = Path(__file__).resolve().parent
templates = Jinja2Templates(directory=str(SRC_DIR / "client"))

app = FastAPI(title="Travel Client")

# 单例 Client（页面共享）
client = Client()

# ============================================================
# 页面路由
# ============================================================

@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    return templates.TemplateResponse(
        "UI.html",
        {
            "request": request,
            "xid": client.xid,
        }
    )

# ============================================================
# 事务 API
# ============================================================

@app.post("/start")
def start_txn():
    xid = client.start()
    return {"xid": xid}

@app.post("/commit")
def commit_txn():
    ok = client.commit()
    return {"success": ok}

@app.post("/abort")
def abort_txn():
    client.abort()
    return {"success": True}

# ============================================================
# 调用 Client 的客户端接口
# ============================================================

@app.post("/api/{method}")
async def call_method(method: str, request: Request):
    params = await request.json()
    try:
        func = getattr(client, method)
        result = func(**params)
        return {"result": result}
    except Exception as e:
        return {"error": str(e)}

# ============================================================
# 查看数据库文件内容
# ============================================================

@app.get("/db")
def view_db():
    data = {}
    for file in DB_DIR.glob("*.json"):
        try:
            data[file.stem] = json.loads(file.read_text(encoding="utf-8"))
        except:
            data[file.stem] = "Invalid JSON"
    return JSONResponse(data)


# ============================================================
# 启动入口
# ============================================================

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="127.0.0.1", port=UI_PORT)
