"""
事务管理器 (Transaction Manager, TM)
* 集中式两阶段提交(2PL)协调器，全程WAL
* 分配 xid（事务 ID）、维护 xid 状态与涉及 RM 的集合、协调 prepare / commit / abort
* 崩溃后自动从日志恢复（未提交事务全部回滚）
"""

from __future__ import annotations
import os
import json
import threading
import requests
import uvicorn
import copy
import logging
import time
from typing import Optional
from fastapi import FastAPI, HTTPException, Body
from pydantic import BaseModel
from pathlib import Path
from dotenv import load_dotenv


load_dotenv(override=True)
WAL_LOGS_DIR         = str(os.getenv("WAL_LOGS_DIR",         "data/wal_logs"))
RM_FLIGHTS_PORT      = str(os.getenv("RM_FLIGHTS_PORT",      "8003"))
RM_HOTELS_PORT       = str(os.getenv("RM_HOTELS_PORT",       "8004"))
RM_CARS_PORT         = str(os.getenv("RM_CARS_PORT",         "8005"))
RM_RESERVATIONS_PORT = str(os.getenv("RM_RESERVATIONS_PORT", "8006"))
RM_URLS = {
    "FLIGHTS":      f"http://localhost:{RM_FLIGHTS_PORT}",
    "HOTELS":       f"http://localhost:{RM_HOTELS_PORT}",
    "CARS":         f"http://localhost:{RM_CARS_PORT}",
    "RESERVATIONS": f"http://localhost:{RM_RESERVATIONS_PORT}"
}
TIMEOUT_CONNECT_S = float(os.getenv("TIMEOUT_CONNECT_S", "15.0"))


class TransactionState:
    """事务状态"""
    INITIAL = "INITIAL"
    PREPARED = "PREPARED"
    COMMITTED = "COMMITTED"
    ABORTED = "ABORTED"


class TransactionManager:
    """线程安全的事务管理器"""
    def __init__(self):
        # 事务管理
        self._global_xid: int = 1
        self._transactions: dict[int, dict] = {} # xid -> {"state": TransactionState, "tables": list[str]}
        self._log_file = Path(WAL_LOGS_DIR) / "TM.json"
        self._lock = threading.RLock() # 保护_transactions（多个WC启动，多个RM enlist）、_log_file

        # FastAPI
        self._app = FastAPI(title="TransactionManager")
        self._define_routes()

        # 启动恢复
        logging.info(f"[TM] recovering ...")
        self._recover()
        logging.info(f"[TM] recovered")

    # ============================================================
    # 启动入口
    # ============================================================
    def run(self, port: int):
        logging.info(f"[TM] starting on port {port} ...")
        uvicorn.run(self._app, host="127.0.0.1", port=port)

    # ============================================================
    # 被Workflow Controller调用的方法
    # ============================================================
    def start(self) -> int:
        """开启事务"""
        with self._lock:
            xid = self._global_xid
            self._global_xid += 1
            self._transactions[xid] = {
                "state": TransactionState.INITIAL, 
                "tables": []
            }
            log = self._load_log()
            if xid in log["transactions"]:
                raise Exception(f"xid={xid} already exists")
            log["global_xid"] = self._global_xid
            log["transactions"][xid] = copy.deepcopy(self._transactions[xid])
            self._write_log(log)
            return xid

    def commit(self, xid: int) -> None:
        """两阶段提交"""
        if xid not in self._transactions:
            raise Exception(f"xid={xid} not found")

        tables = self._transactions[xid]["tables"]

        # ========== 第一阶段：prepare ==========
        self._update_log(xid, state=TransactionState.PREPARED)
        self._transactions[xid]["state"] = TransactionState.PREPARED

        for table in tables:
            rm_url = RM_URLS[table]
            while True:
                try:
                    res = requests.post(f"{rm_url}/prepare", json={"xid": xid}, timeout=TIMEOUT_CONNECT_S)
                    if res.status_code == 200:
                        break  # 该 RM prepare 成功
                    else:
                        self.abort(xid)
                        return
                except Exception as e:
                    logging.info(f"[TM] waiting {rm_url} to prepare xid={xid}: {e}")
                time.sleep(3)

        # ========== 第二阶段：commit ==========
        self._update_log(xid, state=TransactionState.COMMITTED)
        self._transactions[xid]["state"] = TransactionState.COMMITTED

        done = set()
        while len(done) < len(tables):
            for table in list(set(tables) - done):
                rm_url = RM_URLS[table]
                try:
                    res = requests.post(f"{rm_url}/commit", json={"xid": xid}, timeout=TIMEOUT_CONNECT_S)
                    if res.status_code == 200:
                        done.add(table)
                    else:
                        logging.info(f"[TM] {rm_url} fail to commit xid={xid}, retrying...: {e}")
                except Exception as e:
                    logging.info(f"[TM] {rm_url} fail to commit xid={xid}, retrying...: {e}")
                time.sleep(3)

        # 全部提交成功，清理事务
        self._remove_from_log(xid)
        self._transactions.pop(xid, None)
        logging.info(f"[TM] xid={xid} committed")


    def abort(self, xid: int):
        """回滚（强一致阻塞版）"""
        if xid not in self._transactions:
            raise Exception(f"xid={xid} not found")

        tables = self._transactions[xid]["tables"]

        self._update_log(xid, state=TransactionState.ABORTED)
        self._transactions[xid]["state"] = TransactionState.ABORTED

        done = set()
        while len(done) < len(tables):
            for table in list(set(tables) - done):
                rm_url = RM_URLS[table]
                try:
                    res = requests.post(f"{rm_url}/abort", json={"xid": xid}, timeout=TIMEOUT_CONNECT_S)
                    if res.status_code == 200:
                        done.add(table)
                    else:
                        logging.info(f"[TM] {rm_url} fail to abort xid={xid}, retrying...: {e}")
                except Exception as e:
                    logging.info(f"[TM] {rm_url} fail to abort xid={xid}, retrying...: {e}")
                time.sleep(3)

        # 全部回滚成功，清理事务
        self._remove_from_log(xid)
        self._transactions.pop(xid, None)
        logging.info(f"[TM] xid={xid} aborted")

    def dieNow(self):
        logging.info(f"[TM] shutdown")
        os._exit(1)

    # ===================================================
    # 被Resource Manager调用的方法
    # ===================================================
    def enlist(self, xid: int, table_name: str):
        """RM 将事务加入 TM"""
        with self._lock:
            if xid not in self._transactions:
                raise Exception(f"xid={xid} not found")

            if table_name not in self._transactions[xid]["tables"]:
                self._transactions[xid]["tables"].append(table_name)
                log = self._load_log()
                if xid not in log["transactions"]:
                    raise Exception(f"xid={xid} not found")
                log["global_xid"] = self._global_xid
                log["transactions"][xid] = copy.deepcopy(self._transactions[xid])
                self._write_log(log)

    # ============================================================
    # 内部方法
    # ============================================================
    def _load_log(self) -> dict:
        """无锁读取持久化日志。"""
        if not self._log_file.exists():
            self._log_file.parent.mkdir(parents=True, exist_ok=True)
            init = {"global_xid": 1, "transactions": {}}
            self._log_file.write_text(json.dumps(init, indent=4), encoding="utf-8")
        log = json.loads(self._log_file.read_text(encoding="utf-8"))
        log["transactions"] = {int(k): v for k, v in log["transactions"].items()} # json在dump会将key的int转为str
        return log

    def _write_log(self, log: dict) -> None:
        """无锁写入持久化日志。"""
        self._log_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._log_file.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(log, ensure_ascii=False, indent=4), encoding="utf-8")
        os.replace(tmp, self._log_file)

    def _update_log(self, xid: int, state: Optional[str] = None, tables: Optional[list[str]] = None) -> None:
        """追加一条事务 prepare 记录。"""
        if state is None and tables is None:
            return
        with self._lock:
            log = self._load_log()
            transactions = log["transactions"]
            if xid not in transactions:
                if xid not in self._transactions:
                    return
                else:
                    transactions[xid] = copy.deepcopy(self._transactions[xid])
            if state is not None:
                transactions[xid]["state"] = state
            if tables is not None:
                transactions[xid]["tables"] = tables
            log["global_xid"] = self._global_xid
            self._write_log(log)

    def _remove_from_log(self, xid: int) -> None:
        """删除指定事务的日志记录。"""
        with self._lock:
            log = self._load_log()
            transactions = log["transactions"]
            if xid in transactions:
                transactions.pop(xid)
                log["global_xid"] = self._global_xid
                self._write_log(log)
    
    def _response(self, func, **kwargs):
        """捕获异常并返回结果"""
        try:
            return {"success": True, "data": func(**kwargs)}
        except Exception as e:
            raise HTTPException(status_code=400, detail=f"[TM] Error: {e}") # 会返回{"detail": ...}

    def _define_routes(self):
        app = self._app

        @app.post("/start")
        def _start():
            return self._response(self.start)

        @app.post("/commit")
        def _commit(body: XidBody = Body(...)):
            return self._response(self.commit, **body.model_dump())

        @app.post("/abort")
        def _abort(body: XidBody = Body(...)):
            return self._response(self.abort, **body.model_dump())

        @app.post("/enlist")
        def _enlist(body: EnlistBody = Body(...)):
            return self._response(self.enlist, **body.model_dump())

        @app.post("/dieNow")
        def _dieNow():
            return self._response(self.dieNow)

        @app.post("/ping")
        def _ping():
            return {"success": True}

    def _recover(self):
        """从日志恢复状态"""
        log = self._load_log()
        self._global_xid = log["global_xid"]
        self._transactions = log["transactions"]
        # 未提交事务统一回滚
        to_commit = []
        to_abort = []
        for xid, transaction in self._transactions.items():
            if transaction["state"] == TransactionState.COMMITTED:
                to_commit.append(xid)
            if transaction["state"] != TransactionState.COMMITTED:
                to_abort.append(xid)
                transaction["state"] = TransactionState.ABORTED
        self._write_log(log)
        for xid in to_commit:
            self.commit(xid)
        for xid in to_abort:
            self.abort(xid)


# ============================================================
# 请求体模型
# ============================================================
class XidBody(BaseModel):
    xid: int

class EnlistBody(BaseModel):
    xid: int
    table_name: str


# ============================================================
# 启动入口
# ============================================================
if __name__ == "__main__":
    import sys
    if len(sys.argv) < 2:
        print("Usage: python TransactionManager.py <PORT>")
        sys.exit(1)

    port = int(sys.argv[1])
    tm = TransactionManager()
    tm.run(port)
