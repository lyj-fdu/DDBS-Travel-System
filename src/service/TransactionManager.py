from __future__ import annotations
import os
import json
import threading
import requests
import uvicorn
import logging
import time
from typing import Optional
from fastapi import FastAPI, HTTPException, Body
from pydantic import BaseModel
from pathlib import Path
from dotenv import load_dotenv


load_dotenv(override=True)
LOG_LEVEL            = str(os.getenv("LOG_LEVEL",            "INFO"))
WAL_LOGS_DIR         = str(os.getenv("WAL_LOGS_DIR",         "data/wal_logs"))
TIMEOUT_CONNECT_S    = float(os.getenv("TIMEOUT_CONNECT_S",  "15.0"))
TIMEOUT_SLEEP_S      = float(os.getenv("TIMEOUT_SLEEP_S",    "1.0"))
RM_FLIGHTS_PORT      = str(os.getenv("RM_FLIGHTS_PORT",      "8003"))
RM_HOTELS_PORT       = str(os.getenv("RM_HOTELS_PORT",       "8004"))
RM_CARS_PORT         = str(os.getenv("RM_CARS_PORT",         "8005"))
RM_RESERVATIONS_PORT = str(os.getenv("RM_RESERVATIONS_PORT", "8006"))
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format="%(levelname)s:     [%(asctime)s] %(message)s",
)
RM_URLS = {
    "FLIGHTS":      f"http://localhost:{RM_FLIGHTS_PORT}",
    "HOTELS":       f"http://localhost:{RM_HOTELS_PORT}",
    "CARS":         f"http://localhost:{RM_CARS_PORT}",
    "RESERVATIONS": f"http://localhost:{RM_RESERVATIONS_PORT}"
}


class TransactionManager:
    """
    事务管理器(Transaction Manager, TM)
    * 集中式两阶段提交(2PC)协调器, 全程WAL, 确保一致性(C)和持久性(D)
    * 提供给资源管理器(Resource Manager, RM)enlist接口, 注册RM的事务到TM
    * 提供给流程控制器(Workflow Controller, WC)start/commit/abort接口, 实现最高等级的一致性(Degree3 Serializable)
       * commit/abort要求RM在线回复, 否则会一直阻塞等待
    * 可能存在宕机异常
    """
    def __init__(self):
        # 事务管理
        self._global_xid: int = 1
        self._transactions: dict[int, dict] = {} # xid -> {"state": TransactionState, "tables": list[str]}
        self._log_file = Path(WAL_LOGS_DIR) / "TM.json"
        self._lock = threading.RLock() # 保护_transactions和_log_file
        
        # 模拟宕机
        self.dieTime = "NoDie"
        
        # FastAPI
        self._app = FastAPI(title="TM")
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
    # 被Resource Manager调用的方法
    # ============================================================

    def enlist(self, xid: int, table_name: str):
        """注册RM的事务到TM"""
        with self._lock:
            if xid not in self._transactions:
                raise Exception(f"xid={xid} not found")
            if table_name not in self._transactions[xid]["tables"]:
                self._transactions[xid]["tables"].append(table_name)
                log = self._load_log()
                if xid not in log["transactions"]:
                    raise Exception(f"xid={xid} not found")
                log["global_xid"] = self._global_xid
                log["transactions"][xid] = self._transactions[xid]
                self._save_log(log)
                logging.info(f"[TM] xid={xid} RM_{table_name} enlisted")

    # ============================================================
    # 被Workflow Controller调用的方法
    # ============================================================
    
    def start(self) -> int:
        """开启事务"""
        with self._lock:
            xid = self._global_xid
            self._global_xid += 1
            self._update(xid, state=TransactionState.INITIAL, tables=[])
            logging.info(f"[TM] xid={xid} started")
            return xid

    def commit(self, xid: int):
        """两阶段提交"""
        with self._lock:
            if xid not in self._transactions:
                return
        
        # xid已发起提交, _transactions[xid]不会再被修改
        tables = self._transactions[xid]["tables"]

        # prepare
        with self._lock:
            self._update(xid, state=TransactionState.PREPARED)
        is_abort = False
        done = set()
        while len(done) < len(tables):
            for table in list(set(tables) - done):
                rm_url = RM_URLS[table]
                try:
                    res = requests.post(f"{rm_url}/prepare", json={"xid": xid}, timeout=TIMEOUT_CONNECT_S)
                    if res.status_code == 200:
                        done.add(table)
                    else:
                        logging.info(f"[TM] {rm_url} vote-abort xid={xid}, aborting ...")
                        self.abort(xid)
                        is_abort = True
                        break
                except Exception as e:
                    logging.warning(f"[TM] RM_{table} disconnected, please reconnect immediately!")
                    logging.info(f"[TM] waiting {rm_url} to prepare xid={xid}: {e}")
            if is_abort:
                raise Exception(f"abort to commit because {rm_url} vote-abort")
            time.sleep(TIMEOUT_SLEEP_S)

        # commit
        self._maybeDie("BeforeCommit")
        with self._lock:
            self._update(xid, state=TransactionState.COMMITTED)
        self._maybeDie("AfterCommit")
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
                    logging.warning(f"[TM] RM_{table} disconnected, please reconnect immediately!")
                    logging.info(f"[TM] {rm_url} fail to commit xid={xid}, retrying...: {e}")
            time.sleep(TIMEOUT_SLEEP_S)

        # finish
        with self._lock:
            self._finish(xid)
            logging.info(f"[TM] xid={xid} committed")

    def abort(self, xid: int):
        """回滚"""
        with self._lock:
            if xid not in self._transactions:
                return

        # xid已发起回滚, _transactions[xid]不会再被修改
        tables = self._transactions[xid]["tables"]

        # abort
        with self._lock:
            self._update(xid, state=TransactionState.ABORTED)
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
                    logging.warning(f"[TM] RM_{table} disconnected, please reconnect immediately!")
                    logging.info(f"[TM] {rm_url} fail to abort xid={xid}, retrying...: {e}")
            time.sleep(TIMEOUT_SLEEP_S)

        # finish
        with self._lock:
            self._finish(xid)
            logging.info(f"[TM] xid={xid} aborted")

    def setDieTime(self, dieTime: str):
        """设置宕机时间点"""
        self.dieTime = dieTime
        logging.info(f"[TM] dieTime set to: {self.dieTime}")

    # ============================================================
    # 内部方法
    # ============================================================

    def _save_log(self, log: dict):
        """(无锁)写日志"""
        self._log_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._log_file.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(log, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self._log_file)

    def _load_log(self) -> dict:
        """(无锁)读日志"""
        log: dict = {"global_xid": 1, "transactions": {}}
        if not self._log_file.exists():
            self._save_log(log)
        log = json.loads(self._log_file.read_text(encoding="utf-8"))
        log["transactions"] = {int(k): v for k, v in log["transactions"].items()} # json在dump会将key的int转为str
        return log

    def _update(self, xid: int, state: Optional[str] = None, tables: Optional[list[str]] = None):
        """(无锁)更新事务状态"""
        if state is None and tables is None:
            return
        log = self._load_log()
        transactions = log["transactions"]
        if xid not in transactions:
            if xid not in self._transactions:
                self._transactions[xid] = {
                    "state": TransactionState.INITIAL,
                    "transactions": []
                }
            transactions[xid] = self._transactions[xid]
        if state is not None:
            transactions[xid]["state"] = state
        if tables is not None:
            transactions[xid]["tables"] = tables
        log["global_xid"] = self._global_xid
        self._save_log(log)

    def _finish(self, xid: int):
        """(无锁)结束事务"""
        if xid in self._transactions:
            self._transactions.pop(xid)
        log = self._load_log()
        transactions: dict = log["transactions"]
        if xid in transactions:
            transactions.pop(xid)
            self._save_log(log)

    def _response(self, func, **kwargs):
        """捕获异常并返回结果"""
        try:
            return {"data": func(**kwargs)}
        except Exception as e:
            raise HTTPException(status_code=400, detail=f"[TM] Error: {e}") # 会返回{"detail": ...}

    def _define_routes(self):
        """定义路由"""
        app = self._app

        @app.post("/enlist")
        def _enlist(body: EnlistBody = Body(...)):
            return self._response(self.enlist, **body.model_dump())

        @app.post("/setDieTime")
        def _setDieTime(body: DieTime = Body(...)):
            return self._response(self.setDieTime, **body.model_dump())
        
        @app.post("/start")
        def _start():
            return self._response(self.start)

        @app.post("/commit")
        def _commit(body: XidBody = Body(...)):
            return self._response(self.commit, **body.model_dump())

        @app.post("/abort")
        def _abort(body: XidBody = Body(...)):
            return self._response(self.abort, **body.model_dump())

        @app.post("/ping")
        def _ping():
            return {}

    def _recover(self):
        """从日志恢复状态(单进程启动无需加锁)"""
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
                transaction["state"] = TransactionState.ABORTED
                to_abort.append(xid)
        self._save_log(log)
        # 对日志中的事务全部提交或回滚
        for xid in to_commit:
            self.commit(xid)
        for xid in to_abort:
            self.abort(xid)
    
    def _maybeDie(self, trigger: str):
        """检查dieTime是否符合当前操作, 决定是否触发宕机"""
        if self.dieTime == trigger:
            logging.info(f"[TM] shutdown")
            os._exit(1)


class TransactionState:
    """事务状态"""
    INITIAL = "INITIAL"
    PREPARED = "PREPARED"
    COMMITTED = "COMMITTED"
    ABORTED = "ABORTED"


# ============================================================
# 请求体模型
# ============================================================

class XidBody(BaseModel):
    xid: int

class EnlistBody(BaseModel):
    xid: int
    table_name: str

class DieTime(BaseModel):
    dieTime: str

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
