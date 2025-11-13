from __future__ import annotations
import os
import json
import threading
import requests
import uvicorn
import logging
from typing import Optional
from fastapi import FastAPI, HTTPException, Body
from pydantic import BaseModel
from pathlib import Path
from dotenv import load_dotenv


load_dotenv(override=True)
WAL_LOGS_DIR         = str(os.getenv("WAL_LOGS_DIR",         "data/wal_logs"))
RM_FLIGHTS_PORT      = int(os.getenv("RM_FLIGHTS_PORT",      "8003"))
RM_HOTELS_PORT       = int(os.getenv("RM_HOTELS_PORT",       "8004"))
RM_CARS_PORT         = int(os.getenv("RM_CARS_PORT",         "8005"))
RM_RESERVATIONS_PORT = int(os.getenv("RM_RESERVATIONS_PORT", "8006"))
TIMEOUT_CONNECT_S    = float(os.getenv("TIMEOUT_CONNECT_S",  "2.0"))
LOG_LEVEL            = str(os.getenv("LOG_LEVEL",            "INFO"))
RM_URLS = {
    "FLIGHTS":      f"http://localhost:{RM_FLIGHTS_PORT}",
    "HOTELS":       f"http://localhost:{RM_HOTELS_PORT}",
    "CARS":         f"http://localhost:{RM_CARS_PORT}",
    "RESERVATIONS": f"http://localhost:{RM_RESERVATIONS_PORT}"
}


class TransactionManager:
    """
    事务管理器(Transaction Manager, TM): 集中式两阶段提交(2PC)协调器
    * 接口
      * 提供给资源管理器(Resource Manager, RM)enlist接口, 注册RM的事务到TM
      * 提供给流程控制器(Workflow Controller, WC)start/commit/abort接口
      * 提供系统调试setDieTime接口, 用于模拟宕机异常
    * ACID
      * 一致性(C): 通过集中式两阶段提交协议(2PC)实现。第一阶段发送`prepare`请求收集投票, 第二阶段执行全局`commit`或`abort`
      * 持久性(D): 通过WAL日志机制实现, 所有事务状态变更立即记录至磁盘
      * 原子性(A)与隔离性(I)由各RM局部维护
    * 异常(告诉调用方调用失败)
      * 宕机异常(setDieTime触发)
      * 其他检查相关的raise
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
    # RM接口
    # ============================================================

    def enlist(self, xid: int, table_name: str) -> str:
        """注册RM的事务到TM"""
        with self._lock:
            # 通过raise告诉RM失败enlist
            if xid not in self._transactions:
                raise Exception(f"xid={xid} not found")
            if table_name not in self._transactions[xid]["tables"]:
                self._transactions[xid]["tables"].append(table_name)
                self._save_log()
                logging.info(f"[TM] xid={xid} RM_{table_name} enlist")
                return "ENLIST"
            else:
                if self._transactions[xid]["state"] == TransactionState.COMMITTED:
                    logging.info(f"[TM] xid={xid} RM_{table_name} recover COMMIT")
                    return "COMMIT"
                else:
                    logging.info(f"[TM] xid={xid} RM_{table_name} recover ABORT")
                    return "ABORT"

    # ============================================================
    # WC接口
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
            # 通过raise告诉RM失败commit
            if xid not in self._transactions:
                raise Exception(f"xid={xid} not found")

            tables = self._transactions[xid]["tables"]

            # prepare
            self._update(xid, state=TransactionState.PREPARED)
            for table in tables:
                rm_url = RM_URLS[table]
                try:
                    res = requests.post(f"{rm_url}/prepare", json={"xid": xid}, timeout=TIMEOUT_CONNECT_S)
                    if res.status_code != 200:
                        logging.info(f"[TM] xid={xid} {rm_url} vote-abort: {res.text}")
                        self.abort(xid)
                        raise Exception(f"xid={xid} {rm_url} fail to prepare: {res.text}")
                except Exception as e:
                    logging.info(f"[TM] xid={xid} {rm_url} vote-abort: {e}")
                    self.abort(xid)
                    raise Exception(f"xid={xid} {rm_url} fail to prepare: {e}")

            # commit
            self._maybeDie("BeforeCommit")
            self._update(xid, state=TransactionState.COMMITTED)
            self._maybeDie("AfterCommit")
            done = []
            for table in tables:
                rm_url = RM_URLS[table]
                try:
                    res = requests.post(f"{rm_url}/commit", json={"xid": xid}, timeout=TIMEOUT_CONNECT_S)
                    if res.status_code == 200:
                        logging.info(f"[TM] xid={xid} {rm_url} committed")
                        done.append(table)
                    else:
                        logging.info(f"[TM] xid={xid} {rm_url} fail to commit, retry whenever recovered: {e}")
                except Exception as e:
                    logging.info(f"[TM] xid={xid} {rm_url} fail to commit, retry whenever recovered: {e}")
            remain = list(set(tables) - set(done))
            if len(remain) == 0:
                self._finish(xid)
                logging.info(f"[TM] xid={xid} committed")
            else:
                self._update(xid, tables=remain)

    def abort(self, xid: int):
        """回滚"""
        with self._lock:
            # 成功abort, 不用raise
            if xid not in self._transactions:
                return

            tables = self._transactions[xid]["tables"]

            # abort
            self._update(xid, state=TransactionState.ABORTED)
            done = []
            for table in tables:
                rm_url = RM_URLS[table]
                try:
                    res = requests.post(f"{rm_url}/abort", json={"xid": xid}, timeout=TIMEOUT_CONNECT_S)
                    if res.status_code == 200:
                        logging.info(f"[TM] xid={xid} {rm_url} aborted")
                        done.append(table)
                    else:
                        logging.info(f"[TM] xid={xid} {rm_url} fail to abort, retry whenever recovered: {e}")
                except Exception as e:
                    logging.info(f"[TM] xid={xid} {rm_url} fail to abort, retry whenever recovered: {e}")
            remain = list(set(tables) - set(done))
            if len(remain) == 0:
                self._finish(xid)
                logging.info(f"[TM] xid={xid} aborted")
            else:
                self._update(xid, tables=remain)
    
    # ============================================================
    # 调试接口
    # ============================================================

    def setDieTime(self, dieTime: str):
        """设置宕机时间点"""
        self.dieTime = dieTime
        logging.info(f"[TM] dieTime set to: {self.dieTime}")

    # ============================================================
    # 内部方法
    # ============================================================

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

        @app.post("/start")
        def _start():
            return self._response(self.start)

        @app.post("/commit")
        def _commit(body: XidBody = Body(...)):
            return self._response(self.commit, **body.model_dump())

        @app.post("/abort")
        def _abort(body: XidBody = Body(...)):
            return self._response(self.abort, **body.model_dump())

        @app.post("/setDieTime")
        def _setDieTime(body: DieTime = Body(...)):
            return self._response(self.setDieTime, **body.model_dump())
        
        @app.post("/ping")
        def _ping():
            return {}

    def _save_log(self):
        """(无锁)写日志"""
        self._log_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._log_file.with_suffix(".json.tmp")
        tmp.write_text(json.dumps({
            "global_xid": self._global_xid, 
            "transactions": self._transactions
        }, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self._log_file)

    def _load_log(self):
        """(无锁)读日志"""
        if not self._log_file.exists():
            self._global_xid = 1
            self._transactions = {}
            self._save_log()
        log = json.loads(self._log_file.read_text(encoding="utf-8"))
        self._global_xid = log["global_xid"]
        self._transactions = {int(k): v for k, v in log["transactions"].items()} # json在dump会将key的int转为str

    def _update(self, xid: int, state: Optional[str] = None, tables: Optional[list[str]] = None):
        """(无锁)更新事务状态"""
        if state is None and tables is None:
            return
        if xid not in self._transactions:
            self._transactions[xid] = {
                "state": TransactionState.INITIAL,
                "transactions": []
            }
        if state is not None:
            self._transactions[xid]["state"] = state
        if tables is not None:
            self._transactions[xid]["tables"] = tables
        self._save_log()

    def _finish(self, xid: int):
        """(无锁)结束事务"""
        if xid in self._transactions:
            self._transactions.pop(xid)
        self._save_log()

    def _recover(self):
        """从日志恢复状态(单进程启动无需加锁)"""
        self._load_log()
        to_commit = []
        to_abort = []
        for xid, transaction in self._transactions.items():
            if transaction["state"] == TransactionState.COMMITTED:
                to_commit.append(xid)
            # 未提交事务统一回滚
            if transaction["state"] != TransactionState.COMMITTED:
                transaction["state"] = TransactionState.ABORTED
                to_abort.append(xid)
        self._save_log()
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
    
    logging.basicConfig(
        level=getattr(logging, LOG_LEVEL),
        format="%(levelname)s:     [%(asctime)s] %(message)s",
    )

    port = int(sys.argv[1])
    tm = TransactionManager()
    tm.run(port)
