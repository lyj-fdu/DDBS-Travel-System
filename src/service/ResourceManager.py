from __future__ import annotations
import os
import threading
import json
import uvicorn
import requests
import logging
from pathlib import Path
from fastapi import FastAPI, HTTPException, Body
from pydantic import BaseModel
from dotenv import load_dotenv

from storage.Database import Table
from storage.LockManager import LockManager
from storage.Snapshot import Snapshot


load_dotenv(override=True)
WAL_LOGS_DIR      = str(os.getenv("WAL_LOGS_DIR",        "data/wal_logs"))
TM_PORT           = int(os.getenv("TM_PORT",             "8001"))
TIMEOUT_CONNECT_S = float(os.getenv("TIMEOUT_CONNECT_S", "2.0"))
LOG_LEVEL         = str(os.getenv("LOG_LEVEL",           "INFO"))
TM_URL = f"http://localhost:{TM_PORT}"


class ResourceManager:
    """
    资源管理器(Resource Manager, RM): 每个RM管理一个Table上的所有操作
    * 接口
      * 提供给流程控制器(Workflow Controller, WC)CURD接口(不检查业务合法性, 由WC完成)
      * 提供给事务管理器(Transaction Manager, TM)prepare/commit/abort接口(2PC)
      * 提供系统调试setDieTime接口, 用于模拟宕机异常
    * ACID
      * 原子性(A)与隔离性(I): 通过快照(Snapshot)机制实现, 每个事务维护独立的写时复制缓冲区
      * 持久性(D): 通过预写日志(WAL)确保事务在准备阶段记录日志, 可在系统重启后恢复
      * 一致性(C): 由事务管理器(TM)集中协调
    * 异常(告诉调用方调用失败)
      * 死锁异常(Snapshot触发)
      * 宕机异常(setDieTime触发)
      * 其他检查相关的raise
    """
    def __init__(self, table_name: str):
        self.table_name = table_name.upper()

        # 事务管理
        self._table = Table(self.table_name)      # 用于初始化Snapshot
        self._lock_manager = LockManager()        # 用于初始化Snapshot
        self._snapshots: dict[int, Snapshot] = {} # xid -> Snapshot
        self._log_file = Path(WAL_LOGS_DIR) / f"RM_{self.table_name}.json" # 存储Prepared Snapshots
        self._lock = threading.RLock()  # 保护_log_file和_snapshots(同一xid串行无需加锁)
        
        # 模拟宕机
        self.dieTime = "NoDie"

        # FastAPI
        self._app = FastAPI(title=f"RM_{self.table_name}")
        self._define_routes()

        # 启动恢复
        logging.info(f"[RM_{self.table_name}] recovering ...")
        self._recover()
        logging.info(f"[RM_{self.table_name}] recovered")

    # ============================================================
    # 启动入口
    # ============================================================

    def run(self, port: int):
        logging.info(f"[RM_{self.table_name}] starting on port {port} ...")
        uvicorn.run(self._app, host="127.0.0.1", port=port)

    # ============================================================
    # WC接口
    # ============================================================

    def create(self, xid: int, row_dict: dict):
        """插入新行"""
        # 同一xid串行无需加锁
        self._start(xid)
        self._snapshots[xid].create(row_dict)
        logging.info(f"[RM_{self.table_name}] xid={xid} create: {row_dict}")

    def update(self, xid: int, row_dict: dict):
        """更新已有的行"""
        # 同一xid串行无需加锁
        self._start(xid)
        self._snapshots[xid].update(row_dict)
        logging.info(f"[RM_{self.table_name}] xid={xid} update: {row_dict}")

    def read(self, xid: int, key: str) -> dict | None:
        """根据主键查找一行"""
        # 同一xid串行无需加锁
        self._start(xid)
        row = self._snapshots[xid].read(key)
        result = None if row is None else row.to_dict()
        logging.info(f"[RM_{self.table_name}] xid={xid} read: {result}")
        return result

    def delete(self, xid: int, key: str):
        """删除指定主键的行"""
        # 同一xid串行无需加锁
        self._start(xid)
        self._snapshots[xid].delete(key)
        logging.info(f"[RM_{self.table_name}] xid={xid} delete: {key}")

    # ============================================================
    # TM接口
    # ============================================================

    def prepare(self, xid: int):
        """写日志"""
        self._maybeDie("BeforePrepare")
        with self._lock:
            # RM宕机重启后丢失数据, TM尝试PREPARE, 则RM进行vote-abort
            if xid not in self._snapshots:
                raise Exception(f"xid={xid} not found, vote-abort")
            self._save_log()
            logging.info(f"[RM_{self.table_name}] xid={xid} prepared")
        self._maybeDie("AfterPrepare")

    def commit(self, xid: int):
        """提交事务, 并删除日志"""
        self._maybeDie("BeforeCommit")
        with self._lock:
            # TM之前已发起过COMMIT, RM已成功并清理, TM重启后又发起COMMIT, RM直接返回成功
            if xid not in self._snapshots:
                return
            self._snapshots[xid].commit()
            self._finish(xid)
            logging.info(f"[RM_{self.table_name}] xid={xid} committed")

    def abort(self, xid: int):
        """回滚事务, 并删除日志"""
        self._maybeDie("BeforeAbort")
        with self._lock:
            # TM之前已发起过ABORT, RM已成功并清理, TM重启后又发起ABORT, RM直接返回成功
            if xid not in self._snapshots:
                return
            self._snapshots[xid].abort()
            self._finish(xid)
            logging.info(f"[RM_{self.table_name}] xid={xid} aborted")
    
    # ============================================================
    # 调试接口
    # ============================================================

    def setDieTime(self, dieTime: str):
        """设置宕机时间点"""
        self.dieTime = dieTime
        logging.info(f"[RM_{self.table_name}] dieTime set to: {self.dieTime}")

    # ============================================================
    # 内部方法
    # ============================================================

    def _response(self, func, **kwargs):
        """捕获异常并返回结果"""
        try:
            return {"data": func(**kwargs)}
        except Exception as e:
            raise HTTPException(status_code=400, detail=f"[RM_{self.table_name}] Error: {e}") # 会返回{"detail": ...}
    
    def _define_routes(self):
        """定义路由"""
        app = self._app

        @app.post("/create")
        def _create(body: XidRow = Body(...)):
            return self._response(self.create, **body.model_dump())
        
        @app.post("/update")
        def _update(body: XidRow = Body(...)):
            return self._response(self.update, **body.model_dump())
        
        @app.post("/read")
        def _read(body: XidKey = Body(...)):
            return self._response(self.read, **body.model_dump())

        @app.post("/delete")
        def _delete(body: XidKey = Body(...)):
            return self._response(self.delete, **body.model_dump())

        @app.post("/prepare")
        def _prepare(body: XidBody = Body(...)):
            return self._response(self.prepare, **body.model_dump())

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
        tmp.write_text(json.dumps({xid: snapshot.to_dict() for xid, snapshot in self._snapshots.items()}, ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self._log_file)

    def _load_log(self) -> dict:
        """(无锁)读日志"""
        if not self._log_file.exists():
            self._snapshots = {}
            self._save_log()
        log = json.loads(self._log_file.read_text(encoding="utf-8"))
        for xid, snapshot_dict in log.items(): # json在dump会将key的int转为str
            self._snapshots[int(xid)] = Snapshot.from_dict(snapshot_dict, self._table, self._lock_manager)

    def _start(self, xid: int):
        """启动事务"""
        with self._lock:
            if xid in self._snapshots:
                return
            self._snapshots[xid] = Snapshot(xid, self._table, self._lock_manager)
            try:
                res = requests.post(f"{TM_URL}/enlist", json={"xid": xid, "table_name": self.table_name}, timeout=TIMEOUT_CONNECT_S)
                if res.status_code != 200:
                    raise Exception(f"enlist TM failed: {res.text}")
            except Exception as e:
                raise Exception(f"enlist TM failed: {e}")
            logging.info(f"[RM_{self.table_name}] xid={xid} enlisted")
            self._maybeDie("AfterEnlist")

    def _finish(self, xid: int):
        """(无锁)结束事务"""
        if xid in self._snapshots:
            self._snapshots.pop(xid)
            self._save_log()

    def _recover(self):
        """从日志恢复未完成事务(单进程启动无需加锁)"""
        self._load_log()
        to_commit = []
        to_abort = []
        for xid in self._snapshots:
            try:
                res = requests.post(f"{TM_URL}/enlist", json={"xid": xid, "table_name": self.table_name}, timeout=TIMEOUT_CONNECT_S)
                if res.status_code == 200:
                    action = res.json().get("data")
                    logging.info(f"[RM_{self.table_name}] xid={xid} recover {action}")
                    if action == "COMMIT":
                        to_commit.append(xid)
                    elif action == "ABORT":
                        to_abort.append(xid)
                else:
                    raise Exception(f"enlist TM failed: {res.text}")
            except Exception as e:
                raise Exception(f"enlist TM failed: {e}")
        for xid in to_commit:
            self.commit(xid)
        for xid in to_abort:
            self.abort(xid)

    def _maybeDie(self, trigger: str):
        """检查dieTime是否符合当前操作, 决定是否触发宕机"""
        if self.dieTime == trigger:
            logging.info(f"[RM_{self.table_name}] shutdown")
            os._exit(1)

# ============================================================
# 请求体模型
# ============================================================

class XidBody(BaseModel):
    xid: int

class XidKey(BaseModel):
    xid: int
    key: str

class XidRow(BaseModel):
    xid: int
    row_dict: dict

class DieTime(BaseModel):
    dieTime: str

# ============================================================
# 启动入口
# ============================================================

if __name__ == "__main__":
    import sys
    if len(sys.argv) < 3:
        print("Usage: python ResourceManager.py <PORT> <TABLE_NAME>")
        sys.exit(1)
    
    logging.basicConfig(
        level=getattr(logging, LOG_LEVEL),
        format="%(levelname)s:     [%(asctime)s] %(message)s",
    )
    
    port = int(sys.argv[1])
    table_name = sys.argv[2]
    rm = ResourceManager(table_name)
    rm.run(port)
