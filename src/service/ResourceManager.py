"""
资源管理器 (Resource Manager, RM)
* 每个 RM 管理一个 Table 涉及到的所有增删改查操作（CURD），但不做事务的逻辑检查（由Workflow Controller完成）
* 每个事务对该 Table 的 CURD 通过 Snapshot 代理完成，Snapshot 已通过读写锁实现了并发访问控制并保证了事务的原子性
* 提供给 Transaction Manager 两阶段提交（2PC） 的接口（prepare/commit/abort）
* 可能存在死锁异常和宕机异常
"""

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
WAL_LOGS_DIR = str(os.getenv("WAL_LOGS_DIR", "data/wal_logs"))
TM_PORT = str(os.getenv("TM_PORT", "8001"))
TM_URL = f"http://localhost:{TM_PORT}"
TIMEOUT_CONNECT_S = float(os.getenv("TIMEOUT_CONNECT_S", "15.0"))


class ResourceManager:
    """线程安全的资源管理器。不检查合法性。"""

    def __init__(self, table_name: str):
        self.table_name = table_name.upper()

        # 事务操作管理
        self._table = Table(self.table_name)      # 用于初始化Snapshot
        self._lock_manager = LockManager()        # 用于初始化Snapshot
        self._snapshots: dict[int, Snapshot] = {} # xid -> Snapshot
        self._log_file = Path(WAL_LOGS_DIR) / f"RM_{self.table_name}.json" # 存储Prepared Snapshots
        self._lock = threading.RLock()  # 保护_log_file。_snapshots不需要加锁，因为不同xid操纵不同的Snapshot，同一xid串行

        # FastAPI
        self._app = FastAPI(title=f"RM_{self.table_name}")
        self._define_routes()

        # 启动恢复
        logging.info(f"[RM_{self.table_name}] recovering ...")
        self._recover()
        logging.info(f"[RM_{self.table_name}] recovered")

    # ===================================================
    # 启动入口
    # ===================================================
    def run(self, port: int):
        logging.info(f"[RM_{self.table_name}] starting on port {port} ...")
        uvicorn.run(self._app, host="127.0.0.1", port=port)

    # ============================================================
    # 被Workflow Controller调用的方法
    # ============================================================
    def create(self, xid: int, row_dict: dict) -> None:
        """插入新行。"""
        self._start(xid)
        self._snapshots[xid].create(row_dict)
    
    def update(self, xid: int, row_dict: dict) -> None:
        """更新已有的行。"""
        self._start(xid)
        self._snapshots[xid].update(row_dict)
    
    def read(self, xid: int, key: str) -> dict | None:
        """根据主键查找一行。"""
        self._start(xid)
        snapshot = self._snapshots[xid]
        row = snapshot.read(key)
        if row is None:
            return None
        return row.to_dict()
    
    def delete(self, xid: int, key: str) -> None:
        """删除指定主键的行。"""
        self._start(xid)
        self._snapshots[xid].delete(key)

    def dieNow(self) -> None:
        """故障宕机"""
        logging.info(f"[RM_{self.table_name}] shutdown")
        os._exit(1)
    
    # ===================================================
    # 被Transaction Manager调用的方法
    # ===================================================
    def prepare(self, xid: int) -> None:
        """写入 prepare 日志，未落盘则会失败"""
        if xid not in self._snapshots:
            return
        self._add_to_log(xid)

    def commit(self, xid: int) -> None:
        """提交事务，并删除prepare日志"""
        if xid not in self._snapshots:
            return
        self._snapshots[xid].commit()
        self._remove_from_log(xid)
        self._snapshots.pop(xid)

    def abort(self, xid: int) -> None:
        """回滚事务，并删除prepare日志"""
        if xid not in self._snapshots:
            return
        self._remove_from_log(xid)
        self._snapshots[xid].abort()
        self._snapshots.pop(xid)
     
    # ============================================================
    # 内部方法
    # ============================================================
    def _start(self, xid: int) -> None:
        """启动事务。"""
        if xid not in self._snapshots:
            # 初始化事务快照
            self._snapshots[xid] = Snapshot(xid, self._table, self._lock_manager)
            # 向TM发送enlist请求
            try:
                res = requests.post(f"{TM_URL}/enlist", json={"xid": xid, "table_name": self.table_name}, timeout=TIMEOUT_CONNECT_S)
                if res.status_code != 200:
                    raise Exception(f"enlist failed: {res.text}")
            except Exception as e:
                raise Exception(f"enlist failed: {e}")
    
    def _load_log(self) -> dict:
        """无锁读取持久化日志。"""
        if not self._log_file.exists():
            self._log_file.parent.mkdir(parents=True, exist_ok=True)
            self._log_file.write_text("{}", encoding="utf-8")
        log = json.loads(self._log_file.read_text(encoding="utf-8"))
        return {int(k): v for k, v in log.items()} # json在dump会将key的int转为str

    def _write_log(self, log: dict) -> None:
        """无锁写入持久化日志。"""
        self._log_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._log_file.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(log, ensure_ascii=False, indent=4), encoding="utf-8")
        os.replace(tmp, self._log_file)

    def _add_to_log(self, xid: int) -> None:
        """追加一条事务 prepare 记录。"""
        with self._lock:
            if xid in self._snapshots:
                log = self._load_log()
                log[xid] = self._snapshots[xid].to_dict()
                self._write_log(log)

    def _remove_from_log(self, xid: int) -> None:
        """删除指定事务的日志记录。"""
        with self._lock:
            log = self._load_log()
            if xid in log:
                log.pop(xid)
                self._write_log(log)

    def _response(self, func, **kwargs):
        """捕获异常并返回结果"""
        try:
            return {"success": True, "data": func(**kwargs)}
        except Exception as e:
            raise HTTPException(status_code=400, detail=f"[RM_{self.table_name}] Error: {e}") # 会返回{"detail": ...}

    def _define_routes(self):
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
        
        @app.post("/dieNow")
        def _dieNow():
            return self._response(self.dieNow)

        @app.post("/prepare")
        def _prepare(body: XidBody = Body(...)):
            return self._response(self.prepare, **body.model_dump())

        @app.post("/commit")
        def _commit(body: XidBody = Body(...)):
            return self._response(self.commit, **body.model_dump())

        @app.post("/abort")
        def _abort(body: XidBody = Body(...)):
            return self._response(self.abort, **body.model_dump())

        @app.post("/ping")
        def _ping():
            return {"success": True}

    def _recover(self) -> None:
        """从日志恢复未完成事务。"""
        log = self._load_log()
        for xid, snapshot_dict in log.items():
            self._snapshots[xid] = Snapshot.from_dict(snapshot_dict, self._table, self._lock_manager)


# ===================================================
# 请求体模型
# ===================================================
class XidBody(BaseModel):
    xid: int

class XidKey(BaseModel):
    xid: int
    key: str

class XidRow(BaseModel):
    xid: int
    row_dict: dict


# ===================================================
# 启动入口
# ===================================================
if __name__ == "__main__":
    import sys
    if len(sys.argv) < 3:
        print("Usage: python ResourceManager.py <PORT> <TABLE_NAME>")
        sys.exit(1)

    port = int(sys.argv[1])
    table_name = sys.argv[2]
    rm = ResourceManager(table_name)
    rm.run(port)
