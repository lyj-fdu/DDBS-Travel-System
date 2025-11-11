from __future__ import annotations

import logging

from storage.Database import Row, Table
from storage.LockManager import LockType, LockManager


class Snapshot:
    """
    事务并发安全的事务快照
    * 每个Snapshot维护一个Table上的一个事务(xid)的写时复制(Copy-on-Write, CoW)缓冲区, 通过LockManager的读写锁实现并发访问控制并保证事务的原子性
    * 不检查CURD的业务合法性, 使用逻辑删除(逻辑删除的行对当前事务不可见, 但仍存在于缓冲区)
    * commit()时调用Table进行物理删除(使用Table的lock以保证线程安全), abort()时丢弃缓存并释放所有锁
    """
    def __init__(self, xid: int, table: Table, lm: LockManager):
        self.xid = xid
        self.table = table
        self.lm = lm

        self._buffer: dict[str, Row] = {} # key -> Row

    # ============================================================
    # CURD
    # ============================================================

    def create(self, row_dict: dict):
        """插入新行, 若主键存在则raise"""
        row = Row.from_dict(row_dict)
        key = row.getKey()
        self.lm.lock(self.xid, key, LockType.WRITE)
        if self._exists(key):
            raise Exception(f"[Snapshot] create failed: key={key} already in table={self.table.name}")
        self._buffer[key] = row.clone()
        self._buffer[key].validate()

    def update(self, row_dict: dict):
        """更新已有的行, 若主键不存在则raise"""
        row = Row.from_dict(row_dict)
        key = row.getKey()
        self.lm.lock(self.xid, key, LockType.WRITE)
        if not self._exists(key):
            raise Exception(f"[Snapshot] update failed: key={key} not in table={self.table.name}")
        self._buffer[key] = row.clone()
        self._buffer[key].validate()
    
    def read(self, key: str) -> Row | None:
        """根据主键查找一行, 若主键不存在则返回None"""
        self.lm.lock(self.xid, key, LockType.READ)
        return self._read(key)

    def delete(self, key: str):
        """逻辑删除指定主键的行, 若主键不存在则raise"""
        self.lm.lock(self.xid, key, LockType.WRITE)
        row = self._read(key)
        if row is None:
            raise Exception(f"[Snapshot] delete failed: key={key} not in table={self.table.name}")
        self._buffer[key] = row
        self._buffer[key].delete()
        
    def exists(self, key: str) -> bool:
        """判断主键是否存在"""
        self.lm.lock(self.xid, key, LockType.READ)
        return self._exists(key)
    
    # ============================================================
    # 提交/回滚
    # ============================================================

    def commit(self):
        """提交, 将事务缓冲区写回"""
        with self.table.lock:
            for key, row in self._buffer.items():
                if row.isDeleted():
                    if self.table.exists(key):
                        self.table.delete(key)
                else:
                    if self.table.exists(key):
                        self.table.update(row)
                    else:
                        self.table.create(row)
            self.table.save()
        self._clear()
        logging.info(f"[Snapshot] xid={self.xid} committed in table={self.table.name}")

    def abort(self):
        """回滚, 丢弃所有未提交修改"""
        self._clear()
        logging.info(f"[Snapshot] xid={self.xid} aborted in table={self.table.name}")
    
    # ============================================================
    # IO
    # ============================================================

    def to_dict(self) -> dict:
        """序列化"""
        return {
            "xid": self.xid,
            "table": self.table.name,
            "rows": [r.to_dict() for r in self._buffer.values()]
        }
    
    @staticmethod
    def from_dict(d: dict, table: Table, lm: LockManager) -> Snapshot:
        """反序列化"""
        snapshot = Snapshot(d["xid"], table, lm)
        for rdict in d.get("rows", []):
            row = Row.from_dict(rdict)
            snapshot._buffer[row.getKey()] = row
        return snapshot

    # ============================================================
    # 内部方法
    # ============================================================

    def _exists(self, key: str) -> bool:
        """(无锁)判断主键是否存在"""
        if key in self._buffer:
            return not self._buffer[key].isDeleted()
        return self.table.exists(key)
    
    def _read(self, key: str) -> Row | None:
        """(无锁)根据主键查找一行, 若主键不存在则返回None"""
        row = self._buffer.get(key)
        if row is not None:
            return None if row.isDeleted() else row.clone()
        return self.table.read(key)

    def _clear(self):
        """清空缓冲区并释放所有锁"""
        self._buffer.clear()
        self.lm.unlockAll(self.xid)
