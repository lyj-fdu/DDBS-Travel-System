"""
线程安全的事务快照
* 每个事务维护一个 Table 的 CoW 缓冲区 
* CURD 通过 LockManager 做并发控制。其中，删除是逻辑删除，写回Table才是物理删除。逻辑删除的行对当前事务不可见，但仍存在于缓冲区以便 commit/abort 时处理，commit进行物理删除。
* commit() 时合并写回 Table 并释放所有锁；abort() 时丢弃缓存并释放所有锁。
"""

from __future__ import annotations
from typing import Optional
import copy

from storage.Database import Row, Table, TABLE_ROW_MAPPING
from storage.LockManager import LockType, LockManager


class Snapshot:
    """线程安全的事务快照。逻辑删除。不检查合法性。"""
    def __init__(self, xid: int, table: Table, lm: LockManager):
        self.xid = xid
        self.table = table
        self.lm = lm

        self._buffer: dict[str, Row] = {} # key -> Row

    def __repr__(self) -> str:
        return f"<Snapshot table={self.table.name}, xid={self.xid}, buffer={len(self._buffer)}>"

    # ============================================================
    # CURD
    # ============================================================

    def create(self, row_dict: dict) -> None:
        """插入新行。"""
        row_dict = copy.deepcopy(row_dict)
        row_dict["_isdeleted"] = False
        row_dict["__class__"] = TABLE_ROW_MAPPING[self.table.name]
        row = Row.from_dict(row_dict)
        key = row.getKey()
        self.lm.lock(self.xid, key, LockType.WRITE)
        if self._exists(key):
            raise Exception(f"Create failed: key {key} already exists in {self.table.name}")
        self._buffer[key] = row.clone()
        self._buffer[key].validate()

    def update(self, row_dict: dict) -> None:
        """更新已有的行。"""
        row_dict = copy.deepcopy(row_dict)
        row_dict["_isdeleted"] = False
        row_dict["__class__"] = TABLE_ROW_MAPPING[self.table.name]
        row = Row.from_dict(row_dict)
        key = row.getKey()
        self.lm.lock(self.xid, key, LockType.WRITE)
        if not self._exists(key):
            raise Exception(f"Update failed: key {key} not found in {self.table.name}")
        self._buffer[key] = row.clone()
        self._buffer[key].validate()
    
    def read(self, key: str) -> Optional[Row]:
        """根据主键查找一行。"""
        self.lm.lock(self.xid, key, LockType.READ)
        return self._read(key)

    def delete(self, key: str) -> None:
        """逻辑删除指定主键的行。"""
        self.lm.lock(self.xid, key, LockType.WRITE)
        row = self._read(key)
        if row is None:
            raise Exception(f"Delete failed: key {key} not found in {self.table.name}")
        self._buffer[key] = row
        self._buffer[key].delete()
        
    def exists(self, key: str) -> bool:
        """根据主键判断一行是否存在。"""
        self.lm.lock(self.xid, key, LockType.READ)
        return self._exists(key)
    
    # ============================================================
    # 提交/回滚
    # ============================================================

    def commit(self) -> None:
        """提交，将事务缓冲区写回。"""
        with self.table.lock():
            for key, row in self._buffer.items():
                if self.table.exists(key):
                    if not row.isDeleted():
                        self.table.update(row)
                    else:
                        self.table.delete(key)
                else:
                    if not row.isDeleted():
                        self.table.create(row)
            self.table.save()
        self._clear()

    def abort(self) -> None:
        """回滚，丢弃所有未提交修改。"""
        self._clear()
    
    # ============================================================
    # IO
    # ============================================================

    def to_dict(self) -> dict:
        """序列化整个快照，用于 prepare 阶段持久化。"""
        return {
            "xid": self.xid,
            "table": self.table.name,
            "rows": [r.to_dict() for r in self._buffer.values()]
        }
    
    @staticmethod
    def from_dict(d: dict, table: Table, lm: LockManager) -> "Snapshot":
        """反序列化一个快照（用于 RM 恢复）。"""
        snapshot = Snapshot(d["xid"], table, lm)
        for rdict in d.get("rows", []):
            row = Row.from_dict(rdict)
            snapshot._buffer[row.getKey()] = row
        return snapshot

    # ============================================================
    # 内部方法
    # ============================================================

    def _exists(self, key: str) -> bool:
        """根据主键判断一行是否存在（无锁）。"""
        if key in self._buffer:
            return not self._buffer[key].isDeleted()
        return self.table.exists(key)
    
    def _read(self, key: str) -> Optional[Row]:
        """根据主键查找一行（无锁）。"""
        row = self._buffer.get(key)
        # 如果缓冲区中存在该 key：若逻辑删除标记为 True，则视为“不可见”，返回 None；否则返回缓冲行；
        if row is not None:
            return None if row.isDeleted() else row.clone()
        # 若缓冲区无该 key，则从全局表中读取。
        return self.table.read(key)
        
    def _clear(self) -> None:
        """清空缓冲区并释放所有锁。"""
        self._buffer.clear()
        self.lm.unlockAll(self.xid)
