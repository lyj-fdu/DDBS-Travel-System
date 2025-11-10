"""
线程安全的行级读/写锁管理器：
* 共享读锁（READ）可被多个事务同时持有，排他写锁（WRITE）只能被单个事务持有；
* 同事务重复加锁不会重复插入，同事务支持 READ → WRITE 锁升级；
* 冲突时自动阻塞等待，超时后抛出死锁异常，事务结束则一次性释放所有锁。
"""

from __future__ import annotations
import os
import threading
import time
import logging
from dotenv import load_dotenv


load_dotenv(override=True)
TIMEOUT_DEADLOCK_S = float(os.getenv("TIMEOUT_DEADLOCK_S", "10.0"))
TIMEOUT_SLEEP_S = float(os.getenv("TIMEOUT_SLEEP_S", "1.0"))


class LockType:
    """锁类型(读/写)"""
    READ  = "READ"
    WRITE = "WRITE"


class LockManager:
    """线程安全的行级读/写锁管理器"""
    def __init__(self) -> None:
        self._locks: dict[str, list[tuple[int, str]]] = {} # key -> list[(xid, lock_type)]
        self._conds: dict[str, threading.Condition] = {}   # key -> threading.Condition（与内部锁绑定）
        self._held: dict[int, set[str]] = {}               # xid -> set[key]
        self._lock: threading.RLock = threading.RLock()    # 保护上述三个共享结构访问
    
    # ============================================================
    # 加锁/放锁
    # ============================================================

    def lock(self, xid: int, key: str, lock_type: str) -> bool:
        """
        获取指定资源的读/写锁。

        若资源当前存在冲突锁，则事务会等待直到：
        - 资源被释放；
        - 或超时后抛出 DeadlockException。

        Args:
            xid (int): 当前事务的唯一 ID。
            key (str): 被锁定的资源键。
            lock_type (int): 锁类型（LockType.READ 或 LockType.WRITE）。

        Returns:
            bool: 成功获取锁返回 True；若超时则抛出 DeadlockException。
        """
        # 事务开始调用lock时计时
        start_time = time.time()

        # 自旋等待直到可以获得锁或超时
        while True:
            with self._lock:
                # 第一次访问资源时初始化锁表与条件变量
                if key not in self._locks:
                    self._locks[key] = []
                    self._conds[key] = threading.Condition(self._lock)

                holders = self._locks[key]
                conflict = self._conflict(xid, lock_type, holders)

                if not conflict:
                    # 检查是否已持有锁（避免重复记录）
                    existing = next((lt for tid, lt in holders if tid == xid), None)

                    if existing is not None:
                        # 若持有 READ 锁而请求 WRITE 锁 -> 执行升级
                        if existing == LockType.READ and lock_type == LockType.WRITE:
                            for i, (tid, lt) in enumerate(holders):
                                if tid == xid:
                                    holders[i] = (tid, LockType.WRITE)
                                    break
                            logging.debug(f"[LockManager] xid={xid} upgraded to WRITE lock on key={key}")
                    else:
                        # 事务首次请求该资源的锁
                        holders.append((xid, lock_type))
                        logging.debug(f"[LockManager] xid={xid} acquired {lock_type} lock on key={key}")

                    # 记录事务持有的资源
                    if xid not in self._held:
                        self._held[xid] = set()
                    self._held[xid].add(key)

                    return True

                # 等待时间超过阈值，判定死锁
                elapsed = time.time() - start_time
                if elapsed > TIMEOUT_DEADLOCK_S:
                    raise Exception(f"[LockManager] Deadlock (timeout) on key={key} of xid={xid}")

                # 当前资源被其他事务占用，进入等待队列
                logging.debug(f"[LockManager] xid={xid} waiting for lock on key={key}")
                self._conds[key].wait(timeout=TIMEOUT_SLEEP_S)  # 定期检查一次是否可继续

    def unlockAll(self, xid: int) -> bool:
        """
        释放指定事务持有的所有锁，并唤醒等待该资源的其他事务。

        Args:
            xid (int): 事务 ID。

        Returns:
            bool: 一定返回 True（即使该事务没有持有任何锁）。
        """
        with self._lock:
            keys = self._held.pop(xid, set())  # 获取该事务持有的资源集合
            for key in list(keys):
                # 移除事务在该资源上的锁
                self._locks[key] = [(tid, lt) for tid, lt in self._locks[key] if tid != xid]

                # 若该资源无人持有，清理锁表与条件变量
                if not self._locks[key]:
                    del self._locks[key]
                    del self._conds[key]
                # 唤醒等待队列中的事务
                else:
                    self._conds[key].notify_all()
                    logging.debug(f"[LockManager] xid={xid} released lock on key={key} and notified waiters")

            return True

    # ============================================================
    # 内部方法
    # ============================================================

    def _conflict(self, xid: int, lock_type: str, holders: list[tuple[int, int]]) -> bool:
        """检测当前锁请求是否与已存在锁冲突。"""
        if not holders:
            return False  # 无持有者，无冲突

        # 若所有持有锁的事务均为自己 -> 不冲突
        if all(tid == xid for tid, _ in holders):
            return False

        # READ 请求：若存在 WRITE 锁（任何事务） -> 冲突
        if lock_type == LockType.READ:
            return any(lt == LockType.WRITE for _, lt in holders)

        # WRITE 请求：若存在任何其他事务持有锁 -> 冲突
        if lock_type == LockType.WRITE:
            return any(tid != xid for tid, _ in holders)

        return False
