import threading
import re
import time
import sys
import logging
from pathlib import Path
import shutil
import os

from client.Client import Client
from client.System import System

TEST_TIMEOUT_S = 180  # 3 minutes
LAUNCH_SLEEP_S = 5
BCNEXTOP_DELAY_S = 1.0
BCFINISH_DELAY_S = 0.5
DELAY_MARKER = "_DLMKR_"

logging.basicConfig(level=logging.INFO, format="%(message)s")


class SystemTester:
    """
    Python版系统测试器
    * 读取测试脚本
    * 启动/停止系统
    * 按线程执行命令
    * 每次启动自动清空 DB_DIR
    """

    def __init__(self, script_path: str):
        # === 初始化：清空数据库目录 ===
        db_dir = os.getenv("DB_DIR", "data/database")
        db_path = Path(db_dir)
        if db_path.exists():
            logging.info(f"[INIT] Removing existing DB_DIR: {db_path.resolve()}")
            shutil.rmtree(db_path)
        db_path.mkdir(parents=True, exist_ok=True)
        logging.info(f"[INIT] Created fresh DB_DIR: {db_path.resolve()}")
        wal_dir = os.getenv("WAL_DIR", "data/wal_logs")
        wal_path = Path(wal_dir)
        if wal_path.exists():
            logging.info(f"[INIT] Removing existing WAL_DIR: {wal_path.resolve()}")
            shutil.rmtree(wal_path)
        wal_path.mkdir(parents=True, exist_ok=True)
        logging.info(f"[INIT] Created fresh WAL_DIR: {wal_path.resolve()}")
        # === 初始化系统与脚本 ===
        self.script_lines = self._read_script(script_path)
        self.current_idx = 0
        self.lock = threading.Condition()
        self.clients: dict[str, Client] = {}
        self.system = System()
        self.running = True

    # ============================================================
    # 启动
    # ============================================================

    def run(self):
        """主入口"""
        with self.system:
            num_threads = int(self._next_line())
            threads = []
            logging.info(f"[M] Launching {num_threads} threads.")
            for i in range(1, num_threads + 1):
                t = threading.Thread(target=self._thread_run, args=(str(i),))
                t.start()
                threads.append(t)

            # 等待线程完成
            for t in threads:
                t.join(TEST_TIMEOUT_S)

            # ✅ 检查是否有线程还在运行
            alive_threads = [t for t in threads if t.is_alive()]
            if alive_threads:
                logging.error("[M] ❌ Test timed out.")
                self.clean_up_exit(2)
            else:
                logging.info("[M] All threads finished successfully.")
                self.clean_up_exit(0)

    # ============================================================
    # 每个线程执行
    # ============================================================

    def _thread_run(self, tid: str):
        logging.info(f"[{tid}] Thread running.")
        xid = None
        b_call_delay = False

        while True:
            with self.lock:
                line = self._wait_for_line(tid)
                if line is None:
                    return

                # 标记阻塞操作
                if line.startswith(f"{tid} call ") and (self._peek_next() and not self._peek_next().startswith(tid)):
                    self.script_lines[self.current_idx] += DELAY_MARKER
                    b_call_delay = True

                if line.endswith(DELAY_MARKER):
                    line = line[:-len(DELAY_MARKER)]
                    time.sleep(BCNEXTOP_DELAY_S)

                logging.info(f"[{tid}] \tLINE--{line}")
                parts = line.split()
                _, action = parts[0], parts[1]

                if action == "launch":
                    who = parts[2]
                    if who == "ALL":
                        self.system.startAll()
                        self.system.waitAllAlive()
                    else:
                        if who.startswith("RM"):
                            match = re.match(r"RM(\w+)", who)
                            if match:
                                rm_service = match.group(1).upper()
                                who = f"RM_{rm_service}"
                                if who == "RM_ROOMS":
                                    who = "RM_HOTELS"
                        self.system.start(who)
                        self.system.waitAlive(who)
                    time.sleep(LAUNCH_SLEEP_S)

                elif action == "sleep":
                    time.sleep(int(parts[2]) / 1000)

                elif action == "exit":
                    logging.info(f"[{tid}] Test exiting.")
                    self.clean_up_exit(0)

                elif action == "call":
                    method_name = parts[2]

                    # System 模拟宕机与重连调用
                    if method_name.startswith("dieTM"):
                        match = re.match(r"dieTM(\w+)", method_name)
                        if match:
                            die_time = match.group(1)
                            ret_val = self.system.setDieTime("TM", die_time)
                    elif method_name.startswith("dieRM"):
                        match = re.match(r"dieRM(\w+)", method_name)
                        if match:
                            die_time = match.group(1)
                            who = parts[3].strip("\"") if len(parts) > 3 else ""
                            if who.startswith("RM"):
                                match = re.match(r"RM(\w+)", who)
                                rm_service = match.group(1).upper()
                                who = f"RM_{rm_service}"
                                if who == "RM_ROOMS":
                                    who = "RM_HOTELS"
                            ret_val = self.system.setDieTime(who, die_time)
                            logging.info(f"[{tid}] Calling setDieTime({who}, {die_time})")
                    elif method_name == "reconnect":
                        self.system.waitAllAlive()
                    elif method_name == "dieNow":
                        who = parts[3].strip("\"") if len(parts) > 3 else ""
                        if who.startswith("RM"):
                            match = re.match(r"RM(\w+)", who)
                            rm_service = match.group(1).upper()
                            who = f"RM_{rm_service}"
                            if who == "RM_ROOMS":
                                who = "RM_HOTELS"
                        logging.info(f"[{tid}] Calling {method_name}({who})")
                        self.system.dieNow(who)
                    # 通用的 Client 调用
                    else:
                        args = self._parse_args(parts[3:], xid)
                        client = self.clients.setdefault(tid, Client())

                        logging.info(f"[{tid}] Calling {method_name}({args})")

                        ret_val, ret_exc = None, None
                        try:
                            func = getattr(client, method_name)
                            ret_val = func(*args)
                            logging.info(f"[{tid}] {method_name} returned: {ret_val}")
                        except Exception as e:
                            ret_exc = e
                            logging.info(f"[{tid}] {method_name} exceptioned: {type(e)}")

                        if method_name == "start" and ret_val is not None:
                            xid = ret_val
                            logging.info(f"[{tid}] xid set to {xid}")

                        if b_call_delay:
                            b_call_delay = False
                            time.sleep(BCFINISH_DELAY_S)

                    # 取下一行 (return/except)
                    with self.lock:
                        next_line = self._wait_for_line(tid)
                        if next_line is None:
                            self.clean_up_exit(2)
                        if next_line.endswith(DELAY_MARKER):
                            next_line = next_line[:-len(DELAY_MARKER)]
                        logging.info(f"[{tid}] \tLINE--{next_line}")

                        parts = next_line.split()
                        action = parts[1]

                        # ---- 返回与异常验证 ----
                        if action == "return":
                            if ret_exc:
                                logging.error(f"[{tid}] ❌ Expected return but got exception {ret_exc}")
                                self.clean_up_exit(2)

                            # 如果存在预期返回值
                            if len(parts) > 2:
                                exp_val_raw = parts[2]
                                # 处理布尔值
                                if exp_val_raw.lower() == "true":
                                    exp_val = True
                                elif exp_val_raw.lower() == "false":
                                    exp_val = False
                                else:
                                    # 其余统一转为字符串比较
                                    exp_val = str(exp_val_raw)
                                    ret_val = str(ret_val)

                                if ret_val != exp_val:
                                    logging.error(
                                        f"[{tid}] ❌ Return mismatch: expected {exp_val} (from '{exp_val_raw}'), got {ret_val}"
                                    )
                                    self.clean_up_exit(2)

                        elif action == "except":
                            # 任意 Exception 都算通过
                            if not ret_exc:
                                logging.error(f"[{tid}] ❌ Expected exception but got normal return {ret_val}")
                                self.clean_up_exit(2)
                            else:
                                logging.info(f"[{tid}] Exception check passed (got {type(ret_exc).__name__})")

                        else:
                            logging.error(f"[{tid}] ❌ Unknown action: {action}")
                            self.clean_up_exit(2)

    # ============================================================
    # 其他辅助函数
    # ============================================================

    def _wait_for_line(self, tid: str):
        """等待轮到该线程执行的行"""
        while self.current_idx < len(self.script_lines):
            line = self.script_lines[self.current_idx]
            if line.startswith(tid):
                line = self.script_lines[self.current_idx]
                self.current_idx += 1
                self.lock.notify_all()
                return line
            else:
                self.lock.wait()
        return None

    def _peek_next(self):
        """查看下一个行，不移动指针"""
        if self.current_idx < len(self.script_lines):
            return self.script_lines[self.current_idx]
        return None

    def _parse_args(self, args: list[str], xid):
        """解析参数；自动忽略脚本中显式的 xid 参数"""
        parsed = []
        for a in args:
            if a.startswith("\"") and a.endswith("\""):
                parsed.append(a[1:-1])
            elif a == "true":
                parsed.append(True)
            elif a == "false":
                parsed.append(False)
            elif a == "xid":
                # 忽略显式 xid 参数（Client 自动管理）
                continue
            elif a.startswith("(") and a.endswith(")"):
                parsed.append(a[1:-1].split(","))
            else:
                try:
                    parsed.append(int(a))
                except ValueError:
                    parsed.append(a)
        return parsed

    def _next_line(self):
        line = self.script_lines[self.current_idx].strip()
        self.current_idx += 1
        return line

    @staticmethod
    def _read_script(path: str) -> list[str]:
        with open(path, "r", encoding="utf-8") as f:
            lines = [l.strip() for l in f.readlines() if l.strip() and not l.startswith("#")]
        return lines

    def clean_up_exit(self, status: int):
        try:
            for c in self.clients.values():
                c.dieNow("ALL")
        except Exception:
            pass
        sys.exit(status)


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python SystemTester.py <script_path>")
        sys.exit(1)
    tester = SystemTester(sys.argv[1])
    tester.run()
