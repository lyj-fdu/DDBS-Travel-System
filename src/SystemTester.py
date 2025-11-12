import threading
import re
import time
import sys
import logging
from pathlib import Path
import shutil
import os
from dotenv import load_dotenv

from client.Client import Client
from client.System import System


load_dotenv(override=True)
LOG_LEVEL         = str(os.getenv("LOG_LEVEL",           "INFO"))
DB_DIR            = str(os.getenv("DB_DIR",              "data/database"))
WAL_LOGS_DIR      = str(os.getenv("WAL_LOGS_DIR",        "data/wal_logs"))
RUNTIME_LOGS_DIR  = str(os.getenv("RUNTIME_LOGS_DIR",    "data/runtime_logs"))
TIMEOUT_CONNECT_S = float(os.getenv("TIMEOUT_CONNECT_S", "2.0"))
TEST_TIMEOUT_S    = 60 # 1min
LAUNCH_SLEEP_S    = 5
BCNEXTOP_DELAY_S  = 1.0
BCFINISH_DELAY_S  = 0.5
DELAY_MARKER      = "_DLMKR_"
(Path(RUNTIME_LOGS_DIR) / "SystemTester.log").unlink(missing_ok=True)
logging.basicConfig(
    level=getattr(logging, "INFO"),
    format="%(levelname)s:     [%(asctime)s] %(message)s",
    handlers=[
        logging.FileHandler(Path(RUNTIME_LOGS_DIR) / "SystemTester.log", mode="a", encoding="utf-8"),
    ]
)


class SystemTester:
    def __init__(self):
        self.system = System()
        self.clients: dict[str, Client] = {}

        self._cond = threading.Condition()

        self._script_lines: list[str] = []
        self._current_idx: int = 0
        self._stop_event = threading.Event()

    # ============================================================
    # 启动
    # ============================================================

    def run(self, script_file: str | Path) -> bool:
        """执行脚本测试, 成功返回true"""
        # 初始化
        script_file = Path(script_file)
        logging.info(f"[M] Testing {script_file.name}")
        self._script_lines = self._read_script(script_file)
        self._current_idx = 0
        self._stop_event = threading.Event()

        # 清理目录
        for dir in (DB_DIR, WAL_LOGS_DIR):
            dir_path = Path(dir)
            if dir_path.exists():
                shutil.rmtree(dir_path)

        # 结果记录
        results: dict[str, bool] = {}
        result_lock = threading.Lock()

        with self.system:
            num_threads = int(self._next_line())
            threads: list[threading.Thread] = []
            logging.info(f"[M] Launching {num_threads} threads.")

            # === 包装线程：执行并记录结果 ===
            def thread_wrapper(tid: str):
                try:
                    ok = self._thread_run(tid)
                    with result_lock:
                        results[tid] = bool(ok)
                    if not ok:
                        # 如果任一线程失败 -> 立即通知停止
                        self._stop_event.set()
                except Exception as e:
                    logging.exception(f"❌[{tid}] {e}")
                    with result_lock:
                        results[tid] = False
                    self._stop_event.set()

            # === 启动线程 ===
            for i in range(1, num_threads + 1):
                t = threading.Thread(target=thread_wrapper, args=(str(i),), daemon=True)
                t.start()
                threads.append(t)

            # === 轮询 join：发现 stop 就提前退出 ===
            start_time = time.time()
            while True:
                # 检查是否所有线程结束
                all_done = all(not t.is_alive() for t in threads)
                if all_done:
                    break

                # 检查是否超时
                elapsed = time.time() - start_time
                if elapsed > TEST_TIMEOUT_S:
                    logging.error("[M] ❌ Test timed out. Sending stop signal...")
                    self._stop_event.set()
                    for t in threads:
                        t.join(1)
                    still_alive = [t for t in threads if t.is_alive()]
                    if still_alive:
                        logging.error(f"❌[M] Some threads did not exit: {[t.name for t in still_alive]}")
                    return False

                # 检查是否有线程失败
                with result_lock:
                    if any(v is False for v in results.values()) or self._stop_event.is_set():
                        logging.error("[M] ❌ Detected thread failure, stopping all threads...")
                        self._stop_event.set()
                        for t in threads:
                            t.join(1)
                        return False

                # 间歇性等待（避免CPU空转）
                time.sleep(0.1)

            # === 全部结束后，汇总结果 ===
            if any(v is False for v in results.values()):
                logging.error(f"❌[M] Thread failures: {[k for k, v in results.items() if not v]}")
                return False

            logging.info("[M] All threads finished successfully.")
            return True


    # ============================================================
    # 每个线程执行
    # ============================================================
    def _thread_run(self, tid: str) -> bool:
        logging.info(f"[{tid}] Thread running.")
        xid = None
        b_call_delay = False

        while True:
            while not self._stop_event.is_set():
                with self._cond:
                    line = self._wait_for_line(tid)
                    if line is None:
                        return True

                    # 标记阻塞操作
                    if line.startswith(f"{tid} call ") and (self._peek_next() and not self._peek_next().startswith(tid)):
                        self._script_lines[self._current_idx] += DELAY_MARKER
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
                            logging.info(f"[{tid}] system.startAll([])")
                            self.system.startAll()
                            logging.info(f"[{tid}] system.waitAllAlive([])")
                            self.system.waitAllAlive()
                        else:
                            if who.startswith("RM"):
                                match = re.match(r"RM(\w+)", who)
                                if match:
                                    rm_service = match.group(1).upper()
                                    who = f"RM_{rm_service}"
                                    if who == "RM_ROOMS":
                                        who = "RM_HOTELS"
                            logging.info(f"[{tid}] system.start([{who}])")
                            self.system.start(who)
                            logging.info(f"[{tid}] system.waitAlive([{who}])")
                            self.system.waitAlive(who)
                        time.sleep(LAUNCH_SLEEP_S)

                    elif action == "sleep":
                        sleep_time = int(parts[2]) / 1000
                        logging.info(f"[{tid}] Sleep {sleep_time} s.")
                        time.sleep(sleep_time)

                    elif action == "exit":
                        logging.info(f"[{tid}] Test exiting.")
                        return True

                    elif action == "call":
                        method_name = parts[2]
                        ret_val, ret_exc = None, None
                        args = self._parse_args(parts[3:], xid) if len(parts) > 3 else []

                        # System 模拟宕机与重连调用
                        if method_name == "dieNow":
                            who = str(args[0])
                            if who.startswith("RM"):
                                who = f"RM_{who[2:]}".upper()
                                if who == "RM_ROOMS":
                                    who = "RM_HOTELS"
                            logging.info(f"[{tid}] Calling system.dieNow([{who}])")
                            ret_val = self.system.dieNow(who)
                            logging.info(f"[{tid}] system.dieNow returned: {ret_val}")
                            if ret_val and who in ("ALL", "WC"):
                                ret_exc = "WC is dead"
                                logging.info(f"[{tid}] system.dieNow exceptioned: {ret_exc}")
                        elif method_name.startswith("dieTM"):
                            die_time = method_name[5:]
                            logging.info(f"[{tid}] Calling system.setDieTime([TM, {die_time}])")
                            ret_val = self.system.setDieTime("TM", die_time)
                            logging.info(f"[{tid}] system.setDieTime returned: {ret_val}")
                        elif method_name.startswith("dieRM") or method_name.startswith("die"):
                            if method_name.startswith("dieRM"):
                                die_time = method_name[5:]
                            else:
                                die_time = method_name[3:]
                            who = str(args[0])
                            if who.startswith("RM"):
                                who = f"RM_{who[2:]}".upper()
                                if who == "RM_ROOMS":
                                    who = "RM_HOTELS"
                            logging.info(f"[{tid}] Calling system.setDieTime([{who}, {die_time}])")
                            ret_val = self.system.setDieTime(who, die_time)
                            logging.info(f"[{tid}] system.setDieTime returned: {ret_val}")
                        elif method_name == "reconnect":
                            logging.info(f"[{tid}] Calling system.waitAllAlive([])")
                            ret_val = self.system.waitAllAlive()
                            logging.info(f"[{tid}] system.waitAllAlive returned: {ret_val}")
                        # Client 的通用调用
                        else:
                            client = self.clients.setdefault(tid, Client())
                            logging.info(f"[{tid}] Calling {method_name}({args})")
                            try:
                                func = getattr(client, method_name)
                                ret_val = func(*args)
                                logging.info(f"[{tid}] {method_name} returned: {ret_val}")
                            except Exception as e:
                                ret_exc = e
                                logging.info(f"[{tid}] {method_name} exceptioned: {e}")

                            if method_name == "start" and ret_val is not None:
                                xid = ret_val
                                logging.info(f"[{tid}] xid set to {xid}")

                            if b_call_delay:
                                b_call_delay = False
                                time.sleep(BCFINISH_DELAY_S)

                        # 取下一行 (return/except)
                        with self._cond:
                            next_line = self._wait_for_line(tid)
                            if next_line is None:
                                logging.error(f"❌[{tid}] Error script")
                                return False
                            if next_line.endswith(DELAY_MARKER):
                                next_line = next_line[:-len(DELAY_MARKER)]
                            logging.info(f"[{tid}] \tLINE--{next_line}")

                            parts = next_line.split()
                            action = parts[1]

                            # ---- 返回与异常验证 ----
                            if action == "return":
                                if ret_exc:
                                    if len(parts) > 2:
                                        logging.error(f"❌[{tid}] Expected return but got exception {ret_exc}")
                                        return False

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
                                            f"[{tid}] Return mismatch: expected {exp_val} (from '{exp_val_raw}'), got {ret_val}"
                                        )
                                        return False

                            elif action == "except":
                                if not ret_exc:
                                    if len(parts) > 2:
                                        logging.error(f"❌[{tid}] Expected exception but got normal return {ret_val}")
                                        return False
                                else:
                                    logging.info(f"[{tid}] Exception check passed (got {type(ret_exc).__name__})")

                            else:
                                logging.error(f"❌[{tid}] Unknown action: {action}")
                                return False

    # ============================================================
    # 其他辅助函数
    # ============================================================

    def _wait_for_line(self, tid: str):
        """等待轮到该线程执行的行"""
        while self._current_idx < len(self._script_lines):
            line = self._script_lines[self._current_idx]
            if line.startswith(tid):
                line = self._script_lines[self._current_idx]
                self._current_idx += 1
                self._cond.notify_all()
                return line
            else:
                self._cond.wait()
        return None

    def _peek_next(self):
        """查看下一个行，不移动指针"""
        if self._current_idx < len(self._script_lines):
            return self._script_lines[self._current_idx]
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
        line = self._script_lines[self._current_idx].strip()
        self._current_idx += 1
        return line

    def _read_script(self, script_file: str | Path) -> list[str]:
        with Path(script_file).open("r", encoding="utf-8") as f:
            lines = [l.strip() for l in f.readlines() if l.strip() and not l.startswith("#")]
        return lines


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python SystemTester.py <script_dir>")
        sys.exit(1)
    tester = SystemTester()
    script_dir = Path(sys.argv[1])
    for script_path in script_dir.glob("*"):
        if not script_path.is_file():
            continue
        name = script_path.name
        ok = tester.run(script_path)
        print(f"[{'PASS' if ok else 'FAIL'}] {name}")
        if not ok:
            sys.exit(1)
    print("PASS ALL TESTS!")
