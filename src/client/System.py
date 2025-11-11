import os
import subprocess
import time
import signal
import sys
import requests
import logging
from datetime import datetime
from pathlib import Path
from dotenv import load_dotenv

load_dotenv(override=True)
LOG_LEVEL            = str(os.getenv("LOG_LEVEL",            "INFO"))
RUNTIME_LOGS_DIR     = Path(os.getenv("RUNTIME_LOGS_DIR",    "data/runtime_logs")) / datetime.now().strftime("%Y.%m.%d_%H.%M.%S")
PYTHONPATH           = str(os.getenv("PYTHONPATH"))
TIMEOUT_CONNECT_S    = float(os.getenv("TIMEOUT_CONNECT_S",  "15.0"))
TIMEOUT_SLEEP_S      = float(os.getenv("TIMEOUT_SLEEP_S",     "1.0"))
WC_PORT              = str(os.getenv("WC_PORT",              "8001"))
TM_PORT              = str(os.getenv("TM_PORT",              "8002"))
RM_FLIGHTS_PORT      = str(os.getenv("RM_FLIGHTS_PORT",      "8003"))
RM_HOTELS_PORT       = str(os.getenv("RM_HOTELS_PORT",       "8004"))
RM_CARS_PORT         = str(os.getenv("RM_CARS_PORT",         "8005"))
RM_RESERVATIONS_PORT = str(os.getenv("RM_RESERVATIONS_PORT", "8006"))
RUNTIME_LOGS_DIR.mkdir(parents=True, exist_ok=True)
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format="%(levelname)s:     %(message)s",
)


class System:
    """统一管理 TM / RM / WC 的分布式系统控制器"""

    def __init__(self):
        self.procs: dict[str, subprocess.Popen] = {}
        self.services = {
            "TM": {"port": TM_PORT, "args": ["service.TransactionManager", TM_PORT]},
            "RM_FLIGHTS": {"port": RM_FLIGHTS_PORT, "args": ["service.ResourceManager", RM_FLIGHTS_PORT, "FLIGHTS"]},
            "RM_HOTELS": {"port": RM_HOTELS_PORT, "args": ["service.ResourceManager", RM_HOTELS_PORT, "HOTELS"]},
            "RM_CARS": {"port": RM_CARS_PORT, "args": ["service.ResourceManager", RM_CARS_PORT, "CARS"]},
            "RM_RESERVATIONS": {"port": RM_RESERVATIONS_PORT, "args": ["service.ResourceManager", RM_RESERVATIONS_PORT, "RESERVATIONS"]},
            "WC": {"port": WC_PORT, "args": ["service.WorkflowController", WC_PORT]},
        }

    # 进入with system as sys:时自动调用
    def __enter__(self):
        self.startAll()
        self.waitAllAlive()
        logging.info("System is running. Press Ctrl+C to terminate.")
        return self

    # 退出with system as sys:时自动调用
    def __exit__(self, *args):
        self.stopAll()

    # ============================================================
    # 启动/停止/检查接口
    # ============================================================

    def start(self, name: str):
        """启动指定组件"""
        if name not in self.services:
            raise Exception(f"Unknown service: {name}")
        if name in self.procs and self.procs[name].poll() is None:
            logging.info(f"[SKIP] {name} is already running")
            return
        info = self.services[name]
        self._run_process(name, info["args"])

    def startAll(self):
        """启动所有组件"""
        logging.info("Starting all services ...")
        for name in self.services.keys():
            self.start(name)
        logging.info("All services started")

    def stop(self, name: str):
        """停止指定组件"""
        if name not in self.procs:
            logging.info(f"[SKIP] {name} is not running")
            return
        proc = self.procs[name]
        if proc.poll() is None:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
                logging.info(f"[STOPPED] {name} (PID={proc.pid})")
            except Exception as e:
                logging.warning(f"[WARN] Failed to stop {name}: {e}")
        self.procs.pop(name, None)

    def stopAll(self):
        """停止所有组件"""
        logging.info("Stopping all services ...")
        for name in list(self.procs.keys()):
            self.stop(name)
        logging.info("All services stopped")

    def isAlive(self, name: str) -> bool:
        """检查单个组件是否在线"""
        if name not in self.services:
            raise Exception(f"Unknown service: {name}")
        port = self.services[name]["port"]
        alive = self._ping(port)
        status = "ALIVE" if alive else "DEAD"
        logging.info(f"[HEALTH] {name}: {status}")
        return alive

    def allAlive(self) -> dict[str, bool]:
        """检查所有组件健康状态"""
        results = {}
        for name, info in self.services.items():
            alive = self._ping(info["port"])
            results[name] = alive
            status = "ALIVE" if alive else "DEAD"
            logging.info(f"[HEALTH] {name}: {status}")
        return results

    def waitAlive(self, name: str, timeout: int = TIMEOUT_CONNECT_S) -> bool:
        """等待某个组件上线（直到健康检查通过或超时）"""
        if name not in self.services:
            raise Exception(f"Unknown service: {name}")
        port = self.services[name]["port"]
        start_time = time.time()
        while time.time() - start_time < timeout:
            if self._ping(port):
                logging.info(f"[READY] {name} is alive at http://127.0.0.1:{port}")
                return True
            time.sleep(TIMEOUT_SLEEP_S)
        logging.warning(f"[TIMEOUT] {name} did not become alive within {timeout}s")
        return False

    def waitAllAlive(self, timeout: int = TIMEOUT_CONNECT_S) -> bool:
        """等待所有组件上线（直到全部健康或超时）"""
        start_time = time.time()
        remaining = set(self.services.keys())
        while time.time() - start_time < timeout and remaining:
            for name in list(remaining):
                port = self.services[name]["port"]
                if self._ping(port):
                    logging.info(f"[READY] {name} is alive at http://127.0.0.1:{port}")
                    remaining.remove(name)
            if not remaining:
                logging.info("All services are alive")
                return True
            time.sleep(TIMEOUT_SLEEP_S)
        if remaining:
            logging.warning(f"[TIMEOUT] These services did not become alive: {', '.join(remaining)}")
            return False
        return True

    def setDieTime(self, service: str, dieTime: str) -> bool:
        """延迟宕机"""
        if service == "TM":
            try:
                response = requests.post(f"http://127.0.0.1:{TM_PORT}/setDieTime", json={"dieTime": dieTime}, timeout=TIMEOUT_CONNECT_S)
                if response.status_code == 200:
                    logging.info(f"{service} will die {dieTime}")
                    return True
                else:
                    return False
            except Exception:
                return False
        elif service.startswith("RM_"):
            try:
                rm_port = self.services.get(service, {}).get("port")
                if not rm_port:
                    return False
                response = requests.post(f"http://127.0.0.1:{rm_port}/setDieTime", json={"dieTime": dieTime}, timeout=TIMEOUT_CONNECT_S)
                if response.status_code == 200:
                    logging.info(f"{service} will die {dieTime}")
                    return True
                else:
                    return False
            except Exception:
                return False
        else:
            return False
    
    def dieNow(self, who: str) -> bool:
        """立即宕机"""
        if who == "ALL":
            for name in list(self.procs.keys()):
                self.stop(name)
        if who in self.services:
            self.stop(who)
        else:
            return False
        return True

    # ============================================================
    # 内部方法
    # ============================================================

    def _run_process(self, name: str, args: list[str]):
        """启动单个服务进程"""
        logfile = RUNTIME_LOGS_DIR / f"{name}.log"
        
        # 确保子进程日志使用追加模式打开
        with open(logfile, "a", encoding="utf-8") as f:
            # 使用 subprocess 启动子进程，将 stdout 和 stderr 重定向到日志文件
            proc = subprocess.Popen(
                [sys.executable, "-m"] + args,
                stdout=f,  # 标准输出重定向到日志文件
                stderr=subprocess.STDOUT,  # 错误输出也重定向到日志文件
                cwd=str(Path(os.getenv("PYTHONPATH", "."))),  # 确保设置正确的工作目录
                start_new_session=True  # 启动新会话
            )

        self.procs[name] = proc
        logging.info(f"[STARTED] {name} (PID={proc.pid}) -> {logfile}")
        return proc

    def _ping(self, port: str) -> bool:
        """检测服务是否存活"""
        try:
            r = requests.post(f"http://127.0.0.1:{port}/ping", timeout=1.0)
            return r.status_code == 200
        except Exception:
            return False
