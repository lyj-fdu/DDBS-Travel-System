"""
一次性启动分布式旅游系统所有组件：
1. Transaction Manager (TM)
2. Resource Managers (RM_FLIGHTS, RM_HOTELS, RM_CARS, RM_RESERVATIONS)
3. Workflow Controller (WC)
从 .env 文件读取端口与路径配置。
"""

import os
import subprocess
import time
import signal
import sys
from datetime import datetime
from dotenv import load_dotenv
import logging
from pathlib import Path

load_dotenv(override=True)

PYTHONPATH = os.getenv("PYTHONPATH")

# 各组件端口
WC_PORT              = os.getenv("WC_PORT", "8001")
TM_PORT              = os.getenv("TM_PORT", "8002")
RM_FLIGHTS_PORT      = os.getenv("RM_FLIGHTS_PORT", "8003")
RM_HOTELS_PORT       = os.getenv("RM_HOTELS_PORT", "8004")
RM_CARS_PORT         = os.getenv("RM_CARS_PORT", "8005")
RM_RESERVATIONS_PORT = os.getenv("RM_RESERVATIONS_PORT", "8006")

# 连接超时
TIMEOUT_CONNECT_S = float(os.getenv("TIMEOUT_CONNECT_S", "15.0"))

# 日志目录加时间戳
RUNTIME_LOGS_DIR = Path(os.getenv("RUNTIME_LOGS_DIR", "data/runtime_logs")) / datetime.now().strftime("%Y.%m.%d_%H.%M.%S")
RUNTIME_LOGS_DIR.mkdir(parents=True, exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[logging.StreamHandler(sys.stdout)],
)

# ============================================================
# 启动函数定义
# ============================================================

def run_process(name: str, args: list[str], logfile: Path) -> subprocess.Popen:
    """启动单个子进程并输出日志"""
    logfile.parent.mkdir(parents=True, exist_ok=True)
    f = open(logfile, "w", encoding="utf-8")

    # ✅ 关键：使用 -m 启动模块，避免导入错误
    proc = subprocess.Popen(
        [sys.executable, "-m"] + args,
        stdout=f,
        stderr=subprocess.STDOUT,
        cwd=PYTHONPATH,
        start_new_session=True,
        env={**os.environ},  # 确保 src 为包根路径
    )
    logging.info(f"[STARTED] {name} (PID={proc.pid}) -> log: {logfile}")
    return proc


def terminate_all(procs: list[subprocess.Popen]):
    """安全终止所有子进程"""
    logging.info("\n[STOPPING ALL SERVICES]")
    for p in procs:
        if p.poll() is None:
            try:
                os.killpg(os.getpgid(p.pid), signal.SIGTERM)
            except Exception:
                pass
    logging.info("[ALL TERMINATED]")

# ============================================================
# 主启动逻辑
# ============================================================

def main():
    procs: list[subprocess.Popen] = []

    try:
        logging.info("========== 启动分布式旅游系统 ==========")

        # Transaction Manager
        tm_log = RUNTIME_LOGS_DIR / "TM.log"
        tm_cmd = ["service.TransactionManager", TM_PORT]
        procs.append(run_process("TM", tm_cmd, tm_log))

        # Resource Managers
        rms = [
            ("RM_FLIGHTS", RM_FLIGHTS_PORT, "FLIGHTS"),
            ("RM_HOTELS", RM_HOTELS_PORT, "HOTELS"),
            ("RM_CARS", RM_CARS_PORT, "CARS"),
            ("RM_RESERVATIONS", RM_RESERVATIONS_PORT, "RESERVATIONS"),
        ]
        for name, port, table in rms:
            rm_log = RUNTIME_LOGS_DIR / f"{name}.log"
            rm_cmd = ["service.ResourceManager", port, table]
            procs.append(run_process(name, rm_cmd, rm_log))

        # Workflow Controller
        wc_log = RUNTIME_LOGS_DIR / "WC.log"
        wc_cmd = ["service.WorkflowController", WC_PORT]
        procs.append(run_process("WC", wc_cmd, wc_log))

        # 启动成功提示
        logging.info("\n========== 所有组件已启动成功 ==========")
        logging.info(f"TM              -> http://localhost:{TM_PORT}")
        logging.info(f"RM_FLIGHTS      -> http://localhost:{RM_FLIGHTS_PORT}")
        logging.info(f"RM_HOTELS       -> http://localhost:{RM_HOTELS_PORT}")
        logging.info(f"RM_CARS         -> http://localhost:{RM_CARS_PORT}")
        logging.info(f"RM_RESERVATIONS -> http://localhost:{RM_RESERVATIONS_PORT}")
        logging.info(f"WC              -> http://localhost:{WC_PORT}")
        logging.info("按 Ctrl+C 可结束所有服务。")

        while True:
            time.sleep(1)

    except KeyboardInterrupt:
        logging.info("\n[INTERRUPT] 用户终止。")
    except Exception as e:
        logging.error(f"[ERROR] 启动过程中发生错误：{e}")
    finally:
        terminate_all(procs)

# ============================================================
# 启动入口
# ============================================================
if __name__ == "__main__":
    main()
