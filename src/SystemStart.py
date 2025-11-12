import logging
import os
import time
from pathlib import Path
from dotenv import load_dotenv

from client.System import System

load_dotenv(override=True)
LOG_LEVEL         = str(os.getenv("LOG_LEVEL",        "INFO"))
RUNTIME_LOGS_DIR  = str(os.getenv("RUNTIME_LOGS_DIR", "data/runtime_logs"))
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format="%(levelname)s:     [%(asctime)s] %(message)s",
    handlers=[
        logging.FileHandler(Path(RUNTIME_LOGS_DIR) / "SystemStart.log", mode="w", encoding="utf-8"),
    ]
)

if __name__ == "__main__":
    system = System()
    try:
        with system as sys:
            while True:
                time.sleep(10)
    except KeyboardInterrupt:
        pass
