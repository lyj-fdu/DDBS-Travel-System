import logging
import os
import time
from dotenv import load_dotenv

from client.System import System


load_dotenv(override=True)
RUNTIME_LOGS_DIR  = str(os.getenv("RUNTIME_LOGS_DIR", "data/runtime_logs"))
LOG_LEVEL         = str(os.getenv("LOG_LEVEL",        "INFO"))


if __name__ == "__main__":
    logging.basicConfig(
        level=getattr(logging, LOG_LEVEL),
        format="%(levelname)s:     [%(asctime)s] %(message)s",
    )
    system = System()
    try:
        system.startAll()
        system.waitAllAlive()
        while True:
            time.sleep(10)
    except KeyboardInterrupt:
        pass
    finally:
        system.stopAll()
