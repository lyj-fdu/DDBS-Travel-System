import logging
import os
from pathlib import Path
from dotenv import load_dotenv

from client.Client import Client

load_dotenv(override=True)
LOG_LEVEL         = str(os.getenv("LOG_LEVEL",        "INFO"))
RUNTIME_LOGS_DIR  = str(os.getenv("RUNTIME_LOGS_DIR", "data/runtime_logs"))
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format="%(levelname)s:     [%(asctime)s] %(message)s",
    handlers=[
        logging.FileHandler(Path(RUNTIME_LOGS_DIR) / "ClientDemo.log", mode="w", encoding="utf-8"),
    ]
)

if __name__ == "__main__":
    client = Client()
    try:
        client.start()
        print("Started xid =", client.xid)
        client.addFlight("CA100", 10, 1000)
        client.newCustomer("Alice")
        client.reserveFlight("Alice", "CA100")
        bill = client.queryCustomerBill("Alice")
        print(f"Alice total bill = {bill}")
        client.commit()
    except Exception as e: # 会自动调用abort
        print(f"Transaction failed: {e}")
