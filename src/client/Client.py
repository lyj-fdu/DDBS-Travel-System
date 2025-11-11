from __future__ import annotations
import requests
import logging
import os
from dotenv import load_dotenv


load_dotenv(override=True)
LOG_LEVEL         = str(os.getenv("LOG_LEVEL",           "INFO"))
TIMEOUT_CONNECT_S = float(os.getenv("TIMEOUT_CONNECT_S", "15.0"))
WC_PORT           = str(os.getenv("WC_PORT",             "8001"))
WC_URL = f"http://localhost:{WC_PORT}"
logging.basicConfig(
    level=getattr(logging, LOG_LEVEL),
    format="%(levelname)s:     [%(asctime)s] %(message)s",
)


class Client:
    """
    客户端(Client)
    * 封装流程控制器(Workflow Controller, WC)所有接口
    * 自动管理事务生命周期, 在异常时自动调用abort()回滚事务
    """
    def __init__(self):
        self.xid: int | None = None

    # ============================================================
    # 事务接口
    # ============================================================

    def start(self):
        """启动事务"""
        self.xid = self._call_wc("/start")
        logging.info(f"[Client] xid={self.xid} started")

    def commit(self):
        """提交事务"""
        self._call_wc("/commit", {"xid": self.xid})
        logging.info(f"[Client] xid={self.xid} committed")
        self.xid = None

    def abort(self):
        """中止事务"""
        if self.xid is None:
            return
        self._call_wc("/abort", {"xid": self.xid})
        logging.info(f"[Client] xid={self.xid} aborted")
        self.xid = None
    
    # ============================================================
    # 管理员接口
    # ============================================================

    def addFlight(self, flightNum: str, numSeats: int, price: int):
        return self._call_wc("/addFlight", {"xid": self.xid, "flightNum": flightNum, "numSeats": numSeats, "price": price})

    def deleteFlight(self, flightNum: str):
        return self._call_wc("/deleteFlight", {"xid": self.xid, "flightNum": flightNum})

    def addRooms(self, location: str, numRooms: int, price: int):
        return self._call_wc("/addRooms", {"xid": self.xid, "location": location, "numRooms": numRooms, "price": price})

    def deleteRooms(self, location: str, numRooms: int):
        return self._call_wc("/deleteRooms", {"xid": self.xid, "location": location, "numRooms": numRooms})

    def addCars(self, location: str, numCars: int, price: int):
        return self._call_wc("/addCars", {"xid": self.xid, "location": location, "numCars": numCars, "price": price})

    def deleteCars(self, location: str, numCars: int):
        return self._call_wc("/deleteCars", {"xid": self.xid, "location": location, "numCars": numCars})

    def newCustomer(self, custName: str):
        return self._call_wc("/newCustomer", {"xid": self.xid, "custName": custName})

    def deleteCustomer(self, custName: str):
        return self._call_wc("/deleteCustomer", {"xid": self.xid, "custName": custName})

    # ============================================================
    # 用户接口
    # ============================================================

    def queryFlight(self, flightNum: str):
        return self._call_wc("/queryFlight", {"xid": self.xid, "flightNum": flightNum})

    def queryFlightPrice(self, flightNum: str):
        return self._call_wc("/queryFlightPrice", {"xid": self.xid, "flightNum": flightNum})

    def queryRooms(self, location: str):
        return self._call_wc("/queryRooms", {"xid": self.xid, "location": location})

    def queryRoomsPrice(self, location: str):
        return self._call_wc("/queryRoomsPrice", {"xid": self.xid, "location": location})

    def queryCars(self, location: str):
        return self._call_wc("/queryCars", {"xid": self.xid, "location": location})

    def queryCarsPrice(self, location: str):
        return self._call_wc("/queryCarsPrice", {"xid": self.xid, "location": location})

    def queryCustomerBill(self, custName: str):
        return self._call_wc("/queryCustomerBill", {"xid": self.xid, "custName": custName})

    def reserveFlight(self, custName: str, flightNum: str):
        return self._call_wc("/reserveFlight", {"xid": self.xid, "custName": custName, "flightNum": flightNum})

    def reserveCar(self, custName: str, location: str):
        return self._call_wc("/reserveCar", {"xid": self.xid, "custName": custName, "location": location})

    def reserveRoom(self, custName: str, location: str):
        return self._call_wc("/reserveRoom", {"xid": self.xid, "custName": custName, "location": location})

    def reserveItinerary(self, custName: str, flightNumList: list[str], location: str, needCar: bool, needRoom: bool):
        return self._call_wc("/reserveItinerary", {"xid": self.xid, "custName": custName, "flightNumList": flightNumList, "location": location, "needCar": needCar, "needRoom": needRoom})

    # ============================================================
    # 测试接口
    # ============================================================

    def dieNow(self, who: str):
        """模拟宕机"""
        return self._call_wc("/dieNow", {"who": who})

    def reconnect(self):
        """重连"""
        return self._call_wc("/reconnect")

    def ping(self):
        """健康检查"""
        try:
            self._call_wc("/ping")
            return True
        except Exception:
            return False

    # ============================================================
    # 内部方法
    # ============================================================

    def _call_wc(self, endpoint: str, payload: dict | None = None):
        """统一封装 POST 调用。出现异常自动 abort。"""
        if self.xid is None and endpoint not in ("/start", "/dieNow", "/reconnect", "/ping"):
            raise Exception("[Client] xid not set. Did you forget to call start()?")
        try:
            res = requests.post(f"{WC_URL}{endpoint}", json=payload, timeout=TIMEOUT_CONNECT_S)
            if res.status_code == 200:
                return res.json()["data"] if "data" in res.json() else res.json()
            else:
                raise Exception(res.text)
        except Exception as e:
            if endpoint not in ("/start", "/dieNow", "/reconnect", "/ping"):
                self.abort()
            raise Exception(f"[Client] call {endpoint} failed: {e}")

