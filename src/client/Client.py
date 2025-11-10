"""
客户端 (Client)
* 封装 WorkflowController(WC) 所有 REST 接口
* 每个函数都对应 WC._define_routes() 中的一个路由（不遗漏）
* 自动管理事务生命周期：在异常时自动调用 abort()
"""

from __future__ import annotations
import requests
import logging
import os
from dotenv import load_dotenv

load_dotenv(override=True)

# ============================================================
# 环境变量配置
# ============================================================
WC_PORT = str(os.getenv("WC_PORT", "8001"))
WC_URL = f"http://localhost:{WC_PORT}"
TIMEOUT_CONNECT_S = float(os.getenv("TIMEOUT_CONNECT_S", "15.0"))


# ============================================================
# 客户端类定义
# ============================================================
class Client:
    """封装 WorkflowController 所有接口，自动异常回滚"""

    def __init__(self):
        self.xid: int | None = None

    # ===================================================
    # 事务接口
    # ===================================================
    def start(self):
        """启动事务"""
        try:
            res = requests.post(f"{WC_URL}/start", timeout=TIMEOUT_CONNECT_S)
            if res.status_code == 200:
                self.xid = res.json().get("data")
                logging.info(f"[Client] started xid={self.xid}")
            else:
                raise Exception(res.text)
        except Exception as e:
            self.xid = None
            raise Exception(f"[Client] start() failed: {e}")

    def commit(self):
        """提交事务"""
        if self.xid is None:
            raise Exception("[Client] commit() called before start()")
        try:
            res = requests.post(f"{WC_URL}/commit", json={"xid": self.xid}, timeout=TIMEOUT_CONNECT_S)
            if res.status_code == 200:
                logging.info(f"[Client] committed xid={self.xid}")
            else:
                raise Exception(res.text)
        except Exception as e:
            raise Exception(f"[Client] commit() failed: {e}")
        finally:
            self.xid = None

    def abort(self):
        """中止事务"""
        if self.xid is None:
            return
        try:
            res = requests.post(f"{WC_URL}/abort", json={"xid": self.xid}, timeout=TIMEOUT_CONNECT_S)
            if res.status_code == 200:
                logging.info(f"[Client] aborted xid={self.xid}")
            else:
                raise Exception(res.text)
        except Exception as e:
            raise Exception(f"[Client] abort() failed: {e}")
        finally:
            self.xid = None
        
    # ============================================================
    # 管理员接口
    # ============================================================
    def addFlight(self, flightNum: str, numSeats: int, price: int):
        return self._call("/addFlight", {"xid": self.xid, "flightNum": flightNum, "numSeats": numSeats, "price": price})

    def deleteFlight(self, flightNum: str):
        return self._call("/deleteFlight", {"xid": self.xid, "flightNum": flightNum})

    def addRooms(self, location: str, numRooms: int, price: int):
        return self._call("/addRooms", {"xid": self.xid, "location": location, "numRooms": numRooms, "price": price})

    def deleteRooms(self, location: str, numRooms: int):
        return self._call("/deleteRooms", {"xid": self.xid, "location": location, "numRooms": numRooms})

    def addCars(self, location: str, numCars: int, price: int):
        return self._call("/addCars", {"xid": self.xid, "location": location, "numCars": numCars, "price": price})

    def deleteCars(self, location: str, numCars: int):
        return self._call("/deleteCars", {"xid": self.xid, "location": location, "numCars": numCars})

    def newCustomer(self, custName: str):
        return self._call("/newCustomer", {"xid": self.xid, "custName": custName})

    def deleteCustomer(self, custName: str):
        return self._call("/deleteCustomer", {"xid": self.xid, "custName": custName})

    # ============================================================
    # 用户接口
    # ============================================================
    def queryFlight(self, flightNum: str):
        return self._call("/queryFlight", {"xid": self.xid, "flightNum": flightNum})

    def queryFlightPrice(self, flightNum: str):
        return self._call("/queryFlightPrice", {"xid": self.xid, "flightNum": flightNum})

    def queryRooms(self, location: str):
        return self._call("/queryRooms", {"xid": self.xid, "location": location})

    def queryRoomsPrice(self, location: str):
        return self._call("/queryRoomsPrice", {"xid": self.xid, "location": location})

    def queryCars(self, location: str):
        return self._call("/queryCars", {"xid": self.xid, "location": location})

    def queryCarsPrice(self, location: str):
        return self._call("/queryCarsPrice", {"xid": self.xid, "location": location})

    def queryCustomerBill(self, custName: str):
        return self._call("/queryCustomerBill", {"xid": self.xid, "custName": custName})

    def reserveFlight(self, custName: str, flightNum: str):
        return self._call("/reserveFlight", {"xid": self.xid, "custName": custName, "flightNum": flightNum})

    def reserveCar(self, custName: str, location: str):
        return self._call("/reserveCar", {"xid": self.xid, "custName": custName, "location": location})

    def reserveRoom(self, custName: str, location: str):
        return self._call("/reserveRoom", {"xid": self.xid, "custName": custName, "location": location})

    def reserveItinerary(self, custName: str, flightNumList: list[str], location: str, needCar: bool, needRoom: bool):
        return self._call("/reserveItinerary", {"xid": self.xid, "custName": custName, "flightNumList": flightNumList, "location": location, "needCar": needCar, "needRoom": needRoom})

    # ===================================================
    # 测试接口
    # ===================================================
    def reconnect(self):
        return self._call("/reconnect")

    def dieNow(self, who: str):
        """模拟宕机"""
        return self._call("/dieNow", {"who": who})

    def ping(self):
        """健康检查"""
        try:
            res = requests.post(f"{WC_URL}/ping", timeout=TIMEOUT_CONNECT_S)
            return res.status_code == 200
        except Exception:
            return False

    # ============================================================
    # 内部方法
    # ============================================================
    def _call(self, endpoint: str, payload: dict | None = None):
        """统一封装 POST 调用。出现异常自动 abort。"""
        if self.xid is None and endpoint not in ("/reconnect", "/dieNow", "/ping"):
            raise Exception("[Client] xid not set. Did you forget to call start()?")

        try:
            res = requests.post(f"{WC_URL}{endpoint}", json=payload, timeout=TIMEOUT_CONNECT_S)
            if res.status_code == 200:
                return res.json().get("data")
            else:
                raise Exception(res.text)
        except Exception as e:
            if endpoint not in ("/reconnect", "/dieNow", "/ping"):
                self.abort()
            raise Exception(f"[Client] call {endpoint} failed: {e}")

