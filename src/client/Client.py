from __future__ import annotations
import requests
import logging
import os
from dotenv import load_dotenv


load_dotenv(override=True)
TIMEOUT_CONNECT_S = float(os.getenv("TIMEOUT_CONNECT_S", "15.0"))
WC_PORT           = str(os.getenv("WC_PORT",             "8001"))
WC_URL = f"http://localhost:{WC_PORT}"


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
    def start(self) -> int:
        """
        Start a new transaction, and return its transaction id.

        Returns:
            int: A unique transaction ID > 0. Return <=0 if server is not accepting new transactions.
        """
        try:
            self.xid = self._call_wc("/start")
            logging.info(f"[Client] xid={self.xid} started")
            return self.xid
        except:
            return -1

    def commit(self) -> bool:
        """
        Commit transaction.

        Args:
            xid (int): id of transaction to be committed.

        Returns:
            bool: true on success, false on failure.
        """
        self._call_wc("/commit", {"xid": self.xid})
        logging.info(f"[Client] xid={self.xid} committed")
        return True

    def abort(self):
        """
        Abort transaction.

        Args:
            xid (int): id of transaction to be aborted.
        """
        if self.xid is None:
            return
        try:
            res = requests.post(f"{WC_URL}/abort", json={"xid": self.xid}, timeout=TIMEOUT_CONNECT_S)
            if res.status_code == 200:
                # logging.info(f"[Client] {WC_URL}{endpoint} -> {res.json()}")
                logging.info(f"[Client] xid={self.xid} aborted")
                self.xid = None
                return res.json()["data"] if "data" in res.json() else res.json()
            else:
                raise Exception(res.text)
        except Exception as e:
            raise Exception(f"[Client] call /abort failed: {e}")

    # ============================================================
    # 管理员接口
    # ============================================================

    def addFlight(self, flightNum: str, numSeats: int, price: int) -> bool:
        return self._call_wc("/addFlight", {"xid": self.xid, "flightNum": flightNum, "numSeats": numSeats, "price": price})

    def deleteFlight(self, flightNum: str) -> bool:
        return self._call_wc("/deleteFlight", {"xid": self.xid, "flightNum": flightNum})

    def addRooms(self, location: str, numRooms: int, price: int) -> bool:
        return self._call_wc("/addRooms", {"xid": self.xid, "location": location, "numRooms": numRooms, "price": price})

    def deleteRooms(self, location: str, numRooms: int) -> bool:
        return self._call_wc("/deleteRooms", {"xid": self.xid, "location": location, "numRooms": numRooms})

    def addCars(self, location: str, numCars: int, price: int) -> bool:
        return self._call_wc("/addCars", {"xid": self.xid, "location": location, "numCars": numCars, "price": price})

    def deleteCars(self, location: str, numCars: int) -> bool:
        return self._call_wc("/deleteCars", {"xid": self.xid, "location": location, "numCars": numCars})

    def newCustomer(self, custName: str) -> bool:
        return self._call_wc("/newCustomer", {"xid": self.xid, "custName": custName})

    def deleteCustomer(self, custName: str) -> bool:
        return self._call_wc("/deleteCustomer", {"xid": self.xid, "custName": custName})

    # ============================================================
    # 查询接口
    # ============================================================

    def queryFlight(self, flightNum: str) -> int:
        return self._call_wc("/queryFlight", {"xid": self.xid, "flightNum": flightNum})

    def queryFlightPrice(self, flightNum: str) -> int:
        return self._call_wc("/queryFlightPrice", {"xid": self.xid, "flightNum": flightNum})

    def queryRooms(self, location: str) -> int:
        return self._call_wc("/queryRooms", {"xid": self.xid, "location": location})

    def queryRoomsPrice(self, location: str) -> int:
        return self._call_wc("/queryRoomsPrice", {"xid": self.xid, "location": location})

    def queryCars(self, location: str) -> int:
        return self._call_wc("/queryCars", {"xid": self.xid, "location": location})

    def queryCarsPrice(self, location: str) -> int:
        return self._call_wc("/queryCarsPrice", {"xid": self.xid, "location": location})

    def queryCustomerBill(self, custName: str) -> int:
        return self._call_wc("/queryCustomerBill", {"xid": self.xid, "custName": custName})
    
    # ============================================================
    # 预定接口
    # ============================================================

    def reserveFlight(self, custName: str, flightNum: str) -> bool:
        return self._call_wc("/reserveFlight", {"xid": self.xid, "custName": custName, "flightNum": flightNum})

    def reserveCar(self, custName: str, location: str) -> bool:
        return self._call_wc("/reserveCar", {"xid": self.xid, "custName": custName, "location": location})

    def reserveRoom(self, custName: str, location: str) -> bool:
        return self._call_wc("/reserveRoom", {"xid": self.xid, "custName": custName, "location": location})

    def reserveItinerary(self, custName: str, flightNumList: list[str], location: str, needCar: bool, needRoom: bool) -> bool:
        return self._call_wc("/reserveItinerary", {"xid": self.xid, "custName": custName, "flightNumList": flightNumList, "location": location, "needCar": needCar, "needRoom": needRoom})

    # ============================================================
    # 测试接口
    # ============================================================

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
        if self.xid is None and endpoint not in ("/start", "/reconnect", "/ping"):
            raise Exception("[Client] xid not set. Did you forget to call start()?")
        try:
            res = requests.post(f"{WC_URL}{endpoint}", json=payload, timeout=TIMEOUT_CONNECT_S)
            if res.status_code == 200:
                logging.info(f"[Client] {WC_URL}{endpoint} -> {res.json()}")
                return res.json()["data"] if "data" in res.json() else res.json()
            else:
                raise Exception(res.text)
        except Exception as e:
            if endpoint not in ("/start", "/reconnect", "/ping"):
                self.abort()
            raise Exception(f"[Client] call {endpoint} failed: {e}")

