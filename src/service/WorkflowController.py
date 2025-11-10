"""
流程控制器 (Workflow Controller, WC)
* 分布式旅游预订系统的业务逻辑前端
* 启动后连接 TM 与各 RM
* 维护活动事务集合 xids，并在崩溃恢复时从日志中加载
"""

from __future__ import annotations
import os
import json
import time
import requests
import uvicorn
import threading
import logging
from pathlib import Path
from fastapi import FastAPI, HTTPException, Body
from pydantic import BaseModel
from dotenv import load_dotenv


from storage.Database import Flight, Hotel, Car, Reservation


load_dotenv(override=True)
WAL_LOGS_DIR         = str(os.getenv("WAL_LOGS_DIR",         "data/wal_logs"))
TM_PORT              = str(os.getenv("TM_PORT",              "8002"))
RM_FLIGHTS_PORT      = str(os.getenv("RM_FLIGHTS_PORT",      "8003"))
RM_HOTELS_PORT       = str(os.getenv("RM_HOTELS_PORT",       "8004"))
RM_CARS_PORT         = str(os.getenv("RM_CARS_PORT",         "8005"))
RM_RESERVATIONS_PORT = str(os.getenv("RM_RESERVATIONS_PORT", "8006"))
TM_URL =            f"http://localhost:{TM_PORT}"
RM_URLS = {
    "FLIGHTS":      f"http://localhost:{RM_FLIGHTS_PORT}",
    "HOTELS":       f"http://localhost:{RM_HOTELS_PORT}",
    "CARS":         f"http://localhost:{RM_CARS_PORT}",
    "RESERVATIONS": f"http://localhost:{RM_RESERVATIONS_PORT}",
}
TIMEOUT_SLEEP_S = float(os.getenv("TIMEOUT_SLEEP_S", "1.0"))
TIMEOUT_CONNECT_S = float(os.getenv("TIMEOUT_CONNECT_S", "15.0"))


class WorkflowController:
    """线程安全的流程控制器"""

    def __init__(self):
        # 事务管理
        self._xids: list[int] = list() # 目前活跃的事务
        self._log_file = Path(WAL_LOGS_DIR) / "WC.json"
        self._lock = threading.RLock() # 保护_xids和_log_file

        # FastAPI
        self._app = FastAPI(title="WorkflowController")
        self._define_routes()

        # 启动恢复
        logging.info(f"[WC] recovering ...")
        self._recover()
        logging.info(f"[WC] recovered")

        # 连接所有 RM/TM
        logging.info(f"[WC] connecting to TM and RMs ...")
        self.reconnect()
        logging.info(f"[WC] connected to TM and RMs")

    # ===================================================
    # 启动
    # ===================================================
    def run(self, port: int):
        logging.info(f"[WC] starting on port {port} ...")
        uvicorn.run(self._app, host="127.0.0.1", port=port)

    # ===================================================
    # 事务接口
    # ===================================================
    def start(self) -> int:
        """
        Start a new transaction, and return its transaction id.
        
        @return A unique transaction ID > 0.  Raise if error.
        """
        xid = self._call_tm("/start")
        with self._lock:
            self._xids.append(xid)
            self._write_log(self._xids)
        return xid

    def commit(self, xid: int) -> None:
        """
        Commit transaction.
        
        @param xid id of transaction to be committed.
        """
        with self._lock:
            if xid not in self._xids:
                raise Exception(f"Invalid xid={xid}")
        self._call_tm("/commit", json={"xid": xid})
        with self._lock:
            self._xids.remove(xid)
            self._write_log(self._xids)

    def abort(self, xid: int) -> None:
        """
        Abort transaction.
        
        @param xid id of transaction to be aborted.
        """
        with self._lock:
            if xid not in self._xids:
                raise Exception(f"Invalid xid={xid}")
        self._call_tm("/abort", json={"xid": xid})
        with self._lock:
            self._xids.remove(xid)
            self._write_log(self._xids)

    # ==============================================
    # 管理员接口
    # ==============================================
    def addFlight(self, xid: int, flightNum: str, numSeats: int, price: int) -> None:
        """
        Add seats to a flight.  In general this will be used to create
        a new flight, but it should be possible to add seats to an
        existing flight.  Adding to an existing flight should overwrite
        the current price of the available seats.

        @param xid id of transaction.
        @param flightNum flight number, cannot be null.
        @param numSeats number of seats to be added to the flight.(>=0)
        @param price price of each seat. If price < 0, don't overwrite the current price; leave price at 0 if price<0 for very first add for this flight.
        
        raise on failure. (flightNum==null; numSeats<0...)
        """
        if not flightNum or numSeats < 0:
            raise Exception(f"addFlight invalid arguments. Expected (flightNum not null, numSeats >= 0), got (flightNum={flightNum}, numSeats={numSeats})")
        row_dict = self._call_rm("FLIGHTS", "/read", json={"xid": xid, "key": flightNum})
        if row_dict is None:
            self._call_rm("FLIGHTS", "/create", json={
                "xid": xid, "row_dict": Flight(flightNum, max(price, 0), numSeats).to_dict()})
        else:
            updatedPrice = int(row_dict["price"]) if price < 0 else price
            updatedSeats = int(row_dict["numSeats"]) + numSeats
            updatedAvail = int(row_dict["numAvail"]) + numSeats
            self._call_rm("FLIGHTS", "/update", json={
                "xid": xid, "row_dict": Flight(flightNum, updatedPrice, updatedSeats, updatedAvail).to_dict()})

    def deleteFlight(self, xid: int, flightNum: str) -> None:
        """
        Delete an entire flight.
        Should fail if a customer has a reservation on this flight.

        @param xid id of transaction.
        @param flightNum flight number, cannot be null.
        
        raise on failure. (flight doesn't exist;has reservations...)
        """
        if not flightNum:
            raise Exception(f"deleteFlight invalid arguments. Expected (flightNum not null), got (flightNum={flightNum})")
        row_dict = self._call_rm("FLIGHTS", "/read", json={"xid": xid, "key": flightNum})
        if row_dict is None:
            raise Exception(f"deleteFlight failed. flightNum={flightNum} not exists")
        numSeats = int(row_dict["numSeats"])
        numAvail = int(row_dict["numAvail"])
        if numSeats != numAvail:
            raise Exception(f"deleteFlight failed. already have reservations (numSeats={numSeats}, numAvail={numAvail})")
        self._call_rm("FLIGHTS", "/delete", json={"xid": xid, "key": flightNum})

    def addRooms(self, xid: int, location: str, numRooms: int, price: int) -> None:
        """
        Add rooms to a location.
        This should look a lot like addFlight, only keyed on a location
        instead of a flight number.

        raise on failure. (location==null; numRooms<0...)
        """
        if not location or numRooms < 0:
            raise Exception(f"addRooms invalid arguments. Expected (location not null, numRooms >= 0), got (location={location}, numRooms={numRooms})")
        row_dict = self._call_rm("HOTELS", "/read", json={"xid": xid, "key": location})
        if row_dict is None:
            self._call_rm("HOTELS", "/create", json={
                "xid": xid, "row_dict": Hotel(location, max(price, 0), numRooms).to_dict()})
        else:
            updatedPrice = int(row_dict["price"]) if price < 0 else price
            updatedRooms = int(row_dict["numRooms"]) + numRooms
            updatedAvail = int(row_dict["numAvail"]) + numRooms
            self._call_rm("HOTELS", "/update", json={
                "xid": xid, "row_dict": Hotel(location, updatedPrice, updatedRooms, updatedAvail).to_dict()})

    def deleteRooms(self, xid: int, location: str, numRooms: int) -> None:
        """
        Delete rooms from a location.
        This subtracts from both the toal and the available room count
        (rooms not allocated to a customer).  It should fail if it
        would make the count of available rooms negative.

        raise on failure. (location doesn't exist; numRooms<0; not enough available rooms...)
        """
        if not location or numRooms < 0:
            raise Exception(f"deleteRooms invalid arguments. Expected (location not null), got (location={location})")
        row_dict = self._call_rm("HOTELS", "/read", json={"xid": xid, "key": location})
        if row_dict is None:
            raise Exception(f"deleteRooms failed. location={location} not exists")
        if int(row_dict["numAvail"]) < numRooms:
            raise Exception(f"deleteRooms failed. not enough available rooms (numAvail={int(row_dict['numAvail'])} < numDelete={numRooms})")
        updatedRooms = int(row_dict["numRooms"]) - numRooms
        updatedAvail = int(row_dict["numAvail"]) - numRooms
        self._call_rm("HOTELS", "/update", json={
            "xid": xid, "row_dict": Hotel(location, int(row_dict["price"]), updatedRooms, updatedAvail).to_dict()})

    def addCars(self, xid: int, location: str, numCars: int, price: int) -> None:
        """
        Add cars to a location.
        Cars have the same semantics as hotels (see addRooms).
        """
        if not location or numCars < 0:
            raise Exception(f"addCars invalid arguments. Expected (location not null, numCars >= 0), got (location={location}, numCars={numCars})")
        row_dict = self._call_rm("CARS", "/read", json={"xid": xid, "key": location})
        if row_dict is None:
            self._call_rm("CARS", "/create", json={
                "xid": xid, "row_dict": Car(location, max(price, 0), numCars).to_dict()})
        else:
            updatedPrice = int(row_dict["price"]) if price < 0 else price
            updatedCars = int(row_dict["numCars"]) + numCars
            updatedAvail = int(row_dict["numAvail"]) + numCars
            self._call_rm("CARS", "/update", json={
                "xid": xid, "row_dict": Car(location, updatedPrice, updatedCars, updatedAvail).to_dict()})

    def deleteCars(self, xid: int, location: str, numCars: int) -> None:
        """
        Delete cars from a location.
        Cars have the same semantics as hotels.
        """
        if not location or numCars < 0:
            raise Exception(f"deleteCars invalid arguments. Expected (location not null), got (location={location})")
        row_dict = self._call_rm("CARS", "/read", json={"xid": xid, "key": location})
        if row_dict is None:
            raise Exception(f"deleteCars failed. location={location} not exists")
        if int(row_dict["numAvail"]) < numCars:
            raise Exception(f"deleteCars failed. not enough available cars (numAvail={int(row_dict['numAvail'])} < numDelete={numCars})")
        updatedCars = int(row_dict["numCars"]) - numCars
        updatedAvail = int(row_dict["numAvail"]) - numCars
        self._call_rm("CARS", "/update", json={
            "xid": xid, "row_dict": Car(location, int(row_dict["price"]), updatedCars, updatedAvail).to_dict()})
    
    def newCustomer(self, xid: int, custName: str) -> None:
        """
        Add a new customer to database.  Should return if
        customer already exists.

        @param xid id of transaction.
        @param custName name of customer.
        """
        if not custName:
            raise Exception(f"newCustomer invalid arguments. Expected (custName not null), got (custName={custName})")
        row_dict = self._call_rm("RESERVATIONS", "/read", json={"xid": xid, "key": custName})
        if row_dict is not None:
            return
        self._call_rm("RESERVATIONS", "/create", json={
            "xid": xid, "row_dict": Reservation(custName).to_dict()})
        
    def deleteCustomer(self, xid: int, custName: str) -> None:
        """
        Delete this customer and un-reserve associated reservations.

        @param xid id of transaction.
        @param custName name of customer.
        
        raise on failure. (custName==null or doesn't exist...)
        """
        if not custName:
            raise Exception(f"deleteCustomer invalid arguments. Expected (custName not null), got (custName={custName})")
        row_dict = self._call_rm("RESERVATIONS", "/read", json={"xid": xid, "key": custName})
        if row_dict is None:
            raise Exception(f"deleteCustomer failed. custName={custName} not exists")
        self._call_rm("RESERVATIONS", "/delete", json={"xid": xid, "key": custName})
        for resvRecord in row_dict["resvRecords"]:
            resvType = Reservation.getResvType(resvRecord)
            resvKey = Reservation.getResvKey(resvRecord)
            if resvType == Reservation.Type.FLIGHT:
                row_dict = self._call_rm("FLIGHTS", "/read", json={"xid": xid, "key": resvKey})
                row_dict["numAvail"] += 1
                self._call_rm("FLIGHTS", "/update", json={"xid": xid, "row_dict": row_dict})
            elif resvType == Reservation.Type.HOTEL:
                row_dict = self._call_rm("HOTELS", "/read", json={"xid": xid, "key": resvKey})
                row_dict["numAvail"] += 1
                self._call_rm("HOTELS", "/update", json={"xid": xid, "row_dict": row_dict})
            elif resvType == Reservation.Type.CAR:
                row_dict = self._call_rm("CARS", "/read", json={"xid": xid, "key": resvKey})
                row_dict["numAvail"] += 1
                self._call_rm("CARS", "/update", json={"xid": xid, "row_dict": row_dict})
            else:
                raise Exception(f"deleteCustomer failed. resvType={resvType} not supports")
    
    # ==============================================
    # 用户接口
    # ==============================================
    def queryFlight(self, xid: int, flightNum: str) -> int | None:
        """
        Return the number of empty seats on a flight.

        @param xid id of transaction.
        @param flightNum flight number.

        @return # empty seats on the flight. (None if flightNum==null or doesn't exist)
        """
        if not flightNum:
            return None
        row_dict = self._call_rm("FLIGHTS", "/read", json={"xid": xid, "key": flightNum})
        return None if row_dict is None else int(row_dict["numAvail"])

    def queryFlightPrice(self, xid: int, flightNum: str) -> int | None:
        """Return the price of a seat on this flight. Return None if flightNum==null or doesn't exist."""
        if not flightNum:
            return None
        row_dict = self._call_rm("FLIGHTS", "/read", json={"xid": xid, "key": flightNum})
        return None if row_dict is None else int(row_dict["price"])

    def queryRooms(self, xid: int, location: str) -> int | None:
        """Return the number of rooms available at a location."""
        if not location:
            return None
        row_dict = self._call_rm("HOTELS", "/read", json={"xid": xid, "key": location})
        return None if row_dict is None else int(row_dict["numAvail"])

    def queryRoomsPrice(self, xid: int, location: str) -> int | None:
        """Return the price of rooms at this location."""
        if not location:
            return None
        row_dict = self._call_rm("HOTELS", "/read", json={"xid": xid, "key": location})
        return None if row_dict is None else int(row_dict["price"])

    def queryCars(self, xid: int, location: str) -> int | None:
        """Return the number of cars available at a location."""
        if not location:
            return None
        row_dict = self._call_rm("CARS", "/read", json={"xid": xid, "key": location})
        return None if row_dict is None else int(row_dict["numAvail"])

    def queryCarsPrice(self, xid: int, location: str) -> int | None:
        """Return the price of rental cars at this location."""
        if not location:
            return None
        row_dict = self._call_rm("CARS", "/read", json={"xid": xid, "key": location})
        return None if row_dict is None else int(row_dict["price"])

    def queryCustomerBill(self, xid: int, custName: str) -> int | None:
        """
        Return the total price of all reservations held for a customer.
        Return None if custName==null or doesn't exist.
        """
        if not custName:
            return None
        row_dict = self._call_rm("RESERVATIONS", "/read", json={"xid": xid, "key": custName})
        if row_dict is None:
            return None
        total = sum(Reservation.getPrice(resvRecord) for resvRecord in row_dict["resvRecords"])
        return total
    
    def reserveFlight(self, xid: int, custName: str, flightNum: str) -> None:
        """
        Reserve a flight on behalf of this customer.

        @param xid id of transaction.
        @param custName name of customer.
        @param flightNum flight number.

        raise on failure. (cust or flight doesn't exist; no seats left...)
        """
        if not custName or not flightNum:
            raise Exception(f"reserveFlight invalid arguments. Expected (custName not null, flightNum not null), got (custName={custName}, flightNum={flightNum})")
        flight = self._call_rm("FLIGHTS", "/read", json={"xid": xid, "key": flightNum})
        reservation = self._call_rm("RESERVATIONS", "/read", json={"xid": xid, "key": custName})
        if reservation is None:
            raise Exception(f"reserveFlight failed. custName={custName} not exists")
        if flight is None:
            raise Exception(f"reserveFlight failed. flightNum={flightNum} not exists")
        if int(flight["numAvail"]) <= 0:
            raise Exception(f"reserveFlight failed. no seats left (numAvail={flight['numAvail']})")
        flight["numAvail"] -= 1
        self._call_rm("FLIGHTS", "/update", json={"xid": xid, "row_dict": flight})
        updatedReservation = Reservation(reservation["custName"], reservation["resvRecords"])
        updatedReservation.book(Reservation.Type.FLIGHT, flightNum, int(flight["price"]))
        self._call_rm("RESERVATIONS", "/update", json={
            "xid": xid, "row_dict": updatedReservation.to_dict()})

    def reserveCar(self, xid: int, custName: str, location: str) -> None:
        """Reserve a car for this customer at the specified location."""
        if not custName or not location:
            raise Exception(f"reserveCar invalid arguments. Expected (custName not null, location not null), got (custName={custName}, location={location})")
        car = self._call_rm("CARS", "/read", json={"xid": xid, "key": location})
        reservation = self._call_rm("RESERVATIONS", "/read", json={"xid": xid, "key": custName})
        if reservation is None:
            raise Exception(f"reserveCar failed. custName={custName} not exists")
        if car is None:
            raise Exception(f"reserveCar failed. flightNum={location} not exists")
        if int(car["numAvail"]) <= 0:
            raise Exception(f"reserveCar failed. no seats left (numAvail={car['numAvail']})")
        car["numAvail"] -= 1
        self._call_rm("CARS", "/update", json={"xid": xid, "row_dict": car})
        updatedReservation = Reservation(reservation["custName"], reservation["resvRecords"])
        updatedReservation.book(Reservation.Type.CAR, location, int(car["price"]))
        self._call_rm("RESERVATIONS", "/update", json={
            "xid": xid, "row_dict": updatedReservation.to_dict()})

    def reserveRoom(self, xid: int, custName: str, location: str) -> None:
        """Reserve a room for this customer at the specified location."""
        if not custName or not location:
            raise Exception(f"reserveRoom invalid arguments. Expected (custName not null, location not null), got (custName={custName}, location={location})")
        hotel = self._call_rm("HOTELS", "/read", json={"xid": xid, "key": location})
        reservation = self._call_rm("RESERVATIONS", "/read", json={"xid": xid, "key": custName})
        if reservation is None:
            raise Exception(f"reserveRoom failed. custName={custName} not exists")
        if hotel is None:
            raise Exception(f"reserveRoom failed. flightNum={location} not exists")
        if int(hotel["numAvail"]) <= 0:
            raise Exception(f"reserveRoom failed. no seats left (numAvail={hotel['numAvail']})")
        hotel["numAvail"] -= 1
        self._call_rm("HOTELS", "/update", json={"xid": xid, "row_dict": hotel})
        updatedReservation = Reservation(reservation["custName"], reservation["resvRecords"])
        updatedReservation.book(Reservation.Type.HOTEL, location, int(hotel["price"]))
        self._call_rm("RESERVATIONS", "/update", json={
            "xid": xid, "row_dict": updatedReservation.to_dict()})

    def reserveItinerary(self, xid: int, custName: str, flightNumList: list[str], location: str, needCar: bool, needRoom: bool) -> None:
        """
        Reserve an entire itinerary on behalf of this customer.

        @param xid id of transaction.
        @param custName name of customer.
        @param flightNumList list of String flight numbers.
        @param location location of car & hotel, if needed.
        @param needCar whether itinerary includes a car reservation.
        @param needRoom whether itinerary includes a hotel reservation.

        raise on failure. (Any needed flights/car/room doesn't exist or not available...)
        """
        for flightNum in flightNumList:
            self.reserveFlight(xid, custName, flightNum)
        if needCar:
            self.reserveCar(xid, custName, location)
        if needRoom:
            self.reserveRoom(xid, custName, location)

    # ===================================================
    # 测试接口
    # ===================================================
    def reconnect(self):
        """
        This method is used for testing and is not part of a transaction.

        the WC should reconnect to all other components.
        """
        while not self._reconnect():
            time.sleep(TIMEOUT_SLEEP_S)

    def dieNow(self, who: str):
        """
        This method is used for testing and is not part of a transaction.

        Kill the component immediately.  
        Used to simulate a system failure such as a power outage.
        
        @param who which component to kill; must be "TM", "FLIGHTS", "HOTELS", "CARS", "RESERVATIONS", "WC", or "ALL" (which kills all 6 in that order).
        """
        who = who.upper()
        if who in ("ALL", "TM"):
            try:
                requests.post(f"{TM_URL}/dieNow", timeout=TIMEOUT_CONNECT_S)
            except: # 已经宕机
                pass
        for name, rm_url in RM_URLS.items():
            if who in ("ALL", name):
                try:
                    requests.post(f"{rm_url}/dieNow", timeout=TIMEOUT_CONNECT_S)
                except: # 已经宕机
                    pass
        if who in ("ALL", "WC"):
            logging.info(f"[WC] shutdown")
            os._exit(1)

    # ===================================================
    # 内部方法
    # ===================================================
    def _load_log(self) -> list:
        """无锁读取持久化日志。"""
        if not self._log_file.exists():
            self._log_file.parent.mkdir(parents=True, exist_ok=True)
            self._log_file.write_text("[]", encoding="utf-8")
        return json.loads(self._log_file.read_text(encoding="utf-8"))

    def _write_log(self, log: list[int]) -> None:
        """无锁写入持久化日志。"""
        self._log_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._log_file.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(log, ensure_ascii=False, indent=4), encoding="utf-8")
        os.replace(tmp, self._log_file)

    def _call_tm(self, path: str, **kwargs):
        url = f"{TM_URL}{path}"
        res = requests.post(url, **kwargs, timeout=TIMEOUT_CONNECT_S)
        if res.status_code == 200:
            return res.json()["data"] if "data" in res.json() else res.json()
        else:
            raise Exception(f"TM call failed: {res.text}")

    def _call_rm(self, table: str, path: str, **kwargs):
        url = f"{RM_URLS[table]}{path}"
        res = requests.post(url, **kwargs, timeout=TIMEOUT_CONNECT_S)
        if res.status_code == 200:
            return res.json()["data"] if "data" in res.json() else res.json()
        else:
            raise Exception(f"RM_{table} call failed: {res.text}")
    
    def _reconnect(self) -> bool:
        """尝试重连。"""
        try:
            tm_ok = requests.post(f"{TM_URL}/ping", timeout=TIMEOUT_SLEEP_S).status_code == 200
            rm_ok = all(requests.post(f"{url}/ping", timeout=TIMEOUT_SLEEP_S).status_code == 200 for url in RM_URLS.values())
            return tm_ok and rm_ok
        except Exception:
            return False
    
    def _response(self, func, **kwargs):
        """捕获异常并返回结果"""
        try:
            return {"success": True, "data": func(**kwargs)}
        except Exception as e:
            raise HTTPException(status_code=400, detail=f"[WC] Error: {e}") # 会返回{"detail": ...}

    def _define_routes(self):
        app = self._app

        @app.post("/start")
        def _start():
            return self._response(self.start)

        @app.post("/commit")
        def _commit(body: XidBody = Body(...)):
            return self._response(self.commit, **body.model_dump())

        @app.post("/abort")
        def _abort(body: XidBody = Body(...)):
            return self._response(self.abort, **body.model_dump())

        @app.post("/addFlight")
        def _addFlight(body: AddFlightBody = Body(...)):
            return self._response(self.addFlight, **body.model_dump())

        @app.post("/deleteFlight")
        def _deleteFlight(body: DeleteFlightBody = Body(...)):
            return self._response(self.deleteFlight, **body.model_dump())

        @app.post("/addRooms")
        def _addRooms(body: AddRoomsBody = Body(...)):
            return self._response(self.addRooms, **body.model_dump())

        @app.post("/deleteRooms")
        def _deleteRooms(body: DeleteRoomsBody = Body(...)):
            return self._response(self.deleteRooms, **body.model_dump())

        @app.post("/addCars")
        def _addCars(body: AddCarsBody = Body(...)):
            return self._response(self.addCars, **body.model_dump())

        @app.post("/deleteCars")
        def _deleteCars(body: DeleteCarsBody = Body(...)):
            return self._response(self.deleteCars, **body.model_dump())

        @app.post("/newCustomer")
        def _newCustomer(body: NewCustomerBody = Body(...)):
            return self._response(self.newCustomer, **body.model_dump())

        @app.post("/deleteCustomer")
        def _deleteCustomer(body: DeleteCustomerBody = Body(...)):
            return self._response(self.deleteCustomer, **body.model_dump())

        @app.post("/queryFlight")
        def _queryFlight(body: QueryFlightBody = Body(...)):
            return self._response(self.queryFlight, **body.model_dump())

        @app.post("/queryFlightPrice")
        def _queryFlightPrice(body: QueryFlightBody = Body(...)):
            return self._response(self.queryFlightPrice, **body.model_dump())

        @app.post("/queryRooms")
        def _queryRooms(body: QueryLocationBody = Body(...)):
            return self._response(self.queryRooms, **body.model_dump())

        @app.post("/queryRoomsPrice")
        def _queryRoomsPrice(body: QueryLocationBody = Body(...)):
            return self._response(self.queryRoomsPrice, **body.model_dump())

        @app.post("/queryCars")
        def _queryCars(body: QueryLocationBody = Body(...)):
            return self._response(self.queryCars, **body.model_dump())

        @app.post("/queryCarsPrice")
        def _queryCarsPrice(body: QueryLocationBody = Body(...)):
            return self._response(self.queryCarsPrice, **body.model_dump())

        @app.post("/queryCustomerBill")
        def _queryCustomerBill(body: QueryCustomerBody = Body(...)):
            return self._response(self.queryCustomerBill, **body.model_dump())

        @app.post("/reserveFlight")
        def _reserveFlight(body: ReserveFlightBody = Body(...)):
            return self._response(self.reserveFlight, **body.model_dump())

        @app.post("/reserveCar")
        def _reserveCar(body: ReserveLocationBody = Body(...)):
            return self._response(self.reserveCar, **body.model_dump())

        @app.post("/reserveRoom")
        def _reserveRoom(body: ReserveLocationBody = Body(...)):
            return self._response(self.reserveRoom, **body.model_dump())

        @app.post("/reserveItinerary")
        def _reserveItinerary(body: ReserveItineraryBody = Body(...)):
            return self._response(self.reserveItinerary, **body.model_dump())

        @app.post("/reconnect")
        def _reconnect():
            return self._response(self.reconnect)

        @app.post("/dieNow")
        def _dieNow(body: WhoBody = Body(...)):
            return self._response(self.dieNow, **body.model_dump())

        @app.post("/ping")
        def _ping():
            return {"success": True}

    def _recover(self):
        """从日志恢复活跃事务"""
        self._xids = self._load_log()


# ===================================================
# 请求体模型
# ===================================================
class XidBody(BaseModel):
    xid: int

class WhoBody(BaseModel):
    who: str

class AddFlightBody(BaseModel):
    xid: int
    flightNum: str
    numSeats: int
    price: int

class DeleteFlightBody(BaseModel):
    xid: int
    flightNum: str

class AddRoomsBody(BaseModel):
    xid: int
    location: str
    numRooms: int
    price: int

class DeleteRoomsBody(BaseModel):
    xid: int
    location: str
    numRooms: int

class AddCarsBody(BaseModel):
    xid: int
    location: str
    numCars: int
    price: int

class DeleteCarsBody(BaseModel):
    xid: int
    location: str
    numCars: int

class NewCustomerBody(BaseModel):
    xid: int
    custName: str

class DeleteCustomerBody(BaseModel):
    xid: int
    custName: str

class QueryFlightBody(BaseModel):
    xid: int
    flightNum: str

class QueryLocationBody(BaseModel):
    xid: int
    location: str

class QueryCustomerBody(BaseModel):
    xid: int
    custName: str

class ReserveFlightBody(BaseModel):
    xid: int
    custName: str
    flightNum: str

class ReserveLocationBody(BaseModel):
    xid: int
    custName: str
    location: str

class ReserveItineraryBody(BaseModel):
    xid: int
    custName: str
    flightNumList: list[str]
    location: str
    needCar: bool
    needRoom: bool


# ===================================================
# 启动入口
# ===================================================
if __name__ == "__main__":
    import sys
    if len(sys.argv) < 2:
        print("Usage: python WorkflowController.py <PORT>")
        sys.exit(1)

    port = int(sys.argv[1])
    wc = WorkflowController()
    wc.run(port)
