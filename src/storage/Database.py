"""
数据库中的关系表：
* FLIGHTS(flightNum, price, numSeats, numAvail)
* HOTELS(location, price, numRooms, numAvail)
* CARS(location, price, numCars, numAvail)
* RESERVATIONS(custName, resvRecords(a list of (resvType, resvKey, price)))
   * 由于只有行级锁，因此把(resvType, resvKey, price)存成一个list。

一些假设：
1. 只有一个航空公司，一个航班上所有座位的价格相同
2. 每个地点只有一个旅馆/租车行，同一地点所有房间/车价格相同
"""

from __future__ import annotations
import copy
import json
import os
import threading
from pathlib import Path
from typing import Optional
from dotenv import load_dotenv


load_dotenv(override=True)
DB_DIR = os.getenv("DB_DIR", "data/database")


TABLE_ROW_MAPPING = {}
ROW_CLASS_MAPPING = {}
def register_table_row(cls):
    cls_name = str(cls.__name__)
    TABLE_ROW_MAPPING[f"{cls_name.upper()}S"] = cls_name
    ROW_CLASS_MAPPING[cls_name] = cls
    return cls


class Table:
    """数据库关系表。线程安全需要靠上层控制。物理删除（已确保所有的isdeleted=False）。不检查合法性。"""

    def __init__(self, name: str):
        if name not in TABLE_ROW_MAPPING:
            raise Exception(f"[Table] Invalid table={name}. Valid table names are: {list(TABLE_ROW_MAPPING.keys())}")
        self.name: str = name

        self._rows: dict[str, Row] = {} # 存储为 key:data
        self._data_path = Path(DB_DIR) / f"{name}.json"
        self._lock = threading.RLock() # 表级锁，用于批量修改和写入

        self.load()

    def __repr__(self) -> str:
        return f"<Table name={self.name}, size={len(self._rows)}>"

    # ============================================================
    # CURD
    # ============================================================

    def create(self, row: Row) -> bool:
        """插入新行，若主键存在则返回 False。"""
        key = row.getKey()
        if key in self._rows:
            return False
        self._rows[key] = row.clone()
        self._rows[key].validate()
        return True

    def update(self, row: Row) -> bool:
        """更新已有的行。"""
        key = row.getKey()
        if key not in self._rows:
            return False
        self._rows[key] = row.clone()
        self._rows[key].validate()
        return True

    def read(self, key: str) -> Optional[Row]:
        """根据主键查找一行。"""
        row = self._rows.get(key)
        return row.clone() if row else None

    def delete(self, key: str) -> bool:
        """物理删除指定主键的行。"""
        if key not in self._rows:
            return False
        del self._rows[key]
        return True

    def exists(self, key: str) -> bool:
        return (key in self._rows)
    
    # ============================================================
    # IO
    # ============================================================

    def lock(self) -> threading.RLock:
        """返回表级锁。"""
        return self._lock
    
    def to_dict(self) -> dict:
        """序列化为字典形式。"""
        return {
            "table": self.name,
            "rows": [r.to_dict() for r in self._rows.values()]
        }

    def save(self) -> None:
        """持久化到磁盘 JSON 文件。"""
        self._data_path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._data_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(self.to_dict(), ensure_ascii=False, indent=4), encoding="utf-8")
        os.replace(tmp, self._data_path)  # 原子替换

    def load(self) -> None:
        """从磁盘 JSON 文件加载表数据。"""
        self._rows.clear()
        if not self._data_path.exists():
            self._data_path.parent.mkdir(parents=True, exist_ok=True)
            self._data_path.write_text(json.dumps({"table": self.name, "rows": []}, ensure_ascii=False, indent=4), encoding="utf-8")
        data: dict = json.loads(self._data_path.read_text(encoding="utf-8"))
        rows = data.get("rows", [])
        for rdict in rows:
            row = Row.from_dict(rdict)
            self._rows[row.getKey()] = row


class Row:
    """数据库关系表中的一行。逻辑删除不在Table中使用，只在Snapshot中使用。"""

    def __init__(self):
        self._isdeleted: bool = False

    def isDeleted(self) -> bool:
        """是否被逻辑删除"""
        return self._isdeleted

    def delete(self) -> None:
        """标记逻辑删除"""
        self._isdeleted = True

    def validate(self) -> None:
        """标记物理存在"""
        self._isdeleted = False

    def clone(self) -> Row:
        """深拷贝自身"""
        return copy.deepcopy(self)

    def to_dict(self) -> dict:
        """序列化为 JSON 字典"""
        d = self.__dict__.copy()
        d["__class__"] = self.__class__.__name__
        return d
    
    @staticmethod
    def from_dict(d: dict) -> Row:
        d = d.copy()
        cls_name = d.pop("__class__", None)
        cls = ROW_CLASS_MAPPING.get(cls_name)
        if not cls:
            raise Exception(f"[Row] Invalid row={cls_name}. Valid row names are: {list(ROW_CLASS_MAPPING.keys())}")
        obj = cls.__new__(cls)
        obj.__dict__.update(d)
        return obj
    
    def getKey(self) -> str:
        """返回主键值（子类实现）"""
        raise NotImplementedError
    
    def __eq__(self, other: object) -> bool:
        return (isinstance(other, Row) and self.getKey() == other.getKey())

    def __hash__(self) -> int:
        return hash(self.getKey())
    
    def __repr__(self) -> str:
        return f"<Row={self.to_dict()}>"


@register_table_row
class Flight(Row):
    """FLIGHTS(flightNum, price, numSeats, numAvail)"""
    def __init__(self, flightNum: str, price: int, numSeats: int, numAvail: int | None = None):
        super().__init__()
        self.flightNum = flightNum
        self.price = price
        self.numSeats = numSeats
        self.numAvail = numAvail if numAvail is not None else numSeats

    def getKey(self) -> str:
        return str(self.flightNum)


@register_table_row
class Car(Row):
    """CARS(location, price, numCars, numAvail)"""
    def __init__(self, location: str, price: int, numCars: int, numAvail: int | None = None):
        super().__init__()
        self.location = location
        self.price = price
        self.numCars = numCars
        self.numAvail = numAvail if numAvail is not None else numCars

    def getKey(self) -> str:
        return str(self.location)


@register_table_row
class Hotel(Row):
    """HOTELS(location, price, numRooms, numAvail)"""
    def __init__(self, location: str, price: int, numRooms: int, numAvail: int | None = None):
        super().__init__()
        self.location = location
        self.price = price
        self.numRooms = numRooms
        self.numAvail = numAvail if numAvail is not None else numRooms

    def getKey(self) -> str:
        return str(self.location)


@register_table_row
class Reservation(Row):
    """RESERVATIONS(custName, resvRecords(a list of (resvType, resvKey, price)))"""
    class Type:
        """resvType取值"""
        FLIGHT   = "FLIGHT"
        HOTEL    = "HOTEL"
        CAR      = "CAR"

    def __init__(self, custName: str, resvRecords: list[tuple[str,str,int]] | None = None):
        super().__init__()
        self.custName = custName
        self.resvRecords = resvRecords or []

    def getKey(self) -> str:
        return str(self.custName)
    
    @staticmethod
    def getResvType(resvRecord: tuple[str,str,int]) -> str:
        return resvRecord[0]

    @staticmethod
    def getResvKey(resvRecord: tuple[str,str,int]) -> str:
        return resvRecord[1]
    
    @staticmethod
    def getPrice(resvRecord: tuple[str,str,int]) -> int:
        return resvRecord[2]

    def book(self, resvType: str, resvKey: str, price: int):
        self.resvRecords.append((resvType, resvKey, price))
