from __future__ import annotations
import copy
import json
import os
import threading
from pathlib import Path
from dotenv import load_dotenv


load_dotenv(override=True)
DB_DIR = os.getenv("DB_DIR", "data/database")


class Table:
    """
    数据库关系表
    * 每个Table(表)存储相同类型的Row(行), 且以Row为单位存储和操作数据
    * 不检查CURD的业务合法性, 使用物理删除(内部确保所有Row的逻辑删除位_isdeleted为False)
    * 不保证并发安全, 需要外部控制(通过lock获取锁)
    """
    def __init__(self, name: str):
        if name not in TABLE_ROW_MAPPING:
            raise Exception(f"[Table] Invalid table={name}. Valid table names are: {list(TABLE_ROW_MAPPING.keys())}")
        self.name: str = name

        self._rows: dict[str, Row] = {} # key -> Row
        self._db_file: Path = Path(DB_DIR) / f"{name}.json"
        self._lock: threading.RLock = threading.RLock() # 保护_db_file的锁

        self.load()

    # ============================================================
    # CURD
    # ============================================================

    def create(self, row: Row):
        """插入新行, 若主键存在则raise"""
        key = row.getKey()
        if self.exists(key):
            raise Exception(f"[Table] create failed: key={key} already in table={self.name}")
        self._rows[key] = row.clone()
        self._rows[key].validate()

    def update(self, row: Row):
        """更新已有的行, 若主键不存在则raise"""
        key = row.getKey()
        if not self.exists(key):
            raise Exception(f"[Table] update failed: key={key} not in table={self.name}")
        self._rows[key] = row.clone()
        self._rows[key].validate()

    def read(self, key: str) -> Row | None:
        """根据主键查找一行, 若主键不存在则返回None"""
        row = self._rows.get(key)
        return row.clone() if row else None

    def delete(self, key: str):
        """物理删除指定主键的行, 若主键不存在则raise"""
        if not self.exists(key):
            raise Exception(f"[Table] delete failed: key={key} not in table={self.name}")
        del self._rows[key]
        return True

    def exists(self, key: str) -> bool:
        """判断主键是否存在"""
        return (key in self._rows)
    
    # ============================================================
    # IO
    # ============================================================

    @property
    def lock(self) -> threading.RLock:
        """返回表级锁"""
        return self._lock
    
    def to_dict(self) -> dict:
        """序列化"""
        return {
            "table": self.name,
            "rows": [r.to_dict() for r in self._rows.values()]
        }

    def save(self):
        """写数据库"""
        self._db_file.parent.mkdir(parents=True, exist_ok=True)
        tmp = self._db_file.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(self.to_dict(), ensure_ascii=False, indent=2), encoding="utf-8")
        os.replace(tmp, self._db_file)  # 原子替换

    def load(self):
        """读数据库"""
        self._rows.clear()
        if not self._db_file.exists():
            self.save()
        data: dict = json.loads(self._db_file.read_text(encoding="utf-8"))
        rows = data.get("rows", [])
        for rdict in rows:
            row = Row.from_dict(rdict)
            self._rows[row.getKey()] = row


class Row:
    """
    数据库关系表中的一行(虚基类)
    * 逻辑删除位_isdeleted不在Table(表)中使用, 只在Snapshot(快照)中使用
    """
    def __init__(self):
        self._isdeleted: bool = False
    
    # ============================================================
    # 主键
    # ============================================================

    def getKey(self) -> str:
        """获取主键"""
        raise NotImplementedError
    
    def __eq__(self, other: object) -> bool:
        """根据类型和主键判断两个Row是否相同"""
        return (
            isinstance(other, Row)
            and self.__class__ is other.__class__
            and self.getKey() == other.getKey()
        )

    # ============================================================
    # 逻辑删除
    # ============================================================

    def isDeleted(self) -> bool:
        """是否被逻辑删除"""
        return self._isdeleted

    def delete(self):
        """标记逻辑删除"""
        self._isdeleted = True

    def validate(self):
        """标记物理存在"""
        self._isdeleted = False
    
    # ============================================================
    # IO
    # ============================================================

    def clone(self) -> Row:
        """深拷贝自身"""
        return copy.deepcopy(self)

    def to_dict(self) -> dict:
        """序列化"""
        d = self.__dict__.copy()
        d["__class__"] = self.__class__.__name__
        return d
    
    @staticmethod
    def from_dict(d: dict) -> Row:
        """反序列化"""
        d = d.copy()
        name = d.pop("__class__", None)
        cls = ROW_CLASS_MAPPING.get(name)
        if cls is None:
            raise Exception(f"[Row] Invalid row={name}. Valid row names are: {list(ROW_CLASS_MAPPING.keys())}")
        row = cls.__new__(cls)
        row.__dict__.update(d)
        return row


TABLE_ROW_MAPPING = {}
ROW_CLASS_MAPPING = {}
def register_table_row(cls):
    row_name = str(cls.__name__)
    TABLE_ROW_MAPPING[f"{row_name.upper()}S"] = row_name
    ROW_CLASS_MAPPING[row_name] = cls
    return cls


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
        """获取主键"""
        return str(self.flightNum)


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
        """获取主键"""
        return str(self.location)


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
        """获取主键"""
        return str(self.location)


@register_table_row
class Reservation(Row):
    """
    RESERVATIONS(custName, resvRecords(a list of (resvType, resvKey, price)))
    * 由于只有行级锁, 因此把(resvType, resvKey, price)存成一个list
    """
    class Type:
        """资源类型resvType取值"""
        FLIGHT   = "FLIGHT"
        HOTEL    = "HOTEL"
        CAR      = "CAR"

    def __init__(self, custName: str, resvRecords: list[tuple[str,str,int]] | None = None):
        super().__init__()
        self.custName = custName
        self.resvRecords = resvRecords or []

    def getKey(self) -> str:
        """获取主键"""
        return str(self.custName)
    
    @staticmethod
    def getResvType(resvRecord: tuple[str,str,int]) -> str:
        """获取resvRecord中的resvType"""
        return resvRecord[0]

    @staticmethod
    def getResvKey(resvRecord: tuple[str,str,int]) -> str:
        """获取resvRecord中的resvKey"""
        return resvRecord[1]
    
    @staticmethod
    def getPrice(resvRecord: tuple[str,str,int]) -> int:
        """获取resvRecord中的resvPrice"""
        return resvRecord[2]

    def book(self, resvType: str, resvKey: str, price: int):
        """进行一次预定"""
        self.resvRecords.append((resvType, resvKey, price))
