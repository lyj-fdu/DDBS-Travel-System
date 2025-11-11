pj/src/
├── StartServices.py          ← 一键启动全部服务的入口脚本
│
├── client/                   ← “系统访问层”（外部接口、用户交互）
│   └── Client.py             ← 封装对 WorkflowController 的 REST 调用
│
├── service/                  ← “业务逻辑层”（各分布式组件）
│   ├── ResourceManager.py    ← 资源管理器（RM）
│   ├── TransactionManager.py ← 事务管理器（TM）
│   └── WorkflowController.py ← 流程控制器（WC）
│
├── storage/                  ← “数据存储与并发层”
│   ├── Database.py           ← 表与行的逻辑定义
│   ├── LockManager.py        ← 锁管理器
│   └── Snapshot.py           ← 事务快照机制
│
└── tester/                   ← “测试与验证层”
    ├── ClientTester.py       ← 测试 Client（API 调用完整流程）
    ├── DatabaseTester.py     ← 测试数据库表操作
    ├── LockManagerTester.py  ← 测试并发锁逻辑
    ├── SnapshotTester.py     ← 测试快照事务机制
    └── SystemTester.py       ← 系统级集成测试



数据库中的关系表: 
* FLIGHTS(flightNum, price, numSeats, numAvail)
* HOTELS(location, price, numRooms, numAvail)
* CARS(location, price, numCars, numAvail)
* RESERVATIONS(custName, resvRecords(a list of (resvType, resvKey, price)))
   * 由于只有行级锁, 因此把(resvType, resvKey, price)存成一个list

一些假设: 
1. 只有一个航空公司, 一个航班(flightNum)上所有座位的价格相同
2. 每个地点(location)只有一个旅馆/租车行, 同一地点所有房间/车价格相同
3. 顾客不允许重复预订同一个(resvType, resvKey)资源组
