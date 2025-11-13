# 分布式旅游预定系统

> 开发者：林琰钧

本项目实现了一个基于Python与FastAPI的分布式旅游预订系统，具备完整的分布式事务处理功能。系统严格遵循ACID原则，通过两阶段提交(2PC)、严格两阶段锁协议(2PL)和预写日志(WAL)实现高一致性与可恢复性。模块化的架构设计、微服务式通信方式以及完善的自动化测试框架，具有良好的可复现性与扩展性。

![ClientUI](./docs/ClientUI.png)

# 主要贡献

1. **系统重构与语言迁移**：将原 Java 版本的分布式旅游订票系统完整重构为 Python 版本。使用 FastAPI 替代 Java RMI，实现基于微服务架构的进程间通信，更符合现代分布式数据库系统的设计理念。
2. **分层结构优化**：项目结构按 客户端(Client)、服务器(Server)、存储(Storage) 三层划分(原有版本文件混杂在单层结构中)，各层职责清晰，模块化程度高，便于维护与扩展。
    * 存储层实现数据库管理(Database)、锁管理器(LockManager)、事务快照(Snapshot)等模块。
    * 服务器层包含 WC、TM 与各 RM。
    * 客户端层提供系统启动控制(System)与用户交互(Client)逻辑。
3. **系统实现与验证**：完整实现项目要求的所有接口与事务逻辑，并通过 [CS223 Project 2](https://ics.uci.edu/~cs223/projects/projects2.html) 的 [官方测试集](https://ics.uci.edu/~cs223/projects/test2.zip) 的全部用例验证，确保系统在功能正确性。
4. **可视化前端构建**：新增基于 FastAPI 的 Web UI，提供可交互的系统操作界面。UI 支持事务管理（start/commit/abort）、调用全部 Client 接口、自动生成参数输入栏以及数据库状态可视化（表格化展示 JSON 数据），可直接用于调试、验证与演示整个分布式系统的行为，大幅提升系统的可用性与可观察性。

# 项目要求

数据库中的关系表: 
1. FLIGHTS(flightNum, price, numSeats, numAvail)：航班资源表。
2. HOTELS(location, price, numRooms, numAvail)：酒店资源表。
3. CARS(location, price, numCars, numAvail)：汽车资源表。
4. RESERVATIONS(custName, resvRecords)：客户预订表，其中 resvRecords 为一个列表，存储若干三元组 (resvType, resvKey, price)。由于系统仅支持行级锁(row-level locking)，resvRecords 被整体存储为列表结构以确保一致性。

操作假设: 
1. 系统仅包含一家航空公司，同一航班(flightNum)的所有座位价格相同。
2. 每个地点(location)仅对应一个酒店或汽车租赁点，同一地点的所有房间或车辆价格相同。

系统组成：
1. 资源管理器 (Resource Manager, RM)：负责数据的增删改查，封装底层数据访问逻辑，实现数据持久化。
2. 事务管理器 (Transaction Manager, TM)：负责事务调度与协调，确保分布式事务满足 ACID 特性。
3. 流程控制器 (Workflow Controller, WC)：作为客户端的统一接口，协调 TM 与各 RM 的交互，使底层数据与事务逻辑对客户端透明。

系统实现：
1. 无数据复制：每张关系表仅由一个站点负责管理。
2. 原子性 (Atomicity)：通过影子页(Shadow Paging)机制实现事务的原子提交。
3. 一致性 (Consistency)：采用集中式两阶段提交协议(Two-Phase Commit, 2PC)保证分布式事务一致性。
4. 隔离性 (Isolation)：通过严格两阶段锁协议(Strict 2PL)实现并发控制。
5. 持久性 (Durability)：通过预写日志(Write-Ahead Logging, WAL)机制确保系统宕机后的正确恢复。

更多细节参考：课程PPT、[CS223 Project 1](https://ics.uci.edu/~cs223/projects/projects1.html)、[CS223 Project 2](https://ics.uci.edu/~cs223/projects/projects2.html) 

# 项目结构

```bash
.
├── README.md                          项目说明与使用指南(本文件)
├── .env                               配置文件
├── data                               数据文件夹
│   ├── database                       数据库(存储最终的数据库文件)
│   │   ├── CARS.json                  汽车资源表数据
│   │   ├── FLIGHTS.json               航班资源表数据
│   │   ├── HOTELS.json                酒店资源表数据
│   │   └── RESERVATIONS.json          客户预订表数据
│   ├── runtime_logs                   运行期进程日志(按时间分目录)
│   │   ├── 2025.11.12_17.27.46        本次运行的日志归档
│   │   │   ├── RM_CARS.log            汽车RM服务日志
│   │   │   ├── RM_FLIGHTS.log         航班RM服务日志
│   │   │   ├── RM_HOTELS.log          酒店RM服务日志
│   │   │   ├── RM_RESERVATIONS.log    预订RM服务日志
│   │   │   ├── TM.log                 事务管理器日志
│   │   │   └── WC.log                 流程控制器日志
│   │   ├── ...                        历史运行批次
│   │   └── SystemTester.log           测试执行器综合日志
│   └── wal_logs                       预写日志(用于崩溃恢复)
│       ├── RM_CARS.json               汽车RM各事务的prepared快照
│       ├── RM_FLIGHTS.json            航班RM各事务的prepared快照
│       ├── RM_HOTELS.json             酒店RM各事务的prepared快照
│       ├── RM_RESERVATIONS.json       预订RM各事务的prepared快照
│       ├── TM.json                    TM各事务状态及其RM连接情况
│       └── WC.json                    WC的活跃事务记录
├── docs                               存储一些文档
│   └── ...                            包括项目分工说明、项目技术报告(同README.md)、项目要求PPT等文件
├── run                                脚本文件夹
│   ├── run_client_ui.sh               可视化客户端界面
│   ├── run_system_start.sh            启动全部服务(WC, TM, RMs)
│   └── run_system_tester.sh           系统测试
├── src                                源代码
│   ├── ClientUI.py                    可视化客户端界面
│   ├── SystemStart.py                 启动全部服务(WC, TM, RMs)
│   ├── SystemTester.py                系统测试
│   ├── client                         客户端层
│   │   ├── Client.py                  客户端封装：对WC的HTTP调用+异常自动abort
│   │   └── System.py                  系统控制器：启动/停止/健康检查/故障注入
│   ├── service                        服务器层
│   │   ├── ResourceManager.py         资源管理器RM
│   │   ├── TransactionManager.py      事务管理器TM
│   │   └── WorkflowController.py      流程控制器WC
│   └── storage                        存储层
│       ├── Database.py                轻量表/行抽象(Table/Row)，物理持久化
│       ├── LockManager.py             行级读写锁与死锁超时
│       └── Snapshot.py                事务快照(CoW缓冲)，提交/回滚逻辑
└── tests                              脚本化测试用例(被SystemTester逐个执行)
    └── ...                            失败/并发/崩溃恢复/死锁等覆盖
```

# 运行说明

操作系统：Ubuntu 22.04.5 LTS

1. 配置Python的conda环境：
   ```bash
   conda create -n ddbs2025 python=3.11 -y # 删除：conda env remove --name ddbs2025
   conda activate ddbs2025
   pip install requests fastapi uvicorn jinja2 dotenv
   ```
   * 之后每次运行前，先要激活conda环境
     ```bash
     conda activate ddbs2025
     ```
2. 在 `.env` 配置文件中将 `PJ_DIR` 修改为项目文件夹的绝对路径
3. 在命令行进入项目文件夹可以进行以下操作：
   * 系统启动与可视化客户端界面
     1. 启动全部服务(WC, TM, RMs)
        ```bash
        bash run/run_system_start.sh
        ```
        * 运行前不能有8001-8006的端口占用(或在 `.env` 配置文件中配置本机可用端口)
        * 按 `Ctrl+C` 即可终止
     2. 可视化客户端界面
        ```bash
        bash run/run_client_demo.sh
        ```
        * 运行前不能有8007的端口占用(或在 `.env` 配置文件中配置本机可用端口)
        * 按 `Ctrl+C` 即可终止
        * 必须在 `run_system_start.sh` 已运行的情况下才有效
        * 在 `http://127.0.0.1:8007` 访问客户端
   * 系统测试
     ```bash
     bash run/run_system_tester.sh
     ```
     * 必须独立运行，需停止 `run_system_start.sh` (避免端口占用冲突)


# 项目细节

## src

### storage

#### `Database.py`

> 实现基础的表(Table)与行(Row)结构。

类 `Table` 表示一张数据库关系表

* 每个 Table(表)存储相同类型的 Row(行)，且以 Row 为单位存储和操作数据
* 不检查 CURD 的业务合法性，使用物理删除(内部确保所有 Row 的逻辑删除位 `_isdeleted` 为 False)
* 不保证并发安全，需要外部控制(通过 lock 获取锁)

类 `Row` 表示数据库关系表中的一行(虚基类)

* 逻辑删除位 `_isdeleted` 不在 Table(表)中使用，只在 Snapshot(快照)中使用
* 其子类 `Flight`、`Hotel`、`Car` 和 `Reservation` 四个子类分别定义了航班、酒店、汽车和客户预订表的行结构。前三类以航班号或地点作为主键，并记录价格与可用数量；`Reservation` 以客户姓名为主键，用一个列表字段 `resvRecords` 存储预订的具体项目，每个项目由资源类型、资源键和价格三元组组成。

#### `LockManager.py`

> 实现线程安全的行级锁管理器(Lock Manager)。

类 `LockType` 定义两种锁类型

* `READ` 表示共享读锁，可被多个事务同时持有
* `WRITE` 表示排他写锁，仅允许单一事务占有

类 `LockManager` 用于在多事务并发环境下管理行级锁

* 共享读锁可被多个事务同时持有，写锁只能由一个事务持有
* 同一事务对同一资源重复加锁不会重复插入，支持从READ向WRITE的锁升级
* 冲突时自动进入等待队列，自旋等待直至锁可用或超时触发死锁异常

#### `Snapshot.py`

> 实现事务级快照(Snapshot)，提供写时复制(Copy-on-Write, CoW)与并发控制。

类 `Snapshot` 表示事务在某一张表(Table)上的快照视图

* 每个 Snapshot 维护一个事务(xid)在某表上的写时复制缓冲区，用于记录该事务的未提交修改
* 通过锁管理器(LockManager)的读写锁控制并发访问，保证事务的原子性与隔离性
* 对外提供 `create()`、`update()`、`read()`、`delete()` 等操作，这些操作均基于逻辑删除机制(行被标记为删除但仍保留在缓冲区)
* `commit()` 时将缓冲区的修改写回底层表(Table)，对逻辑删除的行执行物理删除；`abort()` 时丢弃缓冲区并释放所有锁
* 支持快照的序列化与反序列化(`to_dict()`、`from_dict()`)，以便与日志系统或恢复机制协同工作

### service

#### `ResourceManager.py`

> 实现资源管理器(Resource Manager, RM)，每个 RM 管理一个 Table 上的所有操作。

类 `ResourceManager` 负责协调单表的数据操作与事务管理

* **接口**
  * 向流程控制器(Workflow Controller, WC)提供 CURD 接口，不检查业务合法性，由 WC 保证逻辑正确性
  * 向事务管理器(Transaction Manager, TM)提供 `prepare()`、`commit()`、`abort()` 等接口，参与两阶段提交(2PC)
  * 提供系统调试接口 `setDieTime()`，用于模拟宕机异常并测试系统容错能力
* **ACID**
  * 原子性(A)与隔离性(I)：通过快照(Snapshot)机制实现，每个事务维护独立的写时复制缓冲区；
  * 持久性(D)：通过预写日志(WAL)确保事务在准备阶段记录日志，可在系统重启后恢复；
  * 一致性(C)：由事务管理器(TM)集中协调。
* **异常**
  * 死锁异常：由快照模块触发，当行级锁竞争超时
  * 宕机异常：由 `setDieTime()` 触发，在指定阶段主动终止进程
  * 其他检查异常：通过 `raise` 抛出以通知调用方

#### `TransactionManager.py`

> 实现事务管理器(Transaction Manager, TM)，集中协调分布式系统中的两阶段提交(2PC)。

类 `TransactionManager` 作为全局协调者负责管理所有事务的生命周期

* **接口**
  * 向资源管理器(Resource Manager, RM)提供 `enlist()` 接口，用于在事务执行初期注册参与节点
  * 向流程控制器(Workflow Controller, WC)提供 `start()`、`commit()`、`abort()` 接口，控制事务的创建与两阶段提交
  * 提供调试接口 `setDieTime()`，在指定阶段模拟宕机异常，用于测试系统的容错恢复能力
* **ACID**
  * 一致性(C)：通过集中式两阶段提交协议(2PC)实现。第一阶段发送`prepare`请求收集投票，第二阶段执行全局`commit`或`abort`；
  * 持久性(D)：通过WAL日志机制实现，所有事务状态变更立即记录至磁盘；
  * 原子性(A)与隔离性(I)由各RM局部维护。
* **异常**
  * 宕机异常：由 `setDieTime()` 控制，在关键节点主动终止进程
  * 其他检查异常：通过 `raise` 抛出，通知调用方事务失败或无法注册

#### `WorkflowController.py`

> 实现流程控制器(Workflow Controller, WC)，协调事务流程并封装业务逻辑。

类 `WorkflowController` 作为系统的前端控制层

* **接口**
  * 向用户提供事务接口 `start()`、`commit()`、`abort()`，并管理活跃事务集合
  * 提供航班、酒店、汽车、客户等的 CURD 业务接口，对输入参数和业务逻辑进行合法性检查
  * 支持系统调试与恢复，通过日志文件记录活跃事务状态
* **职责**
  * 封装资源管理器(Resource Manager, RM)与事务管理器(Transaction Manager, TM)的调用逻辑
  * 对外暴露 REST API，允许客户端通过 FastAPI 访问分布式事务服务
  * 在调用 RM 前执行业务约束检查，例如防止重复预订、禁止删除存在预订的航班或房间不足等情况
* **异常**
  * 宕机异常：可通过 `setDieTime()` 触发模拟宕机，用于系统可靠性测试
  * 其他检查异常：在输入非法或调用失败时抛出并返回 HTTP 异常响应

### client

#### `Client.py`

> 实现客户端(Client)，封装流程控制器(Workflow Controller, WC)接口并自动管理事务生命周期。

类 `Client` 作为系统的前端调用入口

* 封装了所有流程控制器(WC)暴露的 REST 接口，统一提供事务、管理、查询和预订等方法
* 在用户侧自动管理事务生命周期：`start()` 创建新事务，`commit()` 提交事务，发生异常时自动调用 `abort()` 回滚
* 事务操作失败会触发异常抛出，并在必要时进行自动恢复，保证客户端与服务器状态一致

#### `System.py`

> 实现分布式系统控制器(System)，用于统一管理各个服务组件的启动、终止与健康检查。

类 `System` 负责协调整个分布式事务系统的运行环境

* 统一管理流程控制器(Workflow Controller, WC)、事务管理器(Transaction Manager, TM)及四个资源管理器(Resource Manager, RM_FLIGHTS / RM_HOTELS / RM_CARS / RM_RESERVATIONS)的启动与停止
* 提供便捷的生命周期控制：`start()` 与 `stop()` 可单独操作组件，`startAll()` 与 `stopAll()` 一键启动或终止全系统，`waitAllAlive()` 负责检测所有服务是否启动成功
* 支持宕机测试与容错模拟
  * `setDieTime()`：设置指定服务在特定阶段触发延迟宕机，用于测试 2PC 过程的恢复能力
  * `dieNow()`：立即终止指定组件或全部组件
* 采用上下文管理协议(`__enter__` / `__exit__`)，可通过 `with System() as sys:` 自动启动与关闭所有服务
下面是与你前面说明风格保持一致、简洁紧凑的 **UI.html 简易说明**（适合作为文档一段）：

#### `UI.html`

> 实现分布式旅游预订系统的浏览器可视化界面(Web UI)。

该页面通过 HTML + JavaScript 构建，为客户端提供可交互的 Web 操作环境。界面由三部分组成：左上角的事务控制区提供 `start()`、`commit()`、`abort()` 按钮并实时显示当前事务编号；左下角的客户端接口区通过下拉框选择任意 `Client` 方法，自动生成所需参数输入框，并在运行后将返回结果格式化展示；右侧的数据库查看区可直接读取服务器端 JSON 存储文件，并以表格形式展示当前数据库内容，便于调试与验证一致性。

页面内部使用 `fetch()` 调用 FastAPI 后端的 `/start`、`/commit`、`/abort` 与 `/api/{method}` 接口，实现对所有客户端功能的可视化封装，并支持自动填入示例参数与结果换行显示，以提升可用性和操作效率。

### `SystemStart.py`

> 实现系统启动脚本(System Starter)，用于一键启动分布式事务系统的全部组件。

作为系统的统一启动入口，主要功能是自动加载环境变量、初始化日志配置，并通过 `System` 类统一启动并监控所有子服务。启动后：

* 调用 `system.startAll()` 启动所有核心组件，包括事务管理器(TM)、流程控制器(WC)以及四个资源管理器(RM_FLIGHTS、RM_HOTELS、RM_CARS、RM_RESERVATIONS)；
* 调用 `system.waitAllAlive()` 等待各服务启动完成并通过健康检查；
* 启动后进入主循环，使系统保持持续运行，监听用户中断信号(如 Ctrl+C)；
* 当检测到退出信号时执行 `system.stopAll()`，安全地终止所有进程并释放资源。

### `ClientUI.py`

> 实现基于 Web 的可视化客户端界面(Client Web UI)，支持事务控制、资源操作与数据库查看。

为分布式旅游预订系统提供了一个轻量级 Web 前端，使用 FastAPI 与 Jinja2 渲染 HTML 页面。其主要作用是将命令行方式的 `Client` 调用封装为网页操作，使用户能以图形界面进行事务管理与资源操作。核心功能如下：

* 加载 `UI.html` 页面，为用户提供按钮式的事务控制界面，包括 `start()`、`commit()` 与 `abort()`，可实时显示当前事务编号 `xid`；
* 将所有 `Client` 方法（如 `addFlight()`、`reserveItinerary()`、`queryRoomsPrice()` 等）映射为 `/api/{method}` 路由，通过动态参数输入框实现资源增删、查询与预订操作；
* 维护一个全局共享的 `Client` 实例，使所有页面请求共享事务上下文；
* 集成数据库查看功能，读取 `data/database/*.json` 中的真实存储内容，以表格形式呈现各表的当前数据状态，方便调试与验证系统一致性；
* 提供轻量的 Web 服务入口（基于 Uvicorn），仅需访问浏览器即可进行完整的分布式事务操作，从而显著提升系统的可用性与可视化程度。

### `SystemTester.py`

> 实现自动化系统测试器(System Tester)，用于脚本化验证分布式事务系统的功能与容错性。

类 `SystemTester` 提供了一套完整的多线程脚本执行框架，用于模拟多个客户端并发访问整个分布式系统，验证在各种复杂场景下系统的正确性与稳定性。

核心功能说明如下：

* **自动化测试执行**
  * 通过 `run(script_file)` 读取测试脚本文件，自动启动系统、解析测试指令并逐行执行；
  * 每个线程代表一个独立的客户端执行流程(`Client`)，支持多线程并发、同步执行与延迟测试；
  * 在任意线程返回失败或超时(`TIMEOUT_TEST_S`)时，测试会立即中止并记录错误日志。
* **系统管理与隔离性保障**
  * 每次运行前自动清理数据库目录(`DB_DIR`)与WAL日志目录(`WAL_LOGS_DIR`)，确保测试环境隔离；
  * 使用上下文管理器(`with System() as sys:`)自动启动并关闭所有分布式组件(TM、WC、RMs)；
  * 通过 `System` 模拟宕机(`dieNow` / `setDieTime`)与恢复(`reconnect`)行为，测试系统在2PC中的恢复能力。
* **日志与结果验证**
  * 全程记录测试日志到 `data/runtime_logs/SystemTester.log`；
  * 若任一线程出错、异常或返回值不匹配，立即输出 ❌ 错误提示并停止测试；
  * 成功执行的脚本返回 `[PASS]`，失败返回 `[FAIL]`。

## tests

使用 [CS223 Project 2](https://ics.uci.edu/~cs223/projects/projects2.html) 的 [官方测试集](https://ics.uci.edu/~cs223/projects/test2.zip) 验证系统的正确性

### 语法规则

每个测试文件由若干条命令行组成，前几行定义线程数，后续为每个线程的具体操作指令。

| **命令**                    | **含义与说明**                           | **示例**                                                               |
| ------------------------- | ----------------------------------- | -------------------------------------------------------------------- |
| `<tid>`                   | 线程编号(Thread ID)，标识并发线程，从1开始。        | `1 call start`                                                       |
| `call <method> [args...]` | 调用指定方法(Client 或 System 接口)，参数按顺序传入。 | `1 call addFlight xid "347" 100 310`                                 |
| `return [value]`          | 期望正常返回值，可为空或指定具体值。                  | `1 return true`                                                      |
| `except [ExceptionType]`  | 期望出现异常，可为空或指定具体值。                    | `1 except transaction.TransactionAbortedException`                   |
| `launch <service>`        | 启动指定服务(TM、WC、RMFlights等)。           | `1 launch TM`                                                        |
| `dieNow <service>`        | 立即宕机指定服务。                           | `1 call dieNow "RMFlights"`                                          |
| `die<Target><When>`       | 延迟宕机命令，如在提交前或准备后宕机。                 | `1 call dieRMBeforeCommit`                                           |
| `reconnect`               | 等待所有组件恢复上线。                         | `1 call reconnect`                                                   |
| `sleep <ms>`              | 暂停指定毫秒，用于同步等待。                      | `1 call sleep 1000`                                                  |
| `exit`                    | 当前线程结束执行。                           | `1 exit`                                                             |
| `xid`                     | 当前事务编号，由客户端自动注入。                    | `1 call commit xid`                                                  |
| `(a,b,c)`                 | 参数列表，用于多航班/多资源预订。                   | `1 call reserveItinerary xid "John" (347,3471) "Stanford" true true` |
| `"string"`                | 字符串参数，使用双引号包裹。                      | `"John"`                                                             |
| `true / false`            | 布尔参数，用于逻辑开关。                        | `1 call reserveItinerary xid "John" (347) "SFO" true false`          |

### 测试内容

* **Badd**：测试基本的资源添加功能，验证在单事务中向四个资源管理器添加航班、酒店、汽车与客户数据的基本可用性。
* **Baddabt**：测试事务启动后主动调用 `abort` 的回滚逻辑，确保在中途终止时系统不会提交任何修改。
* **Baddabtrd**：测试多事务场景下的提交与回滚组合，验证前一事务提交后数据可读、后一事务回滚后数据不被破坏。
* **Baddcmt**：测试标准的事务提交流程，确保提交后的数据正确持久化。
* **Baddcmtrd**：测试提交后的读操作，验证已提交事务的数据能被后续事务正常读取。
* **Baddcmtrsv**：测试提交后执行资源预订操作，验证资源减少及账单更新是否正确。
* **Bstabt**：测试事务在仅启动后立即 `abort` 的情形，确保系统能正确释放事务资源。
* **Bstart**：测试最小事务生命周期，仅调用 `start` 后退出，验证 TM 正常分配事务号。
* **Bstcmt**：测试空事务提交流程，确保 TM 能处理无操作的事务提交请求。
* **FdieAll**：测试所有组件同时宕机与恢复的场景，验证系统重启后数据的持久性(WAL恢复机制)。
* **FdienpRM**：测试某个RM在提交过程中宕机再恢复，验证2PC协议下的重连一致性与重放提交。
* **FdieRM**：测试RM在执行阶段宕机导致事务中止的情况，验证TM能检测异常并强制回滚。
* **FdieRMAfterEnlist**：测试RM在登记(Enlist)后立即宕机的恢复流程，确保事务在RM异常时被中止。
* **FdieRMAfterPrepare**：测试RM在prepare阶段宕机后恢复，验证TM在重启后能安全回滚未完成事务。
* **FdieRMBeforeCommit**：测试RM在commit前宕机后恢复，验证系统能在恢复后继续完成提交。
* **FdieRMBeforePrepare**：测试RM在prepare前宕机的处理，确保TM检测异常并正确中止事务。
* **FdieTM**：测试TM宕机后恢复的日志重放机制，确保系统能正确恢复未完成事务。
* **FdieTMAfterCommit**：测试TM在提交后立即宕机，验证WAL日志确保事务最终一致性。
* **FdieTMBeforeCommit**：测试TM在提交前宕机，确保未达提交阶段的事务被回滚。
* **FdieWC**：测试流程控制器(WC)宕机的影响，验证客户端在重启后可重新连接并继续事务操作。
* **Funlock**：测试锁机制下的并发一致性与死锁释放，验证TM宕机后锁能正确解封。
* **Lconc**：测试两个事务并发执行不同资源操作时的隔离性，确保读写不冲突且结果一致。
* **Ldeadlock**：测试典型死锁场景，验证锁管理器能检测并中止其中一个事务防止系统挂起。
* **Liti1**：测试多航班行程预订的并发读写一致性，验证在提交后资源更新正确。
* **Liti2**：测试并发访问相同地点房源时的隔离性，确保事务间读写互不干扰。
* **Liti3**：测试多线程并行预订后账单计算一致性，验证客户账单与资源状态匹配。
* **Saddcmtdelcmt**：测试资源添加后再删除并提交，验证删除操作影响的正确性。
* **Saddrd**：测试资源添加后的读取功能，验证插入数据能即时被查询。
* **Sbadxid**：测试非法事务号(xid)的异常处理，验证系统能拒绝无效事务。
* **Sbill**：测试完整的客户预订与账单流程，验证账单金额计算的正确性。
* **Sitiabt**：测试行程预订事务的中止逻辑，确保回滚后资源数量保持原状。
* **Siticmt**：测试行程预订事务的提交路径，验证航班、房间、车辆的可用数和账单更新正确。
* **Sitifail**：测试复合行程中部分资源不足的失败情况，验证事务整体回滚与部分提交处理逻辑。



