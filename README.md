# torque_ledger — 扭矩台修订班账库

纯 Python 标准库实现的修订化扭矩台班账：记录号登记 / 覆盖 / 删除，按修订与
台号做左闭右开区间账；支持旧纸单修订核对、跨台冲正后的新结算、崩溃恢复、
线程在线重叠与历史整理。无第三方依赖，Python 3.10+（开发环境 3.11）。

## 运行入口（`.pointwise-runtime.json`）

| 入口 | 命令 | 说明 |
| --- | --- | --- |
| `verify` | `python3 -B scripts/verify.py` | 发现并运行 `tests/` 下全部 29 个用例（语义/校验/MVCC/持久化/整理/并发/崩溃/30 万负载性能与体积），失败时退出码非零 |
| `demo` | `python3 -B scripts/demo.py` | 四个真实场景业务演示：旧单核对 vs 冲正新结算、在线重叠、SIGKILL 故障恢复、30 万固定负载计时 |

也可以直接跑标准 unittest：

```bash
python3 -B -m unittest discover -s tests -v
```

## API

```python
from torque_ledger import open_store

store = open_store("./ledger_dir")   # 目录不存在会自动创建

rev = store.apply(changes)          # 一批 <= 64 条；成功返回新修订号
store.current()                     # 最新修订；新库为 0

count, total, tmin, tmax = store.bill(revision, station, start, stop)

floor = store.compact()             # 回收旧历史，保留最近 8 个修订；返回最旧可查修订
store.close()
```

### 数据域

- 记录号 `rid`：从 0 起的 u32（`0..2^32-1`），整批不得重复。
- 台号 `station`：`0..1023`。
- 毫秒时间 `time`：u32（`0..2^32-1`）。
- 扭矩 `torque`：i32（`-2^31..2^31-1`，单位 N·m）。
- 修订号：新库从修订 `0`（空库）起；每次 `apply` 成功恰好增加 1。

### `apply(changes)` 的写法

规范写法是一批四元组（顺序即题目所列：记录号、台号、毫秒时间、扭矩）：

```python
store.apply([
    (0, 100, 3_600_000, 120),   # 登记/覆盖：rid=0，台100，t=1h，扭矩120
    (1, 101, 3_601_000, -5),
])
```

删去一条用记录号一元组（或等价标记）：

```python
store.apply([(7,),                        # 删除 rid=7
             {"record_id": 9, "op": "delete"},
             Change.delete(10)])
```

为兼容不同调用习惯，解析器同时接受：

- `(rid, station, time, torque)` 元组/列表（`torque=None` 表示删除）；
- `(rid,)`、`(rid, "delete")`、`("delete", rid)`、`("put", rid, st, t, q)`；
- dict，键别名包括 `record_id/id/rid/record_no`、
  `station/station_id/station_no`、`time/ts/timestamp/time_ms/millis`、
  `torque/value/tq/torque_nm`；删除可用 `op="delete"`、`deleted=True`、
  `remove=True`、`torque=None` 或仅给记录号；
- 带同名属性的对象 / dataclass / namedtuple，以及
  `torque_ledger.Change.put(...)` / `Change.delete(...)`；
- 直接传入单条 change（不必包列表）或生成器。

一批必须整体通过校验才落盘：超过 64 条、同批重复记录号、字段越界/类型错误、
删除不存在的记录，均抛 `ValueError`，**当前修订与生产数据不动**。

### `bill(revision, station, start, stop)`

只统计**指定修订、指定台号**中满足 `start <= time < stop`（左闭右开）的记录，
返回 `(条数, 扭矩和, 最小扭矩, 最大扭矩)`；无记录返回
`(0, 0, None, None)`。扭矩和为 Python 任意精度整数（内部前缀和用 i64 列，
单台 30 万负载下远不溢出）。

- `start > stop`（区间反向）或台号越界/参数类型错误 → `ValueError`；
- `start == stop` 合法，结果为空；
- 修订号不在当前可查窗口（未知或已被 `compact()` 回收）→ `KeyError`。

同一记录换台、改时、删除后，旧修订账单仍对应旧状态，新修订账单对应新状态
（MVCC：每个修订对应不可变的版本视图）。

### `compact()` 与保留窗口

`compact()` 把当前状态写成快照（修订 `floor = max(0, current-7)`），并重写
WAL 只保留其后至多 7 个批次帧。整理后**最近 8 个修订**
（`floor..current`，含当前修订）在本进程与重开后都可查，修订号不变；更早的
修订允许 `KeyError`。可多次整理，也可整理后继续 `apply` 再整理。

### 持久化与崩溃语义

目录内只有两个数据文件：

- `wal.log`：追加式批次帧。每帧含长度、修订号、≤64 条变更、CRC32；
  每次 `apply` 在帧完整写入并 `flush + fsync` 后才推进内存修订（答复点）。
- `snapshot.bin`：`compact()` 产生的全量状态快照（CRC 校验）。

打开时重放快照 + 完整帧；尾部撕裂/损坏帧被检测、忽略并截断。`compact()`
按“先原子替换快照、再原子替换 WAL”的顺序落盘，因此进程在任一步中止，重开
都只会看到完整批次，且所有已答复（fsync 完成）的修订必然找回。

### 并发

同一进程内 `apply` 与 `compact` 以锁串行化提交；`bill` 读取不可变的列存
索引/版本视图，可与写入、整理在线重叠（线程安全）。

## 性能与体积（本环境实测，见 `tests/test_scale.py`）

固定负载：300,000 条记录均匀分布于 1024 台，经 4688 个插入批次 + 8 个跨台
冲正批次生成 4696 个修订，`compact()` 保留最近 8 修订后：

- 整理后目录约 **4.0 MiB**（限 24 MiB）；
- 关闭重开后，`time.monotonic()` 包裹「打开库 + 1000 次串行区间账」：
  优化后本机实测约 **0.27–0.45 s**（多次运行与共享主机抖动下均远低于
  2.0 s 硬门槛，`tests/test_scale.py` 以 `assertLessEqual(elapsed, 2.0)` 固定）；
  区间覆盖整域、班/日宽窗与毫秒窄窗，1000 条结果与独立暴力参考逐笔一致。

查询路径：每台记录按 `(time, rid)` 排成 `array` 列，`bisect` 定位区间，
前缀和 O(1) 求条数外的扭矩和，min/max 扫描命中切片（均匀负载每台约 293 条）；
历史修订以「快照基索引 + ≤8 批增量 overlay」校正，长 WAL 下另建最近 8 修订的
内存基快照，保证不随历史长度退化。

## 目录结构

```
torque_ledger/        库实现（仅标准库）
  __init__.py        公开入口 open_store / TorqueLedger / Change
  changes.py          多形态 change 解析与域校验
  codec.py            WAL 帧与快照的二进制编解码 + CRC
  index.py            每台列存索引（bisect + 前缀和 + min/max）
  store.py            打开/恢复、apply、bill(MVCC)、compact、并发控制
tests/                unittest 核验（29 个用例）
  test_ledger.py      语义、校验、MVCC、持久化、整理、线程重叠、长 WAL
  test_crash.py       撕裂尾帧、compact  rename 中间崩溃、SIGKILL 子进程
  test_scale.py       30 万负载 / 2 秒 / 24 MiB 验收
scripts/
  verify.py           登记的本地核验入口
  demo.py             登记的业务演示入口
  crash_child.py      故障演示/测试用的可复跑中止子进程
.pointwise-runtime.json
```
