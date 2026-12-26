# TtlCache：TTL + LRU 缓存微实现说明（P3-06）

本模块是 `labs/ttl_cache.py` 中的自包含实现，只依赖标准库（`collections.OrderedDict`、`threading`、`typing`）与项目的 `app.clock`（`Clock` / `SystemClock`）。它采用**注入时钟 + 惰性过期**，不启动任何后台清理线程。

## 一、不变量（先写不变量，再写实现）

1. **容量上界**：任意时刻存活（未过期）项数满足 `len(cache) <= max_size`。
2. **过期不可见**：当 `now_ms >= expires_at_ms`（含**恰好等于**过期时刻）时，该项立即过期，对 `get` / `peek` / `in` / `len` / `keys` 一律不可见。
3. **访问提升**：成功 `get` 会把该键提升为最新最近使用（位于 `keys()` 末尾）；`peek`、`in`、`len`、`keys` 均不改变 LRU 顺序。
4. **覆盖写语义**：`set` 已存在键会覆盖其值和 TTL（以当前时刻重新计算 `now + ttl`）并移到最新端，不增加存活项数，也不会因此驱逐其他存活键。
5. **LRU 驱逐**：写入后若超出 `max_size`，永远先淘汰最久未使用的项（`keys()` 最前端、`OrderedDict` 最左端）；驱逐前先清理已过期项，避免过期项挤占存活项的名额。
6. **时钟与并发**：时间只来自注入的 `Clock`（`clock=None` 时使用 `SystemClock()`），代码内不直接读取系统时间、不开后台线程；内部共享状态的所有读写都由一把 `threading.RLock` 保护，保证单进程内线程安全。

## 二、接口与边界约定

| 接口 | 行为约定 |
| --- | --- |
| `TtlCache(max_size=100, default_ttl_ms=1000, clock=None)` | `max_size`、`default_ttl_ms` 必须是非 `bool` 的整数且 `>= 1`；类型不符（含 `bool`、`float`、`None`）抛 `TypeError`，整数 `< 1` 抛 `ValueError`。 |
| `set(key, value, ttl_ms=None) -> None` | 写入/覆盖键值，过期时间为 `now_ms() + ttl`；`ttl_ms=None` 用 `default_ttl_ms`，否则 `ttl_ms` 也必须为非 `bool` 整数且 `>= 1`。参数校验先于状态修改，非法写入不污染原数据。 |
| `get(key, default=None)` | 未过期则移到 LRU 最新端并返回值；未命中或已过期返回 `default`（顺手清理过期项）。 |
| `peek(key, default=None)` | 与 `get` 相同的过期判断，但**不移动 LRU 位置**，供只读探测和属性测试对照。 |
| `delete(key) -> bool` | **先清理过期项再判断**：清理后仍存在则删除并返回 `True`；不存在（或已过期被清理）返回 `False`。 |
| `clear() -> None` | 清空所有缓存项，保留容量、默认 TTL 与时钟配置。 |
| `len(cache) -> int` | 先清理过期项，再返回当前未过期项数。 |
| `key in cache -> bool` | 基于 `peek` 语义判断未过期键是否存在，不刷新 LRU；内部使用私有哨兵，因此值为 `None` 也能正确判断。 |
| `keys() -> list[str]` | 先清理过期项，返回按 LRU **从旧到新**排列的新列表（修改返回列表不影响缓存内部）。 |

键类型统一限定为 `str`；`set` / `get` / `peek` / `delete` / `in` 收到非 `str` 键一律抛 `TypeError`。

## 三、设计要点

- **为什么用 `OrderedDict`**：天然维护插入/访问顺序，左端是最久未使用项、右端是最新项。`get` 命中调用 `move_to_end(key)` 即 O(1) 完成提升；`set` 先 `pop(key, None)` 再写入末尾，既覆盖值与过期时间又统一处理“新插入”和“覆盖并提升”两种情况；容量驱逐用 `popitem(last=False)` 从左侧弹出，O(1) 完成。
- **过期时间存绝对毫秒**：每个元素保存 `(value, expires_at_ms)`，`expires_at_ms = now_ms + ttl`。读取时只需一次整数比较 `now_ms >= expires_at_ms` 即可判定过期，不依赖单调时钟换算或额外定时器。
- **惰性过期清理范围**：每次公开操作都在锁内取一次 `now_ms` 并清理当前已过期的项。这样 `len`、`keys`、`delete` 的语义直接干净，也保证 `set` 在驱逐前不会误删仍存活的键。
- **锁的选择（`RLock`）**：所有公开方法共用同一把可重入锁，把“读时钟—清理过期—读写 OrderedDict”作为一个原子操作；`__contains__` 复用 `peek` 时也不会死锁。临界区很短（仅内存操作），无线程间 I/O。
- **值域不设限制**：`value` 可以是任意对象（包括 `None`），`__contains__` 用模块私有 `_MISSING` 哨兵判断，不会把 `None` 值误判为不存在。

## 四、测试策略

测试位于隔离目录 `tests/test_ttl_cache.py`：

1. **确定性单元测试**：精确覆盖 `now_ms == expires_at_ms` 过期边界、`now_ms == expires_at_ms - 1` 存活边界、延长/缩短 TTL 的覆盖写、满容量覆盖写不误驱逐、LRU 提升与 `peek`/`in` 不提升、过期清理优先于容量驱逐、`delete` 返回值与过期删除语义、`max_size=1` 极端容量、值为 `None` 时的 `in` 判断、非法参数/非法键类型异常，以及多线程并发冒烟测试。
2. **差分属性式随机测试**：固定种子 `seeds = [1, 7, 42, 2026, 999]`，每个种子执行 **500 步**随机操作（`set`、`get`、`peek`、`delete`、`in`、`len`、`keys` 与时钟前进 `0~100ms`）。测试维护一个**独立的参考模型**（普通 `dict` 存 `(value, expires_at)` 记录 + 显式 `list` 维护 LRU 顺序，每次操作暴力扫描清理过期键），逐步对照缓存的 `get`/`peek`/`delete`/`in`/`len`/`keys` 返回值，并在每一步断言不变量（容量上界、无过期键可见、`len == len(keys())`、键无重复、LRU 顺序与参考模型一致、`peek` 探测后不改变顺序）。任何不符都会抛出携带 `seed` 和 `step` 的 `AssertionError`，便于直接重放。

## 五、隔离运行方式（PowerShell）

```powershell
$env:PYTHONPATH='E:\TraeArtifacts\l1-task-center\_tmp\parallel_work\p306;E:\TraeArtifacts\l1-task-center'
$env:TEMP='E:\TraeArtifacts\l1-task-center\_tmp\temp'
$env:TMP='E:\TraeArtifacts\l1-task-center\_tmp\temp'
$env:PYTHONIOENCODING='utf-8'
& 'E:\TraeArtifacts\l1-task-center\.venv\Scripts\python.exe' -m pytest `
  'E:\TraeArtifacts\l1-task-center\_tmp\parallel_work\p306\tests\test_ttl_cache.py' `
  --basetemp='E:\TraeArtifacts\l1-task-center\_tmp\parallel_work\p306\pytest_tmp' `
  -p no:cacheprovider
```
