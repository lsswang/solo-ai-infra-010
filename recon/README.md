# recon — 广播演练处理站通道对账程序

压测日志重放的请求/响应离线合并对账。原生 C 扩展负责匹配，纯 Python
标量实现作为独立基线逐笔对账；同一回执可反复查回该批匹配结果。

## 构建（本机）

```sh
cd recon
python3 setup.py build_ext --inplace     # 生成 recon_native.*.so
python3 test_recon.py                    # 14 个语义 + 随机差分测试
python3 bench.py                         # 20 万对 / 64 通道基准
```

仅需 CPython 3 头文件与 C 编译器，无第三方依赖。

## 数据模型与语义契约

- 请求：`(单号 req_id, 通道 channel, 整数时戳 ts, 登记次序 reg)`
- 响应：`(响应号 resp_id, 通道 channel, 时戳 ts, 登记次序 reg)`
- 输入按批（窗口）以**列视图**交付：`(ids, channels, tss, regs)` 四列等长
  整数序列；批内可乱序，允许空窗，各批跨度可不同。

匹配规则（`recon_scalar.py` 与 `recon_native.c` 严格一致）：

1. 本批请求先入池，再处理本批响应；池跨批保留，因此相邻窗口交界的
   请求仍可参与后一窗口。
2. 批内新响应按 `(ts, reg, 输入序号)` 排序后逐条处理。
3. 响应 `(ch, t)` 可关联同通道、未用过、`t-5 <= req_ts <= t` 的请求
   （间隔恰好 5 仍可关联，超过 5 保留未匹配）。候选取 `req_ts` 最大者，
   时戳相同取登记次序最小者。一个请求只被消费一次。
4. 返回逐条对应原响应号：每批 `results(receipt)` 按交付顺序给出
   `(resp_id, req_id|None, status, reason|None)`，
   `status ∈ {matched, unmatched, duplicate, conflict}`。

重送与确认：

- `submit(reqs, resps, confirm=True)` 默认确认；确认后的配对被冻结。
- 已确认的响应号再次交来：内容一致 → `duplicate`，原确认配对原样查回；
  内容冲突 → `conflict`，保留原确认配对并在 `reason` 给出冲突原因。
- 响应号仅存在于未确认批次时属修订：释放原占用请求并按新内容重算，
  即修订只影响尚未确认的输出；`confirm(receipt)` 可事后冻结。
- 请求按单号去重： identical 重送忽略；冲突重送保留原登记并计入
  `req_conflicts(receipt)`。

## API

```python
import recon_native
eng = recon_native.Engine()
r = eng.submit((req_ids, req_chs, req_tss, req_regs),
               (resp_ids, resp_chs, resp_tss, resp_regs), confirm=True)
rows = eng.results(r)          # 同一回执可反复查回本次匹配
eng.confirm(r)                 # 冻结未确认批
eng.req_conflicts(r); eng.stats()
```

`recon_scalar.ScalarEngine` 提供完全相同的接口（独立纯 Python 标量实现）。

## 实现要点

- 每通道一个开地址哈希表 `ts -> 按 (reg, req_id) 排序的向量`，一次匹配
  至多探测 6 个桶，插入/删除均摊 O(1)。
- 已确认响应存紧凑表（40 B/槽，模运算探测、0.7 装载、1.5 倍增长）；
  释放所需的完整信息仅在响应处于未确认状态时保留。
- 计时包含列封送（Python int → C）、批内重排、匹配与全量结果读取。

## 基准协议与实测（200,000 对、64 通道、40 窗 + 交错回放窗 + 3 窗合法重送）

数据混合相同时间簇、±5/±6 精确边界、密集重复热点、必未匹配段与交错
回放。单 CPU（sched_setaffinity），预热后原生测 7 次、标量测 3 次；
两类首次输入：连续窗（consecutive）与跨步窗（strided，行按 w::40 切片）。

实测（本机 aarch64，CPython 3.11）：

| 指标 | consecutive | strided |
|---|---|---|
| 原生中位耗时 | ~80 ms | ~99 ms |
| 标量中位耗时 | ~700–770 ms | ~860–940 ms |
| 加速比（同输出） | **8.7–9.6×** | **8.4–9.0×** |
| 额外峰值 RSS | ~60 MiB | ~65 MiB |
| 实测速率 | ~5.3–5.8 M 记录/s | ~4.1–4.5 M 记录/s |
| 逐笔差异 / 去重后账务差异 | 0 / 0 | 0 / 0 |
| 尾时延 p99（单次 submit） | ~8 ms | ~9 ms |

门槛：两类首次输入中位加速比 ≥ 6×（达成），进程额外峰值 RSS ≤ 80 MiB
（达成）。窗口分布由连续改为跨步后吞吐约降 15–25%（跨步窗内时间局部性
变差，哈希探测与排序跨度增大），其余指标不变。
