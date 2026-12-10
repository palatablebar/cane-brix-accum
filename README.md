> 本地环境准备见 [RUNNING.md](RUNNING.md)。当前执行环境不提供 Docker，不要先尝试 `docker compose`。

# cane_brix_accum — 制糖蒸发罐蔗汁锤度结垢微批梯度累积与数值对齐

基于纯 Python 3.11 标准库实现的制糖多效蒸发罐（E1–E5）蔗汁锤度与传热系数结垢热阻微批梯度累积引擎。系统确保单条流式、任意微批、合批、乱序输入、多加热管束分片归约以及含洗罐/填充掩码输入在数值上严格等价，并通过 SQLite WAL 规则版本库向各计算模块传播生效参数、支持迟到批次精确撤回与版本回滚隔离。

## 快速开始（纯 Python 本地运行）

本项目零第三方依赖，仅使用 Python 3.11 标准库即可直接执行全量测试与命令行工具：

```bash
# 运行全量单元测试（纯标准库 unittest）
PYTHONPATH=src python3 -m unittest discover -s tests -p "test_*.py" -v

# 如本地已安装 pytest，也可直接执行
pytest -q

# 运行多效蒸发罐微批对齐演示（输出结构化 JSON 诊断摘要）
PYTHONPATH=src python3 -m cane_brix_accum.cli demo --items 80

# 运行吞吐、P95 延迟与 tracemalloc 峰值内存基准
PYTHONPATH=src python3 -m cane_brix_accum.cli bench --items 400 --batch-size 25

# 运行跨切批/乱序/分片/高偏置/撤回/回滚故障回放验证
PYTHONPATH=src python3 -m cane_brix_accum.cli fault-replay --items 75

# 运行五效异频混批对齐验收（异频采样 + 错峰洗罐 + 到齐混批 + 全参数新规试行 + 并发回滚）
PYTHONPATH=src python3 -m cane_brix_accum.cli hetero-mix
# 可选参数：--seed 20261210 --horizon 480 --bucket-seconds 12
#          --repeats 3 --concurrency-workers 6（任一验收项失败时退出码为 1）

# 启动本地 HTTP 对齐服务（默认监听 127.0.0.1:8000）
PYTHONPATH=src python3 -m cane_brix_accum.cli serve --host 127.0.0.1 --port 8000
```

## 系统架构与独立业务模块

核心源码位于 `src/cane_brix_accum/`，由顶层编排器 `orchestrator.py`、`cli.py`、`http_api.py` 与 7 个严格无环（DAG）的独立子包组成，各子包统一通过 `types.py` + `api.py` 门面暴露公共契约：

- `pan_stream_loader`：多效蒸发罐锤度、蒸汽压、传热系数与转化糖采样流接入；强制因果水位拦截未来时间戳，识别洗罐停机（CIP）、微批填充槽位及传感器缺失哨兵值并施加零贡献掩码。
- `syrup_brix_norm`：基于活跃规则锚点执行高偏置糖浆锤度与传热系数中心化整数微缩放统计，杜绝大偏置相消误差，并提供零方差常值流与空效桶保护。
- `invert_bias_gate`：转化糖异常水解波动监测；采用最大值平移指数归一化计算效应权重以防范极端得分上下溢，并对超限离群加热管采样进行零权重隔离与告警记录。
- `calandria_merge`：多加热管束分片归约核心；以精确整数微缩放二阶矩与加权梯度元组（配合 `math.fsum` 最终投影）实现逐条、微批、合批、乱序与多管束分片树归约比特级等价合并，并支持迟到效罐批次精确逆向撤回。
- `fouling_grad_sched`：结垢热阻微批梯度累积调度器；执行全局 L2 范数确定性裁剪、学习率衰减与规则版本围栏隔离，拒绝跨版本脏累加器混入。
- `evap_version_db`：SQLite WAL 规则版本库，维护 `evap_rule_versions`、`pan_ledger` 与 `fouling_snapshots` 三张表；基于 `BEGIN IMMEDIATE` 事务提供乐观锁版本校验、幂等批次去重、撤回落盘与历史版本快照回滚。
- `brix_invariant_bench`：确定性多效蒸发罐合成流发生器、跨切批/乱序/分片/掩码/撤回数值对拍套件与 `tracemalloc` O(N) 内存扩展性基准模块。
- `brix_invariant_bench.hetero`：五效**异频混批**对齐验收套件（`hetero-mix` 子命令）。按 E1–E5 不同采样节拍（2.0/2.6/3.2/4.1/5.0s）、不同到达延迟与各自错峰 CIP 洗罐窗口生成确定性场景，按到齐时间窗打包成通常含 5 个效罐的混批，并内置 6 个洗罐空样批次；同一批读数同时跑三条打包路径——到齐混批（`mixed`）、按效拆开（`per_effect`，每桶每效一批）、单效整批（`effect_full` 数值基线），通过 `EvaporatorOrchestrator.submit_batch` 现有入口落账，逐效比对锤度均值/标准差、加权梯度与热阻 `theta` 及精确整数矩元组，并执行洗罐空样零贡献前后一致性、全参数新规 `evap-r2-trial-full` 影子试行（现网 `evap-r1` 热阻不受影响）、主入口切换新规、9 线程读/幂等重放/回滚风暴（含陈旧 `lock_rev` 的 409 冲突）后 r1 结论精确复现、耗时与 `tracemalloc` 峰值对整批基线的守界，以及基于实测负载的 `mixed`/`per_effect` 自适应选择。完整结构化结论见命令 stdout 的 JSON（仓库内留存样例：`reports/hetero-mix-alignment.json`）。

### 异频混批验收结论口径

`hetero-mix` 的 `all_passed=true` 当且仅当以下检查全部通过（默认种子 `20261210`）：

1. **逐效对齐**：混批与逐效拆分相对单效整批基线，E1–E5 的 `brix_mean/brix_std/htc_mean/htc_std/weighted_fouling_grad/theta` 最大偏差 `<= 1e-12`，且 `ScaledMomentTuple` 精确整数分量逐效相等（实测偏差恒为 `0.0`）。
2. **洗罐空样不变**：6 个 CIP 空样批次（每效 1 个 + 五效混合 1 个）`active_count=0`、全部计入 `washout` 掩码；提交前后各效 `theta_by_effect` 与整数累加器字典完全相等。
3. **新规全参数试行**：试验规则显式设置全部参数（双锚点、`fouling_lr=0.07`、`decay_factor=0.025`、`clip_norm=4.0`、`brix/htc_weight=0.60/0.40`、`invert_spike_limit=3.0`、`std_floor=1e-7`），在独立影子编排器中跑同一异频流，混批对新规单效整批同样零偏差；主实例 r1 的 theta、整数元组与活跃版本在影子试行前后不变。
4. **切换与并发回滚可复现**：主入口激活新规后混批对齐保持，且跨编排器指纹一致；并发回滚风暴后活跃版本回到 `evap-r1`，theta 最大复现偏差 `0.0`、整数元组与结论指纹 `b7e613d4eaafeaf63ba4cfa3` 在参考态/回滚后/全新重跑三处一致，两次独立 CLI 运行指纹相同。
5. **资源守界**：默认规模（788 条流读数、41 个到齐桶、203 个逐效拆批）下，混批中位耗时约 13ms，优于逐效拆开约 24ms（约 1.8×）；混批 `tracemalloc` 峰值约 81KB，低于单效整批基线约 181KB（比值约 0.45，守 1.5× 预算）；引擎基准 `linear_bounded=true`、累加器恒为 5 效。
6. **负载自适应选择**：`select_pack_strategy` 依据混批宽度、拆批/混批往返扇出、实测中位耗时加速比、CIP 隔离压力与内存预算决策；本场景宽混批（平均 4.95 效/桶、扇出 4.95×）且实测加速，选择 `mixed`；对“细粒度到齐 + CIP 密集 + 要求逐效隔离”的探针负载选择 `per_effect`，理由随报告 `strategy_selection` 输出。

## HTTP 接口说明

服务启动后暴露纯标准库 `ThreadingHTTPServer` JSON API（域前缀 `/api/v1/evaporator/`）：

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| `GET` | `/healthz` | 服务存活与当前生效规则版本、乐观锁修订号检查 |
| `GET` | `/routes` | 返回全部已注册路由清单 |
| `POST` | `/api/v1/evaporator/batches` | 提交蒸发罐采样批（支持 `batch_key` 幂等去重与 `watermark_ts`） |
| `GET` | `/api/v1/evaporator/status` | 查询当前各效罐累计矩、热阻参数 `theta` 与水位状态 |
| `GET` | `/api/v1/evaporator/reconcile` | 执行在线跨切批数值等价对拍并返回最大偏差诊断 |
| `POST` | `/api/v1/evaporator/retract` | 按 `batch_key` 精确撤回已提交迟到或故障批次 |
| `POST` | `/api/v1/evaporator/versions` | 注册并激活新的蒸发罐规则版本并向下游传播 |
| `POST` | `/api/v1/evaporator/rollback` | 回滚至指定历史规则版本、恢复干净快照并隔离旧版累加器 |

## 后续扩展预留（Phase-2）

详细设计见 `docs/DESIGN.md` 与 `docs/SPEC.md`，v1 已自然预留三项演进挂钩：

1. 混合动态微批打包对齐（多效罐变长采样窗口联合零贡献填充）。
2. 灰度双版本影子回滚隔离（在线对比新旧规则版本热阻梯度漂移）。
3. 离群管束自适应降权与增量对账快照（低开销定期导出分片校验证明）。

## 容器化部署（可选）

如需以单容器方式运行 HTTP 服务，可使用仓库根目录配置（映射宿主机端口 `18453` 至容器 `8000`）：

```bash
docker compose up -d --build
curl -s http://127.0.0.1:18453/healthz
```
