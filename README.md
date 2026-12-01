# 事件回调交付契约台

面向维护事件订阅和合成接收方的运营人员。台账跟踪一个归档端点承诺接收哪些事件、每批如何确认、撤销后哪些义务仍需处理。端点、操作员和负载都是虚构代号。所有准备发送、确认和超时都由本地夹具模拟。

## 运行

在仓库根目录使用 Python 3.11+。Python 标准库和 SQLite 足以运行。初次打开 SQLite 文件时初始化。

```sh
python -B -m webhookcontract --db callback.sqlite demo
python -B -m webhookcontract --db callback.sqlite snapshot
python -B -m webhookcontract --db callback.sqlite audit
python -B -m unittest discover -s tests -v
```

合成归档方先启用整批确认契约。两件标签只确认一件时整批仍在途。旧代撤销后，未确认的另一批和暂存回填被封锁。新代启用逐项确认，新回填纳入旧事件，需恢复的交付单由两人重驱动，超时只重试尚未确认的那一项。

## 入口与凭据

| 命令组 | 操作 | 持久状态 |
| --- | --- | --- |
| `contract` | `register` 注册端点代际、`subscribe` 固定筛选和端点代际、`revoke` 撤销指定代际 | `endpoints`、`subscriptions`、`endpoint_clocks` |
| `delivery` | `publish` 捕获事件、`produce` 连同可信生产坐标捕获、`seal_source` 固定分片源序号与发生时间界、`handoff_source` 记录生产方交接、`enqueue` 接纳实时义务、`batch` 打包、`ack` 确认、`expire` 处理剩余项 | `events`、`produced_events`、`producer_seals`、`producer_handoffs`、`items`、`batches`、`batch_items`、`acknowledgements` |
| `recovery` | `backfill_open` / `backfill_run` 暂存及执行历史义务，`historical_open` / `window_check` / `window_close` / `resolve_breach` 历史窗口闭合查询、凭据与违约处理，`redrive_open` / `redrive_approve` 申请及复核死信和撤销件 | `backfills`、`backfill_members`、`historical_windows`、`closure_credentials`、`integrity_breaches`、`redrives` |

三个入口各有 `fixtures/<group>-normal.jsonl` 和 `-failure.jsonl`。为每条例子选新库。交付例子先跑契约正常夹具。回填正常例子还要跑交付正常夹具准备事件，恢复失败例子只需契约正常夹具。跨组可用 `apply` 一次载入混合操作。

```sh
python -B -m webhookcontract --db atomic.sqlite contract fixtures/contract-normal.jsonl
python -B -m webhookcontract --db atomic.sqlite delivery fixtures/delivery-failure.jsonl
```

## 裁决与边界

- 契约代际和订阅版次连续且按生效时刻严格递增。端点读写采用单调逻辑时钟，同刻冲突按 SQLite 事务顺序。新接纳使用当前端点及订阅版次，事件必须符合主题、种类、生效时刻和证据捕获时刻。旧义务按已固定契约继续，撤销精确停止指定代际的批次与未送达项。
- 每个订阅与事件组合只有一个交付键。批次按可用时刻、发生时刻及事件 ID 排序，受契约上限限制，成员与尝试代号在出批时固定。整批确认要求覆盖所有待处置成员并同判。逐项确认可分多次提交。截止时刻为排他，旧批次永远不能确认新运行。超时将剩余项按指数退避重试，到限或永久拒绝进入死信。
- 回填以当前契约暂存半开历史窗口，固定当时已经入库的成员，先筛选再执行。执行时原版次须仍有效。已送达、未送达、撤销的旧义务均按交付键去重，历史枚举不会重新打开原义务。
- 两种“完成”含义严格分开，不得互推。回填的 `completed` 只表示**打开切面（capture cut）时已经捕获的成员**全部发完；它不承诺生产方不会再补送更旧的事件，当前无待发项或本机最大源序号都不是历史闭合的证明。历史窗口是否闭合由 `window_check` 单独回答。
- 历史窗口在 `historical_open` 时绑定**确定的分片集合**、每片封闭的源序号区间与发生时间界 `[from_at, until_at)`。闭合要求每片只有一条连续生产方链：源序号无空洞，交接处旧新覆盖在边界序号相接、重叠只计一次，且链尾生产方的封闭凭据其发生时间界达到窗口上沿；缺任一项、出现空洞/重叠，或闭合界前新增未覆盖分片，窗口一律保持未闭合，不能取水位最大值遮过去。
- 闭合凭据按当时完整生产覆盖内容寻址（`closure_credentials`），不可改写。闭合后若再来落在窗口内的迟到事件、矛盾的生产证明（同坐标冲突、封闭凭据回退、交接边界冲突）或新增未覆盖分片，记为完整性违约（`integrity_breaches`）并对迟到事件做真实补交：交付键稳定，经正常 `batch`/`ack` 通道发出。原凭据保留，旧回填 `completed` 不会被追溯解释成全窗保证；违约经 `resolve_breach` 显式认定且完整生产覆盖重新齐备后，`window_close` 才另出新凭据。界外（`occurred >= until_at`）合法事件照常实时交付，不构成违约。
- `produce` 的捕获时刻可以晚于发生时刻；迟到与否按发生时间和封闭凭据裁决，本机时间从不排除事件。生产坐标 `(topic, shard, producer, seq)` 唯一，两个事件争用同一坐标即矛盾生产证明。
- 重驱动只接收死信或撤销件，需要当前订阅筛选仍允许该事件、申请者和复核者不同，而且在有效期内重新证明请求时的旧运行与目标契约。批准后交付键相同、运行代数递增、尝试次数归零。操作员身份是夹具声明。

## 证据

每行一个 UTF-8 JSON 命令，精确字段 `id`、`op`、`data`。同 ID 同字节返回原回执，同 ID 异字节报错。语法或业务身份冲突停止文件读取，已成功的前缀保留。业务拒绝也记录回执。每条命令的业务变化与原文同事务提交。

`audit` 从原始字节在临时新库重建回执与业务表。`export delivery.hex` 和 `--db reproduced.sqlite restore delivery.hex` 支持离线复算。模型有单库写入、最长 128 批量和最多 10,000 条主题内回填候选的边界。端点标签不接收 URL，程序从不进行网络 I/O。
