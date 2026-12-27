# PikPak 滚动转存下载器

在工作区根目录使用 Python 3.11+ 和 `requests`。下载器入口为 `python -m pikpak`（`status` / `login` / `run` / `resume` / `enqueue`），网页工作台入口为 `python -m pikpak.picker`（支持 `--lan` / `--tunnel` / `--stop-tunnel` / `--rotate-token`，或双击 [启动工作台.bat](启动工作台.bat) 选 `[1]~[8]，或直接双击 [一键启动.bat](一键启动.bat) 纯后台静默启动`，详细上手见 [使用指南.md](使用指南.md)），分享关注入口为 `python -m pikpak.watch`。程序按个人网盘实时配额分批转存，从个人网盘原文件直链下载，每个文件落盘校验后即清理对应的云端副本。

## 查看与续跑

```powershell
python -m pikpak status
python -m pikpak status --status .\pikpak\runtime\status.json
```

`status` 只读取看板和本地任务配置，并检查进程是否存活。完成字节数只计成品，百分比还包含活动分片。时间为看板最后更新时间。进程存活时显示 `live`，退出后显示 `offline`。出现 `multiple legacy writers` 时，计数仅属于最后写入看板的进程，不能作为全局进度。

看板的 `rate` 是活动下载速度之和，`free` 为最近一次查询的剩余配额。进程存活但看板超过 90 秒未更新时，显示过期提示并隐藏速度。新版还显示本轮运行复用副本数 `reused` 与待确认删除数 `pending_delete`。

**旧任务退出并核对无账本的云端遗留副本后**，双击 [启动工作台.bat](启动工作台.bat) 选 `[5]` 或执行 `python -m pikpak resume`。本机的 `runtime/task.json` 保存最近任务的路径、分享标识和并发参数；若无 `task.json` 但 `runtime/queue.json` 中存在排队任务，`resume` 会自动按调度优先级冷启动首项任务。旧任务原位复用最后轮换的凭证及清单，不需要重新导入。接管前检查已登记的旧 PID、看板 PID 和单写入锁。旧脚本不认识新锁，勿手动并行运行。

要显式指定旧任务文件，可在本机定义相应路径变量后执行以下命令。没有本地任务配置时用 `run` 和分享标识。

```powershell
python -m pikpak run $share --auth $auth --manifest $manifest --status $status --log $log --out $out --workers 3
```

## 新任务

准备好本地网页端登录导出 JSON，包含 `deviceid`、`credentials.refresh_token` 和可选的网页端 `client_id`、访问凭证及过期时间。不要将 JSON 内容粘贴到终端。导入只做离线校验，默认登录态已存在时拒绝覆盖。也可直接用 `--auth` 指定另一个私有登录文件，后续令牌轮换会更新该文件。

```powershell
python -m pikpak login .\pikpak\runtime\export.json
python -m pikpak run $share --out $out --workers 3
python -m pikpak enqueue $share --out $out --workers 3 --preempt
python -m pikpak.picker --help
python -m pikpak.picker --rotate-token
python -m pikpak.watch --help
```

`$share` 可为分享 URL 或分享标识，可带子目录标识。`$out` 为本地目标目录。`run` 会立即执行并更新最近任务记录；`enqueue` 将任务写入 `runtime/queue.json`（加 `--preempt` 标记优先插队），由 `resume` 按临期/插队/剩余体积自动调度。需要提取码时可用 `--pass-code`，参数会出现在系统命令行，程序不会保存它，续跑须重新提供。仅在需要重建清单时加 `--rescan`。运行 `python -m pikpak run --help` 查看配额、排序和批次限制。

## 中断恢复

账本保存在本机 `pikpak/runtime/ledger_*.json`，按账号、分享和起始子目录隔离。登录态缺少账号标识时，运行入口会尝试刷新一次以取得标识。账本记录转存请求、返回目录、已确认的云端文件 ID、字节数与待删除项，不记录原文件名或访问凭证。每次更新都先写临时文件再原子替换。

1. 启动和每轮装箱前先核对本地字节与账本。对已落盘的记录优先完成清理。删除前复核云端目录、文件 ID、大小及本地成品。
2. 对未完成的记录直接复用已确认的个人网盘副本，即使当前配额已满也能续传。只有需要新转存时才按剩余配额装箱。
3. 每个成品校验后先记待删 ID，再删除该 ID。确认文件从目录消失且配额用量回落后销账。若删除已生效但回执丢失，重启时可直接核对结果。

| 看板状态 | 处理方式 |
|---|---|
| `cleanup_pending` | 删除请求未确认，或约 120 秒渐进轮询后仍未同时确认列表和配额。保留账本，稍后续跑。其他上传也可能影响配额。 |
| `restore_uncertain` | 请求结果不明、出现重名副本或无法唯一对应。停止发起新转存，先人工核对网盘与本地记录。不要删账本强行重跑。 |
| `ledger_conflict` | 账本与清单、云端或本地成品冲突。先核对账号、目标目录与文件状态，程序不会强行清理冲突项。 |
| `daily_limit_wait` | 触发 PikPak 日下载流量上限；立即取消同批未开始项，按小时单文件探测恢复，无需人工干预。 |
| `cooling_down` | 整批临时网络/频控失败后分级冷却（5m→15m→30m→60m），保留云端副本并自动重试。 |
| `yielded` | 当前任务在安全批次边界让位给更高优先级（如 ≤24h 临期或 `--preempt` 插队）任务，原任务保留在队列中稍后自动续跑。 |
| `deferred` | 单任务故障退避重排（最多 3 轮），自动先切至队列中其他可执行任务。 |
| `skipped_unavailable` | 分享失效、不存在或无有效文件，已隔离跳过并继续队列后续任务。 |

旧脚本生成的无账本副本不会自动认领或删除。首次切换前若仍有旧占用，先核对并单独确认处理办法。下载中不要向转存目录并行上传同名文件。

## 数据与故障处理

- 新任务私有数据默认写入 `pikpak/runtime/`。旧任务仍使用原路径。清单含明文名称，自定义路径要放在 Git 忽略范围内。不要提交凭证、任务配置、日志、清单、看板或临时副本。
- 同路径成品字节数相等即跳过。较短的 `.part` 从已有字节续传，完整分片直接落盘。成品长度冲突、分片过长或服务器返回错误区间时保留本地内容。此处只核对字节数，无法发现等长损坏。
- 临时网络错误、直链失效、下载截断和 Windows 文件占用会有限重试。磁盘空间不足、错误的 Range 区间和本地路径冲突不会反复写入。转存请求超时后不会自动重发。
- 默认每批至多 5 GiB、20 个文件，预留 350 MiB。配额用量已含回收站。Windows 下载期间默认防止系统休眠、允许息屏，退出恢复；可选电源策略保存于本机 `pikpak/runtime/power_policy.json`（默认关闭，支持一次性 `shutdown_on_complete` 全部完成后 60 秒自动关机，以及 `sleep_on_daily_limit` 日限额等待期间允许休眠）。
- 便携分发使用 `python pikpak/pack_dist.py`（`--list` 预览清单）：采用显式文件白名单 (`ALLOWED_FILES`) 失败关闭校验，缺件报错、自动排除杂散脚本与 `runtime/`，并合成空占位 `pikpak/bin/.keep` 与 `pikpak/runtime/.keep`。
- 退出码 `0` 表示正常完成或已到批次上限，`1` 表示任务失败，`2` 表示参数、配置或配额问题，`3` 表示写入冲突或无法确认占用，`130` 表示用户中断。

## 离线验证

```powershell
python -m py_compile pikpak/__main__.py pikpak/client.py pikpak/rolling.py pikpak/runtime.py pikpak/watch.py pikpak/pack_dist.py pikpak/picker/__init__.py pikpak/picker/__main__.py pikpak/picker/qr.py pikpak/picker/queue_bridge.py pikpak/picker/server.py pikpak/picker/store.py pikpak/tests/test_offline.py pikpak/tests/test_picker.py pikpak/tests/test_ui.py pikpak/tests/test_watch.py
python -m unittest discover -s pikpak/tests -v
```
