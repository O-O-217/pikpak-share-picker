# PikPak Share Picker (`pikpak-share-picker`)

![100% Vibe Coding](https://img.shields.io/badge/100%25-Vibe%20Coding-7c3aed)
![License: MITNC-1.0](https://img.shields.io/badge/License-MITNC--1.0%20(MIT%20%2B%20NO%20CLAUDE)-blue)

> 本项目为 **100% Vibe Coding** 产物，完全由 AI 辅助生成与迭代，使用前请按需自查。

本地优先的 **PikPak 分享筛选工作台与滚动配额下载器**。先在网页端直观浏览、预览、跨分享去重与挑选想下载的目录/文件，再按个人网盘实时配额分批转存、校验落盘并自动清理云端副本。

## 核心功能

- **网页筛选工作台 (`pikpak.picker`)**
  - 多分享合并到统一左侧目录树，支持整棵树搜索、按体积/名称/失效时间排序、自动折叠已清完分享。
  - 超大分享（`> 2,000` 文件）自动启用**轻量目录骨架 + 分页懒加载**，首屏仅传输目录结构与汇总数字。
  - 图片灯箱与视频免登录直连预览（支持切换画质与保留播放进度）；快捷删除、撤销（`Ctrl+Z`）、批量选中入队。
  - **跨分享哈希去重**：支持 `重复` / `他链已删` / `他链已复制` 标记、可选 `按文件名比对`、一键去重弹窗（默认保 1 原则）及队列 **`找副本`** 备用定位。
  - 手机局域网扫码 / Cloudflare Tunnel 外网扫码访问（HTTPS / 本机双边界保护）。
- **滚动配额下载器 (`python -m pikpak`)**
  - 按个人网盘实时配额自动装箱转存、原文件直链下载、本地字节核对与云端副本确认清理。
  - 独立账本、单写入锁与中断恢复；支持日下载限额等待/探针、分级冷却、优先级队列与插队让位。
- **静默后台启动器**
  - 双击 `pikpak/一键启动.bat` 无黑窗后台拉起网页后端、隧道并续跑队列；`pikpak/启动工作台.bat` 提供 `[1]~[8]` 完整管理菜单。

## 快速开始

需要 **Python 3.11+**（安装时勾选 `Add python.exe to PATH`）：

```powershell
pip install -r pikpak/requirements.txt
```

在仓库根目录：

- **一键静默启动**：双击 `pikpak/一键启动.bat`（后台启动网页工作台 + 隧道 + 续跑队列，并自动打开浏览器）。
- **交互式菜单**：双击 `pikpak/启动工作台.bat` 选择 `[1]` 电脑网页、`[2]` 局域网扫码、`[3]` 外网隧道、`[8]` 停止后台网页后端等。
- **详细图文步骤**：见 [pikpak/使用指南.md](pikpak/使用指南.md) 与 [pikpak/README.md](pikpak/README.md)。

## 隐私与本地隔离

所有登录凭证、下载队列、账本、清单、扫描缓存、日志和扫码令牌均严格保存在本地 `pikpak/runtime/` 目录内，已通过 [`.gitignore`](.gitignore) 默认隔离，**不会随代码提交或打包**。

- 网页端导入登录凭证仅允许在本机（`127.0.0.1` / `::1`）或 HTTPS 外网隧道下进行。
- 需要给朋友分享纯净版本时，运行下方打包脚本即可生成不含 `runtime/` 的便携 zip。

## 离线测试与便携打包

```powershell
# 全离线合成数据单测（不联网、不读取真实 runtime）
python -B -m unittest discover -s pikpak/tests

# 预览白名单文件 / 生成纯净便携 zip
python pikpak/pack_dist.py --list
python pikpak/pack_dist.py
```

## 许可协议

本项目采用 **`MITNC-1.0`（MIT + NO CLAUDE License，SPDX: `LicenseRef-MITNC-1.0`）**，属于 source-available 许可协议：详见 [LICENSE](LICENSE)。
