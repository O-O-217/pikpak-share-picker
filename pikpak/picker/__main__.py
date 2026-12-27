"""CLI entrypoint: python -m pikpak.picker [--lan] [--tunnel] [--port 18765] [--no-browser]."""

from __future__ import annotations

import argparse
import os
from pathlib import Path
import secrets
import socket
import sys
import threading
import webbrowser

from ..runtime import BusyError, process_running, set_prevent_sleep
from .. import watch
from . import queue_bridge
from .server import (
    CloudflaredTunnel,
    create_server,
    load_or_create_tunnel_token,
    rotate_tunnel_token,
    stop_detached_tunnel,
    tunnel_dir,
)


def _detect_lan_ips() -> list[str]:
    """Return primary and fallback non-loopback LAN IPv4 addresses without sending packets."""
    ips: list[str] = []
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.connect(("10.255.255.255", 1))
            ip = sock.getsockname()[0]
            if ip and not ip.startswith(("127.", "169.254.")):
                ips.append(ip)
    except OSError:
        pass
    try:
        for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
            ip = info[4][0]
            if ip and not ip.startswith(("127.", "169.254.")) and ip not in ips:
                ips.append(ip)
    except OSError:
        pass
    return ips or ["127.0.0.1"]


def _is_existing_picker_alive(pid_path: Path, port: int) -> bool:
    if not pid_path.is_file():
        return False
    try:
        pid = int(pid_path.read_text(encoding="utf-8").strip())
    except (OSError, ValueError):
        return False
    if pid <= 0 or pid == os.getpid():
        return False
    try:
        alive = process_running(pid)
    except BusyError:
        alive = True
    if not alive:
        return False
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.5):
            return True
    except OSError:
        return False


def _resume_downloader() -> None:
    try:
        queue_bridge.start_downloader()
        message = "已请求后台续跑原队列。"
    except (ValueError, OSError, BusyError) as exc:
        message = {
            "already_running": "下载器已在运行。",
            "missing_task": "暂无待续跑任务。",
            "missing_auth": "请在网页工作台导入登录态后启动下载器。",
        }.get(str(exc), "下载器未能启动，请在网页工作台检查状态。")
    print(message, flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m pikpak.picker", description="PikPak share picker web UI")
    parser.add_argument("--port", type=int, default=None, help="Port to bind (default 18765, falls back to free port)")
    parser.add_argument("--lan", action="store_true", help="Bind 0.0.0.0 with a one-time access token for phone/tablet on same Wi-Fi")
    parser.add_argument("--tunnel", action="store_true", help="Expose local server via detached Cloudflare Quick Tunnel with a persistent local token")
    parser.add_argument("--stop-tunnel", action="store_true", help="Stop the detached Cloudflare tunnel recorded in tunnel_state.json")
    parser.add_argument("--rotate-token", action="store_true", help="Rotate the persisted tunnel access token (invalidates old QR codes/bookmarks)")
    parser.add_argument("--no-browser", action="store_true", help="Do not auto-open the desktop web browser")
    parser.add_argument("--resume-downloader", action="store_true", help="Resume the existing queue if idle")
    args = parser.parse_args(argv)

    if args.stop_tunnel:
        stopped = stop_detached_tunnel()
        print("已停止独立隧道。" if stopped else "未发现运行中的独立隧道。")
        return 0

    if args.rotate_token:
        rotate_tunnel_token()
        print("已重置手机扫码令牌（旧二维码与旧书签已失效；如工作台正在运行请重启生效）。")
        return 0

    port_explicit = args.port is not None
    port = 18765 if args.port is None else args.port
    host = "0.0.0.0" if args.lan else "127.0.0.1"
    token = load_or_create_tunnel_token() if args.tunnel else (secrets.token_urlsafe(12) if args.lan else "")
    lan_ips = _detect_lan_ips() if args.lan else []

    pid_path = tunnel_dir() / "server.pid"
    tunnel = CloudflaredTunnel(port, detached=True) if args.tunnel else None
    try:
        server = create_server(
            port=port,
            host=host,
            auth_token=token,
            lan_ips=lan_ips,
            tunnel=tunnel,
            fallback_ephemeral=port_explicit,
        )
    except OSError:
        if not port_explicit and _is_existing_picker_alive(pid_path, port):
            if args.resume_downloader:
                _resume_downloader()
            base_url = f"http://127.0.0.1:{port}/"
            open_url = f"{base_url}?token={token}" if (args.tunnel and token) else base_url
            print(f"PikPak Picker 已在运行: {base_url}", flush=True)
            print("如需手机扫码，请在浏览器右上角点「⚙ 控制 / 扫码」→「📱 手机扫码」", flush=True)
            if not args.no_browser:
                webbrowser.open(open_url)
            return 0
        server = create_server(
            port=0,
            host=host,
            auth_token=token,
            lan_ips=lan_ips,
            tunnel=tunnel,
            fallback_ephemeral=False,
        )
    actual_port = server.server_address[1]
    wrote_pid = False
    if not _is_existing_picker_alive(pid_path, actual_port):
        try:
            pid_path.parent.mkdir(parents=True, exist_ok=True)
            pid_path.write_text(str(os.getpid()), encoding="utf-8")
            wrote_pid = True
        except OSError:
            pass
    if tunnel is not None:
        tunnel.port = actual_port
        tunnel.start()

    base_url = f"http://127.0.0.1:{actual_port}/"
    local_url = base_url + (f"?token={token}" if token else "")
    print(f"PikPak Picker (PC):     {base_url}", flush=True)
    if args.lan:
        print(f"PikPak Picker (LAN):    已启用局域网访问（端口 {actual_port}，访问令牌已隐藏）", flush=True)
    if tunnel is not None:
        print("正在连接独立常驻 Cloudflare 隧道（已启动则秒连，令牌持久化）...", flush=True)

        def _announce_tunnel():
            snap = tunnel.wait_ready(timeout=25.0)
            if snap["status"] == "ready" and snap["url"]:
                tag = "（已复用常驻隧道，手机无需重扫）" if snap.get("reused") else "（新隧道已独立常驻，后续在 启动工作台.bat 选 [4] 重启后端不会断线）"
                print(f"Cloudflare 隧道已就绪 {tag}", flush=True)
                print("请在自动打开的电脑网页右上角点「⚙ 控制 / 扫码」→「📱 手机扫码」查看连接二维码", flush=True)
                print("如需彻底关闭隧道，运行 python -m pikpak.picker --stop-tunnel", flush=True)
            elif snap["status"] == "error":
                print(f"Cloudflare 隧道启动失败: {snap['error']}", flush=True)

        threading.Thread(target=_announce_tunnel, daemon=True).start()
    elif args.lan:
        print("在自动打开的电脑网页右上角点「⚙ 控制 / 扫码」→「📱 手机扫码」即可直接扫码连接（关闭本黑窗会停止服务）", flush=True)
    else:
        print("Ctrl+C 停止（手机扫码请双击 启动工作台.bat 选 [2] 局域网 或 [3] 外网隧道）", flush=True)

    if args.resume_downloader:
        _resume_downloader()
    if not args.no_browser:
        threading.Timer(0.35, lambda: webbrowser.open(local_url)).start()

    awake = set_prevent_sleep(True)
    if awake:
        print("防休眠已开启（允许正常息屏，关闭本窗口自动恢复睡眠）", flush=True)

    watch_stop = threading.Event()

    def _watch_loop():
        while not watch_stop.wait(60.0):
            try:
                watch.check_watches(only_due=True)
            except Exception:
                pass

    threading.Thread(target=_watch_loop, daemon=True).start()

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nPikPak Picker stopped.", flush=True)
    finally:
        watch_stop.set()
        if tunnel is not None:
            tunnel.stop()
        if wrote_pid:
            try:
                if pid_path.is_file() and pid_path.read_text(encoding="utf-8").strip() == str(os.getpid()):
                    pid_path.unlink(missing_ok=True)
            except OSError:
                pass
        if awake:
            set_prevent_sleep(False)
        server.server_close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
