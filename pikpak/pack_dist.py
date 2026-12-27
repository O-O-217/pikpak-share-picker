"""Build a sanitized portable zip distribution for PikPak without private runtime data."""

from __future__ import annotations

import argparse
from datetime import datetime
import fnmatch
from pathlib import Path
import sys
import zipfile

PIKPAK_DIR = Path(__file__).resolve().parent
WORK_ROOT = PIKPAK_DIR.parent

ALLOWED_FILES = frozenset({
    "README.md",
    "使用指南.md",
    "requirements.txt",
    "启动工作台.bat",
    "一键启动.bat",
    "__main__.py",
    "client.py",
    "runtime.py",
    "rolling.py",
    "watch.py",
    "picker/__init__.py",
    "picker/__main__.py",
    "picker/index.html",
    "picker/qr.py",
    "picker/queue_bridge.py",
    "picker/server.py",
    "picker/store.py",
})

BLOCKED_DIRS = frozenset({"runtime", "__pycache__", "tests", ".git", "dist", "bin"})
BLOCKED_SUBSTRINGS = ("auth", "token", "manifest", "ledger", "watchlist", "status")
BLOCKED_FILENAMES = frozenset({"queue.json", "task.json", "downloaded.json"})
BLOCKED_GLOBS = ("*.log*", "*.bak*", "*.json*", "*.tmp", "*.pid", "*.lock")

BIN_KEEP_ENTRY = "pikpak/bin/.keep"
RUNTIME_KEEP_ENTRY = "pikpak/runtime/.keep"


def _assert_safe_entry(rel_posix: str) -> None:
    lower_rel = rel_posix.lower()
    parts = lower_rel.split("/")
    dir_parts, name = parts[:-1], parts[-1]
    stem = Path(name).stem

    for part in dir_parts:
        if part in BLOCKED_DIRS:
            raise ValueError(f"命中黑名单目录 ({part}): pikpak/{rel_posix}")
    if name == "runtime" or ("runtime" in stem and lower_rel != "runtime.py"):
        raise ValueError(f"命中黑名单关键词 (runtime): pikpak/{rel_posix}")
    for token in BLOCKED_SUBSTRINGS:
        if token in lower_rel:
            raise ValueError(f"命中黑名单关键词 ({token}): pikpak/{rel_posix}")
    if name in BLOCKED_FILENAMES:
        raise ValueError(f"命中黑名单文件 ({name}): pikpak/{rel_posix}")
    for pat in BLOCKED_GLOBS:
        if fnmatch.fnmatch(name, pat):
            raise ValueError(f"命中黑名单模式 ({pat}): pikpak/{rel_posix}")


def collect_files(root: Path) -> list[tuple[str, Path]]:
    root_resolved = root.resolve()
    entries: list[tuple[str, Path]] = []
    missing: list[str] = []
    for rel in sorted(ALLOWED_FILES):
        _assert_safe_entry(rel)
        src = root / rel
        if src.is_symlink():
            raise ValueError(f"禁止打包符号链接: pikpak/{rel}")
        if not src.is_file():
            missing.append(f"pikpak/{rel}")
            continue
        try:
            src.resolve().relative_to(root_resolved)
        except ValueError as exc:
            raise ValueError(f"路径越界: pikpak/{rel}") from exc
        entries.append((rel, src))
    if missing:
        raise ValueError(f"白名单文件缺失: {', '.join(missing)}")
    return entries


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="打包 PikPak 便携分发包（严格排除 runtime 与凭证）")
    parser.add_argument("--list", action="store_true", help="仅打印将被打包的相对路径清单，不写入 zip")
    parser.add_argument("--out", help="自定义输出 zip 路径（默认 dist/pikpak_picker_YYYYMMDD.zip）")
    args = parser.parse_args(argv)

    try:
        entries = collect_files(PIKPAK_DIR)
    except ValueError as exc:
        print(f"[ERROR] 打包中止：{exc}", file=sys.stderr)
        return 2

    if not entries:
        print("[ERROR] 未收集到任何可打包文件。", file=sys.stderr)
        return 2

    if args.list:
        for rel, _ in entries:
            print(f"pikpak/{rel}")
        print(BIN_KEEP_ENTRY)
        print(RUNTIME_KEEP_ENTRY)
        return 0

    out_path = Path(args.out) if args.out else WORK_ROOT / "dist" / f"pikpak_picker_{datetime.now():%Y%m%d}.zip"
    if not out_path.is_absolute():
        out_path = Path.cwd() / out_path
    out_path.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(out_path, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        for rel, src in entries:
            zf.write(src, arcname=f"pikpak/{rel}")
        # Synthesize empty placeholders; never touch local pikpak/bin/ or pikpak/runtime/.
        zf.writestr(BIN_KEEP_ENTRY, b"")
        zf.writestr(RUNTIME_KEEP_ENTRY, b"")

    print(f"OK: {out_path} ({len(entries) + 2} entries)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
