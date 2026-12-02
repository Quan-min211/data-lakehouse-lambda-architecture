"""
register_docker_endpoint.py
===========================
Đăng ký / làm mới / xóa link Cloudflare Tunnel của cụm Docker ở máy nhà lên TiDB Cloud,
để Web trên Vercel (thông qua Render) tự phát hiện và chuyển sang chế độ Lambda đầy đủ.

Cách dùng:
    python scripts/register_docker_endpoint.py --url https://xxxx.trycloudflare.com
    python scripts/register_docker_endpoint.py --clear
"""

from __future__ import annotations

import argparse
import os
import sys

ROOT_DIR = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, ROOT_DIR)

try:
    from dotenv import load_dotenv
    load_dotenv(os.path.join(ROOT_DIR, ".env"))
except ImportError:
    pass

from src.utils import tidb_client  # noqa: E402


def main() -> None:
    """Điểm vào CLI."""
    parser = argparse.ArgumentParser(description="Đăng ký endpoint Docker lên TiDB Cloud.")
    parser.add_argument("--url", type=str, default="", help="Link HTTPS public của đường hầm")
    parser.add_argument("--clear", action="store_true", help="Xóa endpoint (khi tắt đường hầm)")
    args = parser.parse_args()

    if not tidb_client.is_configured():
        print("[BỎ QUA] Chưa cấu hình TIDB_* trong .env — Web sẽ không tự phát hiện Docker.")
        sys.exit(0)

    if args.clear:
        ok = tidb_client.clear_endpoint()
        print("[OK] Đã gỡ endpoint Docker, Web chuyển về Render." if ok else "[LỖI] Không gỡ được endpoint.")
        sys.exit(0 if ok else 1)

    if not args.url.startswith("https://"):
        print("[LỖI] --url phải là link https:// của đường hầm.")
        sys.exit(2)

    ok = tidb_client.register_endpoint(args.url)
    print(f"[OK] Heartbeat endpoint Docker: {args.url}" if ok else "[LỖI] Không ghi được endpoint lên TiDB.")
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
