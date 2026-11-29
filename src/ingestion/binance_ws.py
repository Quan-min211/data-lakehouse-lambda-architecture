"""
binance_ws.py
=============
Module kết nối trực tiếp WebSocket sàn Binance (Live Trade Stream).
Tự động lấy Top N coin có thanh khoản cao nhất và thiết lập multiplexed connection.
"""

import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor
import requests
import websocket
from typing import List, Optional

from .models import TradeEvent, DLQEvent
from .fault_injector import FaultInjector
from .kafka_producer import ResilientKafkaProducer
from ..utils.config import config
from ..utils.logger import setup_logger

logger = setup_logger("binance_ws")

REQUIRED_TRADE_FIELDS = ("s", "a", "p", "q", "T")
# Binance /api/v3/aggTrades trả tối đa 1000 bản ghi/lần; trần tổng để tránh dội REST khi đứt mạng lâu
BACKFILL_PAGE_SIZE = 1000
MAX_BACKFILL_TRADES = 10_000


class BinanceWebSocketProducer:
    """Client WebSocket thu thập dữ liệu giao dịch thời gian thực từ Binance."""

    def __init__(
        self,
        fault_injector: Optional[FaultInjector] = None,
        kafka_producer: Optional[ResilientKafkaProducer] = None,
        top_n: int = 10,
        enable_auto_backfill: bool = True,
    ):
        self.top_n = top_n
        self.fault_injector = fault_injector or FaultInjector()
        self.producer = kafka_producer
        self.ws: Optional[websocket.WebSocketApp] = None
        self.symbols: List[str] = []
        self.total_messages_received = 0
        self.total_events_published = 0
        self._last_trade_ids: dict[str, int] = {}
        self.sequence_gaps_detected: int = 0
        self.enable_auto_backfill = enable_auto_backfill
        self._backfill_executor = ThreadPoolExecutor(max_workers=2, thread_name_prefix="gap-backfill")
        self._publish_lock = threading.Lock()  # luồng chính và luồng backfill cùng tăng bộ đếm
        self._opened = False

    def _count_published(self, n: int) -> None:
        """Tăng bộ đếm sự kiện đã phát một cách an toàn đa luồng."""
        with self._publish_lock:
            self.total_events_published += n

    def fetch_top_symbols(self) -> List[str]:
        """Gọi Binance REST API /api/v3/ticker/24hr để lấy Top N cặp coin có quoteVolume lớn nhất."""
        url = f"{config.binance.rest_url}/api/v3/ticker/24hr"
        logger.info(f"Đang lấy danh sách Top {self.top_n} coin thanh khoản cao nhất từ Binance API...")
        try:
            resp = requests.get(url, timeout=10)
            resp.raise_for_status()
            tickers = resp.json()

            # Lọc chỉ các cặp USDT (loại trừ UP, DOWN, BEAR, BULL tokens)
            usdt_pairs = [
                t for t in tickers
                if t["symbol"].endswith("USDT")
                and not any(x in t["symbol"] for x in ["UPUSDT", "DOWNUSDT", "BEARUSDT", "BULLUSDT"])
            ]
            # Sắp xếp giảm dần theo giá trị giao dịch 24h
            usdt_pairs.sort(key=lambda x: float(x.get("quoteVolume", 0.0)), reverse=True)
            top_pairs = [p["symbol"] for p in usdt_pairs[:self.top_n]]

            logger.info(f"Top {len(top_pairs)} coin được chọn: {top_pairs}")
            self.symbols = top_pairs
            return top_pairs
        except Exception as e:
            logger.warning(f"Không thể gọi Binance REST API ({e}), sử dụng danh sách mặc định.")
            self.symbols = config.binance.symbol_list[:self.top_n]
            return self.symbols

    def build_ws_url(self) -> str:
        """Xây dựng Combined Stream URL cho nhiều coin cùng lúc."""
        if not self.symbols:
            self.fetch_top_symbols()
        streams = "/".join(f"{s.lower()}@aggTrade" for s in self.symbols)
        ws_url = f"{config.binance.ws_url}?streams={streams}"
        logger.info(f"WebSocket URL được khởi tạo: {ws_url}")
        return ws_url

    def on_message(self, ws, message: str):
        """Xử lý sự kiện tin nhắn nhận được từ Binance WebSocket."""
        self.total_messages_received += 1
        try:
            payload = json.loads(message)
            # Dạng combined stream: {"stream": "btcusdt@aggTrade", "data": {...}}
            data = payload.get("data", payload)

            if not isinstance(data, dict) or any(data.get(k) is None for k in REQUIRED_TRADE_FIELDS):
                # Đẩy vào DLQ nếu cấu trúc không chuẩn
                if self.producer:
                    self.producer.send_dlq(
                        DLQEvent(
                            raw_payload=message,
                            error_reason="Missing required trade fields (s, a, p, q, T)",
                            source_stream="binance_ws"
                        )
                    )
                return

            # Chuẩn hóa sang TradeEvent
            trade_event = TradeEvent.from_binance_raw(data)

            # Sequence gap detection
            sym = trade_event.symbol
            tid = trade_event.trade_id
            if sym in self._last_trade_ids:
                expected_tid = self._last_trade_ids[sym] + 1
                if tid > expected_tid:
                    gap_len = tid - expected_tid
                    self.sequence_gaps_detected += 1
                    logger.warning(
                        f"[SEQUENCE GAP DETECTED] {sym}: expected trade_id={expected_tid}, got {tid} (missing {gap_len} trades). Flagged for Batch/REST backfill."
                    )
                    # Tự động bù đắp qua REST API nếu gap nằm trong giới hạn khả thi
                    # Khoảng thiếu vượt trần vẫn bù phần đầu; phần còn lại do Batch Layer xử lý
                    if self.enable_auto_backfill and self.producer:
                        self._backfill_executor.submit(
                            self._async_backfill_gap, sym, expected_tid, min(gap_len, MAX_BACKFILL_TRADES)
                        )

            self._last_trade_ids[sym] = max(self._last_trade_ids.get(sym, 0), tid)

            # Chạy qua module Fault Injector (nếu có cấu hình)
            events_to_send = self.fault_injector.process_event(trade_event)

            # Đẩy vào Kafka
            if self.producer:
                for evt in events_to_send:
                    self.producer.send_trade(evt)
            self._count_published(len(events_to_send))

            if self.total_messages_received % 100 == 0:
                logger.info(f"Đã xử lý {self.total_messages_received} ticks | Đã phát {self.total_events_published} events vào Kafka.")

        except json.JSONDecodeError as jde:
            logger.error(f"Lỗi JSON Decode: {jde}")
            if self.producer:
                self.producer.send_dlq(
                    DLQEvent(
                        raw_payload=message,
                        error_reason=f"JSONDecodeError: {str(jde)}",
                        source_stream="binance_ws"
                    )
                )
        except Exception as ex:
            logger.error(f"Lỗi trong quá trình xử lý tick: {ex}")

    def on_error(self, ws, error):
        """Xử lý lỗi kết nối WebSocket."""
        logger.error(f"WebSocket Error: {error}")

    def on_close(self, ws, close_status_code, close_msg):
        """Xử lý khi đóng kết nối WebSocket."""
        logger.warning(f"WebSocket đóng kết nối (code={close_status_code}, msg={close_msg}). Sẵn sàng kết nối lại...")

    def on_open(self, ws):
        """Xử lý khi mở kết nối WebSocket thành công."""
        self._opened = True
        logger.info(f"Kết nối Binance WebSocket thành công cho {len(self.symbols)} pairs!")

    def _async_backfill_gap(self, symbol: str, from_id: int, limit: int) -> None:
        """Tự động gọi Binance REST API bù đắp các trade bị thiếu vào Kafka khi có sequence gap.

        Args:
            symbol (str): Cặp giao dịch bị thiếu.
            from_id (int): aggTrade ID đầu tiên bị thiếu.
            limit (int): Tổng số trade cần bù (được chia trang BACKFILL_PAGE_SIZE).
        """
        url = f"{config.binance.rest_url}/api/v3/aggTrades"
        end_id = from_id + limit  # nửa mở [from_id, end_id)
        next_id = from_id
        published = 0
        max_retries = 3
        while next_id < end_id:
            params = {"symbol": symbol, "fromId": next_id, "limit": min(end_id - next_id, BACKFILL_PAGE_SIZE)}
            raw_trades = None
            for attempt in range(1, max_retries + 1):
                try:
                    resp = requests.get(url, params=params, timeout=5)
                    if resp.status_code in (429, 418):
                        retry_after = int(resp.headers.get("Retry-After", 2 ** attempt))
                        logger.warning(
                            f"Binance REST rate-limit (HTTP {resp.status_code}) khi backfill {symbol}. "
                            f"Đợi {retry_after}s (lần {attempt}/{max_retries})..."
                        )
                        time.sleep(min(retry_after, 30))
                        continue
                    if resp.status_code == 200:
                        raw_trades = resp.json()
                    else:
                        logger.warning(
                            f"Auto-backfill dừng cho {symbol} (từ ID {next_id}): Binance trả HTTP {resp.status_code}, "
                            f"không thử lại. Khoảng thiếu sẽ do Batch Layer xử lý."
                        )
                    break
                except Exception as e:
                    if attempt == max_retries:
                        logger.warning(f"Auto-backfill thất bại cho {symbol} (từ ID {next_id}): {e}")
                    else:
                        time.sleep(attempt)
            if not raw_trades:
                break

            last_id = None
            for item in raw_trades:
                agg_tid = item.get("a", item.get("t", next_id))
                if agg_tid >= end_id:
                    break
                trade_dict = {
                    "s": symbol,
                    "a": agg_tid,
                    "p": item.get("p"),
                    "q": item.get("q"),
                    "T": item.get("T"),
                    "m": item.get("m", False),
                    "t": agg_tid,
                }
                te = TradeEvent.from_binance_raw(trade_dict)
                if self.producer:
                    self.producer.send_trade(te)
                    published += 1
                last_id = agg_tid
            # Không tiến được (trang rỗng/đã vượt khoảng thiếu) hoặc trang chưa đầy (đã chạm dữ liệu mới nhất)
            if last_id is None or len(raw_trades) < params["limit"]:
                break
            next_id = last_id + 1

        if published > 0:
            self._count_published(published)
            logger.info(
                f"✓ [AUTO-BACKFILL SUCCESS] Đã bù đắp {published} trades cho {symbol} (từ ID {from_id})."
            )

    def start_streaming(self):
        """Bắt đầu vòng lặp thu thập dữ liệu với cơ chế Auto-reconnect."""
        if not self.producer:
            self.producer = ResilientKafkaProducer()

        retry_count = 0
        try:
            while True:
                self._opened = False
                try:
                    ws_url = self.build_ws_url()
                    self.ws = websocket.WebSocketApp(
                        ws_url,
                        on_open=self.on_open,
                        on_message=self.on_message,
                        on_error=self.on_error,
                        on_close=self.on_close
                    )
                    logger.info("Bắt đầu lắng nghe dòng sự kiện giao dịch trực tiếp...")
                    # run_forever() nuốt lỗi kết nối và chỉ trả về bool, nên backoff phải nằm ngoài nó
                    errored = self.ws.run_forever(ping_interval=30, ping_timeout=10)
                    reason = "lỗi kết nối" if errored else "đóng kết nối"
                except KeyboardInterrupt:
                    raise
                except Exception as e:
                    reason = str(e)
                finally:
                    if self.producer:
                        self.producer.flush()
                # Chỉ reset backoff khi phiên trước đã mở thành công
                retry_count = 0 if self._opened else retry_count + 1
                wait_sec = min(2 ** retry_count, 60)
                logger.error(f"Mất kết nối WebSocket ({reason}). Thử lại sau {wait_sec} giây...")
                time.sleep(wait_sec)
        except KeyboardInterrupt:
            logger.info("Nhận tín hiệu dừng từ người dùng.")
        finally:
            # Chờ các luồng backfill gửi xong trước khi flush lần cuối
            self._backfill_executor.shutdown(wait=True)
            if self.producer:
                # Phát nốt các sự kiện out-of-order đang bị FaultInjector giữ lại
                for evt in self.fault_injector.drain_pending():
                    self.producer.send_trade(evt)
                    self._count_published(1)
                self.producer.flush()
