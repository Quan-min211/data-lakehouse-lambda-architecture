"""
fault_injector.py
=================
Module chủ động bơm các loại lỗi phân tán (Fault Injection) có kiểm soát.
Mục tiêu: Tạo Ground Truth cho các bài Benchmark định lượng (Data Quality, Deduplication, Late Events).
"""

import random
import time
from typing import List
from .models import TradeEvent
from ..utils.logger import setup_logger

logger = setup_logger("fault_injector")

# Trần bộ đệm out-of-order: vượt trần thì phát bản cũ nhất ngay để RAM không tăng vô hạn
MAX_PENDING_OUT_OF_ORDER = 1000


class FaultInjector:
    """Bộ tạo và chèn lỗi có kiểm soát cho luồng dữ liệu sự kiện giao dịch.

    Hỗ trợ 4 loại lỗi:
        1. Duplicate: Nhân đôi bản ghi giữ nguyên trade_id.
        2. Late Data: Giảm trade_time lùi lại 1-5 phút (60.000 - 300.000 ms).
        3. Out-of-Order: Đảo trật tự phát sự kiện.
        4. Schema Invalid: Giá âm, khối lượng bằng 0 hoặc thiếu trường.
    """

    def __init__(
        self,
        duplicate_rate: float = 0.0,
        late_data_rate: float = 0.0,
        out_of_order_rate: float = 0.0,
        schema_invalid_rate: float = 0.0,
        late_min_seconds: int = 60,
        late_max_seconds: int = 300
    ):
        """Khởi tạo FaultInjector với tỷ lệ tiêm lỗi cấu hình.

        Args:
            duplicate_rate (float): Tỷ lệ nhân bản lặp (0.0 đến 1.0). Ví dụ: 0.10 (10%).
            late_data_rate (float): Tỷ lệ dữ liệu đến trễ (0.0 đến 1.0).
            out_of_order_rate (float): Tỷ lệ đảo trật tự sự kiện (0.0 đến 1.0).
            schema_invalid_rate (float): Tỷ lệ bản ghi sai schema / giá âm (0.0 đến 1.0).
            late_min_seconds (int): Độ trễ tối thiểu tính bằng giây.
            late_max_seconds (int): Độ trễ tối đa tính bằng giây.
        """
        rates = (duplicate_rate, late_data_rate, out_of_order_rate, schema_invalid_rate)
        if any(r < 0 for r in rates) or sum(rates) > 1.0 + 1e-9:
            raise ValueError(f"Tỷ lệ lỗi phải >= 0 và tổng <= 1.0 (nhận {rates})")
        self.duplicate_rate = duplicate_rate
        self.late_data_rate = late_data_rate
        self.out_of_order_rate = out_of_order_rate
        self.schema_invalid_rate = schema_invalid_rate
        self.late_min_seconds = late_min_seconds
        self.late_max_seconds = late_max_seconds
        self.pending_out_of_order: List[TradeEvent] = []

    def process_event(self, event: TradeEvent) -> List[TradeEvent]:
        """Xử lý một sự kiện gốc và quyết định có chèn lỗi hay không theo ngưỡng xác suất tích lũy.

        Args:
            event (TradeEvent): Sự kiện giao dịch sạch từ sàn.

        Returns:
            List[TradeEvent]: Danh sách các sự kiện (có thể gồm bản ghi gốc + bản ghi lỗi).
        """
        results: List[TradeEvent] = []
        rand = random.random()

        # Tính ngưỡng xác suất tích lũy (Cumulative Probability Thresholds)
        # tránh hiện tượng dead branch khi dùng chung biến ngẫu nhiên rand
        p1 = self.schema_invalid_rate if self.schema_invalid_rate > 0 else 0.0
        p2 = self.late_data_rate if self.late_data_rate > 0 else 0.0
        p3 = self.out_of_order_rate if self.out_of_order_rate > 0 else 0.0
        p4 = self.duplicate_rate if self.duplicate_rate > 0 else 0.0

        t1 = p1
        t2 = t1 + p2
        t3 = t2 + p3
        t4 = t3 + p4

        # 1. Chèn lỗi Schema Invalid (Giá âm / Khối lượng 0)
        if p1 > 0 and rand < t1:
            corrupt_event = TradeEvent(
                trade_id=event.trade_id,
                symbol=event.symbol,
                price=-abs(event.price),  # Giá âm không hợp lệ
                quantity=0.0,             # Khối lượng rác
                trade_time=event.trade_time,
                is_buyer_maker=event.is_buyer_maker,
                ingestion_time=int(time.time() * 1000),
                is_injected=True,
                fault_type="schema_invalid"
            )
            results.append(corrupt_event)
            logger.debug(f"[Fault Injected] Schema Invalid on trade_id={event.trade_id}")
            return results

        # 2. Chèn lỗi Late Data (Lùi thời gian giao dịch)
        if p2 > 0 and rand < t2:
            delay_ms = random.randint(self.late_min_seconds * 1000, self.late_max_seconds * 1000)
            late_event = TradeEvent(
                trade_id=event.trade_id,
                symbol=event.symbol,
                price=event.price,
                quantity=event.quantity,
                trade_time=event.trade_time - delay_ms,  # Trễ 1 - 5 phút trong quá khứ
                is_buyer_maker=event.is_buyer_maker,
                ingestion_time=int(time.time() * 1000),
                is_injected=True,
                fault_type="late_data"
            )
            results.append(late_event)
            logger.debug(f"[Fault Injected] Late Data delay={delay_ms}ms on trade_id={event.trade_id}")
            return results

        # 3. Chèn lỗi Out-of-Order (Giữ lại và phát sau)
        if p3 > 0 and rand < t3:
            ooo_event = TradeEvent(
                trade_id=event.trade_id,
                symbol=event.symbol,
                price=event.price,
                quantity=event.quantity,
                trade_time=event.trade_time,
                is_buyer_maker=event.is_buyer_maker,
                ingestion_time=int(time.time() * 1000),
                is_injected=True,
                fault_type="out_of_order"
            )
            self.pending_out_of_order.append(ooo_event)
            logger.debug(f"[Fault Injected] Out-of-Order buffer trade_id={event.trade_id}")
            if len(self.pending_out_of_order) > MAX_PENDING_OUT_OF_ORDER:
                results.append(self.pending_out_of_order.pop(0))
            return results

        # Sự kiện bình thường
        results.append(event)

        # 4. Chèn lỗi Duplicate (Gửi kèm thêm 1 bản ghi trùng ID)
        if p4 > 0 and rand < t4:
            dup_event = TradeEvent(
                trade_id=event.trade_id,
                symbol=event.symbol,
                price=event.price,
                quantity=event.quantity,
                trade_time=event.trade_time,
                is_buyer_maker=event.is_buyer_maker,
                # Bằng ingestion_time bản gốc: tie-break của DQ giữ bản đến trước (bản sạch)
                ingestion_time=event.ingestion_time,
                is_injected=True,
                fault_type="duplicate"
            )
            results.append(dup_event)
            logger.debug(f"[Fault Injected] Duplicate emitted on trade_id={event.trade_id}")

        # Xả buffer out-of-order nếu có tích lũy
        if self.pending_out_of_order and random.random() < 0.3:
            released = self.pending_out_of_order.pop(0)
            results.append(released)

        return results

    def drain_pending(self) -> List[TradeEvent]:
        """Lấy ra toàn bộ sự kiện out-of-order còn tồn trong bộ đệm.

        Gọi hàm này khi dừng luồng thu thập để các sự kiện đang bị giữ
        vẫn được phát đi (muộn), thay vì mất hẳn cùng tiến trình.

        Returns:
            List[TradeEvent]: Các sự kiện còn tồn, theo thứ tự đã đưa vào bộ đệm.
        """
        drained = list(self.pending_out_of_order)
        self.pending_out_of_order.clear()
        if drained:
            logger.info(f"Xả {len(drained)} sự kiện out-of-order còn tồn trong bộ đệm.")
        return drained
