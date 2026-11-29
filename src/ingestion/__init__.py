"""
src/ingestion
=============
Module thu thập, chuẩn hóa và nạp dữ liệu giao dịch tiền mã hóa.
Bao gồm WebSocket Producer, Fault Injector và Kafka Producer.
"""

from .models import TradeEvent, DLQEvent
from .fault_injector import FaultInjector
from .kafka_producer import ResilientKafkaProducer
from .binance_ws import BinanceWebSocketProducer

__all__ = [
    "TradeEvent",
    "DLQEvent",
    "FaultInjector",
    "ResilientKafkaProducer",
    "BinanceWebSocketProducer",
]
