from dataclasses import dataclass

Level = tuple[int, int]  # price in ticks, quantity in steps


@dataclass(frozen=True, slots=True)
class DepthUpdate:
    symbol: str
    first_update_id: int  # U
    final_update_id: int  # u
    prev_final_update_id: int  # pu
    exch_event_ts_ms: int  # E
    exch_txn_ts_ms: int  # T
    recv_ts_ns: int
    recv_mono_ns: int
    bids: tuple[Level, ...]
    asks: tuple[Level, ...]


@dataclass(frozen=True, slots=True)
class BookSnapshot:
    symbol: str
    last_update_id: int
    recv_ts_ns: int
    bids: tuple[Level, ...]
    asks: tuple[Level, ...]
