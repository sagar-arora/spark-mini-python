


from typing import Generic

from common.utils import K, V


class ShuffleBuffer(Generic[K, V]):
    def __init__(self, max_records: int):
        self.max_records = max_records
        self.data: list[tuple[int, K, V]] = []

    def add(self, partition: int, key: K, value: V) -> bool:
        self.data.append((partition, key, value))
        return len(self.data) >= self.max_records
