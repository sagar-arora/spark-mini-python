


from dataclasses import dataclass
import pickle
import struct
from typing import Generic

from common.utils import K, V, shuffle_data_path, shuffle_index_path
from spark_config import SparkConfig

@dataclass
class BlockId():
    map_id: int
    reduce_id: int

class ShuffleBlockReaderIterator(Generic[K, V]):
    def __init__(self, spark_config: SparkConfig, stage: int, num_maps: int, reducer_id: int):
        self.spark_config = spark_config
        self.reducer_id = reducer_id
        self.stage = stage
        self.data_path = shuffle_data_path(self.out_dir, self.stage, self.map_id)
        self.index_path = shuffle_index_path(self.out_dir, self.stage, self.map_id)
        self.data_fp = open(self.data_path, "rb")
        self.offsets = []
        with open(self.index_path, "rb") as f:
            while True:
                chunk = f.read(8)
                if not chunk:
                    break
                self.offsets.append(struct.unpack("Q", chunk)[0])

        self.block_offset = (self.offsets[self.block_id.reduce_id], self.offsets[self.block_id.reduce_id + 1])

    def __iter__(self):
        return self

    def __next__(self):
        raise NotImplementedError("ShuffleBlockReaderIterator is not iterable")
        
class ShuffleBlockReader(Generic[K, V]):
    def __init__(self, spark_config: SparkConfig, stage: int):
        self.spark_config = spark_config
        self.out_dir = spark_config.out_dir
        self.stage = stage

    def read_block(self, block_id: BlockId):
        map_id = block_id.map_id
        reduce_id = block_id.reduce_id

        data_path = shuffle_data_path(self.out_dir, self.stage, map_id)
        index_path = shuffle_index_path(self.out_dir, self.stage, map_id)

        with open(index_path, "rb") as f:
            offsets = []
            while True:
                chunk = f.read(8)
                if not chunk:
                    break
                offsets.append(struct.unpack("Q", chunk)[0])

        start = offsets[reduce_id]
        end = offsets[reduce_id + 1]

        records = []
        with open(data_path, "rb") as f:
            f.seek(start)
            pos = start
            while pos < end:
                size = struct.unpack("I", f.read(4))[0]
                blob = f.read(size)
                records.append(pickle.loads(blob))
                pos += 4 + size

        return records