from abc import abstractmethod
from collections import defaultdict
import logging
import os
import pickle
import struct
from typing import Dict, Generic, List, Tuple

from common.utils import K, V, PartitionFactory, shuffle_data_path, shuffle_index_path
from shuffle.shuffle_block_reader import BlockId, ShuffleBlockReader
from spark_config import SparkConfig


log: logging.Logger = logging.getLogger(__name__)

class Task(Generic[K, V]):

    def __init__(self, id: int, stage: int, spark_config: SparkConfig):
        super().__init__()
        self.spark_config = spark_config
        self.partitioner_type = spark_config.partitioner
        self.num_partitions = spark_config.partitions
        self.id = id
        self.stage = stage
        self.partitioner = PartitionFactory.get_partitioner(self.partitioner_type, self.num_partitions)
        os.makedirs(os.path.join(self.spark_config.out_dir, str(self.stage)), exist_ok=True)
    

    @abstractmethod
    def execute(self, records: List[Tuple[K, V]]):
        pass


class MapTask(Task):

    def __init__(self, id: int, stage: int, spark_config: SparkConfig):
        super().__init__(id, stage, spark_config)

    def execute(self, records):
        buckets: Dict[int, List[Tuple[K, V]]] = defaultdict(list)
        
        log.info(f"Map {self.id} got records: {len(records)}")
        for k, v in records:
            p = self.partitioner.partition(k)
            buckets[p].append((k, v))

        data_path = shuffle_data_path(self.spark_config.out_dir, self.stage, self.id)
        index_path = shuffle_index_path(self.spark_config.out_dir, self.stage, self.id)


        offsets = []
        offset = 0

        with open(data_path, "wb") as data_file:
            for p in range(self.partitioner.num_partitions):
                offsets.append(offset)
                for record in buckets[p]:
                    blob = pickle.dumps(record)
                    data_file.write(struct.pack("I", len(blob)))
                    data_file.write(blob)
                    offset += 4 + len(blob)
            offsets.append(offset)

        with open(index_path, "wb") as index_file:
            for off in offsets:
                index_file.write(struct.pack("Q", off))

        log.info(f"Map {self.id} wrote shuffle files")


class ReduceTask(Generic[K, V]):

    def __init__(self, id: int, num_maps: int, stage: int, spark_config):
        self.reduce_id = id
        self.stage = stage
        self.spark_config = spark_config
        self.out_dir = spark_config.out_dir
        self.num_maps = num_maps
        self.reader = ShuffleBlockReader(self.spark_config, self.stage)
    
    def execute(self):

        result = []

        for map_id in range(self.num_maps):
            block = self.reader.read_block(BlockId(map_id, self.reduce_id))
            log.info(f"Reduce {self.reduce_id} got from map {map_id}: {block}")
            result.extend(block)
        
        return result


        


        
        
