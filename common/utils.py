from abc import abstractmethod
from typing import TypeVar, Generic, List, Tuple, Dict
import pickle
import os
import struct
from collections import defaultdict

K = TypeVar("K")
V = TypeVar("V")



class Partitioner(Generic[K]):

    def __init__(self, num_partitions: int):
        super().__init__()
        self.num_partitions = num_partitions
    
    @abstractmethod
    def partition(self, key: K) -> int:
        pass


class HashPartitioner(Partitioner):

    def __init__(self, num_partitions):
        super().__init__(num_partitions)
    
    def partition(self, key):
        return hash(key) % self.num_partitions
    

class PartitionFactory:

    @staticmethod
    def get_partitioner(partitioner_type: str, num_partitions: int) -> Partitioner:
        if partitioner_type == 'hash':
            return HashPartitioner(num_partitions)
        else:
            raise ValueError(f"Unknown partitioner type: {partitioner_type}")
        

def shuffle_data_path(dir: str, stage: int, task_id: int):
    return f'{dir}/{stage}/task_{task_id}.data'

def shuffle_index_path(dir: str, stage: int, task_id: int):
    return f'{dir}/{stage}/task_{task_id}.index'

def shuffle_paths(dir: str, stage: int, task_id: int)-> Tuple[str, str]:
    return shuffle_data_path(dir, stage, task_id), shuffle_index_path(dir, stage, task_id)

    