import os
import shutil
import unittest

from common.utils import shuffle_data_path, shuffle_index_path
from spark_config import SparkConfig
from task import MapTask, ReduceTask


class TaskTest(unittest.TestCase):
    def setUp(self):
        self.test_dir = "/tmp/spark_test"
        self.config = SparkConfig(
            partitions=2,
            partitioner="hash",
            out_dir=self.test_dir
        )
        # Ensure clean state
        if os.path.exists(self.test_dir):
            shutil.rmtree(self.test_dir)

    def tearDown(self):
        if os.path.exists(self.test_dir):
            shutil.rmtree(self.test_dir)

    def test_map_task1(self):
        records = [(1, 'name1'), (2, 'name2'), (3, 'name3')]
        task = MapTask(1, 0, self.config)

        task.execute(records)

        data_path = shuffle_data_path(self.config.out_dir, 0, 1)
        index_path = shuffle_index_path(self.config.out_dir, 0, 1)
        self.assertTrue(os.path.exists(data_path))
        self.assertTrue(os.path.exists(index_path))

    def test_reduce_task(self):
        records = [(1, 'name1'), (2, 'name2'), (3, 'name3')]
        # Map task 0
        task = MapTask(0, 0, self.config)
        task.execute(records)

        # Reduce task 1 (should get keys 1 and 3 because hash(1)%2=1, hash(3)%2=1)
        reduce_task = ReduceTask(1, 1, 0, self.config)
        results = reduce_task.execute()
        
        self.assertEqual(len(results), 2)
        self.assertEqual(set(r[0] for r in results), {1, 3})


    def test_reduce_task2(self):
        records = [(1, 'name1'), (2, 'name2'), (3, 'name3')]
        # Map task 0
        task1 = MapTask(0, 0, self.config)
        task1.execute(records)
        # Reduce task 1 (should get keys 1 and 3 because hash(1)%2=1, hash(3)%2=1)
        reduce_task1 = ReduceTask(1, 1, 0, self.config)
        results1 = reduce_task1.execute()

        self.assertEqual(len(results1), 2)
        self.assertEqual(set(r[0] for r in results1), {1, 3})

        reduce_task2 = ReduceTask(0, 1, 0, self.config)
        results2 = reduce_task2.execute()
        self.assertEqual(len(results2), 1)
        self.assertEqual(set(r[0] for r in results2), {2})



if __name__ == '__main__':
    unittest.main()
