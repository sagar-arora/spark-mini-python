from pydantic import BaseModel


class SparkConfig(BaseModel):
    partitions: int = 5
    partitioner: str = 'hash'
    out_dir: str = '/tmp/spark'
    driver_port: int = 50000
    driver_host: str = 'localhost'