from pydantic import BaseModel


class FileShareConfig(BaseModel):
    kafka_topic: str = "file_share"
    kafka_consumer_group: str = "file_share_group"

    clickhouse_table: str = "requests__file_share"
    clickhouse_chunk_size: int = 20000


file_share_config = FileShareConfig()
