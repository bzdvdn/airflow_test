import logging

from clickhouse_connect import get_client
from clickhouse_connect.driver import Client
from pydantic import BaseModel
from etl.core.config import ApplicationConfig

logger = logging.getLogger(__name__)

clickhouse_config = ApplicationConfig.dependencies["clickhouse"]


class ClickhouseService(object):

    def __init__(self, table_name: str):
        self._table_name = table_name
        self._client: Client = get_client(
            **clickhouse_config.connection_settings,
        )
        self._insert_settings = {"max_partitions_per_insert_block": 50000}
        self._to_insert_data: list[list] = []

    @property
    def insert_data(self) -> list[list]:
        return self._to_insert_data

    def insert(self, column_names: list):
        result = self._client.insert(
            self._table_name,
            self.insert_data,
            column_names,
            settings=self._insert_settings,
        )
        logger.info(f"{result.written_rows=}")

    def get_partitions(self) -> list[str]:
        query = f"""
            SELECT DISTINCT partition
            FROM system.parts
            WHERE
                database = '{clickhouse_config.database}'
                AND table = '{self._table_name}'
                AND active
            ORDER BY partition
        """
        result = list(row[0] for row in self._client.query(query).result_set)
        return result

    def drop_partition(self, partition_value):
        query = f"""
           ALTER TABLE {self._table_name}
           DROP PARTITION {partition_value}
        """

        return self._client.command(query)

    def delete(self, filters: list[str]):
        if not filters:
            raise ValueError("Filters are required")

        query = f"DELETE FROM {self._table_name}"
        if filters:
            query += " WHERE " + " AND ".join(filters)

        return self._client.command(query)

    def select(
        self,
        columns: list[str] | None = None,
        filters: list[str] | None = None,
    ) -> list:
        columns_string = "*" if not columns else ", ".join(columns)
        query = f"SELECT {columns_string} FROM {self._table_name}"
        if filters:
            query += " WHERE " + " AND ".join(filters)
        return list(row for row in self._client.query(query).named_results())

    def execute(self, query: str):
        return self._client.command(query)

    def flush_insert_data(self):
        self._to_insert_data = []

    def append_item_to_insert(self, item: BaseModel):
        field_values = list(item.model_dump().values())
        self._to_insert_data.append(field_values)

    def extend_items_to_insert(self, items: list[BaseModel]):
        self._to_insert_data.extend(
            [list(item.model_dump().values()) for item in items]
        )
