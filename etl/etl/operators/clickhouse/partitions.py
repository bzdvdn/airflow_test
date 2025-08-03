from airflow.models import BaseOperator
from airflow.utils.context import Context

from etl.core.dbs.clickhouse.service import ClickhouseService


class PartitionsOperator(BaseOperator):
    template_fields = ("_table_name",)

    def __init__(self, table_name: str, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._table_name = table_name

    def execute(self, context: Context) -> list[str]:
        return ClickhouseService(self._table_name).get_partitions()
