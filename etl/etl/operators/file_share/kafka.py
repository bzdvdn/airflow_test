import csv
from collections.abc import Sequence

from airflow.models import BaseOperator
from airflow.utils.context import Context

from etl.core.brokers.kafka.service import KafkaService
from etl.providers.file_share import file_share_config, FileShareProvider
from etl.providers.parse_configs.provider import (
    ParseConfigProvider,
    ParseConfig,
)


class FileShareKafkaOperator(BaseOperator):
    template_fields: Sequence[str] = ("user_uid", "parse_config")

    def __init__(self, user_uid: str, parse_config: dict, **kwargs):
        super().__init__(**kwargs)
        self.user_uid = user_uid
        self.parse_config = parse_config
        self._provider = FileShareProvider(self.user_uid)

    def execute(self, context: Context) -> None:
        files = self._provider.get_users_files()
        user_parse_config: ParseConfig = ParseConfigProvider.get_parse_config_by_dict(
            self.parse_config
        )
        for filepath in files:
            with open(filepath, "r") as f:
                reader = csv.DictReader(f, delimiter=user_parse_config.delimiter)
                for row in reader:
                    data = {
                        "metadata": {"user_uid": self.user_uid},
                        "value": dict(row),
                    }
                    KafkaService.produce(file_share_config.kafka_topic, data)
