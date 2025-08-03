import json
import ast
from collections.abc import Sequence
from dateutil.parser import parse, parserinfo

from airflow.models import BaseOperator
from airflow.utils.context import Context

from etl.core.dbs.clickhouse.service import ClickhouseService
from etl.core.brokers.kafka.service import KafkaService
from etl.schemas.file_share.schemas import UserRequest
from etl.providers.file_share import file_share_config
from etl.providers.parse_configs.provider import (
    ParseConfigProvider,
    ParseConfig,
)


class FileShareLoadOperator(BaseOperator):
    template_fields: Sequence[str] = ("_table_name",)

    def __init__(self, table_name: str, **kwargs):
        super().__init__(**kwargs)
        self._table_name = table_name
        self._clickhouse_service = ClickhouseService(self._table_name)

    def _generate_filters(self, entity_ids: list[str], metadata: dict) -> list[str]:

        filters = [
            f"user_uid = '{metadata['user_uid']}'",
            f"entity_id IN [{', '.join(f"'{_id}'" for _id in entity_ids)}]",
        ]
        return filters

    def _delete_requests(self, entity_ids: list[str], metadata: dict) -> None:
        filters = self._generate_filters(entity_ids, metadata)

        self.log.info("delete data by: %s", filters)
        self._clickhouse_service.delete(filters)

    def _process_kafka_msg(self, msg: bytes) -> tuple[str, dict, dict]:
        payload = json.loads(msg)
        metadata = payload["metadata"]
        value = payload["value"]
        user_uid = metadata["user_uid"]
        return user_uid, metadata, value

    def _create_user_request(
        self,
        user_uid: str,
        value: dict,
        user_parse_config: ParseConfig,
    ) -> UserRequest:
        parsed_data = {}
        dt_cfg = user_parse_config.date_time_config
        pi = parserinfo(dt_cfg.day_first)
        for (
            model_field,
            data_fields_list,
        ) in user_parse_config.fields_definiton.model_dump().items():
            for field in data_fields_list:
                v = value.get(field)
                if v is not None:
                    if model_field == "date":
                        parsed_value = parse(v, parserinfo=pi)
                    else:
                        parsed_value = v
                    parsed_data[model_field] = parsed_value
                    break
        ur = UserRequest(
            user_uid=user_uid,
            **parsed_data,
        )
        return ur

    def _process_requests_map(
        self,
        requests_map: dict[str, list],
        metadata_map: dict[str, dict],
    ):
        for user_uid, requests in requests_map.items():
            metadata = metadata_map[user_uid]
            self._delete_requests([r.entity_id for r in requests], metadata=metadata)
            self._clickhouse_service.extend_items_to_insert(requests)
        column_names = list(UserRequest.model_fields.keys())
        self._clickhouse_service.insert(column_names)

    def _process_partition_to_drop(
        self,
        service_partitions: list[str],
        partitions_to_drop: set[tuple],
    ):
        for partition in service_partitions:
            if ast.literal_eval(partition) in partitions_to_drop:
                self._clickhouse_service.drop_partition(partition)

    def _get_user_parse_configs(self, context: Context) -> dict[str, ParseConfig]:
        result = {}
        parse_configs = context["ti"].xcom_pull(task_ids="get_parse_configs", key=f"parse_configs")  # type: ignore
        for user_uid, config in parse_configs.items():
            result[user_uid] = ParseConfigProvider.get_parse_config_by_dict(config)
        return result

    def execute(self, context: Context) -> None:
        kafka_service = KafkaService(
            file_share_config.kafka_consumer_group,
            file_share_config.kafka_topic,
        )

        service_partitions = context["ti"].xcom_pull(  # type: ignore
            task_ids="partition_service", key="return_value"
        )
        self.log.info(f"partiotions - {service_partitions}")
        metadata_map: dict[str, dict] = {}
        parse_config_map: dict[str, ParseConfig] = self._get_user_parse_configs(context)
        partitions_to_drop: set[tuple] = set()
        requests_map: dict[str, list] = {}

        for msg in kafka_service.read_messages():
            user_uid, metadata, value = self._process_kafka_msg(msg.value.decode())
            user_parse_config = parse_config_map[user_uid]
            metadata_map.setdefault(user_uid, metadata)

            user_request = self._create_user_request(user_uid, value, user_parse_config)
            try:
                requests_map[user_uid].append(user_request)
            except KeyError:
                requests_map[user_uid] = [user_request]

            partitions_to_drop.add((user_request.user_uid, user_request.date))

        if not requests_map:
            kafka_service.finish()
            return

        self._process_partition_to_drop(
            service_partitions=service_partitions, partitions_to_drop=partitions_to_drop
        )
        self._process_requests_map(requests_map=requests_map, metadata_map=metadata_map)

        self._clickhouse_service.flush_insert_data()
        kafka_service.finish()
