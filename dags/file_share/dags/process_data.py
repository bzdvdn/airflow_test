from datetime import timedelta, datetime

from airflow import DAG
from airflow.utils.trigger_rule import TriggerRule
from airflow.decorators import task

from etl.providers.parse_configs.provider import ParseConfigProvider
from etl.operators.clickhouse.partitions import PartitionsOperator
from etl.operators.file_share.kafka import FileShareKafkaOperator
from etl.operators.file_share.load import FileShareLoadOperator
from etl.providers.file_share import file_share_config


with DAG(
    "file_share",
    default_args={
        "retries": 0,
        "retry_delay": timedelta(seconds=10),
        "max_retry_delay": timedelta(minutes=10),
        "retry_exponential_backoff": True,
    },
    description="Process file share data",
    schedule=None,
    max_active_runs=2,
    start_date=datetime(2025, 8, 1),
    catchup=False,
    tags=["file_share", "kafka", "clickhouse"],
) as dag:
    # mock adata
    @task(task_id="get_user_uids")
    def get_user_uids() -> list[str]:
        return ["first_user", "second_user"]

    @task(task_id="get_parse_configs", task_display_name="Get parse config by user_uid")
    def get_parse_configs(user_uids: list[str], **context) -> list:
        configs = {}
        for user_uid in user_uids:
            provider = ParseConfigProvider(user_uid)
            config = provider.get_parse_config()
            configs[user_uid] = config.model_dump()
        context["ti"].xcom_push(key=f"parse_configs", value=configs)
        return [
            {"user_uid": user_uid, "parse_config": parse_config}
            for user_uid, parse_config in configs.items()
        ]

    partitions = PartitionsOperator(
        task_id="partition_service",
        table_name=file_share_config.clickhouse_table,
        dag=dag,
    )

    user_ids = get_user_uids()
    parse_configs_map = get_parse_configs(user_uids=user_ids)  # type: ignore
    file_share_kafka = FileShareKafkaOperator.partial(
        task_id="file_share_kafka",
        dag=dag,
        trigger_rule=TriggerRule.ALL_DONE,
    ).expand_kwargs(parse_configs_map)
    file_share_load = FileShareLoadOperator(
        table_name=file_share_config.clickhouse_table,
        task_id="file_share_load",
        dag=dag,
    )
    user_ids >> parse_configs_map >> file_share_kafka >> [partitions >> file_share_load]  # type: ignore
