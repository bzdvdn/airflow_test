import os
import json

from .schemas import ParseConfig


# MOCK parseConfig provider
CONFIG_FOLDER = "/opt/mock_data/configs/"


class ParseConfigProvider(object):
    def __init__(self, user_uid: str):
        self.user_uid = user_uid

    def get_parse_config(self) -> ParseConfig:
        filepath = f"{CONFIG_FOLDER}{self.user_uid}.json"
        with open(filepath, "r") as f:
            data = json.load(f)
            config = ParseConfig(**data)
            return config

    @classmethod
    def get_parse_config_by_dict(cls, data: dict) -> ParseConfig:
        return ParseConfig(**data)
