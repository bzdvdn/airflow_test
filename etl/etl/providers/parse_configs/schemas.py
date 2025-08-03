from pydantic import BaseModel, Field


class FieldsDefinition(BaseModel):
    entity_id: list[str] = Field(default_factory=list)
    first_name: list[str] = Field(default_factory=list)
    last_name: list[str] = Field(default_factory=list)
    email: list[str] = Field(default_factory=list)
    gender: list[str] = Field(default_factory=list)
    ip_address: list[str] = Field(default_factory=list)
    date: list[str] = Field(default_factory=list)
    message: list[str] = Field(default_factory=list)


class DateTimeConfig(BaseModel):
    day_first: bool = False


class ParseConfig(BaseModel):
    fields_definiton: FieldsDefinition
    date_time_config: DateTimeConfig
    delimiter: str = ","
