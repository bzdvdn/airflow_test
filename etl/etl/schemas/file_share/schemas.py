from datetime import date

from pydantic import BaseModel


class UserRequest(BaseModel):
    user_uid: str
    entity_id: str
    first_name: str
    last_name: str
    email: str
    date: date
    message: str
