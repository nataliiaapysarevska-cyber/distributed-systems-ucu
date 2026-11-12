from pydantic import BaseModel

class Message(BaseModel):
    message: str
    write_concern: int

class ReplicatedMessage(BaseModel):
    message: str
    sequence: int

class ReplicatedBatch(BaseModel):
    messages: list[ReplicatedMessage]

class NoQuorumError(Exception):
    pass