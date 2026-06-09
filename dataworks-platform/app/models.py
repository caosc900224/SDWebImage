"""REST 请求体的 Pydantic 模型。"""
from pydantic import BaseModel, Field


class DatasourceIn(BaseModel):
    name: str
    type: str = Field(pattern="^(mysql|oracle|postgresql|oss|kafka|maxcompute)$")
    host: str
    port: int | None = None
    database: str | None = None
    username: str | None = None
    env: str = Field(default="dev", pattern="^(dev|prod)$")


class SyncTaskIn(BaseModel):
    name: str
    source_id: int
    source_table: str
    target_id: int
    target_table: str
    mode: str = Field(default="full", pattern="^(full|incremental)$")


class WorkflowIn(BaseModel):
    name: str
    owner: str = "admin"
    schedule: str = "00 02 * * *"
    description: str = ""


class NodeIn(BaseModel):
    name: str
    node_type: str = Field(default="sql", pattern="^(sql|shell|sync)$")
    content: str = ""
    upstream_names: list[str] = []


class QualityRuleIn(BaseModel):
    name: str
    table_name: str
    column_name: str = ""
    rule_type: str = Field(pattern="^(not_null|unique|row_count)$")
    threshold: float = 0
    severity: str = Field(default="warn", pattern="^(warn|block)$")
