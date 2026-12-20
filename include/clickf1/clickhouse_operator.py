"""Deferrable ClickHouseOperator extending SQLExecuteQueryOperator."""

import asyncio
from collections.abc import AsyncIterator, Mapping
from typing import Any

import structlog
from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
from airflow.providers.clickhousedb.hooks.clickhouse import ClickHouseHook
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.triggers.base import BaseTrigger, TriggerEvent

_log = structlog.get_logger(component="clickf1.clickhouse")


class ClickHouseQueryTrigger(BaseTrigger):
    """Non-blocking trigger running ClickHouse statements via ClickHouseHook."""

    def __init__(
        self,
        *,
        sql: list[str],
        conn_id: str,
        database: str | None = None,
        parameters: dict[str, Any] | None = None,
    ) -> None:
        super().__init__()
        self.sql = sql
        self.conn_id = conn_id
        self.database = database
        self.parameters = parameters

    def serialize(self) -> tuple[str, dict[str, Any]]:
        classpath = f"{type(self).__module__}.{type(self).__qualname__}"
        kwargs = {
            "sql": self.sql,
            "conn_id": self.conn_id,
            "database": self.database,
            "parameters": self.parameters,
        }
        return classpath, kwargs

    async def run(self) -> AsyncIterator[TriggerEvent]:
        hook = ClickHouseHook(clickhouse_conn_id=self.conn_id, database=self.database)
        with await asyncio.to_thread(hook.get_client) as client:
            summaries = [
                (
                    await asyncio.to_thread(
                        client.command, statement, parameters=self.parameters
                    )
                ).summary
                for statement in self.sql
            ]
        yield TriggerEvent(summaries)


class ClickHouseOperator(SQLExecuteQueryOperator):
    """Deferrable SQLExecuteQueryOperator for ClickHouse with X-ClickHouse-Summary metrics."""

    def __init__(
        self,
        *,
        deferrable: bool = True,
        aws_conn_id: str | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.deferrable = deferrable
        self.aws_conn_id = aws_conn_id
        self._last_summary: dict[str, Any] | None = None

    def execute(self, context: Any) -> Any:
        parameters = dict(self.parameters) if self.parameters else {}
        if self.aws_conn_id:
            credentials = AwsBaseHook(aws_conn_id=self.aws_conn_id).get_credentials()
            parameters |= {
                "ak": credentials.access_key,
                "sk": credentials.secret_key,
                "st": credentials.token or "",
            }
        self.parameters = parameters or None
        if not self.deferrable:
            result = super().execute(context)
            return result
        statements = [self.sql] if isinstance(self.sql, str) else list(self.sql)
        trigger = ClickHouseQueryTrigger(
            sql=statements,
            conn_id=self.conn_id,
            database=self.database,
            parameters=self.parameters,
        )
        self.defer(trigger=trigger, method_name="execute_complete")

    def execute_complete(self, context: Any, event: list[Mapping[str, str]]) -> dict[str, Any]:
        summary = _summarize(event, self.task_id)
        self._last_summary = summary
        log_fields = {key: value for key, value in summary.items() if key != "statements"}
        _log.info("clickhouse.execution.summary", **log_fields)
        return summary

    def get_openlineage_facets_on_start(self) -> Any:
        from include.clickf1.lineage import build_clickhouse_operator_lineage

        statements = [self.sql] if isinstance(self.sql, str) else list(self.sql)
        return build_clickhouse_operator_lineage(
            statements=statements,
            parameters=self.parameters,
            conn_id=self.conn_id,
            database=self.database,
        )

    def get_openlineage_facets_on_complete(self, task_instance: Any) -> Any:
        from include.clickf1.lineage import build_clickhouse_operator_lineage

        statements = [self.sql] if isinstance(self.sql, str) else list(self.sql)
        return build_clickhouse_operator_lineage(
            statements=statements,
            parameters=self.parameters,
            conn_id=self.conn_id,
            database=self.database,
            execution_summary=self._last_summary,
        )


def _summarize(summaries: list[Mapping[str, str]], task_id: str) -> dict[str, Any]:
    statements = [
        {
            "query_id": entry["query_id"],
            "read_rows": int(entry["read_rows"]),
            "read_bytes": int(entry["read_bytes"]),
            "written_rows": int(entry["written_rows"]),
            "written_bytes": int(entry["written_bytes"]),
            "elapsed_ms": round(int(entry["elapsed_ns"]) / 1_000_000, 3),
        }
        for entry in summaries
    ]
    summary = {
        "task_id": task_id,
        "statement_count": len(statements),
        "read_rows": sum(statement["read_rows"] for statement in statements),
        "written_rows": sum(statement["written_rows"] for statement in statements),
        "elapsed_ms": round(sum(statement["elapsed_ms"] for statement in statements), 3),
        "statements": statements,
    }
    return summary
