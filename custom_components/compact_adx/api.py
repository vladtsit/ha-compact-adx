"""Minimal Azure Data Explorer REST client."""

from __future__ import annotations

import json
from collections.abc import Mapping
from datetime import UTC, datetime
from time import monotonic
from typing import Any

from aiohttp import ClientError, ClientSession, ClientTimeout

from .const import HTTP_TIMEOUT_SECONDS, TOKEN_SAFETY_MARGIN_SECONDS


class CompactAdxError(Exception):
    """Base Kusto client error."""


class CompactAdxAuthError(CompactAdxError):
    """AAD authentication failed."""


class CompactAdxIngestError(CompactAdxError):
    """Kusto ingestion failed."""


class CompactAdxClient:
    """Small, dependency-free Kusto REST client."""

    def __init__(
        self,
        session: ClientSession,
        cluster_uri: str,
        database: str,
        table: str,
        mapping: str,
        tenant_id: str,
        client_id: str,
        client_secret: str,
    ) -> None:
        uri = cluster_uri.rstrip("/")
        if uri.startswith("https://ingest-"):
            uri = "https://" + uri.removeprefix("https://ingest-")
        self.cluster_uri = uri
        self.database = database
        self.table = table
        self.mapping = mapping
        self.tenant_id = tenant_id
        self.client_id = client_id
        self.client_secret = client_secret
        self.session = session
        self._token = ""
        self._token_expires_at = 0.0

    async def validate_connection(self) -> None:
        """Verify the table exists and the application has Viewer rights."""
        token = await self._get_token()
        response = await self._post(
            f"{self.cluster_uri}/v1/rest/query",
            {"db": self.database, "csl": f"{self._quoted_table()} | take 0"},
            token,
        )
        self._raise_kusto_response(response)

    async def ingest(self, records: list[dict[str, Any]]) -> None:
        """Ingest a batch through the cluster management endpoint."""
        if not records:
            return
        token = await self._get_token()
        command = self.build_ingest_command(records)
        response = await self._post(
            f"{self.cluster_uri}/v1/rest/mgmt",
            {"db": self.database, "csl": command},
            token,
        )
        self._raise_kusto_response(response, require_ingestion_result=True)

    @staticmethod
    def event_key(row):
        return (
            row["entity_id"],
            datetime.fromisoformat(row["last_updated"]).astimezone(UTC),
            row["state"],
        )

    async def filter_existing(self, records):
        """Check ambiguous deliveries and replay against the existing ADX table."""
        if not records:
            return []
        if len(records) > 200:
            result = []
            for i in range(0, len(records), 200):
                result.extend(await self.filter_existing(records[i : i + 200]))
            return result
        indexed = {self.event_key(r): r for r in records}
        stamps = [k[1] for k in indexed]
        start = min(stamps).isoformat()
        stop = max(stamps).isoformat()
        entities = json.dumps(sorted({k[0] for k in indexed}))
        times = json.dumps(sorted({k.isoformat() for k in stamps}))
        query = (
            f"let times=print a=dynamic({times}) "
            "| mv-expand a | project t=todatetime(a); "
            f"{self._quoted_table()} | where last_updated "
            f"between (datetime({start}) .. datetime({stop})) "
            f"| where entity_id in (dynamic({entities})) and last_updated in (times) "
            "| project entity_id,last_updated,state"
        )
        response = await self._post(
            f"{self.cluster_uri}/v1/rest/query",
            {"db": self.database, "csl": query},
            await self._get_token(),
        )
        self._raise_kusto_response(response)
        for table in response.get("Tables", []):
            if [x["ColumnName"] for x in table.get("Columns", [])] == [
                "entity_id",
                "last_updated",
                "state",
            ]:
                for entity, stamp, state in table.get("Rows", []):
                    indexed.pop(
                        (entity, datetime.fromisoformat(stamp).astimezone(UTC), state),
                        None,
                    )
                return list(indexed.values())
        raise CompactAdxIngestError("Missing duplicate check result")

    def build_ingest_command(self, records: list[dict[str, Any]]) -> str:
        """Build one multijson management command for a batch."""
        rows = "\n".join(
            json.dumps(record, separators=(",", ":"), ensure_ascii=False)
            for record in records
        )
        return (
            f".ingest inline into table {self._quoted_table()} "
            f'with (format="multijson", '
            f'ingestionMappingReference="{self._escape_double(self.mapping)}") <|\n'
            f"{rows}\n"
        )

    async def _get_token(self) -> str:
        now = monotonic()
        if self._token and now < self._token_expires_at - TOKEN_SAFETY_MARGIN_SECONDS:
            return self._token

        try:
            async with self.session.post(
                f"https://login.microsoftonline.com/{self.tenant_id}/oauth2/v2.0/token",
                data={
                    "client_id": self.client_id,
                    "client_secret": self.client_secret,
                    "scope": f"{self.cluster_uri}/.default",
                    "grant_type": "client_credentials",
                },
                timeout=ClientTimeout(total=HTTP_TIMEOUT_SECONDS),
            ) as response:
                body = await response.json(content_type=None)
                if response.status != 200:
                    raise CompactAdxAuthError(
                        f"AAD token request failed ({response.status})"
                    )
        except (ClientError, TimeoutError) as err:
            raise CompactAdxAuthError("AAD token request failed") from err

        if not isinstance(body, dict):
            raise CompactAdxAuthError("AAD response was not a JSON object")
        token = body.get("access_token")
        if not isinstance(token, str) or not token:
            raise CompactAdxAuthError("AAD response omitted access token")
        self._token = token
        self._token_expires_at = now + int(body.get("expires_in", 3600))
        return token

    async def _post(
        self, url: str, payload: Mapping[str, Any], token: str
    ) -> dict[str, Any]:
        try:
            async with self.session.post(
                url,
                json=payload,
                headers={"Authorization": f"Bearer {token}"},
                timeout=ClientTimeout(total=HTTP_TIMEOUT_SECONDS),
            ) as response:
                body = await response.json(content_type=None)
                if response.status == 401:
                    self._token = ""
                    raise CompactAdxAuthError("Kusto rejected the access token")
                if response.status != 200:
                    raise CompactAdxIngestError(f"Kusto HTTP {response.status}")
                return body if isinstance(body, dict) else {"response": body}
        except CompactAdxError:
            raise
        except (ClientError, TimeoutError) as err:
            raise CompactAdxIngestError("Kusto request failed") from err

    @staticmethod
    def _raise_kusto_response(
        response: Mapping[str, Any], require_ingestion_result: bool = False
    ) -> None:
        exceptions = response.get("Exceptions")
        if exceptions:
            joined = "; ".join(str(item) for item in exceptions)
            raise CompactAdxIngestError(joined)
        message = str(response.get("Message") or "")
        if "BadRequest_DataCapacityLimitReached" in message:
            raise CompactAdxIngestError(message)
        acknowledged = False
        for table in response.get("Tables", ()):
            if not isinstance(table, dict):
                continue
            columns = table.get("Columns") or ()
            names = [
                str(column.get("ColumnName"))
                for column in columns
                if isinstance(column, dict)
            ]
            rows = table.get("Rows") or ()
            if "StatusCode" in names:
                for row in rows:
                    status = dict(zip(names, row, strict=False))
                    status_code = status.get("StatusCode")
                    if status_code not in (None, "", 0, "0"):
                        description = status.get("StatusDescription") or "Kusto error"
                        raise CompactAdxIngestError(str(description))
                    acknowledged = True
            elif "ExtentId" in names and rows:
                acknowledged = True
        if require_ingestion_result and not acknowledged:
            raise CompactAdxIngestError(
                "Kusto response omitted an ingestion acknowledgment"
            )

    def _quoted_table(self) -> str:
        return f"['{self._escape_single(self.table)}']"

    @staticmethod
    def _escape_single(value: str) -> str:
        return value.replace("'", "''")

    @staticmethod
    def _escape_double(value: str) -> str:
        return value.replace("\\", "\\\\").replace('"', '\\"')
