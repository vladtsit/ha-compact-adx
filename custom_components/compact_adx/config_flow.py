"""Config flow for Compact ADX."""

from __future__ import annotations

import hashlib
from collections.abc import Mapping
from typing import Any

import voluptuous as vol
from homeassistant.config_entries import ConfigFlow, ConfigFlowResult, OptionsFlow
from homeassistant.const import CONF_NAME
from homeassistant.core import callback
from homeassistant.helpers.aiohttp_client import async_get_clientsession
from homeassistant.helpers.selector import (
    TextSelector,
    TextSelectorConfig,
    TextSelectorType,
)

from .api import CompactAdxAuthError, CompactAdxClient, CompactAdxIngestError
from .const import (
    CONF_ATTRIBUTES,
    CONF_AVAILABILITY,
    CONF_BATCH_SIZE,
    CONF_CLIENT_ID,
    CONF_CLIENT_SECRET,
    CONF_CLUSTER_URI,
    CONF_DATABASE,
    CONF_EXCLUDE_DOMAINS,
    CONF_EXCLUDE_ENTITIES,
    CONF_EXCLUDE_ENTITY_GLOBS,
    CONF_FLUSH_INTERVAL,
    CONF_INCLUDE_DOMAINS,
    CONF_INCLUDE_ENTITY_GLOBS,
    CONF_MAPPING,
    CONF_MAX_BUFFER_RECORDS,
    CONF_MAX_QUEUE_RECORDS,
    CONF_RECOVERY,
    CONF_RETRY_INITIAL,
    CONF_RETRY_MAX,
    CONF_ROLLUPS,
    CONF_SAMPLE_INTERVAL,
    CONF_SITE,
    CONF_TABLE,
    CONF_TENANT_ID,
    DEFAULT_ATTRIBUTES,
    DEFAULT_BATCH_SIZE,
    DEFAULT_EXCLUDE_ENTITIES,
    DEFAULT_EXCLUDE_ENTITY_GLOBS,
    DEFAULT_FLUSH_INTERVAL,
    DEFAULT_MAPPING,
    DEFAULT_MAX_BUFFER_RECORDS,
    DEFAULT_MAX_QUEUE_RECORDS,
    DEFAULT_RECOVERY,
    DEFAULT_RETRY_INITIAL,
    DEFAULT_RETRY_MAX,
    DEFAULT_SAMPLE_INTERVAL,
    DEFAULT_TABLE,
    DOMAIN,
)
from .rollup import DEFAULT_ROLLUPS

USER_SCHEMA = vol.Schema(
    {
        vol.Required(CONF_NAME): str,
        vol.Required(CONF_CLUSTER_URI): str,
        vol.Required(CONF_DATABASE): str,
        vol.Required(CONF_TABLE, default=DEFAULT_TABLE): str,
        vol.Required(CONF_MAPPING, default=DEFAULT_MAPPING): str,
        vol.Required(CONF_TENANT_ID): str,
        vol.Required(CONF_CLIENT_ID): str,
        vol.Required(CONF_CLIENT_SECRET): TextSelector(
            TextSelectorConfig(type=TextSelectorType.PASSWORD)
        ),
        vol.Required(CONF_SITE): str,
    }
)


def _options_schema(defaults: Mapping[str, Any] | None = None) -> vol.Schema:
    defaults = defaults or {}
    return vol.Schema(
        {
            vol.Required(
                CONF_AVAILABILITY, default=defaults.get(CONF_AVAILABILITY, True)
            ): bool,
            vol.Required(
                CONF_RECOVERY, default=defaults.get(CONF_RECOVERY, DEFAULT_RECOVERY)
            ): vol.All(vol.Coerce(int), vol.Range(min=0, max=1440)),
            vol.Optional(
                CONF_ROLLUPS,
                default=defaults.get(CONF_ROLLUPS, ", ".join(DEFAULT_ROLLUPS)),
            ): str,
            vol.Optional(
                CONF_SAMPLE_INTERVAL,
                default=defaults.get(CONF_SAMPLE_INTERVAL, DEFAULT_SAMPLE_INTERVAL),
            ): vol.All(vol.Coerce(int), vol.Range(min=1, max=86_400)),
            vol.Optional(
                CONF_FLUSH_INTERVAL,
                default=defaults.get(CONF_FLUSH_INTERVAL, DEFAULT_FLUSH_INTERVAL),
            ): vol.All(vol.Coerce(int), vol.Range(min=1, max=3_600)),
            vol.Optional(
                CONF_BATCH_SIZE,
                default=defaults.get(CONF_BATCH_SIZE, DEFAULT_BATCH_SIZE),
            ): vol.All(vol.Coerce(int), vol.Range(min=1, max=2_000)),
            vol.Optional(
                CONF_MAX_QUEUE_RECORDS,
                default=defaults.get(CONF_MAX_QUEUE_RECORDS, DEFAULT_MAX_QUEUE_RECORDS),
            ): vol.All(vol.Coerce(int), vol.Range(min=100, max=1_000_000)),
            vol.Optional(
                CONF_MAX_BUFFER_RECORDS,
                default=defaults.get(
                    CONF_MAX_BUFFER_RECORDS, DEFAULT_MAX_BUFFER_RECORDS
                ),
            ): vol.All(vol.Coerce(int), vol.Range(min=100, max=50_000)),
            vol.Optional(
                CONF_RETRY_INITIAL,
                default=defaults.get(CONF_RETRY_INITIAL, DEFAULT_RETRY_INITIAL),
            ): vol.All(vol.Coerce(int), vol.Range(min=1, max=300)),
            vol.Optional(
                CONF_RETRY_MAX,
                default=defaults.get(CONF_RETRY_MAX, DEFAULT_RETRY_MAX),
            ): vol.All(vol.Coerce(int), vol.Range(min=5, max=3_600)),
            vol.Optional(
                CONF_INCLUDE_DOMAINS,
                default=defaults.get(CONF_INCLUDE_DOMAINS, ""),
            ): str,
            vol.Optional(
                CONF_EXCLUDE_DOMAINS,
                default=defaults.get(CONF_EXCLUDE_DOMAINS, ""),
            ): str,
            vol.Optional(
                CONF_INCLUDE_ENTITY_GLOBS,
                default=defaults.get(CONF_INCLUDE_ENTITY_GLOBS, ""),
            ): str,
            vol.Optional(
                CONF_EXCLUDE_ENTITY_GLOBS,
                default=defaults.get(
                    CONF_EXCLUDE_ENTITY_GLOBS,
                    ", ".join(DEFAULT_EXCLUDE_ENTITY_GLOBS),
                ),
            ): str,
            vol.Optional(
                CONF_EXCLUDE_ENTITIES,
                default=defaults.get(
                    CONF_EXCLUDE_ENTITIES, ", ".join(DEFAULT_EXCLUDE_ENTITIES)
                ),
            ): str,
            vol.Optional(
                CONF_ATTRIBUTES,
                default=defaults.get(CONF_ATTRIBUTES, ", ".join(DEFAULT_ATTRIBUTES)),
            ): str,
        }
    )


class CompactAdxConfigFlow(ConfigFlow, domain=DOMAIN):
    """Handle Compact ADX config entries."""

    VERSION = 1

    async def async_step_user(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Configure one Kusto destination."""
        errors: dict[str, str] = {}
        if user_input is not None:
            client = self._client_from_data(user_input)
            try:
                await client.validate_connection()
            except CompactAdxAuthError:
                errors["base"] = "invalid_auth"
            except CompactAdxIngestError:
                errors["base"] = "cannot_connect"

            if not errors:
                unique_id = hashlib.sha256(
                    (f"{client.cluster_uri}|{client.database}|{client.table}").encode()
                ).hexdigest()[:24]
                await self.async_set_unique_id(unique_id)
                self._abort_if_unique_id_configured()
                return self.async_create_entry(
                    title=user_input[CONF_NAME],
                    data=user_input,
                    options={},
                )

        return self.async_show_form(
            step_id="user", data_schema=USER_SCHEMA, errors=errors
        )

    async def async_step_reauth(
        self, entry_data: Mapping[str, Any]
    ) -> ConfigFlowResult:
        """Handle credential refresh."""
        return await self.async_step_reauth_confirm()

    async def async_step_reauth_confirm(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Collect replacement credentials."""
        entry = self._get_reauth_entry()
        errors: dict[str, str] = {}
        if user_input is not None:
            client = self._client_from_data({**entry.data, **user_input})
            try:
                await client.validate_connection()
            except CompactAdxAuthError:
                errors["base"] = "invalid_auth"
            except CompactAdxIngestError:
                errors["base"] = "cannot_connect"
            else:
                return self.async_update_reload_and_abort(
                    entry, data_updates=user_input
                )

        return self.async_show_form(
            step_id="reauth_confirm",
            data_schema=vol.Schema(
                {
                    vol.Required(
                        CONF_TENANT_ID, default=entry.data[CONF_TENANT_ID]
                    ): str,
                    vol.Required(
                        CONF_CLIENT_ID, default=entry.data[CONF_CLIENT_ID]
                    ): str,
                    vol.Required(CONF_CLIENT_SECRET): TextSelector(
                        TextSelectorConfig(type=TextSelectorType.PASSWORD)
                    ),
                }
            ),
            errors=errors,
        )

    async def async_step_reconfigure(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Update the stored Entra application credentials."""
        entry = self._get_reconfigure_entry()
        errors: dict[str, str] = {}
        if user_input is not None:
            client = self._client_from_data({**entry.data, **user_input})
            try:
                await client.validate_connection()
            except CompactAdxAuthError:
                errors["base"] = "invalid_auth"
            except CompactAdxIngestError:
                errors["base"] = "cannot_connect"
            else:
                return self.async_update_reload_and_abort(
                    entry, data_updates=user_input
                )

        schema = vol.Schema(
            {
                vol.Required(CONF_TENANT_ID): str,
                vol.Required(CONF_CLIENT_ID): str,
                vol.Required(CONF_CLIENT_SECRET): TextSelector(
                    TextSelectorConfig(type=TextSelectorType.PASSWORD)
                ),
            }
        )
        return self.async_show_form(
            step_id="reconfigure",
            data_schema=self.add_suggested_values_to_schema(
                schema,
                user_input
                or {
                    CONF_TENANT_ID: entry.data[CONF_TENANT_ID],
                    CONF_CLIENT_ID: entry.data[CONF_CLIENT_ID],
                },
            ),
            errors=errors,
        )

    @staticmethod
    @callback
    def async_get_options_flow(config_entry):
        """Create the options flow."""
        return CompactAdxOptionsFlow()

    def _client_from_data(self, data: Mapping[str, Any]) -> CompactAdxClient:
        return CompactAdxClient(
            async_get_clientsession(self.hass),
            data[CONF_CLUSTER_URI],
            data[CONF_DATABASE],
            data[CONF_TABLE],
            data[CONF_MAPPING],
            data[CONF_TENANT_ID],
            data[CONF_CLIENT_ID],
            data[CONF_CLIENT_SECRET],
        )


class CompactAdxOptionsFlow(OptionsFlow):
    """Configure compaction and queue behavior."""

    async def async_step_init(
        self, user_input: dict[str, Any] | None = None
    ) -> ConfigFlowResult:
        """Show or save options."""
        if user_input is not None:
            return self.async_create_entry(title="", data=user_input)
        return self.async_show_form(
            step_id="init",
            data_schema=_options_schema(self.config_entry.options),
        )
