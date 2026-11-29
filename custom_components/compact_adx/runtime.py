"""Runtime worker for Compact ADX."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from homeassistant.components.persistent_notification import (
    async_create,
    async_dismiss,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import EVENT_STATE_CHANGED
from homeassistant.core import CALLBACK_TYPE, Event, HomeAssistant, State, callback

from .api import CompactAdxAuthError, CompactAdxClient
from .const import DOMAIN
from .queue import DurableQueue, QueueFullError
from .sampler import CompactSampler

_LOGGER = logging.getLogger(__name__)


class CompactAdxRuntime:
    """Own the event listener, bounded buffer, durable queue, and worker."""

    def __init__(
        self,
        hass: HomeAssistant,
        entry: ConfigEntry,
        client: CompactAdxClient,
        queue: DurableQueue,
        sampler: CompactSampler,
        flush_interval: int,
        batch_size: int,
        max_buffer_records: int,
        retry_initial: int,
        retry_max: int,
    ) -> None:
        self.hass = hass
        self.entry = entry
        self.client = client
        self.queue = queue
        self.sampler = sampler
        self.flush_interval = flush_interval
        self.batch_size = batch_size
        self.max_buffer_records = max_buffer_records
        self.retry_initial = retry_initial
        self.retry_max = retry_max

        self._buffer: list[dict[str, Any]] = []
        self._accepting = True
        self._listener: CALLBACK_TYPE | None = None
        self._tasks: list[asyncio.Task[None]] = []
        self._listeners: list[Callable[[], None]] = []
        self._flush_lock = asyncio.Lock()
        self._records_sent = 0
        self._last_success: datetime | None = None
        self._last_error: str | None = None
        self._reauth_started = False
        self._notification_id = f"{DOMAIN}_{entry.entry_id}_failure"

    async def async_start(self) -> None:
        """Initialize storage, workers, and state listener."""
        await self.hass.async_add_executor_job(self.queue.initialize)
        self._listener = self.hass.bus.async_listen(
            EVENT_STATE_CHANGED, self._state_changed
        )
        self._tasks = [
            self.entry.async_create_background_task(
                self.hass, self._buffer_loop(), f"{DOMAIN} buffer worker"
            ),
            self.entry.async_create_background_task(
                self.hass, self._ingest_loop(), f"{DOMAIN} ingest worker"
            ),
        ]

    async def async_stop(self) -> None:
        """Stop listeners, commit the buffer, and stop workers."""
        self._accepting = False
        if self._listener:
            self._listener()
            self._listener = None
        await self._flush_buffer()
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        await self.hass.async_add_executor_job(self.queue.close)

    @callback
    def async_add_update_listener(
        self, update_callback: Callable[[], None]
    ) -> Callable[[], None]:
        """Register a diagnostics entity update callback."""
        self._listeners.append(update_callback)

        @callback
        def remove_listener() -> None:
            if update_callback in self._listeners:
                self._listeners.remove(update_callback)

        return remove_listener

    async def async_snapshot(self) -> dict[str, Any]:
        """Return one small runtime-status snapshot."""
        queue_count = await self.hass.async_add_executor_job(self.queue.count)
        queue_bytes = await self.hass.async_add_executor_job(self.queue.size_bytes)
        return {
            "queued_records": queue_count + len(self._buffer),
            "queue_bytes": queue_bytes,
            "records_sent": self._records_sent,
            "last_success": self._last_success,
            "last_error": self._last_error,
            "tracked_entities": self.sampler.tracked_entities,
            "accepting_events": self._accepting,
        }

    @callback
    def _state_changed(self, event: Event) -> None:
        if not self._accepting:
            return
        new_state = event.data.get("new_state")
        if not isinstance(new_state, State):
            return
        previous = event.data.get("old_state")
        previous_state = previous if isinstance(previous, State) else None
        record = self.sampler.compact(
            new_state.entity_id,
            new_state.state,
            new_state.attributes,
            new_state.last_updated,
            previous_state.state if previous_state else None,
            previous_state.attributes if previous_state else None,
        )
        if record is None:
            return
        if len(self._buffer) >= self.max_buffer_records:
            self._accepting = False
            self._last_error = "BufferFullError"
            self._show_failure_notification(
                "The in-memory buffer reached its limit. New state changes are "
                "paused until durable queue space becomes available."
            )
            self._notify_listeners()
            return
        self._buffer.append(record)

    async def _buffer_loop(self) -> None:
        while True:
            await asyncio.sleep(1)
            if self._buffer:
                await self._flush_buffer()

    async def _flush_buffer(self) -> None:
        async with self._flush_lock:
            if not self._buffer:
                return
            batch = list(self._buffer)
            try:
                await self.hass.async_add_executor_job(
                    self.queue.enqueue_many, batch
                )
            except QueueFullError as err:
                self._accepting = False
                self._last_error = type(err).__name__
                self._show_failure_notification(
                    "The durable queue reached its configured record limit. "
                    "Ingestion is paused until older records are acknowledged."
                )
                self._notify_listeners()
                return
            except (OSError, TypeError, ValueError) as err:
                self._last_error = type(err).__name__
                _LOGGER.error("Compact ADX queue flush failed: %s", err)
                self._show_failure_notification(
                    "Compact ADX could not persist buffered state changes. "
                    "Check the integration logs."
                )
                self._notify_listeners()
                return
            del self._buffer[: len(batch)]
            if not self._accepting:
                self._accepting = True
                self._clear_failure_notification()
            self._notify_listeners()

    async def _ingest_loop(self) -> None:
        delay = self.retry_initial
        while True:
            await asyncio.sleep(self.flush_interval)
            try:
                ids, records = await self.hass.async_add_executor_job(
                    self.queue.fetch_batch, self.batch_size
                )
                if not records:
                    delay = self.retry_initial
                    continue

                await self.client.ingest(records)
                await self.hass.async_add_executor_job(
                    self.queue.commit_batch, ids
                )
                self._records_sent += len(records)
                self._last_success = datetime.now(UTC)
                self._last_error = None
                self._reauth_started = False
                self._clear_failure_notification()
                delay = self.retry_initial
                self._notify_listeners()
            except CompactAdxAuthError as err:
                self._last_error = type(err).__name__
                self._show_failure_notification(
                    "Compact ADX authentication failed. Reauthentication is "
                    "required; queued records remain stored."
                )
                self._start_reauth()
                await asyncio.sleep(min(delay, self.retry_max))
                delay = min(delay * 2, self.retry_max)
            except (OSError, ValueError) as err:
                self._last_error = type(err).__name__
                _LOGGER.error("Compact ADX queue operation failed: %s", err)
                self._show_failure_notification(
                    "Compact ADX ingestion is deferred. Queued records remain "
                    "stored; check the integration logs."
                )
                self._notify_listeners()
                await asyncio.sleep(min(delay, self.retry_max))
                delay = min(delay * 2, self.retry_max)
            except Exception as err:
                self._last_error = type(err).__name__
                _LOGGER.error("Compact ADX ingestion deferred: %s", err)
                self._show_failure_notification(
                    "Compact ADX ingestion is deferred. Queued records remain "
                    "stored; check the integration logs."
                )
                self._notify_listeners()
                await asyncio.sleep(min(delay, self.retry_max))
                delay = min(delay * 2, self.retry_max)

    def _start_reauth(self) -> None:
        if self._reauth_started:
            return
        self._reauth_started = True
        self.entry.async_start_reauth(self.hass)

    def _notify_listeners(self) -> None:
        for update_callback in tuple(self._listeners):
            update_callback()

    @callback
    def _show_failure_notification(self, message: str) -> None:
        async_create(
            self.hass,
            message,
            title="Compact ADX ingestion needs attention",
            notification_id=self._notification_id,
        )

    @callback
    def _clear_failure_notification(self) -> None:
        async_dismiss(self.hass, self._notification_id)
