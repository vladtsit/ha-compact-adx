"""Runtime worker for Compact ADX."""

from __future__ import annotations

import asyncio
import logging
import sqlite3
from collections.abc import Callable
from datetime import UTC, datetime
from time import monotonic
from typing import Any

from homeassistant.components.persistent_notification import (
    async_create,
    async_dismiss,
)
from homeassistant.config_entries import ConfigEntry
from homeassistant.const import EVENT_HOMEASSISTANT_STOP, EVENT_STATE_CHANGED
from homeassistant.core import CALLBACK_TYPE, Event, HomeAssistant, State, callback
from homeassistant.helpers.start import async_at_started

from .api import CompactAdxAuthError, CompactAdxClient
from .const import DOMAIN
from .queue import DurableQueue, QueueFullError
from .recovery import annotate_initial, get_health_keys, recover, refresh_scope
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

        self.recovery_minutes = 360
        self._stopping = False
        self._removers = []
        self._started = False
        self._last_event = None
        self.recovered = 0
        self.dropped = 0
        self.gaps = 0
        self.duplicates = 0
        self.last_scan = None
        self._last_heartbeat = 0.0
        self._metrics_cache = None
        self._metrics_until = 0.0
        self._metrics_lock = asyncio.Lock()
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
        self.cursor = await self.hass.async_add_executor_job(self.queue.open_window)
        refresh_scope(self.hass, self.sampler)
        self.started_at = datetime.now(UTC)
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

        self._removers = [
            self.hass.bus.async_listen(EVENT_HOMEASSISTANT_STOP, self._shutdown),
            self.hass.bus.async_listen(
                "entity_registry_updated", self._registry_update
            ),
            self.hass.bus.async_listen(
                "device_registry_updated", self._registry_update
            ),
            async_at_started(self.hass, self._ready),
        ]

    @callback
    def _registry_update(self, event):
        if event.data.get("action") in ("create", "remove") or (
            {"labels", "device_id", "disabled_by", "entity_id"}
            & set(event.data.get("changes") or ())
        ):
            refresh_scope(self.hass, self.sampler)

    @callback
    def _ready(self, hass):
        self._started = True
        if not self._stopping:
            self._tasks.append(
                self.entry.async_create_background_task(
                    self.hass, self._recover_loop(), f"{DOMAIN} recorder recovery"
                )
            )

    def audit(self, state, **attrs):
        if len(self._buffer) >= self.max_buffer_records:
            return
        self._buffer.append(
            dict(
                entity_id="sensor.compact_adx_audit",
                state=state,
                attributes=attrs,
                last_updated=datetime.now(UTC).isoformat(),
                last_changed=None,
                context=None,
            )
        )

    async def _recover_loop(self):
        await asyncio.sleep(10)
        self._refresh_keys()
        self.audit(
            "startup",
            previous_cursor=self.cursor,
            listener_started=self.started_at.isoformat(),
            health_keys=len(self.sampler.health_keys),
            version="0.2.2",
        )
        while not self._stopping:
            try:
                n = await recover(self) if self.recovery_minutes else 0
                await self.hass.async_add_executor_job(self.queue.close_window)
                self.last_scan = datetime.now(UTC) if self.recovery_minutes else None
                self.audit(
                    "scan_complete" if self.recovery_minutes else "scan_disabled",
                    candidates=n,
                    gaps=self.gaps,
                )
                break
            except Exception as exc:
                self.gaps += 1
                self.audit("scan_failed", error=type(exc).__name__)
                _LOGGER.exception("Compact ADX Recorder recovery failed")
                await asyncio.sleep(120)

    async def _shutdown(self, event):
        await self.async_stop()

    async def async_stop(self) -> None:
        """Stop listeners, commit the buffer, and stop workers."""
        if self._stopping:
            return
        self._stopping = True
        self._accepting = False
        for unsub in self._removers[:-1] if self._started else self._removers:
            unsub()
        self._removers.clear()
        if self._listener:
            self._listener()
            self._listener = None
        self._buffer.extend(self.sampler.rollups.drain())
        self.audit("stop", dropped=self.dropped)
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
        async with self._metrics_lock:
            if monotonic() >= self._metrics_until or self._metrics_cache is None:
                self._metrics_cache = await self.hass.async_add_executor_job(
                    lambda: (
                        self.queue.count(),
                        self.queue.size_bytes(),
                        self.queue.oldest(),
                    )
                )
                self._metrics_until = monotonic() + 1
            queue_count, queue_bytes, age = self._metrics_cache
        return {
            "queued_records": queue_count + len(self._buffer),
            "queue_bytes": queue_bytes,
            "records_sent": self._records_sent,
            "last_success": self._last_success,
            "last_error": self._last_error,
            "tracked_entities": self.sampler.tracked_entities,
            "accepting_events": self._accepting,
            "last_event": self._last_event,
            "oldest": age,
            "dropped": self.dropped,
            "recovered": self.recovered,
            "last_scan": self.last_scan,
            "gaps": self.gaps,
            "duplicates": self.duplicates,
            "watched": len(self.sampler.watch),
            "health_keys": len(self.sampler.health_keys),
        }

    @callback
    def _refresh_keys(self):
        try:
            keys = get_health_keys(self.hass)
            if keys != self.sampler.health_keys:
                self.sampler.health_keys = keys
                refresh_scope(self.hass, self.sampler)
        except Exception as exc:
            _LOGGER.warning("Health code mapping unavailable: %s", type(exc).__name__)

    @callback
    def _state_changed(self, event: Event) -> None:
        if not self._accepting:
            self.dropped += 1
            return
        new_state = event.data.get("new_state")
        if not isinstance(new_state, State):
            return
        previous_keys = self.sampler.health_keys
        # A template reload can replace a device without changing the count.
        if (
            new_state.entity_id.startswith("sensor.")
            and new_state.entity_id.endswith("_sensor_health")
            and new_state.attributes.get("report")
        ):
            self._refresh_keys()
        previous = event.data.get("old_state")
        previous_state = previous if isinstance(previous, State) else None
        record = self.sampler.compact(
            new_state.entity_id,
            new_state.state,
            new_state.attributes,
            new_state.last_updated,
            previous_state.state if previous_state else None,
            previous_state.attributes if previous_state else None,
            previous_keys=previous_keys,
        )
        if record is None:
            return
        self._last_event = new_state.last_updated
        if len(self._buffer) >= self.max_buffer_records:
            self.dropped += 1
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
            if self._accepting:
                self._buffer.extend(self.sampler.rollups.drain(datetime.now(UTC)))
                if monotonic() - self._last_heartbeat > 900:
                    self.audit(
                        "heartbeat",
                        dropped=self.dropped,
                        gaps=self.gaps,
                        recovered=self.recovered,
                    )
                    self._last_heartbeat = monotonic()
            if self._buffer:
                await self._flush_buffer()

    async def _flush_buffer(self) -> None:
        async with self._flush_lock:
            if not self._buffer:
                return
            batch = list(self._buffer)
            try:
                await self.hass.async_add_executor_job(self.queue.enqueue_many, batch)
            except QueueFullError as err:
                self._accepting = False
                self._last_error = type(err).__name__
                self._show_failure_notification(
                    "The durable queue reached its configured record limit. "
                    "Ingestion is paused until older records are acknowledged."
                )
                self._notify_listeners()
                return
            except (OSError, TypeError, ValueError, sqlite3.Error) as err:
                self._last_error = type(err).__name__
                _LOGGER.error("Compact ADX queue flush failed: %s", err)
                self._show_failure_notification(
                    "Compact ADX could not persist buffered state changes. "
                    "Check the integration logs."
                )
                self._notify_listeners()
                return
            del self._buffer[: len(batch)]
            if not self._accepting and not self._stopping:
                self.gaps += 1
                self.audit("paused", dropped=self.dropped)
                self._accepting = True
                self._clear_failure_notification()
            self._notify_listeners()

    async def _ingest_loop(self) -> None:
        delay = self.retry_initial
        while True:
            await asyncio.sleep(self.flush_interval)
            try:
                ids, records, retry = await self.hass.async_add_executor_job(
                    self.queue.begin_batch, self.batch_size
                )
                if not records:
                    delay = self.retry_initial
                    continue

                count = len(records)
                if retry or any(r["attributes"].get("replayed") for r in records):
                    records = await self.client.filter_existing(records)
                if self.sampler.config.availability and self.recovery_minutes:
                    await annotate_initial(self, records)
                await self.client.ingest(records)
                await self.hass.async_add_executor_job(self.queue.commit_batch, ids)
                self.duplicates += count - len(records)
                self.recovered += sum(
                    bool(r["attributes"].get("replayed")) for r in records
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
