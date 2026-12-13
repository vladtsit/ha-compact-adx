"""One record per completed UTC minute for selected automation executions."""

from datetime import UTC

DEFAULT_ROLLUPS = ()


class Rollups:
    def __init__(self):
        self.buckets = {}

    def add(self, entity, when, trigger):
        bucket = int(when.timestamp()) // 60
        item = self.buckets.setdefault(
            (bucket, entity),
            {"runs": 0, "first": trigger, "start": when.astimezone(UTC).isoformat()},
        )
        item["runs"] += 1
        item["last"] = trigger

    def drain(self, now=None):
        for key in list(self.buckets):
            minute, entity = key
            if now is not None and minute >= int(now.timestamp()) // 60:
                continue
            data = self.buckets.pop(key)
            stamp = data.pop("start")
            yield dict(
                entity_id="sensor.compact_adx_runs_" + entity.split(".", 1)[1],
                state=str(data["runs"]),
                attributes={"automation": entity, "rollup": "1m", **data},
                last_changed=None,
                last_updated=stamp,
                context=None,
            )
