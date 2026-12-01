"""JSON encoding of the monitoring snapshot.

``None`` values are omitted, matching protobuf's absent optional fields, so
the HTTP and gRPC representations have identical content.
"""

import json
from dataclasses import fields, is_dataclass
from typing import Any, Dict

from adaptive.monitoring.snapshot import MonitoringSnapshot


def _encode(value: Any) -> Any:
    if is_dataclass(value):
        return {
            item.name: _encode(getattr(value, item.name))
            for item in fields(value)
            if getattr(value, item.name) is not None
        }
    if isinstance(value, tuple):
        return [_encode(item) for item in value]
    return value


def snapshot_to_json_dict(snapshot: MonitoringSnapshot) -> Dict[str, Any]:
    return _encode(snapshot)


def snapshot_to_json_bytes(snapshot: MonitoringSnapshot) -> bytes:
    return json.dumps(snapshot_to_json_dict(snapshot), separators=(",", ":")).encode("utf-8")
