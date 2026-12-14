"""EXPERIMENT — change one value inside a controller's configuration file.

Not part of the upstream integration. It exists to answer one question on an
iHub Pro: does the device accept a `setConfigField` on objects other than the
actuators — the growth plan (``configFile.plan``) in particular?

The broker replaces the object at ``keyPath`` instead of merging it (see
actuators.py), so the write is always read-modify-write of the WHOLE object:

1. read the configuration from the device (no reply -> nothing is written);
2. copy the object at ``key_path`` and change exactly one existing value in it;
3. write the whole object back and keep the device's acknowledgement;
4. read the configuration again and report what actually changed.

Nothing here creates a field: the value to change must already exist, and it
must keep its kind (a number stays a number). The pure helpers below touch
neither Home Assistant nor the network, so they can be exercised by doubles.
"""
import asyncio
import copy

# Reading the configuration and waiting for the write acknowledgement.
READ_TIMEOUT = 6.0
ACK_TIMEOUT = 10.0
# The device needs a moment before a read shows what it just stored.
VERIFY_DELAY = 2.0


class ConfigWriteError(Exception):
    """The write was refused before anything was sent to the device.

    ``code`` names the reason for callers that show their own message.
    """

    def __init__(self, message: str, code: str = "refused") -> None:
        super().__init__(message)
        self.code = code


def config_root(reply) -> dict:
    """The ``configFile`` mapping of a getConfigFile reply ({} if absent)."""
    if not isinstance(reply, dict):
        return {}
    data = reply.get("data")
    if not isinstance(data, dict):
        return {}
    root = data.get("configFile", data)
    return root if isinstance(root, dict) else {}


def object_at(root: dict, key_path: list):
    """Deep copy of the object at ``key_path``, or None if it is not an object."""
    node = root
    for key in key_path:
        if not isinstance(node, dict) or key not in node:
            return None
        node = node[key]
    return copy.deepcopy(node) if isinstance(node, dict) else None


def _is_number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def set_existing(obj: dict, field_path: list, value):
    """Set an EXISTING scalar inside ``obj`` and return its previous value.

    ``field_path`` mixes keys and list indexes (``["stage", 0, "target",
    "humi", "targetDay"]``). Raises ConfigWriteError when the path does not
    lead to an existing scalar of the same kind as ``value``.
    """
    if not field_path:
        raise ConfigWriteError("field_path is empty")
    node = obj
    walked = []
    for step in field_path[:-1]:
        walked.append(step)
        if isinstance(node, dict) and isinstance(step, str) and step in node:
            node = node[step]
        elif (isinstance(node, list) and isinstance(step, int)
              and not isinstance(step, bool) and 0 <= step < len(node)):
            node = node[step]
        else:
            raise ConfigWriteError(f"nothing at {walked}")
    last = field_path[-1]
    if isinstance(node, dict) and isinstance(last, str) and last in node:
        old = node[last]
    elif (isinstance(node, list) and isinstance(last, int)
          and not isinstance(last, bool) and 0 <= last < len(node)):
        old = node[last]
    else:
        raise ConfigWriteError(f"nothing at {list(field_path)}")
    if isinstance(old, (dict, list)) or old is None:
        raise ConfigWriteError(f"{list(field_path)} is not a single value")
    same_kind = (
        (_is_number(old) and _is_number(value))
        or (isinstance(old, bool) and isinstance(value, bool))
        or (isinstance(old, str) and isinstance(value, str))
    )
    if not same_kind:
        raise ConfigWriteError(
            f"{list(field_path)} holds {type(old).__name__} {old!r}; "
            f"refusing to store {type(value).__name__} {value!r}"
        )
    node[last] = value
    return old


def differences(before, after, path=()) -> list[dict]:
    """Every leaf that differs between two JSON values, as path/before/after."""
    if isinstance(before, dict) and isinstance(after, dict):
        out = []
        for key in sorted(set(before) | set(after), key=str):
            out.extend(differences(before.get(key, "<absent>"),
                                   after.get(key, "<absent>"), path + (key,)))
        return out
    if isinstance(before, list) and isinstance(after, list) and len(before) == len(after):
        out = []
        for index, (old, new) in enumerate(zip(before, after)):
            out.extend(differences(old, new, path + (index,)))
        return out
    if before != after:
        return [{"path": list(path), "before": before, "after": after}]
    return []


async def async_write_config_value(mqtt, serial: str, model: str, key_path: list,
                                   field_path: list, value, rewrite_only: bool = False) -> dict:
    """Change one value (or rewrite the object unchanged) and report the outcome."""
    request = {"pid": serial}
    reply = await mqtt.request(serial, model, "getConfigFile", request, timeout=READ_TIMEOUT)
    before_root = config_root(reply)
    if not before_root:
        raise ConfigWriteError("the device did not answer the configuration read; nothing was written")
    before = object_at(before_root, key_path)
    if before is None:
        raise ConfigWriteError(f"no object at {list(key_path)} in the device configuration")

    payload_object = copy.deepcopy(before)
    old_value = None
    if not rewrite_only:
        old_value = set_existing(payload_object, field_path, value)

    command = {"pid": serial, "keyPath": list(key_path), key_path[-1]: payload_object}
    ack = await mqtt.request(serial, model, "setConfigField", command, timeout=ACK_TIMEOUT)

    await asyncio.sleep(VERIFY_DELAY)
    reply = await mqtt.request(serial, model, "getConfigFile", request, timeout=READ_TIMEOUT)
    after_root = config_root(reply)
    after = object_at(after_root, key_path) if after_root else None

    result = {
        "serial": serial,
        "key_path": list(key_path),
        "field_path": list(field_path),
        "rewrite_only": rewrite_only,
        "old_value": old_value,
        "sent_value": None if rewrite_only else value,
        "acknowledged": ack is not None,
        "ack_code": ack.get("code") if isinstance(ack, dict) else None,
        "ack_msg": ack.get("msg") if isinstance(ack, dict) else None,
        "read_back": after is not None,
    }
    if after is not None:
        # What the device holds now, against what it held and against what was sent.
        result["changed_on_device"] = differences(before, after)
        result["differs_from_sent"] = differences(payload_object, after)
        # Anything that moved OUTSIDE the written object (run state, counters…).
        outside_before = {k: v for k, v in before_root.items() if k != key_path[0]}
        outside_after = {k: v for k, v in after_root.items() if k != key_path[0]}
        result["changed_elsewhere"] = differences(outside_before, outside_after)
    return result
