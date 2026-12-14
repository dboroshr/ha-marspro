"""Growth plan of a controller: read it, and replace it as a whole.

Not part of the upstream integration. A plan made in the Mars Pro app lives in
the controller itself (``configFile.plan``): a label, an on/off flag and a list
of stages, each with its dates and its climate targets. The controller walks
through the stages on its own.

``async_read_plan`` returns what the controller holds. ``async_write_plan``
replaces the plan with one the caller built (GrowMaster builds it from its
recipe). The write stays inside what has been seen to work on an iHub Pro:

* the controller must ALREADY hold a plan - this never creates one;
* the new plan must have the same top-level fields as the one it replaces;
* every stage is checked (dates in order, targets inside plain physical
  bounds) before anything is sent;
* the configuration is read first (no reply -> nothing is written), and the
  caller may pass the plan it last saw (``if_current``): if the controller
  holds something else by now, nothing is written;
* after the write the configuration is read again and compared with what was
  sent.

The validation helpers are pure, so they can be exercised by doubles.
"""
import asyncio
import copy
import datetime

from .config_write import (
    ACK_TIMEOUT, READ_TIMEOUT, VERIFY_DELAY, ConfigWriteError, config_root,
    differences, object_at,
)

MAX_STAGES = 16
MAX_LABEL = 32
STATE_TIMEOUT = 8.0

# (lowest, highest) a target may be, and the same for its dead band.
TARGET_BOUNDS = {
    "temp": ((10, 35), (0.5, 10)),
    "humi": ((20, 95), (1, 30)),
    "vpd": ((0.2, 3), (0.05, 1)),
    "co2": ((0, 2000), (10, 1000)),
}
REQUIRED_TARGETS = ("temp", "humi")


def _is_number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _is_int(value) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def unpack_date(value):
    """``(year << 16) | (month << 8) | day`` -> date, or None if it is not one."""
    if not _is_int(value) or value <= 0:
        return None
    try:
        return datetime.date(value >> 16, (value >> 8) & 0xFF, value & 0xFF)
    except ValueError:
        return None


def _label_problem(value, where: str):
    if not isinstance(value, str) or not value.strip():
        return f"{where}: label is missing"
    if len(value) > MAX_LABEL:
        return f"{where}: label is longer than {MAX_LABEL} characters"
    return None


def _target_problems(target, where: str) -> list[str]:
    if not isinstance(target, dict):
        return [f"{where}: target is missing"]
    problems = []
    for name, ((low, high), (band_low, band_high)) in TARGET_BOUNDS.items():
        block = target.get(name)
        if block is None:
            if name in REQUIRED_TARGETS:
                problems.append(f"{where}: target.{name} is missing")
            continue
        if not isinstance(block, dict):
            problems.append(f"{where}: target.{name} is not an object")
            continue
        for key in ("targetDay", "targetNight"):
            value = block.get(key)
            if not _is_number(value) or not low <= value <= high:
                problems.append(f"{where}: target.{name}.{key} = {value!r} is outside {low}-{high}")
        band = block.get("deadband")
        if not _is_number(band) or not band_low <= band <= band_high:
            problems.append(f"{where}: target.{name}.deadband = {band!r} is outside {band_low}-{band_high}")
    day = target.get("dayTime")
    if not isinstance(day, dict):
        problems.append(f"{where}: target.dayTime is missing")
    else:
        for key in ("startTime", "endTime"):
            value = day.get(key)
            if not _is_int(value) or not 0 <= value <= 86400:
                problems.append(f"{where}: target.dayTime.{key} = {value!r} is not a time of day in seconds")
    return problems


def plan_problems(plan) -> list[str]:
    """Everything that makes ``plan`` unfit to send; empty when it is fine."""
    if not isinstance(plan, dict):
        return ["the plan is not an object"]
    problems = []
    if plan.get("enabled") not in (0, 1) or isinstance(plan.get("enabled"), bool):
        problems.append("enabled must be 0 or 1")
    label = _label_problem(plan.get("label"), "plan")
    if label:
        problems.append(label)
    stages = plan.get("stage")
    if not isinstance(stages, list) or not stages:
        return problems + ["the plan has no stages"]
    if len(stages) > MAX_STAGES:
        return problems + [f"the plan has more than {MAX_STAGES} stages"]
    previous_end = None
    for index, stage in enumerate(stages):
        where = f"stage {index + 1}"
        if not isinstance(stage, dict):
            problems.append(f"{where}: not an object")
            previous_end = None
            continue
        label = _label_problem(stage.get("label"), where)
        if label:
            problems.append(label)
        start, end = unpack_date(stage.get("startDate")), unpack_date(stage.get("endDate"))
        if start is None or end is None:
            problems.append(f"{where}: startDate/endDate are not dates")
        else:
            if end < start:
                problems.append(f"{where}: ends before it starts")
            if previous_end is not None and start <= previous_end:
                problems.append(f"{where}: starts before the previous stage has ended")
        previous_end = end
        if not _is_int(stage.get("alarmDate")) or stage.get("alarmDate") <= 0:
            problems.append(f"{where}: alarmDate is missing")
        for light in ("light1", "light2"):
            if light in stage and not isinstance(stage[light], dict):
                problems.append(f"{where}: {light} is not an object")
        problems.extend(_target_problems(stage.get("target"), where))
    return problems


async def _read_config(mqtt, serial: str, model: str) -> dict:
    reply = await mqtt.request(serial, model, "getConfigFile", {"pid": serial}, timeout=READ_TIMEOUT)
    return config_root(reply)


async def _read_run_state(mqtt, serial: str, model: str):
    """The ``plan`` block of the live state (is it running, days left), or None."""
    reply = await mqtt.request(serial, model, "getDevSta", {"pid": serial}, timeout=STATE_TIMEOUT)
    data = reply.get("data") if isinstance(reply, dict) else None
    run = data.get("plan") if isinstance(data, dict) else None
    return run if isinstance(run, dict) else None


async def async_read_plan(mqtt, serial: str, model: str) -> dict:
    """What the controller holds: its plan (None if it has none) and manual targets."""
    root = await _read_config(mqtt, serial, model)
    if not root:
        raise ConfigWriteError("the device did not answer the configuration read", "no_reply")
    target = root.get("target")
    return {
        "plan": object_at(root, ["plan"]),
        "target": copy.deepcopy(target) if isinstance(target, dict) else None,
        "run": await _read_run_state(mqtt, serial, model),
    }


async def async_write_plan(mqtt, serial: str, model: str, plan, if_current=None,
                           dry_run: bool = False) -> dict:
    """Replace the controller's plan with ``plan`` and report what it stored."""
    problems = plan_problems(plan)
    if problems:
        raise ConfigWriteError("the plan was not sent: " + "; ".join(problems[:6]), "invalid")

    before_root = await _read_config(mqtt, serial, model)
    if not before_root:
        raise ConfigWriteError(
            "the device did not answer the configuration read; nothing was written", "no_reply"
        )
    before = object_at(before_root, ["plan"])
    if before is None:
        raise ConfigWriteError(
            "the controller holds no plan yet; create one in the Mars Pro app first - nothing was written",
            "no_plan",
        )
    if set(plan) != set(before):
        raise ConfigWriteError(
            f"the plan has fields {sorted(plan)} but the controller's plan has {sorted(before)}; nothing was written",
            "fields",
        )
    if if_current is not None and if_current != before:
        raise ConfigWriteError(
            "the plan on the controller is no longer the one that was shown; nothing was written",
            "changed",
        )

    result = {
        "dry_run": dry_run,
        "would_change": differences(before, plan),
        "stages_before": len(before.get("stage") or []),
        "stages_sent": len(plan["stage"]),
    }
    if dry_run:
        return result

    command = {"pid": serial, "keyPath": ["plan"], "plan": copy.deepcopy(plan)}
    ack = await mqtt.request(serial, model, "setConfigField", command, timeout=ACK_TIMEOUT)

    await asyncio.sleep(VERIFY_DELAY)
    after_root = await _read_config(mqtt, serial, model)
    after = object_at(after_root, ["plan"]) if after_root else None

    result.update({
        "acknowledged": ack is not None,
        "ack_code": ack.get("code") if isinstance(ack, dict) else None,
        "ack_msg": ack.get("msg") if isinstance(ack, dict) else None,
        "read_back": after is not None,
    })
    if after is not None:
        result["plan"] = after
        result["differs_from_sent"] = differences(plan, after)
        result["stored_as_sent"] = not result["differs_from_sent"]
        outside_before = {k: v for k, v in before_root.items() if k != "plan"}
        outside_after = {k: v for k, v in after_root.items() if k != "plan"}
        result["changed_elsewhere"] = differences(outside_before, outside_after)
        result["run"] = await _read_run_state(mqtt, serial, model)
    return result
