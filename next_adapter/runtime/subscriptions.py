"""Confirmed plugin metadata and server subscriptions retained across sessions."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from copy import deepcopy

from wavelink_adapter.models import (
    FocusedAppSubscription,
    LevelMeterSubscription,
    SubscriptionUpdate,
)

from ..protocol import SetPluginInfoParams

MeterKey = tuple[str, str, str | None]


class Subscriptions:
    """Remember successful requests independently of local event listeners."""

    def __init__(self) -> None:
        self._plugin: SetPluginInfoParams | None = None
        self._focused: FocusedAppSubscription | None = None
        self._meters: dict[MeterKey, LevelMeterSubscription] = {}
        self._pending = 0
        self._next_order = 0
        self._confirmed: dict[str | MeterKey | tuple[str, str], int] = {}

    @contextmanager
    def pending_change(self) -> Iterator[int]:
        """Only overlapping calls need history, including confirmed removals."""
        self._pending += 1
        self._next_order += 1
        try:
            yield self._next_order
        finally:
            self._pending -= 1
            if not self._pending:
                self._confirmed.clear()

    def remember(
        self,
        params: SetPluginInfoParams | SubscriptionUpdate,
        order: int,
        *,
        revision_three: bool,
    ) -> None:
        """Use submission order per setting, even when replies arrive in reverse."""
        if isinstance(params, SetPluginInfoParams):
            if order > self._confirmed.get("plugin", 0):
                self._confirmed["plugin"] = order
                self._plugin = params
            return

        focused = params.focused_app_changed
        if focused is not None and order > self._confirmed.get("focused", 0):
            self._confirmed["focused"] = order
            self._focused = focused if focused.is_enabled else None

        meter = params.level_meter_changed
        if meter is None:
            return
        sub_id = meter.sub_id
        if revision_three and (
            meter.type == "mix"
            or (meter.type == "channel" and not (sub_id or "").strip())
        ):
            sub_id = None
        key = (meter.type, meter.id, sub_id)
        target = (meter.type, meter.id)
        if order <= self._confirmed.get(target, 0):
            return
        if not revision_three and not meter.is_enabled and meter.sub_id is None:
            # A whole-target removal must preserve later named subscriptions.
            self._confirmed[target] = order
            for saved in tuple(self._meters):
                if saved[:2] == target and self._confirmed.get(saved, 0) < order:
                    del self._meters[saved]
        elif order > self._confirmed.get(key, 0):
            self._confirmed[key] = order
            if meter.is_enabled:
                self._meters[key] = meter
            else:
                self._meters.pop(key, None)

    def restoration(
        self,
    ) -> Iterator[tuple[str, SetPluginInfoParams | SubscriptionUpdate]]:
        """Report plugin devices first, then restore each subscription separately."""
        if self._plugin is not None:
            yield "setPluginInfo", deepcopy(self._plugin)
        if self._focused is not None:
            yield (
                "setSubscription",
                SubscriptionUpdate(focused_app_changed=deepcopy(self._focused)),
            )
        for meter in tuple(self._meters.values()):
            yield (
                "setSubscription",
                SubscriptionUpdate(level_meter_changed=deepcopy(meter)),
            )
