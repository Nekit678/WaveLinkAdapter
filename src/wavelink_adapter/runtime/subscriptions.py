"""Confirmed plugin metadata and server subscriptions retained across sessions."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from copy import deepcopy
from dataclasses import dataclass, field

from ..protocol import SetPluginInfoParams
from ..protocol.models import (
    FocusedAppSubscription,
    LevelMeterSubscription,
    SubscriptionUpdate,
)

MeterKey = tuple[str, str, str | None]


def _meter_key(meter: LevelMeterSubscription, revision_three: bool) -> MeterKey:
    sub_id = meter.sub_id
    if revision_three and (
        meter.type == "mix" or (meter.type == "channel" and not (sub_id or "").strip())
    ):
        sub_id = None
    return (meter.type, meter.id, sub_id)


@dataclass(slots=True)
class _MeterState:
    pending: int = 0
    confirmed: int = 0
    disabled: int = 0
    registered: int = 0
    value: LevelMeterSubscription | None = None
    # Each pending removal can start a new registration interval. Keep only
    # the earliest successful enable after it, even for repeated enables.
    reenabled: dict[int, int] = field(default_factory=dict)

    def enable(self, order: int, meter: LevelMeterSubscription) -> None:
        if order <= self.disabled:
            return
        if self.value is None or order < self.registered:
            self.registered = order
        for removal, first in self.reenabled.items():
            if removal < order and (not first or order < first):
                self.reenabled[removal] = order
        if order > self.confirmed:
            self.confirmed = order
            self.value = meter

    def disable(self, order: int) -> None:
        if order <= self.disabled:
            return
        self.disabled = order
        if self.confirmed < order:
            self.value = None
        elif self.registered < order:
            self.registered = self.reenabled[order]


class Subscriptions:
    """Remember successful requests independently of local event listeners."""

    def __init__(self) -> None:
        self._plugin: SetPluginInfoParams | None = None
        self._focused: FocusedAppSubscription | None = None
        self._plugin_order = 0
        self._focused_order = 0
        self._confirmed: dict[MeterKey, _MeterState] = {}
        self._next_order = 0
        self._revision_three = False

    def begin_session(self, *, revision_three: bool) -> None:
        """Rebuild meter keys for the new session from confirmed settings only."""
        self._revision_three = revision_three
        confirmed: dict[MeterKey, _MeterState] = {}
        for previous in self._confirmed.values():
            if previous.value is None:
                continue
            key = _meter_key(previous.value, revision_three)
            # A new revision can treat multiple sub-IDs as the same meter.
            # Keep its first registration position and last confirmed payload.
            state = confirmed.setdefault(key, _MeterState())
            state.enable(previous.confirmed, previous.value)
            state.registered = min(state.registered, previous.registered)
        self._confirmed = confirmed

    @contextmanager
    def pending_change(
        self, params: SetPluginInfoParams | SubscriptionUpdate
    ) -> Iterator[int]:
        """Retain a removal only while that same meter has outstanding requests."""
        self._next_order += 1
        order = self._next_order
        meter = (
            params.level_meter_changed
            if isinstance(params, SubscriptionUpdate)
            else None
        )
        # Protocol validates mutable inputs after this context opens. Leave
        # malformed keys to it rather than hashing unvalidated containers.
        if (
            not isinstance(meter, LevelMeterSubscription)
            or not isinstance(meter.type, str)
            or not isinstance(meter.id, str)
            or not isinstance(meter.sub_id, (str, type(None)))
        ):
            yield order
            return
        key = _meter_key(meter, self._revision_three)
        # A late reply must clean up only the session that submitted the call.
        confirmed = self._confirmed
        state = confirmed.setdefault(key, _MeterState())
        state.pending += 1
        affected = () if meter.is_enabled else self._affected_meters(key)
        for _, item in affected:
            item.reenabled[order] = 0
        try:
            yield order
        finally:
            for _, item in affected:
                del item.reenabled[order]
            state.pending -= 1
            if not state.pending and state.value is None:
                del confirmed[key]

    def _affected_meters(
        self, key: MeterKey
    ) -> tuple[tuple[MeterKey, _MeterState], ...]:
        if self._revision_three or key[2] is not None:
            return ((key, self._confirmed[key]),)
        # A legacy removal without a sub-ID covers all meters for this target.
        return tuple((k, v) for k, v in self._confirmed.items() if k[:2] == key[:2])

    def remember(
        self, params: SetPluginInfoParams | SubscriptionUpdate, order: int
    ) -> None:
        """Use submission order per setting, even when replies arrive in reverse."""
        if isinstance(params, SetPluginInfoParams):
            if order > self._plugin_order:
                self._plugin_order = order
                self._plugin = params
            return

        focused = params.focused_app_changed
        if focused is not None and order > self._focused_order:
            self._focused_order = order
            self._focused = focused if focused.is_enabled else None

        meter = params.level_meter_changed
        if meter is None:
            return
        key = _meter_key(meter, self._revision_three)
        if meter.is_enabled:
            self._confirmed[key].enable(order, meter)
        else:
            for saved, state in self._affected_meters(key):
                state.disable(order)
                if not state.pending and state.value is None:
                    del self._confirmed[saved]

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
        for state in sorted(self._confirmed.values(), key=lambda s: s.registered):
            if state.value is None:
                continue
            yield (
                "setSubscription",
                SubscriptionUpdate(level_meter_changed=deepcopy(state.value)),
            )
