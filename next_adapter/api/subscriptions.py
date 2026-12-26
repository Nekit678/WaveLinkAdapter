"""Server subscriptions. Local listeners are managed independently by Runtime."""

from __future__ import annotations

from ..protocol.models import (
    FocusedAppSubscription,
    LevelMeterSubscription,
    LevelMeterType,
    SubscriptionUpdate,
)
from .errors import WaveLinkDisconnectedError, invoke, public_errors
from .session import SessionAPI


class SubscriptionsAPI(SessionAPI):
    """Enable or disable notifications on the current Wave Link session."""

    async def set_subscription(self, params: SubscriptionUpdate) -> SubscriptionUpdate:
        """Change server subscriptions retained by Runtime after confirmation."""
        return await invoke(self._runtime.call("setSubscription", params))

    async def subscribe_focused_app(self, enabled: bool = True) -> SubscriptionUpdate:
        """Enable or disable focusedAppChanged notifications."""
        return await self.set_subscription(
            SubscriptionUpdate(focused_app_changed=FocusedAppSubscription(enabled))
        )

    async def subscribe_level_meter(
        self,
        meter_type: LevelMeterType,
        target_id: str,
        enabled: bool = True,
        *,
        sub_id: str | None = None,
    ) -> SubscriptionUpdate:
        """Enable or disable one meter, optionally scoped by sub_id."""
        meter = LevelMeterSubscription(meter_type, target_id, enabled, sub_id)
        return await self.set_subscription(
            SubscriptionUpdate(level_meter_changed=meter)
        )

    async def subscribe_all_level_meters(
        self,
    ) -> dict[LevelMeterType, list[SubscriptionUpdate]]:
        """Subscribe once per local target on one connection.

        Stop on the first failure. Already confirmed subscriptions remain active.
        Wave Cast targets and focused-app notifications are enabled separately.
        """
        port = self._runtime
        connection_id = port.connection_id
        if connection_id is None or not port.is_ready:
            raise WaveLinkDisconnectedError("Wave Link session is not ready")

        # Discovery and every subsequent change must refer to the same devices.
        with public_errors():
            inputs = await port.call(
                "getInputDevices", expected_connection_id=connection_id
            )
            outputs = await port.call(
                "getOutputDevices", expected_connection_id=connection_id
            )
            channels = await port.call(
                "getChannels", expected_connection_id=connection_id
            )
            mixes = await port.call("getMixes", expected_connection_id=connection_id)

            targets: dict[LevelMeterType, list[str]] = {
                "input": [item.id for dev in inputs for item in dev.inputs or ()],
                "output": [
                    item.id
                    for dev in outputs.output_devices
                    for item in dev.outputs or ()
                ],
                "channel": [channel.id for channel in channels],
                "mix": [mix.id for mix in mixes],
            }
            results: dict[LevelMeterType, list[SubscriptionUpdate]] = {}
            for kind, ids in targets.items():
                results[kind] = []
                for target in dict.fromkeys(ids):
                    meter = LevelMeterSubscription(kind, target, True)
                    params = SubscriptionUpdate(level_meter_changed=meter)
                    result = await port.call(
                        "setSubscription", params, expected_connection_id=connection_id
                    )
                    results[kind].append(result)
            return results
