"""A WebSocket drop mid-session must not wedge it (see
docs/handover/ws-drop-wedges-session.md); end-to-end tests on a real local
socket, then unit tests for each piece."""
import asyncio
import json
import logging
import typing
import uuid
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
import websockets

from charge_device_simulator.device import utility
from charge_device_simulator.device.error_reasons import ErrorReasons
from charge_device_simulator.device.ocpp_j.device_ocpp_j16 import DeviceOcppJ16
from charge_device_simulator.device.ocpp_j.device_ocpp_j201 import DeviceOcppJ201
from charge_device_simulator.device.simulator import Simulator

DROP = object()
NO_REPLY = object()


class Call(typing.NamedTuple):
    conn: int
    action: str
    payload: typing.Any
    at: float


class FakeCsms:
    """Minimal OCPP-J backend on a real local socket, for 1.6 and 2.0.1. It
    answers every CALL, records what each connection received, and can drop
    the current connection abruptly (1006, no close frame, like the
    incident). `override(call)` may return a payload to answer with, DROP to
    drop the connection instead of answering, or None for the default."""

    def __init__(self) -> None:
        self.calls: typing.List[Call] = []
        self.opened_at: typing.Dict[int, float] = {}
        self.override: typing.Optional[typing.Callable[[Call], typing.Any]] = None
        self._conn_no = 0
        self._ws = None
        self._server = None

    async def start(self, subprotocol: str) -> str:
        self._server = await websockets.serve(self._handler, "127.0.0.1", 0, subprotocols=[subprotocol])
        port = self._server.sockets[0].getsockname()[1]
        return f"ws://127.0.0.1:{port}"

    async def stop(self) -> None:
        self._server.close()
        await self._server.wait_closed()

    def drop(self) -> None:
        self._ws.transport.abort()

    async def call(self, action: str, payload: dict) -> None:
        await self._ws.send(json.dumps([2, str(uuid.uuid4()), action, payload]))

    def on(self, conn: int, action: str) -> typing.List[Call]:
        return [c for c in self.calls if c.conn == conn and c.action == action]

    def statuses(self, conn: int) -> typing.List[str]:
        return [c.payload.get("status", c.payload.get("connectorStatus"))
                for c in self.on(conn, "StatusNotification")]

    async def wait_for(self, predicate: typing.Callable[[Call], bool], count: int = 1,
                       timeout: float = 10) -> typing.List[Call]:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        while True:
            matching = [c for c in self.calls if predicate(c)]
            if len(matching) >= count:
                return matching
            if loop.time() > deadline:
                raise AssertionError(f"Timed out waiting for {count} matching call(s); got:\n"
                                     + "\n".join(f"#{c.conn} {c.action} {c.payload}" for c in self.calls))
            await asyncio.sleep(0.02)

    @staticmethod
    def default_response(call: Call) -> dict:
        if call.action == "BootNotification":
            return {"status": "Accepted", "currentTime": "2026-11-03T04:13:13Z", "interval": 60}
        if call.action == "StartTransaction":
            return {"transactionId": 42, "idTagInfo": {"status": "Accepted"}}
        if call.action == "Authorize":
            return {"idTagInfo": {"status": "Accepted"}, "idTokenInfo": {"status": "Accepted"}}
        if call.action == "StopTransaction":
            return {"idTagInfo": {"status": "Accepted"}}
        if call.action == "TransactionEvent":
            return {"idTokenInfo": {"status": "Accepted"}}
        return {}

    async def _handler(self, ws) -> None:
        self._conn_no += 1
        conn = self._conn_no
        self._ws = ws
        loop = asyncio.get_running_loop()
        self.opened_at[conn] = loop.time()
        try:
            async for raw in ws:
                msg = json.loads(raw)
                if msg[0] != 2:
                    continue
                call = Call(conn, msg[2], msg[3], loop.time())
                self.calls.append(call)
                resp = self.override(call) if self.override is not None else None
                if resp is DROP:
                    ws.transport.abort()
                    return
                await ws.send(json.dumps([3, msg[1], resp if resp is not None else self.default_response(call)]))
        except websockets.ConnectionClosed:
            pass


@pytest.fixture
async def csms():
    server = FakeCsms()
    yield server
    await server.stop()


@pytest.fixture
def no_remote_delay(monkeypatch):
    """Backend-triggered flows start after a fixed 2 s delay; skip it."""
    async def run_now(to_run, delay_seconds):
        await to_run
    monkeypatch.setattr(utility, "run_with_delay", run_now)


async def _start_simulated_device(device, server_address: str) -> Simulator:
    device.server_address = server_address
    device.error_exit = False
    device.response_timeout_seconds = 5
    sim = Simulator(device)
    # No timed flows at all, heartbeat included: the reconnect must come
    # from the socket closing, not from the next flow crashing on it.
    sim.frequent_flows = {}
    await sim.initialize()
    return sim


def _fast_remote_sessions(device, monkeypatch, delay_seconds: float = 0.2) -> None:
    """Remote-start options carry no loop delay (default 15 s); shorten it."""
    original = device.flow_charge_ongoing_loop

    async def fast_loop(auto_stop, options):
        options["autoActionsLoopDelayInSeconds"] = delay_seconds
        return await original(auto_stop, options)
    monkeypatch.setattr(device, "flow_charge_ongoing_loop", fast_loop)


def _register(call: Call) -> int:
    return int(call.payload["meterValue"][0]["sampledValue"][0]["value"])


class TestOcpp16SessionSurvivesDrop:

    async def test_drop_mid_session_resumes_on_new_connection_and_remote_stop_closes_it(
            self, csms, no_remote_delay, monkeypatch):
        """The regression test built from the handover repro."""
        device = DeviceOcppJ16("sim-ws-drop")
        _fast_remote_sessions(device, monkeypatch)
        sim = await _start_simulated_device(device, await csms.start("ocpp1.6"))
        try:
            await csms.call("RemoteStartTransaction", {"idTag": "T", "connectorId": 1})
            before = await csms.wait_for(lambda c: c.conn == 1 and c.action == "MeterValues", count=3)
            dropped_at = asyncio.get_running_loop().time()
            csms.drop()

            after = await csms.wait_for(lambda c: c.conn == 2 and c.action == "MeterValues", count=2)

            # Reconnected straight away, without waiting for a heartbeat.
            assert csms.opened_at[2] - dropped_at < 5
            conn2 = [c.action for c in csms.calls if c.conn == 2]
            assert conn2[0] == "BootNotification"
            # Charging is re-announced after the accepted boot, before the
            # meter values resume.
            assert "Charging" in csms.statuses(2)
            charging_at = next(i for i, c in enumerate(csms.calls)
                               if c.conn == 2 and c.payload.get("status") == "Charging")
            first_mv_at = csms.calls.index(after[0])
            assert charging_at < first_mv_at
            # Same transaction, register still climbing.
            assert all(c.payload["transactionId"] == 42 for c in before + after)
            registers = [_register(c) for c in before + after]
            assert registers == sorted(registers) and registers[-1] > registers[2]
            assert device.charge_in_progress is True and device.charge_id == 42

            await csms.call("RemoteStopTransaction", {"transactionId": 42})
            stops = await csms.wait_for(lambda c: c.action == "StopTransaction")
            await csms.wait_for(lambda c: c.conn == 2 and c.payload.get("status") == "Available")

            assert stops[0].conn == 2
            assert stops[0].payload["reason"] == "Remote"
            assert stops[0].payload["transactionId"] == 42
            assert stops[0].payload["meterStop"] >= registers[-1]
            assert device.charge_in_progress is False and device.charge_id == -1
        finally:
            await sim.end()

    async def test_rejected_boot_on_reconnect_is_retried_and_holds_transaction_messages(
            self, csms, no_remote_delay, monkeypatch):
        """The incident's backend answered the reconnect's BootNotification
        with Rejected. The device must retry after the returned interval and
        send nothing else until the boot is accepted."""
        device = DeviceOcppJ16("sim-ws-drop")
        _fast_remote_sessions(device, monkeypatch)
        sim = await _start_simulated_device(device, await csms.start("ocpp1.6"))
        boots_on_conn2 = 0

        def reject_first_boot_on_reconnect(call: Call):
            nonlocal boots_on_conn2
            if call.conn == 2 and call.action == "BootNotification":
                boots_on_conn2 += 1
                if boots_on_conn2 == 1:
                    return {"status": "Rejected", "currentTime": "2026-11-03T04:13:13Z", "interval": 1}
            return None
        csms.override = reject_first_boot_on_reconnect
        try:
            await csms.call("RemoteStartTransaction", {"idTag": "T", "connectorId": 1})
            await csms.wait_for(lambda c: c.conn == 1 and c.action == "MeterValues", count=2)
            csms.drop()

            await csms.wait_for(lambda c: c.conn == 2 and c.action == "MeterValues")

            conn2 = [c for c in csms.calls if c.conn == 2]
            assert [c.action for c in conn2[:2]] == ["BootNotification", "BootNotification"]
            # Retried after the 1 s interval, not hammered.
            assert conn2[1].at - conn2[0].at >= 0.9
            assert all(c.payload["transactionId"] == 42 for c in csms.on(2, "MeterValues"))
        finally:
            await sim.end()

    async def test_stop_in_flight_during_drop_is_resent_unchanged_after_reconnect(
            self, csms, no_remote_delay, monkeypatch):
        """The socket dies with the StopTransaction unanswered. The device must
        resend the very same payload on the new connection and keep the
        transaction id until the backend acknowledges it."""
        device = DeviceOcppJ16("sim-ws-drop")
        _fast_remote_sessions(device, monkeypatch)
        sim = await _start_simulated_device(device, await csms.start("ocpp1.6"))
        charge_id_seen_at_resend = []

        def drop_on_first_stop(call: Call):
            if call.action == "StopTransaction":
                if call.conn == 1:
                    return DROP
                charge_id_seen_at_resend.append(device.charge_id)
            return None
        csms.override = drop_on_first_stop
        try:
            await csms.call("RemoteStartTransaction", {"idTag": "T", "connectorId": 1})
            await csms.wait_for(lambda c: c.conn == 1 and c.action == "MeterValues", count=2)
            await csms.call("RemoteStopTransaction", {"transactionId": 42})

            stops = await csms.wait_for(lambda c: c.action == "StopTransaction", count=2)
            await csms.wait_for(lambda c: c.conn == 2 and c.payload.get("status") == "Available")

            assert [s.conn for s in stops] == [1, 2]
            # Original timestamp, meterStop and reason: the same payload.
            assert stops[1].payload == stops[0].payload
            assert stops[1].payload["reason"] == "Remote"
            assert charge_id_seen_at_resend == [42]
            assert device.charge_id == -1
            # The session ended: no Charging re-announced on the new link.
            assert "Charging" not in csms.statuses(2)
        finally:
            await sim.end()


class TestOcpp201SessionSurvivesDrop:

    async def test_drop_mid_session_resumes_transaction_events_on_new_connection(self, csms):
        device = DeviceOcppJ201("sim-ws-drop-201")
        sim = await _start_simulated_device(device, await csms.start("ocpp2.0.1"))
        options = {"idTag": "T", "connectorId": 1, "evseId": 1, "autoActionsLoopDelayInSeconds": 0.2}
        flow = asyncio.create_task(device.flow_charge(False, options))

        def updated(conn: int):
            return lambda c: (c.conn == conn and c.action == "TransactionEvent"
                              and c.payload["eventType"] == "Updated")
        try:
            before = await csms.wait_for(updated(1), count=2)
            transaction_id = before[0].payload["transactionInfo"]["transactionId"]
            csms.drop()

            after = await csms.wait_for(updated(2), count=2)

            # Occupied is OCPP 2.0.1's connector status for a running session.
            assert "Occupied" in csms.statuses(2)
            assert all(c.payload["transactionInfo"]["transactionId"] == transaction_id for c in after)
            registers = [c.payload["meterValue"][0]["sampledValue"][0]["value"] for c in before + after]
            assert registers == sorted(registers)

            await device.flow_charge_stop("Remote")
            await asyncio.wait_for(flow, timeout=10)
            ended = [c for c in csms.calls if c.action == "TransactionEvent" and c.payload["eventType"] == "Ended"]
            assert [c.conn for c in ended] == [2]
            assert ended[0].payload["transactionInfo"]["transactionId"] == transaction_id
            assert device.charge_in_progress is False and device.charge_id == -1
        finally:
            flow.cancel()
            await sim.end()


class FakeWs:
    """Stand-in for the device's client socket: answers the device's CALLs
    through its pending-request table, and can be dropped like a socket that
    died. `answer(action, payload)` returns the reply payload, or NO_REPLY to
    leave the request in flight."""

    def __init__(self, device, answer: typing.Callable[[str, typing.Any], typing.Any]) -> None:
        self.device = device
        self.answer = answer
        self.sent: typing.List[typing.Tuple[str, typing.Any]] = []
        self.subprotocol = "ocpp1.6"
        self.close_code = None
        self.close_reason = ""
        self._closed = asyncio.Event()

    def drop(self) -> None:
        self.close_code = 1006
        self._closed.set()

    async def send(self, raw: str) -> None:
        if self._closed.is_set():
            raise websockets.ConnectionClosedError(None, None)
        msg = json.loads(raw)
        if msg[0] != 2:
            return
        self.sent.append((msg[2], msg[3]))
        reply = self.answer(msg[2], msg[3])
        if reply is not NO_REPLY:
            asyncio.get_running_loop().call_soon(self._reply, msg[1], reply)

    def _reply(self, req_id: str, payload: typing.Any) -> None:
        resolve = self.device._AbstractDeviceOcppJ__pending_by_device_reqs.pop(req_id, None)
        if resolve is not None:
            resolve([3, req_id, payload])

    async def recv(self) -> str:
        await self._closed.wait()
        raise websockets.ConnectionClosedError(None, None)

    async def wait_closed(self) -> None:
        await self._closed.wait()

    async def close(self) -> None:
        self.drop()


def _accept_all(action: str, payload: typing.Any) -> typing.Any:
    if action == "BootNotification":
        return {"status": "Accepted", "currentTime": "now", "interval": 60}
    return {}


def _pending(device) -> dict:
    return device._AbstractDeviceOcppJ__pending_by_device_reqs


@pytest.fixture
def device16():
    device = DeviceOcppJ16("unit-16")
    device.error_exit = False
    return device


class TestSendOnClosedSocket:

    async def test_send_on_closed_socket_returns_none_and_marks_offline(self, device16):
        device16._ws = MagicMock()
        device16._ws.send = AsyncMock(side_effect=websockets.ConnectionClosedError(None, None))

        assert await device16.by_device_req_send("MeterValues", {}) is None
        assert not device16._connected.is_set()
        assert _pending(device16) == {}

    async def test_offline_device_sends_nothing_but_boot_notification(self, device16):
        device16._ws = FakeWs(device16, _accept_all)
        device16._connected.clear()

        assert await device16.by_device_req_send("MeterValues", {}) is None
        assert await device16.by_device_req_send("BootNotification", {}) is not None
        assert [a for a, _ in device16._ws.sent] == ["BootNotification"]

    async def test_in_flight_request_fails_as_soon_as_the_socket_drops(self, device16):
        """Not after the response timeout (30 s in deploy)."""
        device16.response_timeout_seconds = 30
        ws = FakeWs(device16, lambda action, payload: NO_REPLY)
        device16._ws = ws
        watcher = asyncio.create_task(device16._AbstractDeviceOcppJ__ws_close())
        request = asyncio.create_task(device16.by_device_req_send("StopTransaction", {}))
        await asyncio.sleep(0.05)

        ws.drop()

        assert await asyncio.wait_for(request, timeout=1) is None
        assert not device16._connected.is_set()
        await watcher


class TestOngoingLoopRidesOutTheOutage:

    async def test_scripted_sample_offline_is_skipped_not_fatal(self, device16):
        device16.charge_in_progress = True
        device16._ws = FakeWs(device16, _accept_all)
        device16._connected.clear()
        options = {"meterStart": 1000, "meterValues": [
            {"meterValue": 1100, "timestamp": "t1", "secondsToSleep": 0},
            {"meterValue": 1200, "timestamp": "t2", "secondsToSleep": 0.05},
        ]}
        asyncio.get_running_loop().call_later(0.02, device16._connected.set)

        assert await device16.flow_charge_ongoing_loop(False, options) is True

        values = [p["meterValue"][0]["sampledValue"][0]["value"] for _, p in device16._ws.sent]
        assert values == ["1200"]
        assert options[device16._LAST_SENT_SCRIPTED_METER_VALUE] == 1200

    async def test_auto_stop_session_ends_on_schedule_during_an_outage(self, device16):
        """The loop doesn't wait for the reconnect: a timed session still ends
        on schedule; only its StopTransaction waits for the link."""
        device16.charge_in_progress = True
        device16._ws = FakeWs(device16, _accept_all)
        device16._connected.clear()

        with patch("asyncio.sleep", new_callable=AsyncMock):
            result = await asyncio.wait_for(device16.flow_charge_ongoing_loop(
                True, {"autoActionsLoopDelayInSeconds": 0.01, "autoActionsLoopCount": 2}), timeout=1)

        assert result is True

    async def test_sample_failing_online_still_ends_the_session(self, device16):
        """Unchanged: a backend that rejects or ignores a sample on a live
        link ends the session, as the timed auto-charge flows expect."""
        device16.charge_in_progress = True
        device16.action_meter_value = AsyncMock(return_value=False)

        result = await device16.flow_charge_ongoing_loop(False, {"autoActionsLoopDelayInSeconds": 0.01})

        assert result is False


class TestStopDeliveredAfterOutage:
    """A stop dropped in flight is covered end to end above (1.6); this is a
    2.0.1 stop created while already offline, as when a timed session ends
    mid-outage."""

    @pytest.fixture
    def device(self):
        device = DeviceOcppJ201("unit-201")
        device.error_exit = False
        device.charge_id = 555
        return device

    async def test_stop_created_while_offline_is_held_and_keeps_the_id(self, device):
        sent = []

        async def send(action, payload):
            sent.append(payload)
            return [3, "r", {}]
        device.by_device_req_send = send
        device._connected.clear()
        stop = asyncio.create_task(device.action_charge_stop({"connectorId": 1, "idTag": "X", "meterStart": 1000}))
        await asyncio.sleep(0.05)
        assert sent == [] and not stop.done()
        assert device.charge_id == 555  # kept until acknowledged

        device._connected.set()

        assert await asyncio.wait_for(stop, timeout=1) is True
        assert len(sent) == 1 and sent[0]["eventType"] == "Ended"
        assert sent[0]["transactionInfo"]["transactionId"] == 555
        assert device.charge_id == -1

    async def test_device_can_not_start_a_session_while_a_stop_is_pending(self, device):
        device.charge_in_progress = False

        assert device.charge_can_start() is False
        device.charge_id = -1
        assert device.charge_can_start() is True


class TestReconnectInitialize:

    async def test_idle_device_does_not_announce_charging(self, device16):
        ws = FakeWs(device16, _accept_all)
        with patch("websockets.connect", new=AsyncMock(return_value=ws)), \
                patch("asyncio.sleep", new_callable=AsyncMock):
            assert await device16.initialize() is True

        assert [a for a, _ in ws.sent] == ["BootNotification", "Heartbeat"]

    async def test_link_lost_while_waiting_to_retry_the_boot_fails_the_attempt_at_once(self, device16):
        """Not after the backend's whole interval (an hour here)."""
        def answer(action, payload):
            if action == "BootNotification":
                asyncio.get_running_loop().call_later(0.05, ws.drop)
                return {"status": "Pending", "currentTime": "now", "interval": 3600}
            return {}
        ws = FakeWs(device16, answer)
        with patch("websockets.connect", new=AsyncMock(return_value=ws)):
            assert await asyncio.wait_for(device16.initialize(), timeout=3) is False

        assert [a for a, _ in ws.sent] == ["BootNotification"]

    async def test_link_lost_while_registering_fails_the_attempt(self, device16):
        def answer(action, payload):
            ws.drop()
            return NO_REPLY
        ws = FakeWs(device16, answer)
        with patch("websockets.connect", new=AsyncMock(return_value=ws)), \
                patch("asyncio.sleep", new_callable=AsyncMock):
            assert await device16.initialize() is False

        assert not device16._connected.is_set()

    async def test_link_lost_after_the_boot_fails_the_attempt(self, device16):
        """The Simulator skips a second reconnect while one is in progress, so
        an attempt that ends on a dead socket must report failure."""
        def answer(action, payload):
            if action == "Heartbeat":
                ws.drop()
                return NO_REPLY
            return _accept_all(action, payload)
        ws = FakeWs(device16, answer)
        with patch("websockets.connect", new=AsyncMock(return_value=ws)), \
                patch("asyncio.sleep", new_callable=AsyncMock):
            assert await device16.initialize() is False


class TestSimulatorReconnect:

    @pytest.fixture
    def device(self):
        device = MagicMock()
        device.on_error = []
        device.re_initialize = AsyncMock(return_value=True)
        return device

    async def test_closed_socket_triggers_reconnect_in_its_own_task(self, device):
        sim = Simulator(device)

        await sim.device_on_error("closed", ErrorReasons.ConnectionError)

        device.re_initialize.assert_not_awaited()  # not inside the close watcher
        await sim._re_initialize_task
        device.re_initialize.assert_awaited_once()
        assert sim._connecting is False

    async def test_errors_during_a_reconnect_do_not_start_another(self, device):
        sim = Simulator(device)
        release = asyncio.Event()

        async def slow_reconnect():
            await release.wait()
            return True
        device.re_initialize = AsyncMock(side_effect=slow_reconnect)

        await sim.device_on_error("closed", ErrorReasons.ConnectionError)
        await asyncio.sleep(0)
        await sim.device_on_error("closed again", ErrorReasons.ConnectionError)
        await sim.device_on_error("boom", ErrorReasons.UnknownException)
        release.set()
        await sim._re_initialize_task

        device.re_initialize.assert_awaited_once()

    async def test_reconnect_stops_retrying_once_the_simulator_ended(self, device):
        sim = Simulator(device)

        async def failed_attempt_during_shutdown():
            sim.is_ended = True
            return False
        device.re_initialize = AsyncMock(side_effect=failed_attempt_during_shutdown)

        await asyncio.wait_for(sim.re_initialize(), timeout=1)  # no 10 s retry

        device.re_initialize.assert_awaited_once()
        assert sim._connecting is False

    async def test_errors_after_the_simulator_ended_start_no_reconnect(self, device):
        sim = Simulator(device)
        sim.is_ended = True

        await sim.device_on_error("closed", ErrorReasons.ConnectionError)

        assert sim._re_initialize_task is None

    async def test_rejected_boot_during_reconnect_is_logged_without_a_stale_traceback(self, caplog):
        """The incident log printed the boot rejection under the traceback of
        the heartbeat error that triggered the reconnect."""
        device = DeviceOcppJ16("unit-16")
        device.error_exit = False
        sim = Simulator(device)
        device.on_error = [sim.device_on_error]

        async def reconnect_rejected():
            await device.handle_error("Action BootNotification Response Failed", ErrorReasons.InvalidResponse)
            return True
        device.re_initialize = reconnect_rejected

        async def crashing_flow():
            raise RuntimeError("heartbeat crashed")

        with caplog.at_level(logging.ERROR):
            await sim.task_start(crashing_flow())
            await sim._re_initialize_task

        boot = next(r for r in caplog.records if "BootNotification" in r.getMessage())
        assert boot.exc_info is None
        crash = next(r for r in caplog.records if "heartbeat crashed" in r.getMessage())
        assert crash.exc_info is not None


class TestBackendTriggeredFlowSafetyNet:

    async def test_exception_in_remote_started_session_is_logged_and_leaves_device_idle(
            self, device16, no_remote_delay, caplog):
        errors = []

        async def on_error(desc, reason):
            errors.append(reason)
        device16.on_error = [on_error]
        device16.by_middleware_req_response_ready = AsyncMock()
        device16.action_authorize = AsyncMock(return_value=True)
        device16.action_status_update = AsyncMock(return_value=True)

        async def start(options):
            device16.charge_id = 77
            device16.charge_in_progress = True
            return True
        device16.action_charge_start = start
        device16.flow_charge_ongoing_loop = AsyncMock(side_effect=RuntimeError("unexpected"))

        with caplog.at_level(logging.ERROR):
            await device16.by_middleware_req("rs-1", "remotestarttransaction", {"idTag": "T", "connectorId": 1})
            for _ in range(5):
                await asyncio.sleep(0)

        assert errors == [ErrorReasons.UnknownException]
        assert any("unexpected" in r.getMessage() for r in caplog.records)
        assert any("transaction 77 may still be open" in r.getMessage() for r in caplog.records)
        assert device16.charge_in_progress is False and device16.charge_id == -1
        assert device16.charge_can_start() is True

    @pytest.mark.parametrize("device_cls", [DeviceOcppJ16, DeviceOcppJ201])
    async def test_flow_charge_cleans_up_when_an_exception_escapes(self, device_cls):
        device = device_cls("unit")
        device.error_exit = False
        device.action_authorize = AsyncMock(return_value=True)
        device.action_status_update = AsyncMock(return_value=True)

        async def start(options):
            device.charge_id = "tx"
            device.charge_in_progress = True
            return True
        device.action_charge_start = start
        device.flow_charge_ongoing_loop = AsyncMock(side_effect=ValueError("bad meterValues"))

        with pytest.raises(ValueError):
            await device.flow_charge(False, {"connectorId": 1})

        assert device.charge_in_progress is False
        assert device.charge_id == -1
        assert device._charging_options is None
        assert device.charge_can_start() is True


class TestResetReconnect:

    async def test_failed_reconnect_after_reset_is_handed_to_the_simulator(self, device16, no_remote_delay):
        """end() cancels the close watcher, and sends no longer raise, so
        without the report nothing would ever reconnect the device."""
        errors = []

        async def on_error(desc, reason):
            errors.append(reason)
        device16.on_error = [on_error]
        device16.by_middleware_req_response_ready = AsyncMock()
        device16.re_initialize = AsyncMock(return_value=False)

        await device16.by_middleware_req("reset-1", "reset", {"type": "Soft"})
        for _ in range(5):
            await asyncio.sleep(0)

        device16.re_initialize.assert_awaited_once()
        assert errors == [ErrorReasons.ConnectionError]
