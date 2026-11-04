import asyncio
import datetime
import json
import logging
import math
import sys
import typing
import uuid
import urllib.parse
import ssl
import certifi

import aioconsole
import websockets

from .. import utility
from ..abstract import DeviceAbstract
from ..error_reasons import ErrorReasons
from .message_types import MessageTypes
from ...model.error_message import ErrorMessage

if sys.platform != "win32":
    # Fake call to readline module to make sure it is loaded
    # we need this since on OS-X if the readline module is not loaded, the input
    # from terminal using input() will be limited to small number of characters
    import readline
    readline.get_completion_type()


class AbstractDeviceOcppJ(DeviceAbstract):
    server_address = ""
    __logger = logging.getLogger(__name__)
    _ws: websockets.WebSocketClientProtocol = None
    __loop_internal_task: asyncio.Task = None
    __ws_close_task: asyncio.Task = None
    __pending_by_device_reqs: typing.Dict[str, typing.Callable[[typing.Any], None]]
    # Status a charging connector is re-announced with after a reconnect;
    # OCPP 2.0.1 has no Charging connector status and uses Occupied.
    _charging_connector_status: str = "Charging"

    def __init__(self, device_id):
        super().__init__(device_id)
        # Per device: a dropped socket fails every request still waiting on it.
        self.__pending_by_device_reqs = {}
        # Last BootNotification response; its interval paces the boot retry.
        self._last_boot_resp: typing.Any = None
        # Options of the session while it is charging, so a reconnect can
        # re-announce it; None once the session is stopping.
        self._charging_options: typing.Optional[dict] = None
        self.flow_frequent_delay_seconds = 30
        self.spec_meterSerialNumber = None
        self.spec_meterType = None
        self.spec_imsi = None
        self.spec_iccid = None
        self.spec_firmwareVersion = None
        self.spec_chargeBoxSerialNumber = None
        self.spec_chargePointModel = None
        self.spec_chargePointVendor = None
        self.spec_chargePointSerialNumber = None

    @property
    def logger(self) -> logging.Logger:
        return self.__logger

    async def initialize(self) -> bool:
        try:
            # Hold everything but BootNotification until the boot is accepted.
            self._connected.clear()
            logging.getLogger('websockets.client').setLevel(logging.WARNING)
            logging.getLogger('websockets.server').setLevel(logging.WARNING)
            logging.getLogger('websockets.protocol').setLevel(logging.WARNING)
            server_url = f"{self.server_address}/{urllib.parse.quote(self.deviceId)}"
            self.logger.info(f"Trying to connect.\nURL: {server_url}\nClient supported protocols: {json.dumps(self.protocols)}")
            if server_url.startswith("wss://"):
                ssl_context = ssl.create_default_context(cafile=certifi.where())
                self._ws = await websockets.connect(
                    server_url,
                    subprotocols=[websockets.Subprotocol(p) for p in self.protocols],
                    ssl=ssl_context
                )
            else:
                self._ws = await websockets.connect(
                    server_url,
                    subprotocols=[websockets.Subprotocol(p) for p in self.protocols]
                )
            self.logger.info(f"Connected with protocol: {self._ws.subprotocol}")
            self.__loop_internal_task = asyncio.create_task(self.__loop_internal())
            self.__ws_close_task = asyncio.create_task(self.__ws_close())

            await asyncio.sleep(1)

            if self.register_on_initialize and not await self._register_until_accepted():
                return False
            self._connected.set()
            if self._charging_options is not None:
                # Reconnected mid-session: re-announce the charging connector.
                await self.action_status_update(self._charging_connector_status, self._charging_options)
            await self.action_heart_beat()
            # Fail the attempt if the link dropped meanwhile: the Simulator
            # skipped that drop's reconnect because this one was running.
            return self._connected.is_set()
        except ValueError as err:
            await self.handle_error(ErrorMessage(err).get(), ErrorReasons.InvalidResponse)
            return False
        except BaseException as err:
            await self.handle_error(ErrorMessage(err).get(), ErrorReasons.InvalidResponse)
            return False

    async def end(self):
        if self.__loop_internal_task is not None:
            self.__loop_internal_task.cancel()
        if self.__ws_close_task is not None:
            self.__ws_close_task.cancel()
        # The close watcher is cancelled above, so record the close here.
        self.__on_link_lost()
        if self._ws is not None:
            await self._ws.close()
        pass

    async def __ws_close(self):
        await self._ws.wait_closed()
        # Before reporting, so the reconnect it triggers sees the device offline.
        self.__on_link_lost()
        await self.handle_error({
            "message": "Websocket connection closed",
            "code": getattr(self._ws, 'close_code', ''),
            "reason": getattr(self._ws, 'close_reason', '')
        }, ErrorReasons.ConnectionError)
        pass

    def __on_link_lost(self) -> None:
        """Mark the device offline and fail the requests still waiting for a
        reply, which can no longer arrive."""
        self._connected.clear()
        pending = list(self.__pending_by_device_reqs.values())
        self.__pending_by_device_reqs.clear()
        if pending:
            self.logger.warning(f"Connection lost, failing {len(pending)} request(s) still waiting for a reply")
        for fail in pending:
            fail(None)

    async def _register_until_accepted(self) -> bool:
        """Send BootNotification until it is accepted, retrying a
        Rejected/Pending one after the interval it returned (60 s if none).
        Returns False if the socket closes first, so the caller reconnects."""
        while not await self.action_register():
            resp_json = self._last_boot_resp
            retry_seconds = (resp_json[2].get("interval") if resp_json else 0) or 60
            self.logger.warning(f"BootNotification not accepted, retrying in {retry_seconds} seconds")
            closed, _ = await asyncio.wait({self.__ws_close_task}, timeout=retry_seconds)
            if closed:
                return False
        return True

    async def action_heart_beat(self) -> bool:
        action = "Heartbeat"
        self.logger.info(f"Action {action} Start")
        if await self.by_device_req_send(action, {}) is None:
            return False
        self.logger.info(f"Action {action} End")
        return True

    async def action_data_transfer(self, options: dict) -> bool:
        action = "DataTransfer"
        self.logger.info(f"Action {action} Start")
        json_payload = options
        resp_json = await self.by_device_req_send(action, json_payload)
        if resp_json is None:
            return False
        self.logger.info(f"Action {action} End")
        return True

    def fill_missing_options_charge_start(self, options):
        if "chargeStartTime" not in options:
            options["chargeStartTime"] = self.utcnow_iso()
        if "meterStart" not in options:
            options["meterStart"] = self._default_meter_start(options)

    def fill_missing_options_charge_stop(self, options):
        if "chargeStopTime" not in options:
            options["chargeStopTime"] = self.utcnow_iso()
        if "meterStop" not in options:
            scripted_stop = self._scripted_stop_meter_value(options)
            options["meterStop"] = (scripted_stop if scripted_stop is not None
                                    else self.charge_meter_value_current(options))
        # Record the register value that actually goes out — unconditionally,
        # also when the operator pinned meterStop — so the next session's
        # default meterStart resumes from it instead of rewinding to 1000.
        self._last_meter_stop = options["meterStop"]

    def charge_meter_value_current(self, options: dict):
        self.fill_missing_options_charge_start(options)
        return math.floor(options["meterStart"] + (
            (self.utcnow() - datetime.datetime.fromisoformat(options["chargeStartTime"])).total_seconds() / 60
            * options.get("chargedKwhPerMinute", 1)
            * 1000
        ))

    async def flow_heartbeat(self) -> bool:
        log_title = self.flow_heartbeat.__name__
        self.logger.info(f"Flow {log_title} Start")
        if not await self.action_heart_beat():
            return False
        self.logger.info(f"Flow {log_title} End")
        return True

    async def flow_authorize(self, options: dict) -> bool:
        log_title = self.flow_authorize.__name__
        self.logger.info(f"Flow {log_title} Start")
        if not await self.action_authorize(options):
            return False
        self.logger.info(f"Flow {log_title} End")
        return True

    async def flow_status_preparing(self) -> bool:
        log_title = self.flow_status_preparing.__name__
        self.logger.info(f"Flow {log_title} Start")
        if self.charge_session_active():
            self.logger.info(f"Flow {log_title} Skipped, transaction in progress")
        else:
            self.is_preparing = True
            if not await self.action_status_update("Preparing", {}):
                self.is_preparing = False
                return False
        self.logger.info(f"Flow {log_title} End")
        return True

    async def flow_charge(self, auto_stop: bool, options: dict) -> bool:
        log_title = self.flow_charge.__name__
        self.logger.info(f"Flow {log_title} Start")
        try:
            self._reset_charge_cycle_options(options)
            if not await self.action_authorize(options):
                return False
            if not self._pre_charge_reservation_gate(options):
                return False
            # Preparing precedes StartTransaction: the connector reaches that state
            # when the cable is plugged and the tag accepted, before the
            # transaction exists.
            if not await self.action_status_update("Preparing", options):
                return False
            if not await self.action_charge_start(options):
                # Preparing was already announced above; without this best-effort
                # rollback a rejected StartTransaction leaves the connector shown
                # as Preparing on the CSMS forever. If the operator pinned the
                # Preparing state via flow_status_preparing, restore that instead.
                rollback_status = "Preparing" if self.is_preparing else "Available"
                await self.action_status_update(rollback_status, options)
                return False
            self._consume_reservation_if_used(options)
            self._charging_options = options
            # The backend opened a transaction at StartTransaction; from here on a
            # failed step must not skip StopTransaction, or the session is left
            # open server-side (never billed/completed) while charge_can_stop
            # rejects any later RemoteStopTransaction.
            ok = await self.action_status_update("Charging", options)
            ok = await self.flow_charge_ongoing_loop(auto_stop, options) and ok
            self._charging_options = None
            ok = await self.action_status_update("Finishing", options) and ok
            ok = await self.action_charge_stop(options) and ok
            final_status = "Preparing" if self.is_preparing else "Available"
            ok = await self.action_status_update(final_status, options) and ok
            if not ok:
                return False
            self.logger.info(f"Flow {log_title} End")
            return True
        finally:
            self._charge_session_ended()

    def _charge_session_ended(self) -> None:
        """Return the device to idle however flow_charge exits, so an escaped
        exception can't leave it stuck mid-session. A transaction id still set
        here means its StopTransaction was never delivered."""
        if self.charge_id != -1:
            self.logger.error(
                f"Charge flow ended without delivering StopTransaction, "
                f"transaction {self.charge_id} may still be open on the backend")
            self.charge_id = -1
        self.charge_in_progress = False
        self._charging_options = None

    def charge_can_start(self):
        # Not while a StopTransaction is still pending (charge_id set): the
        # old stop would wipe the new session's transaction id.
        return not self.charge_session_active()

    async def flow_charge_ongoing_actions(self, options: dict) -> bool:
        if options.get("autoActionsLoopDisableMeterValues", False):
            return True
        return await self.action_meter_value(options)

    async def by_device_req_send(self, action, json_payload) -> typing.Any:
        req_id = str(uuid.uuid4())
        req = f"""[{MessageTypes.Req.value},"{req_id}","{action}",{json.dumps(json_payload)}]"""
        return await self.by_device_req_send_raw(req, action, req_id)

    async def by_device_req_send_raw(self, raw, action, req_id=None) -> typing.Any:
        # Offline or not yet accepted: only BootNotification may go out. Fails
        # like a timeout; flows that must not lose a message retry later.
        if not self._connected.is_set() and action != "BootNotification":
            self.logger.warning(f"By Device Req ({action}) not sent, device offline")
            return None
        result = asyncio.get_running_loop().create_future()
        if req_id is None:
            req_id = str(uuid.uuid4())
        self.__pending_by_device_reqs[req_id] = lambda resp_json: self.__by_device_req_resp_ready(result, action, resp_json)
        try:
            await self._ws.send(raw)
            self.logger.debug(f"By Device Req ({action}):\n{raw}")
            return await asyncio.wait_for(result, timeout=self.response_timeout_seconds)
        except websockets.ConnectionClosed as err:
            # Fail like a timeout instead of raising into the calling flow.
            self.logger.warning(f"By Device Req ({action}) not sent, connection closed: {err!r}")
            self.__on_link_lost()
            return None
        except asyncio.TimeoutError:
            return self.by_device_req_resp_timeout()
        finally:
            # Drop the entry on timeout/cancellation too, so a late reply is
            # logged as an orphan instead of resolving a dead future, and the
            # dict doesn't grow with every unanswered request.
            self.__pending_by_device_reqs.pop(req_id, None)

    async def by_device_req_send_until_delivered(self, action: str, json_payload: typing.Any) -> typing.Any:
        """Send a transaction message, resending the same payload after each
        outage until the backend answers (OCPP 1.6 §4.7). A failure while
        online (timeout, CALLERROR) is returned as None."""
        while True:
            if not self._connected.is_set():
                self.logger.warning(f"Action {action} held until the device is back online")
                await self._connected.wait()
            resp_json = await self.by_device_req_send(action, json_payload)
            if resp_json is not None or self._connected.is_set():
                return resp_json

    def __by_device_req_resp_ready(self, future: asyncio.Future, action, resp_json):
        resp = json.dumps(resp_json)
        self.logger.debug(f"By Device Req ({action}) Resp:\n{resp}")
        # The future is cancelled if the reply lands in the same loop iteration
        # that asyncio.wait_for timed out; set_result would then raise
        # InvalidStateError inside the websocket read loop and kill it.
        if not future.done():
            future.set_result(resp_json)
        pass

    async def __loop_internal(self):
        try:
            while True:
                read_raw = await self._ws.recv()
                read_as_json = json.loads(read_raw)
                if len(read_as_json) < 1:
                    self.logger.warning(f"Device Read, Invalid, Message:\n{read_raw}")
                    continue

                read_type = int(read_as_json[0])
                if read_type == MessageTypes.Req.value:  # Received a request initiated from middleware
                    if len(read_as_json) < 3:
                        self.logger.warning(f"Device Read, Request, Invalid, Message:\n{read_raw}")
                        continue
                    self.logger.debug(f"Device Read, Request, Message:\n{read_raw}")
                    req_id = str(read_as_json[1])
                    req_action = str(read_as_json[2]).lower()
                    req_payload = read_as_json[3]
                    await self.by_middleware_req(req_id, req_action, req_payload)
                elif read_type == MessageTypes.Resp.value:  # Received a response from middleware for a request we sent to it previously
                    if len(read_as_json) < 2:
                        self.logger.warning(f"Device Read, Response, Invalid, Message:\n{read_raw}")
                        continue
                    read_resp_id = str(read_as_json[1])
                    read_resp_callable = self.__pending_by_device_reqs.pop(read_resp_id, None)
                    if read_resp_callable is None:
                        self.logger.warning(f"Device Read, Response, Not found the request, Id: {read_resp_id}, Message:\n{read_raw}")
                        continue
                    read_resp_callable(read_as_json)
                elif read_type == MessageTypes.RespError.value:  # The middleware rejected a request we sent
                    if len(read_as_json) < 2:
                        self.logger.warning(f"Device Read, Response Error, Invalid, Message:\n{read_raw}")
                        continue
                    read_resp_id = str(read_as_json[1])
                    self.logger.error(f"Device Read, Response Error, Id: {read_resp_id}, Message:\n{read_raw}")
                    read_resp_callable = self.__pending_by_device_reqs.pop(read_resp_id, None)
                    if read_resp_callable is None:
                        self.logger.warning(f"Device Read, Response Error, Not found the request, Id: {read_resp_id}")
                        continue
                    # Resolve as None so the waiting action reports failure
                    # rather than blocking until the response timeout.
                    read_resp_callable(None)
                else:
                    self.logger.debug(f"Device Read, Type Unknown, Message:\n{read_raw}")
        except asyncio.CancelledError:
            return
        except websockets.ConnectionClosed:
            # The close watcher handles the drop.
            return
        pass

    async def by_middleware_req(self, req_id: str, req_action: str, req_payload: typing.Any):
        # We must not block the event loop here for anything beside sending a response
        # since this is the main event loop for the device checking for websocket messages
        # If we need to do something that blocks or takes time, we must create a new task for it
        next_async_task = None
        resp_payload = None
        if req_action in map(lambda x: str(x).lower(), [
            "ClearCache",
            "ChangeAvailability",
            "RemoteStartTransaction",
            "RemoteStopTransaction",
            "SetChargingProfile",
            "ChangeConfiguration",
            "UnlockConnector",
            "UpdateFirmware",
            "SendLocalList",
            "Reset",
            "DataTransfer",
            "RequestStartTransaction",
            "RequestStopTransaction"
        ]):
            resp_payload = {
                "status": "Accepted"
            }
        elif req_action == "GetConfiguration".lower():
            resp_payload = {
                "configurationKey": [
                    {"key": "type", "value": "device-simulator", "readonly": "true"},
                    {"key": "server_address", "value": self.server_address, "readonly": "true"},
                    {"key": "identifier", "value": self.deviceId, "readonly": "false"},
                ]
            }
        elif req_action == "GetDiagnostics".lower():
            resp_payload = {
                "fileName": "fake_file_name.log"
            }

        if req_action == "TriggerMessage".lower():
            if req_payload["requestedMessage"] == "MeterValues":
                options = {
                    "connectorId": req_payload["connectorId"] if "connectorId" in req_payload else 0,
                }
                resp_payload = {
                    "status": "Accepted"
                }
                next_async_task = self.action_meter_value(options)
            if req_payload["requestedMessage"] == "BootNotification":
                resp_payload = {
                    "status": "Accepted"
                }
                next_async_task = self.action_register()
            if req_payload["requestedMessage"] == "Heartbeat":
                resp_payload = {
                    "status": "Accepted"
                }
                next_async_task = self.action_heart_beat()
            if req_payload["requestedMessage"] == "StatusNotification":
                options = {
                    "connectorId": req_payload["connectorId"] if "connectorId" in req_payload else 0,
                }
                resp_payload = {
                    "status": "Accepted"
                }
                if self.charge_in_progress:
                    next_async_task = self.action_status_update("Charging", options)
                elif self.is_preparing:
                    next_async_task = self.action_status_update("Preparing", options)
                else:
                    next_async_task = self.action_status_update("Available", options)
        if req_action == "RemoteStartTransaction".lower():
            if not self.charge_can_start():
                resp_payload["status"] = "Rejected"
            else:
                options = {
                    # connectorId 0 addresses the charge point as a whole and
                    # is not a valid transaction target; fall back to 1.
                    "connectorId": req_payload.get("connectorId") or 1,
                    "idTag": req_payload["idTag"] if "idTag" in req_payload else "-",
                }
                self.logger.info(f"Device, Read, Request, RemoteStart, Options: {json.dumps(options)}")
                next_async_task = utility.run_with_delay(self.flow_charge(False, options), 2)

        if req_action == "RemoteStopTransaction".lower():
            if not self.charge_can_stop(req_payload["transactionId"] if "transactionId" in req_payload else 0):
                resp_payload["status"] = "Rejected"
            else:
                next_async_task = utility.run_with_delay(self.flow_charge_stop("Remote"), 2)

        if req_action == "ReserveNow".lower():
            reserve_options: typing.Dict[str, typing.Any] = self._reserve_now_options_from_payload(req_payload)
            if reserve_options.get("connectorId") is None:
                resp_payload = {"status": "Rejected"}
            elif not self.reserve_can_accept(reserve_options.get("connectorId")):
                resp_payload = {"status": "Occupied"}
            else:
                resp_payload = {"status": "Accepted"}
                next_async_task = utility.run_with_delay(self.flow_reserve(reserve_options), 2)

        if req_action == "CancelReservation".lower():
            cancel_reservation_id: typing.Optional[int] = req_payload.get("reservationId")
            if not self.reserve_can_cancel(cancel_reservation_id):
                resp_payload = {"status": "Rejected"}
            else:
                resp_payload = {"status": "Accepted"}
                next_async_task = utility.run_with_delay(
                    self.flow_reservation_cancel(cancel_reservation_id), 2)

        if req_action == "Reset".lower():
            next_async_task = utility.run_with_delay(self.__reset(), 2)

        if resp_payload is None:
            self.logger.warning(f"Device Read, Request, Unknown or not supported: {req_action}")
            return
        await self.by_middleware_req_response_ready(req_id, resp_payload)
        if next_async_task is not None:
            asyncio.create_task(self.__run_backend_triggered(next_async_task))

    async def __reset(self) -> None:
        """Reconnect for a backend Reset; if that fails, report it so the
        Simulator's retrying reconnect takes over."""
        if await self.re_initialize():
            return
        await self.handle_error({"message": "Reconnect after Reset failed"}, ErrorReasons.ConnectionError)

    async def __run_backend_triggered(self, flow: typing.Awaitable) -> None:
        """Run a backend-triggered flow with the error handling timed flows get
        in Simulator.task_start."""
        try:
            await flow
        except Exception as err:
            await self.handle_error(ErrorMessage(err).get(), ErrorReasons.UnknownException)

    async def by_middleware_req_response_ready(self, req_id, resp_payload):
        if resp_payload is None:
            return
        resp = f"""[{MessageTypes.Resp.value},"{req_id}",{json.dumps(resp_payload)}]"""
        await self._ws.send(resp)
        self.logger.debug(f"Device Read, Request, Responded:\n{resp}")

    async def flow_charge_stop(self, stop_reason: typing.Optional[str] = None):
        self._request_charge_stop(stop_reason)
        pass
