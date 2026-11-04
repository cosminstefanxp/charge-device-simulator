import asyncio
import logging
import typing

from . import utility
from .error_reasons import ErrorReasons
from ..model.error_message import ErrorMessage
from .abstract import DeviceAbstract
from .flows import Flows
from .frequent_flow_options import FrequentFlowOptions


class Simulator:
    __logger = logging.getLogger(__name__)

    @property
    def logger(self) -> logging.Logger:
        return self.__logger

    def __init__(self, device: DeviceAbstract):
        self.device = device
        self.name = ''
        self.is_ended = False
        self.flow_charge_options: dict = {}
        self.frequent_flow_enabled = True
        self.is_interactive = False
        self.frequent_flows: typing.Dict[Flows, FrequentFlowOptions] = {}
        self.on_error = []
        # True while (re)connecting, so errors raised meanwhile don't start a
        # second, concurrent reconnect.
        self._connecting = False
        self._re_initialize_task: typing.Optional[asyncio.Task] = None

    async def loop_flow_frequent(self):
        time_loop = 0
        tasks: typing.Dict[str, asyncio.tasks.Task] = {}
        while not self.is_ended:
            await asyncio.sleep(1)
            time_loop += 1

            f_flow: Flows
            for f_flow in self.frequent_flows:
                if f_flow.name in tasks and not tasks[f_flow.name].done():
                    continue
                f_options = self.frequent_flows[f_flow]
                f_options_delay_seconds = f_options.delay_seconds
                if f_options_delay_seconds <= 0:
                    f_options_delay_seconds = 60
                if (
                        f_options.run_last_time < 0 or
                        time_loop - f_options.run_last_time >= f_options_delay_seconds
                ) and (
                        f_options.count < 0 or
                        f_options.run_counter < f_options.count
                ):
                    task_def = None
                    if f_flow == Flows.Heartbeat:
                        task_def = self.device.flow_heartbeat()
                    elif f_flow == Flows.Authorize:
                        task_def = self.device.flow_authorize(
                            self.flow_charge_options)
                    elif f_flow == Flows.Charge:
                        task_def = self.device.flow_charge(
                            True,
                            self.flow_charge_options
                        )
                    elif f_flow == Flows.StatusPreparing:
                        task_def = self.device.flow_status_preparing()
                    if task_def is not None:
                        self.logger.info(
                            f"Frequent Flow, Started, Flow: {f_flow}, Time: {time_loop}")
                        tasks[f_flow.name] = asyncio.create_task(self.task_start(task_def))
                    f_options.run_counter += 1
                    f_options.run_last_time = time_loop

            if len(list(filter(
                    lambda x:
                    self.frequent_flows[x].count < 0 or
                    self.frequent_flows[x].run_counter < self.frequent_flows[x].count,
                    self.frequent_flows
            ))) <= 0:
                self.logger.info(
                    f"No more frequent flow to run, wait for running tasks")
                await asyncio.gather(*(tasks.values()))
                self.logger.info(f"No more frequent flow to run, exiting loop")
                break
        pass

    async def task_start(self, task_def):
        try:
            await task_def
        except Exception as e:
            await self.device.handle_error(ErrorMessage(e).get(), ErrorReasons.UnknownException)

    async def initialize(self):
        self.device.on_error = self.on_error
        self.device.on_error.append(self.device_on_error)
        self.logger.info("Initialize")
        await self._connect(self.device.initialize)
        pass

    async def re_initialize(self):
        self.logger.info("Re-Initialize")
        await self._connect(self.device.re_initialize)
        pass

    async def _connect(self, attempt: typing.Callable[[], typing.Awaitable[bool]]) -> None:
        """Run `attempt` every 10 seconds until it succeeds or the simulator
        ended (the device's initialize swallows end()'s cancellation)."""
        self._connecting = True
        try:
            while not await attempt() and not self.is_ended:
                await asyncio.sleep(10)
        finally:
            self._connecting = False

    async def device_on_error(self, desc, reason: ErrorReasons):
        # A closed socket reconnects at once too. In its own task: this runs
        # inside the close watcher (which re_initialize cancels) or inside
        # task_start's except block (whose exception would taint later logs).
        if (reason in (ErrorReasons.UnknownException, ErrorReasons.ConnectionError)
                and not self._connecting and not self.is_ended):
            self._connecting = True
            self._re_initialize_task = asyncio.create_task(self.re_initialize())
        pass

    async def lifecycle_start(self):
        # Interactive sessions should drop back to the menu on a rejected
        # response instead of sys.exit'ing the process. Toggled here (rather
        # than in initialize) so callers can flip is_interactive after
        # initialize() completes; common pattern in play_ground.py.
        if self.is_interactive:
            self.device.error_exit = False
        tasks = []
        if self.is_interactive:
            tasks.append(self.loop_interactive())
        if self.frequent_flow_enabled:
            tasks.append(self.loop_flow_frequent())
        await asyncio.gather(*tasks)

    async def end(self):
        self.is_ended = True
        # Or a reconnect in flight would bring the device back up.
        if self._re_initialize_task is not None:
            self._re_initialize_task.cancel()
        await self.device.end()
        pass

    async def loop_interactive(self):
        await utility.run_menu("What should I do?", [
            utility.MenuEntry("Exit", is_back=True, shortcut="0"),
            utility.MenuEntry("Flow charge", self._interactive_flow_charge, shortcut="1"),
            utility.MenuEntry("Flow heartbeat", self.device.flow_heartbeat, shortcut="2"),
            utility.MenuEntry("Flow authorize", self._interactive_flow_authorize, shortcut="3"),
            utility.MenuEntry("Single message", self.device.loop_interactive_custom, shortcut="s"),
        ])

    async def _interactive_flow_charge(self) -> None:
        options = await self._prompt_options_with_id_tag()
        await self.device.flow_charge(True, options)

    async def _interactive_flow_authorize(self) -> None:
        options = await self._prompt_options_with_id_tag()
        await self.device.flow_authorize(options)

    async def _prompt_options_with_id_tag(self) -> typing.Dict[str, typing.Any]:
        """Prompt for an idTag, defaulting to the configured one. Returns the
        stored options dict unchanged when the operator keeps the default
        (preserves identity for any subsequent state mutation by actions); a
        shallow copy with the override otherwise."""
        default_id_tag: str = self.flow_charge_options.get("idTag", "")
        chosen: str = await utility.prompt_text("idTag", default=default_id_tag)
        if chosen == default_id_tag:
            return self.flow_charge_options
        options: typing.Dict[str, typing.Any] = dict(self.flow_charge_options)
        options["idTag"] = chosen
        return options
