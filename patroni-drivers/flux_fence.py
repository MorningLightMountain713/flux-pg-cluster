"""Patroni's watchdog driver for the fence (``watchdog.driver: flux_fence.FenceWatchdog``), which stops PostgreSQL and
not the host: ``flux-agent fence``, a process reached through a Unix socket.

The fence process, outside Patroni, stops every PostgreSQL process of its container when an armed deadline passes.
One line per command, each answered with one line:

* ``arm <seconds> <deadline>``: arm with this timeout and deadline;
* ``timeout <seconds>``: set the timeout, bringing an armed deadline forward to it if that is sooner;
* ``ping <deadline>``: move the deadline;
* ``V``: disarm.

A deadline is a moment of ``time.monotonic()``, the same clock in both processes, and at most the timeout from the
command's arrival.

``arm``, ``timeout`` and ``ping`` answer ``ok <timeout>``; a ``ping`` to a fence that is not armed answers
``error fired`` or ``error disarmed``, and the driver then reports itself not running. A connection closed without
``V`` leaves the fence armed.
"""
import logging
import socket
import time

from typing import Any, Dict, Optional

from patroni.watchdog.base import WatchdogBase, WatchdogError

logger = logging.getLogger(__name__)


class FenceWatchdog(WatchdogBase):
    """Patroni's side of the fence: arms it when opened, renews it on each keepalive, disarms it when closed."""

    takes_deadlines = True
    DEFAULT_SOCKET = '/run/flux-fence/fence.sock'
    # Armed with this until Patroni sets the timeout it computed.
    INITIAL_TIMEOUT = 60
    # Seconds one command may take: the fence answers at once.
    REQUEST_TIMEOUT = 2

    def __init__(self, path: str) -> None:
        self.path = path
        self._sock: Optional[socket.socket] = None
        self._buffer = b''
        self._timeout = self.INITIAL_TIMEOUT
        self._armed = False
        self._deadline: Optional[float] = None

    @classmethod
    def from_config(cls, config: Dict[str, Any]) -> 'FenceWatchdog':
        return cls(config.get('device', cls.DEFAULT_SOCKET))

    @property
    def is_running(self) -> bool:
        return self._armed

    @property
    def is_healthy(self) -> bool:
        """Whether the fence answers: a member without one doesn't race for the leader key it would have to give up."""
        try:
            self._command('status')
            return True
        except WatchdogError:
            return False

    def describe(self) -> str:
        return 'fence at {0}'.format(self.path)

    def _connect(self) -> None:
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.settimeout(self.REQUEST_TIMEOUT)
        try:
            sock.connect(self.path)
        except OSError:
            sock.close()
            raise
        self._sock, self._buffer = sock, b''

    def _drop(self) -> None:
        if self._sock:
            self._sock.close()
        self._sock, self._buffer = None, b''

    def _exchange(self, line: str) -> str:
        if not self._sock:
            raise OSError('not connected')
        self._sock.sendall(line.encode('ascii') + b'\n')
        while b'\n' not in self._buffer:
            chunk = self._sock.recv(256)
            if not chunk:
                raise OSError('the fence closed the connection')
            self._buffer += chunk
        reply, self._buffer = self._buffer.split(b'\n', 1)
        return reply.decode('ascii', 'replace').strip()

    def _command(self, line: str) -> str:
        """Send *line*. A fence that restarted comes back disarmed, so after reconnecting an armed watchdog arms it
        again, with the deadline it had, before the command."""
        for attempt in range(2):
            try:
                if not self._sock:
                    self._connect()
                    if self._armed and self._deadline is not None and not line.startswith('arm '):
                        self._check(self._exchange(self._arm_command(self._deadline)))
                return self._check(self._exchange(line))
            except OSError as e:
                self._drop()
                if attempt:
                    raise WatchdogError('{0}: {1}'.format(self.describe(), e))
        raise AssertionError('unreachable')  # pragma: no cover

    def _check(self, reply: str) -> str:
        if reply.startswith('error'):
            if reply in ('error fired', 'error disarmed'):
                # The fence is not armed: Patroni activates the watchdog again, or demotes if that fails.
                self._armed = False
            if reply == 'error fired' and self._deadline is not None:
                self._deadline = float('-inf')  # it can fire before its deadline on this process's clock
            raise WatchdogError('{0} refused: {1}'.format(self.describe(), reply))
        return reply

    def _arm_command(self, deadline: float) -> str:
        return 'arm {0} {1:.6f}'.format(self._timeout, max(deadline, 0.000001))

    @property
    def deadline(self) -> Optional[float]:
        """The deadline the fence was last given, or a moment long past if the fence has fired: it sees a pause of this
        machine, which this process's clock doesn't. ``None`` while not armed by us."""
        if self._armed:
            try:
                if self._command('status') == 'fired':
                    return float('-inf')
            except WatchdogError:
                pass  # what it was given holds
        return self._deadline

    def open(self) -> None:
        deadline = time.monotonic() + self._timeout
        self._command(self._arm_command(deadline))
        self._armed = True
        self._deadline = deadline

    def close(self) -> None:
        if not self._armed:
            self._drop()
            return
        try:
            self._command('V')
            self._armed = False
            self._deadline = None
        finally:
            self._drop()

    def keepalive(self) -> None:
        self.keepalive_until(time.monotonic() + self._timeout)

    def keepalive_until(self, deadline: float) -> None:
        deadline = min(deadline, time.monotonic() + self._timeout)
        self._command('ping {0:.6f}'.format(max(deadline, 0.000001)))
        self._deadline = deadline

    def get_timeout(self) -> int:
        return self._timeout

    def has_set_timeout(self) -> bool:
        return True

    def set_timeout(self, timeout: int) -> int:
        deadline = time.monotonic() + timeout
        self._command('timeout {0}'.format(timeout))
        self._timeout = timeout
        if self._deadline is not None:
            self._deadline = min(self._deadline, deadline)
        return timeout
