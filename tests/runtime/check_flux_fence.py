"""The fence's Patroni watchdog driver against a fence that answers its protocol.

Run with /opt/patroni/bin/python inside the built image; no database needed.
"""
import os
import shutil
import socket
import tempfile
import threading
import unittest

from unittest.mock import Mock, patch

from patroni.watchdog import Watchdog, WatchdogError
from patroni.watchdog.base import WatchdogBase
from flux_fence import FenceWatchdog


class FakeFence(object):
    """Answers the fence protocol on a Unix socket and records every line it was sent."""

    def __init__(self, path):
        self.path = path
        self.lines = []
        self.replies = {}
        self.on_line = None
        self.server = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.server.bind(path)
        self.server.listen(4)
        self.conns = []
        threading.Thread(target=self._serve, daemon=True).start()

    def _serve(self):
        while True:
            try:
                conn, _ = self.server.accept()
            except OSError:
                return
            self.conns.append(conn)
            threading.Thread(target=self._answer, args=(conn,), daemon=True).start()

    def _answer(self, conn):
        buf = b''
        while True:
            try:
                chunk = conn.recv(256)
            except OSError:
                return
            if not chunk:
                return
            buf += chunk
            while b'\n' in buf:
                line, buf = buf.split(b'\n', 1)
                line = line.decode()
                self.lines.append(line)
                if self.on_line:
                    self.on_line(line)
                reply = self.replies.get(line, self.replies.get(line.split(' ')[0], 'ok 60' if line != 'V' else 'ok'))
                conn.sendall(reply.encode() + b'\n')

    def drop_connections(self):
        for conn in self.conns:
            try:
                conn.shutdown(socket.SHUT_RDWR)
            except OSError:  # macOS: the peer has closed it already
                pass
            conn.close()
        self.conns = []

    def close(self):
        self.server.close()
        self.drop_connections()


class TestFenceWatchdog(unittest.TestCase):

    def setUp(self):
        # A short directory: a Unix socket's path is limited to about 100 bytes.
        self.dir = tempfile.mkdtemp(prefix='fence')
        self.path = os.path.join(self.dir, 's')
        self.fence = FakeFence(self.path)
        self.wd = FenceWatchdog.from_config({'device': self.path})

    def tearDown(self):
        self.fence.close()
        shutil.rmtree(self.dir)

    def test_open_arms_keepalives_renew_and_close_disarms(self):
        with patch('flux_fence.time.monotonic', return_value=100.0):
            self.assertFalse(self.wd.is_running)
            self.wd.open()
            self.assertTrue(self.wd.is_running)
            self.assertEqual(self.wd.set_timeout(25), 25)
            self.assertEqual(self.wd.get_timeout(), 25)
            self.wd.keepalive()
            self.wd.keepalive_until(112.5)
            self.wd.keepalive_until(float('-inf'))
            self.wd.close()
        self.assertFalse(self.wd.is_running)
        self.assertEqual(self.fence.lines, ['arm 60 160.000000', 'timeout 25', 'ping 125.000000', 'ping 112.500000',
                                            'ping 0.000001', 'V'])

    def test_a_restarted_fence_is_armed_again_before_the_command(self):
        clock = [100.0]
        with patch('flux_fence.time.monotonic', side_effect=lambda: clock[0]):
            self.wd.open()
            self.wd.set_timeout(25)
            self.fence.drop_connections()
            clock[0] = 110.0
            self.wd.keepalive()
        # Armed again with the deadline it had: never past the members' cover.
        self.assertEqual(self.fence.lines, ['arm 60 160.000000', 'timeout 25', 'arm 25 125.000000',
                                            'ping 135.000000'])

    def test_a_restarted_fence_keeps_its_deadline_when_the_command_fails(self):
        clock = [100.0]
        with patch('flux_fence.time.monotonic', side_effect=lambda: clock[0]):
            self.wd.open()
            self.wd.keepalive_until(110)
            self.fence.drop_connections()
            clock[0] = 130.0
            self.fence.replies['ping'] = 'error not a positive number of seconds'
            self.assertRaises(WatchdogError, self.wd.keepalive_until, 160)
        # The deadline (110) had passed when it was armed again: it fires at once, not a full timeout later.
        self.assertEqual(self.fence.lines[-2:], ['arm 60 110.000000', 'ping 160.000000'])
        self.assertEqual(self.wd.deadline, 110)

    def test_a_fence_that_cannot_be_reached_or_refuses_raises(self):
        self.fence.replies['ping'] = 'error not a positive number of seconds'
        self.wd.open()
        self.assertRaises(WatchdogError, self.wd.keepalive)
        self.fence.close()
        os.unlink(self.path)
        self.assertRaises(WatchdogError, self.wd.keepalive)

    def test_a_fence_that_fired_is_not_running_and_is_armed_again(self):
        self.wd.open()
        self.fence.replies['ping'] = 'error fired'
        self.assertRaises(WatchdogError, self.wd.keepalive)
        self.assertFalse(self.wd.is_running)
        self.assertEqual(self.wd.deadline, float('-inf'))
        self.assertRaises(WatchdogError, self.wd.keepalive_until, 5)
        self.assertFalse(self.wd.is_running)
        del self.fence.replies['ping']
        self.wd.open()
        self.assertTrue(self.wd.is_running)
        self.assertEqual([line.split(' ')[0] for line in self.fence.lines], ['arm', 'ping', 'ping', 'arm'])

    def test_the_watchdog_activates_a_fence_that_fired_again(self):
        wd = Watchdog({'ttl': 30, 'loop_wait': 10,
                       'watchdog': {'mode': 'required', 'driver': 'flux_fence.FenceWatchdog',
                                    'device': self.path, 'safety_margin': 5}})
        self.assertTrue(wd.activate())
        self.fence.replies['ping'] = 'error fired'
        wd.keepalive()
        self.assertFalse(wd.is_running)
        del self.fence.replies['ping']
        self.assertTrue(wd.activate())
        self.assertTrue(wd.is_running)
        self.assertEqual([line.split(' ')[0] for line in self.fence.lines],
                         ['arm', 'timeout', 'ping', 'arm', 'timeout'])

    def test_the_deadline_given_is_recorded_from_before_sending(self):
        clock = [100.0]
        # Each command takes a second to answer: a deadline taken after the reply would be a second late.
        self.fence.on_line = lambda line: clock.__setitem__(0, clock[0] + (line != 'status'))
        with patch('flux_fence.time.monotonic', side_effect=lambda: clock[0]):
            self.assertIsNone(self.wd.deadline)
            self.wd.open()
            self.assertEqual(self.wd.deadline, 160)
            self.wd.set_timeout(25)
            self.assertEqual(self.wd.deadline, 126)
            self.wd.keepalive()
            self.assertEqual(self.wd.deadline, 127)
            self.wd.set_timeout(50)  # a longer timeout does not move the deadline
            self.assertEqual(self.wd.deadline, 127)
            self.wd.keepalive_until(108)
            self.assertEqual(self.wd.deadline, 108)
            self.wd.set_timeout(25)
            self.wd.keepalive_until(500)
            self.assertEqual(self.wd.deadline, 106 + 25)
            self.wd.close()
            self.assertIsNone(self.wd.deadline)

    def test_the_watchdog_knows_when_the_fence_deadline_passed(self):
        clock = [100.0]
        with patch('flux_fence.time.monotonic', side_effect=lambda: clock[0]), \
                patch('patroni.watchdog.base.time.monotonic', side_effect=lambda: clock[0]):
            wd = Watchdog({'ttl': 30, 'loop_wait': 10,
                           'watchdog': {'mode': 'required', 'driver': 'flux_fence.FenceWatchdog',
                                        'device': self.path, 'safety_margin': 5}})
            self.assertFalse(wd.deadline_passed)
            self.assertTrue(wd.activate())
            clock[0] = 124.9
            self.assertFalse(wd.deadline_passed)
            clock[0] = 125.0
            self.assertTrue(wd.deadline_passed)
            wd.keepalive()
            self.assertFalse(wd.deadline_passed)
            wd.disable()
            clock[0] = 500.0
            self.assertFalse(wd.deadline_passed)

    def test_a_fence_that_fired_early_has_no_deadline_left(self):
        self.wd.open()
        deadline = self.wd.deadline
        self.assertGreater(deadline, 0)
        self.fence.replies['status'] = 'fired'
        self.assertEqual(self.wd.deadline, float('-inf'))
        self.fence.close()
        os.unlink(self.path)
        self.assertEqual(self.wd.deadline, deadline)

    def test_close_without_arming_sends_nothing(self):
        self.wd.close()
        self.assertEqual(self.fence.lines, [])

    def test_describe_and_health(self):
        self.assertEqual(self.wd.describe(), 'fence at ' + self.path)
        self.assertTrue(self.wd.is_healthy)
        self.fence.close()
        os.unlink(self.path)
        self.assertFalse(self.wd.is_healthy)
        self.assertTrue(self.wd.has_set_timeout())


class TestWatchdogDeadlines(unittest.TestCase):

    def _watchdog(self, driver):
        return Watchdog({'ttl': 30, 'loop_wait': 10, 'watchdog': {'mode': 'required', 'driver': driver,
                                                                  'device': '/nonexistent'}})

    def test_only_a_running_fence_takes_deadlines(self):
        wd = self._watchdog('flux_fence.FenceWatchdog')
        self.assertIsInstance(wd.impl, FenceWatchdog)
        self.assertFalse(wd.takes_deadlines)
        self.assertFalse(wd.keepalive_until(5))
        with patch.object(FenceWatchdog, '_command', Mock(return_value='ok 60')) as command:
            self.assertTrue(wd.activate())
            self.assertTrue(wd.takes_deadlines)
            self.assertTrue(wd.keepalive_until(5))
            self.assertEqual(command.call_args[0], ('ping 5.000000',))
            command.side_effect = WatchdogError('gone')
            self.assertFalse(wd.keepalive_until(5))

    def test_a_device_has_no_deadline_to_pass(self):
        wd = Watchdog({'ttl': 30, 'loop_wait': 10, 'watchdog': {'mode': 'off'}})
        self.assertFalse(wd.deadline_passed)

    def test_a_running_device_takes_no_deadlines(self):
        wd = Watchdog({'ttl': 30, 'loop_wait': 10, 'watchdog': {'mode': 'off'}})
        self.assertFalse(wd.takes_deadlines)
        self.assertFalse(wd.keepalive_until(5))

        class Device(WatchdogBase):
            is_running = True

            def open(self):
                pass

            def close(self):
                pass

            def keepalive(self):
                pass

            def get_timeout(self):
                return 25
        wd.impl, wd.active = Device(), True
        self.assertFalse(wd.takes_deadlines)
        self.assertFalse(wd.keepalive_until(5))


if __name__ == '__main__':
    unittest.main()
