import queue
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from golmar import ust


def make_link(asleep):
    link = ust.UstLink.__new__(ust.UstLink)
    link._inbox = queue.Queue()
    link._lock = threading.Lock()
    link._asleep_since = 0.0
    link.alive = True
    link.heard_at = 0.0
    link.device_uid = "monitor"
    link.asleep = asleep
    link.closed_at = None
    link.device_type = "normal"
    return link


def message(text):
    return SimpleNamespace(payload=text)


class VideoNegotiationTest(unittest.TestCase):
    def test_late_answer_while_waiting_for_state(self):
        link = make_link(False)
        requests = iter([{"session-flag": "first"}, {"session-flag": "second"}])
        response = {"session-flag": "first", "loc-udpport": 50000}

        def publish(command, data):
            if data["session-flag"] == "second":
                link._inbox.put({"header": {"command": "p2pconnect"}, "content": response})

        link.publish = publish
        with patch.object(ust, "ANSWER_TIMEOUT", 0), patch.object(ust, "AWAKE_GRACE", 0):
            result = link.connect(lambda: next(requests), 1)
        self.assertEqual(result[0]["session-flag"], "first")
        self.assertEqual(result[1], response)

    def test_awake_monitor_is_asked_once_asleep(self):
        link = make_link(False)
        asked = []

        def publish(_command, request):
            asked.append(request["devSubState"])
            link._inbox.put({"header": {"command": "p2pconnect"},
                             "content": {"session-flag": request["session-flag"]}})

        link.publish = publish
        state = '{"header":{"command":"device-state"},"content":{"devid":"monitor","state-s":"aonline"}}'
        timer = threading.Timer(0.1, link._on_message, (None, None, message(state)))
        timer.start()
        self.addCleanup(timer.join)
        with patch.object(ust, "SETTLE", 0.05):
            self.assertIsNotNone(link.connect(lambda: {"session-flag": "first"}, 5))
        self.assertEqual(asked, ["sleep"])

    def test_monitor_that_stays_awake_is_still_asked(self):
        link = make_link(False)
        link.publish = lambda _command, request: link._inbox.put(
            {"header": {"command": "p2pconnect"}, "content": {}})
        with patch.object(ust, "AWAKE_GRACE", 0.05):
            result = link.connect(lambda: {"session-flag": "first"}, 5)
        self.assertEqual(result[0]["devSubState"], "awakened")

    def test_silent_reused_connection_gives_up_early(self):
        link = make_link(True)
        link.publish = lambda *_args: None
        with patch.object(ust, "FIRST_ANSWER_TIMEOUT", 0.05):
            started = time.monotonic()
            result = link.connect(lambda: {"session-flag": "first"}, 30, asked_at=started)
        self.assertIsNone(result)
        self.assertLess(time.monotonic() - started, 1)

    def test_stopped_request_returns(self):
        link = make_link(True)
        link.publish = lambda *_args: None
        self.assertIsNone(link.connect(lambda: {"session-flag": "first"}, 30, lambda: True))

    def test_state_is_tracked_between_videos(self):
        link = make_link(None)
        state = '{"header":{"command":"device-state"},"content":{"devid":"%s","state-s":"%s"}}'
        link._on_message(None, None, message(state % ("monitor", "aoffline")))
        self.assertIs(link.asleep, False)
        link._on_message(None, None, message(state % ("other", "aonline")))
        self.assertIs(link.asleep, False)
        for _ in range(ust.MAX_INBOX + 20):
            link._on_message(None, None, message(state % ("monitor", "aonline")))
        self.assertIs(link.asleep, True)
        self.assertGreater(link._asleep_since, 0)
        self.assertEqual(link._inbox.qsize(), ust.MAX_INBOX)
