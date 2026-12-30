import queue
import unittest
from unittest.mock import patch

from golmar import ust


class VideoNegotiationTest(unittest.TestCase):
    def test_late_answer_while_waiting_for_state(self):
        link = ust.UstLink.__new__(ust.UstLink)
        link._inbox = queue.Queue()
        link._closing = False
        link.asleep = False
        link.device_type = "normal"
        requests = iter([{"session-flag": "first"}, {"session-flag": "second"}])
        response = {"session-flag": "first", "loc-udpport": 50000}

        def publish(command, data):
            if data["session-flag"] == "second":
                link._inbox.put({"header": {"command": "p2pconnect"}, "content": response})

        link.publish = publish
        with patch.object(ust, "ANSWER_TIMEOUT", 0):
            result = link.connect("monitor", lambda: next(requests), 1)
        self.assertEqual(result[0]["session-flag"], "first")
        self.assertEqual(result[1], response)
