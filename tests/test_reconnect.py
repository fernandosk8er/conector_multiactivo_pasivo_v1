import asyncio
import io
import unittest

from receptor_multi_activo import Receiver, retry_delay


class RetryPolicyTests(unittest.TestCase):
    def test_exponential_backoff_is_capped(self):
        self.assertEqual(retry_delay(1), 2)
        self.assertEqual(retry_delay(2), 4)
        self.assertEqual(retry_delay(3), 8)
        self.assertEqual(retry_delay(20), 30)


class ReaderDisconnectTests(unittest.IsolatedAsyncioTestCase):
    async def test_reader_signals_when_websocket_stream_ends(self):
        class EmptyWebSocket:
            def __aiter__(self):
                return self

            async def __anext__(self):
                raise StopAsyncIteration

        receiver = Receiver({}, {}, io.StringIO())
        receiver.ws = EmptyWebSocket()
        receiver.disconnected.clear()
        await receiver.read_loop()
        self.assertTrue(receiver.disconnected.is_set())
        self.assertIn("terminó", receiver.disconnect_reason)


if __name__ == "__main__":
    unittest.main()
