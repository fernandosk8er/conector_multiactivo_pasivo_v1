import asyncio
import io
import unittest
from receptor_multi_activo import Receiver

class ProtocolEnvelopeTests(unittest.IsolatedAsyncioTestCase):
    async def test_authenticate_is_top_level_protocol_message(self):
        receiver = Receiver({'auth': {'ssid': 'TEST_ONLY'}}, {}, io.StringIO())
        sent = []
        async def fake_send(payload):
            sent.append(payload)
            rid = payload['request_id']
            receiver.pending[rid][0].set_result({'name': 'authenticated', 'msg': True, 'request_id': rid})
        receiver.send = fake_send
        response = await receiver.outer('authenticate', {'ssid': 'TEST_ONLY'}, ['authenticated'])
        self.assertTrue(response['msg'])
        self.assertEqual(sent[0]['name'], 'authenticate')
        self.assertEqual(sent[0]['msg'], {'ssid': 'TEST_ONLY'})
        self.assertNotIn('version', sent[0]['msg'])

if __name__ == '__main__':
    unittest.main()
