import json
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
import relay


class RelayTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = Path(self.tmp.name) / 'queue.db'
        self.db = relay.connect(self.path)
        relay.enqueue(self.db, 'evt-1', {'content': 'Test'})

    def tearDown(self):
        self.db.close()
        self.tmp.cleanup()

    def test_persistence_and_idempotency(self):
        self.db.close()
        self.db = relay.connect(self.path)
        self.assertFalse(relay.enqueue(self.db, 'evt-1', {'content': 'Test'}))
        with self.assertRaises(ValueError):
            relay.enqueue(self.db, 'evt-1', {'content': 'Different'} )

    def test_rate_limit_then_success(self):
        result = relay.process_one(self.db, 'unused', lambda *a: (429, '30'), now=100)
        self.assertEqual(result['next_due'], 130)
        self.assertIsNone(relay.process_one(self.db, 'unused', now=129))
        result = relay.process_one(self.db, 'unused', lambda *a: (204, None), now=130)
        self.assertEqual(result['state'], 'delivered')
        self.assertEqual(self.db.execute('SELECT COUNT(*) FROM attempts').fetchone()[0], 2)

    def test_permanent_error_and_attempt_limit(self):
        result = relay.process_one(self.db, 'unused', lambda *a: (401, None), now=0)
        self.assertEqual(result['state'], 'failed')
        relay.enqueue(self.db, 'evt-2', {})
        result = relay.process_one(self.db, 'unused', lambda *a: (503, None), now=0, max_attempts=1)
        self.assertEqual(result['state'], 'failed')

    def test_crash_rolls_back(self):
        def crash(*args):
            raise RuntimeError('Simulated worker interruption')
        with self.assertRaises(RuntimeError):
            relay.process_one(self.db, 'unused', crash, now=0)
        self.assertEqual(self.db.execute('SELECT attempts FROM events').fetchone()[0], 0)

    def test_retry_after_formats(self):
        self.assertEqual(relay.delay('Thu, 01 Jan 1970 00:02:00 GMT', 100, 1), 20)
        self.assertEqual(relay.delay('nan', 100, 1), 2)
        self.assertEqual(relay.delay('invalid', 100, 1), 2)

    def test_real_http_transport(self):
        received = []
        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                received.append((self.headers['Idempotency-Key'], json.loads(self.rfile.read(int(self.headers['Content-Length'])))))
                self.send_response(204)
                self.end_headers()
            def log_message(self, *args):
                pass
        server = HTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            result = relay.process_one(self.db, f'http://127.0.0.1:{server.server_port}', now=0)
            self.assertEqual(result['state'], 'delivered')
            self.assertEqual(received, [('evt-1', {'content': 'Test'})])
        finally:
            server.shutdown()
            server.server_close()
            thread.join()


if __name__ == '__main__':
    unittest.main()
