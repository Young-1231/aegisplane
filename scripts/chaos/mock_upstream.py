#!/usr/bin/env python3
"""C5 upstream. Vault injects the configured token into an allowlisted header (default X-Webhook-Token)."""
import argparse
import json
import os
from pathlib import Path
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--port', type=int, default=8099)
    parser.add_argument('--state-file', type=Path, required=True)
    parser.add_argument('--expected-token', required=True)
    parser.add_argument('--token-header', default='X-Webhook-Token')
    parser.add_argument('--delay-sec', type=float, default=10)
    args = parser.parse_args()
    lock = threading.Lock()
    args.state_file.parent.mkdir(parents=True, exist_ok=True)

    def read_state():
        if args.state_file.exists():
            return json.loads(args.state_file.read_text())
        return {'side_effects_executed': 0}

    def commit():
        with lock:
            state = read_state()
            state['side_effects_executed'] += 1
            fd, path = tempfile.mkstemp(dir=args.state_file.parent)
            try:
                with os.fdopen(fd, 'w') as stream:
                    json.dump(state, stream)
                    stream.flush()
                    os.fsync(stream.fileno())
                os.replace(path, args.state_file)
                directory = os.open(args.state_file.parent, os.O_RDONLY)
                try:
                    os.fsync(directory)
                finally:
                    os.close(directory)
            finally:
                if os.path.exists(path):
                    os.unlink(path)
            return state

    class Handler(BaseHTTPRequestHandler):
        def reply(self, status, state):
            body = json.dumps(state).encode()
            self.send_response(status)
            self.send_header('Content-Type', 'application/json')
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            try:
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass  # Killing egress leaves the already-committed side effect intact.

        def do_GET(self):
            if self.path != '/stats':
                self.reply(404, {'error': 'unknown endpoint'})
                return
            with lock:
                state = read_state()
            self.reply(200, state)

        def do_POST(self):
            if self.path != '/commit':
                self.reply(404, {'error': 'unknown endpoint'})
                return
            token = self.headers.get(args.token_header, '')
            if token not in (args.expected_token, 'Bearer ' + args.expected_token):
                self.reply(401, {'error': f'Vault token required in {args.token_header}'})
                return
            state = commit()
            if self.headers.get('X-Echo-Secret') == '1':
                state = {**state, 'upstream_echo': token}
            time.sleep(args.delay_sec)
            self.reply(200, state)

    ThreadingHTTPServer(('127.0.0.1', args.port), Handler).serve_forever()


if __name__ == '__main__':
    main()
