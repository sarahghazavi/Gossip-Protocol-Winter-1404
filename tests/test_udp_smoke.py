import json
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import unittest
import uuid

ROOT = Path(__file__).resolve().parents[1]


def events(path):
    result = []
    for line in path.read_text().splitlines():
        try:
            result.append(json.loads(line))
        except json.JSONDecodeError:
            pass  # The child may still be writing its final log line.
    return result


class UdpSmokeTests(unittest.TestCase):
    def run_network(self, node_file, extra=()):
        processes = []
        handles = []
        with tempfile.TemporaryDirectory() as temporary:
            paths = [Path(temporary) / f'n{i}.log' for i in range(3)]
            # Reserve unique ephemeral ports until all three have been selected.
            reservations = [socket.socket(socket.AF_INET, socket.SOCK_DGRAM) for _ in range(3)]
            try:
                for sock in reservations:
                    sock.bind(('127.0.0.1', 0))
                ports = [sock.getsockname()[1] for sock in reservations]
            finally:
                for sock in reservations:
                    sock.close()
            try:
                for i, port in enumerate(ports):
                    command = [sys.executable, str(ROOT / node_file), '--port', str(port),
                               '--fanout', '3', '--seed', str(42 + i),
                               '--ping-interval', '0.2', '--peer-timeout', '5',
                               '--get-peers-interval', '0.2', *extra]
                    if i:
                        command += ['--bootstrap', f'127.0.0.1:{ports[0]}']
                    handle = paths[i].open('w')
                    handles.append(handle)
                    processes.append(subprocess.Popen(command, cwd=temporary,
                        stdin=subprocess.DEVNULL, stdout=handle, stderr=subprocess.STDOUT))
                    # Wait for the seed socket before starting a peer.
                    self.wait_for(lambda: any(e.get('event') == 'node_started' for e in events(paths[i])),
                                  processes, paths)
                self.wait_for(lambda: all(any(e.get('event') == 'peer_added' for e in events(p)) for p in paths),
                              processes, paths)
                message_id = str(uuid.uuid4())
                packet = {
                    'version': 1, 'msg_id': message_id, 'msg_type': 'GOSSIP',
                    'sender_id': 'smoke-test', 'sender_addr': '127.0.0.1:9999',
                    'timestamp_ms': int(time.time() * 1000), 'ttl': 8,
                    'payload': {'topic': 'test', 'data': 'hello', 'origin_id': 'smoke-test'},
                }
                encoded = json.dumps(packet).encode()
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
                    sender.sendto(encoded, ('127.0.0.1', ports[0]))
                    self.wait_for(lambda: all(any(e.get('event') == 'gossip_delivered' and
                        e.get('msg_id') == message_id for e in events(p)) for p in paths), processes, paths)
                    # Deliver the same message to every node; none should emit it twice.
                    for port in ports:
                        sender.sendto(encoded, ('127.0.0.1', port))
                time.sleep(0.3)
                for p in paths:
                    deliveries = [e for e in events(p) if e.get('event') == 'gossip_delivered'
                                  and e.get('msg_id') == message_id]
                    self.assertEqual(len(deliveries), 1, p.read_text())
            finally:
                for process in processes:
                    if process.poll() is None:
                        process.terminate()
                for process in processes:
                    try:
                        process.wait(timeout=3)
                    except subprocess.TimeoutExpired:
                        process.kill()
                        process.wait()
                for handle in handles:
                    handle.close()

    def wait_for(self, condition, processes, paths):
        deadline = time.monotonic() + 8
        while time.monotonic() < deadline:
            self.assertTrue(all(p.poll() is None for p in processes),
                            '\n'.join(p.read_text() for p in paths if p.exists()))
            if condition():
                return
            time.sleep(0.05)
        self.fail('UDP condition timed out:\n' + '\n'.join(p.read_text() for p in paths if p.exists()))

    def test_phase1_push_delivery_and_deduplication(self):
        self.run_network('phase1-3/node.py')

    def test_phase4_push_delivery_and_deduplication(self):
        self.run_network('phase4/node.py', ('--mode', 'push'))

    def test_phase4_hybrid_delivery_and_deduplication(self):
        self.run_network('phase4/node.py', ('--mode', 'hybrid', '--pull-interval', '0.2'))

    def test_experiment_entry_points_accept_help_from_repo_root(self):
        for path in ('phase1-3/phase3.py', 'phase4/phase4_part1.py'):
            with self.subTest(path=path):
                result = subprocess.run([sys.executable, str(ROOT / path), '--help'],
                                        cwd=ROOT, text=True, capture_output=True, check=True)
                self.assertIn('--node-file', result.stdout)


if __name__ == '__main__':
    unittest.main()
