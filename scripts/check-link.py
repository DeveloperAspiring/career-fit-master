"""Offline tests for the common network client in the pinned primary and secondary checkouts."""
import socket
import struct
import subprocess
import sys
from pathlib import Path
import tempfile
import time
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT/"slave/primary"))
import dart_link as link


class Transport(unittest.TestCase):
    def test_pinned_clients(self):
        self.assertEqual((ROOT/"slave/primary/dart_link.py").read_bytes().replace(b"\r\n",b"\n"),
                         (ROOT/"slave/secondary/dart_link.py").read_bytes().replace(b"\r\n",b"\n"))

    def test_traversal_and_oversized_frames(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            left, right = socket.socketpair()
            with left, right:
                for name in ("../escape", "vault/../escape", "bindings/C:secret", "inputs/CON", "profile"):
                    with self.assertRaises(ValueError):
                        link.download(left, root, [name])
                right.sendall(struct.pack(">I", 16385))
                with self.assertRaises(ValueError):
                    link.read(left)
                right.sendall(struct.pack(">I", link.MAX_FILE+1))
                with self.assertRaises(ValueError):
                    link.download(left, root, ["vault/valid"])
                self.assertEqual(list(root.iterdir()), [])

    def test_incomplete_frame(self):
        left, right = socket.socketpair()
        with left, right:
            right.sendall(struct.pack(">I", 32)+b"x")
            right.shutdown(socket.SHUT_WR)
            with self.assertRaises(EOFError):
                link.read(left)

    def test_parent_death_stops_computation(self):
        with tempfile.TemporaryDirectory() as directory:
            marker = Path(directory)/"ticks"
            parent = subprocess.Popen([sys.executable, "-B", __file__, "watch", str(marker)])
            try:
                end = time.monotonic()+15
                while time.monotonic()<end and not marker.exists():
                    time.sleep(.05)
                self.assertTrue(marker.is_file())
            finally:
                parent.kill()
                parent.wait(timeout=10)
            time.sleep(1)
            before = marker.stat().st_size
            time.sleep(.5)
            self.assertEqual(marker.stat().st_size, before)


def tick(marker):
    for _ in range(200):
        with Path(marker).open("ab") as f:
            f.write(b"x")
        time.sleep(.1)


if __name__ == "__main__":
    if len(sys.argv)==3 and sys.argv[1]=="watch":
        import multiprocessing as mp
        child = mp.get_context("spawn").Process(target=link.run_bound, args=(tick, sys.argv[2]))
        child.start()
        child.join()
    else:
        unittest.main()
