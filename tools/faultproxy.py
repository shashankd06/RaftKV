#!/usr/bin/env python3
"""Loopback frame proxy. Schedule rows are [start_ms, end_ms, action, optional_delay_ms]."""
import argparse
import json
import socket
import socketserver
import struct
import threading
import time
from collections import Counter

HOST = "127.0.0.1"

class Schedule:
    def __init__(self, rows):
        self.rows = rows
        self.start = None
        self.counts = Counter()
        self.lock = threading.Lock()

    def arm(self):
        self.start = time.monotonic()

    def effect(self):
        if self.start is None:
            return "", 0
        elapsed = (time.monotonic()-self.start)*1000
        for begin,end,action,*args in self.rows:
            if begin <= elapsed < end:
                with self.lock:
                    self.counts[action] += 1
                return action, args[0]/1000 if args else 0
        return "", 0

def exact(sock,n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n-len(buf))
        if not chunk:
            raise ConnectionError("closed")
        buf.extend(chunk)
    return bytes(buf)

class Relay(socketserver.BaseRequestHandler):
    def pump(self, source, dest):
        try:
            while True:
                header = exact(source,8)
                n, = struct.unpack("<I",header[4:])
                if n > 8388608:
                    return
                data = exact(source,n)
                action,delay = self.server.schedule.effect()
                if action == "close":
                    return
                if action == "partition":
                    continue
                # Preserve handshake ordering even when duplicating Raft RPCs.
                if data.startswith(b"M"):
                    if action == "drop":
                        continue
                    if action == "delay":
                        time.sleep(delay)
                    if action == "duplicate":
                        dest.sendall(header+data)
                dest.sendall(header+data)
        except OSError:
            pass
        finally:
            for sock in (source,dest):
                try:
                    sock.shutdown(socket.SHUT_RDWR)
                except OSError:
                    pass

    def handle(self):
        try:
            upstream = socket.create_connection((HOST,self.server.target),2)
        except OSError:
            return
        with upstream:
            upstream.settimeout(None)
            reverse = threading.Thread(target=self.pump,args=(upstream,self.request),daemon=True)
            reverse.start()
            self.pump(self.request,upstream)
            reverse.join()

class Proxy(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self,target,schedule,port=0):
        self.target = target
        self.schedule = schedule
        super().__init__((HOST,port),Relay)

    def launch(self):
        threading.Thread(target=self.serve_forever,args=(.02,),daemon=True).start()
        return self.server_address[1]

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("listen",type=int)
    parser.add_argument("target",type=int)
    parser.add_argument("schedule",type=json.loads)
    opts = parser.parse_args()
    rules = Schedule(opts.schedule)
    with Proxy(opts.target,rules,opts.listen) as server:
        rules.arm()
        server.serve_forever()
