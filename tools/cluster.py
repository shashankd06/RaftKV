#!/usr/bin/env python3
"""Local three-voter launcher shared with the process tests."""
import argparse
import os
from pathlib import Path
import signal
import socket
import subprocess
import time

HOST = "127.0.0.1"

def ports(n):
    held = [socket.socket() for _ in range(n)]
    try:
        for sock in held:
            sock.bind((HOST, 0))
        return [sock.getsockname()[1] for sock in held]
    finally:
        for sock in held:
            sock.close()

def encode(args):
    parts = [a if isinstance(a, bytes) else str(a).encode() for a in args]
    return b"*%d\r\n" % len(parts) + b"".join(b"$%d\r\n" % len(p)+p+b"\r\n" for p in parts)

def reply(stream):
    line = stream.readline()
    if not line.endswith(b"\r\n"):
        raise ConnectionError("truncated response")
    if line.startswith(b"$"):
        n = int(line[1:])
        if n == -1:
            return b"_"
        body = stream.read(n+2)
        if len(body) != n+2 or body[-2:] != b"\r\n":
            raise ConnectionError("truncated bulk")
        return b"$"+body[:-2]
    return line[:-2]

def call(port, *args, timeout=2):
    with socket.create_connection((HOST,port), timeout) as sock, sock.makefile("rb") as stream:
        sock.sendall(encode(args))
        return reply(stream)

class Cluster:
    def __init__(self, binary, directory, base=0):
        self.binary = str(Path(binary).resolve())
        self.root = Path(directory)
        self.root.mkdir(parents=True, exist_ok=True)
        values = list(range(base,base+6)) if base else ports(6)
        self.clients, self.peers = values[:3], values[3:]
        self.routes = {}
        self.procs = {}

    def command(self, i):
        return [self.binary,str(i),"demo",str(self.root/str(i))]+[
            f"{j}:{self.routes.get((i,j), self.peers[j])}:{self.clients[j]}" for j in range(3)]

    def log(self, i):
        return (self.root/f"{i}.log").read_text(errors="replace")

    def start(self, i, delay=0, **env):
        with (self.root/f"{i}.log").open("ab") as log:
            self.procs[i] = subprocess.Popen(self.command(i), stdout=log, stderr=log,
                env=dict(os.environ, RAFTKV_SYNC_DELAY_MS=str(delay), **env))

    def stop(self, i, kill=False):
        process = self.procs.pop(i)
        if process.poll() is None:
            if kill:
                print(f"$ kill -9 {process.pid}  # node={i}", flush=True)
                process.kill()
            else:
                process.terminate()
        status = process.wait(timeout=10)
        if status != (-signal.SIGKILL if kill else 0):
            raise RuntimeError(self.log(i)[-3000:])

    def close(self):
        errors = []
        for i in list(self.procs):
            try:
                self.stop(i)
            except Exception as exc:
                errors.append(str(exc))
        if errors:
            raise RuntimeError(errors)

    def leader(self, timeout=10):
        deadline = time.monotonic()+timeout
        while time.monotonic() < deadline:
            for i,p in self.procs.items():
                if p.poll() is not None:
                    raise RuntimeError(self.log(i)[-2000:])
                try:
                    if call(self.clients[i],"GET","__probe",timeout=.4) == b"_":
                        return i
                except OSError:
                    pass
            time.sleep(.03)
        raise TimeoutError("no leader")

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--binary",default="build/raftkv")
    parser.add_argument("--dir",default="build/demo")
    parser.add_argument("--base",type=int,default=7100)
    args = parser.parse_args()
    cluster = Cluster(args.binary,args.dir,args.base)
    try:
        for i in range(3):
            cluster.start(i)
            print("node", i, "pid", cluster.procs[i].pid, "port", cluster.clients[i], flush=True)
        leader = cluster.leader()
        print("leader", leader, "redis-cli -p", cluster.clients[leader], flush=True)
        while True:
            time.sleep(1)
            for i in list(cluster.procs):
                if cluster.procs[i].poll() is not None:
                    print("node stopped", i, flush=True)
                    del cluster.procs[i]
            if not cluster.procs:
                return
    except KeyboardInterrupt:
        pass
    finally:
        cluster.close()

if __name__ == "__main__":
    main()
