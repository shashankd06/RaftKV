import contextlib
import os
import socket
import struct
import subprocess
import sys
import tempfile
import time
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"tools"))
from cluster import Cluster, call, encode, reply, HOST

def check(actual, expected):
    if actual != expected:
        raise AssertionError((actual, expected))

@contextlib.contextmanager
def running(binary):
    with tempfile.TemporaryDirectory() as root:
        c = Cluster(binary, root)
        try:
            yield c
        finally:
            c.close()

def startup(c):
    for i in range(3):
        c.start(i)
    leader = c.leader()
    print("leader",leader,"ports",c.clients,flush=True)
    return leader

def cli(port, *args):
    cmd = ["redis-cli","-p",str(port),"--raw",*args]
    print("$", *cmd, flush=True)
    value = subprocess.check_output(cmd,timeout=6).decode().rstrip("\n")
    print(value,flush=True)
    return value

def lock(c):
    c.start(0)
    for _ in range(200):
        if "ready port=" in c.log(0):
            break
        time.sleep(.01)
    assert "ready port=" in c.log(0)
    cmd = c.command(1)
    cmd[3] = str(c.root/"0")
    try:
        result = subprocess.run(cmd,capture_output=True,timeout=1)
    except subprocess.TimeoutExpired:
        raise AssertionError("second owner accepted")
    assert result.returncode == 1 and b"directory locked" in result.stderr, result.stderr
    for change in ({1:"4"},{4:"0:0:6500"},{4:"0:70000:1"},{5:cmd[4]},{5:"1:3000:3000"}):
        bad = c.command(1)
        for pos,value in change.items():
            bad[pos] = value
        check(subprocess.run(bad,timeout=2,capture_output=True).returncode,1)
    print("exclusive directory and invalid configs rejected")

def pipeline(c):
    leader = startup(c)
    port = c.clients[leader]
    with socket.create_connection((HOST,port),3) as sock, sock.makefile("rb") as stream:
        raw = b"binary\0\r\n" + b"x"*60000
        batch = [("SET","k",raw),("PING",),("GET","k"),("DEL","k"),("GET","k")]
        data = b"".join(map(encode,batch))
        for i in range(0,len(data),389):
            sock.sendall(data[i:i+389])
        for expected in (b"+OK",b"+PONG",b"$"+raw,b":1",b"_"):
            check(reply(stream),expected)
    for malformed in (b"*1\r\n$999999\r\n", b"*1\r\n$4\r\nPIN"):
        with socket.create_connection((HOST,port),3) as sock, sock.makefile("rb") as stream:
            sock.sendall(malformed)
            sock.shutdown(socket.SHUT_WR)
            assert reply(stream).startswith(b"-ERR")
    check(call(port,"SET","x","1","EX",1), b"-ERR SET options including EX unsupported")
    follower = c.clients[(leader+1)%3]
    check(call(follower,"GET","k"),f"-TRYAGAIN leader 127.0.0.1:{port}".encode())
    for line in Path(__file__).with_name("scenarios.tsv").read_text().splitlines():
        expected,*args = line.split("\t")
        check(call(port,*args),expected.encode())
    print("pipeline, limits, redirect and shared conformance passed")

def failover(c):
    leader = startup(c)
    port = c.clients[leader]
    check(cli(port,"PING"),"PONG")
    check(cli(port,"SET","counter","6"),"OK")
    check(cli(port,"RAFTKV.REQ","alice","42","INCR","counter"),"7")
    check(cli(port,"INCR","counter"),"8")
    for i in range(40):
        check(call(port,"SET",f"k{i}",i),b"+OK")
    check(cli(port,"SET","last","acknowledged"),"OK")
    c.stop(leader,True)
    replacement = c.leader()
    port = c.clients[replacement]
    check(cli(port,"GET","last"),"acknowledged")
    check(cli(port,"RAFTKV.REQ","alice","42","INCR","counter"),"7")
    check(cli(port,"GET","counter"),"8")
    for i in range(40):
        check(call(port,"GET",f"k{i}"),f"${i}".encode())
    for i in range(40,80):
        check(call(port,"SET",f"k{i}",i),b"+OK")
    c.start(leader)
    path = c.root/str(leader)/"wal.snap"
    for _ in range(200):
        if path.exists() and int.from_bytes(path.read_bytes()[4:12],"little") >= 64:
            break
        time.sleep(.02)
    assert path.exists() and int.from_bytes(path.read_bytes()[4:12],"little") >= 64
    for i in range(3):
        c.stop(i,True)
    print("restarting all three from disk")
    leader = startup(c)
    port = c.clients[leader]
    for i in range(80):
        check(call(port,"GET",f"k{i}"),f"${i}".encode())
    check(cli(port,"GET","last"),"acknowledged")
    check(cli(port,"RAFTKV.REQ","alice","42","INCR","counter"),"7")
    check(cli(port,"GET","counter"),"8")
    print("all 80 acknowledged keys verified after restart")
    cmd = ["redis-benchmark","-p",str(port),"-n","100","-c","4","-q","-t","set,get"]
    print("$",*cmd,flush=True)
    result = subprocess.run(cmd,capture_output=True,timeout=20)
    assert result.returncode == 0 and b"SET:" in result.stdout and b"GET:" in result.stdout, result
    print("redis-benchmark SET and GET smoke passed")

def frame(payload):
    return b"RK01"+struct.pack("<I",len(payload))+payload

def vote(c):
    # A real peer asks for a vote over TCP. Inject a long delay in WAL
    # sync so an early wire reply is observable outside the server process.
    c.start(2,250)
    for _ in range(200):
        if "ready port=" in c.log(2):
            break
        time.sleep(.01)
    for bad in (b"H\0\x02other", b"H\0\x01demo", b"H\x02\x02demo"):
        with socket.create_connection((HOST,c.peers[2]),3) as sock:
            sock.sendall(frame(bad))
            check(sock.recv(1),b"")
    with socket.create_connection((HOST,c.peers[2]),3) as sock, sock.makefile("rb") as stream:
        sock.sendall(frame(b"H\0\x02demo"))
        check(stream.read(15),frame(b"H\x02\0demo"))
        start = time.monotonic()
        sock.sendall(frame(b"M\x02"+struct.pack("<7QBBQ",9,0,0,0,0,0,0,0,0,0)))
        header = stream.read(8)
        body = stream.read(struct.unpack("<I",header[4:])[0])
        elapsed = time.monotonic()-start
        check(body[:2],b"M\x03")
        check(body[58],1)
        assert elapsed >= .24, f"vote escaped before fsync {elapsed}"
        print("vote reply seconds", elapsed)

if __name__ == "__main__":
    for scenario in sys.argv[2:] or ["lock","vote","pipeline","failover"]:
        with running(sys.argv[1]) as cluster:
            globals()[scenario](cluster)
