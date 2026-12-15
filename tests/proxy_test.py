from concurrent.futures import ThreadPoolExecutor
from live import running, startup, call, sys, time, subprocess
from faultproxy import Proxy, Schedule

def exercise(c, checker):
    proxies = {}
    for i,j in [(0,1),(0,2),(1,2)]:
        proxy = Proxy(c.peers[j],Schedule([]))
        proxies[i,j] = proxy
        c.routes[i,j] = proxy.launch()
    try:
        leader = startup(c)
        schedule = Schedule([[0,180,"delay",8],[180,310,"duplicate"],
                             [310,405,"drop"],[405,530,"close"],[530,1500,"partition"]])
        for pair,proxy in proxies.items():
            if leader in pair:
                proxy.schedule = schedule
        schedule.arm()
        def worker(index):
            log = []
            target = leader
            for seq in range(1,21):
                key = "k"+str(index%2)
                args = ["GET",key] if seq%3 == 0 or seq == 20 else [
                    "RAFTKV.REQ",str(index),str(seq),"INCR",key]
                deadline = time.monotonic()+10
                while True:
                    start = time.monotonic_ns()
                    try:
                        response = call(c.clients[target],*args,timeout=.24).decode()
                    except OSError:
                        response = "-TRYAGAIN"
                    end = time.monotonic_ns()
                    if response.startswith("-TRYAGAIN"):
                        log.append((start,0,"?",*args))
                        if time.monotonic() >= deadline:
                            raise TimeoutError("unresolved operation")
                        target = (target+1)%3
                        time.sleep(.04)
                        continue
                    if response.startswith("-"):
                        raise AssertionError(response)
                    log.append((start,end,response,*args))
                    break
                time.sleep(.07)
            return log
        with ThreadPoolExecutor(max_workers=4) as pool:
            history = sorted(row for group in pool.map(worker, range(4)) for row in group)
        text = "".join(" ".join(map(str,row))+"\n" for row in history)
        print(text, end="", flush=True)
        subprocess.run([checker],input=text,text=True,check=True)
        print("completed=80 unknown=",sum(row[1]==0 for row in history),
              "effects=",schedule.counts,"initial leader=",leader,"final leader=",c.leader())
        assert set(schedule.counts) == {row[2] for row in schedule.rows}
        assert leader != c.leader()
    finally:
        for proxy in proxies.values():
            proxy.shutdown()
            proxy.server_close()

with running(sys.argv[1]) as c:
    exercise(c,sys.argv[2])
