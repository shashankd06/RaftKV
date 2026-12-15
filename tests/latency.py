"""Measure scheduled heartbeat gaps under a controlled stall on one leader."""
from live import running, sys, time, call
import re
import statistics

for delay in [0,80,700]:
    with running(sys.argv[1]) as cluster:
        for i in range(3):
            cluster.start(i, RAFTKV_DELAY_FILE=str(cluster.root/f"delay{i}"))
        old = cluster.leader()
        time.sleep(.25)
        before = len(cluster.log(old))
        path = cluster.root/f"delay{old}"
        path.write_text(str(delay))
        response = call(cluster.clients[old],"SET","measurement","1",timeout=4)
        path.write_text("0")
        time.sleep(.7)
        new = cluster.leader()
        beats = []
        for i in range(3):
            beats.extend(int(v) for v in re.findall(r"heartbeat_us=(\d+)",cluster.log(i)))
        beats.sort()
        gaps = [b-a for a,b in zip(beats, beats[1:])]
        sync = re.findall(r"wal_sync_us=(\d+)",cluster.log(old)[before:])
        terms = [int(t) for t in re.findall(r"term=(\d+) role=leader heartbeat",cluster.log(new))]
        assert sync and gaps and terms
        print(f"delay_ms={delay} first_write_sync_us={sync[0]} median_heartbeat_gap_us={statistics.median(gaps)} "
              f"max_cluster_heartbeat_gap_us={max(gaps)} old={old} new={new} "
              f"final_term={terms[-1]} reply={response!r}")
