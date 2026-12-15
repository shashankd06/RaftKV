"""Exercise one read/session mutation per binary and replay its clean control."""
import os
import re
import sys
from pathlib import Path
import subprocess
import tempfile

os.chdir(Path(__file__).resolve().parents[1])
core = "raft/node.cpp"
api = "kv/service.cpp"
kv = "kv/machine.cpp"
retry = "return {last.reply, true};"
cases = [
    ("local read", api, "auto status = node.pollRead(ticket->round, applied);",
     "auto status = ReadStatus::Ready;", "Read.RequiresFreshRound", 713),
    ("skip current-term commit", core, " || hard.at(committed).term != hard.term",
     "", "Read.NeedsCurrentTerm", 711),
    ("accept earlier ack", core, "if (round != reads.end()) round->second.replies.insert(from);",
     "for (auto& item : reads) item.second.replies.insert(from);", "Read.RequiresFreshRound", 713),
    ("ignore lastApplied", core, "if (applied < round.index)", "if (false)",
     "Read.WaitForApplication", 714),
    ("follower read", api, 'else if (node.role() != Role::Leader)',
     'else if (node.role() != Role::Leader && !isWrite(args)) ticket->result = Result{machine.read(args)}; '
     'else if (node.role() != Role::Leader)', "Read.RejectFollower", 712),
    ("skip dedup", kv, "if (it != sessions.end())", "if (false)",
     "Read.PlainAndWrappedRetries", 716),
    ("execute duplicate again", kv, retry, "execute(inner); " + retry,
     "History.SeededClients", 42),
    ("recompute saved result", kv, retry, 'return {":" + values[inner[1]], true};',
     "Read.PlainAndWrappedRetries", 716),
    ("unwrap retried INCR without lookup", api, "node.propose(encode(args));",
     '''if (args[0] == "RAFTKV.REQ" && args[3] == "INCR" && applied > 2)
            node.propose(encode({"INCR", args[4]}));
        else node.propose(encode(args));''', "Read.PlainAndWrappedRetries", 716),
    ("misroute plain INCR retry into wrapper", api, "node.propose(encode(args));",
     '''if (args[0] == "INCR" && applied > 2)
            node.propose(encode({"RAFTKV.REQ","alice","42","INCR",args[1]}));
        else node.propose(encode(args));''', "Read.PlainAndWrappedRetries", 716),
    ("replica-dependent apply", kv, "values[key] = std::to_string(value + 1);",
     '''static int processCounter = 0;
    values[key] = std::to_string(value + 1 + (++processCounter % 2));''',
     "History.SeededClients", 42),
]

chaos = "--chaos" in sys.argv
if chaos:
    cases = [(label, path, old, new, "History.SeededClients", None)
             for label, path, old, new, _, _ in cases[:5]]

with tempfile.TemporaryDirectory() as temp:
    work = Path(temp)
    compiler = [os.getenv("CXX", "c++"), "-std=c++17", "-I.",
                "-Ibuild/_deps/googletest-src/googletest/include"]
    objects = []
    for path in ("tests/read_test.cpp", "tests/history_test.cpp", "tools/linearizable.cpp"):
        obj = work / (Path(path).stem + ".o")
        subprocess.run(compiler + ["-c", path, "-o", obj], check=True)
        objects.append(obj)
    for label, path, old, new, test, seed in cases:
        original = Path(path).read_text()
        if original.count(old) != 1:
            raise RuntimeError("stale mutation target: " + label)
        mutant = work / "mutant.cpp"
        mutant.write_text(original.replace(old, new))
        binary = work / "test"
        subprocess.run(compiler + [mutant, *objects, "-Lbuild", "-lraftkv_core",
                                   "-Lbuild/lib", "-lgtest_main", "-lgtest", "-pthread",
                                   "-o", binary], check=True)
        args = ["--gtest_filter=" + test, "--gtest_brief=1"]
        env = {k:v for k,v in os.environ.items() if not k.startswith("RAFTKV_")}
        if seed is not None:
            env["RAFTKV_SEED"] = str(seed)
        print(label, test, "seed", "0-999" if chaos else seed, flush=True)
        result = subprocess.run([binary, *args], cwd=work, env=env, capture_output=True, text=True)
        if chaos:
            seeds = sorted(set(map(int, re.findall(r"history_test.cpp:\d+: (\d+)\n", result.stdout))))
            print(result.stdout[:400], "failing seeds", len(seeds), "first", seeds[:1])
            if seeds:
                env["RAFTKV_SEED"] = str(seeds[0])
        else:
            print(result.stdout, result.stderr, flush=True)
        if (result.returncode != 1 or "[  FAILED  ] " + test not in result.stdout or
                "bad optional access" in result.stdout):
            raise RuntimeError("survived or crashed: " + label)
        print("Restored", flush=True)
        subprocess.run(["build/raftkv_tests", *args], env=env, check=True)
