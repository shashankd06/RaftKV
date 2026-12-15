"""Build isolated variants after the default build. Never edit the checkout."""
import os
from pathlib import Path
import re
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
os.chdir(root)
source = Path("raft/node.cpp").read_text()
chaos = "Election.SeededSafety"
cases = [
    ("one vote per term", "sameTerm && (hard.votedFor == -1 || hard.votedFor == from)",
     "sameTerm", chaos),
    ("CheckQuorum", "if (!hasQuorum())", "if (false)",
     "Election.SendingHeartbeatsAloneDoesNotMaintainLeadership"),
    ("PreVote", "if (now < deadline) return {};",
     "if (now < deadline) return {}; else return startElection();",
     "Election.PreVoteProtectsLeaderOnRejoin"),
    ("vote freshness", "bool Node::upToDate(const Message& msg) const {",
     "bool Node::upToDate(const Message& msg) const { return true;", chaos),
    ("current-term commit", "if (hard.at(index).term != hard.term) continue;",
     "", chaos),
    ("previous index/term", "if (msg.index < hard.base || msg.index > last() || hard.at(msg.index).term != msg.logTerm)",
     "if (false)", chaos),
    ("conflict-only truncation", "Counter end = msg.index;",
     "Counter end = msg.index; hard.log.resize(end - hard.base + 1);", chaos),
    ("majority commit", "if (copies > size / 2)", "if (copies >= 1)", chaos),
]

with tempfile.TemporaryDirectory() as directory:
    work = Path(directory)
    compiler = [os.getenv("CXX", "c++"), "-std=c++17", "-I.",
                "-Ibuild/_deps/googletest-src/googletest/include"]
    obj = work / "elections.o"
    subprocess.run(compiler + ["-c", "tests/election_test.cpp", "-o", obj], check=True)
    for name, old, new, test in cases:
        if Path("raft/node.cpp").read_text() != source or source.count(old) != 1:
            raise RuntimeError(f"Check mutation target for {name}")
        print(f"Disabled {name}", flush=True)
        mutant = work / "node.cpp"
        mutant.write_text(source.replace(old, new))
        binary = work / "test"
        subprocess.run(compiler + [mutant, obj, "-Lbuild", "-lraftkv_core", "-Lbuild/lib", "-lgtest_main",
                                   "-lgtest", "-pthread", "-o", binary], check=True)
        args = ["--gtest_filter=" + test, "--gtest_brief=1"]
        result = subprocess.run([binary, *args], capture_output=True, text=True)
        print(result.stdout, flush=True)
        if result.returncode != 1 or "[  FAILED  ] " + test not in result.stdout:
            raise RuntimeError(f"Mutation survived or crashed: {name}: {result.stderr}")
        env = os.environ.copy()
        if test == chaos:
            failure = re.search(r"election_test.cpp:\d+: (\d+)$", result.stdout, re.MULTILINE)
            if not failure:
                raise RuntimeError("missing seed for " + name)
            env["RAFTKV_SEED"] = failure.group(1)
        print("Restored baseline", env.get("RAFTKV_SEED", ""), flush=True)
        subprocess.run(["build/raftkv_tests", *args], env=env, check=True)
