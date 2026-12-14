"""Build one mutation at a time in a temporary directory after the default build."""
import os
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
os.chdir(root)
source = Path("raft/node.cpp").read_text()
cases = [
    ("one vote per term", "sameTerm && (hard.votedFor == -1 || hard.votedFor == from)",
     "sameTerm", "SeededSafety"),
    ("CheckQuorum", "if (!hasQuorum())", "if (false)",
     "SendingHeartbeatsAloneDoesNotMaintainLeadership"),
    ("PreVote", "if (now < deadline) return {};",
     "if (now < deadline) return {}; else return startElection();",
     "PreVoteProtectsLeaderOnRejoin"),
]

with tempfile.TemporaryDirectory() as directory:
    work = Path(directory)
    compiler = [os.getenv("CXX", "c++"), "-std=c++17", "-I.",
                "-Ibuild/_deps/googletest-src/googletest/include"]
    obj = work / "elections.o"
    subprocess.run(compiler + ["-c", "tests/election_test.cpp", "-o", obj], check=True)
    for name, old, new, test in cases:
        if Path("raft/node.cpp").read_text() != source:
            raise RuntimeError("Raft source changed during checks")
        if source.count(old) != 1:
            raise RuntimeError(f"Update the mutation for {name}")
        print(f"Disabled {name}", flush=True)
        mutant = work / "node.cpp"
        mutant.write_text(source.replace(old, new))
        binary = work / "test"
        subprocess.run(compiler + [mutant, obj, "-Lbuild/lib", "-lgtest_main",
                                   "-lgtest", "-pthread", "-o", binary], check=True)
        args = ["--gtest_filter=Election." + test, "--gtest_brief=1"]
        result = subprocess.run([binary, *args], capture_output=True, text=True)
        if result.returncode != 1 or "[  FAILED  ] Election." + test not in result.stdout:
            raise RuntimeError(result.stdout + result.stderr)
        # One violation may be observed at every subsequent tick.
        if test == "SeededSafety":
            first, trace = result.stdout.split("Google Test trace:", 1)
            print(first + "Google Test trace:" + trace.splitlines()[0] + "\n" + trace.splitlines()[1])
        else:
            print(result.stdout.strip())
        print("Restored baseline", flush=True)
        subprocess.run(["build/raftkv_tests", *args], check=True)
