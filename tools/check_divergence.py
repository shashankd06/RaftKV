"""Replay unsafe variants without the quorum oracle. Keep history comparison active."""
import os
from pathlib import Path
import subprocess
import tempfile

os.chdir(Path(__file__).resolve().parents[1])
source = Path("raft/node.cpp").read_text()
tests = ["tests/replication_test.cpp", "tests/election_test.cpp"]
cases = [
    ("B", "if (hard.log[index].term != hard.term) continue;", "",
     "Replication.FigureEight", 408),
    ("B", "if (hard.log[index].term != hard.term) continue;", "", "Election.SeededSafety", 32),
    ("E", "if (copies > size / 2)", "if (copies >= 1)", "Election.SeededSafety", 1),
    ("E", "if (copies > size / 2)", "if (copies >= 1)", "Replication.MinorityDivergence", 509),
    ("follower bound", "std::min(msg.leaderCommit, end)", "std::min(msg.leaderCommit, last())",
     "Replication.UnverifiedSuffix", 510),
]

with tempfile.TemporaryDirectory() as temp:
    work = Path(temp)
    (work / "tests").mkdir()
    original = Path("tests/invariants.h").read_text()
    weak = original.replace("bool verifyQuorum = true", "bool verifyQuorum = false")
    assert weak != original
    (work / "tests/invariants.h").write_text(weak)
    compiler = [os.getenv("CXX", "c++"), "-std=c++17", "-I" + temp, "-I.",
                "-Ibuild/_deps/googletest-src/googletest/include"]
    objects = []
    for path in tests:
        obj = work / (Path(path).stem + ".o")
        subprocess.run(compiler + ["-c", path, "-o", obj], check=True)
        objects.append(obj)
    for name, old, new, test, seed in cases:
        assert source.count(old) == 1
        mutant = work / "mutant.cpp"
        mutant.write_text(source.replace(old, new))
        binary = work / "test"
        subprocess.run(compiler + [mutant, *objects, "-Lbuild", "-lraftkv_core",
                                   "-Lbuild/lib", "-lgtest_main", "-lgtest", "-pthread",
                                   "-o", binary], check=True)
        args = ["--gtest_filter=" + test, "--gtest_brief=1"]
        print(name, test, "seed", seed, "quorum oracle OFF", flush=True)
        env = dict(os.environ, RAFTKV_SEED=str(seed))
        result = subprocess.run([binary, *args], env=env, capture_output=True, text=True)
        print(result.stdout, result.stderr, flush=True)
        if result.returncode != 1 or "State Machine Safety" not in result.stdout:
            raise RuntimeError("Expected an independent safety violation")
        print("Restored", flush=True)
        subprocess.run(["build/raftkv_tests", *args], env=env, check=True)
