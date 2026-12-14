"""Mutate one durability rule at a time in a temporary translation unit."""
import os
import sys
from pathlib import Path
import subprocess
import tempfile

os.chdir(Path(__file__).resolve().parents[1])
replica = "storage/replica.cpp"
wal = "storage/wal.cpp"
gate = "wal.persist(core.state());\n    publish(out);"
cases = []
for label, kind, test, seed in [
    ("vote reply before persist", "VoteReply", "VoteBeforeReply", 611),
    ("campaign before self-vote", "RequestVote", "SelfVoteBeforeCampaign", 612),
    ("append success before persist", "AppendReply", "AppendBeforeSuccess", 613),
]:
    early = ("if (!out.empty() && out.front().message.kind == Kind::" + kind +
             ") { publish(out); wal.persist(core.state()); } else { " + gate + " }")
    cases.append((label, replica, gate, early, "Ordering." + test, seed))
cases += [
    ("count unsynced leader", replica, "wal.persist(core.state());",
     "if (core.role() != Role::Leader) wal.persist(core.state());",
     "Ordering.LeaderSyncBeforeCountingSelf", 614),
    ("skip fsync", wal, "file.append(record);\n    file.sync();",
     "file.append(record);", "Ordering.VoteBeforeReply", 611),
    ("ignore CRC", wal, "if (crc32(payload) != checksum)", "if (false)",
     "Wal.BadFinalChecksum", 602),
    ("retain torn tail", wal, "if (valid != bytes.size()) file.truncateTo(valid);",
     "", "Wal.EveryByteCutAndResume", 601),
    ("accept corrupt interior", wal, "if (crc32(payload) != checksum)",
     "if (length == rest.size() && crc32(payload) != checksum)",
     "Wal.CorruptMiddleFailsClosed", 603),
    ("memory-only conflict truncation", wal, "std::string body;",
     "if (keep < durable.log.size()) { durable = state; return; } std::string body;",
     "Ordering.ConflictReplacementSurvives", 615),
    ("skip directory fsync", wal, "file.syncDirectory();", "",
     "Ordering.DirectoryBeforeFirstReply", 616),
]

chaos = "--chaos" in sys.argv
if chaos:
    cases = [(name, path, old, new, "Election.SeededSafety", None)
             for name, path, old, new, _, _ in cases
             if name in ("skip fsync", "vote reply before persist", "count unsynced leader")]

survivors = []
with tempfile.TemporaryDirectory() as temp:
    work = Path(temp)
    compiler = [os.getenv("CXX", "c++"), "-std=c++17", "-I.",
                "-Ibuild/_deps/googletest-src/googletest/include"]
    objects = []
    for name in (["election_test"] if chaos else ["ordering_test", "wal_test"]):
        obj = work / (name + ".o")
        subprocess.run(compiler + ["-c", f"tests/{name}.cpp", "-o", obj], check=True)
        objects.append(obj)
    for label, path, old, new, test, seed in cases:
        original = Path(path).read_text()
        if original.count(old) != 1:
            raise RuntimeError("stale mutation target: " + label)
        mutant = work / "storage.cpp"
        mutant.write_text(original.replace(old, new))
        binary = work / "test"
        subprocess.run(compiler + [mutant, *objects, "-Lbuild", "-lraftkv_core",
                                   "-Lbuild/lib", "-lgtest_main", "-lgtest", "-pthread",
                                   "-o", binary], check=True)
        args = ["--gtest_filter=" + test, "--gtest_brief=1"]
        print(label, test, "seeds 0-999" if chaos else f"seed {seed}", flush=True)
        result = subprocess.run([binary, *args], capture_output=True, text=True)
        print(result.stdout, result.stderr, flush=True)
        if result.returncode != 1 or "[  FAILED  ] " + test not in result.stdout:
            survivors.append(label)
        if chaos: continue
        print("Restored", flush=True)
        subprocess.run(["build/raftkv_tests", *args], check=True)

if survivors:
    raise RuntimeError(f"survived or crashed: {survivors}")
if chaos:
    print("Restored chaos baseline", flush=True)
    subprocess.run(["build/raftkv_tests", *args], check=True)
