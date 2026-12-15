"""Build isolated mutants, replay directed controls and run history-only trials."""
from concurrent.futures import ThreadPoolExecutor
import os
from pathlib import Path
import re
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
os.chdir(root)
machine, api, wal, node = "kv/machine.cpp", "kv/service.cpp", "storage/wal.cpp", "raft/node.cpp"
cases = [
    ("omit sessions", machine, "put(bytes, sessions.size());", "put(bytes, 0); return seal(bytes);", "Canonical", 801),
    ("beyond applied", api, "auto index = applied;", "auto index = applied + 1;", "AppliedOnly", 804),
    ("use commit", api, "auto index = applied;", "auto index = node.commitIndex();", "AppliedOnly", 804),
    ("skip temp sync", wal, "disk.syncTemp();", "", "GenerationAndSuffix", 802),
    ("skip directory sync", wal, "    disk.syncDirectory();\n    point", "    point", "GenerationAndSuffix", 802),
    ("reclaim WAL early", wal, "publish(file, checkpoint(state), true);\n        publish(file, generation(state.base), false);",
     "publish(file, generation(state.base), false);\n        publish(file, checkpoint(state), true);", "GenerationAndSuffix", 802),
    ("ignore snapshot CRC", machine, "bytes = checked(bytes);", "bytes.remove_suffix(4);", "Canonical", 801),
    ("wrong boundary term", node, "prev, hard.at(prev).term,", "prev, prev == hard.base ? 0 : hard.at(prev).term,", "AliceAndReadIndex", 805),
    ("install stale", node, "if (msg.index > committed) {\n        if (msg.index <= last()",
     "if (true) {\n        if (msg.index >= hard.base && msg.index <= last()", "BoundaryAndSuffix", 803),
    ("retain conflict", node, 'hard.log.assign(1, Entry{msg.logTerm, ""});',
     'hard.log.front() = Entry{msg.logTerm, ""};', "BoundaryAndSuffix", 803),
    ("keep old KV", api, "machine = Machine::restore", "auto ignored = Machine::restore", "InstallReplacesBothMaps", 806),
    ("ignore install ack", node, "case Kind::SnapshotReply:", "case Kind::SnapshotReply: break;", "Progress", 808),
    ("unordered bytes", machine, "std::sort(names.begin(), names.end());", "", "Canonical", 801),
]

def compile_one(path):
    obj = work / (path.stem + ".o")
    subprocess.run([*compiler, "-c", path, "-o", obj], check=True)
    return obj

def trial(case):
    label, source, old, new, name, seed = case
    text = Path(source).read_text()
    assert text.count(old) == 1, label
    mutant = work / (label.replace(" ", "_") + ".cpp")
    mutant.write_text(text.replace(old, new))
    binary = mutant.with_suffix("")
    objects = [obj for path, obj in clean.items() if str(path) != source]
    subprocess.run([*compiler, mutant, *objects, "-Lbuild/lib", "-lgtest_main",
                    "-lgtest", "-pthread", "-o", binary], check=True)
    test = "Snapshot." + name
    lines = [f"{label} seed {seed}"]
    for exe, target, expected in [(binary, test, 1), (root / "build/raftkv_tests", test, 0),
                                  (binary, "History.SeededClients", None)]:
        result = subprocess.run([exe, "--gtest_filter=" + target, "--gtest_brief=1"],
                                cwd=work, text=True, capture_output=True,
                                env={k:v for k,v in os.environ.items() if not k.startswith("RAFTKV_")})
        log = result.stdout + result.stderr
        mode = "restored" if exe != binary else "mutant"
        (output / f"{binary.name}-{mode}-{target}.log").write_text(log)
        if result.returncode not in (0, 1) or (expected is not None and expected != result.returncode):
            raise RuntimeError(label + " " + log[-500:])
        if result.returncode and "[  FAILED  ] " + target not in log:
            raise RuntimeError("no assertion failure " + label)
        seeds = sorted(set(map(int, re.findall(r"history_test.cpp:\d+: (\d+)\n", log))))
        summary = "PASS" if result.returncode == 0 else "FAIL"
        if target.startswith("History"):
            summary += f" failing seeds={len(seeds)} first={seeds[:1]}"
        lines.append(f"{mode} {target} {summary}")
    print(" | ".join(lines), flush=True)

with tempfile.TemporaryDirectory() as folder, ThreadPoolExecutor(max_workers=5) as pool:
    work = Path(folder)
    output = root / "build/snapshot-mutants"
    output.mkdir(exist_ok=True)
    compiler = [os.getenv("CXX", "c++"), "-std=c++17", "-O2", "-I.",
                "-Ibuild/_deps/googletest-src/googletest/include"]
    sources = list(map(Path, [node, wal, "storage/disk_file.cpp", "storage/replica.cpp",
                              machine, api, "tests/snapshot_test.cpp", "tests/history_test.cpp",
                              "tools/linearizable.cpp"]))
    clean = dict(zip(sources, pool.map(compile_one, sources)))
    list(pool.map(trial, cases))
