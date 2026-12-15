"""Compile one broken translation unit at a time. Never edit the checkout."""
from pathlib import Path
import os
import subprocess
import tempfile

os.chdir(Path(__file__).resolve().parents[1])
wire = "transport/wire.cpp"
main = "server/main.cpp"
cases = [
    ("skip handshake", wire, """if (data != cluster || destination != local ||
        (expected < 0 ? from >= local : from != expected))""",
     "if (false)", "Wire.Identity"),
    ("ignore frame cap", wire, "if (!n || n > maxFrame)", "if (!n)", "Wire.Limit"),
    ("drop flock", main, "flock(fd, LOCK_EX | LOCK_NB)", "0", "lock"),
    ("publish vote before sync", "storage/replica.cpp",
     "wal.persist(core.state());\n    publish(out);",
     """if (!out.empty() && out.front().message.kind == Kind::VoteReply) {
        publish(out);
        wal.persist(core.state());
    } else {
        wal.persist(core.state());
        publish(out);
    }""", "vote"),
    ("retire PING early", main, 'if (*args == Args{"PING"}) ready = "+PONG\\r\\n";',
     'if (*args == Args{"PING"}) { output += "+PONG\\r\\n"; queued -= size; continue; }', "pipeline"),
    ("read truncated payload", wire, "if (data.size() < n) return {};",
     "if (data.size() < n) (void)data.at(n-1);", "Wire.Truncated"),
    ("unbounded queue", wire, "if (frame.size() > maxQueue - pending().size()) return false;",
     "", "Wire.Backpressure"),
]

def check(cmd, expected):
    result = subprocess.run(cmd,text=True,capture_output=True,timeout=45)
    print(result.stdout, result.stderr, flush=True)
    if result.returncode != expected:
        raise RuntimeError(f"unexpected exit {result.returncode} from {cmd}")
    if expected and not ("[  FAILED  ]" in result.stdout or "AssertionError" in result.stderr):
        raise RuntimeError("mutant failed outside an assertion")

with tempfile.TemporaryDirectory() as tmp:
    mutant = Path(tmp)/"mutant.cpp"
    binary = Path(tmp)/"test"
    compiler = [os.environ.get("CXX","c++"),"-std=c++17","-I.",
                "-Ibuild/_deps/googletest-src/googletest/include"]
    for name,path,old,new,scenario in cases:
        print("MUTANT",name,scenario,flush=True)
        original = Path(path).read_text()
        assert original.count(old) == 1
        text = original.replace(old,new)
        mutant.write_text(text)
        if path == wire:
            extra = ["tests/wire_test.cpp"]
            run = [binary,"--gtest_filter="+scenario,"--gtest_brief=1"]
            clean = ["build/raftkv_tests",*run[1:]]
        else:
            extra = [main] if path != main else []
            run = ["python3","-B","tests/live.py",binary,scenario]
            clean = ["python3","-B","tests/live.py","build/raftkv",scenario]
        subprocess.run([*compiler,mutant,*extra,"-Lbuild","-lraftkv_core","-Lbuild/lib",
                        "-lgtest_main","-lgtest","-pthread","-o",binary],check=True)
        check(run,1)
        print("RESTORED",name,flush=True)
        check(clean,0)
