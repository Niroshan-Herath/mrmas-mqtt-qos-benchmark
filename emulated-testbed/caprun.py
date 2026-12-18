#!/usr/bin/env python3
"""Emulated node with the broker's CPU capped to the Orange Pi Zero 3's measured CoreMark.

The broker's cgroup keeps CPU 1 and 4 GB; a CFS quota (cpu.cfs_quota_us over a 100 ms period) limits
it to QUOTA/100000 of that core. QUOTA comes from the board's 4-thread CoreMark divided by this core's
single-thread CoreMark (both measured with the same CoreMark build options). Everything else
(802.11 channel emulator, clients on CPU 0, EMQX 5.8.0 with default limits, mqbench) is unchanged.
usage: CAP_QUOTA_US=60000 caprun.py PHASE [PHASE ...]   (phases: coremark rate burst paced_burst)
The paper's runs used CAP_QUOTA_US=60000 (board 19 787 / vCPU about 33 000 iterations/s) and the order
coremark burst paced_burst rate coremark; results/emulated-capped/run.log is their log.
"""
import json, os, subprocess, sys, time

os.environ.setdefault("RES", os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "results", "emulated-capped"))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import labrun as L  # noqa: E402

QUOTA = int(os.environ["CAP_QUOTA_US"])
CPU_CG = "/sys/fs/cgroup/cpu/edge"
CM = os.environ.get("COREMARK", "coremark-x86_64-t1")   # CoreMark binary built as in board-kit/README.md

def set_quota(q):
    open(os.path.join(CPU_CG, "cpu.cfs_period_us"), "w").write("100000")
    open(os.path.join(CPU_CG, "cpu.cfs_quota_us"), "w").write(str(q))

def coremark(tag):
    """CoreMark in the broker's cgroups (capped and uncapped), appended to RES/coremark.txt."""
    out = []
    for q in (-1, QUOTA):
        set_quota(q)
        r = subprocess.run(["sh", "-c", "for c in /sys/fs/cgroup/cpuset/edge /sys/fs/cgroup/cpu/edge /sys/fs/cgroup/cpuacct/edge; "
                            f"do echo $$ > $c/cgroup.procs; done; exec {CM} 0x0 0x0 0x66 0 7 1 2000"],
                           capture_output=True, text=True)
        out.append(f"#### {tag} quota {q} {time.strftime('%Y-%m-%d %H:%M:%S')}\n{r.stdout}")
        it = [l for l in r.stdout.splitlines() if l.startswith("Iterations/Sec")]
        L.log(f"coremark {tag} quota {q}: {it[0] if it else 'n/a'}")
    set_quota(QUOTA)
    with open(os.path.join(L.RES, "coremark.txt"), "a") as f:
        f.write("\n".join(out) + "\n")

def ph_rate():
    L.sweep("rate", [(f"R{r}", r) for r in (500, 1000, 2000, 4000, 8000, 16000)], 3,
            lambda a, r, q: L.cfgq(a, q, [L.paced(100, r, 5, 20)], raw_logs=r <= 4000))

def ph_burst():
    L.sweep("burst", [("default", None)], 10, lambda a, _, q: L.cfgq(a, q, [dict(L.BURST)], raw_logs=True))

def ph_paced_burst():
    L.sweep("paced_burst", [("spread10s", None)], 5,
            lambda a, _, q: L.cfgq(a, q, [L.paced(1001, 1001, 0, 10, total=10010)], raw_logs=True))

PH = {"coremark": lambda: coremark("check"), "rate": ph_rate, "burst": ph_burst, "paced_burst": ph_paced_burst}

if __name__ == "__main__":
    os.makedirs(L.RES, exist_ok=True)
    json.dump({"cfs_quota_us": QUOTA, "cfs_period_us": 100000, "cpuset": "1", "memory": "4 GB",
               "coremark_binary": CM, "set": time.strftime("%Y-%m-%d %H:%M:%S")},
              open(os.path.join(L.RES, "cap.json"), "w"), indent=1)
    set_quota(QUOTA)
    try:
        for ph in sys.argv[1:]:
            L.log(f"=== capped {ph} (quota {QUOTA}/100000)")
            try:
                PH[ph]()
            except Exception as e:
                import traceback
                L.log(f"phase {ph} aborted: {e!r}\n{traceback.format_exc()}")
    finally:
        set_quota(-1)
    L.log("done: " + " ".join(sys.argv[1:]))
