"""Best-effort Linux diagnostics for the managed worker."""
from pathlib import Path

from .os_metrics import pressure, read_text, sample_os


def _counter(raw):
    return int(raw) if raw.isdecimal() and len(raw) <= 20 else None


def _counters(path, names):
    result = {}
    for row in read_text(path).splitlines():
        match row.split():
            case [key, raw] if key in names:
                if (value := _counter(raw)) is not None:
                    result[names[key]] = value
    return result


def _io(path):
    fields = {"rbytes": "io_read_bytes", "wbytes": "io_write_bytes", "rios": "io_reads", "wios": "io_writes",
              "dbytes": "io_discard_bytes", "dios": "io_discards"}
    totals = {}
    for line in read_text(path).splitlines():
        for item in line.split()[1:]:
            name, _, raw = item.partition("=")
            if name in fields and (value := _counter(raw)) is not None:
                key = fields[name]
                totals[key] = totals.get(key, 0) + value
    return totals


def _group(root):
    result = {}
    for file, key in (
        ("memory.current", "memory_current_bytes"), ("memory.peak", "memory_peak_bytes"),
        ("memory.max", "memory_max_bytes"), ("memory.high", "memory_high_bytes"),
        ("memory.swap.current", "swap_current_bytes"), ("memory.swap.max", "swap_max_bytes"),
        ("memory.swap.peak", "swap_peak_bytes"), ("pids.current", "pids_current"),
        ("pids.peak", "pids_peak"), ("pids.max", "pids_max"), ("cpu.weight", "cpu_weight"),
    ):
        raw = read_text(root / file).strip()
        if raw == "max" and file.endswith((".max", ".high")):
            result[key] = None
        elif (value := _counter(raw)) is not None:
            result[key] = value
    match read_text(root / "cpu.max").split():
        case [quota, period] if duration := _counter(period):
            if quota == "max":
                result["cpu_quota_cores"] = None
            elif (limit := _counter(quota)) is not None:
                result["cpu_quota_cores"] = limit / duration
    cpu = ("usage_usec", "user_usec", "system_usec", "nr_periods", "nr_throttled", "throttled_usec", "nr_bursts", "burst_usec")
    result.update(_counters(root / "cpu.stat", {name: "cpu_" + name for name in cpu}))
    result.update(_counters(root / "memory.events", {"high": "memory_high_events", "max": "memory_max_events",
                                                    "oom": "oom", "oom_kill": "oom_kill", "oom_group_kill": "oom_group_kill"}))
    memory = {name: "memory_" + name + "_bytes" for name in ("anon", "file", "shmem", "kernel", "sock", "slab",
                                                              "inactive_file", "file_dirty", "file_writeback")}
    memory.update(pgfault="page_faults", pgmajfault="major_faults", pgscan="pages_scanned", pgsteal="pages_reclaimed")
    result.update(_counters(root / "memory.stat", memory))
    result.update(_counters(root / "pids.events", {"max": "pids_max_events"}))
    result.update(_io(root / "io.stat"))
    psi = {k: v for k in ("cpu", "memory", "io") if (v := pressure(root / (k + ".pressure")))}
    if psi:
        result["pressure"] = psi
    return {"version": 2, **result} if result else {}


class LinuxDiagnostics:
    """Never substitute the root group's readings for an inaccessible nested group."""

    def __init__(self, proc=Path("/proc"), cgroup=Path("/sys/fs/cgroup")):
        self.proc = proc
        self.cgroup = cgroup

    def sample(self):
        group = {}
        for line in read_text(self.proc / "self/cgroup").splitlines():
            if line.startswith("0::/"):
                relative = Path(line[4:])
                if not relative.is_absolute() and ".." not in relative.parts:
                    group = _group(self.cgroup / relative)
                break
        return {**sample_os(self.proc), "cgroup": group}
