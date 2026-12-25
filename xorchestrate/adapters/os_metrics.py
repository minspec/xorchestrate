"""In-process Linux counters. Report only allowlisted numbers, never raw procfs rows."""
import math
import os
from contextlib import suppress
from itertools import islice
from pathlib import Path


def read_text(path):
    """Skip unavailable or oversized sources rather than summing incomplete counters."""
    try:
        with path.open("rb") as source:
            data = source.read(65537)
        return data.decode("ascii", "replace") if len(data) <= 65536 else ""
    except OSError:
        return ""


def pressure(path):
    result = {}
    for row in read_text(path).splitlines():
        kind, _, values = row.partition(" ")
        if kind in ("some", "full"):
            for token in values.split():
                key, _, raw = token.partition("=")
                if key == "total" and raw.isdecimal() and len(raw) <= 20:
                    result.setdefault(kind, {})["total_us"] = int(raw)
                elif key in ("avg10", "avg60", "avg300"):
                    with suppress(ValueError):
                        value = float(raw)
                        if 0 <= value <= 100:
                            result.setdefault(kind, {})[key + "_percent"] = value
    return result


def _fields(path, names, unit=""):
    result = {}
    for line in read_text(path).splitlines():
        key, _, rest = line.partition(":")
        parts = rest.split()
        if key in names and parts and parts[1:] == unit.split() and parts[0].isdecimal() and len(parts[0]) <= 20:
            result[names[key]] = int(parts[0]) * (1024 if unit == "kB" else 1)
    return result


def _process(root):
    result = _fields(root / "status", {"VmRSS": "rss_bytes", "VmSize": "virtual_bytes", "VmHWM": "peak_rss_bytes",
                     "VmSwap": "swap_bytes", "RssAnon": "anonymous_bytes", "RssFile": "file_bytes"}, "kB")
    result.update(_fields(root / "status", {"Threads": "threads"}))
    result.update(_fields(root / "io", {"read_bytes": "read_bytes", "write_bytes": "write_bytes",
                          "syscr": "read_calls", "syscw": "write_calls", "rchar": "rchar_bytes", "wchar": "wchar_bytes"}))
    with suppress(ImportError, OSError, ValueError):
        import resource

        usage = resource.getrusage(resource.RUSAGE_SELF)
        result.update(cpu_user_seconds=usage.ru_utime, cpu_system_seconds=usage.ru_stime,
                      minor_faults=usage.ru_minflt, major_faults=usage.ru_majflt,
                      voluntary_switches=usage.ru_nvcsw, involuntary_switches=usage.ru_nivcsw,
                      block_reads=usage.ru_inblock, block_writes=usage.ru_oublock)
        for key, limit in zip(("fd_soft_limit", "fd_hard_limit"), resource.getrlimit(resource.RLIMIT_NOFILE)):
            if limit != resource.RLIM_INFINITY:
                result[key] = limit
    with suppress(OSError):
        with os.scandir(root / "fd") as entries:
            count = sum(1 for _ in islice(entries, 8193))
            if count <= 8192:
                # /proc/self/fd includes the directory descriptor opened by scandir itself.
                result["open_fds"] = max(0, count - (root == Path("/proc/self")))
    with suppress(AttributeError, OSError):
        result["affinity_cpus"] = len(os.sched_getaffinity(0))
    return result


def _network(root):
    result = {}
    rows = [row.rsplit(":", 1)[1].split() for row in read_text(root / "dev").splitlines() if ":" in row]
    for offset, direction in ((0, "rx_"), (8, "tx_")):
        for index, name in enumerate(("bytes", "packets", "errors", "dropped"), offset):
            if rows and all(len(r) > index and r[index].isdecimal() and len(r[index]) <= 20 for r in rows):
                result[direction + name] = sum(int(r[index]) for r in rows)
    for row in read_text(root / "sockstat").splitlines():
        match row.split():
            case [("TCP:" | "UDP:") as protocol, "inuse", count, *_] if count.isdecimal() and len(count) <= 20:
                result[protocol[:3].lower() + "_in_use"] = int(count)
    return result


def _system(proc):
    result = _fields(proc / "meminfo", {"MemTotal": "memory_total_bytes", "MemFree": "memory_free_bytes",
                     "MemAvailable": "memory_available_bytes", "Buffers": "buffers_bytes", "Cached": "cached_bytes",
                     "Dirty": "dirty_bytes", "SwapTotal": "swap_total_bytes", "SwapFree": "swap_free_bytes"}, "kB")
    with suppress(AttributeError, OSError):
        info = os.uname()
        result.update(kernel_release=info.release, architecture=info.machine)
    for file, names in (("uptime", ("uptime_seconds",)), ("loadavg", ("load_1m", "load_5m", "load_15m"))):
        for key, raw in zip(names, read_text(proc / file).split()):
            with suppress(ValueError):
                value = float(raw)
                if math.isfinite(value) and value >= 0:
                    result[key] = value
    stat = read_text(proc / "stat")
    for line in stat.splitlines():
        match line.split():
            case [("procs_running" | "procs_blocked" | "ctxt") as name, raw] if raw.isdecimal() and len(raw) <= 20:
                result["context_switches" if name == "ctxt" else name] = int(raw)
    with suppress(AttributeError, OSError, ValueError):
        ticks = os.sysconf("SC_CLK_TCK")
        cpu = stat.partition("\n")[0].split()
        if ticks > 0 and cpu[:1] == ["cpu"]:
            for name, raw in zip(("user", "nice", "system", "idle", "iowait", "irq", "softirq", "steal"), cpu[1:]):
                if raw.isdecimal() and len(raw) <= 20:
                    result[f"cpu_{name}_seconds"] = int(raw) / ticks
    psi = {k: v for k in ("cpu", "memory", "io") if (v := pressure(proc / "pressure" / k))}
    if psi:
        result["pressure"] = psi
    return result


def sample_os(proc=Path("/proc")):
    filesystems = {}
    for key, path in (("workspace", "."), ("tmp", "/tmp")):
        with suppress(AttributeError, OSError):
            fs = os.statvfs(path)
            filesystems[key] = {"total_bytes": fs.f_blocks * fs.f_frsize, "free_bytes": fs.f_bfree * fs.f_frsize,
                                "available_bytes": fs.f_bavail * fs.f_frsize, "total_inodes": fs.f_files,
                                "free_inodes": fs.f_ffree, "available_inodes": fs.f_favail}
    return {"process": _process(proc / "self"), "system": _system(proc),
            "network": _network(proc / "net"), "filesystems": filesystems}
