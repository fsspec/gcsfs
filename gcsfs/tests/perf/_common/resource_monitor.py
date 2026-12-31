import threading
import time

import psutil

# psutil documents 0.1s as the minimum interval for meaningful cpu_percent()
# readings; shorter windows amplify coarse Linux /proc/<pid>/stat jiffy ticks.
_MIN_CPU_SAMPLE_INTERVAL = 0.1


class ResourceMonitor:
    def __init__(self, interval=0.1, pid: int | None = None):
        self.interval = interval
        self._pid = pid

        self.vcpus = psutil.cpu_count() or 1
        self.max_cpu = 0.0
        self.max_mem = 0.0

        # Network and Time tracking
        self.start_time = 0.0
        self.duration = 0.0
        self.start_net = None
        self.net_sent = 0.0
        self.net_recv = 0.0

        self._procs = {}
        self._proc_cpu_time = {}
        self._stop_event = threading.Event()
        self._thread = None

    def __enter__(self):
        self.start_net = psutil.net_io_counters()
        self.start_time = time.perf_counter()
        self.start()
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        try:
            self.duration = time.perf_counter() - self.start_time
            end_net = psutil.net_io_counters()

            self.net_sent = end_net.bytes_sent - self.start_net.bytes_sent
            self.net_recv = end_net.bytes_recv - self.start_net.bytes_recv
        finally:
            self.stop()

    def _tracked(self, proc):
        live_procs = {}
        root_key = (proc.pid, proc.create_time())
        live_procs[root_key] = self._procs.get(root_key, proc)
        try:
            children = proc.children(recursive=True)
        except psutil.AccessDenied:
            children = []
        for p in children:
            try:
                proc_key = (p.pid, p.create_time())
                live_procs[proc_key] = self._procs.get(proc_key, p)
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
        self._procs = live_procs
        self._proc_cpu_time = {
            k: t for k, t in self._proc_cpu_time.items() if k in live_procs
        }
        return list(self._procs.items())

    def _sample(self, root, *, sample_cpu: bool, now: float) -> bool:
        """Record one RSS (and optional CPU) sample for ``root``'s tree; return False to stop."""
        try:
            if not root.is_running():
                return False
            # CPU and Memory tracking for target process tree
            total_cpu = 0.0
            current_mem = 0.0

            for proc_key, proc_obj in self._tracked(root):
                try:
                    current_mem += proc_obj.memory_info().rss
                    prev_cpu_time = self._proc_cpu_time.get(proc_key)
                    if prev_cpu_time is None:
                        # Prime newly seen children without recording a sub-window spike.
                        proc_obj.cpu_percent(interval=None)
                        self._proc_cpu_time[proc_key] = now
                    elif sample_cpu and now - prev_cpu_time >= _MIN_CPU_SAMPLE_INTERVAL:
                        total_cpu += proc_obj.cpu_percent(interval=None)
                        self._proc_cpu_time[proc_key] = now
                except (psutil.NoSuchProcess, psutil.AccessDenied):
                    # An explicit pid's tree ends with its root; the
                    # benchmark's own tree (pid=None) keeps main's skip.
                    if proc_obj is root and self._pid is not None:
                        return False
                    continue

            if sample_cpu:
                # Normalize CPU by number of vcpus
                global_cpu = total_cpu / self.vcpus
                if global_cpu > self.max_cpu:
                    self.max_cpu = global_cpu
            if current_mem > self.max_mem:
                self.max_mem = current_mem
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            if self._pid is not None:
                return False
        return True

    def _monitor(self):
        try:
            root = psutil.Process(self._pid)
            root.cpu_percent(interval=None)
            last_cpu_time = time.monotonic()
            root_key = (root.pid, root.create_time())
            self._procs = {root_key: root}
            self._proc_cpu_time = {root_key: last_cpu_time}
        except (psutil.NoSuchProcess, psutil.AccessDenied):
            return

        while True:
            stopped = self._stop_event.is_set()
            now = time.monotonic()
            sample_cpu = now - last_cpu_time >= _MIN_CPU_SAMPLE_INTERVAL
            if not self._sample(root, sample_cpu=sample_cpu, now=now) or stopped:
                break
            if sample_cpu:
                last_cpu_time = now
            self._stop_event.wait(self.interval)

    def start(self):
        self._thread = threading.Thread(target=self._monitor, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop_event.set()
        if self._thread:
            self._thread.join()

    @property
    def throughput_s(self):
        """Calculates combined network throughput."""
        if self.duration <= 0:
            return 0.0
        return (self.net_sent + self.net_recv) / self.duration
