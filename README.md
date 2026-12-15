# Operating System Principles: Concurrent Website Availability Checker

A multi-threaded and multi-process **Website Availability Checker** built in Python (`threading` + `multiprocessing`) to demonstrate core **Operating System Principles** in action:

* **Producer-Consumer Architecture & Bounded Buffer:** A scheduler producer enqueues target URLs into a fixed-capacity priority queue while a pool of `N` worker threads dequeues and monitors endpoints concurrently.
* **Synchronization Primitives:** Uses `threading.Lock` (Mutex), `threading.Condition` (Condition Variables for `not_full` / `not_empty` signaling), and `threading.Semaphore` (concurrency limiter) to eliminate race conditions and prevent deadlocks on shared metrics and log files.
* **Priority CPU/Task Scheduling:** Critical endpoints (`Priority 1`) are dispatched ahead of standard (`Priority 2`) and low-priority (`Priority 3`) targets using a thread-safe min-heap priority buffer, paired with strict per-request socket timeouts so hung servers never starve the worker pool.
* **Thread vs. Process Concurrency Benchmarking (`--mode benchmark`):** Compares **Sequential**, **Multi-Threaded (`threading`)**, and **Multi-Process (`multiprocessing`)** execution models—measuring wall-clock execution time, throughput (checks/sec), and concurrency speedup.
* **Graceful Signal Handling (`SIGINT`):** Catches `Ctrl+C` (`signal.SIGINT`) cleanly, sets an atomic shutdown flag, wakes blocked condition variables, drains active workers without zombie processes, and prints a final availability report.

![Checker run against three demo URLs](docs/screenshot.png)

## Repository Structure

| File | Description |
| :--- | :--- |
| `monitor.py` | Main OS concurrent monitor implementing bounded priority queue, `Lock`/`Condition`/`Semaphore` synchronization, `SIGINT` handler, logging, and Thread vs. Process benchmarking. |
| `monitor.sh` | POSIX / Bash shell implementation; bounded `FIFO` counting semaphore; `flock` mutual exclusion; `curl`; priority scheduling; concurrent + benchmark modes; `SIGINT` / `TERM` cleanup; `availability_sh.log`. |
| `urls.json` | Sample Python targets with priority (`1` = Critical, `2` = Normal, `3` = Low) + timeout. |
| `urls.txt` | Sample shell targets; format `PRIORITY\|NAME\|URL\|TIMEOUT_SECONDS`. |
| `README.md` | Architecture overview, OS concepts mapping, and usage instructions. |

## Quick Start - Python (Zero External Dependencies - Python 3.8+ Stdlib Only)

1. **Clone the repository:**
   ```bash
   git clone https://github.com/aunhaiderniazi-lab/os-website-availability-checker.git
   cd os-website-availability-checker
   ```
2. **Run a single concurrent scan (Thread Pool mode):**
   ```bash
   python monitor.py --mode thread --workers 4 --cycles 1
   ```
3. **Run continuous monitoring (press `Ctrl+C` to test graceful `SIGINT` shutdown):**
   ```bash
   python monitor.py --mode thread --workers 4 --cycles 0 --interval 5
   ```
4. **Benchmark Sequential vs. Multi-Threaded vs. Multi-Process execution:**
   ```bash
   python monitor.py --mode benchmark --workers 4
   ```

### Windows PowerShell

```powershell
git clone https://github.com/aunhaiderniazi-lab/os-website-availability-checker.git
Set-Location .\os-website-availability-checker

python monitor.py --mode thread --workers 4 --cycles 1
python monitor.py --mode benchmark --workers 4

# Ctrl+C for graceful SIGINT shutdown in infinite mode
python monitor.py --mode thread --workers 4 --cycles 0 --interval 5
```

### Windows cmd

```bat
git clone https://github.com/aunhaiderniazi-lab/os-website-availability-checker.git
cd os-website-availability-checker

python monitor.py --mode thread --workers 4 --cycles 1
python monitor.py --mode benchmark --workers 4

REM Ctrl+C for graceful SIGINT shutdown in infinite mode
python monitor.py --mode thread --workers 4 --cycles 0 --interval 5
```

### Shell runner (`monitor.sh`)

```bash
chmod +x monitor.sh
./monitor.sh -w 4 -n 1
./monitor.sh -w 4 -n 0 -i 5      # infinite; Ctrl+C for shutdown
./monitor.sh -m benchmark -w 4
./monitor.sh -c urls.txt -w 8 -n 1
```

**Requirements:** `bash`, `curl`, `flock`, `sort`, `grep`, `awk`, `mktemp`, `date`; `python3` only used as a fallback for millisecond timestamps on platforms where `date +%s%3N`, Bash `EPOCHREALTIME`, and seconds precision aren't available. `now_ms` accepts `date +%s%3N` only when it returns 13-digit epoch-ms, then uses `EPOCHREALTIME`, `python3`, `date +%s`. On Windows, run `monitor.sh` inside **Git Bash** or **WSL**; provide `flock` (normally included on Linux; not on stock Git Bash); `.gitattributes` sets `*.sh text eol=lf`; fresh checkouts are LF. Existing CRLF checkouts need re-checkout + `git add --renormalize`, `dos2unix`, or WSL LF checkout.

**Shell target format** (`urls.txt`, blank lines + `#` comments allowed):

```text
# PRIORITY|NAME|URL|TIMEOUT_SECONDS
# Priority: 1 = Critical, 2 = Normal, 3 = Low
1|GitHub|https://github.com|3
1|CriticalOK|http://127.0.0.1:8000/ok|2
3|Python Docs|https://docs.python.org|4
```

**Output:** per-check lines + summary; logs `availability_sh.log`. Shell `3xx`, `2xx` count UP; other `HTTP nnn` statuses count DOWN; `HTTP 000 (Timeout/Unreachable)` means no HTTP response.

## OS Concepts Demonstrated (Viva Quick Reference)
* **Critical Section & Mutual Exclusion:** Shared metrics dictionary and `availability.log` writes are serialized via `threading.Lock`.
* **Bounded-Buffer Synchronization:** Producers block on `not_full` (`Condition.wait()`) when queue size reaches `MAX_BUFFER_SIZE`; consumers block on `not_empty` until items arrive or shutdown is signaled.
* **Process vs. Thread Trade-offs:** Threads share heap memory with low creation/context-switch overhead (ideal for I/O-bound HTTP checks), whereas `multiprocessing` spawns isolated OS processes with separate address spaces and IPC serialization overhead.

## Author

Aun Haider Niazi, BS Information Engineering Technology, Foundation University Islamabad (FUSST)

## License

MIT License. See [LICENSE](LICENSE).
