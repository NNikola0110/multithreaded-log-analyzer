# logproc — Concurrent Log File Processing System

`logproc` is a multithreaded system written in C that watches given
directories, reads log files from them, and collects statistics about the
processed messages in real time. Processing is **incremental** — on each
re-scan of a file, only the new (appended) lines are read.

## Features

- Watch multiple directories at once (each gets its own *scanner* thread).
- Periodic directory scanning (every `SCAN_INTERVAL = 5s`).
- Incremental processing — the last processed sequence number (`seq`) is
  remembered per file, so lines are never counted twice.
- Parallel file processing via *worker* threads and a work queue
  (producer–consumer with semaphores).
- Statistics: total number of files, lines, and message counts per level
  (`ERROR`, `WARNING`, `INFO`).
- Ranking of the most frequent messages (`top N`).
- Live, self-refreshing statistics view (`watch`).
- Clean shutdown with full release of resources (threads, memory, semaphores,
  mutexes).

## Log line format

Each line that gets parsed must have the form:

```
<seq>. <timestamp> severity="LEVEL" <message>
```

Example:

```
101. 2026-05-29T01:00:00.000Z severity="ERROR" Disk full
```

- `seq` — sequence number (used for incremental processing; lines with
  `seq <= last_seq` are skipped).
- `severity="..."` — level: `ERROR`, `WARNING`, `INFO` (anything else is
  treated as `UNKNOWN`).
- `<message>` — the message text (used for the `top N` statistics).

Lines that do not match the format are silently skipped.

## Requirements

- Linux / POSIX environment (uses `pthread`, `semaphore.h`, `dirent.h`,
  `getline`, `_GNU_SOURCE`).
- `gcc` and `make`.

> Note: the program does **not** compile natively on Windows. On Windows,
> use WSL or a Linux VM.

## Building

```bash
make
```

Produces the `logproc` executable. To clean up:

```bash
make clean
```

## Running

```bash
./logproc
```

This opens an interactive prompt (`>`).

### Generating test logs

The repository includes a helper script for creating test files:

```bash
./gen_logs.sh <dir> [num_files] [lines_per_file]
# e.g.:
./gen_logs.sh logs 8 200
```

## Commands

| Command      | Description                                                  |
|--------------|--------------------------------------------------------------|
| `add <dir>`  | Adds a directory to be watched (starts a scanner thread).    |
| `stats`      | Prints the current statistics.                               |
| `top <N>`    | Shows the `N` most frequent log messages.                    |
| `watch`      | Live statistics view; press Enter to exit.                   |
| `stop`       | Stops the program and releases all resources.                |

### Example session

```bash
make
./gen_logs.sh logs 8 200
./logproc
```

```
> add logs
Dodat direktorijum: logs
> stats
==================================
| Ukupno procitanih log fajlova: 8 |
| Ukupno procitanih linija: 1600   |
| ERROR: 230                       |
| WARNING: 215                     |
| INFO: 1155                       |
==================================
> top 3
> watch
> stop
```

Testing incremental processing — append a new line and the scanner will pick
it up on the next pass (within 5s):

```bash
echo '201. 2026-05-29T01:00:00.000Z severity="ERROR" Disk full' >> logs/app_1.log
```

## Architecture

The program follows a **producer–consumer** model:

- **Scanner threads** (one per `add <dir>`) periodically scan a directory.
  When a new file appears or an existing file's `mtime` changes, the file is
  pushed onto the work queue.
- **Worker threads** (`WORKER_COUNT = 6`) pull files off the queue and process
  them (read new lines, update statistics and the message table).
- **Watch thread** (only during `watch`) periodically refreshes the statistics
  display.
- **Main thread** runs the command REPL.

### Key data structures

| Structure      | Role                                                          |
|----------------|---------------------------------------------------------------|
| `WorkQueue`    | Circular work queue; `slots_empty`/`slots_full` semaphores.   |
| `FileRegistry` | Registry of watched files; dedup by path, `pending` flag.     |
| `FileEntry`    | Per-file state (`last_mtime`, `last_seq`, `counted`, lock).   |
| `Stats`        | Global counters (files, lines, ERROR/WARNING/INFO).           |
| `MsgTable`     | Hash table: message → occurrence count (for `top N`).         |

### Synchronization

- The producer–consumer queue is protected by a mutex plus two semaphores.
- A per-file mutex (`FileEntry.lock`) guards incremental processing.
- Global mutexes for `Stats`, `MsgTable`, the registry, and screen output.
- Scanner threads sleep interruptibly via `pthread_cond_timedwait`, so they
  wake up immediately on shutdown.

### Shutdown

The `stop` command (or `EOF`) sets `running = 0`, wakes sleeping scanner
threads, "unlocks" the semaphores so worker threads exit the queue, joins all
threads, and then frees memory, mutexes, and semaphores.

## Repository layout

```
.
├── logproc.c     # program source code
├── Makefile      # build (make) and clean (make clean)
├── gen_logs.sh   # script to generate test logs
└── README.md     # this file
```

## Configuration (constants in logproc.c)

| Constant        | Default | Meaning                                |
|-----------------|---------|----------------------------------------|
| `WORKER_COUNT`  | 6       | Number of worker threads.              |
| `QUEUE_CAP`     | 256     | Work queue capacity.                   |
| `MSG_BUCKETS`   | 4096    | Number of buckets in the message table.|
| `SCAN_INTERVAL` | 5       | Scan interval (seconds).               |
