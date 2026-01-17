# How `fd` Implements Parallel Execution

`fd` uses parallel execution at **two levels**: directory traversal and command execution. Here's the architecture:

---

## 1. Parallel Directory Traversal (`walk.rs`)

The core parallelism comes from the `ignore` crate's `WalkParallel`:

```
                    ┌─────────────────────────────────────────┐
                    │           WalkParallel                  │
                    │  (from ignore crate - same as ripgrep)  │
                    └─────────────────────────────────────────┘
                                      │
              ┌───────────────────────┼───────────────────────┐
              ▼                       ▼                       ▼
        ┌──────────┐            ┌──────────┐            ┌──────────┐
        │ Worker 1 │            │ Worker 2 │            │ Worker N │
        │ (Thread) │            │ (Thread) │            │ (Thread) │
        └────┬─────┘            └────┬─────┘            └────┬─────┘
             │                       │                       │
             └───────────────────────┼───────────────────────┘
                                     ▼
                        ┌─────────────────────────┐
                        │  crossbeam channel      │
                        │  (bounded, batched)     │
                        └────────────┬────────────┘
                                     ▼
                        ┌─────────────────────────┐
                        │   Receiver Thread       │
                        │   (output / --exec)     │
                        └─────────────────────────┘
```

**Key code** (`walk.rs:402`):
```rust
let walker = builder.threads(config.threads).build_parallel();
```

**Key code** (`walk.rs:642-652`):
```rust
let (tx, rx) = bounded(2 * config.threads);  // Bounded channel for backpressure

let exit_code = thread::scope(|scope| {
    // Spawn the receiver thread(s)
    let receiver = scope.spawn(|| self.receive(rx));

    // Spawn the sender threads (parallel walkers)
    self.spawn_senders(walker, tx);

    receiver.join().unwrap()
});
```

---

## 2. Batching for Efficiency (`walk.rs:47-122`)

To reduce channel overhead, results are sent in **batches**:

```rust
struct BatchSender {
    batch: Batch,
    tx: Sender<Batch>,
    limit: usize,  // Default 0x100 (256 items per batch)
}
```

When `--exec` is used with multiple threads, the limit is reduced to `1` to evenly distribute work:
```rust
if let Some(cmd) = &config.command && !cmd.in_batch_mode() && config.threads > 1 {
    limit = 1;  // Evenly distribute work between multiple receivers
}
```

---

## 3. Parallel Command Execution (`--exec`, `-x`)

When using `-x/--exec`, multiple threads execute commands in parallel:

**Key code** (`walk.rs:416-431`):
```rust
if cmd.in_batch_mode() {
    exec::batch(rx.into_iter().flatten(), cmd, config)
} else {
    thread::scope(|scope| {
        let threads = config.threads;
        let mut handles = Vec::with_capacity(threads);

        for _ in 0..threads {
            let rx = rx.clone();  // Clone receiver for each thread

            // Spawn a job thread that will listen for and execute inputs
            let handle = scope.spawn(|| exec::job(rx.into_iter().flatten(), cmd, config));
            handles.push(handle);
        }

        let exit_codes = handles.into_iter().map(|handle| handle.join().unwrap());
        merge_exitcodes(exit_codes)
    })
}
```

**Each job thread** (`job.rs:11-44`) pulls results from the shared channel and executes commands:
```rust
pub fn job(results: impl IntoIterator<Item = WorkerResult>, cmd: &CommandSet, config: &Config) -> ExitCode {
    let buffer_output: bool = config.threads > 1;  // Buffer output to prevent interleaving

    for result in results {
        let dir_entry = match result { ... };
        let code = cmd.execute(dir_entry.stripped_path(config), ...);
    }
}
```

---

## 4. Output Buffering Strategy (`walk.rs:124-303`)

To maintain sorted output for fast searches while streaming for slow ones:

| Mode | Behavior |
|------|----------|
| **Buffering** | Results buffered for first 100ms (configurable), then sorted |
| **Streaming** | After timeout or 1000 results, switches to direct output |

```rust
const MAX_BUFFER_LENGTH: usize = 1000;
const DEFAULT_MAX_BUFFER_TIME: Duration = Duration::from_millis(100);
```

---

## 5. Summary of Parallelism

| Component | Mechanism | Purpose |
|-----------|-----------|---------|
| Directory walking | `WalkParallel` from `ignore` crate | Multiple threads traverse filesystem |
| Result batching | `BatchSender` + `crossbeam_channel` | Reduce channel overhead |
| Command execution | `thread::scope` spawns N threads | Run `--exec` commands in parallel |
| Output buffering | `ReceiverBuffer` with timeout | Sort fast results, stream slow ones |

The number of threads defaults to the number of CPU cores and can be configured with `-j/--threads`.
