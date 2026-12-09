# Shadow Fork Infrastructure Status

**Last Updated**: 2026-01-23

## Current State

### Testnet Node (Native)
- **Status**: SYNCED (stopped - data snapshotted to Docker)
- **Blocks**: 30,209,305 / 30,209,305
- **Data Directory**: `~/.dogecoin-testnet/`
- **Config**: `~/.dogecoin-testnet/dogecoin.conf`
- **Note**: Node stopped after full sync; data copied to Docker volume

### Docker Testnet Node
- **Status**: RUNNING, FULLY SYNCED
- **Container**: `dogecoin-testnet`
- **Blocks**: 30,209,305 (progress=1.0, IBD=false)
- **Disk**: 11.6 GB
- **RPC**: `127.0.0.1:44555` (user: `shadowfork`, pass: `shadowfork_testnet_password`)
- **Image**: `dogecoin-testnet:local` (113MB)
- **Volume**: `testnet-data` (includes blocks + chainstate + txindex)

Check status:
```bash
curl -s --user shadowfork:shadowfork_testnet_password \
  --data-binary '{"jsonrpc":"1.0","method":"getblockchaininfo","params":[]}' \
  http://127.0.0.1:44555/ | python3 -m json.tool
```

**Entrypoint lessons learned** — these MUST be on CLI, not just in config:
| Flag | Why |
|------|-----|
| `-testnet` | `testnet=1` in external conf doesn't set datadir path correctly |
| `-rpcbind=0.0.0.0` | Default binds localhost; docker port forwarding needs all-interfaces |
| `-rpcallowip=0.0.0.0/0` | Required alongside rpcbind for external access |
| `-rpcuser`/`-rpcpassword` | Config values silently ignored when rpcbind has CLI/config conflict |

### Orchestrator (Rust)
- **Status**: Scaffold complete, compiles successfully
- **Location**: `references/dogeos-shadow-orchestrator/`
- **Spawning design**: APPROVED (Codex-reviewed, 6 rounds)
- **Binary**: `target/release/shadow-orchestrator` (after `cargo build --release`)

### Integration Tests
- **Status**: ALL PASSING (including testnet-dependent tests)
- **Location**: `qa/rpc-tests/shadowfork_integration.py`
- **Test 1**: Block Stepping (with divergence) - **PASS**
- **Test 2**: P2PKH Sentinel Spend - **PASS**
- **Test 3**: P2SH-P2PKH Sentinel Spend - **PASS**
- **Test 4**: Bare Multisig Sentinel Spend - **PASS**
- **Test 5**: P2SH Multisig Sentinel Spend - **PASS**
- **Tests 6-7**: Invalid block rejection - **SKIP** (require P2P framework)
- **Test 8**: Canonical Block Conflict - **PASS**

Run all tests:
```bash
cd /home/dgh/dev/dogecoin/dogecoin
PATH="$PATH:$(pwd)/contrib/doge-shadow/target/release" \
TESTNET_RPC_URL=127.0.0.1:44555 \
TESTNET_RPC_USER=shadowfork \
TESTNET_RPC_PASS=shadowfork_testnet_password \
python3 qa/rpc-tests/shadowfork_integration.py --srcdir=src
```

### Docker Setup
- **Status**: Complete, synced, and serving RPC
- **Location**: `contrib/docker/testnet-node/` (in main repo)
- **Image**: `dogecoin-testnet:local` (113MB - stripped binaries + debian-slim)
- **Entrypoint**: Bind-mounted from host for rapid iteration

Start/stop:
```bash
# Start (already running)
docker start dogecoin-testnet

# Stop gracefully
docker stop dogecoin-testnet

# Full recreate (if entrypoint changed)
docker rm -f dogecoin-testnet && docker run -d \
  --name dogecoin-testnet --restart unless-stopped \
  -p 44555:44555 -p 44556:44556 \
  -v testnet-data:/data \
  -v $(pwd)/contrib/docker/testnet-node/config:/config:ro \
  -v $(pwd)/contrib/docker/testnet-node/scripts/entrypoint.sh:/entrypoint.sh:ro \
  -e RPC_USER=shadowfork -e RPC_PASS=shadowfork_testnet_password \
  dogecoin-testnet:local
```

---

## Orchestrator Spawning Design

### Overview

When `POST /v1/shadowforks` is called, the orchestrator must:

1. **Prepare datadir** - Create isolated directory for shadow instance
2. **Copy chainstate** - Clone blocks/chainstate from testnet node
3. **Configure node** - Write dogecoin.conf with shadow fork settings
4. **Spawn process** - Start dogecoind with correct flags
5. **Wait for ready** - Poll RPC until node is responsive
6. **Update status** - Mark instance as Running

### Directory Structure

**Note**: Shadow fork mode uses `shadowfork/` subdir, NOT `testnet3/`.

```
{data_root}/
├── {instance-uuid-1}/
│   ├── dogecoin.conf
│   └── shadowfork/           # NOT testnet3 - shadow fork has its own subdir
│       ├── blocks/           # Copied from testnet3/blocks (includes blk*.dat, rev*.dat)
│       ├── blocks/index/     # Copied (Option A) or deleted+rebuilt (Option B)
│       ├── chainstate/       # Copied (Option A) or rebuilt via reindex (Option B)
│       └── debug.log
├── {instance-uuid-2}/
│   └── ...
```

### Chainstate Copying Strategy

**CRITICAL DESIGN DECISIONS:**
1. **MUST copy blocks, not symlink** - Shadow fork writes new blocks when mining. Symlinking would corrupt the canonical testnet data.
2. **Zero writes to source** - The testnet datadir must remain untouched.
3. **Indexer handles new blocks** - When shadow fork mines new blocks, dogecoind's indexer automatically updates `blocks/index/` and `chainstate/`.
4. **Logs in debug.log** - Since stdout/stderr are null, all errors go to `{datadir}/shadowfork/debug.log`.

**CRITICAL**: Copying from a running node risks corruption (LevelDB, partial blk*.dat writes).
**BOTH options require QUIESCED (stopped) source** or filesystem-level snapshot.

Two safe options:

#### Option A: Full Copy (Requires QUIESCED source)
**REQUIRES**: Source node MUST be stopped before copying. LevelDB is not safe to copy live.
Uses reflink (CoW) on btrfs/xfs/zfs for instant copies, falls back to regular copy.

```rust
async fn copy_full_snapshot(src: &Path, dst: &Path) -> Result<bool> {
    // VERIFY: Source node must be stopped before calling this function
    // Caller is responsible for stopping source dogecoind first

    // Copy blocks directory (including blocks/index/)
    // Shadow fork writes new blocks when mining, so must copy (not symlink)
    let blocks_status = Command::new("cp")
        .args(["--reflink=auto", "-r"])  // CoW if available, else regular copy
        .arg(src.join("testnet3/blocks"))
        .arg(dst.join("shadowfork/blocks"))
        .status()?;

    if !blocks_status.success() {
        return Err(anyhow!("Failed to copy blocks directory"));
    }

    // NOTE: blocks/index/ is inside blocks/, so copied above

    // Copy chainstate (UTXO set) - ONLY safe when source is stopped
    let chainstate_status = Command::new("cp")
        .args(["--reflink=auto", "-r"])
        .arg(src.join("testnet3/chainstate"))
        .arg(dst.join("shadowfork/chainstate"))
        .status()?;

    if !chainstate_status.success() {
        return Err(anyhow!("Failed to copy chainstate directory"));
    }

    Ok(false)  // Returns false: no reindex needed
}
```

#### Option B: Copy Blocks + Full Reindex (Requires QUIESCED source)
**REQUIRES**: Source node MUST be stopped. Even though block files are append-only,
copying a live node risks partial writes and mismatched `blocks/index/`.

**Alternative for live source**: Use filesystem snapshot (btrfs subvolume snapshot, LVM snapshot, etc.)

```rust
async fn setup_with_reindex(src: &Path, dst: &Path) -> Result<bool> {
    // VERIFY: Source node must be stopped OR use filesystem snapshot
    // Copying live blocks/index risks inconsistency

    // Copy block data files
    let cp_status = Command::new("cp")
        .args(["--reflink=auto", "-r"])
        .arg(src.join("testnet3/blocks"))
        .arg(dst.join("shadowfork/blocks"))
        .status()?;

    if !cp_status.success() {
        return Err(anyhow!("Failed to copy blocks directory"));
    }

    // DELETE blocks/index/ - will be rebuilt with full -reindex
    // This ensures consistency even if source copy was slightly inconsistent
    std::fs::remove_dir_all(dst.join("shadowfork/blocks/index"))?;

    // NO chainstate copy - full -reindex rebuilds both index and chainstate
    Ok(true)  // Returns true: use -reindex flag
}
```
Then add `-reindex` (NOT `-reindex-chainstate`) to dogecoind spawn args.
Full reindex rebuilds both `blocks/index/` and `chainstate/` from raw block files.

#### Comparison

| Method | Startup Time | Disk Usage | Source Requirement | Reindex Flag |
|--------|-------------|------------|-------------------|--------------|
| Option A: Full copy (reflink) | Fast | 1x (CoW) | STOPPED | None |
| Option A: Full copy (regular) | Medium | 2x | STOPPED | None |
| Option B: Copy + reindex | Slow (~mins) | 2x | STOPPED or FS snapshot | `-reindex` |

**BOTH options require stopped source** (or filesystem snapshot).
Live copies risk:
- Partial `blk*.dat`/`rev*.dat` writes
- Mismatched `blocks/index/` state
- Corrupted LevelDB in `chainstate/`

**Why not symlink blocks?**
- Shadow fork mines new blocks → writes to `blocks/` directory
- Symlink would write to source → corrupts canonical testnet data
- Must copy to ensure complete isolation

### Configuration Generation

**NOTE**: Do NOT use `testnet=1` with `shadowfork` - they are mutually exclusive!

```rust
fn generate_config(instance: &mut ShadowInstance, fork_height: u64) -> String {
    // Generate and STORE credentials for later RPC calls
    let rpc_pass = generate_random_password();
    instance.rpc_password = rpc_pass.clone();  // Persist in instance (mutable ref)

    format!(r#"
# Shadow fork instance: {name}
# NOTE: shadowfork and testnet are MUTUALLY EXCLUSIVE - do not add testnet=1
shadowfork=1
shadowforkheight={fork_height}
shadowforkchain=test
shadowforkmaturity=1

# Network isolation (no P2P, fully isolated)
listen=0
discover=0
dnsseed=0
listenonion=0

# RPC
server=1
rpcuser=shadow
rpcpassword={rpc_pass}
rpcport={rpc_port}
rpcbind=127.0.0.1
rpcallowip=127.0.0.1

# Logging - stdout/stderr are null, all output goes to:
# {datadir}/shadowfork/debug.log
printtoconsole=0
debug=shadowfork
"#,
        name = instance.name,
        fork_height = fork_height,
        rpc_pass = rpc_pass,
        rpc_port = instance.rpc_port,
    )
}

/// Allocate an RPC port for a new shadow instance.
/// Thread-safe: uses WRITE lock and maintains reservation until instance is created.
async fn allocate_rpc_port(state: &AppState) -> Result<u16> {
    // Reserve ports in range 33000-33999 for shadow instances
    let base_port = 33000u16;
    let max_port = 33999u16;

    // WRITE lock to prevent concurrent allocations picking same port
    let mut reserved = state.reserved_ports.write().await;
    let instances = state.instances.read().await;

    // Collect all used ports (both active instances and pending reservations)
    let used_ports: HashSet<u16> = instances.values()
        .map(|i| i.rpc_port)
        .chain(reserved.iter().copied())
        .collect();
    drop(instances);

    for port in base_port..=max_port {
        if used_ports.contains(&port) {
            continue;
        }

        // Verify port is actually free with bind test
        match std::net::TcpListener::bind(("127.0.0.1", port)) {
            Ok(listener) => {
                drop(listener);  // Release port, dogecoind will bind it
                reserved.insert(port);  // Reserve until instance is created
                return Ok(port);
            }
            Err(_) => continue,  // Port in use by external process
        }
    }
    Err(anyhow!("No available RPC ports in range {}-{}", base_port, max_port))
}

/// Release a port reservation (call after instance is created or on failure)
async fn release_port_reservation(state: &AppState, port: u16) {
    let mut reserved = state.reserved_ports.write().await;
    reserved.remove(&port);
}
```

**AppState must include port reservation set:**
```rust
pub struct AppState {
    pub instances: RwLock<HashMap<Uuid, ShadowInstance>>,
    pub reserved_ports: RwLock<HashSet<u16>>,  // Ports reserved during creation
    pub config: Config,
}
```

**Instance model must include RPC credentials:**
```rust
pub struct ShadowInstance {
    // ... existing fields ...
    pub rpc_user: String,      // Always "shadow"
    pub rpc_password: String,  // Generated, stored for RPC calls
}
```

### Process Spawning

```rust
async fn spawn_dogecoind(
    config: &Config,
    instance: &mut ShadowInstance,
    use_reindex: bool,
) -> Result<()> {
    let mut cmd = Command::new(&config.dogecoind_path);
    cmd.arg(format!("-datadir={}", instance.datadir.display()))
       .arg("-daemon=0");  // Don't daemonize, we manage the process

    // Full reindex flag on CLI (not in config) - for Option B startup
    // Uses -reindex (not -reindex-chainstate) to rebuild both blocks/index and chainstate
    if use_reindex {
        cmd.arg("-reindex");
    }

    // IMPORTANT: Don't pipe stderr - can cause deadlock if buffer fills
    // Logs go to debug.log in datadir anyway
    let child = cmd
        .stdout(Stdio::null())
        .stderr(Stdio::null())  // Avoid deadlock; check debug.log for errors
        .spawn()?;

    instance.process = Some(child);
    instance.status = InstanceStatus::Starting;
    Ok(())
}
```

### RPC Readiness Check

Poll `getblockchaininfo` with exponential backoff:

```rust
async fn wait_for_rpc(instance: &ShadowInstance, timeout: Duration) -> Result<()> {
    let start = Instant::now();
    let mut delay = Duration::from_millis(100);

    while start.elapsed() < timeout {
        match call_rpc(instance, "getblockchaininfo", &[]).await {
            Ok(_) => return Ok(()),
            Err(_) => {
                tokio::time::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_secs(2));
            }
        }
    }
    Err(anyhow!("RPC not ready after {:?}", timeout))
}
```

### Error Handling & Cleanup

```rust
async fn create_instance_impl(
    state: Arc<AppState>,
    req: CreateInstanceRequest,
) -> Result<ShadowInstance> {
    // Allocate port FIRST (with reservation to prevent races)
    let rpc_port = allocate_rpc_port(&state).await?;

    // Wrap prepare_instance to ensure port is released on failure
    let instance_result = prepare_instance(&req, rpc_port);
    let mut instance = match instance_result {
        Ok(i) => i,
        Err(e) => {
            release_port_reservation(&state, rpc_port).await;
            return Err(e);
        }
    };

    // Use guard pattern for cleanup on failure (includes port release)
    let mut cleanup_guard = CleanupGuard::new(&instance.datadir, state.clone(), rpc_port);

    create_datadir(&instance)?;
    let use_reindex = copy_chainstate(&state.config, &instance).await?;
    write_config(&mut instance)?;  // Now takes &mut for credential storage

    spawn_dogecoind(&state.config, &mut instance, use_reindex).await?;

    // Register process with guard so it gets killed on cleanup
    if let Some(child) = instance.process.take() {
        cleanup_guard.set_process(child);
    }

    // Wait for RPC with longer timeout if reindexing
    let timeout = if use_reindex {
        Duration::from_secs(600)  // 10 min for full reindex
    } else {
        Duration::from_secs(30)
    };
    wait_for_rpc(&instance, timeout).await?;

    // Success - don't cleanup, return process handle to instance
    instance.process = cleanup_guard.process.take();
    cleanup_guard.defuse();
    instance.status = InstanceStatus::Running;

    // IMPORTANT: Insert into state BEFORE releasing port reservation
    // This prevents concurrent creates from allocating the same port
    {
        let mut instances = state.instances.write().await;
        instances.insert(instance.id, instance.clone());
    }

    // Now safe to release reservation (port is tracked in instances)
    release_port_reservation(&state, rpc_port).await;

    Ok(instance)
}

struct CleanupGuard {
    path: PathBuf,
    process: Option<Child>,  // Hold process handle for cleanup
    state: Arc<AppState>,    // For port release on cleanup
    rpc_port: u16,
    active: bool,
}

impl CleanupGuard {
    fn new(path: &Path, state: Arc<AppState>, rpc_port: u16) -> Self {
        Self {
            path: path.to_owned(),
            process: None,
            state,
            rpc_port,
            active: true,
        }
    }

    fn set_process(&mut self, child: Child) {
        self.process = Some(child);
    }

    fn defuse(mut self) {
        self.active = false;
    }
}

impl Drop for CleanupGuard {
    fn drop(&mut self) {
        if self.active {
            // IMPORTANT: Kill process BEFORE deleting datadir
            // Otherwise dogecoind may crash badly or hold file locks
            if let Some(ref mut child) = self.process {
                let _ = child.kill();
                let _ = child.wait();  // Reap zombie
            }
            let _ = std::fs::remove_dir_all(&self.path);

            // Release port reservation on failure
            // Note: In async context, would use block_on or spawn
            let mut reserved = self.state.reserved_ports.blocking_write();
            reserved.remove(&self.rpc_port);
        }
    }
}
```

### Process Lifecycle

**Stopping:**
```rust
async fn stop_instance(instance: &mut ShadowInstance) -> Result<()> {
    if let Some(ref mut child) = instance.process {
        // Try graceful shutdown via RPC first
        let _ = call_rpc(instance, "stop", &[]).await;

        // Wait up to 10s for graceful exit
        match tokio::time::timeout(
            Duration::from_secs(10),
            child.wait()
        ).await {
            Ok(_) => {},
            Err(_) => {
                // Force kill
                child.kill()?;
            }
        }
    }
    instance.status = InstanceStatus::Stopped;
    Ok(())
}
```

**Health monitoring (background task):**
```rust
async fn monitor_instances(state: Arc<AppState>) {
    loop {
        tokio::time::sleep(Duration::from_secs(30)).await;

        let mut instances = state.instances.write().await;
        for instance in instances.values_mut() {
            if instance.status == InstanceStatus::Running {
                if let Some(ref mut child) = instance.process {
                    match child.try_wait() {
                        Ok(Some(status)) => {
                            // Process exited
                            instance.status = if status.success() {
                                InstanceStatus::Stopped
                            } else {
                                InstanceStatus::Failed
                            };
                        }
                        Ok(None) => {}, // Still running
                        Err(_) => instance.status = InstanceStatus::Failed,
                    }
                }
            }
        }
    }
}
```

### Mining Implementation

```rust
async fn mine_blocks(
    config: &Config,
    instance: &ShadowInstance,
    count: u32,
    address: Option<String>,
) -> Result<Vec<String>> {
    let addr = match address {
        Some(a) => a,
        None => {
            // Generate new address from instance wallet
            call_rpc(instance, "getnewaddress", &[])
                .await?
                .as_str()
                .unwrap()
                .to_string()
        }
    };

    let result = call_rpc(
        instance,
        "generatetoaddress",
        &[json!(count), json!(addr)]
    ).await?;

    Ok(result.as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect())
}
```

### Implementation Order

1. **Phase 1: Basic spawning**
   - [ ] `copy_chainstate()` - cp with reflink
   - [ ] `generate_config()` - write dogecoin.conf
   - [ ] `spawn_dogecoind()` - start process
   - [ ] `wait_for_rpc()` - readiness check

2. **Phase 2: Lifecycle management**
   - [ ] `stop_instance()` - graceful + force kill
   - [ ] `CleanupGuard` - cleanup on failure
   - [ ] Background health monitor

3. **Phase 3: Mining & RPC**
   - [ ] `mine_blocks()` - generatetoaddress
   - [ ] RPC proxy helpers

---

## Remaining Work

### Completed
- [x] Native testnet node synced (30.2M blocks)
- [x] Docker image built and optimized (113MB)
- [x] Docker container synced with full testnet data (11.6GB)
- [x] RPC accessible from host (binding + auth fixed)
- [x] All integration tests passing (Tests 1-5, 8)
- [x] Orchestrator spawning design approved (Codex-reviewed)
- [x] UTXO selection bug fixed for test stability

### Next: Implement Orchestrator Logic (Priority 1)
- [ ] **Phase 1: Basic spawning** ← START HERE
  - [ ] `copy_chainstate()` - cp with reflink from docker volume
  - [ ] `generate_config()` - write dogecoin.conf with shadow fork params
  - [ ] `spawn_dogecoind()` - start process with Stdio::null()
  - [ ] `wait_for_rpc()` - exponential backoff readiness check
  - [ ] `allocate_rpc_port()` - port range 33000-33999 with bind test
- [ ] **Phase 2: Lifecycle management**
  - [ ] `stop_instance()` - graceful RPC stop + force kill
  - [ ] `CleanupGuard` - kill process before deleting datadir
  - [ ] `release_port_reservation()` after instance insertion
  - [ ] Background health monitor (try_wait every 30s)
- [ ] **Phase 3: Mining & RPC proxy**
  - [ ] `mine_blocks()` - generatetoaddress
  - [ ] RPC proxy helpers (call_rpc with stored credentials)
  - [ ] Step blocks from canonical chain

### Future: Remote Deployment (Priority 2)
- [ ] VPS provisioning
- [ ] Docker compose for production
- [ ] API key authentication
- [ ] Monitoring/logging

### Future: P2P Framework Tests (Priority 3)
- [ ] Implement Tests 6-7 (invalid block rejection via P2P)
- [ ] Requires mininode P2P framework integration

---

## File Locations

| Component | Path |
|-----------|------|
| Native testnet data | `~/.dogecoin-testnet/testnet3/` (stopped) |
| Docker testnet data | Docker volume `testnet-data` → `/data/testnet3/` |
| Docker config | `contrib/docker/testnet-node/config/dogecoin.conf` |
| Docker entrypoint | `contrib/docker/testnet-node/scripts/entrypoint.sh` |
| Orchestrator | `references/dogeos-shadow-orchestrator/` |
| Docker files | `contrib/docker/testnet-node/` |
| Integration tests | `qa/rpc-tests/shadowfork_integration.py` |
| Test utilities | `qa/rpc-tests/test_framework/shadowfork_util.py` |
| doge-shadow CLI | `contrib/doge-shadow/` |

---

## Quick Reference

### Docker Testnet Node
```bash
# Check status
curl -s --user shadowfork:shadowfork_testnet_password \
  --data-binary '{"jsonrpc":"1.0","method":"getblockchaininfo","params":[]}' \
  http://127.0.0.1:44555/

# View logs
docker logs --tail 50 dogecoin-testnet

# Restart
docker restart dogecoin-testnet

# Access volume data (via helper container)
docker run --rm -v testnet-data:/data alpine ls -la /data/testnet3/
```

### Run Integration Tests
```bash
cd /home/dgh/dev/dogecoin/dogecoin
PATH="$PATH:$(pwd)/contrib/doge-shadow/target/release" \
TESTNET_RPC_URL=127.0.0.1:44555 \
TESTNET_RPC_USER=shadowfork \
TESTNET_RPC_PASS=shadowfork_testnet_password \
python3 qa/rpc-tests/shadowfork_integration.py --srcdir=src
```

### Build Components
```bash
# Build dogecoind
./autogen.sh && ./configure && make -j$(nproc)

# Build doge-shadow CLI
cd contrib/doge-shadow && cargo build --release

# Build orchestrator
cd references/dogeos-shadow-orchestrator && cargo build --release
```
