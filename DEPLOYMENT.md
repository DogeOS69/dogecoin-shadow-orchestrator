# Deployment Guide

This guide covers deploying the Dogecoin Shadow Fork Orchestrator for production or staging environments.

## Architecture Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                         Docker Host / Server                         │
│                                                                      │
│  ┌──────────────────────┐       ┌─────────────────────────────────┐ │
│  │   testnet-node       │       │   shadow-orchestrator           │ │
│  │   (dogecoin:shadow)  │◄──────│   HTTP API :8080                │ │
│  │                      │  RPC  │                                 │ │
│  │   P2P: 44556         │       │   • Instance management         │ │
│  │   RPC: 44555         │       │   • Block stepping/mining       │ │
│  └──────────┬───────────┘       │   • RPC proxy                   │ │
│             │                   │   • Sentinel send               │ │
│             │                   └──────────┬──────────────────────┘ │
│             │                              │                        │
│             │                   ┌──────────┴──────────────────────┐ │
│             │                   │   Shadow Fork Instances          │ │
│             │                   │   ┌─────────┐ ┌─────────┐       │ │
│             │                   │   │ fork-1  │ │ fork-2  │ ...   │ │
│             │                   │   │ :32000  │ │ :32002  │       │ │
│             │                   │   └────┬────┘ └────┬────┘       │ │
│             │                   └────────┼──────────┼─────────────┘ │
│             │                            │          │               │
│  ┌──────────┴────────────────────────────┴──────────┴─────────────┐ │
│  │                    Shared Volume: testnet-data                  │ │
│  │                    (~20GB synced testnet blockchain)            │ │
│  └─────────────────────────────────────────────────────────────────┘ │
└─────────────────────────────────────────────────────────────────────┘
```

**Data Flow**:
1. `testnet-node` syncs and maintains the canonical testnet chain
2. `orchestrator` creates shadow fork instances by copying chain data from the shared volume
3. Shadow instances run isolated dogecoind processes with shadow fork mode enabled
4. Orchestrator proxies RPC calls and coordinates block operations

## Prerequisites

### Required: Shadow Fork Dogecoin

You **must** use the shadow fork branch, not official Dogecoin:

```bash
git clone https://github.com/DogeOS69/dogecoin.git
cd dogecoin
git checkout feat/shadow
```

This branch includes:
- Sentinel signature support (bypass signature verification)
- Trivial PoW mode (instant mining)
- `getblocktemplate` without peers/IBD
- Shadow fork chain parameters

### System Requirements

| Component | Minimum | Recommended |
|-----------|---------|-------------|
| CPU | 2 cores | 4+ cores |
| RAM | 8 GB + 7 GB per fork | 16+ GB + 7 GB per fork |
| Disk | 30 GB | 50+ GB SSD |
| Network | Outbound to testnet peers | Low latency |

Memory: each running testnet fork holds about 7 GB RSS at 30M blocks (it grows
with chain height), with or without the block-index snapshot, plus its
`INSTANCE_DBCACHE_MB`. Count warm-pool instances too.

Disk breakdown:
- ~20 GB: Synced testnet chain data
- ~2-5 GB per shadow fork instance (copies blocks/chainstate)

## Deployment Options

### Option A: Docker Compose (Recommended)

Single-server deployment with all components.

#### 1. Clone repositories

```bash
# Create deployment directory
mkdir -p /opt/shadowfork && cd /opt/shadowfork

# Clone shadow fork dogecoin
git clone https://github.com/DogeOS69/dogecoin.git
cd dogecoin && git checkout feat/shadow && cd ..

# Clone orchestrator
git clone https://github.com/DogeOS69/dogeos-shadow-orchestrator.git orchestrator
```

#### 2. Build testnet node image

```bash
cd /opt/shadowfork/dogecoin

# Build with shadow fork support
docker build \
  -f contrib/docker/testnet-node/Dockerfile \
  -t dogecoin-testnet:shadow \
  .
```

This takes 5-10 minutes (compiles from source).

#### 3. Build orchestrator image

```bash
cd /opt/shadowfork/orchestrator

# Embeds dogecoind/dogecoin-cli from the image built in step 2
docker build --build-arg DOGECOIN_IMAGE=dogecoin-testnet:shadow -t shadow-orchestrator:latest .
```

#### 4. Create docker-compose.yml

```yaml
# /opt/shadowfork/docker-compose.yml
version: "3.8"

services:
  testnet-node:
    image: dogecoin-testnet:shadow
    container_name: dogecoin-testnet
    restart: unless-stopped
    ports:
      # RPC on the host loopback only (the orchestrator reaches it over the
      # compose network); drop this line if nothing on the host needs it.
      - "127.0.0.1:44555:44555"
      - "44556:44556"  # P2P
    volumes:
      - testnet-data:/data
    environment:
      - NETWORK=test
      - RPC_USER=${RPC_USER:?set RPC_USER in .env}
      - RPC_PASS=${RPC_PASS:?set RPC_PASS in .env}
    # Health check: the image's built-in HEALTHCHECK (/healthcheck.sh), which
    # uses the same RPC credentials as the node.

  orchestrator:
    image: shadow-orchestrator:latest
    container_name: shadow-orchestrator
    restart: unless-stopped
    depends_on:
      testnet-node:
        condition: service_healthy
    ports:
      - "8080:8080"
    volumes:
      # Shared blockchain data (read-only for orchestrator)
      - testnet-data:/data/testnet:ro
      # Instance data directory
      - instance-data:/data/instances
    environment:
      - SOURCE_DATADIR=/data/testnet/testnet3
      - INSTANCE_BASE_DIR=/data/instances
      - DOGECOIND_PATH=/opt/dogecoin/bin/dogecoind
      - DOGECOIN_CLI_PATH=/opt/dogecoin/bin/dogecoin-cli
      - TESTNET_RPC_HOST=testnet-node
      - TESTNET_RPC_PORT=44555
      - TESTNET_RPC_USER=${RPC_USER:?set RPC_USER in .env}
      - TESTNET_RPC_PASS=${RPC_PASS:?set RPC_PASS in .env}
      - API_KEY=${API_KEY:?set API_KEY in .env (e.g. openssl rand -hex 32)}
      - LISTEN_ADDR=0.0.0.0:8080
      - RUST_LOG=info

volumes:
  testnet-data:
    driver: local
  instance-data:
    driver: local
```

#### 5. Configuration

The source node image ships its own `/config/dogecoin.conf` (txindex, no
pruning, REST); chain selection and RPC credentials come from the environment
(see `contrib/docker/testnet-node/README.md` in the Dogecoin repository). To
change other node settings, mount your own `/config` directory read-only.

#### 6. Create .env file

```bash
cat > /opt/shadowfork/.env << EOF
RPC_USER=shadowfork
RPC_PASS=$(openssl rand -hex 32)
API_KEY=$(openssl rand -hex 32)
EOF

chmod 600 /opt/shadowfork/.env
```

#### 7. Start services

```bash
cd /opt/shadowfork

# Start testnet node first (needs to sync)
docker-compose up -d testnet-node

# Monitor sync progress
docker-compose logs -f testnet-node

# Check sync status
docker-compose exec testnet-node dogecoin-cli -testnet getblockchaininfo
```

Initial sync takes several hours. Once synced:

```bash
# Start orchestrator
docker-compose up -d orchestrator

# Verify
curl http://localhost:8080/health
```

### Option B: Systemd Services (Bare Metal)

For deployments without Docker.

#### 1. Build binaries

```bash
# Build dogecoin
cd /opt/shadowfork/dogecoin
./autogen.sh
./configure --with-incompatible-bdb
make -j$(nproc)
sudo make install

# Build orchestrator
cd /opt/shadowfork/orchestrator
cargo build --release
sudo cp target/release/shadow-orchestrator /usr/local/bin/
```

#### 2. Create systemd services

```bash
# /etc/systemd/system/dogecoin-testnet.service
[Unit]
Description=Dogecoin Testnet Node (Shadow Fork)
After=network.target

[Service]
Type=simple
User=dogecoin
ExecStart=/usr/local/bin/dogecoind -testnet -txindex -printtoconsole
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

```bash
# /etc/systemd/system/shadow-orchestrator.service
[Unit]
Description=Shadow Fork Orchestrator
After=dogecoin-testnet.service
Requires=dogecoin-testnet.service

[Service]
Type=simple
User=dogecoin
Environment=SOURCE_DATADIR=/var/lib/dogecoin/testnet3
Environment=TESTNET_RPC_HOST=127.0.0.1
Environment=TESTNET_RPC_PORT=44555
Environment=TESTNET_RPC_USER=shadowfork
Environment=TESTNET_RPC_PASS=<the source node rpcpassword>
Environment=API_KEY=<a random key, e.g. openssl rand -hex 32>
Environment=LISTEN_ADDR=0.0.0.0:8080
Environment=RUST_LOG=info
ExecStart=/usr/local/bin/shadow-orchestrator
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
```

#### 3. Enable and start

```bash
sudo systemctl daemon-reload
sudo systemctl enable dogecoin-testnet shadow-orchestrator
sudo systemctl start dogecoin-testnet

# Wait for sync, then:
sudo systemctl start shadow-orchestrator
```

### Block-index snapshot (both options)

Forks start much faster with the source node's block-index snapshot (testnet:
about 7-10 s instead of about 85 s to load the block index). Build it once the
source is synced, and rebuild it now and then as the chain grows. The source
node must be stopped while it is built (about 100 s for testnet); nothing stops
it for you.

Docker Compose (the orchestrator mounts the chain read-only, so build with the
node image):

```bash
docker compose stop testnet-node
docker compose run --rm --no-deps testnet-node dogecoind -buildshadowforksnapshot -server=0 -listen=0
docker compose start testnet-node
```

systemd (the orchestrator unit requires the node, so both stop):

```bash
sudo systemctl stop shadow-orchestrator dogecoin-testnet
sudo -u dogecoin env DOGECOIND_PATH=/usr/local/bin/dogecoind \
  SOURCE_DATADIR=/var/lib/dogecoin/testnet3 NETWORK=test \
  shadow-orchestrator build-snapshot
sudo systemctl start dogecoin-testnet shadow-orchestrator
```

The dogecoind image/binary must list `shadowfork-snapshot-v3` in
`dogecoind -version`. See [SHADOWFORK_RUNBOOK.md](SHADOWFORK_RUNBOOK.md#how-to-build-snapshots).

## Speeding Up Initial Sync

### Bootstrap from Snapshot

If you have a testnet snapshot:

```bash
# Stop node
docker-compose stop testnet-node

# Extract snapshot into volume
docker run --rm \
  -v testnet-data:/data \
  -v /path/to/snapshots:/snapshots \
  alpine tar -xzf /snapshots/testnet-snapshot.tar.gz -C /data/testnet3/

# Start node
docker-compose start testnet-node
```

### Copy from Existing Node

```bash
# On source machine
rsync -av /path/to/testnet3/{blocks,chainstate} user@target:/tmp/chain/

# On target, import into volume
docker run --rm \
  -v testnet-data:/data \
  -v /tmp/chain:/chain:ro \
  alpine sh -c "cp -r /chain/* /data/testnet3/"
```

## Verification

### 1. Check testnet node

```bash
# Health
curl -s -u "shadowfork:$RPC_PASS" \
  -d '{"jsonrpc":"1.0","method":"getblockchaininfo","params":[]}' \
  http://localhost:44555/ | jq .result.blocks

# Should return current testnet height (~30M+)
```

### 2. Check orchestrator

```bash
# Health endpoint
curl http://localhost:8080/health
# {"status":"ok"}

# List instances (should be empty initially). Every /v1 endpoint needs the key.
curl -H "X-API-Key: $API_KEY" http://localhost:8080/v1/shadowforks
# {"instances":[]}
```

### 3. Create test instance

```bash
# Get current testnet height
HEIGHT=$(curl -s -u "shadowfork:$RPC_PASS" \
  -d '{"jsonrpc":"1.0","method":"getblockcount","params":[]}' \
  http://localhost:44555/ | jq .result)

# Create shadow fork 10 blocks back
curl -X POST http://localhost:8080/v1/shadowforks \
  -H "X-API-Key: $API_KEY" \
  -H "Content-Type: application/json" \
  -d "{\"name\": \"test-fork\", \"fork_height\": $((HEIGHT - 10))}"

# Verify instance is running
curl -H "X-API-Key: $API_KEY" http://localhost:8080/v1/shadowforks
```

## Configuration Reference

### Orchestrator Environment Variables

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `SOURCE_DATADIR` | Yes | - | Path to testnet3 chain data |
| `TESTNET_RPC_HOST` | No | 127.0.0.1 | Testnet node RPC host |
| `TESTNET_RPC_PORT` | No | 44555 | Testnet node RPC port |
| `TESTNET_RPC_USER` | No | shadowfork | RPC username |
| `TESTNET_RPC_PASS` | Yes | - | RPC password (no default; must not contain `#`, line breaks, NUL or leading/trailing whitespace) |
| `LISTEN_ADDR` | No | 127.0.0.1:8080 | API listen address |
| `INSTANCE_BASE_DIR` | No | platform temp | Base directory for instance data |
| `API_KEY` | Yes* | - | Key clients send as `X-API-Key`. Required unless `ALLOW_UNAUTHENTICATED=true`; empty values are refused |
| `ALLOW_UNAUTHENTICATED` | No | false | Local development only; refused unless `LISTEN_ADDR` is loopback |
| `RPC_PROXY_EXTRA_METHODS` | No | - | Comma-separated extra RPC methods the `/rpc` proxy forwards (see README "RPC Proxy") |
| `RPC_PROXY_ALLOW_ALL_METHODS` | No | false | Forward every RPC method through `/rpc` (exposes wallet keys, `stop`, file writes) |
| `RUST_LOG` | No | info | Log level (debug, info, warn, error) |

### Ports

| Port | Service | Protocol | Description |
|------|---------|----------|-------------|
| 44555 | testnet-node | TCP | Dogecoin RPC |
| 44556 | testnet-node | TCP | Dogecoin P2P |
| 8080 | orchestrator | TCP | REST API |
| 32000-32100 | shadow instances | TCP | Instance RPC ports |

## Troubleshooting

### Testnet node won't start

```bash
# Check logs
docker-compose logs testnet-node

# Common issues:
# - Config file syntax error
# - Port 44555/44556 already in use
# - Insufficient disk space
```

### Orchestrator can't connect to testnet node

```bash
# Verify testnet node is healthy
docker-compose ps
docker-compose exec testnet-node dogecoin-cli -testnet getblockchaininfo

# Check network connectivity
docker-compose exec orchestrator curl -v http://testnet-node:44555/

# Verify RPC credentials match
```

### Shadow fork instance fails to start

```bash
# Check orchestrator logs
docker-compose logs orchestrator

# Common issues:
# - Insufficient disk space for chain copy
# - Port conflict (32000-32100 range)
# - Missing dogecoind binary in PATH
```

### Instance creation is slow

Bootstrap copies ~20GB of chain data. To speed up:
- Use SSD storage
- Increase `INSTANCE_BASE_DIR` to fast storage
- Use the prepared-base EBS workflow documented in [SHADOWFORK_RUNBOOK.md](SHADOWFORK_RUNBOOK.md):
  - `scripts/prepare_shadowfork_base.sh`
  - `scripts/verify_shadowfork_prepared_snapshot.sh`

Important limitation:

- `INSTANCE_BACKEND=local_copy` is still the default and the rollback switch
- `INSTANCE_BACKEND=prepared_volume` now exists behind an external provisioner contract
- the bundled provisioner is `scripts/prepared_volume_instance.sh`
- that backend creates one EBS-backed PV/PVC + pod + Service per fork and keeps AWS logic outside the Rust runtime
- warm-pool and explicit `start` still remain `local_copy`-only in the current phase

## Security Considerations

1. **RPC credentials**: Use strong passwords, never commit to git
2. **Network exposure**:
   - Testnet RPC (44555): Consider firewall rules
   - Orchestrator API (8080): `API_KEY` is required; the server refuses to start without it unless
     `ALLOW_UNAUTHENTICATED=true` on a loopback `LISTEN_ADDR`. Terminate TLS in front of it.
   - Instance ports (32000+): Internal only. The `/rpc` proxy forwards only a default list of
     RPC methods, but the instance RPC port itself (`rpc_url` in API responses) accepts every
     method from anyone holding the instance credentials.
3. **Sentinel signatures**: Shadow fork mode allows spending any UTXO - never expose to untrusted networks

## Monitoring

### Prometheus metrics (future)

Planned metrics endpoint at `/metrics`.

### Log aggregation

```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f orchestrator
```

### Health checks

```bash
# Simple monitoring script
#!/bin/bash
curl -sf http://localhost:8080/health || echo "Orchestrator unhealthy"
curl -sf -u user:pass http://localhost:44555/ -d '{"method":"getblockchaininfo","params":[]}' || echo "Testnet node unhealthy"
```
