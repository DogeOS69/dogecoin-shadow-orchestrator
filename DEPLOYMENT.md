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
| RAM | 4 GB | 8+ GB |
| Disk | 30 GB | 50+ GB SSD |
| Network | Outbound to testnet peers | Low latency |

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

docker build -t shadow-orchestrator:latest .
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
      - "44555:44555"  # RPC
      - "44556:44556"  # P2P
    volumes:
      - testnet-data:/data
      - ./config/dogecoin.conf:/config/dogecoin.conf:ro
    environment:
      - RPC_USER=${RPC_USER:-shadowfork}
      - RPC_PASS=${RPC_PASS:-changeme}
    healthcheck:
      test: ["CMD", "dogecoin-cli", "-testnet", "getblockchaininfo"]
      interval: 30s
      timeout: 10s
      retries: 3
      start_period: 120s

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
      # Dogecoin binaries (mount from testnet-node or host)
      - dogecoin-bin:/opt/dogecoin/bin:ro
    environment:
      - SOURCE_DATADIR=/data/testnet/testnet3
      - INSTANCE_BASE_DIR=/data/instances
      - TESTNET_RPC_HOST=testnet-node
      - TESTNET_RPC_PORT=44555
      - TESTNET_RPC_USER=${RPC_USER:-shadowfork}
      - TESTNET_RPC_PASS=${RPC_PASS:-changeme}
      - LISTEN_ADDR=0.0.0.0:8080
      - RUST_LOG=info

volumes:
  testnet-data:
    driver: local
  instance-data:
    driver: local
  dogecoin-bin:
    driver: local
```

#### 5. Create configuration

```bash
mkdir -p /opt/shadowfork/config

cat > /opt/shadowfork/config/dogecoin.conf << 'EOF'
# Network
testnet=1
txindex=1

# RPC
server=1
rpcuser=shadowfork
rpcpassword=changeme
rpcallowip=0.0.0.0/0
rpcbind=0.0.0.0

# Performance
dbcache=512
maxconnections=32

# Logging
printtoconsole=1
EOF
```

#### 6. Create .env file

```bash
cat > /opt/shadowfork/.env << 'EOF'
RPC_USER=shadowfork
RPC_PASS=your_secure_password_here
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
Environment=TESTNET_RPC_PASS=changeme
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
curl -s -u shadowfork:changeme \
  -d '{"jsonrpc":"1.0","method":"getblockchaininfo","params":[]}' \
  http://localhost:44555/ | jq .result.blocks

# Should return current testnet height (~30M+)
```

### 2. Check orchestrator

```bash
# Health endpoint
curl http://localhost:8080/health
# {"status":"ok"}

# List instances (should be empty initially)
curl http://localhost:8080/v1/shadowforks
# {"instances":[]}
```

### 3. Create test instance

```bash
# Get current testnet height
HEIGHT=$(curl -s -u shadowfork:changeme \
  -d '{"jsonrpc":"1.0","method":"getblockcount","params":[]}' \
  http://localhost:44555/ | jq .result)

# Create shadow fork 10 blocks back
curl -X POST http://localhost:8080/v1/shadowforks \
  -H "Content-Type: application/json" \
  -d "{\"name\": \"test-fork\", \"fork_height\": $((HEIGHT - 10))}"

# Verify instance is running
curl http://localhost:8080/v1/shadowforks
```

## Configuration Reference

### Orchestrator Environment Variables

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `SOURCE_DATADIR` | Yes | - | Path to testnet3 chain data |
| `TESTNET_RPC_HOST` | No | 127.0.0.1 | Testnet node RPC host |
| `TESTNET_RPC_PORT` | No | 44555 | Testnet node RPC port |
| `TESTNET_RPC_USER` | No | shadowfork | RPC username |
| `TESTNET_RPC_PASS` | Yes | - | RPC password |
| `LISTEN_ADDR` | No | 127.0.0.1:8080 | API listen address |
| `INSTANCE_BASE_DIR` | No | platform temp | Base directory for instance data |
| `API_KEY` | No | - | Optional API authentication |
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
   - Orchestrator API (8080): Use API_KEY in production
   - Instance ports (32000+): Internal only recommended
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
