# Dogecoin Shadow Fork Orchestrator

HTTP API server for managing Dogecoin shadow fork testing environments.

## Features

- **Instance Management**: Create, list, and delete isolated shadow fork instances
- **Block Operations**: Mine blocks (instant PoW) and step through canonical chain blocks
- **RPC Proxy**: Forward JSON-RPC calls to shadow fork instances
- **Sentinel Send**: Spend any UTXO using sentinel signatures (bypasses signature verification)
- **Divergence Detection**: Detects when shadow chain diverges from canonical chain

## Quick Start

For production deployments, see **[DEPLOYMENT.md](DEPLOYMENT.md)** for complete Docker Compose setup with architecture diagrams.

### Prerequisites

- Docker
- Synced testnet node (18GB+ chain data) running [Dogecoin Core with shadow fork support](https://github.com/DogeOS69/dogecoin/tree/feat/shadow)
- Built `dogecoind` and `dogecoin-cli` binaries from the `feat/shadow` branch with wallet support

### Build

```bash
# Native build (requires Rust 1.75+)
cargo build --release

# Or build in Docker for glibc compatibility
docker run --rm -v $(pwd):/src -w /src rust:bookworm cargo build --release
```

### Run

```bash
# Set required environment variables
export SOURCE_DATADIR=/path/to/testnet3        # Testnet chain data
export TESTNET_RPC_HOST=127.0.0.1              # Testnet node RPC host
export TESTNET_RPC_PORT=44555                  # Testnet node RPC port
export TESTNET_RPC_USER=shadowfork             # RPC username
export TESTNET_RPC_PASS=your_password          # RPC password
export LISTEN_ADDR=0.0.0.0:8080               # API listen address

./target/release/shadow-orchestrator
```

## API Reference

### Health Check

```
GET /health
```

Response: `{"status":"ok"}`

### Create Shadow Fork Instance

```
POST /v1/shadowforks
Content-Type: application/json

{
  "name": "my-fork",
  "fork_height": 30348050
}
```

Creates a new shadow fork instance forked at the specified height. Bootstraps chain data from the testnet node and starts a dogecoind process in shadow fork mode.

Response:
```json
{
  "instance": {
    "id": "uuid",
    "name": "my-fork",
    "fork_height": 30348050,
    "rpc_port": 32000,
    "rpc_url": "http://127.0.0.1:32000",
    "status": "running"
  }
}
```

### List Instances

```
GET /v1/shadowforks
```

### Get Instance

```
GET /v1/shadowforks/{id}
```

### Delete Instance

```
DELETE /v1/shadowforks/{id}
```

### Bulk Delete Instances

```
DELETE /v1/shadowforks?older_than_hours=24&status=failed
DELETE /v1/shadowforks?all=true
```

Deletes multiple instances matching filter criteria. All filters use AND logic.

**Query Parameters:**
- `older_than_hours`: Delete instances older than N hours
- `status`: Filter by status (`starting`, `running`, `stopped`, `failed`)
- `all`: Set to `true` to delete all instances (required if no other filters)

**Response:**
```json
{
  "deleted": ["uuid1", "uuid2"],
  "count": 2
}
```

**Error Codes:**
- `MISSING_FILTER`: No filter criteria specified (use `all=true` to delete everything)
- `INVALID_STATUS`: Unknown status value

### Mine Blocks

```
POST /v1/shadowforks/{id}/mine
Content-Type: application/json

{"blocks": 1}
```

Mines blocks on the shadow fork using trivial PoW (instant). Returns block hashes.

### Step Blocks

```
POST /v1/shadowforks/{id}/step
Content-Type: application/json

{"blocks": 3}
```

Imports the next N blocks from the canonical (testnet) chain. Returns 409 CHAIN_DIVERGED if the shadow chain has diverged (e.g., after mining).

### RPC Proxy

```
POST /v1/shadowforks/{id}/rpc
Content-Type: application/json

{
  "method": "getblockchaininfo",
  "params": []
}
```

Proxies JSON-RPC calls to the shadow fork's dogecoind instance. Supports all standard RPC methods.

### Sentinel Send

```
POST /v1/shadowforks/{id}/send
Content-Type: application/json

{
  "txid": "abc123...",
  "vout": 0,
  "to_address": "nXyz...",
  "amount_sat": 1100000000,
  "fee_sat": 100000000,
  "unlock": {
    "type": "p2pkh",
    "pubkey": "02abcd..."
  }
}
```

Spends a UTXO using a sentinel signature (DER-encoded r=1, s=1). The sentinel signature bypasses `OP_CHECKSIG` verification in shadow fork mode, allowing spending of any UTXO without the private key.

**Important**: The pubkey must still hash to the correct address (OP_EQUALVERIFY is still enforced). For P2PKH outputs where the pubkey was never revealed on-chain, you need to find the pubkey from a prior spending transaction.

Unlock types:
- `p2pkh`: Pay-to-pubkey-hash (requires pubkey)
- `p2pk`: Pay-to-pubkey (pubkey in scriptPubKey)
- `multisig`: Bare multisig (requires m value)
- `p2sh-p2pkh`: P2SH-wrapped P2PKH (requires pubkey + redeem script)
- `p2sh-multisig`: P2SH-wrapped multisig (requires m + redeem script)

### Chain Reorg

```
POST /v1/shadowforks/{id}/reorg
Content-Type: application/json

{
  "to_height": 1000,
  "drop_txids": ["abc123..."],
  "add_txs": ["0100000001..."],
  "script_pubkey": "76a914...88ac"
}
```

Rolls back the chain to `to_height` and re-mines blocks with custom transaction inclusion/exclusion:

- `to_height`: Target height to roll back to (must be >= fork_height and < current height)
- `drop_txids`: Transaction IDs to exclude from re-mined blocks
- `add_txs`: Raw transaction hex strings to include in re-mined blocks
- `script_pubkey`: Coinbase output script (hex) for mined blocks

**Response:**
```json
{
  "old_height": 1005,
  "new_height": 1005,
  "blocks_remined": 5,
  "dropped_txids": ["abc123..."],
  "added_txids": ["def456..."]
}
```

**Error codes:**
- `INVALID_HEIGHT`: to_height >= current height
- `BELOW_FORK_HEIGHT`: to_height < fork_height
- `BLOCK_TOO_LARGE`: Block exceeds size limit
- `TOO_MANY_SIGOPS`: Block exceeds sigop limit (template txs only)

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    Docker / Host                         │
│  ┌─────────────────┐    ┌─────────────────────────────┐ │
│  │  testnet-node   │    │  shadow-orchestrator        │ │
│  │  dogecoind      │◄───│  HTTP API :8080             │ │
│  │  -testnet       │    │  Instance management        │ │
│  │  port 44555     │    │  RPC proxy                  │ │
│  └────────┬────────┘    │  Sentinel send              │ │
│           │             └──────────┬──────────────────┘ │
│           │                        │                    │
│           │             ┌──────────┴──────────────────┐ │
│           │             │  Shadow Fork Instances      │ │
│           │             │  ┌─────────┐ ┌─────────┐    │ │
│           │             │  │instance1│ │instance2│    │ │
│           │             │  │:32000   │ │:32002   │    │ │
│           │             │  └─────────┘ └─────────┘    │ │
│           │             └─────────────────────────────┘ │
│  ┌────────┴────────────────────────────────────────────┐│
│  │              Shared Volume: testnet-data            ││
│  │              (18GB+ synced blockchain)              ││
│  └─────────────────────────────────────────────────────┘│
└─────────────────────────────────────────────────────────┘
```

## Configuration

### Environment Variables

| Variable | Required | Default | Description |
|----------|----------|---------|-------------|
| `SOURCE_DATADIR` | Yes | - | Path to testnet3 chain data |
| `TESTNET_RPC_HOST` | No | 127.0.0.1 | Testnet node RPC host |
| `TESTNET_RPC_PORT` | No | 44555 | Testnet node RPC port |
| `TESTNET_RPC_USER` | No | shadowfork | RPC username |
| `TESTNET_RPC_PASS` | No | (generated) | RPC password |
| `LISTEN_ADDR` | No | 127.0.0.1:8080 | API listen address |
| `INSTANCE_BASE_DIR` | No | (platform default) | Base directory for instance data |
| `API_KEY` | No | - | Optional API key for authentication |

### Shadow Fork Parameters

Each shadow fork instance runs with:
- `shadowfork=<height>`: Fork point from canonical chain
- `shadowforkchain=test`: Source chain (testnet)
- `shadowforkmaturity=1`: Coinbase maturity (1 block for fast testing)
- Trivial PoW: Mining difficulty set to minimum

## Ports

| Port | Protocol | Description |
|------|----------|-------------|
| 44555 | TCP | Testnet node RPC |
| 8080 | TCP | Orchestrator API |
| 32000-32100 | TCP | Shadow fork instance RPC ports |

## Roadmap

- [x] Instance lifecycle management (create, list, delete)
- [x] Block stepping from canonical chain
- [x] Block mining with trivial PoW
- [x] RPC proxy to instances
- [x] Sentinel send (P2PKH, P2PK, multisig, P2SH)
- [x] Health monitoring
- [x] Divergence detection
- [x] Chain reorg/rollback support
- [x] Bulk delete with filters (older_than, status, all)
- [x] Orphan recovery on restart
- [x] Failed instance auto-cleanup (1 week TTL)
- [ ] Snapshot export/import
- [ ] WebSocket event streaming

## Documentation

- **[DEPLOYMENT.md](DEPLOYMENT.md)** - Production deployment guide with Docker Compose

## Related

- [Dogecoin Core Shadow Fork Mode](https://github.com/DogeOS69/dogecoin/tree/feat/shadow) - C++ implementation with shadow fork support
- [Testnet Node Docker Setup](https://github.com/DogeOS69/dogecoin/tree/feat/shadow/contrib/docker/testnet-node) - Containerized testnet node
- [doge-shadow CLI](https://github.com/DogeOS69/dogecoin/tree/feat/shadow/contrib/doge-shadow) - Command-line tool for shadow fork operations
