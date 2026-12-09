# Running the Orchestrator Locally Against Testnet

Shadow fork mode only supports `shadowforkchain=main` or `shadowforkchain=test`. Regtest is not supported as a source chain, so the closest local setup is a testnet node.

1. Start a source testnet node (Docker)

export TESTNET_RPC_PASS="$(openssl rand -hex 16)"
docker run --name doge-testnet \
-p 127.0.0.1:44555:18332 \
-d blocknetdx/dogecoin:latest \
dogecoind -testnet -server -txindex=0 \
-rpcuser=doge -rpcpassword="$TESTNET_RPC_PASS" \
-rpcport=18332 -rpcallowip=172.16.0.0/12 -rpcbind=0.0.0.0

Wait for it to be ready:
until docker exec doge-testnet dogecoin-cli \
-testnet -rpcuser=doge -rpcpassword="$TESTNET_RPC_PASS" \
-rpcport=18332 getblockchaininfo > /dev/null 2>&1; do sleep 1; done

To use existing data, mount it: -v /path/to/Dogecoin-data:/opt/blockchain/data

2. Build the orchestrator

cd dogecoin-shadow-orchestrator
cargo build --release

3. Build dogecoind from the feat/shadow branch

cd dogecoin   # must be on feat/shadow branch
./autogen.sh
./configure --enable-shadowfork --without-gui

`--enable-shadowfork` is required; `src/dogecoind -version` must list
`Shadow fork capabilities: shadowfork-flags-v2 shadowfork-cut-v1`, or the
orchestrator refuses to start instances with it.
make -j$(nproc)

This produces src/dogecoind and src/dogecoin-cli.

4. Find the source data directory

The orchestrator needs the blocks/ and chainstate/ directories from the testnet node. If using Docker without a mount, copy them out:

docker cp doge-testnet:/opt/blockchain/data/testnet3 /tmp/testnet3-source

5. Run the orchestrator

export SOURCE_DATADIR=/tmp/testnet3-source              # blocks/ + chainstate/
export DOGECOIND_PATH=/path/to/dogecoin/src/dogecoind
export DOGECOIN_CLI_PATH=/path/to/dogecoin/src/dogecoin-cli
export TESTNET_RPC_HOST=127.0.0.1
export TESTNET_RPC_PORT=44555
export TESTNET_RPC_USER=doge
# TESTNET_RPC_PASS is already exported from step 1
export LISTEN_ADDR=127.0.0.1:8080
export API_KEY="$(openssl rand -hex 32)"                 # required; sent as X-API-Key
# (local only alternative: ALLOW_UNAUTHENTICATED=true, accepted on a loopback LISTEN_ADDR)

./target/release/shadow-orchestrator

6. Create a shadow fork

curl -X POST http://localhost:8080/v1/shadowforks \
-H "X-API-Key: $API_KEY" \
-H "Content-Type: application/json" \
-d '{"name": "my-fork"}'

7. Use it

# Mine blocks
curl -X POST http://localhost:8080/v1/shadowforks/{id}/mine \
-H "X-API-Key: $API_KEY" \
-H "Content-Type: application/json" \
-d '{"count": 1, "address": "nUCAGGgZEPN1QyknmQe1oAku817bQAFKFt"}'

# Proxy an RPC (default method list; see README "RPC Proxy")
curl -X POST http://localhost:8080/v1/shadowforks/{id}/rpc \
-H "X-API-Key: $API_KEY" \
-H "Content-Type: application/json" \
-d '{"method": "getblockchaininfo"}'

# Step blocks from source chain
curl -X POST http://localhost:8080/v1/shadowforks/{id}/step \
-H "X-API-Key: $API_KEY" \
-H "Content-Type: application/json" \
-d '{"count": 5}'

The key limitation is that you need at least some testnet data synced (even a few hundred blocks) since regtest can't be used as the source chain.
