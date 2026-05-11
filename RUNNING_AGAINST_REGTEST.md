Here are the instructions. Note one important limitation: shadow fork mode only supports shadowforkchain=main or shadowforkchain=test — regtest is not supported as a source chain
(hardcoded in chainparams.cpp). So the closest local setup is a testnet node.

Running the Orchestrator Locally

1. Start a source testnet node (Docker)

docker run --name doge-testnet \
-p 44555:18332 \
-d blocknetdx/dogecoin:latest \
dogecoind -testnet -server -txindex=0 \
-rpcuser=doge -rpcpassword=doge_pass \
-rpcport=18332 -rpcallowip=0.0.0.0/0 -rpcbind=0.0.0.0

Wait for it to be ready:
until docker exec doge-testnet dogecoin-cli \
-testnet -rpcuser=doge -rpcpassword=doge_pass \
-rpcport=18332 getblockchaininfo > /dev/null 2>&1; do sleep 1; done

To use existing data, mount it: -v /path/to/Dogecoin-data:/opt/blockchain/data

2. Build the orchestrator

cd dogecoin-shadow-orchestrator
cargo build --release

3. Build dogecoind from the feat/shadow branch

cd dogecoin   # must be on feat/shadow branch
./autogen.sh
./configure --disable-wallet --without-gui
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
export TESTNET_RPC_PASS=doge_pass
export LISTEN_ADDR=127.0.0.1:8080

./target/release/shadow-orchestrator

6. Create a shadow fork

curl -X POST http://localhost:8080/v1/shadowforks \
-H "Content-Type: application/json" \
-d '{"name": "my-fork"}'

7. Use it

# Mine blocks
curl -X POST http://localhost:8080/v1/shadowforks/{id}/mine \
-H "Content-Type: application/json" \
-d '{"count": 1, "address": "nUCAGGgZEPN1QyknmQe1oAku817bQAFKFt"}'

# Proxy any RPC
curl -X POST http://localhost:8080/v1/shadowforks/{id}/rpc \
-H "Content-Type: application/json" \
-d '{"method": "getblockchaininfo"}'

# Step blocks from source chain
curl -X POST http://localhost:8080/v1/shadowforks/{id}/step \
-H "Content-Type: application/json" \
-d '{"count": 5}'

The key limitation is that you need at least some testnet data synced (even a few hundred blocks) since regtest can't be used as the source chain.
