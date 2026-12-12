# Tenrai Reference Pool

PPLNS and SOLO mining pool for Tenrai. Miners connect over `tenrai-mining-v1` or `tenrai-mining-v2`. The pool credits rewards from finalized cuts and settles payouts through `tenrai-wallet daemon`.

## Build

Install Rust using `rust-toolchain.toml` and a C toolchain for AWS-LC and SQLite.

```sh
cargo build --release --locked
```

## Run

Run a synced `tenraid` node and a wallet daemon for the pool wallet. Store the wallet's recovery words and keep its token file accessible only to the pool user. Use a direct or threshold receive address for mining rewards.

Copy `pool.example.json` to `pool.json`. Set the wallet token and data paths, public host, listeners and payout policy for the deployment. Start the pool with the resulting configuration.

```sh
tenrai-pool --config pool.json
```

Command-line options override JSON settings. Run `tenrai-pool --help` for the full option list. Mainnet is the default. Testnet requires an explicit `--chain-id`. Use HTTPS and `--node-identity` for a remote node.

| Listener | Mainnet | Testnet | Development |
| --- | --- | --- | --- |
| Node API, node mining, wallet daemon | 28701, 28702, 28703 | 28706, 28707, 28708 | 28711, 28712, 28713 |
| PPLNS V1, V1 TLS, V2 TLS, WebSocket | 28740–28743 | 28748–28751 | 28756–28759 |
| SOLO V1, V1 TLS, V2 TLS, WebSocket | 28744–28747 | 28752–28755 | 28760–28763 |
| Website and API | 28772 | 28775 | 28778 |

## Connect miners

```sh
tenrai-miner -a <address> --stratum stratum+tls://pool.example.org:28741 -w rig1 --pool
tenrai-miner -a <address> --stratum stratum2+tls://pool.example.org:28742 -w rig1 --pool
```

The second command requires a V2 listener enabled with `--pplns-listen-v2-tls`. Both versions require TenQ algorithm `3` and specification revision `9`. Use `<address>` or `<address>.<worker>` for the login.

Use a certificate trusted by miners. For the pool's generated self-signed certificate, give miners `stratum.crt` with `--tls-ca`.

The V2 TLS listeners offer [standby jobs](https://github.com/Tenrai-Technologies-Official/tenrai/blob/main/protocol/tenrai-mining-v2.md#standby-jobs)
to compatible miners. The pool sends those jobs ahead of a block find and
acknowledges each block solution individually, including in a batch. Older V2
miners continue to receive ordinary jobs.

## Share difficulty

VarDiff aims for one share every 20 seconds per connection on PPLNS and SOLO.
Set `share-interval`, `start-difficulty`, `min-difficulty` and optionally
`max-difficulty` in the pool config. A miner can append `sd=131072` to its
password to start VarDiff at that value, or `d=131072` to request fixed
difficulty. Both use the server's bounds. A fixed difficulty that sends
too many shares falls back to VarDiff.

The default cap is the network difficulty divided by `shares-per-block`
(16 by default). Set `shares-per-block` to 1 to cap shares at the block
difficulty. Enable `allow-share-difficulty-above-network` to remove that
network cap. Use this mode with miners that submit hits meeting either
target. The current Tenrai native miner supports this over V1 and V2.
Block-only hits are relayed normally, use the block difficulty for
accounting, and are excluded from VarDiff's share count. Block submissions
still need durable database writes. With fewer, heavier accounting events,
each PPLNS window can include fewer miners.

## Rewards and payouts

PPLNS credits shares within the configured work window and lookback. SOLO credits the finder. Both deduct the configured pool fee and credit rewards after finalization. Set `fee-recipient` entries only when distributing a share of those fees.

Payouts require a daemon that reports `durable_request_ids: true`. The pool records each payout and its daemon binding before sending. For an unresolved payment, preserve its original request, daemon archive and fee settings. Recover through the matching daemon journal so the same request ID and signed transaction can be reconciled.

Stop the pool and wallet daemon before copying or restoring their state. Keep the pool database with the matching wallet vault, `.pending.json`, `.pending/`, `.requests.json` and `.requests.json.sqlite3` files. Include any SQLite journal files and preserve owner-only access.

Schema 7 groups new share receipts by cut. The pool migrates schemas 4–6 in one
transaction. With the pool stopped, `--db <file> --downgrade-database` takes
one step back. The downgrade from 7 to 6 moves and verifies the new receipts
before switching schemas. The next step, from 6 to 5, restores hex block bodies.

For busy pools, `--commit-bundle-ms` batches SQLite writes within a configurable
window. The default `0` keeps the standard commit timing. `--commit-bundle-file`
can override the window at runtime. Share acknowledgements still wait for commit.

## Website and metrics

Bind the website and WebSocket listeners to loopback behind a TLS reverse proxy. Set `X-Real-IP` from the client connection, configure `--ws-origin` for browser miners and keep `/metrics` private. See the [nginx example](deploy/nginx/pool.tenrai-technologies.org.conf).

The website shows pool statistics, blocks, miner balances and payouts. The native API is under `/api/v1/` and the Miningcore-compatible pool list is at `/api/pools`.

Worker health shows the stale percentage of recorded share totals.
The private `tenrai_pool_stale_share_reasons_total` metric breaks down new
stale shares by job state.

## Checks

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
cargo test --locked --workspace
```

## License

Apache-2.0.
