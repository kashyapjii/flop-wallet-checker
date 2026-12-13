# flop-wallet-checker
Read-only FLOP testnet wallet checker: balance, stuck FLOP, vouchers, earned today

Faucet claimed today: a scheduled GitHub Action (every ~30 min) indexes every payout from the official faucet signer (via FlopScan, rolling 26h) into sharded JSON served with the page. Works for any wallet. Read-only; nothing here signs or sends.
