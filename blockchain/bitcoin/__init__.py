"""Bitcoin block / transaction parsing (PHASE 1a, docs/blockchain/PHASE0_AUDIT.md).

Pure Python, no network, no database: bytes in, immutable records out. Amounts are integer
satoshis; hashes are shown in the usual RPC byte order (reversed).
"""
