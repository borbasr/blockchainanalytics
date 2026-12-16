"""Minimal Bitcoin Core JSON-RPC client (localhost, cookie auth). NETWORK: 127.0.0.1 only.

Read-only calls used by Node1: getblockchaininfo, getblockcount, getblockhash, getblock
(verbosity 0 = raw bytes, 2 = decoded JSON for cross-checks). Numbers are parsed as Decimal.
"""
from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

DEFAULT_URL = "http://127.0.0.1:8332/"
DEFAULT_COOKIE = "/var/lib/bitcoind/.cookie"
READ_ONLY = frozenset({"getblockchaininfo", "getblockcount", "getblockhash", "getblock",
                       "getchaintxstats", "gettxoutsetinfo", "getindexinfo",
                       "getblockheader", "getnetworkinfo"})


class RpcError(RuntimeError):
    pass


class BitcoinRpc:
    def __init__(self, client=None, *, url: str = DEFAULT_URL, cookie: str = DEFAULT_COOKIE,
                 timeout: float = 120.0):
        import httpx

        if not url.startswith(("http://127.0.0.1:", "http://localhost:")):
            raise ValueError("Node1 talks to Bitcoin Core on localhost only")
        user, _, password = Path(cookie).read_text(encoding="utf-8").strip().partition(":")
        self.url = url
        self.client = client or httpx.Client(timeout=timeout)
        self.auth = (user, password)
        self._id = 0

    def call(self, method: str, *params):
        if method not in READ_ONLY:
            raise RpcError(f"{method} is not on the read-only allow list")
        self._id += 1
        r = self.client.post(self.url, auth=self.auth, json={
            "jsonrpc": "1.0", "id": self._id, "method": method, "params": list(params)})
        body = json.loads(r.text, parse_float=Decimal) if r.text else {}
        if r.status_code != 200 or body.get("error"):
            raise RpcError(f"{method}: HTTP {r.status_code} {body.get('error') or r.text[:200]}")
        return body["result"]

    def block_hash(self, height: int) -> str:
        return self.call("getblockhash", height)

    def raw_block(self, block_hash: str) -> bytes:
        return bytes.fromhex(self.call("getblock", block_hash, 0))

    def decoded_block(self, block_hash: str) -> dict:
        return self.call("getblock", block_hash, 2)
