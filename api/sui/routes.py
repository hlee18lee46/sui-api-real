# api/sui/routes.py
from __future__ import annotations

import os
import json
import time
from typing import Any, Dict, List, Optional

import requests
from flask import Blueprint, jsonify, request
from flask_cors import CORS
from dotenv import load_dotenv

load_dotenv()

SUI_RPC_URL = os.getenv("SUI_RPC_URL", "https://fullnode.testnet.sui.io:443")
VALKEY_URL  = os.getenv("VALKEY_URL")
CACHE_TTL   = int(os.getenv("CACHE_TTL", "120"))

# Optional Valkey/Redis cache with safe auto-disable
_cache = None
try:
    import redis  # Valkey-compatible
    if VALKEY_URL:
        _tmp = redis.Redis.from_url(VALKEY_URL, decode_responses=True)
        try:
            _tmp.ping()
            _cache = _tmp
        except Exception:
            _cache = None
except Exception:
    _cache = None

sui_bp = Blueprint("sui", __name__)
CORS(sui_bp)  # keep CORS for these endpoints

class RPCError(Exception):
    pass

def rpc_call(method: str, params: Optional[List[Any]] = None) -> Any:
    payload = {"jsonrpc": "2.0", "id": int(time.time() * 1000), "method": method, "params": params or []}
    r = requests.post(SUI_RPC_URL, json=payload, timeout=30)
    r.raise_for_status()
    data = r.json()
    if "error" in data:
        raise RPCError(data["error"])
    return data.get("result")

def cache_get(key: str) -> Optional[Any]:
    global _cache
    if not _cache:
        return None
    try:
        val = _cache.get(key)
    except Exception:
        _cache = None
        return None
    if not val:
        return None
    try:
        return json.loads(val)
    except Exception:
        return None

def cache_set(key: str, value: Any, ttl: int = CACHE_TTL):
    global _cache
    if not _cache:
        return
    try:
        _cache.setex(key, ttl, json.dumps(value))
    except Exception:
        _cache = None

def extract_published_package_ids(tx_block: Dict[str, Any]) -> List[str]:
    out: List[str] = []
    eff = tx_block.get("effects") or {}
    for p in eff.get("published", []):
        pid = p.get("packageId") or p.get("objectId")
        if isinstance(pid, str):
            out.append(pid)
    for oc in (tx_block.get("objectChanges") or []):
        if oc.get("type", "").lower() == "published":
            pid = oc.get("packageId") or oc.get("objectId")
            if isinstance(pid, str):
                out.append(pid)
        if oc.get("objectType") == "0x2::package::Package":
            oid = oc.get("objectId")
            if isinstance(oid, str):
                out.append(oid)
    for ev in (tx_block.get("events") or []):
        fields = ev.get("parsedJson") or {}
        for k in ("packageId", "package_id", "packageID"):
            if isinstance(fields.get(k), str):
                out.append(fields[k])
    # dedupe preserving order
    seen, uniq = set(), []
    for x in out:
        if x not in seen:
            seen.add(x)
            uniq.append(x)
    return uniq

# ------------------- Routes -------------------

@sui_bp.get("/health")
def health():
    return jsonify({"ok": True, "rpc": SUI_RPC_URL, "cache": bool(_cache)})

@sui_bp.get("/packages/since/<int:start>")
def packages_since(start: int):
    count = min(int(request.args.get("count", 50)), 500)

    # Resolve latest when start == -1
    if start < 0:
        latest = rpc_call("suix_getLatestCheckpointSequenceNumber", [])
        try:
            start = int(latest)
        except Exception:
            return jsonify({"error": "failed to resolve latest checkpoint"}), 502

    pkgs, items = [], []
    seq = start
    scanned = 0

    while scanned < count and seq >= 0:
        cp = rpc_call("sui_getCheckpoint", [seq])
        digests = cp.get("transactions") or cp.get("transactionDigests") or []
        txblocks = []
        if digests:
            # batch first
            try:
                txblocks = rpc_call("suix_getTransactionBlocks", [digests, {
                    "showEffects": True, "showObjectChanges": True, "showEvents": True
                }]) or []
            except Exception:
                # fallback per tx
                for d in digests:
                    try:
                        txblocks.append(rpc_call("sui_getTransactionBlock", [d, {
                            "showEffects": True, "showObjectChanges": True, "showEvents": True
                        }]))
                    except Exception:
                        pass

            for b in txblocks:
                for pid in extract_published_package_ids(b or {}):
                    pkgs.append(pid)
                    items.append({
                        "checkpoint": seq,
                        "digest": (b or {}).get("digest"),
                        "timestampMs": (b or {}).get("timestampMs"),
                        "packageId": pid,
                    })

        seq -= 1
        scanned += 1

    seen, uniq = set(), []
    for p in pkgs:
        if p not in seen:
            seen.add(p)
            uniq.append(p)

    return jsonify({
        "start": start, "scanned": scanned, "packages": uniq,
        "items": items, "nextStart": seq
    })

@sui_bp.get("/packages/recent")
def recent_packages():
    limit  = min(int(request.args.get("limit", 50)), 200)
    cursor = request.args.get("cursor")

    cache_key = f"recent:{limit}:{cursor or 'none'}"
    if cached := cache_get(cache_key):
        return jsonify(cached)

    options = {"showInput": False, "showEffects": True, "showEvents": True, "showObjectChanges": True}

    def q(params):
        try:
            return rpc_call("suix_queryTransactionBlocks", params)
        except Exception:
            return None

    # try TransactionKindIn filter first
    result = q([{"filter": {"TransactionKindIn": ["Publish"]}, "options": options}, cursor or None, limit, True]) \
          or q([{"filter": {"TransactionKindIn": ["Publish"]}}, cursor or None, limit, True, options]) \
          or q([{"options": options}, cursor or None, limit, True]) \
          or q([{}, cursor or None, limit, True, options])

    if not result:
        return jsonify({"packages": [], "items": [], "nextCursor": None})

    blocks = result.get("data", []) or []
    pkgs, enriched = [], []
    for b in blocks:
        for pid in extract_published_package_ids(b):
            pkgs.append(pid)
            enriched.append({"digest": b.get("digest"), "timestampMs": b.get("timestampMs"), "packageId": pid})

    resp = {"packages": list(dict.fromkeys(pkgs)), "items": enriched, "nextCursor": result.get("nextCursor")}
    cache_set(cache_key, resp)
    return jsonify(resp)

@sui_bp.get("/packages/<package_id>/modules")
def get_modules(package_id: str):
    cache_key = f"mods:{package_id}"
    if cached := cache_get(cache_key):
        return jsonify(cached)
    try:
        result = rpc_call("sui_getNormalizedMoveModulesByPackage", [package_id])
    except RPCError as e:
        return jsonify({"error": str(e)}), 502
    cache_set(cache_key, result)
    return jsonify(result)

@sui_bp.get("/packages/<package_id>/module/<module_name>")
def get_module(package_id: str, module_name: str):
    cache_key = f"mod:{package_id}:{module_name}"
    if cached := cache_get(cache_key):
        return jsonify(cached)
    result = rpc_call("sui_getNormalizedMoveModule", [package_id, module_name])
    cache_set(cache_key, result)
    return jsonify(result)

@sui_bp.get("/objects/<object_id>")
def get_object(object_id: str):
    options = {"showType": True, "showOwner": True, "showContent": True, "showDisplay": False}
    result = rpc_call("sui_getObject", [object_id, options])
    return jsonify(result)

@sui_bp.post("/rpc")
def generic_rpc():
    body = request.get_json(force=True) or {}
    method = body.get("method")
    params = body.get("params", [])
    if not method:
        return jsonify({"error": "Missing method"}), 400
    try:
        return jsonify({"result": rpc_call(method, params)})
    except Exception as e:
        return jsonify({"error": str(e)}), 502
