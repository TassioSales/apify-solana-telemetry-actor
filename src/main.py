import asyncio
import logging
import statistics
import time
from datetime import datetime, timezone
from typing import Any

import httpx

try:
    from apify import Actor
except ImportError:  # pragma: no cover
    Actor = None

DEFAULT_ENDPOINTS = [
    ("Solana Official Mainnet", "https://api.mainnet-beta.solana.com"),
    ("Solana Official Devnet", "https://api.devnet.solana.com"),
    ("PublicNode Solana Mainnet", "https://solana-rpc.publicnode.com"),
]


async def rpc_call(client: httpx.AsyncClient, url: str, method: str, params: list[Any] | None = None) -> tuple[bool, float, Any]:
    payload = {"jsonrpc": "2.0", "id": 1, "method": method, "params": params or []}
    t0 = time.perf_counter()
    try:
        resp = await client.post(url, json=payload)
        latency = round((time.perf_counter() - t0) * 1000, 1)
        if resp.status_code != 200:
            return False, latency, f"HTTP {resp.status_code}"
        data = resp.json()
        if "error" in data:
            return False, latency, str(data["error"])[:120]
        return True, latency, data.get("result")
    except Exception as exc:
        latency = round((time.perf_counter() - t0) * 1000, 1)
        return False, latency, str(exc)[:120]


async def collect_solana_telemetry(
    custom_rpc_urls: list[str] | None = None,
    performance_samples: int = 10,
    include_supply: bool = True,
) -> list[dict[str, Any]]:
    now_iso = datetime.now(timezone.utc).isoformat()
    endpoints = list(DEFAULT_ENDPOINTS)
    for idx, url in enumerate(custom_rpc_urls or [], start=1):
        if url.strip().startswith("http"):
            endpoints.append((f"Custom RPC #{idx}", url.strip()))

    records: list[dict[str, Any]] = []
    mainnet_url = "https://api.mainnet-beta.solana.com"

    async with httpx.AsyncClient(timeout=12.0, headers={"Content-Type": "application/json"}) as client:
        # 1. Benchmark each RPC endpoint
        for name, url in endpoints:
            ok_h, lat_h, res_h = await rpc_call(client, url, "getHealth")
            ok_s, lat_s, res_s = await rpc_call(client, url, "getSlot")
            records.append(
                {
                    "record_type": "rpc_benchmark",
                    "endpoint_name": name,
                    "endpoint_url": url,
                    "status": "HEALTHY" if (ok_h and res_h == "ok") else f"DEGRADED ({res_h})",
                    "latency_ms": lat_h,
                    "slot_latency_ms": lat_s,
                    "current_slot": res_s if ok_s and isinstance(res_s, int) else None,
                    "avg_tps": None,
                    "peak_tps": None,
                    "congestion_level": "LOW" if lat_h < 400 else ("MEDIUM" if lat_h < 1000 else "HIGH"),
                    "timestamp_utc": now_iso,
                }
            )

        # 2. Fetch Mainnet Performance Samples (TPS + Congestion Scoring)
        ok_p, lat_p, samples = await rpc_call(client, mainnet_url, "getRecentPerformanceSamples", [performance_samples])
        tps_values: list[float] = []
        if ok_p and isinstance(samples, list):
            for s in samples:
                secs = s.get("samplePeriodSecs") or 60
                txs = s.get("numTransactions") or 0
                tps = round(txs / secs, 1)
                tps_values.append(tps)
                records.append(
                    {
                        "record_type": "tps_sample",
                        "endpoint_name": "Solana Mainnet",
                        "status": "OK",
                        "latency_ms": lat_p,
                        "current_slot": s.get("slot"),
                        "avg_tps": tps,
                        "peak_tps": tps,
                        "num_transactions": txs,
                        "num_slots": s.get("numSlots"),
                        "sample_period_secs": secs,
                        "congestion_level": "LOW" if tps > 2000 else ("MEDIUM" if tps > 1000 else "ELEVATED"),
                        "timestamp_utc": now_iso,
                    }
                )

        # 3. Network Summary (Epoch + Optional Supply)
        ok_e, lat_e, epoch = await rpc_call(client, mainnet_url, "getEpochInfo")
        supply_summary: dict[str, Any] = {}
        if include_supply:
            ok_sup, _, sup = await rpc_call(client, mainnet_url, "getSupply", [{"excludeNonCirculatingAccountsList": True}])
            if ok_sup and isinstance(sup, dict):
                val = sup.get("value") or {}
                supply_summary = {
                    "total_sol": round((val.get("total") or 0) / 1e9, 2),
                    "circulating_sol": round((val.get("circulating") or 0) / 1e9, 2),
                    "non_circulating_sol": round((val.get("nonCirculating") or 0) / 1e9, 2),
                }

        avg_tps = round(statistics.mean(tps_values), 1) if tps_values else None
        peak_tps = round(max(tps_values), 1) if tps_values else None
        epoch_dict = epoch if (ok_e and isinstance(epoch, dict)) else {}
        slot_idx = epoch_dict.get("slotIndex") or 0
        slots_in_epoch = epoch_dict.get("slotsInEpoch") or 1
        summary = {
            "record_type": "network_summary",
            "endpoint_name": "Solana Mainnet Summary",
            "status": "HEALTHY" if avg_tps else "PARTIAL",
            "latency_ms": lat_e,
            "current_slot": epoch_dict.get("absoluteSlot"),
            "epoch": epoch_dict.get("epoch"),
            "epoch_progress_pct": round((slot_idx / slots_in_epoch) * 100, 2),
            "block_height": epoch_dict.get("blockHeight"),
            "avg_tps": avg_tps,
            "peak_tps": peak_tps,
            "congestion_level": "NORMAL" if (avg_tps or 0) >= 1800 else "ELEVATED",
            **supply_summary,
            "timestamp_utc": now_iso,
        }
        records.insert(0, summary)

    return records


async def main() -> None:
    if Actor is None:
        logging.basicConfig(level=logging.INFO)
        recs = await collect_solana_telemetry(performance_samples=5, include_supply=True)
        print(f"Dry-run fetched {len(recs)} Solana telemetry records.")
        print("Summary:", recs[0])
        return

    async with Actor:
        inp = await Actor.get_input() or {}
        Actor.log.info("Starting Solana Network Telemetry Monitor with input: %s", inp)
        recs = await collect_solana_telemetry(
            custom_rpc_urls=inp.get("customRpcUrls") or [],
            performance_samples=int(inp.get("performanceSamples", 10)),
            include_supply=bool(inp.get("includeSupply", True)),
        )
        await Actor.push_data(recs)
        Actor.log.info("Done! Pushed %d Solana telemetry records.", len(recs))
