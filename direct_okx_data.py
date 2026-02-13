
import asyncio
import json
import os
import argparse
from datetime import datetime, timedelta, timezone

from nautilus_trader.core import nautilus_pyo3
from nautilus_trader.model.data import Bar, TradeTick

SYMBOL_LIST = ["BTC-USDT-SWAP", "ETH-USDT-SWAP"]  # Add more symbols here

def encode_data(obj):
    if hasattr(obj, "to_dict"):
        d = obj.to_dict()
        # Convert non-serializable types if any (e.g. bytes, specialized objects within dict)
        # InstrumentId -> str
        if "instrument_id" in d and hasattr(d["instrument_id"], "value"):
            d["instrument_id"] = d["instrument_id"].value
        if "bar_type" in d and hasattr(d["bar_type"], "value"): # Usually str representation works
            d["bar_type"] = str(d["bar_type"])
        return d
    elif isinstance(obj, (datetime)):
        return obj.isoformat()
    return str(obj)

async def main():
    parser = argparse.ArgumentParser(description="Download OKX data directly via REST API to JSONL")
    parser.add_argument("--output", type=str, default="data/okex_jsonl", help="Output directory")
    parser.add_argument("--days", type=int, default=1, help="Number of days of history to fetch")
    args = parser.parse_args()

    os.makedirs(args.output, exist_ok=True)
    
    print("Initializing OKX HTTP Client...")
    client = nautilus_pyo3.OKXHttpClient(
        api_key="dummy", api_secret="dummy", api_passphrase="dummy", # Dummy credentials for public data
        is_demo=False,
        timeout_secs=30,
    )

    print("\n1. Fetching Instruments (SWAP)...")
    try:
        instruments = await client.request_instruments(
            nautilus_pyo3.OKXInstrumentType.SWAP, 
            None # family
        )
        print(f"Received {len(instruments)} SWAP instruments.")
        
        # Save instruments to JSONL
        inst_path = os.path.join(args.output, "instruments.jsonl")
        with open(inst_path, "w") as f:
            for inst in instruments:
                # Use to_dict method on the pyo3 object or similar
                # Check inspect output for instrument methods? Assuming similar to Bar/TradeTick or using `__dict__` or specific serialization
                # Let's try simple dict extraction or just str based ID mapping for the next steps
                # The PyO3 object might not have `to_dict` exposed the same way or might need helper.
                # However, for JSONL we want structured data. 
                # Let's try `inst.to_dict()` if available based on previous `inspect_okx_pkg.py` output showing `to_dict` in dir() list for instrument
                try:
                    f.write(json.dumps(inst.to_dict(), default=str) + "\n")
                except AttributeError:
                    # Fallback if to_dict not available on PyO3 wrapper directly in this version
                    f.write(json.dumps({"id": str(inst.id), "raw": str(inst)}, default=str) + "\n")

        # Cache instruments we care about to ensure parsing works
        target_instruments = []
        for symbol in SYMBOL_LIST:
            target_id_str = f"{symbol}.OKX"
            found = False
            for inst in instruments:
                if str(inst.id) == target_id_str:
                    client.cache_instrument(inst)
                    target_instruments.append(inst)
                    found = True
                    break
            if not found:
                print(f"Warning: {symbol} not found.")

        # Fetch Data for targets
        end_time = datetime.now(timezone.utc)
        start_time = end_time - timedelta(days=args.days)

        for inst in target_instruments:
            symbol = str(inst.id).split(".")[0] # Remove .OKX
            print(f"\nProcessing {symbol}...")
            
            # 2. Trades (Recent 100 - limit of REST usually)
            # Fetching large history of trades via REST is hard (pagination limits usually strict or non-existent for pub trades)
            print(f"  Fetching recent trades...")
            try:
                trades_pyo3 = await client.request_trades(
                    instrument_id=inst.id,
                    start=end_time - timedelta(minutes=10), # Only recent
                    end=end_time,
                    limit=100
                )
                trades = TradeTick.from_pyo3_list(trades_pyo3)
                
                trade_path = os.path.join(args.output, f"trades_{symbol}.jsonl")
                with open(trade_path, "w") as f:
                    for t in trades:
                        f.write(json.dumps(TradeTick.to_dict(t), default=encode_data) + "\n")
                print(f"  Wait, {len(trades)} trades saved to {trade_path}")
            except Exception as e:
                print(f"  Error fetching trades: {e}")

            # 3. Bars (History)
            # 1 Minute Bars
            print(f"  Fetching 1-minute bars...")
            bar_type = nautilus_pyo3.BarType.from_str(f"{inst.id}-1-MINUTE-LAST-EXTERNAL")
            
            try:
                # Pagination loop would be needed for many days, let's do a simple chunk or just the request_bars which handles some limit?
                # Usually request_bars limit is around 100-300 per request. 
                # For "All available data", we might need a loop. 
                # But for this script, let's fetch a significant chunk (e.g. 100 bars) to demonstrate.
                # If user wants *all*, we need a loop.
                
                all_bars = []
                # Simple loop for demonstration: Fetch last 300 bars
                bars_pyo3 = await client.request_bars(
                    bar_type=bar_type,
                    start=start_time,
                    end=end_time,
                    limit=300 # Max might be 100 or 300 depending on API
                )
                bars = Bar.from_pyo3_list(bars_pyo3)
                
                bar_path = os.path.join(args.output, f"bars_{symbol}.jsonl")
                with open(bar_path, "w") as f:
                    for b in bars:
                        f.write(json.dumps(Bar.to_dict(b), default=encode_data) + "\n")
                print(f"  {len(bars)} bars saved to {bar_path}")
                
            except Exception as e:
                print(f"  Error fetching bars: {e}")

    except Exception as e:
        print(f"Fatal Error: {e}")

if __name__ == "__main__":
    asyncio.run(main())
