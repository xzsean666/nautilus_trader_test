
import asyncio
import json
import os
import signal
from datetime import datetime
from typing import Any

from nautilus_trader.core import nautilus_pyo3
from nautilus_trader.model.data import (
    Bar, QuoteTick, TradeTick, OrderBookDelta, OrderBookDeltas, 
    FundingRateUpdate, MarkPriceUpdate, IndexPriceUpdate, capsule_to_data
)

# Configuration
OUTPUT_DIR = "data/okex_wss_jsonl"
SYMBOLS = ["BTC-USDT-SWAP", "ETH-USDT-SWAP"]

# Global files handles
FILES = {}

def get_file_handle(data_type: str, symbol: str):
    key = (data_type, symbol)
    if key not in FILES:
        filename = f"{data_type}_{symbol}.jsonl"
        filepath = os.path.join(OUTPUT_DIR, filename)
        f = open(filepath, "a", encoding="utf-8")
        FILES[key] = f
    return FILES[key]

def encode_data(obj):
    if hasattr(obj, "to_dict"):
        try:
            return obj.to_dict(False) # Try with False for use_enum_values=False equivalent if needed, or just to_dict() if static wrapper fixed
        except:
             try:
                 # If static method wrapper (e.g. wrapper.to_dict(obj))
                 return type(obj).to_dict(obj)
             except:
                 return str(obj)
    elif isinstance(obj, datetime):
        return obj.isoformat()
    return str(obj)

def handle_message(msg: Any):
    try:
        data = None
        if nautilus_pyo3.is_pycapsule(msg):
            data = capsule_to_data(msg)
        elif isinstance(msg, nautilus_pyo3.FundingRateUpdate):
             data = FundingRateUpdate.from_pyo3(msg)
        elif isinstance(msg, nautilus_pyo3.IndexPriceUpdate):
             data = IndexPriceUpdate.from_pyo3(msg)
        else:
            # Could be instrument update or other raw types
            # print(f"Received raw msg: {type(msg)}")
            return

        if data:
            # Determine type and symbol
            data_type = type(data).__name__
            
            # Extract symbol/instrument_id
            symbol = "UNKNOWN"
            if hasattr(data, "instrument_id"):
                symbol = str(data.instrument_id).replace(".OKX", "")
            elif hasattr(data, "bar_type"): # Bar has bar_type which contains instrument_id
                symbol = str(data.bar_type).split("-")[0]
            
            # Write to file
            f = get_file_handle(data_type, symbol)
            
            # Serialization
            # We use a custom dumper logic or the static to_dict if available
            try:
                # Try the static method approach first as found in direct_okx_data.py
                json_line = json.dumps(type(data).to_dict(data), default=encode_data)
            except Exception:
                # Fallback
                json_line = json.dumps({"raw": str(data), "ts": datetime.utcnow().isoformat()}, default=str)
            
            f.write(json_line + "\n")
            f.flush()
            
            # Print periodic status (optional, maybe too noisy)
            # print(f"Logged {data_type} for {symbol}")

    except Exception as e:
        print(f"Error handling message: {e}")

async def main():
    if not os.path.exists(OUTPUT_DIR):
        os.makedirs(OUTPUT_DIR)
        
    print(f"Starting OKX WSS Recorder to {OUTPUT_DIR}...")
    print(f"Target Symbols: {SYMBOLS}")

    # 1. Initialize Clients
    # Public Client (Themes, Trades, Books, Prices)
    # Using public WS URL
    ws_url_public = nautilus_pyo3.get_okx_ws_url_public(False) # is_demo=False
    client_public = nautilus_pyo3.OKXWebSocketClient(
        url=ws_url_public,
        api_key=None,
        api_secret=None,
        api_passphrase=None,
        heartbeat=20,
    )

    # Business Client (Bars usually here, need to check if auth required for public bars)
    # According to `data.py`, business client is used for bars and requires auth?
    # Let's try to fetch bars from public client first or standard business url without auth (if allowed)
    # If not, we will skip bars in this "no-auth" demo or use dummy keys if OKX allows connection (unlikely for strict auth channels).
    # Update: OKX candle channel "candle1m" is public. It should be on public channel?
    # Nautilus implementation separates them. Let's see if we can use public client for bars.
    # The `data.py` uses `_ws_business_client` for bars.
    
    # Let's simple start with public client and see what we can get.
    
    # 2. Connect
    # We need to provide instruments list to the connect method? 
    # data.py: await self._ws_client.connect(instruments=instruments, callback=self._handle_msg)
    # We need to fetch instruments first to pass them.
    
    http_client = nautilus_pyo3.OKXHttpClient(
        api_key="dummy", api_secret="dummy", api_passphrase="dummy",
        is_demo=False
    )
    instruments = await http_client.request_instruments(nautilus_pyo3.OKXInstrumentType.SWAP, None)
    
    # Filter only our symbols to pass to connect (optimisation? or required?)
    # The `connect` method takes a list of instruments to cache/configure precision etc.
    target_instruments = []
    for inst in instruments:
        if str(inst.id).replace(".OKX", "") in SYMBOLS:
            target_instruments.append(inst)
            
    if not target_instruments:
        print("Error: Target symbols not found.")
        return

    print("Connecting Public WebSocket...")
    await client_public.connect(
        instruments=target_instruments,
        callback=handle_message
    )
    await client_public.wait_until_active(10.0)
    print("Public WebSocket Connected.")

    # 3. Subscribe
    for inst in target_instruments:
        inst_id = inst.id # PyO3 InstrumentId
        
        print(f"Subscribing for {inst_id}...")
        # Trades
        await client_public.subscribe_trades(inst_id, aggregated=False)
        # Quotes (Ticks)
        await client_public.subscribe_quotes(inst_id)
        # OrderBook (L2, Depth 5 snapshot style or Delta?)
        # Let's subscribe to full depth deltas (400)
        await client_public.subscribe_book_with_depth(inst_id, 400)
        # Mark Price
        await client_public.subscribe_mark_prices(inst_id)
        # Index Price
        await client_public.subscribe_index_prices(inst_id)
        # Funding Rates (for SWAP)
        await client_public.subscribe_funding_rates(inst_id)
        
        # Bars (1 Minute) - OKEx public channel
        bar_type_str = f"{inst_id}-1-MINUTE-LAST-EXTERNAL"
        bar_type = nautilus_pyo3.BarType.from_str(bar_type_str)
        try:
            print(f"Subscribing Bars: {bar_type_str}")
            await client_public.subscribe_bars(bar_type)
        except Exception as e:
            print(f"Failed to subscribe bars on public client: {e}")

        # Structure of subscribing bars might require Business Client if Nautilus logic enforces it.
        # But let's try calling subscribe if available on public client wrapper?
        # Check dir(client_public)
    
    print("Subscriptions sent. Listening for data... (Press Ctrl+C to stop)")
    
    # Keep alive
    stop_signal = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, lambda: stop_signal.set())
        
    await stop_signal.wait()
    
    print("Stopping...")
    await client_public.close()
    for f in FILES.values():
        f.close()

if __name__ == "__main__":
    asyncio.run(main())
