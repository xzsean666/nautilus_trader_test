
Strategy based (Live/Backtest Streaming):
- `strategies/universal_recorder.py`: Logs all data types to CSVs via Engine.

Direct Function Calls (REST/Historical):
- `direct_okx_data.py`: Fetches Instruments, Trades, and Bars directly via REST.

WebSocket Push (Real-time Stream):
- `wss_okx_recorder.py`: Connects to OKEx Public WebSocket and streams data (Trades, Quotes, OrderBook Deltas, Funding Rates, Mark Prices) to JSONL files.
- Usage: `uv run python wss_okx_recorder.py`
- Output: `data/okex_wss_jsonl/`
