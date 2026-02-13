
from nautilus_trader.core import nautilus_pyo3

print("OKXWebSocketClient methods:")
print([x for x in dir(nautilus_pyo3.OKXWebSocketClient) if not x.startswith("_")])
