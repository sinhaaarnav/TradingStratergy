import requests
import pandas as pd
import time

# Config (add your API key if needed for auth; not always required for candles)
base_url = 'https://api.india.delta.exchange'  # or global
symbol = 'BTCUSD'  # Perpetual for BTC price
resolution = '5m'  # Options: 1m, 5m, 15m, 1h, 1d, etc.
start_unix = int(time.mktime(time.strptime('2025-01-01 00:00:00', '%Y-%m-%d %H:%M:%S')))  # Start date Unix
end_unix = int(time.time())  # Now

# Fetch function
def fetch_candles(start, end):
    url = f"{base_url}/v2/history/candles"
    params = {
        'symbol': symbol,
        'resolution': resolution,
        'start': start,
        'end': end
    }
    r = requests.get(url, params=params)
    if r.status_code == 200:
        data = r.json()['result']
        return pd.DataFrame(data, columns=['time', 'open', 'high', 'low', 'close', 'volume'])
    else:
        print(f"Error: {r.text}")
        return pd.DataFrame()

# Loop to fetch in chunks (Delta limit ~4000 candles)
all_data = pd.DataFrame()
current_start = start_unix
while current_start < end_unix:
    chunk_end = min(current_start + (3600 * 24 * 7), end_unix)  # 1 week chunks
    chunk = fetch_candles(current_start, chunk_end)
    all_data = pd.concat([all_data, chunk])
    current_start = chunk_end
    time.sleep(1)  # Rate limit pause

# Save to CSV
all_data['time'] = pd.to_datetime(all_data['time'], unit='s')  # Convert Unix to datetime
all_data.to_csv('btc_5min_historical.csv', index=False)
print("Data saved to btc_5min_historical.csv")