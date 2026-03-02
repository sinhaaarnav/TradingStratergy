import json
import time
import hmac
import hashlib
import threading
import websocket
import requests
import math
import pandas as pd  
from datetime import datetime, time as dt_time

# Renko class
class Renko:
    def __init__(self, brick_size=200):
        self.brick_size = brick_size
        self.bricks = []
        self.last_price = None

    def update(self, price):
        if self.last_price is None:
            self.last_price = math.floor(price / self.brick_size) * self.brick_size
            return []

        new_bricks = []
        while price >= self.last_price + self.brick_size:
            new_open = self.last_price
            self.last_price += self.brick_size
            new_bricks.append({'open': new_open, 'close': self.last_price, 'direction': 'up'})
        while price <= self.last_price - self.brick_size:
            new_open = self.last_price
            self.last_price -= self.brick_size
            new_bricks.append({'open': new_open, 'close': self.last_price, 'direction': 'down'})

        if new_bricks:
            self.bricks.extend(new_bricks)
        return new_bricks

# Keltner Channel (KC 15,3)
def calculate_kc(df, period_ema=15, period_atr=3, mult=3):
    if len(df) < max(period_ema, period_atr):
        return None, None
    ema = df['close'].ewm(span=period_ema, adjust=False).mean()
    tr = pd.concat([
        df['high'] - df['low'],
        abs(df['high'] - df['close'].shift()),
        abs(df['low'] - df['close'].shift())
    ], axis=1).max(axis=1)
    atr = tr.rolling(window=period_atr).mean()
    upper = ema + mult * atr
    lower = ema - mult * atr
    return upper.iloc[-1], lower.iloc[-1]


class DeltaRenkoPyramidBot:
    def __init__(self, config_path='config.json'):
        with open(config_path, 'r') as f:
            config = json.load(f)

        self.api_key = config['api_key']
        self.api_secret = config['api_secret']
        self.expiry_date = config['expiry_date']
        self.testnet = config.get('testnet', True)
        self.paper_mode = config.get('paper_mode', True)

        self.base_url = 'https://cdn-ind.testnet.deltaex.org' if self.testnet else 'https://api.india.delta.exchange'
        self.ws_url = 'wss://socket-ind.testnet.deltaex.org' if self.testnet else 'wss://socket.india.delta.exchange'

        self.brick_size = 200
        self.renko = Renko(self.brick_size)
        self.renko_5m = Renko(self.brick_size)

        self.current_price = None
        self.last_direction = None
        self.positions = []
        self.option_data = {}

        self.qty_per_trade = config.get('qty_per_trade', 1)
        self.max_strikes = config.get('max_strikes', 10)
        self.daily_loss_cap_pct = config.get('daily_loss_cap', -5.0)

        self.running = False
        self.kill_switch = False
        self.ws = None
        self.authenticated = False

        self.start_time = dt_time(13, 0)
        self.end_time = dt_time(16, 0)

        self.logs = []
        self.log(f"Bot initialized. Testnet: {self.testnet}, Paper: {self.paper_mode}")

    def log(self, msg, level='INFO'):
        ts = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
        entry = f"[{ts}] [{level}] {msg}"
        self.logs.append(entry)
        print(entry)
        with open('delta_bot.log', 'a') as f:
            f.write(entry + '\n')

    def generate_signature(self, method, path, timestamp_str):
        message = method + timestamp_str + path
        return hmac.new(self.api_secret.encode('utf-8'), message.encode('utf-8'), hashlib.sha256).hexdigest()

    def api_request(self, method, path, params=None, json_body=None):
        timestamp_str = str(int(time.time()))
        signature = self.generate_signature(method.upper(), path, timestamp_str)
        headers = {
            'api-key': self.api_key,
            'timestamp': timestamp_str,
            'signature': signature,
            'User-Agent': 'delta-renko-bot/1.0',
            'Content-Type': 'application/json' if json_body else None,
            'Accept': 'application/json'
        }
        url = self.base_url + path
        try:
            if method.upper() == 'GET':
                r = requests.get(url, headers=headers, params=params)
            elif method.upper() == 'POST':
                r = requests.post(url, headers=headers, json=json_body)
            elif method.upper() == 'DELETE':
                r = requests.delete(url, headers=headers, json=json_body)
            else:
                raise ValueError("Unsupported method")
            r.raise_for_status()
            return r.json()
        except Exception as e:
            self.log(f"API error {path}: {e}", 'ERROR')
            return None

    def get_closest_option(self, target_price, option_type='put'):
        params = {
            'contract_types': f'{option_type}_options',
            'underlying_asset_symbols': 'BTC',
            'expiry_date': self.expiry_date
        }
        data = self.api_request('GET', '/v2/tickers', params=params)
        if not data or 'result' not in data:
            self.log("No tickers returned", 'WARNING')
            return None, None
        tickers = data['result']
        if not tickers:
            self.log("Empty tickers", 'WARNING')
            return None, None
        closest = min(tickers, key=lambda x: abs(float(x.get('strike_price', 0)) - target_price))
        return closest.get('symbol'), float(closest.get('strike_price', 0))

    def place_order(self, symbol, side, size, order_type='market', limit_price=None):
        if self.paper_mode:
            self.log(f"PAPER MODE: Would place {side.upper()} {size} {symbol} ({order_type})")
            return {'success': True, 'average_fill_price': 'simulated'}

        body = {
            'product_symbol': symbol,
            'side': side.lower(),
            'order_type': order_type.upper(),
            'size': size
        }
        if limit_price:
            body['limit_price'] = limit_price
        body['client_order_id'] = str(int(time.time() * 1000))

        resp = self.api_request('POST', '/v2/orders', json_body=body)
        if resp and resp.get('success'):
            fill_price = resp.get('result', {}).get('average_fill_price', 'unknown')
            self.log(f"Order placed: {side.upper()} {size} {symbol} @ {fill_price}")
            return resp['result']
        else:
            self.log(f"Order failed: {resp}", 'ERROR')
            return None

    def exit_all(self, reason='manual'):
        self.log(f"EXIT ALL triggered: {reason}")
        for pos in list(self.positions):
            self.place_order(pos['symbol'], 'buy', pos['qty'], 'market')
        self.positions.clear()

    def get_mtm_and_balance(self):
        pos_data = self.api_request('GET', '/v2/positions/margined')
        if not pos_data or 'result' not in pos_data:
            return 0, 0
        mtm = sum(float(p.get('unrealised_pnl', 0)) for p in pos_data['result'])
        bal_data = self.api_request('GET', '/v2/wallet/balances')
        balance = float(bal_data['result'][0]['available_balance']) if bal_data and bal_data.get('result') else 0
        return mtm, balance

    def on_ws_open(self, ws):
        self.log("WS connected – sending authentication")
        
        timestamp_int = int(time.time())
        timestamp_str = str(timestamp_int)
        
        signature = self.generate_signature('GET', '/live', timestamp_str)
        
        auth_msg = {
            "type": "key-auth",
            "payload": {
                "api-key": self.api_key,
                "timestamp": timestamp_str,
                "signature": signature
            }
        }
        
        ws.send(json.dumps(auth_msg))
        self.log(f"Auth sent with timestamp {timestamp_str}")

    def on_ws_message(self, ws, message):
        try:
            data = json.loads(message)
            msg_type = data.get('type', 'unknown')

            if msg_type == 'key-auth':
                if data.get('success'):
                    self.authenticated = True
                    self.log("WS authenticated")
                    self.subscribe_ws()
                else:
                    self.log(f"WS auth failed: {data}", 'ERROR')
                    self.kill_switch = True

            elif msg_type == 'v2/ticker' and data.get('symbol') == 'BTCUSD':
                price = float(data.get('close', 0))
                if price > 0:
                    self.current_price = price
                    self.log(f"BTC price update: {price:.2f}")
                    new_bricks = self.renko.update(price)
                    self.renko_5m.update(price)
                    if new_bricks:
                        self.log(f"NEW RENKO BRICKS FORMED: {len(new_bricks)} bricks | direction = {new_bricks[0]['direction']} | latest price = {price:.2f}")
                        self.handle_new_bricks(new_bricks)

            elif msg_type == 'candlestick_5m':
                sym = data.get('symbol')
                if sym in self.option_data:
                    candle = data
                    row = {
                        'time': candle.get('time'),
                        'open': float(candle.get('open', 0)),
                        'high': float(candle.get('high', 0)),
                        'low': float(candle.get('low', 0)),
                        'close': float(candle.get('close', 0))
                    }
                    df = self.option_data[sym]
                    self.option_data[sym] = pd.concat([df, pd.DataFrame([row])], ignore_index=True)
                    self.check_kc_sl(sym)

            elif msg_type in ['positions', 'orders']:
                pass  # expand later if needed

        except Exception as e:
            self.log(f"WS msg error: {e}", 'ERROR')

    def on_ws_error(self, ws, error):
        self.log(f"WS error: {error}", 'ERROR')
        self.kill_switch = True

    def on_ws_close(self, ws, code, reason):
        self.log(f"WS closed: {code} - {reason}")

    def subscribe_ws(self):
        subs = [
            {"name": "v2/ticker", "symbols": ["BTCUSD"]},
            {"name": "positions", "symbols": ["all"]},
            {"name": "orders", "symbols": ["all"]}
        ]
        msg = {"type": "subscribe", "payload": {"channels": subs}}
        self.ws.send(json.dumps(msg))
        self.log("Subscribed to core channels")

    def subscribe_option_candles(self, symbol):
        msg = {
            "type": "subscribe",
            "payload": {"channels": [{"name": "candlestick_5m", "symbols": [symbol]}]}
        }
        self.ws.send(json.dumps(msg))
        self.option_data[symbol] = pd.DataFrame(columns=['time','open','high','low','close'])
        self.log(f"Subscribed 5m candles for option: {symbol}")

    def handle_new_bricks(self, new_bricks):
        if not new_bricks:
            return

        num_new = len(new_bricks)
        direction = new_bricks[0]['direction']
        high_move = num_new >= 3

        if self.last_direction and direction != self.last_direction:
            self.exit_all('trend_reversal')
            self.last_direction = direction
            return

        self.last_direction = direction

        if len(self.positions) >= self.max_strikes:
            self.log("Max strikes reached - no new entry")
            return

        target_price = new_bricks[0]['open']

        if high_move:
            self.log(f"High move ({num_new} bricks) - using 5m adjustment")
            if direction == 'down':
                target_price -= 2 * self.brick_size  # 2 lesser S.P. for yellow
            max_add = min(2, self.max_strikes - len(self.positions))
        else:
            max_add = 1

        option_type = 'put' if direction == 'up' else 'call'

        for _ in range(max_add):
            symbol, strike = self.get_closest_option(target_price, option_type)
            if not symbol:
                self.log("No matching option found", 'WARNING')
                continue

            order = self.place_order(symbol, 'sell', self.qty_per_trade)
            if order:
                if self.paper_mode:
                    entry_price = target_price
                    self.log(f"Simulated entry price used: {entry_price:.2f}")
                else:
                    entry_price = float(order.get('average_fill_price', target_price))
                pos = {
                    'symbol': symbol,
                    'strike': strike,
                    'type': option_type,
                    'qty': self.qty_per_trade,
                    'entry_price': entry_price,
                    'direction': direction,
                    'sl': None
                }
                self.positions.append(pos)
                self.subscribe_option_candles(symbol)
                target_price += self.brick_size if direction == 'up' else -self.brick_size

    def check_kc_sl(self, symbol):
        df = self.option_data.get(symbol)
        if df is None or len(df) < 15:
            return

        upper, lower = calculate_kc(df)
        if upper is None:
            return

        pos = next((p for p in self.positions if p['symbol'] == symbol), None)
        if not pos:
            return

        current = df['close'].iloc[-1]

        if current > upper:
            self.place_order(symbol, 'buy', pos['qty'], 'market')
            self.positions.remove(pos)
            self.log(f"KC SL hit → exited {symbol} (close {current:.2f} > upper {upper:.2f})")
        else:
            if pos['sl'] is None or upper < pos['sl']:
                pos['sl'] = upper
                self.log(f"TSL updated for {symbol} → {upper:.2f}")

    def check_risk_and_time(self):
        now = datetime.now().time()
        # Time window (points 2 & 3)
        # if now < self.start_time or now > self.end_time:
        #     self.exit_all('outside_time_window')
        #     self.running = False
        #     return

        # Maths exit (point 13)
        for pos in list(self.positions):
            sl = pos.get('sl', 0)
            if self.current_price < sl - 5:
                self.log(f"Maths exit: price {self.current_price:.2f} < SL -5 → limit order")
                self.place_order(pos['symbol'], 'buy', pos['qty'], 'limit', sl - 5)
                self.positions.remove(pos)
            elif self.current_price < sl - 10:
                self.log(f"Maths severe exit: price {self.current_price:.2f} < SL -10 → market")
                self.place_order(pos['symbol'], 'buy', pos['qty'], 'market')
                self.positions.remove(pos)

        # MTM loss cap
        mtm, bal = self.get_mtm_and_balance()
        if bal > 0:
            pct = (mtm / bal) * 100
            if pct < self.daily_loss_cap_pct:
                self.exit_all(f"Daily loss cap hit ({pct:.2f}%)")

    def run(self):
        self.running = True

        def ws_thread():
            self.ws = websocket.WebSocketApp(
                self.ws_url,
                on_open=self.on_ws_open,
                on_message=self.on_ws_message,
                on_error=self.on_ws_error,
                on_close=self.on_ws_close
            )
            self.ws.run_forever(ping_interval=30, ping_timeout=10)

        threading.Thread(target=ws_thread, daemon=True).start()

        self.log("Bot running... Press Ctrl+C to stop")

        try:
            while self.running and not self.kill_switch:
                time.sleep(5)
                self.check_risk_and_time()
        except KeyboardInterrupt:
            self.log("Keyboard interrupt - shutting down")
        finally:
            self.exit_all('shutdown')
            if self.ws:
                self.ws.close()
            self.log("Bot stopped")


# -------------------------------
# Entry Point
# -------------------------------
if __name__ == "__main__":
    bot = DeltaRenkoPyramidBot()
    bot.run() 