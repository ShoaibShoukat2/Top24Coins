import os
import time
import threading
from datetime import datetime
from typing import Dict, Optional, List
from binance.client import Client
from binance.exceptions import BinanceAPIException
import pandas as pd
import numpy as np
from flask import Flask, render_template, request, jsonify
from flask_socketio import SocketIO
import json
from dotenv import load_dotenv
import configparser
from concurrent.futures import ThreadPoolExecutor, as_completed
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
import queue

# Load environment variables
load_dotenv()

# Configuration
config_file = 'config.ini'

def load_config():
    """Load configuration from config.ini or environment variables"""
    config = configparser.ConfigParser()
    api_key = os.getenv('BINANCE_API_KEY', '')
    api_secret = os.getenv('BINANCE_API_SECRET', '')
    testnet = os.getenv('BINANCE_TESTNET', 'False').lower() == 'true'
    
    if os.path.exists(config_file):
        config.read(config_file)
        if 'BINANCE' in config:
            api_key = config['BINANCE'].get('api_key', api_key)
            api_secret = config['BINANCE'].get('api_secret', api_secret)
            testnet = config['BINANCE'].getboolean('testnet', testnet)
    
    return api_key, api_secret, testnet

def save_config(api_key, api_secret, testnet=False, rsi_buy=None, rsi_sell=None, take_profit_rsi=None):
    """Save configuration to config.ini"""
    try:
        config = configparser.ConfigParser()
        config['BINANCE'] = {
            'api_key': api_key,
            'api_secret': api_secret,
            'testnet': str(testnet)
        }
        existing_rsi = load_rsi_config()
        config['RSI'] = {
            'buy_rsi': str(rsi_buy if rsi_buy is not None else existing_rsi['buy_rsi']),
            'sell_rsi': str(rsi_sell if rsi_sell is not None else existing_rsi['sell_rsi']),
            'take_profit_rsi': str(take_profit_rsi if take_profit_rsi is not None else existing_rsi.get('take_profit_rsi', 100.0))
        }
        with open(config_file, 'w') as f:
            config.write(f)
        return True
    except Exception as e:
        print(f"❌ Error saving config: {e}")
        return False

def load_rsi_config():
    """Load RSI configuration"""
    config = configparser.ConfigParser()
    if os.path.exists(config_file):
        config.read(config_file)
        if 'RSI' in config:
            return {
                'buy_rsi': float(config['RSI'].get('buy_rsi', 70.0)),
                'sell_rsi': float(config['RSI'].get('sell_rsi', 69.0)),
                'take_profit_rsi': float(config['RSI'].get('take_profit_rsi', 100.0))
            }
    return {'buy_rsi': 70.0, 'sell_rsi': 69.0, 'take_profit_rsi': 100.0}

API_KEY, API_SECRET, TESTNET = load_config()

# Flask app with optimized SocketIO
app = Flask(__name__)
app.config['SECRET_KEY'] = 'your-secret-key-here'
socketio = SocketIO(
    app,
    cors_allowed_origins="*",
    logger=False,
    engineio_logger=False,
    ping_timeout=60,
    ping_interval=25,
    async_mode='threading',
    max_http_buffer_size=1e8
)

# Global state
coins_data = {}
active_trade = None
trade_history = []
bot_running = False
trading_enabled = False
TRADE_DATA_FILE = 'trade_data.json'
IGNORED_SYMBOLS = {'AEURUSDT', 'EURIUSDT'}
IGNORED_ASSETS = {'AEUR', 'EURI'}

# Update queue for batching WebSocket emissions
update_queue = queue.Queue()

def load_trade_data():
    """Load trade history and active trade from disk"""
    global trade_history, active_trade
    if os.path.exists(TRADE_DATA_FILE):
        try:
            with open(TRADE_DATA_FILE, 'r') as f:
                data = json.load(f)
                trade_history = data.get('trade_history', [])
                active_trade = data.get('active_trade')
                print(f"📁 Loaded {len(trade_history)} trades")
        except Exception as e:
            print(f"⚠️ Could not load trade data: {e}")

def save_trade_data():
    """Persist trade history and active trade to disk"""
    try:
        with open(TRADE_DATA_FILE, 'w') as f:
            json.dump({'trade_history': trade_history, 'active_trade': active_trade}, f, indent=2)
    except Exception as e:
        print(f"⚠️ Could not save trade data: {e}")

load_trade_data()

class BinanceRSIBot:
    def __init__(self, api_key: str, api_secret: str, testnet: bool = False, rsi_config: dict = None):
        """Initialize Binance client with optimized connection settings"""
        self.api_key = api_key
        self.api_secret = api_secret
        self.testnet = testnet
        self.client = None
        self.geo_blocked = False
        
        try:
            # Optimized client configuration
            client_config = {'requests_params': {'timeout': 8}}
            
            if testnet:
                self.client = Client(api_key, api_secret, testnet=True, **client_config)
            else:
                self.client = Client(api_key, api_secret, **client_config)
            
            # Configure connection pooling and retry strategy
            self._setup_session_optimization()
            
            print("✅ Binance API client initialized (optimized)")
        except BinanceAPIException as e:
            if e.code == 0 and ("restricted location" in str(e).lower() or "eligibility" in str(e).lower()):
                self.geo_blocked = True
                print("❌ ERROR: Binance API blocked from this location")
            else:
                print(f"❌ Binance API connection failed: {e}")
        except Exception as e:
            print(f"❌ Failed to initialize Binance client: {e}")
        
        # RSI configuration
        self.rsi_period = 14
        if rsi_config:
            self.rsi_buy = float(rsi_config.get('buy_rsi', 70.0))
            self.rsi_sell = float(rsi_config.get('sell_rsi', 69.0))
            self.take_profit_rsi = float(rsi_config.get('take_profit_rsi', 100.0))
        else:
            rsi_cfg = load_rsi_config()
            self.rsi_buy = rsi_cfg['buy_rsi']
            self.rsi_sell = rsi_cfg['sell_rsi']
            self.take_profit_rsi = rsi_cfg.get('take_profit_rsi', 100.0)
        
        self.active_trade = active_trade
        self.update_interval = 1  # 1 second updates
        self.previous_rsi = {}
        
        # Optimized caching strategy
        self.klines_cache = {}
        self.klines_cache_ttl = 240  # 4 minutes cache for 1h candles
        self.exchange_info_cache = None
        self.exchange_info_cache_timestamp = 0
        self.exchange_info_cache_ttl = 3600  # 1 hour
        self.ticker_cache = None
        self.ticker_cache_timestamp = 0
        self.ticker_cache_ttl = 3  # 3 seconds for ticker
        
        # Thread pool with optimal worker count
        self.executor = ThreadPoolExecutor(max_workers=8)
        
        # Batch update tracking
        self.last_batch_emit = 0
        self.batch_emit_interval = 0.5  # Emit batched updates every 500ms
        
        if self.client:
            self.check_api_permissions()
    
    def _setup_session_optimization(self):
        """Setup optimized session with connection pooling and retries"""
        try:
            retry_strategy = Retry(
                total=2,  # Reduced retries for faster failure
                backoff_factor=0.2,
                status_forcelist=[429, 500, 502, 503, 504],
            )
            adapter = HTTPAdapter(
                max_retries=retry_strategy,
                pool_connections=15,
                pool_maxsize=30,
                pool_block=False
            )
            
            if hasattr(self.client, 'session') and self.client.session:
                self.client.session.mount("http://", adapter)
                self.client.session.mount("https://", adapter)
            elif hasattr(self.client, '_client') and hasattr(self.client._client, 'session'):
                self.client._client.session.mount("http://", adapter)
                self.client._client.session.mount("https://", adapter)
        except Exception as e:
            print(f"⚠️ Could not optimize session: {e}")
    
    def update_rsi_settings(self, buy_rsi, sell_rsi, take_profit_rsi=None):
        """Update RSI thresholds"""
        self.rsi_buy = float(buy_rsi)
        self.rsi_sell = float(sell_rsi)
        if take_profit_rsi is not None:
            self.take_profit_rsi = float(take_profit_rsi)
        print(f"📊 RSI updated: Buy>{self.rsi_buy}, Sell<{self.rsi_sell}, TP>{self.take_profit_rsi if self.take_profit_rsi < 100 else 'Disabled'}")
    
    def check_buy_condition(self, symbol: str, current_rsi: float) -> bool:
        """Check if RSI crosses above buy threshold"""
        previous_rsi = self.previous_rsi.get(symbol)
        if previous_rsi is not None:
            if previous_rsi < self.rsi_buy and current_rsi >= self.rsi_buy:
                return True
        return False
    
    def check_sell_condition(self, rsi: float):
        """Check sell or take-profit conditions"""
        if self.take_profit_rsi < 100 and rsi >= self.take_profit_rsi:
            return True, f"Take Profit at RSI {self.take_profit_rsi}"
        if rsi <= self.rsi_sell:
            return True, f"RSI dropped to {self.rsi_sell}"
        return False, ""
    
    def check_api_permissions(self):
        """Check API permissions"""
        try:
            self.client.get_account()
            print("✅ API permissions OK")
        except BinanceAPIException as e:
            if e.code == -2015:
                print("❌ API Error: Invalid API-key or permissions")
            else:
                print(f"❌ API Error: {e}")
        except Exception as e:
            print(f"❌ Error checking permissions: {e}")
    
    def get_top_coins(self, limit: int = 25) -> List[str]:
        """Get top USDT-paired coins by 24h price change with caching"""
        if not self.client:
            return []
        
        try:
            current_time = time.time()
            
            # Cache exchange info
            if (self.exchange_info_cache is None or 
                current_time - self.exchange_info_cache_timestamp > self.exchange_info_cache_ttl):
                self.exchange_info_cache = self.client.get_exchange_info()
                self.exchange_info_cache_timestamp = current_time
            
            active_usdt_symbols = {
                s['symbol'] for s in self.exchange_info_cache['symbols']
                if s['status'] == 'TRADING' and s['quoteAsset'] == 'USDT' and s['symbol'] not in IGNORED_SYMBOLS
            }
            
            # Cache ticker data
            if (self.ticker_cache is None or 
                current_time - self.ticker_cache_timestamp > self.ticker_cache_ttl):
                self.ticker_cache = self.client.get_ticker()
                self.ticker_cache_timestamp = current_time
            
            # Filter and sort by 24h change
            coins_with_change = [
                {'symbol': t['symbol'], 'change_percent': float(t.get('priceChangePercent', 0))}
                for t in self.ticker_cache
                if t['symbol'] in active_usdt_symbols and float(t.get('priceChangePercent', 0)) > 0
            ]
            
            sorted_coins = sorted(coins_with_change, key=lambda x: x['change_percent'], reverse=True)
            return [coin['symbol'] for coin in sorted_coins[:limit]]
        except Exception as e:
            print(f"❌ Error getting top coins: {e}")
            return []
    
    def calculate_rsi(self, prices: List[float], period: int = 14) -> float:
        """Calculate RSI using Wilder's smoothing"""
        if len(prices) < period + 1:
            return None
        
        try:
            df = pd.DataFrame(prices, columns=['close'])
            delta = df['close'].diff()
            gain = delta.where(delta > 0, 0.0)
            loss = -delta.where(delta < 0, 0.0)
            
            # Wilder's smoothing
            avg_gain = gain.ewm(alpha=1/period, adjust=False, min_periods=period).mean()
            avg_loss = loss.ewm(alpha=1/period, adjust=False, min_periods=period).mean()
            
            rs = avg_gain / avg_loss.replace(0, np.nan)
            rsi = 100 - (100 / (1 + rs))
            rsi = rsi.fillna(100.0)
            
            rsi_value = float(rsi.iloc[-1])
            return round(max(0.0, min(100.0, rsi_value)), 2)
        except:
            return None
    
    def get_klines(self, symbol: str, interval: str = '1h', limit: int = 100) -> List[float]:
        """Get klines with caching"""
        if not self.client:
            return []
        
        cache_key = f"{symbol}_{interval}_{limit}"
        if cache_key in self.klines_cache:
            cached = self.klines_cache[cache_key]
            if time.time() - cached['timestamp'] < self.klines_cache_ttl:
                return cached['data']
        
        try:
            klines = self.client.get_klines(symbol=symbol, interval=interval, limit=limit)
            prices = [float(k[4]) for k in klines]
            
            self.klines_cache[cache_key] = {'data': prices, 'timestamp': time.time()}
            return prices
        except:
            if cache_key in self.klines_cache:
                return self.klines_cache[cache_key]['data']
            return []
    
    def get_current_price(self, symbol: str) -> Optional[float]:
        """Get current price"""
        if not self.client:
            return None
        try:
            ticker = self.client.get_symbol_ticker(symbol=symbol)
            return float(ticker['price'])
        except:
            return None
    
    def update_coins_data_parallel(self, symbols: List[str]):
        """Update coins data using parallel processing"""
        global coins_data
        
        def fetch_coin_data(symbol):
            try:
                # Get klines for RSI
                prices = self.get_klines(symbol, '1h', 100)
                if not prices or len(prices) < 15:
                    return None
                
                # Get current price and append for real-time RSI
                current_price = self.get_current_price(symbol)
                if current_price:
                    prices.append(current_price)
                
                # Calculate RSI
                rsi = self.calculate_rsi(prices, self.rsi_period)
                if rsi is None:
                    return None
                
                # Get 24h change from cache
                change_24h = 0
                if self.ticker_cache:
                    ticker_data = next((t for t in self.ticker_cache if t['symbol'] == symbol), None)
                    if ticker_data:
                        change_24h = float(ticker_data.get('priceChangePercent', 0))
                
                return {
                    'symbol': symbol,
                    'price': current_price,
                    'rsi': rsi,
                    'change_24h': change_24h,
                    'timestamp': datetime.now().isoformat()
                }
            except:
                return None
        
        # Parallel fetch with timeout
        futures = {self.executor.submit(fetch_coin_data, symbol): symbol for symbol in symbols}
        updated_data = []
        
        for future in as_completed(futures, timeout=5):
            try:
                result = future.result(timeout=1)
                if result:
                    updated_data.append(result)
            except:
                pass
        
        # Update global coins_data
        for data in updated_data:
            symbol = data['symbol']
            coins_data[symbol] = data
            # Update previous RSI for buy signal detection
            self.previous_rsi[symbol] = data['rsi']
        
        return updated_data
    
    def emit_batched_updates(self):
        """Emit batched updates to reduce WebSocket overhead"""
        current_time = time.time()
        if current_time - self.last_batch_emit >= self.batch_emit_interval:
            if coins_data:
                socketio.emit('coins_update', {'coins': list(coins_data.values())}, namespace='/')
            self.last_batch_emit = current_time
    
    def check_trading_signals(self):
        """Check for buy/sell signals"""
        global active_trade, trade_history, trading_enabled
        
        if not trading_enabled:
            return
        
        # Check sell signal for active trade
        if self.active_trade:
            symbol = self.active_trade['symbol']
            coin_data = coins_data.get(symbol)
            
            if coin_data and coin_data.get('rsi') is not None:
                rsi = coin_data['rsi']
                should_sell, reason = self.check_sell_condition(rsi)
                
                if should_sell:
                    # Execute sell
                    current_price = coin_data['price']
                    buy_price = self.active_trade['buy_price']
                    quantity = self.active_trade['quantity']
                    profit = (current_price - buy_price) * quantity
                    profit_pct = ((current_price - buy_price) / buy_price) * 100
                    
                    trade_result = {
                        'symbol': symbol,
                        'buy_price': buy_price,
                        'sell_price': current_price,
                        'quantity': quantity,
                        'profit': round(profit, 2),
                        'profit_pct': round(profit_pct, 2),
                        'buy_rsi': self.active_trade.get('buy_rsi'),
                        'sell_rsi': rsi,
                        'buy_time': self.active_trade.get('buy_time'),
                        'sell_time': datetime.now().isoformat()
                    }
                    
                    trade_history.append(trade_result)
                    self.active_trade = None
                    active_trade = None
                    save_trade_data()
                    
                    socketio.emit('trade_update', trade_result, namespace='/')
                    socketio.emit('active_trade_update', {'active_trade': None}, namespace='/')
                    
                    print(f"✅ SELL: {symbol} | Profit: {profit:.2f} USDT ({profit_pct:.2f}%) | {reason}")
        
        # Check buy signals
        elif not self.active_trade:
            for symbol, data in coins_data.items():
                rsi = data.get('rsi')
                if rsi and self.check_buy_condition(symbol, rsi):
                    # Execute buy
                    current_price = data['price']
                    
                    # Simulate buy (replace with actual order logic)
                    buy_quantity = 100 / current_price  # $100 worth
                    
                    self.active_trade = {
                        'symbol': symbol,
                        'buy_price': current_price,
                        'quantity': buy_quantity,
                        'buy_rsi': rsi,
                        'buy_time': datetime.now().isoformat()
                    }
                    active_trade = self.active_trade
                    save_trade_data()
                    
                    socketio.emit('active_trade_update', {'active_trade': self.active_trade}, namespace='/')
                    socketio.emit('coins_update', {'coins': list(coins_data.values())}, namespace='/')
                    
                    print(f"✅ BUY: {symbol} | Price: {current_price:.4f} | RSI: {rsi:.2f}")
                    break
    
    def run(self):
        """Main bot loop with optimized updates"""
        global bot_running, coins_data, active_trade
        
        print("🤖 Bot starting...")
        
        if not self.client:
            print("❌ Cannot start: Binance API not available")
            return
        
        bot_running = True
        
        # Get initial top coins
        symbols = self.get_top_coins(25)
        if self.active_trade and self.active_trade['symbol'] not in symbols:
            symbols.append(self.active_trade['symbol'])
        
        if not symbols:
            print("❌ No symbols to monitor")
            return
        
        # Initial data fetch
        self.update_coins_data_parallel(symbols)
        socketio.emit('coins_update', {'coins': list(coins_data.values())}, namespace='/')
        
        update_count = 0
        refresh_interval = 30  # Refresh top coins every 30 seconds
        
        while bot_running:
            try:
                # Refresh top coins periodically
                if update_count % refresh_interval == 0:
                    new_symbols = self.get_top_coins(25)
                    if new_symbols:
                        symbols = new_symbols
                        if self.active_trade and self.active_trade['symbol'] not in symbols:
                            symbols.append(self.active_trade['symbol'])
                
                # Update coins data in parallel
                self.update_coins_data_parallel(symbols)
                
                # Emit batched updates
                self.emit_batched_updates()
                
                # Check trading signals
                self.check_trading_signals()
                
                update_count += 1
                time.sleep(self.update_interval)
                
            except KeyboardInterrupt:
                print("\n🛑 Bot stopped by user")
                break
            except Exception as e:
                print(f"Error in bot loop: {e}")
                time.sleep(self.update_interval)
        
        bot_running = False
        self.executor.shutdown(wait=False)
        print("🛑 Bot stopped")

# Initialize bot
bot = None
bot_thread = None

def start_bot():
    """Start bot in separate thread"""
    global bot, bot_thread
    if API_KEY and API_SECRET:
        rsi_cfg = load_rsi_config()
        bot = BinanceRSIBot(API_KEY, API_SECRET, TESTNET, rsi_config=rsi_cfg)
        bot_thread = threading.Thread(target=bot.run, daemon=True)
        bot_thread.start()
    else:
        print("⚠️ API credentials not set")

# Flask routes
@app.route('/')
def index():
    return render_template('index.html')

@app.route('/api/config', methods=['GET'])
def get_config():
    return jsonify({
        'api_key_set': bool(API_KEY),
        'api_secret_set': bool(API_SECRET),
        'testnet': TESTNET,
        'trading_enabled': trading_enabled
    })

@app.route('/api/trading/enable', methods=['POST'])
def enable_trading():
    global trading_enabled
    trading_enabled = True
    socketio.emit('trading_status_update', {'trading_enabled': True}, namespace='/')
    return jsonify({'success': True, 'message': 'Trading enabled'})

@app.route('/api/trading/disable', methods=['POST'])
def disable_trading():
    global trading_enabled
    trading_enabled = False
    socketio.emit('trading_status_update', {'trading_enabled': False}, namespace='/')
    return jsonify({'success': True, 'message': 'Trading disabled'})

if __name__ == '__main__':
    start_bot()
    socketio.run(app, host='0.0.0.0', port=5000, debug=False, allow_unsafe_werkzeug=True)
