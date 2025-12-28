# Binance RSI Trading Bot

A real-time cryptocurrency trading bot that monitors the top 25 USDT-paired coins on Binance and executes automated trades based on RSI (Relative Strength Index) indicators.

## 🎯 Project Goal

This bot automatically identifies trading opportunities by:
- Monitoring the top 25 performing USDT pairs on Binance (by 24h price change)
- Calculating real-time RSI values for each coin
- Executing buy orders when RSI crosses above the buy threshold
- Executing sell orders when RSI drops below the sell threshold or hits take-profit target
- Providing a live web dashboard for monitoring and control

## ✨ Features

- **Real-time Monitoring**: Tracks top 25 coins with 1-second update intervals
- **RSI-Based Trading**: Uses Wilder's smoothing method for accurate RSI calculation
- **Web Dashboard**: Live WebSocket-powered interface showing all coin data
- **Trade Management**: 
  - Automatic buy/sell execution
  - Trade history tracking
  - Active trade monitoring
  - Profit/loss calculations
- **Configurable Settings**:
  - Adjustable RSI buy/sell thresholds
  - Take-profit RSI target
  - Testnet support for risk-free testing
- **Optimized Performance**:
  - Parallel data fetching
  - Smart caching (klines, ticker, exchange info)
  - Connection pooling
  - Batched WebSocket updates
- **Data Persistence**: Saves trade history and active trades to disk

## 📋 Prerequisites

- Python 3.8 or higher
- Binance account with API access
- API keys with trading permissions (or testnet keys for testing)

## 🚀 Installation

1. **Clone or download this project**

2. **Install dependencies:**
```cmd
pip install -r requirements_optimized.txt
```

3. **Configure API credentials:**
   
   Create a `.env` file in the project root:
   ```cmd
   copy .env.example .env
   ```
   
   Edit `.env` and add your credentials:
   ```env
   BINANCE_API_KEY=your_api_key_here
   BINANCE_API_SECRET=your_api_secret_here
   BINANCE_TESTNET=False
   ```

   **Get API Keys:**
   - Go to [Binance API Management](https://www.binance.com/en/my/settings/api-management)
   - Create new API key
   - Enable "Enable Spot & Margin Trading" permission
   - Save your API Key and Secret Key

## 🎮 Usage

### Start the Bot

```cmd
python bot_optimized.py
```

The bot will:
- Start monitoring top 25 coins
- Launch web server on `http://localhost:5000`
- Begin calculating RSI values in real-time

### Access Web Dashboard

Open your browser to: `http://localhost:5000`

The dashboard shows:
- Real-time coin prices and RSI values
- 24-hour price changes
- Current active trade (if any)
- Trade history with profit/loss
- Trading enable/disable controls

### Configure RSI Settings

RSI thresholds can be configured in `config.ini`:
```ini
[RSI]
buy_rsi = 70.0
sell_rsi = 69.0
take_profit_rsi = 100.0
```

- **buy_rsi**: RSI value to trigger buy signal (when RSI crosses above this)
- **sell_rsi**: RSI value to trigger sell signal (when RSI drops below this)
- **take_profit_rsi**: Optional take-profit target (set to 100 to disable)

### Enable/Disable Trading

Use the web dashboard buttons or API endpoints:
- Enable: `POST http://localhost:5000/api/trading/enable`
- Disable: `POST http://localhost:5000/api/trading/disable`

## 📊 How It Works

1. **Coin Selection**: Bot fetches top 25 USDT pairs sorted by 24h price change
2. **Data Collection**: Retrieves 1-hour candlestick data (100 candles) for each coin
3. **RSI Calculation**: Calculates 14-period RSI using Wilder's smoothing method
4. **Signal Detection**:
   - **Buy Signal**: When RSI crosses above buy threshold (default: 70)
   - **Sell Signal**: When RSI drops below sell threshold (default: 69) OR hits take-profit target
5. **Trade Execution**: Simulates trades with $100 USDT per position
6. **Monitoring**: Continuously updates data every second and checks for signals

## 📁 Project Structure

```
.
├── bot_optimized.py           # Main bot application
├── requirements_optimized.txt # Python dependencies
├── .env.example              # Environment variables template
├── .env                      # Your API credentials (create this)
├── config.ini                # Bot configuration (auto-generated)
├── trade_data.json           # Trade history storage (auto-generated)
├── templates/
│   └── index.html           # Web dashboard (if exists)
└── README.md                # This file
```

## ⚙️ Configuration Files

### config.ini
Auto-generated file storing:
- Binance API credentials
- Testnet mode setting
- RSI thresholds

### trade_data.json
Stores:
- Complete trade history
- Current active trade
- Profit/loss records

## 🔒 Security Notes

- Never commit `.env` or `config.ini` files to version control
- Keep your API keys secure
- Use testnet mode for testing before live trading
- Consider using API key restrictions (IP whitelist, withdrawal disabled)

## 🧪 Testing with Testnet

To test without real money:

1. Get testnet API keys from [Binance Testnet](https://testnet.binance.vision/)
2. Set `BINANCE_TESTNET=True` in `.env`
3. Run the bot normally

## 📈 Performance Optimizations

- **Parallel Processing**: Uses ThreadPoolExecutor for concurrent API calls
- **Smart Caching**: 
  - Klines: 4-minute cache
  - Ticker: 3-second cache
  - Exchange info: 1-hour cache
- **Connection Pooling**: Optimized HTTP session with retry strategy
- **Batched Updates**: WebSocket emissions every 500ms to reduce overhead

## ⚠️ Disclaimer

This bot is for educational purposes. Cryptocurrency trading carries significant risk. Always:
- Test thoroughly with testnet before live trading
- Start with small amounts
- Monitor the bot regularly
- Understand that past performance doesn't guarantee future results
- Use at your own risk

## 🛠️ Troubleshooting

**Bot won't start:**
- Check API credentials in `.env`
- Verify API permissions on Binance
- Check if your region is restricted

**No coins showing:**
- Ensure internet connection is stable
- Check Binance API status
- Verify API rate limits aren't exceeded

**Trading not executing:**
- Click "Enable Trading" in dashboard
- Check `trading_enabled` status
- Verify sufficient balance in account

## 📝 Dependencies

- `python-binance`: Binance API wrapper
- `pandas`: Data manipulation and RSI calculation
- `numpy`: Numerical operations
- `flask`: Web server
- `flask-socketio`: Real-time WebSocket communication
- `python-dotenv`: Environment variable management

## 🤝 Support

For issues or questions:
- Check Binance API documentation
- Review bot logs in console
- Verify configuration settings

## 📜 License

This project is provided as-is for educational purposes.

---

**Full Stack Engineer Shoaib Shoukat**
