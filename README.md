# NSE Market Screener

A Windows desktop app for screening NSE stocks with one-minute OHLCV data and configurable rules. It can use FYERS for live market data and sends alerts; it does not place orders.

## Setup

1. Install Python 3.11 or newer with Tcl/Tk.
2. Double-click `setup_windows.bat` once to install the required packages.
3. Double-click `run_screener.bat` to open the app.

## First use

1. In **Settings & learning**, enter your FYERS Client ID, app secret, and registered Redirect URL. Select **Save securely and connect**, sign in to FYERS, and paste the redirected URL when prompted. The app secret is stored in Windows Credential Manager.
2. Set the folder containing your one-minute Parquet files, then select **Load / refresh data**. The app creates its own `data/` folder for repaired and live data.
3. Select the stocks to watch. Use **Start live** to start the stream. During market hours, the app can also start the selected watchlist automatically after FYERS is connected and data is loaded.
4. Check **Live Feed** for incoming quotes and completed candles. Alerts appear in the app and are saved in its local journal. Select **Stop live** to stop the stream.

FYERS credentials are required for live data. Local Parquet data can be viewed without connecting to FYERS. Telegram and Discord alerts can be configured in the **Notifications** tab.

## Local files

`config.json`, `data/`, logs, and local working files are ignored by Git. Keep them on your computer; they may contain account settings, market data, or alert history. FYERS and notification secrets are stored in Windows Credential Manager.

