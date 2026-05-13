# 台股 Dashboard Mobile - Render 部署版

## 檔案說明

- `app.py`：FastAPI 主程式，已使用手機版 UI，並支援 Render 的 `$PORT`
- `requirements.txt`：Render 安裝 Python 套件用
- `Procfile`：Render/Heroku 風格啟動設定
- `render.yaml`：Render Blueprint，可選用

## Render 設定

### Manual Deploy

1. 把這個資料夾內所有檔案上傳到 GitHub repo 根目錄。
2. Render 建立 New Web Service。
3. 選你的 GitHub repo。
4. 設定：

```text
Runtime: Python 3
Build Command: pip install -r requirements.txt
Start Command: uvicorn app:app --host 0.0.0.0 --port $PORT
```

5. 按 Deploy。

## 更新方式

之後如果你改 `app.py`：

```bash
git add .
git commit -m "update dashboard"
git push
```

Render 會自動重新部署。

## 注意

Render 免費版可能會在一段時間沒人使用後休眠，第一次開啟會比較慢。股票資料是動態抓取，每次使用或定時刷新時會重新向 yfinance / TWSE / TPEx 取資料。
