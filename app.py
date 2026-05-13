"""
台股 Dashboard Pro - FastAPI 單檔強化版 (v5.0 Mobile Responsive 版)

v5.0 新增：
1. 新增 /api/flow-heatmap 產業資金流向熱力圖 API
2. 前端新增「產業資金 Heat Map」卡片：紅色代表法人資金淨買超，綠色代表淨賣超，顯示資金佔成交量百分比
3. 可用按鈕手動刷新 heat map，並在每次更新 Dashboard 時同步刷新

v5.9 正式版網站雛型更新：
1. 新增公開網站首頁 Hero、導覽列、CTA、風險提示與 Footer
2. 保留 v5.8 智能選股點擊後停留在智能選股分頁
3. 強化 Render 部署友善版面與手機版體驗

v4.9 修正：
1. 今日 intraday bar 改用 period="5d" + interval="5m"，避免 Yahoo 盤後 1d 抓不到當日資料
2. _ensure_today_bar 放寬補今日 K 棒條件，盤中/盤後都會嘗試補上今日資料
3. 排程加入 14:30、15:00、15:30 盤後強制刷新

v4.8 更新：
1. 新增智能選股 /api/screener：依籌碼面+基本面自動篩選
   - 百元以下 / 百元至千元 / 千元以上 各取最高分前 10 檔
   - 快取 30 分鐘，背景非同步掃描
2. K 線圖均線全部預設顯示（MA5/10/20/30/60/120/240）
3. 前端「智能選股」分頁，直接在側邊欄切換瀏覽

v4.7 修正（保留）：
- 今日資料補完、三大法人解析修正、融資融券解析、TPEx 端點補強
"""

from __future__ import annotations

import asyncio
import logging
import math
import os
import re
import threading
import time
from contextlib import asynccontextmanager
from io import StringIO
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Tuple

import feedparser
import pandas as pd
import plotly.graph_objects as go
import requests
import yfinance as yf
from apscheduler.schedulers.background import BackgroundScheduler
from fastapi import FastAPI, Query
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import HTMLResponse, JSONResponse
from plotly.subplots import make_subplots

# ────────────────────────────────────────────────────────────────────────────
# Logging / 全域設定
# ────────────────────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger("tw-dashboard")
logging.getLogger("yfinance").setLevel(logging.CRITICAL)

DEFAULT_PERIOD = "3mo"
DEFAULT_SYMBOL = "2330"
HTTP_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"
    )
}
HTTP_TIMEOUT = 10

OFFICIAL_HEADERS = {
    **HTTP_HEADERS,
    "Accept": "application/json, text/plain, */*",
    "Accept-Language": "zh-TW,zh;q=0.9,en;q=0.8",
    "Connection": "keep-alive",
}
http_session = requests.Session()
http_session.headers.update(OFFICIAL_HEADERS)

scheduler = BackgroundScheduler(timezone="Asia/Taipei")

INDUSTRY_CODE_MAP: Dict[str, str] = {
    "01": "水泥工業", "02": "食品工業", "03": "塑膠工業",
    "04": "紡織纖維", "05": "電機機械", "06": "電器電纜",
    "08": "玻璃陶瓷", "09": "造紙工業", "10": "鋼鐵工業",
    "11": "橡膠工業", "12": "汽車工業", "14": "建材營造",
    "15": "航運業", "16": "觀光餐旅", "17": "金融保險",
    "18": "貿易百貨", "20": "綜合", "21": "化學工業",
    "22": "生技醫療", "23": "油電燃氣", "24": "半導體業",
    "25": "電腦及週邊設備業", "26": "光電業", "27": "通信網路業",
    "28": "電子零組件業", "29": "電子通路業", "30": "資訊服務業",
    "31": "其他電子業", "32": "文化創意業", "33": "農業科技業",
    "34": "電子商務業", "35": "綠能環保", "36": "數位雲端",
    "37": "運動休閒", "38": "居家生活", "39": "數位雲端",
    "91": "存託憑證", "80": "管理股票",
}

FALLBACK_STOCKS: Dict[str, List[Dict[str, str]]] = {
    "半導體": [
        {"symbol": "2330", "name": "台積電"},
        {"symbol": "2454", "name": "聯發科"},
        {"symbol": "2303", "name": "聯電"},
        {"symbol": "3034", "name": "聯詠"},
        {"symbol": "2379", "name": "瑞昱"},
        {"symbol": "3443", "name": "創意"},
        {"symbol": "3661", "name": "世芯-KY"},
        {"symbol": "6488", "name": "環球晶"},
        {"symbol": "3711", "name": "日月光投控"},
        {"symbol": "2449", "name": "京元電子"},
        {"symbol": "3289", "name": "宜特"},
    ],
    "半導體測試與驗證": [
        {"symbol": "2449", "name": "京元電子"},
        {"symbol": "6223", "name": "旺矽"},
        {"symbol": "3289", "name": "宜特"},
        {"symbol": "6510", "name": "精測"},
        {"symbol": "3035", "name": "智原"},
    ],
    "AI伺服器與雲端": [
        {"symbol": "2382", "name": "廣達"},
        {"symbol": "3231", "name": "緯創"},
        {"symbol": "6669", "name": "緯穎"},
        {"symbol": "2356", "name": "英業達"},
        {"symbol": "2324", "name": "仁寶"},
        {"symbol": "2376", "name": "技嘉"},
        {"symbol": "2357", "name": "華碩"},
    ],
    "散熱與機殼": [
        {"symbol": "3017", "name": "奇鋐"},
        {"symbol": "3324", "name": "雙鴻"},
        {"symbol": "3653", "name": "健策"},
        {"symbol": "8210", "name": "勤誠"},
    ],
    "光通訊與CPO": [
        {"symbol": "3081", "name": "聯亞"},
        {"symbol": "4979", "name": "華星光"},
        {"symbol": "4908", "name": "前鼎"},
        {"symbol": "3363", "name": "上詮"},
        {"symbol": "3163", "name": "波若威"},
        {"symbol": "4991", "name": "環宇-KY"},
        {"symbol": "6223", "name": "旺矽"},
        {"symbol": "4971", "name": "IET-KY"},
        {"symbol": "3289", "name": "宜特"},
    ],
    "電子權值": [
        {"symbol": "2317", "name": "鴻海"},
        {"symbol": "2308", "name": "台達電"},
        {"symbol": "2353", "name": "宏碁"},
        {"symbol": "4938", "name": "和碩"},
        {"symbol": "2327", "name": "國巨"},
        {"symbol": "2345", "name": "智邦"},
    ],
    "金融保險": [
        {"symbol": "2881", "name": "富邦金"},
        {"symbol": "2882", "name": "國泰金"},
        {"symbol": "2884", "name": "玉山金"},
        {"symbol": "2891", "name": "中信金"},
        {"symbol": "2886", "name": "兆豐金"},
        {"symbol": "2885", "name": "元大金"},
        {"symbol": "5880", "name": "合庫金"},
    ],
    "航運與航空": [
        {"symbol": "2603", "name": "長榮"},
        {"symbol": "2609", "name": "陽明"},
        {"symbol": "2615", "name": "萬海"},
        {"symbol": "2618", "name": "長榮航"},
        {"symbol": "2610", "name": "華航"},
    ],
    "塑化原物料": [
        {"symbol": "1301", "name": "台塑"},
        {"symbol": "1303", "name": "南亞"},
        {"symbol": "1326", "name": "台化"},
        {"symbol": "1101", "name": "台泥"},
        {"symbol": "1102", "name": "亞泥"},
    ],
    "鋼鐵金屬": [
        {"symbol": "2002", "name": "中鋼"},
        {"symbol": "2014", "name": "中鴻"},
        {"symbol": "2027", "name": "大成鋼"},
        {"symbol": "2009", "name": "第一銅"},
    ],
    "重電與綠能": [
        {"symbol": "1503", "name": "士電"},
        {"symbol": "1504", "name": "東元"},
        {"symbol": "1513", "name": "中興電"},
        {"symbol": "1519", "name": "華城"},
    ],
    "觀光與內需": [
        {"symbol": "2731", "name": "雄獅"},
        {"symbol": "2727", "name": "王品"},
        {"symbol": "2723", "name": "美食-KY"},
        {"symbol": "9943", "name": "好樂迪"},
        {"symbol": "2748", "name": "雲品"},
    ],
    "生技醫療": [
        {"symbol": "4174", "name": "浩鼎"},
        {"symbol": "6446", "name": "藥華藥"},
        {"symbol": "4147", "name": "中裕"},
        {"symbol": "4123", "name": "晟德"},
        {"symbol": "1789", "name": "神隆"},
    ],
    "食品": [
        {"symbol": "1216", "name": "統一"},
        {"symbol": "1227", "name": "佳格"},
        {"symbol": "2912", "name": "統一超"},
        {"symbol": "1234", "name": "黑松"},
    ],
}

INDEX_TICKERS: List[Dict[str, str]] = [
    {"symbol": "^TWII", "name": "加權指數"},
    {"symbol": "^TWOII", "name": "櫃買指數"},
]

INDEX_NAME_MAP: Dict[str, str] = {idx["symbol"]: idx["name"] for idx in INDEX_TICKERS}

MANUAL_STOCKS: List[Dict[str, Any]] = [
    {"symbol": "3289", "name": "宜特", "industry": "半導體業", "market": "TPEx", "tags": ["半導體", "IC驗證", "測試分析"]},
    {"symbol": "6488", "name": "環球晶", "industry": "半導體業", "market": "TPEx", "tags": ["半導體", "矽晶圓", "材料"]},
    {"symbol": "4971", "name": "IET-KY", "industry": "半導體業", "market": "TPEx", "tags": ["光通訊", "磊晶", "CPO"]},
    {"symbol": "4979", "name": "華星光", "industry": "通信網路業", "market": "TPEx", "tags": ["光通訊", "CPO"]},
    {"symbol": "3081", "name": "聯亞", "industry": "半導體業", "market": "TPEx", "tags": ["光通訊", "磊晶", "CPO"]},
    {"symbol": "3363", "name": "上詮", "industry": "通信網路業", "market": "TPEx", "tags": ["光通訊", "CPO"]},
    {"symbol": "3163", "name": "波若威", "industry": "通信網路業", "market": "TPEx", "tags": ["光通訊", "CPO"]},
    {"symbol": "4908", "name": "前鼎", "industry": "通信網路業", "market": "TPEx", "tags": ["光通訊", "CPO"]},
    {"symbol": "4991", "name": "環宇-KY", "industry": "半導體業", "market": "TWSE", "tags": ["光通訊", "砷化鎵", "CPO"]},
    {"symbol": "6223", "name": "旺矽", "industry": "半導體業", "market": "TPEx", "tags": ["探針卡", "測試", "CPO"]},
]


def is_index_symbol(symbol: str) -> bool:
    return symbol.startswith("^")


def yf_symbol_from_market(symbol: str, market: Optional[str] = None) -> str:
    if is_index_symbol(symbol):
        return symbol
    if market == "TPEx":
        return symbol + ".TWO"
    if market == "TWSE":
        return symbol + ".TW"
    return symbol + ".TW"


# ────────────────────────────────────────────────────────────────────────────
# TTL Cache
# ────────────────────────────────────────────────────────────────────────────
class TTLCache:
    def __init__(self) -> None:
        self._store: Dict[str, Tuple[float, Any]] = {}
        self._lock = threading.Lock()

    def get(self, key: str) -> Optional[Any]:
        with self._lock:
            entry = self._store.get(key)
            if entry is None:
                return None
            expires_at, value = entry
            if time.time() > expires_at:
                self._store.pop(key, None)
                return None
            return value

    def set(self, key: str, value: Any, ttl: float) -> None:
        with self._lock:
            self._store[key] = (time.time() + ttl, value)

    def invalidate(self, key: str) -> None:
        with self._lock:
            self._store.pop(key, None)

    def clear(self) -> None:
        with self._lock:
            self._store.clear()


stock_cache = TTLCache()
flow_date_cache = TTLCache()
news_cache = TTLCache()
index_cache = TTLCache()
fundamental_cache = TTLCache()
sector_cache = TTLCache()
insight_cache = TTLCache()
margin_cache = TTLCache()
revenue_cache = TTLCache()
screener_cache = TTLCache()   # v4.8 新增
flow_heatmap_cache = TTLCache()  # v5.0 新增：產業資金流向熱力圖

stock_catalog_cache: Dict[str, List[Dict[str, Any]]] = FALLBACK_STOCKS.copy()
catalog_lock = threading.Lock()


# ────────────────────────────────────────────────────────────────────────────
# Helpers
# ────────────────────────────────────────────────────────────────────────────
def normalize_number(value: Any) -> Optional[float]:
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    text = str(value).replace(",", "").replace("--", "").strip()
    if text in ("", "-", "nan", "None", "NaN"):
        return None
    try:
        return float(text)
    except ValueError:
        return None


def safe_int(value: Any) -> int:
    number = normalize_number(value)
    return int(number) if number is not None else 0


def safe_float(value: Any, ndigits: int = 2) -> Optional[float]:
    number = normalize_number(value)
    if number is None or math.isnan(number) or math.isinf(number):
        return None
    return round(number, ndigits)


def get_name_by_symbol(symbol: str) -> str:
    if symbol in INDEX_NAME_MAP:
        return INDEX_NAME_MAP[symbol]
    with catalog_lock:
        for stocks in stock_catalog_cache.values():
            for s in stocks:
                if s["symbol"] == symbol:
                    return s["name"]
    return symbol


def get_tags_by_symbol(symbol: str) -> List[str]:
    tags: List[str] = []
    with catalog_lock:
        for sector, stocks in stock_catalog_cache.items():
            for st in stocks:
                if st.get("symbol") == symbol:
                    if sector not in tags and not re.fullmatch(r"\d+", str(sector)):
                        tags.append(sector)
                    for tag in st.get("tags", []) or []:
                        if tag and tag not in tags:
                            tags.append(tag)
    for sector, stocks in FALLBACK_STOCKS.items():
        for st in stocks:
            if st.get("symbol") == symbol and sector not in tags:
                tags.append(sector)
    for st in MANUAL_STOCKS:
        if st.get("symbol") == symbol:
            for tag in st.get("tags", []) or []:
                if tag and tag not in tags:
                    tags.append(tag)
    return tags[:10]


def get_market_by_symbol(symbol: str) -> Optional[str]:
    if is_index_symbol(symbol):
        return "INDEX"
    with catalog_lock:
        for stocks in stock_catalog_cache.values():
            for st in stocks:
                if st.get("symbol") == symbol and st.get("market"):
                    return str(st.get("market"))
    for st in MANUAL_STOCKS:
        if st.get("symbol") == symbol and st.get("market"):
            return str(st.get("market"))
    return None


def roc_date(date_str: str) -> str:
    return f"{int(date_str[:4]) - 1911}/{date_str[4:6]}/{date_str[6:]}"


def now_str() -> str:
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def error_result(symbol: str, message: str) -> Dict[str, Any]:
    return {
        "symbol": symbol,
        "name": get_name_by_symbol(symbol),
        "error": True,
        "message": message,
        "updated_at": now_str(),
    }


def get_recent_trade_dates(days: int = 7) -> List[str]:
    today = datetime.now()
    dates: List[str] = []
    cursor = today
    while len(dates) < days:
        if cursor.weekday() < 5:
            dates.append(cursor.strftime("%Y%m%d"))
        cursor -= timedelta(days=1)
        if (today - cursor).days > 30:
            break
    return dates


# ────────────────────────────────────────────────────────────────────────────
# Catalog
# ────────────────────────────────────────────────────────────────────────────
def normalize_industry(industry: Any) -> str:
    text = str(industry or "").strip()
    if not text or text in ("-", "None", "nan"):
        return "其他"
    return INDUSTRY_CODE_MAP.get(text.zfill(2) if text.isdigit() and len(text) <= 2 else text, text)


def _add_stock_to_catalog(
    catalog: Dict[str, List[Dict[str, Any]]],
    industry: str,
    symbol: str,
    name: str,
    market: str = "",
    tags: Optional[List[str]] = None,
) -> None:
    symbol = str(symbol or "").strip()
    name = str(name or "").strip()
    industry = normalize_industry(industry)
    if not re.fullmatch(r"\d{4}", symbol) or not name:
        return
    item: Dict[str, Any] = {"symbol": symbol, "name": name}
    if market:
        item["market"] = market
    if tags:
        item["tags"] = tags
    bucket = catalog.setdefault(industry, [])
    for existed in bucket:
        if existed.get("symbol") == symbol:
            old_tags = existed.get("tags", []) or []
            new_tags = item.get("tags", []) or []
            merged_tags = []
            for t in old_tags + new_tags:
                if t and t not in merged_tags:
                    merged_tags.append(t)
            existed.update({k: v for k, v in item.items() if v and k != "tags"})
            if merged_tags:
                existed["tags"] = merged_tags
            return
    bucket.append(item)


def _extract_first(row: Dict[str, Any], keys: List[str]) -> str:
    for key in keys:
        value = row.get(key)
        if value not in (None, ""):
            return str(value).strip()
    return ""


def fetch_twse_listed_catalog() -> Dict[str, List[Dict[str, Any]]]:
    url = "https://openapi.twse.com.tw/v1/opendata/t187ap03_L"
    catalog: Dict[str, List[Dict[str, Any]]] = {}
    res = requests.get(url, headers=HTTP_HEADERS, timeout=HTTP_TIMEOUT)
    res.raise_for_status()
    for row in res.json():
        symbol = _extract_first(row, ["公司代號", "有價證券代號", "Code"])
        name = _extract_first(row, ["公司簡稱", "公司名稱", "Name"])
        industry = normalize_industry(_extract_first(row, ["產業別", "IndustryCode", "Industry"]))
        _add_stock_to_catalog(catalog, industry, symbol, name, market="TWSE")
    return catalog


def fetch_tpex_catalog() -> Dict[str, List[Dict[str, Any]]]:
    urls = [
        "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_company",
        "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O",
    ]
    catalog: Dict[str, List[Dict[str, Any]]] = {}
    last_error: Optional[Exception] = None
    for url in urls:
        try:
            res = requests.get(url, headers=HTTP_HEADERS, timeout=HTTP_TIMEOUT)
            res.raise_for_status()
            rows = res.json()
            if isinstance(rows, dict):
                rows = rows.get("data", []) or rows.get("tables", []) or []
            for row in rows:
                if not isinstance(row, dict):
                    continue
                symbol = _extract_first(row, [
                    "SecuritiesCompanyCode", "公司代號", "有價證券代號", "股票代號", "代號", "Code"
                ])
                name = _extract_first(row, [
                    "CompanyName", "公司簡稱", "公司名稱", "有價證券名稱", "股票名稱", "Name"
                ])
                industry = normalize_industry(_extract_first(row, [
                    "IndustryName", "產業別", "IndustryCode", "Industry", "產業名稱"
                ]))
                _add_stock_to_catalog(catalog, industry, symbol, name, market="TPEx")
            if catalog:
                return catalog
        except Exception as exc:
            last_error = exc
            logger.warning("TPEx catalog endpoint 失敗 %s：%s", url, exc)
    if last_error:
        logger.warning("TPEx 公司清單抓取失敗，改用手動補漏：%s", last_error)
    return catalog


def merge_catalogs(*catalogs: Dict[str, List[Dict[str, Any]]]) -> Dict[str, List[Dict[str, Any]]]:
    merged: Dict[str, List[Dict[str, Any]]] = {}
    for catalog in catalogs:
        for industry, stocks in catalog.items():
            for stock in stocks:
                _add_stock_to_catalog(
                    merged,
                    industry,
                    stock.get("symbol", ""),
                    stock.get("name", ""),
                    market=stock.get("market", ""),
                    tags=stock.get("tags"),
                )
    return merged


def fetch_twse_catalog() -> Dict[str, List[Dict[str, Any]]]:
    official: Dict[str, List[Dict[str, Any]]] = {}
    try:
        official = merge_catalogs(fetch_twse_listed_catalog(), fetch_tpex_catalog())
    except Exception as exc:
        logger.warning("官方公司清單抓取失敗，使用 fallback + 手動補漏：%s", exc)

    catalog: Dict[str, List[Dict[str, Any]]] = {}
    for sector, stocks in FALLBACK_STOCKS.items():
        for stock in stocks:
            _add_stock_to_catalog(catalog, sector, stock.get("symbol", ""), stock.get("name", ""), tags=[sector])

    for industry, stocks in official.items():
        for stock in stocks:
            _add_stock_to_catalog(
                catalog,
                normalize_industry(industry),
                stock.get("symbol", ""),
                stock.get("name", ""),
                market=stock.get("market", ""),
                tags=stock.get("tags"),
            )

    for stock in MANUAL_STOCKS:
        _add_stock_to_catalog(
            catalog,
            stock.get("industry", "其他"),
            stock.get("symbol", ""),
            stock.get("name", ""),
            market=stock.get("market", ""),
            tags=stock.get("tags", []),
        )
        for tag in stock.get("tags", []):
            if tag in ("CPO", "光通訊"):
                _add_stock_to_catalog(catalog, "光通訊與CPO", stock["symbol"], stock["name"], stock.get("market", ""), stock.get("tags", []))
            if tag in ("IC驗證", "測試分析", "測試"):
                _add_stock_to_catalog(catalog, "半導體測試與驗證", stock["symbol"], stock["name"], stock.get("market", ""), stock.get("tags", []))

    if not catalog:
        catalog = FALLBACK_STOCKS.copy()

    for key in list(catalog.keys()):
        catalog[key] = sorted(catalog[key], key=lambda x: x.get("symbol", ""))

    preferred = [k for k in FALLBACK_STOCKS.keys() if k in catalog]
    if "半導體測試與驗證" in catalog and "半導體測試與驗證" not in preferred:
        preferred.insert(1, "半導體測試與驗證")
    rest = sorted([k for k in catalog.keys() if k not in preferred])
    return {k: catalog[k] for k in preferred + rest}


# ────────────────────────────────────────────────────────────────────────────
# yfinance：股價歷史 + 今日 intraday 補完
# ────────────────────────────────────────────────────────────────────────────
def _yf_history(symbol_with_suffix: str, period: str) -> pd.DataFrame:
    try:
        ticker = yf.Ticker(symbol_with_suffix)
        df = ticker.history(period=period, interval="1d", auto_adjust=False)
        return df if isinstance(df, pd.DataFrame) else pd.DataFrame()
    except Exception as exc:
        logger.warning("yfinance %s 失敗：%s", symbol_with_suffix, exc)
        return pd.DataFrame()


def _fetch_today_intraday_bar(yf_symbol: str) -> Optional[Dict[str, Any]]:
    """用 5 分 K 補今日日 K。

    Yahoo 的台股日線常常盤後才更新，且 period="1d" 在某些時間點會回空。
    改用 period="5d" 後再過濾今天，可以提高盤中/盤後抓到今日 bar 的機率。
    """
    try:
        ticker = yf.Ticker(yf_symbol)
        intraday = ticker.history(period="5d", interval="5m", auto_adjust=False)
        if intraday is None or intraday.empty:
            return None

        intraday = intraday.dropna(subset=["Close"])
        if intraday.empty:
            return None

        today = datetime.now().date()
        intraday = intraday[intraday.index.date == today]
        if intraday.empty:
            return None

        return {
            "Date": pd.Timestamp(today),
            "Open": float(intraday["Open"].iloc[0]),
            "High": float(intraday["High"].max()),
            "Low": float(intraday["Low"].min()),
            "Close": float(intraday["Close"].iloc[-1]),
            "Volume": int(intraday["Volume"].sum() or 0),
        }
    except Exception as exc:
        logger.debug("intraday %s 失敗：%s", yf_symbol, exc)
        return None


def _ensure_today_bar(df: pd.DataFrame, yf_symbol: str) -> pd.DataFrame:
    """若 Yahoo 日線尚未包含今日資料，嘗試用 intraday 5 分 K 補一根今日日 K。"""
    if df.empty:
        return df

    last = df["Date"].iloc[-1]
    last_date = last.date() if hasattr(last, "date") else last
    today = datetime.now().date()
    now = datetime.now()

    if last_date >= today:
        return df
    if now.weekday() >= 5:
        return df

    # 早上 8 點以前通常還沒有台股 intraday 資料，避免無效查詢。
    # 盤中與盤後都允許補今日資料。
    if now.hour < 8:
        return df

    today_bar = _fetch_today_intraday_bar(yf_symbol)
    if today_bar is None:
        return df

    bar_date = today_bar["Date"].date() if hasattr(today_bar["Date"], "date") else today_bar["Date"]
    if bar_date <= last_date:
        return df

    out = pd.concat([df, pd.DataFrame([today_bar])], ignore_index=True)
    logger.debug("補上今日 intraday bar: %s @ %s", yf_symbol, bar_date)
    return out


def fetch_yf_history(symbol: str, period: str) -> Tuple[pd.DataFrame, str]:
    if is_index_symbol(symbol):
        df = _yf_history(symbol, period)
        if df.empty:
            return pd.DataFrame(), ""
        df = df.reset_index()
        df = _ensure_today_bar(df, symbol)
        return df, ""

    market = get_market_by_symbol(symbol)
    if market == "TPEx":
        suffixes = (".TWO", ".TW")
    elif market == "TWSE":
        suffixes = (".TW", ".TWO")
    else:
        suffixes = (".TW", ".TWO")

    for suffix in suffixes:
        df = _yf_history(symbol + suffix, period)
        if not df.empty:
            df = df.reset_index()
            df = _ensure_today_bar(df, symbol + suffix)
            return df, suffix
    return pd.DataFrame(), ""


# ────────────────────────────────────────────────────────────────────────────
# 技術指標
# ────────────────────────────────────────────────────────────────────────────
def compute_kd(df: pd.DataFrame, n: int = 9) -> Tuple[pd.Series, pd.Series]:
    low_n = df["Low"].rolling(n).min()
    high_n = df["High"].rolling(n).max()
    rsv = ((df["Close"] - low_n) / (high_n - low_n).replace(0, pd.NA)) * 100
    rsv = rsv.fillna(50)

    k_values: List[float] = []
    d_values: List[float] = []
    k_prev = 50.0
    d_prev = 50.0
    for r in rsv.tolist():
        k_now = (2 / 3) * k_prev + (1 / 3) * float(r)
        d_now = (2 / 3) * d_prev + (1 / 3) * k_now
        k_values.append(k_now)
        d_values.append(d_now)
        k_prev, d_prev = k_now, d_now
    return pd.Series(k_values, index=df.index), pd.Series(d_values, index=df.index)


def compute_bollinger(close: pd.Series, n: int = 20, k: float = 2.0):
    mid = close.rolling(n).mean()
    std = close.rolling(n).std()
    upper = mid + k * std
    lower = mid - k * std
    return upper, mid, lower


def compute_rsi(close: pd.Series, n: int = 14) -> Optional[float]:
    if len(close) < n + 1:
        return None
    delta = close.diff()
    gain = delta.where(delta > 0, 0).rolling(n).mean()
    loss = -delta.where(delta < 0, 0).rolling(n).mean()
    last_gain = gain.iloc[-1]
    last_loss = loss.iloc[-1]
    if pd.isna(last_gain) or pd.isna(last_loss):
        return None
    if last_loss == 0:
        return 100.0 if last_gain > 0 else 50.0
    rs = float(last_gain) / float(last_loss)
    return round(100 - (100 / (1 + rs)), 2)


# ────────────────────────────────────────────────────────────────────────────
# Charts — v4.8：加入 MA240，所有均線預設顯示
# ────────────────────────────────────────────────────────────────────────────
def make_combined_chart(df: pd.DataFrame) -> str:
    dates = df["Date"].dt.strftime("%Y-%m-%d") if hasattr(df["Date"], "dt") else pd.to_datetime(df["Date"]).dt.strftime("%Y-%m-%d")

    k_series, d_series = compute_kd(df)
    upper, mid, lower = compute_bollinger(df["Close"])

    fig = make_subplots(
        rows=3, cols=1, shared_xaxes=True,
        row_heights=[0.62, 0.18, 0.20],
        vertical_spacing=0.025,
        specs=[[{}], [{}], [{}]],
    )

    fig.add_trace(
        go.Candlestick(
            x=dates, open=df["Open"], high=df["High"], low=df["Low"], close=df["Close"],
            increasing_line_color="#ef4444", decreasing_line_color="#22c55e",
            increasing_fillcolor="#ef4444", decreasing_fillcolor="#22c55e",
            name="K 線", showlegend=False,
        ),
        row=1, col=1,
    )

    # v4.8：加入 MA240，所有均線預設 visible=True（不再用 legendonly）
    ma_specs = [
        (5,   "#fbbf24"),
        (10,  "#fb923c"),
        (20,  "#60a5fa"),
        (30,  "#2dd4bf"),
        (60,  "#a78bfa"),
        (120, "#f472b6"),
        (240, "#f87171"),   # 新增 MA240，淺紅色
    ]
    for window, color in ma_specs:
        if len(df) >= window:
            fig.add_trace(
                go.Scatter(
                    x=dates, y=df["Close"].rolling(window).mean(),
                    mode="lines", name=f"MA{window}",
                    line=dict(width=1.2, color=color),
                    visible=True,   # 全部預設顯示
                ),
                row=1, col=1,
            )

    if len(df) >= 20:
        fig.add_trace(
            go.Scatter(x=dates, y=upper, mode="lines", name="布林上軌",
                       line=dict(width=1, color="rgba(148,163,184,.5)", dash="dot"),
                       showlegend=False),
            row=1, col=1,
        )
        fig.add_trace(
            go.Scatter(x=dates, y=lower, mode="lines", name="布林下軌",
                       line=dict(width=1, color="rgba(148,163,184,.5)", dash="dot"),
                       fill="tonexty", fillcolor="rgba(148,163,184,.06)",
                       showlegend=False),
            row=1, col=1,
        )

    vol_lots = df["Volume"].fillna(0) / 1000
    fig.add_trace(
        go.Bar(
            x=dates, y=vol_lots,
            marker_color=["#ef4444" if c >= o else "#22c55e" for c, o in zip(df["Close"], df["Open"])],
            name="成交量(張)", showlegend=False,
        ),
        row=2, col=1,
    )

    fig.add_trace(
        go.Scatter(x=dates, y=k_series, mode="lines", name="K", line=dict(width=1.4, color="#f59e0b")),
        row=3, col=1,
    )
    fig.add_trace(
        go.Scatter(x=dates, y=d_series, mode="lines", name="D", line=dict(width=1.4, color="#3b82f6")),
        row=3, col=1,
    )
    fig.add_hline(y=80, line=dict(color="rgba(239,68,68,.3)", width=1, dash="dot"), row=3, col=1)
    fig.add_hline(y=20, line=dict(color="rgba(34,197,94,.3)", width=1, dash="dot"), row=3, col=1)

    fig.update_layout(
        paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)",
        font=dict(color="#94a3b8", size=11),
        margin=dict(l=8, r=8, t=8, b=6), height=430,
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1,
                    font=dict(size=11), bgcolor="rgba(0,0,0,0)"),
        hovermode="x unified", dragmode="pan",
    )
    fig.update_xaxes(gridcolor="#1e293b", rangeslider_visible=False, type="category",
                     showspikes=True, spikecolor="#475569", spikethickness=1, spikemode="across")
    fig.update_yaxes(gridcolor="#1e293b", row=1, col=1)
    fig.update_yaxes(gridcolor="#1e293b", row=2, col=1, title_text="量(張)", title_font=dict(size=10))
    fig.update_yaxes(gridcolor="#1e293b", row=3, col=1, title_text="KD", title_font=dict(size=10), range=[0, 100])

    return fig.to_json()


# ────────────────────────────────────────────────────────────────────────────
# Stock data — v4.8 加入 ma240
# ────────────────────────────────────────────────────────────────────────────
def fetch_stock_data(symbol: str, period: str = DEFAULT_PERIOD) -> Dict[str, Any]:
    cache_key = f"{symbol}:{period}"
    cached = stock_cache.get(cache_key)
    if cached is not None:
        return cached

    try:
        df, suffix = fetch_yf_history(symbol, period)
        if df.empty:
            return error_result(symbol, "Yahoo Finance 沒有回傳股價資料（可能代號錯誤或暫時無回應）")

        if len(df) < 2:
            return error_result(symbol, "資料筆數不足，至少需要兩日才能計算漲跌")

        df = df.dropna(subset=["Open", "Close", "High", "Low"]).reset_index(drop=True)
        if len(df) < 2:
            return error_result(symbol, "可用交易日資料不足")

        latest = df.iloc[-1]
        previous = df.iloc[-2]

        prev_close = safe_float(previous["Close"]) or 0
        last_close = safe_float(latest["Close"]) or 0
        change = last_close - prev_close
        change_pct = (change / prev_close * 100) if prev_close else 0

        close = df["Close"]
        ma5   = close.rolling(5).mean().iloc[-1]   if len(df) >= 5   else None
        ma10  = close.rolling(10).mean().iloc[-1]  if len(df) >= 10  else None
        ma20  = close.rolling(20).mean().iloc[-1]  if len(df) >= 20  else None
        ma30  = close.rolling(30).mean().iloc[-1]  if len(df) >= 30  else None
        ma60  = close.rolling(60).mean().iloc[-1]  if len(df) >= 60  else None
        ma120 = close.rolling(120).mean().iloc[-1] if len(df) >= 120 else None
        ma240 = close.rolling(240).mean().iloc[-1] if len(df) >= 240 else None  # v4.8 新增

        rsi = compute_rsi(close)

        avg_vol20 = df["Volume"].rolling(20).mean().iloc[-1] if len(df) >= 20 else None

        change5 = None
        if len(df) >= 6:
            base = safe_float(df["Close"].iloc[-6])
            if base:
                change5 = round((last_close / base - 1) * 100, 2)

        try:
            k_series, d_series = compute_kd(df)
            kd_k = round(float(k_series.iloc[-1]), 2)
            kd_d = round(float(d_series.iloc[-1]), 2)
        except Exception:
            kd_k = kd_d = None

        vol = safe_int(latest["Volume"])
        vol_ratio = None
        if avg_vol20 and pd.notna(avg_vol20) and avg_vol20 > 0:
            vol_ratio = round(vol / float(avg_vol20), 2)

        if is_index_symbol(symbol):
            market = "INDEX"
        elif suffix == ".TW":
            market = "TWSE"
        elif suffix == ".TWO":
            market = "TPEx"
        else:
            market = "?"

        last_date_obj = latest["Date"]
        if hasattr(last_date_obj, "date"):
            last_date_obj = last_date_obj.date()
        is_today_bar = (last_date_obj == datetime.now().date())

        result: Dict[str, Any] = {
            "symbol": symbol,
            "name": get_name_by_symbol(symbol),
            "market": market,
            "tags": get_tags_by_symbol(symbol),
            "error": False,
            "price": safe_float(last_close),
            "prev_close": safe_float(prev_close),
            "change": safe_float(change),
            "change_pct": round(change_pct, 2),
            "open": safe_float(latest["Open"]),
            "high": safe_float(latest["High"]),
            "low": safe_float(latest["Low"]),
            "volume_lots": vol // 1000,
            "volume_shares": vol,
            "avg_vol20_lots": int(avg_vol20 // 1000) if avg_vol20 and pd.notna(avg_vol20) else None,
            "vol_ratio": vol_ratio,
            "ma5": safe_float(ma5),
            "ma10": safe_float(ma10),
            "ma20": safe_float(ma20),
            "ma30": safe_float(ma30),
            "ma60": safe_float(ma60),
            "ma120": safe_float(ma120),
            "ma240": safe_float(ma240),   # v4.8 新增
            "rsi14": rsi,
            "kd_k": kd_k,
            "kd_d": kd_d,
            "change5": change5,
            "support_20d": safe_float(df["Low"].tail(min(20, len(df))).min()),
            "resistance_20d": safe_float(df["High"].tail(min(20, len(df))).max()),
            "support_60d": safe_float(df["Low"].tail(min(60, len(df))).min()),
            "resistance_60d": safe_float(df["High"].tail(min(60, len(df))).max()),
            "is_today_bar": is_today_bar,
            "last_bar_date": str(last_date_obj),
            "chart": make_combined_chart(df),
            "updated_at": now_str(),
        }
        stock_cache.set(cache_key, result, ttl=60)
        return result

    except Exception as exc:
        logger.exception("抓取股價失敗 %s", symbol)
        return error_result(symbol, str(exc))


# ────────────────────────────────────────────────────────────────────────────
# 三大法人（TWSE T86 + TPEx）— v4.7 重寫解析
# ────────────────────────────────────────────────────────────────────────────
def _norm_flow_key(value: Any) -> str:
    text = str(value)
    text = re.sub(r"<[^>]+>", "", text)
    text = text.replace("　", "")
    text = re.sub(r"[\s\r\n\t]+", "", text)
    text = text.replace("（", "(").replace("）", ")")
    text = text.replace("－", "-").replace("—", "-").replace("─", "-")
    return text.strip()


def _flatten_columns(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    if isinstance(out.columns, pd.MultiIndex):
        out.columns = [
            " ".join([str(x).strip() for x in col if str(x).strip() and "Unnamed" not in str(x)]).strip()
            for col in out.columns
        ]
    else:
        out.columns = [str(c).strip() for c in out.columns]
    out.columns = [_norm_flow_key(c) for c in out.columns]
    return out


def _payload_table(payload: Dict[str, Any]) -> Tuple[List[Any], List[Any]]:
    fields = payload.get("fields") or payload.get("columns") or []
    data = payload.get("data") or payload.get("aaData") or []
    tables = payload.get("tables")
    if (not fields or not data) and isinstance(tables, list) and tables:
        first = tables[0] if isinstance(tables[0], dict) else {}
        fields = fields or first.get("fields") or first.get("columns") or []
        data = data or first.get("data") or first.get("aaData") or []
    stat = payload.get("stat")
    if (not fields or not data) and isinstance(stat, dict):
        fields = fields or stat.get("fields") or []
        data = data or stat.get("data") or []
    return fields, data


def _parse_twse_t86_table(fields: List[Any], rows: List[Any]) -> Dict[str, Dict[str, Any]]:
    norm = [_norm_flow_key(f) for f in fields]

    def find_idx(*tokens: str, exclude: Tuple[str, ...] = ()) -> int:
        for i, k in enumerate(norm):
            if all(t in k for t in tokens) and not any(e in k for e in exclude):
                return i
        return -1

    code_idx = find_idx("證券代號")
    if code_idx < 0:
        code_idx = find_idx("代號")
    if code_idx < 0:
        return {}

    foreign_main_idx = find_idx("外陸資", "買賣超", "不含外資自營商")
    if foreign_main_idx < 0:
        foreign_main_idx = find_idx("外資及陸資", "買賣超", "不含外資自營商")
    if foreign_main_idx < 0:
        foreign_main_idx = find_idx("外陸資", "買賣超", exclude=("自營商",))
    if foreign_main_idx < 0:
        foreign_main_idx = find_idx("外資及陸資", "買賣超", exclude=("自營商",))
    foreign_dealer_idx = find_idx("外資自營商", "買賣超", exclude=("不含", "外陸資", "外資及陸資"))

    trust_idx = find_idx("投信", "買賣超")

    dealer_total_idx = find_idx("自營商", "買賣超", exclude=("自行", "避險", "外資", "不含"))
    dealer_self_idx = find_idx("自營商", "買賣超", "自行", exclude=("外資", "不含"))
    dealer_hedge_idx = find_idx("自營商", "買賣超", "避險", exclude=("外資", "不含"))

    total_idx = find_idx("三大法人", "買賣超")
    if total_idx < 0:
        total_idx = find_idx("合計", "買賣超")

    table: Dict[str, Dict[str, Any]] = {}
    for row in rows:
        if not isinstance(row, (list, tuple)):
            continue
        if code_idx >= len(row):
            continue
        code_match = re.search(r"\d{4}", str(row[code_idx]))
        if not code_match:
            continue
        code = code_match.group(0)

        def _v(idx: int) -> int:
            if idx < 0 or idx >= len(row):
                return 0
            return safe_int(row[idx])

        foreign_main = _v(foreign_main_idx)
        foreign_dealer = _v(foreign_dealer_idx)
        foreign_total = foreign_main + foreign_dealer

        trust = _v(trust_idx)

        if dealer_total_idx >= 0:
            dealer = _v(dealer_total_idx)
        else:
            dealer = _v(dealer_self_idx) + _v(dealer_hedge_idx)

        if total_idx >= 0:
            total = _v(total_idx)
        else:
            total = foreign_total + trust + dealer

        table[code] = {
            "foreign": foreign_total,
            "trust": trust,
            "dealer": dealer,
            "total": total,
            "source": "TWSE",
        }
    return table


def _parse_flow_html(text: str, source: str) -> Dict[str, Dict[str, Any]]:
    try:
        tables = pd.read_html(StringIO(text))
    except Exception:
        return {}
    for df in tables:
        df = _flatten_columns(df)
        cols = [str(c) for c in df.columns]
        joined = "|".join(cols)
        if not any(t in joined for t in ("證券代號", "代號", "股票代號")):
            continue
        fields = list(df.columns)
        rows = df.fillna(0).values.tolist()
        if source == "TWSE":
            parsed = _parse_twse_t86_table(fields, rows)
        else:
            parsed = _parse_tpex_flow_table(fields, rows)
        if parsed:
            return parsed
    return {}


def _parse_tpex_flow_table(fields: List[Any], rows: List[Any]) -> Dict[str, Dict[str, Any]]:
    norm = [_norm_flow_key(f) for f in fields]

    def find_idx(*tokens: str, exclude: Tuple[str, ...] = ()) -> int:
        for i, k in enumerate(norm):
            if all(t in k for t in tokens) and not any(e in k for e in exclude):
                return i
        return -1

    code_idx = find_idx("代號")
    if code_idx < 0:
        code_idx = find_idx("代碼")
    if code_idx < 0:
        return {}

    foreign_main_idx = find_idx("外資及陸資", "買賣超", "不含外資自營商")
    if foreign_main_idx < 0:
        foreign_main_idx = find_idx("外資", "買賣超", "不含")
    if foreign_main_idx < 0:
        foreign_main_idx = find_idx("外資及陸資", "買賣超", exclude=("自營商",))
    if foreign_main_idx < 0:
        foreign_main_idx = find_idx("外資", "買賣超", exclude=("自營商",))
    foreign_dealer_idx = find_idx("外資自營商", "買賣超", exclude=("不含", "外陸資", "外資及陸資"))

    trust_idx = find_idx("投信", "買賣超")

    dealer_total_idx = find_idx("自營商", "買賣超", exclude=("自行", "避險", "外資", "不含"))
    dealer_self_idx = find_idx("自營商", "買賣超", "自行", exclude=("外資", "不含"))
    dealer_hedge_idx = find_idx("自營商", "買賣超", "避險", exclude=("外資", "不含"))

    total_idx = find_idx("三大法人", "買賣超")
    if total_idx < 0:
        total_idx = find_idx("合計", "買賣超")

    table: Dict[str, Dict[str, Any]] = {}
    for row in rows:
        if not isinstance(row, (list, tuple)):
            continue
        if code_idx >= len(row):
            continue
        code_match = re.search(r"\d{4}", str(row[code_idx]))
        if not code_match:
            continue
        code = code_match.group(0)

        def _v(idx: int) -> int:
            if idx < 0 or idx >= len(row):
                return 0
            return safe_int(row[idx])

        foreign_main = _v(foreign_main_idx)
        foreign_dealer = _v(foreign_dealer_idx)
        foreign_total = foreign_main + foreign_dealer

        trust = _v(trust_idx)

        if dealer_total_idx >= 0:
            dealer = _v(dealer_total_idx)
        else:
            dealer = _v(dealer_self_idx) + _v(dealer_hedge_idx)

        if total_idx >= 0:
            total = _v(total_idx)
        else:
            total = foreign_total + trust + dealer

        table[code] = {
            "foreign": foreign_total,
            "trust": trust,
            "dealer": dealer,
            "total": total,
            "source": "TPEx",
        }
    return table


def _fetch_twse_t86_for_date(date_str: str) -> Dict[str, Dict[str, Any]]:
    cache_key = f"TWSE:{date_str}"
    cached = flow_date_cache.get(cache_key)
    if cached is not None:
        return cached

    url = f"https://www.twse.com.tw/rwd/zh/fund/T86?date={date_str}&selectType=ALLBUT0999&response=json"
    headers = {**OFFICIAL_HEADERS, "Referer": "https://www.twse.com.tw/zh/trading/foreign/t86.html"}

    try:
        res = http_session.get(url, timeout=8, headers=headers)
        res.raise_for_status()
        text = (res.text or "").strip()
        if not text:
            flow_date_cache.set(cache_key, {}, ttl=60 * 30)
            return {}

        if text[0] in "{[":
            try:
                payload = res.json()
            except Exception:
                payload = None
            if isinstance(payload, dict):
                stat = payload.get("stat") or "OK"
                if stat != "OK" and "OK" not in str(stat):
                    flow_date_cache.set(cache_key, {}, ttl=60 * 30)
                    return {}
                fields, data = _payload_table(payload)
                if fields and data:
                    parsed = _parse_twse_t86_table(fields, data)
                    if parsed:
                        flow_date_cache.set(cache_key, parsed, ttl=60 * 60 * 24)
                        return parsed

        if "<table" in text.lower() or "<tr" in text.lower():
            parsed = _parse_flow_html(text, "TWSE")
            if parsed:
                flow_date_cache.set(cache_key, parsed, ttl=60 * 60 * 24)
                return parsed
    except Exception as exc:
        logger.debug("TWSE T86 %s 失敗：%s", date_str, exc)

    flow_date_cache.set(cache_key, {}, ttl=60 * 30)
    return {}


def _fetch_tpex_flow_for_date(date_str: str) -> Dict[str, Dict[str, Any]]:
    cache_key = f"TPEx:{date_str}"
    cached = flow_date_cache.get(cache_key)
    if cached is not None:
        return cached

    roc = roc_date(date_str)
    ad = f"{date_str[:4]}/{date_str[4:6]}/{date_str[6:]}"

    attempts = [
        ("https://www.tpex.org.tw/www/zh-tw/insti/dailyTrade",
         {"date": ad, "type": "Daily", "id": "", "response": "json"}),
        ("https://www.tpex.org.tw/www/zh-tw/insti/dailyTrade",
         {"date": roc, "type": "Daily", "response": "json"}),
        ("https://www.tpex.org.tw/web/stock/3insti/daily_trade/3itrade_hedge_result.php",
         {"l": "zh-tw", "se": "AL", "t": "D", "d": roc, "o": "json"}),
        ("https://www.tpex.org.tw/web/stock/3insti/daily_trade/3itrade_hedge_result.php",
         {"l": "zh-tw", "se": "AL", "t": "D", "d": roc, "o": "htm"}),
    ]

    for url, params in attempts:
        try:
            res = http_session.get(url, params=params, timeout=8, headers={
                **OFFICIAL_HEADERS,
                "Referer": "https://www.tpex.org.tw/",
            })
            res.raise_for_status()
            text = (res.text or "").strip()
            if not text:
                continue

            if text[0] in "{[":
                try:
                    payload = res.json()
                except Exception:
                    payload = None
                if isinstance(payload, dict):
                    fields, data = _payload_table(payload)
                    if fields and data:
                        parsed = _parse_tpex_flow_table(fields, data)
                        if parsed:
                            flow_date_cache.set(cache_key, parsed, ttl=60 * 60 * 24)
                            return parsed

            if "<table" in text.lower() or "<tr" in text.lower():
                parsed = _parse_flow_html(text, "TPEx")
                if parsed:
                    flow_date_cache.set(cache_key, parsed, ttl=60 * 60 * 24)
                    return parsed
        except Exception as exc:
            logger.debug("TPEx flow %s %s 失敗：%s", date_str, url, exc)
            continue

    flow_date_cache.set(cache_key, {}, ttl=60 * 30)
    return {}


def _fetch_flow_for_date(date_str: str, market: Optional[str]) -> Dict[str, Dict[str, Any]]:
    if market == "TWSE":
        return _fetch_twse_t86_for_date(date_str)
    if market == "TPEx":
        return _fetch_tpex_flow_for_date(date_str)
    merged: Dict[str, Dict[str, Any]] = {}
    for table in (_fetch_twse_t86_for_date(date_str), _fetch_tpex_flow_for_date(date_str)):
        merged.update(table or {})
    return merged


def fetch_institutional_flow(symbol: str, days: int = 30, market: Optional[str] = None) -> Dict[str, Any]:
    if is_index_symbol(symbol):
        return {
            "symbol": symbol,
            "name": get_name_by_symbol(symbol),
            "available": False,
            "latest": None,
            "history": [],
            "foreign_streak": None,
            "message": "大盤指數無個股級三大法人籌碼資料",
        }

    inferred_market = market or get_market_by_symbol(symbol)
    history: List[Dict[str, Any]] = []
    checked_dates = 0

    for date_str in _latest_available_dates(45):
        if datetime.strptime(date_str, "%Y%m%d").weekday() >= 5:
            continue
        checked_dates += 1
        table = _fetch_flow_for_date(date_str, inferred_market) or {}
        row = table.get(symbol)
        if not row:
            continue
        history.append(
            {
                "date": f"{date_str[:4]}-{date_str[4:6]}-{date_str[6:]}",
                **row,
            }
        )
        if len(history) >= days:
            break

    streak: Optional[int] = None
    if history:
        first = history[0].get("foreign", 0)
        sign = 1 if first > 0 else (-1 if first < 0 else 0)
        if sign != 0:
            count = 0
            for h in history:
                hv = h.get("foreign", 0)
                hsign = 1 if hv > 0 else (-1 if hv < 0 else 0)
                if hsign == sign:
                    count += 1
                else:
                    break
            streak = count * sign

    return {
        "symbol": symbol,
        "name": get_name_by_symbol(symbol),
        "market": inferred_market or "auto",
        "available": bool(history),
        "latest": history[0] if history else None,
        "history": history,
        "foreign_streak": streak,
        "message": ""
        if history
        else f"查無三大法人資料；已嘗試 {'上市 TWSE' if inferred_market == 'TWSE' else '上櫃 TPEx' if inferred_market == 'TPEx' else 'TWSE/TPEx'} 近 {checked_dates} 個交易日。",
    }


# ────────────────────────────────────────────────────────────────────────────
# 新聞
# ────────────────────────────────────────────────────────────────────────────
def fetch_news(symbol: str, name: Optional[str] = None, limit: int = 10) -> Dict[str, Any]:
    cache_key = f"news:{symbol}"
    cached = news_cache.get(cache_key)
    if cached is not None:
        return cached

    stock_name = name or get_name_by_symbol(symbol)
    if is_index_symbol(symbol):
        query = f"{stock_name} 台股 大盤"
    else:
        query = f"{symbol} {stock_name} 台股"
    rss_url = (
        "https://news.google.com/rss/search?q="
        + requests.utils.quote(query)
        + "&hl=zh-TW&gl=TW&ceid=TW:zh-Hant"
    )

    try:
        feed = feedparser.parse(rss_url)
        items = []
        for entry in feed.entries[:limit]:
            items.append(
                {
                    "title": getattr(entry, "title", ""),
                    "link": getattr(entry, "link", "#"),
                    "published": getattr(entry, "published", ""),
                    "source": getattr(getattr(entry, "source", None), "title", ""),
                }
            )
        result = {
            "symbol": symbol,
            "name": stock_name,
            "items": items,
            "message": "" if items else "目前沒有抓到新聞",
        }
        news_cache.set(cache_key, result, ttl=300)
        return result
    except Exception as exc:
        logger.warning("新聞抓取失敗 %s: %s", symbol, exc)
        return {"symbol": symbol, "name": stock_name, "items": [], "message": str(exc)}


# ────────────────────────────────────────────────────────────────────────────
# 基本面
# ────────────────────────────────────────────────────────────────────────────
def _compact_large_number(value: Any) -> Optional[str]:
    n = normalize_number(value)
    if n is None:
        return None
    abs_n = abs(n)
    if abs_n >= 1_0000_0000_0000:
        return f"{n / 1_0000_0000_0000:.2f} 兆"
    if abs_n >= 1_0000_0000:
        return f"{n / 1_0000_0000:.2f} 億"
    if abs_n >= 1_0000:
        return f"{n / 1_0000:.2f} 萬"
    return f"{n:.0f}"


def _pct_from_raw(value: Any) -> Optional[float]:
    n = normalize_number(value)
    if n is None:
        return None
    return round(n * 100, 2) if abs(n) <= 1 else round(n, 2)


def _get_info_with_fallback(symbol: str, market: Optional[str] = None) -> Tuple[Dict[str, Any], str]:
    candidates = []
    if is_index_symbol(symbol):
        candidates = [symbol]
    elif market == "TPEx":
        candidates = [symbol + ".TWO", symbol + ".TW"]
    else:
        candidates = [symbol + ".TW", symbol + ".TWO"]

    for yf_symbol in candidates:
        try:
            info = yf.Ticker(yf_symbol).info or {}
            if info and (info.get("regularMarketPrice") or info.get("marketCap") or info.get("trailingPE")):
                return info, yf_symbol
        except Exception as exc:
            logger.warning("fundamental %s 失敗：%s", yf_symbol, exc)
    return {}, candidates[0]


def fetch_fundamental_data(symbol: str, market: Optional[str] = None) -> Dict[str, Any]:
    if is_index_symbol(symbol):
        return {
            "symbol": symbol,
            "name": get_name_by_symbol(symbol),
            "available": False,
            "message": "大盤指數無個股基本面資料",
            "updated_at": now_str(),
        }

    cache_key = f"fund:{symbol}:{market or ''}"
    cached = fundamental_cache.get(cache_key)
    if cached is not None:
        return cached

    info, yf_symbol = _get_info_with_fallback(symbol, market)
    if not info:
        result = {
            "symbol": symbol,
            "name": get_name_by_symbol(symbol),
            "available": False,
            "message": "Yahoo Finance 暫時沒有回傳基本面資料",
            "updated_at": now_str(),
        }
        fundamental_cache.set(cache_key, result, ttl=60 * 30)
        return result

    result = {
        "symbol": symbol,
        "yf_symbol": yf_symbol,
        "name": get_name_by_symbol(symbol),
        "available": True,
        "currency": info.get("currency") or "TWD",
        "market_cap": safe_float(info.get("marketCap"), 0),
        "market_cap_text": _compact_large_number(info.get("marketCap")),
        "trailing_pe": safe_float(info.get("trailingPE"), 2),
        "forward_pe": safe_float(info.get("forwardPE"), 2),
        "price_to_book": safe_float(info.get("priceToBook"), 2),
        "eps_ttm": safe_float(info.get("trailingEps"), 2),
        "revenue_growth_pct": _pct_from_raw(info.get("revenueGrowth")),
        "earnings_growth_pct": _pct_from_raw(info.get("earningsGrowth")),
        "profit_margin_pct": _pct_from_raw(info.get("profitMargins")),
        "gross_margin_pct": _pct_from_raw(info.get("grossMargins")),
        "operating_margin_pct": _pct_from_raw(info.get("operatingMargins")),
        "roe_pct": _pct_from_raw(info.get("returnOnEquity")),
        "debt_to_equity": safe_float(info.get("debtToEquity"), 2),
        "dividend_yield_pct": _pct_from_raw(info.get("dividendYield")),
        "fifty_two_week_high": safe_float(info.get("fiftyTwoWeekHigh"), 2),
        "fifty_two_week_low": safe_float(info.get("fiftyTwoWeekLow"), 2),
        "target_mean_price": safe_float(info.get("targetMeanPrice"), 2),
        "recommendation": info.get("recommendationKey"),
        "updated_at": now_str(),
    }
    fundamental_cache.set(cache_key, result, ttl=60 * 60 * 6)
    return result


def _latest_available_dates(limit: int = 45) -> List[str]:
    today = datetime.now()
    return [(today - timedelta(days=i)).strftime("%Y%m%d") for i in range(limit)]


def _sum_flow_history(flow: Dict[str, Any]) -> Dict[str, Any]:
    history = flow.get("history", []) if flow else []
    totals = {"foreign": 0, "trust": 0, "dealer": 0, "total": 0}
    for row in history:
        for k in totals:
            totals[k] += int(row.get(k) or 0)
    latest = history[0] if history else None
    tone = "無資料"
    if history:
        if totals["total"] > 0 and totals["foreign"] > 0:
            tone = "偏多"
        elif totals["total"] < 0 and totals["foreign"] < 0:
            tone = "偏空"
        else:
            tone = "分歧"
    return {
        "available": bool(history),
        "days": len(history),
        "latest": latest,
        "sum_foreign_lots": round(totals["foreign"] / 1000),
        "sum_trust_lots": round(totals["trust"] / 1000),
        "sum_dealer_lots": round(totals["dealer"] / 1000),
        "sum_total_lots": round(totals["total"] / 1000),
        "foreign_streak": flow.get("foreign_streak") if flow else None,
        "tone": tone,
    }


# ────────────────────────────────────────────────────────────────────────────
# 融資融券（v4.7）
# ────────────────────────────────────────────────────────────────────────────
def _find_col(columns, keywords: List[str]) -> Optional[str]:
    clean = [(c, _norm_flow_key(c)) for c in columns]
    for kw in keywords:
        kw_clean = _norm_flow_key(kw)
        for original, c in clean:
            if kw_clean in c:
                return original
    return None


def _normalize_tw_date(date_str: str, slash: bool = False) -> str:
    y, m, d = int(date_str[:4]), int(date_str[4:6]), int(date_str[6:])
    return f"{y}/{m:02d}/{d:02d}" if slash else f"{y - 1911}/{m:02d}/{d:02d}"


def _parse_margin_row(symbol: str, rec: Dict[str, Any], date_str: str, source: str) -> Optional[Dict[str, Any]]:
    def find_value(*tokens: str, exclude: Tuple[str, ...] = ()) -> Any:
        toks = [_norm_flow_key(t) for t in tokens]
        excs = [_norm_flow_key(e) for e in exclude]
        for key, value in rec.items():
            if all(t in key for t in toks) and not any(e in key for e in excs):
                return value
        return None

    def vi(*tokens: str, exclude: Tuple[str, ...] = ()) -> int:
        return safe_int(find_value(*tokens, exclude=exclude))

    code_raw = find_value("代號") or find_value("代碼") or ""
    m = re.search(r"\d{4}", str(code_raw))
    if not m or m.group(0) != symbol:
        return None

    margin_buy = vi("融資", "買進", exclude=("融券",))
    margin_sell = vi("融資", "賣出", exclude=("融券",))
    margin_repay = vi("融資", "現金償還")
    if margin_repay == 0:
        margin_repay = vi("融資", "償還")
    margin_balance = vi("融資", "今日餘額", exclude=("融券",))
    if margin_balance == 0:
        margin_balance = vi("融資", "餘額", exclude=("融券", "前日", "昨日", "限額"))
    margin_prev = vi("融資", "前日餘額", exclude=("融券",))
    if margin_prev == 0:
        margin_prev = vi("融資", "昨日餘額", exclude=("融券",))

    short_buy = vi("融券", "買進")
    short_sell = vi("融券", "賣出")
    short_repay = vi("融券", "現券償還")
    if short_repay == 0:
        short_repay = vi("融券", "償還")
    short_balance = vi("融券", "今日餘額")
    if short_balance == 0:
        short_balance = vi("融券", "餘額", exclude=("前日", "昨日", "限額"))
    short_prev = vi("融券", "前日餘額")
    if short_prev == 0:
        short_prev = vi("融券", "昨日餘額")

    margin_change = (margin_balance - margin_prev) if margin_prev else (margin_buy - margin_sell - margin_repay)
    short_change = (short_balance - short_prev) if short_prev else (short_sell - short_buy - short_repay)

    def maybe_lots(v: int) -> int:
        return int(round(v / 1000)) if abs(v) > 5_000_000 else int(v)

    return {
        "symbol": symbol,
        "available": True,
        "date": f"{date_str[:4]}-{date_str[4:6]}-{date_str[6:]}",
        "source": source,
        "margin_buy_lots": maybe_lots(margin_buy),
        "margin_sell_lots": maybe_lots(margin_sell),
        "margin_cash_repay_lots": maybe_lots(margin_repay),
        "margin_balance_lots": maybe_lots(margin_balance),
        "short_buy_lots": maybe_lots(short_buy),
        "short_sell_lots": maybe_lots(short_sell),
        "short_cash_repay_lots": maybe_lots(short_repay),
        "short_balance_lots": maybe_lots(short_balance),
        "margin_change_lots": maybe_lots(margin_change),
        "short_change_lots": maybe_lots(short_change),
        "tone": "融資增加" if margin_change > 0 else ("融資減少" if margin_change < 0 else "中性"),
        "message": "",
        "updated_at": now_str(),
    }


def _scan_margin_table(fields: List[Any], data: List[Any], symbol: str, date_str: str, source: str) -> Optional[Dict[str, Any]]:
    norm_fields = [_norm_flow_key(f) for f in fields]
    for row in data:
        if isinstance(row, dict):
            rec = {_norm_flow_key(k): v for k, v in row.items()}
        elif isinstance(row, (list, tuple)):
            rec = dict(zip(norm_fields, row))
        else:
            continue
        parsed = _parse_margin_row(symbol, rec, date_str, source)
        if parsed:
            return parsed
    return None


def _fetch_twse_margin_for_date(symbol: str, date_str: str) -> Optional[Dict[str, Any]]:
    url = f"https://www.twse.com.tw/rwd/zh/marginTrading/MI_MARGN?date={date_str}&selectType=ALL&response=json"
    headers = {**OFFICIAL_HEADERS, "Referer": "https://www.twse.com.tw/zh/trading/exchange/MI_MARGN.html"}

    try:
        res = http_session.get(url, timeout=8, headers=headers)
        res.raise_for_status()
        payload = res.json()
        stat = payload.get("stat") or "OK"
        if stat != "OK" and "OK" not in str(stat):
            return None

        candidates: List[Tuple[List[Any], List[Any]]] = []
        if isinstance(payload.get("tables"), list):
            for tbl in payload["tables"]:
                f = tbl.get("fields") or []
                d = tbl.get("data") or []
                if f and d:
                    candidates.append((f, d))
        if not candidates:
            f = payload.get("fields") or []
            d = payload.get("data") or []
            if f and d:
                candidates.append((f, d))

        for fields, data in candidates:
            joined = "|".join(_norm_flow_key(f) for f in fields)
            if "股票代號" not in joined and "證券代號" not in joined and "代號" not in joined:
                continue
            result = _scan_margin_table(fields, data, symbol, date_str, "TWSE")
            if result:
                return result
    except Exception as exc:
        logger.debug("TWSE margin %s %s 失敗：%s", symbol, date_str, exc)
    return None


def _fetch_tpex_margin_for_date(symbol: str, date_str: str) -> Optional[Dict[str, Any]]:
    roc = _normalize_tw_date(date_str, slash=False)
    ad = _normalize_tw_date(date_str, slash=True)

    attempts = [
        ("https://www.tpex.org.tw/www/zh-tw/margin/balance",
         {"date": ad, "id": "", "response": "json"}),
        ("https://www.tpex.org.tw/www/zh-tw/margin/balance",
         {"date": roc, "response": "json"}),
        ("https://www.tpex.org.tw/web/stock/margin_trading/margin_balance/margin_bal_result.php",
         {"l": "zh-tw", "o": "json", "d": roc}),
    ]

    for url, params in attempts:
        try:
            res = http_session.get(url, params=params, timeout=8, headers={
                **OFFICIAL_HEADERS,
                "Referer": "https://www.tpex.org.tw/",
            })
            res.raise_for_status()
            text = (res.text or "").strip()
            if not text:
                continue

            if text[0] in "{[":
                try:
                    payload = res.json()
                except Exception:
                    payload = None
                if isinstance(payload, dict):
                    fields, data = _payload_table(payload)
                    if fields and data:
                        result = _scan_margin_table(fields, data, symbol, date_str, "TPEx")
                        if result:
                            return result

            if "<table" in text.lower():
                try:
                    tables = pd.read_html(StringIO(text))
                    for df in tables:
                        df = _flatten_columns(df)
                        norm_cols = list(df.columns)
                        for _, row in df.iterrows():
                            rec = dict(zip(norm_cols, row.tolist()))
                            parsed = _parse_margin_row(symbol, rec, date_str, "TPEx")
                            if parsed:
                                return parsed
                except Exception:
                    pass
        except Exception as exc:
            logger.debug("TPEx margin %s %s 失敗：%s", symbol, url, exc)
            continue
    return None


def fetch_margin_trading(symbol: str, market: Optional[str] = None) -> Dict[str, Any]:
    if is_index_symbol(symbol):
        return {"available": False, "message": "大盤指數無融資融券資料", "history": []}
    cache_key = f"margin:{symbol}:{market or ''}"
    cached = margin_cache.get(cache_key)
    if cached is not None:
        return cached

    preferred = ["TPEx", "TWSE"] if market == "TPEx" else ["TWSE", "TPEx"]
    errors: List[str] = []
    for date_str in _latest_available_dates(30):
        if datetime.strptime(date_str, "%Y%m%d").weekday() >= 5:
            continue
        for source in preferred:
            try:
                result = _fetch_tpex_margin_for_date(symbol, date_str) if source == "TPEx" else _fetch_twse_margin_for_date(symbol, date_str)
                if result:
                    margin_cache.set(cache_key, result, ttl=60 * 30)
                    return result
            except Exception as exc:
                errors.append(f"{source} {date_str}: {exc}")
                continue

    result = {
        "symbol": symbol,
        "available": False,
        "message": "暫時抓不到融資融券資料；可能官方端點延遲、該股不可融資券，或資料尚未公布。",
        "debug_hint": errors[-3:],
        "updated_at": now_str(),
    }
    margin_cache.set(cache_key, result, ttl=60 * 10)
    return result


# ────────────────────────────────────────────────────────────────────────────
# 月營收
# ────────────────────────────────────────────────────────────────────────────
def _parse_mops_revenue_table(symbol: str, table: pd.DataFrame, year: int, month: int, source: str) -> Optional[Dict[str, Any]]:
    df = _flatten_columns(table)
    if df.empty:
        return None

    code_col = _find_col(df.columns, ["公司代號", "代號", "股票代號"])
    name_col = _find_col(df.columns, ["公司名稱", "公司簡稱", "名稱"])
    revenue_col = _find_col(df.columns, ["當月營收", "本月營業收入淨額", "營業收入淨額", "本月營收"])
    mom_col = _find_col(df.columns, ["上月比較增減(%)", "上月比較增減％", "上月增減%", "月增率"])
    yoy_col = _find_col(df.columns, ["去年同月增減(%)", "去年同月增減％", "去年增減%", "年增率"])
    last_year_col = _find_col(df.columns, ["去年當月營收", "去年同月營收"])
    last_month_col = _find_col(df.columns, ["上月營收"])
    cum_col = _find_col(df.columns, ["當月累計營收", "本年累計營收", "累計營業收入"])
    cum_yoy_col = _find_col(df.columns, ["前期比較增減(%)", "累計增減%", "累計營收成長率"])

    if not code_col or not revenue_col:
        return None

    codes = df[code_col].astype(str).str.extract(r"(\d{4})", expand=False)
    hit = df[codes == symbol]
    if hit.empty:
        return None
    row = hit.iloc[0]

    current = safe_int(row.get(revenue_col))
    mom_pct = safe_float(row.get(mom_col)) if mom_col else None
    yoy_pct = safe_float(row.get(yoy_col)) if yoy_col else None
    last_year = safe_int(row.get(last_year_col)) if last_year_col else 0
    last_month = safe_int(row.get(last_month_col)) if last_month_col else 0
    cumulative = safe_int(row.get(cum_col)) if cum_col else 0
    cumulative_yoy_pct = safe_float(row.get(cum_yoy_col)) if cum_yoy_col else None

    return {
        "symbol": symbol,
        "name": str(row.get(name_col, get_name_by_symbol(symbol))).strip() if name_col else get_name_by_symbol(symbol),
        "available": True,
        "date": f"{year}-{month:02d}",
        "source": source,
        "revenue_thousand": current,
        "revenue_million": round(current / 1000, 2) if current else None,
        "last_month_revenue_thousand": last_month or None,
        "last_year_revenue_thousand": last_year or None,
        "cumulative_revenue_thousand": cumulative or None,
        "cumulative_yoy_pct": cumulative_yoy_pct,
        "mom_pct": mom_pct,
        "yoy_pct": yoy_pct,
        "tone": "成長" if (yoy_pct is not None and yoy_pct > 0) else ("衰退" if (yoy_pct is not None and yoy_pct < 0) else "中性"),
        "message": "",
        "updated_at": now_str(),
    }


def _fetch_mops_revenue_file(symbol: str, year: int, month: int, market_dir: str) -> Optional[Dict[str, Any]]:
    roc_year = year - 1911
    urls = [
        f"https://mops.twse.com.tw/nas/t21/{market_dir}/t21sc03_{roc_year}_{month}_0.html",
        f"https://mops.twse.com.tw/nas/t21/{market_dir}/t21sc03_{roc_year}_{month}.html",
        f"https://mopsov.twse.com.tw/nas/t21/{market_dir}/t21sc03_{roc_year}_{month}_0.html",
    ]
    for url in urls:
        try:
            html = requests.get(url, headers={**HTTP_HEADERS, "Referer": "https://mops.twse.com.tw/"}, timeout=HTTP_TIMEOUT)
            html.raise_for_status()
            html.encoding = "big5"
            tables = pd.read_html(StringIO(html.text))
            for table in tables:
                parsed = _parse_mops_revenue_table(symbol, table, year, month, f"MOPS-{market_dir}")
                if parsed:
                    return parsed
        except Exception as exc:
            logger.debug("MOPS 月營收讀取失敗 %s %s：%s", symbol, url, exc)
            continue
    return None


def fetch_monthly_revenue(symbol: str, market: Optional[str] = None) -> Dict[str, Any]:
    if is_index_symbol(symbol):
        return {"available": False, "message": "大盤指數無月營收資料"}
    cache_key = f"revenue:{symbol}:{market or ''}"
    cached = revenue_cache.get(cache_key)
    if cached is not None:
        return cached

    today = datetime.now()
    candidates: List[Tuple[int, int]] = []
    cursor = today.replace(day=1)
    for i in range(0, 8):
        d = cursor - timedelta(days=32 * i)
        candidates.append((d.year, d.month))

    market_dirs = ["otc", "sii"] if market == "TPEx" else ["sii", "otc"]
    errors: List[str] = []
    for year, month in candidates:
        for market_dir in market_dirs:
            try:
                result = _fetch_mops_revenue_file(symbol, year, month, market_dir)
                if result:
                    revenue_cache.set(cache_key, result, ttl=60 * 60 * 12)
                    return result
            except Exception as exc:
                errors.append(f"{market_dir} {year}-{month:02d}: {exc}")
                continue

    result = {
        "symbol": symbol,
        "available": False,
        "message": "暫時抓不到月營收資料；可能尚未公布、非一般產業公司，或 MOPS 暫時阻擋/格式變動。",
        "debug_hint": errors[-3:],
        "updated_at": now_str(),
    }
    revenue_cache.set(cache_key, result, ttl=60 * 10)
    return result


# ────────────────────────────────────────────────────────────────────────────
# 分析 / 評分
# ────────────────────────────────────────────────────────────────────────────
def build_extended_analysis(stock: Dict[str, Any], flow: Dict[str, Any], fundamental: Dict[str, Any], news_sentiment: Dict[str, Any], margin: Dict[str, Any], revenue: Dict[str, Any]) -> Dict[str, Any]:
    price = stock.get("price")
    ma20 = stock.get("ma20")
    ma60 = stock.get("ma60")
    vol_ratio = stock.get("vol_ratio")
    change5 = stock.get("change5")
    rsi = stock.get("rsi14")
    kd_k = stock.get("kd_k")
    kd_d = stock.get("kd_d")

    price_points = []
    if price and ma20:
        price_points.append("站上 MA20" if price >= ma20 else "跌破 MA20")
    if price and ma60:
        price_points.append("站上 MA60" if price >= ma60 else "跌破 MA60")
    if vol_ratio is not None:
        price_points.append(f"量比 {vol_ratio}，{'放量' if vol_ratio >= 1.5 else '量能普通'}")
    if change5 is not None:
        price_points.append(f"近 5 日漲跌 {change5:+.2f}%")

    chip = _sum_flow_history(flow)

    valuation_points = []
    for label, key, suffix in [("本益比", "trailing_pe", ""), ("股價淨值比", "price_to_book", ""), ("殖利率", "dividend_yield_pct", "%")]:
        v = fundamental.get(key) if fundamental else None
        valuation_points.append(f"{label} {v if v is not None else '-'}{suffix}")

    health_score = 50
    health_points = []
    roe = fundamental.get("roe_pct") if fundamental else None
    debt = fundamental.get("debt_to_equity") if fundamental else None
    margin_pct = fundamental.get("profit_margin_pct") if fundamental else None
    if roe is not None:
        health_score += 15 if roe >= 15 else (-10 if roe < 5 else 5)
        health_points.append(f"ROE {roe}%")
    if debt is not None:
        health_score += 10 if debt < 80 else (-12 if debt > 200 else 0)
        health_points.append(f"負債權益比 {debt}")
    if margin_pct is not None:
        health_score += 10 if margin_pct >= 15 else (-8 if margin_pct < 3 else 0)
        health_points.append(f"淨利率 {margin_pct}%")
    health_score = max(0, min(100, health_score))

    return {
        "price_energy": {
            "title": "價格與能量走勢",
            "tone": "偏多" if (price and ma20 and price >= ma20 and (vol_ratio or 0) >= 1) else ("偏弱" if price and ma20 and price < ma20 else "中性"),
            "points": price_points,
            "rsi14": rsi,
            "kd": f"{kd_k} / {kd_d}" if kd_k is not None and kd_d is not None else "-",
        },
        "chip_30d": chip,
        "margin_trading": margin,
        "monthly_revenue": revenue,
        "valuation_dividend": {
            "title": "估值與股利",
            "points": valuation_points,
            "target_mean_price": fundamental.get("target_mean_price") if fundamental else None,
            "tone": "估值偏高" if (fundamental.get("trailing_pe") or 0) > 40 else "中性",
        },
        "sentiment": news_sentiment,
        "financial_health": {
            "score": health_score,
            "tone": "健全" if health_score >= 70 else ("普通" if health_score >= 45 else "偏弱"),
            "points": health_points or ["Yahoo Finance 財務欄位不足"],
        },
    }


def find_curated_sector(symbol: str) -> Optional[str]:
    for sector, stocks in FALLBACK_STOCKS.items():
        if any(s.get("symbol") == symbol for s in stocks):
            return sector
    with catalog_lock:
        for sector, stocks in stock_catalog_cache.items():
            if any(s.get("symbol") == symbol for s in stocks):
                return sector
    return None


def analyze_news_sentiment(news: Dict[str, Any]) -> Dict[str, Any]:
    items = news.get("items", []) if news else []
    positive_keywords = [
        "創高", "大漲", "強攻", "受惠", "成長", "擴產", "旺", "獲利", "上修", "看好",
        "AI", "CPO", "CoWoS", "先進封裝", "訂單", "營收創高", "法說報喜", "買超",
    ]
    negative_keywords = [
        "下修", "衰退", "虧損", "賣超", "裁員", "減產", "違約", "調降", "疲弱",
        "利空", "跌停", "重挫", "庫存", "毛利率下滑", "匯損", "警示",
    ]
    pos_hits: List[str] = []
    neg_hits: List[str] = []
    score = 0
    for item in items[:10]:
        title = str(item.get("title", ""))
        for kw in positive_keywords:
            if kw.lower() in title.lower():
                score += 1
                if kw not in pos_hits:
                    pos_hits.append(kw)
        for kw in negative_keywords:
            if kw.lower() in title.lower():
                score -= 1
                if kw not in neg_hits:
                    neg_hits.append(kw)
    if not items:
        tone = "無資料"
    elif score >= 2:
        tone = "偏多"
    elif score <= -2:
        tone = "偏空"
    else:
        tone = "中性"
    return {
        "tone": tone,
        "score": score,
        "positive_hits": pos_hits[:6],
        "negative_hits": neg_hits[:6],
        "sample_size": len(items[:10]),
    }


def build_entry_decision(stock: Dict[str, Any], flow: Dict[str, Any], fundamental: Dict[str, Any], news_sentiment: Dict[str, Any], score: int) -> Dict[str, Any]:
    warnings: List[str] = []
    positives: List[str] = []

    price = stock.get("price")
    ma20 = stock.get("ma20")
    ma60 = stock.get("ma60")
    rsi = stock.get("rsi14")
    kd_k = stock.get("kd_k")
    kd_d = stock.get("kd_d")
    vol_ratio = stock.get("vol_ratio")
    change5 = stock.get("change5")
    support = stock.get("support_20d")
    resistance = stock.get("resistance_20d")

    if price and ma20:
        dist_ma20 = (price / ma20 - 1) * 100
        if dist_ma20 > 8:
            warnings.append(f"股價高於 MA20 約 {dist_ma20:.1f}%，短線偏追高")
        elif -3 <= dist_ma20 <= 4:
            positives.append("股價接近 MA20，進場風險相對可控")
        elif dist_ma20 < -5:
            warnings.append("股價跌破 MA20 較多，短線趨勢偏弱")

    if price and ma60:
        if price >= ma60:
            positives.append("股價站上 MA60，中期趨勢未明顯轉空")
        else:
            warnings.append("股價仍在 MA60 下方，中期趨勢需保守")

    if rsi is not None:
        if rsi >= 75:
            warnings.append("RSI 大於 75，容易遇到短線獲利了結")
        elif 45 <= rsi <= 65:
            positives.append("RSI 位於相對健康區間")
        elif rsi <= 30:
            positives.append("RSI 偏低，可能有跌深反彈條件")

    if kd_k is not None and kd_d is not None:
        if kd_k > kd_d and kd_k < 80:
            positives.append("KD 多方排列且未極端過熱")
        elif kd_k < kd_d:
            warnings.append("KD 轉弱，短線動能需觀察")

    if vol_ratio is not None:
        if vol_ratio >= 2 and stock.get("change_pct", 0) < 0:
            warnings.append("放量下跌，籌碼換手或賣壓偏重")
        elif vol_ratio >= 1.5 and stock.get("change_pct", 0) > 0:
            positives.append("放量上漲，資金關注度提升")

    latest = flow.get("latest") if flow else None
    if latest:
        total = latest.get("total", 0) or 0
        foreign = latest.get("foreign", 0) or 0
        if total > 0 and foreign > 0:
            positives.append("三大法人與外資同步買超")
        elif total < 0 and foreign < 0:
            warnings.append("三大法人與外資同步賣超")

    if change5 is not None:
        if change5 >= 12:
            warnings.append(f"近 5 日已漲 {change5:.1f}%，追價風險高")
        elif change5 <= -8:
            warnings.append(f"近 5 日跌幅 {change5:.1f}%，需確認止跌")

    if news_sentiment.get("tone") == "偏多":
        positives.append("新聞情緒偏多，題材熱度較高")
    elif news_sentiment.get("tone") == "偏空":
        warnings.append("新聞情緒偏空，需留意事件風險")

    if score >= 75 and len(warnings) <= 2:
        label = "偏適合，但避免追高"
        action = "可列入觀察或分批布局；若已大漲，等拉回靠近 MA20 或支撐區再考慮。"
    elif score >= 60:
        label = "中性偏多，適合觀察拉回"
        action = "不建議無腦市價追，較好的做法是等量縮回測、支撐不破再分批。"
    elif score >= 45:
        label = "中性，暫不急著進場"
        action = "訊號不夠明確，等突破壓力、法人轉買或站回均線後再評估。"
    else:
        label = "不適合進場，風險偏高"
        action = "目前偏保守，除非你是短線高手，否則等止跌或籌碼轉強再看。"

    stop_reference = support
    take_profit_reference = resistance
    if price and support:
        stop_distance_pct = round((price / support - 1) * 100, 2) if support else None
    else:
        stop_distance_pct = None
    if price and resistance:
        upside_pct = round((resistance / price - 1) * 100, 2) if price else None
    else:
        upside_pct = None

    return {
        "label": label,
        "action": action,
        "positives": positives[:5],
        "warnings": warnings[:6],
        "stop_reference": stop_reference,
        "take_profit_reference": take_profit_reference,
        "stop_distance_pct": stop_distance_pct,
        "upside_pct": upside_pct,
    }


def fetch_sector_momentum(symbol: str) -> Dict[str, Any]:
    if is_index_symbol(symbol):
        return {"available": False, "message": "大盤指數無個股族群比較"}
    cached = sector_cache.get(symbol)
    if cached is not None:
        return cached

    sector = find_curated_sector(symbol)
    if not sector:
        result = {"available": False, "message": "找不到對應類股"}
        sector_cache.set(symbol, result, ttl=120)
        return result

    with catalog_lock:
        stocks = list(stock_catalog_cache.get(sector, []))
    stocks = stocks[:12]
    rows: List[Dict[str, Any]] = []
    for s in stocks:
        sym = s.get("symbol")
        if not sym:
            continue
        try:
            data = fetch_stock_data(sym, "1mo")
            if data.get("error"):
                continue
            rows.append({
                "symbol": sym,
                "name": s.get("name") or get_name_by_symbol(sym),
                "change_pct": data.get("change_pct"),
                "change5": data.get("change5"),
                "vol_ratio": data.get("vol_ratio"),
            })
        except Exception as exc:
            logger.warning("sector momentum %s 失敗：%s", sym, exc)

    valid = [r for r in rows if r.get("change_pct") is not None]
    if not valid:
        result = {"available": False, "sector": sector, "message": "族群資料暫時不足"}
        sector_cache.set(symbol, result, ttl=120)
        return result

    avg_day = round(sum(float(r.get("change_pct") or 0) for r in valid) / len(valid), 2)
    valid5 = [r for r in rows if r.get("change5") is not None]
    avg_5d = round(sum(float(r.get("change5") or 0) for r in valid5) / len(valid5), 2) if valid5 else None
    up_count = sum(1 for r in valid if (r.get("change_pct") or 0) > 0)
    top = sorted(valid, key=lambda x: x.get("change_pct") or -999, reverse=True)[:5]
    result = {
        "available": True,
        "sector": sector,
        "count": len(valid),
        "avg_day_change": avg_day,
        "avg_5d_change": avg_5d,
        "up_count": up_count,
        "down_count": len(valid) - up_count,
        "top": top,
        "tone": "族群偏強" if avg_day > 0.8 else "族群偏弱" if avg_day < -0.8 else "族群中性",
    }
    sector_cache.set(symbol, result, ttl=120)
    return result


def _score_stock(stock: Dict[str, Any], flow: Dict[str, Any], fundamental: Dict[str, Any]) -> Tuple[int, List[str]]:
    score = 50
    reasons: List[str] = []

    change5 = stock.get("change5")
    if change5 is not None:
        if change5 >= 5:
            score += 8; reasons.append("近 5 日動能偏強")
        elif change5 <= -5:
            score -= 8; reasons.append("近 5 日動能偏弱")

    rsi = stock.get("rsi14")
    if rsi is not None:
        if rsi > 75:
            score -= 6; reasons.append("RSI 偏熱，短線追價風險較高")
        elif rsi < 30:
            score += 4; reasons.append("RSI 偏低，可能進入低檔區")

    kd_k = stock.get("kd_k")
    kd_d = stock.get("kd_d")
    if kd_k is not None and kd_d is not None:
        if kd_k > kd_d and kd_k < 80:
            score += 4; reasons.append("KD 多方排列")
        elif kd_k < kd_d and kd_k > 20:
            score -= 4; reasons.append("KD 轉弱")

    latest = flow.get("latest") if flow else None
    if latest:
        total = latest.get("total", 0)
        foreign = latest.get("foreign", 0)
        if total > 0:
            score += 7; reasons.append("三大法人最新合計買超")
        elif total < 0:
            score -= 7; reasons.append("三大法人最新合計賣超")
        if foreign > 0:
            score += 3; reasons.append("外資最新買超")
        elif foreign < 0:
            score -= 3; reasons.append("外資最新賣超")

    streak = flow.get("foreign_streak") if flow else None
    if streak:
        if streak >= 3:
            score += 5; reasons.append(f"外資連買 {streak} 日")
        elif streak <= -3:
            score -= 5; reasons.append(f"外資連賣 {abs(streak)} 日")

    roe = fundamental.get("roe_pct") if fundamental else None
    if roe is not None:
        if roe >= 15:
            score += 6; reasons.append("ROE 表現佳")
        elif roe < 5:
            score -= 4; reasons.append("ROE 偏低")

    pe = fundamental.get("trailing_pe") if fundamental else None
    growth = fundamental.get("earnings_growth_pct") if fundamental else None
    if pe is not None:
        if pe > 40 and (growth is None or growth < 15):
            score -= 5; reasons.append("本益比偏高，需留意估值")
        elif pe < 15:
            score += 3; reasons.append("本益比相對不高")

    margin = fundamental.get("profit_margin_pct") if fundamental else None
    if margin is not None and margin >= 20:
        score += 4; reasons.append("淨利率佳")

    return max(0, min(100, score)), reasons[:6]


def build_insights(stock: Dict[str, Any], flow: Dict[str, Any], fundamental: Dict[str, Any], news: Dict[str, Any], margin: Optional[Dict[str, Any]] = None, revenue: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    if stock.get("error"):
        return {"score": None, "level": "無資料", "summary": [stock.get("message", "股價資料不足")], "reasons": []}

    score, reasons = _score_stock(stock, flow, fundamental)
    news_sentiment = analyze_news_sentiment(news)
    if news_sentiment.get("tone") == "偏多":
        score = min(100, score + 3)
        reasons.append("新聞情緒偏多")
    elif news_sentiment.get("tone") == "偏空":
        score = max(0, score - 3)
        reasons.append("新聞情緒偏空")

    if score >= 75:
        level = "強勢偏多"
    elif score >= 60:
        level = "中性偏多"
    elif score >= 45:
        level = "中性"
    elif score >= 30:
        level = "中性偏弱"
    else:
        level = "偏弱高風險"

    entry = build_entry_decision(stock, flow, fundamental, news_sentiment, score)

    summary: List[str] = []
    name = stock.get("name", stock.get("symbol"))
    summary.append(
        f"{name} 最新價 {stock.get('price')}，日漲跌 {stock.get('change_pct')}%，近 5 日 {stock.get('change5')}%。"
    )
    summary.append(f"AI 結論：{entry['label']}。{entry['action']}")

    latest_flow = flow.get("latest") if flow else None
    if latest_flow:
        total_lots = round((latest_flow.get("total", 0) or 0) / 1000)
        foreign_lots = round((latest_flow.get("foreign", 0) or 0) / 1000)
        summary.append(f"籌碼面最新三大法人合計 {total_lots:+,} 張，外資 {foreign_lots:+,} 張。")
    else:
        summary.append(flow.get("message", "目前無籌碼資料。") if flow else "目前無籌碼資料。")

    if fundamental.get("available"):
        pe = fundamental.get("trailing_pe")
        roe = fundamental.get("roe_pct")
        margin_pct = fundamental.get("profit_margin_pct")
        summary.append(f"基本面：本益比 {pe if pe is not None else '-'}、ROE {roe if roe is not None else '-'}%、淨利率 {margin_pct if margin_pct is not None else '-'}%。")
    else:
        summary.append(fundamental.get("message", "目前無基本面資料。"))

    news_count = len(news.get("items", [])) if news else 0
    if news_count:
        summary.append(f"新聞面：目前抓到 {news_count} 則相關新聞，情緒判讀為「{news_sentiment.get('tone')}」。")

    support_resistance = {
        "support_20d": stock.get("support_20d"),
        "resistance_20d": stock.get("resistance_20d"),
        "support_60d": stock.get("support_60d"),
        "resistance_60d": stock.get("resistance_60d"),
    }

    extended = build_extended_analysis(stock, flow, fundamental, news_sentiment, margin or {}, revenue or {})

    return {
        "score": score,
        "level": level,
        "summary": summary,
        "reasons": reasons[:8],
        "entry": entry,
        "news_sentiment": news_sentiment,
        "support_resistance": support_resistance,
        "extended": extended,
        "updated_at": now_str(),
        "disclaimer": "規則評分僅整理資訊，不是買賣建議；請搭配自身風險承受度與停損規劃。",
    }


# ────────────────────────────────────────────────────────────────────────────
# 大盤指數
# ────────────────────────────────────────────────────────────────────────────
def _clean_float(value: Any, ndigits: int = 2) -> Optional[float]:
    num = normalize_number(value)
    if num is None or math.isnan(num) or math.isinf(num):
        return None
    return round(float(num), ndigits)


def _parse_twse_index_from_mi_5mins() -> Optional[Dict[str, Any]]:
    url = "https://www.twse.com.tw/rwd/zh/TAIEX/MI_5MINS?response=json"
    try:
        res = requests.get(url, headers=HTTP_HEADERS, timeout=HTTP_TIMEOUT)
        res.raise_for_status()
        payload = res.json()
        data = payload.get("data", [])
        if len(data) < 2:
            return None
        latest = data[-1]
        previous = data[-2]
        price = normalize_number(latest[-1])
        prev_price = normalize_number(previous[-1])
        if price is None or prev_price is None:
            return None
        chg = price - prev_price
        pct = (chg / prev_price * 100) if prev_price else 0
        return {
            "symbol": "^TWII",
            "name": "加權指數",
            "price": round(price, 2),
            "change": round(chg, 2),
            "change_pct": round(pct, 2),
            "source": "TWSE",
        }
    except Exception as exc:
        logger.warning("TWSE MI_5MINS 備援失敗：%s", exc)
        return None


def fetch_indexes() -> List[Dict[str, Any]]:
    cached = index_cache.get("all")
    if cached is not None:
        return cached

    out: List[Dict[str, Any]] = []
    seen = set()

    for idx in INDEX_TICKERS:
        try:
            tk = yf.Ticker(idx["symbol"])
            df = tk.history(period="7d", interval="1d", auto_adjust=False)
            if df is None or df.empty or len(df) < 2:
                continue
            df = df.reset_index().dropna(subset=["Close"])
            if len(df) < 2:
                continue
            df = _ensure_today_bar(df, idx["symbol"])

            last = df.iloc[-1]
            prev = df.iloc[-2]
            price = _clean_float(last.get("Close"))
            prev_price = _clean_float(prev.get("Close"))
            if price is None or prev_price is None:
                continue
            chg = price - prev_price
            pct = (chg / prev_price * 100) if prev_price else 0
            out.append({
                "symbol": idx["symbol"],
                "name": idx["name"],
                "price": round(price, 2),
                "change": round(chg, 2),
                "change_pct": round(pct, 2),
                "source": "yfinance",
            })
            seen.add(idx["symbol"])
        except Exception as exc:
            logger.warning("指數 %s 失敗：%s", idx["symbol"], exc)

    if "^TWII" not in seen:
        twii = _parse_twse_index_from_mi_5mins()
        if twii:
            out.insert(0, twii)
            seen.add("^TWII")

    if not out:
        out = [{
            "symbol": "^TWII",
            "name": "加權指數",
            "price": None,
            "change": None,
            "change_pct": None,
            "message": "大盤來源暫時無回應，稍後會自動重試。",
        }]
        index_cache.set("all", out, ttl=30)
    else:
        index_cache.set("all", out, ttl=60)
    return out


# ────────────────────────────────────────────────────────────────────────────
# v4.8 新增：智能選股
# ────────────────────────────────────────────────────────────────────────────
def _collect_all_screener_symbols() -> List[Dict[str, str]]:
    """收集所有 FALLBACK_STOCKS 中的唯一個股（去重）。"""
    seen: set = set()
    result: List[Dict[str, str]] = []
    for sector, stocks in FALLBACK_STOCKS.items():
        for s in stocks:
            sym = s.get("symbol", "")
            if sym and sym not in seen:
                seen.add(sym)
                result.append({"symbol": sym, "name": s.get("name", sym), "sector": sector})
    return result


def _score_for_screener(symbol: str) -> Optional[Dict[str, Any]]:
    """
    對單一股票快速評分（輕量版）：
    只抓 stock_data（1mo）+ institutional_flow + fundamental
    不抓新聞（太慢），避免 screener 整體超時。
    """
    try:
        stock = fetch_stock_data(symbol, "1mo")
        if stock.get("error") or not stock.get("price"):
            return None

        price = stock.get("price") or 0
        if price <= 0:
            return None

        # 輕量版：只抓最近 5 天法人（避免 45 天掃太慢）
        flow = {"available": False, "latest": None, "history": [], "foreign_streak": None}
        market = stock.get("market")
        try:
            for date_str in _latest_available_dates(10):
                if datetime.strptime(date_str, "%Y%m%d").weekday() >= 5:
                    continue
                table = _fetch_flow_for_date(date_str, market if market in ("TWSE", "TPEx") else None) or {}
                row = table.get(symbol)
                if row:
                    flow["available"] = True
                    flow["latest"] = {"date": date_str, **row}
                    flow["foreign_streak"] = 1 if (row.get("foreign", 0) or 0) > 0 else (-1 if (row.get("foreign", 0) or 0) < 0 else 0)
                    break
        except Exception:
            pass

        fundamental = {"available": False}
        try:
            fundamental = fetch_fundamental_data(symbol, market if market in ("TWSE", "TPEx") else None)
        except Exception:
            pass

        score, reasons = _score_stock(stock, flow, fundamental)

        # 額外基本面加分（screener 專用）
        roe = fundamental.get("roe_pct") if fundamental.get("available") else None
        pe = fundamental.get("trailing_pe") if fundamental.get("available") else None

        return {
            "symbol": symbol,
            "name": get_name_by_symbol(symbol),
            "sector": find_curated_sector(symbol) or "其他",
            "price": price,
            "change_pct": stock.get("change_pct"),
            "change5": stock.get("change5"),
            "vol_ratio": stock.get("vol_ratio"),
            "rsi14": stock.get("rsi14"),
            "kd_k": stock.get("kd_k"),
            "kd_d": stock.get("kd_d"),
            "ma20_above": (price >= (stock.get("ma20") or 0)) if stock.get("ma20") else None,
            "ma60_above": (price >= (stock.get("ma60") or 0)) if stock.get("ma60") else None,
            "foreign_latest": (flow.get("latest") or {}).get("foreign", None),
            "roe_pct": roe,
            "trailing_pe": pe,
            "score": score,
            "reasons": reasons,
        }
    except Exception as exc:
        logger.debug("screener %s 失敗：%s", symbol, exc)
        return None


def run_screener() -> Dict[str, Any]:
    """掃描所有標的，依價格分三層，每層取前10。結果快取30分鐘。"""
    cached = screener_cache.get("result")
    if cached is not None:
        return cached

    symbols = _collect_all_screener_symbols()
    logger.info("智能選股：開始掃描 %d 檔", len(symbols))

    results: List[Dict[str, Any]] = []
    for item in symbols:
        r = _score_for_screener(item["symbol"])
        if r:
            results.append(r)

    def bucket_and_top(results: List[Dict[str, Any]], price_min: float, price_max: float, top_n: int = 10) -> List[Dict[str, Any]]:
        filtered = [r for r in results if price_min <= (r.get("price") or 0) < price_max]
        return sorted(filtered, key=lambda x: x.get("score", 0), reverse=True)[:top_n]

    out = {
        "updated_at": now_str(),
        "total_scanned": len(results),
        "tiers": {
            "under_100": {
                "label": "百元以下",
                "range": "< 100 元",
                "items": bucket_and_top(results, 0, 100),
            },
            "100_to_1000": {
                "label": "百元至千元",
                "range": "100 ~ 1000 元",
                "items": bucket_and_top(results, 100, 1000),
            },
            "over_1000": {
                "label": "千元以上",
                "range": "> 1000 元",
                "items": bucket_and_top(results, 1000, float("inf")),
            },
        },
        "disclaimer": "選股結果基於技術面（KD、RSI、均線）＋籌碼面（法人）＋基本面（ROE、PE）的規則評分，不保證未來漲跌，僅供參考。",
    }

    screener_cache.set("result", out, ttl=60 * 30)
    logger.info("智能選股：完成，掃描 %d 檔，快取 30 分鐘", len(results))
    return out


# ────────────────────────────────────────────────────────────────────────────
# v5.0 新增：產業資金流向 Heat Map
# ────────────────────────────────────────────────────────────────────────────
def _latest_flow_row_fast(symbol: str, market: Optional[str] = None, lookback: int = 10) -> Optional[Dict[str, Any]]:
    """取得單檔最近一個有資料的三大法人買賣超。"""
    inferred_market = market or get_market_by_symbol(symbol)
    for date_str in _latest_available_dates(lookback):
        try:
            if datetime.strptime(date_str, "%Y%m%d").weekday() >= 5:
                continue
            table = _fetch_flow_for_date(date_str, inferred_market if inferred_market in ("TWSE", "TPEx") else None) or {}
            row = table.get(symbol)
            if row:
                return {"date": f"{date_str[:4]}-{date_str[4:6]}-{date_str[6:]}", **row}
        except Exception as exc:
            logger.debug("heatmap flow %s %s 失敗：%s", symbol, date_str, exc)
            continue
    return None


def run_flow_heatmap(refresh: bool = False) -> Dict[str, Any]:
    """依族群彙總最新三大法人資金流向，回傳前端 heat map 用資料。

    score_pct 定義：族群三大法人淨買賣超張數 / 族群當日成交量張數 * 100。
    正值＝資金淨流入，前端以紅色呈現；負值＝資金淨流出，前端以綠色呈現。
    """
    cache_key = "flow_heatmap"
    if refresh:
        flow_heatmap_cache.invalidate(cache_key)
    cached = flow_heatmap_cache.get(cache_key)
    if cached is not None:
        return cached

    sectors: List[Dict[str, Any]] = []
    max_abs_pct = 1.0
    max_abs_net_lots = 1

    for sector, stocks in FALLBACK_STOCKS.items():
        seen: set = set()
        rows: List[Dict[str, Any]] = []
        total_net_lots = 0
        total_volume_lots = 0
        up_count = 0
        down_count = 0
        latest_dates: List[str] = []

        # 每個族群最多抓 12 檔，避免 API 太慢；FALLBACK_STOCKS 本來就是核心觀察池。
        for st in stocks[:12]:
            symbol = st.get("symbol", "")
            if not symbol or symbol in seen:
                continue
            seen.add(symbol)
            try:
                stock = fetch_stock_data(symbol, "1mo")
                if stock.get("error"):
                    continue
                market = stock.get("market")
                flow_row = _latest_flow_row_fast(symbol, market, lookback=10)
                if not flow_row:
                    continue

                net_lots = round((flow_row.get("total", 0) or 0) / 1000)
                volume_lots = int(stock.get("volume_lots") or 0)
                total_net_lots += net_lots
                total_volume_lots += max(volume_lots, 0)
                if net_lots > 0:
                    up_count += 1
                elif net_lots < 0:
                    down_count += 1
                latest_dates.append(str(flow_row.get("date", "")))
                rows.append({
                    "symbol": symbol,
                    "name": st.get("name") or get_name_by_symbol(symbol),
                    "net_lots": net_lots,
                    "volume_lots": volume_lots,
                    "net_pct": round((net_lots / volume_lots * 100), 2) if volume_lots else None,
                    "price_change_pct": stock.get("change_pct"),
                    "date": flow_row.get("date"),
                })
            except Exception as exc:
                logger.debug("flow heatmap %s %s 失敗：%s", sector, symbol, exc)
                continue

        if not rows:
            continue

        score_pct = round((total_net_lots / total_volume_lots * 100), 2) if total_volume_lots else 0.0
        max_abs_pct = max(max_abs_pct, abs(score_pct))
        max_abs_net_lots = max(max_abs_net_lots, abs(total_net_lots))
        rows = sorted(rows, key=lambda x: abs(x.get("net_lots") or 0), reverse=True)[:6]
        tone = "資金流入" if score_pct > 0 else ("資金流出" if score_pct < 0 else "持平")
        sectors.append({
            "sector": sector,
            "score_pct": score_pct,
            "net_lots": total_net_lots,
            "volume_lots": total_volume_lots,
            "up_count": up_count,
            "down_count": down_count,
            "sample_size": len(rows),
            "latest_date": max(latest_dates) if latest_dates else "",
            "tone": tone,
            "top_stocks": rows,
        })

    sectors = sorted(sectors, key=lambda x: x.get("score_pct", 0), reverse=True)
    out = {
        "updated_at": now_str(),
        "metric": "三大法人淨買賣超 / 當日成交量",
        "unit": "%",
        "color_rule": "紅色＝資金淨流入；綠色＝資金淨流出",
        "max_abs_pct": min(max_abs_pct, 10.0),  # 前端色階上限，避免極端值讓整張圖失真
        "raw_max_abs_pct": max_abs_pct,
        "max_abs_net_lots": max_abs_net_lots,
        "sectors": sectors,
        "disclaimer": "Heat Map 使用各族群核心觀察股彙總；百分比＝三大法人淨買賣超張數 ÷ 當日成交量張數 × 100。方塊大小＝法人淨買賣超絕對張數，顏色＝資金佔成交量比例。",
    }
    flow_heatmap_cache.set(cache_key, out, ttl=60 * 10)
    return out


# ────────────────────────────────────────────────────────────────────────────
# 預熱 / 排程
# ────────────────────────────────────────────────────────────────────────────
def refresh_default_cache() -> None:
    for symbol in ("2330", "2317", "2454", "2382", "2308"):
        try:
            stock_cache.invalidate(f"{symbol}:{DEFAULT_PERIOD}")
            fetch_stock_data(symbol, DEFAULT_PERIOD)
        except Exception:
            logger.exception("預熱失敗 %s", symbol)
    try:
        index_cache.invalidate("all")
        fetch_indexes()
    except Exception:
        logger.exception("指數預熱失敗")
    try:
        flow_heatmap_cache.invalidate("flow_heatmap")
        run_flow_heatmap(refresh=True)
    except Exception:
        logger.exception("產業資金 Heat Map 預熱失敗")


def refresh_screener_cache() -> None:
    """v4.8：每30分鐘背景重跑選股（交易時段）。"""
    try:
        screener_cache.invalidate("result")
        run_screener()
    except Exception:
        logger.exception("選股預熱失敗")


@asynccontextmanager
async def lifespan(app: FastAPI):
    global stock_catalog_cache
    with catalog_lock:
        stock_catalog_cache = fetch_twse_catalog()

    threading.Thread(target=refresh_default_cache, daemon=True).start()
    # v4.8：背景預熱選股（延遲 5 秒，等股價快取先建立）
    def _delayed_screener():
        time.sleep(5)
        refresh_screener_cache()
    threading.Thread(target=_delayed_screener, daemon=True).start()

    # 盤中：定期刷新熱門標的與大盤指數
    scheduler.add_job(refresh_default_cache, "cron", hour="9-13", minute="*/15")

    # 盤後：Yahoo 台股日線常延遲，這幾個時間點強制刷新，讓 intraday 補棒有機會補到今日資料
    scheduler.add_job(refresh_default_cache, "cron", hour="14", minute="0,30")
    scheduler.add_job(refresh_default_cache, "cron", hour="15", minute="0,30")

    # 傍晚：再補幾輪，等 Yahoo 日線正式更新
    scheduler.add_job(refresh_default_cache, "cron", hour="16-19", minute="5,35")

    scheduler.add_job(refresh_screener_cache, "cron", hour="9-15", minute="0,30")   # v4.8
    scheduler.add_job(
        lambda: globals().__setitem__("stock_catalog_cache", fetch_twse_catalog()),
        "cron",
        hour="3",
        minute="0",
    )
    scheduler.start()

    yield

    scheduler.shutdown(wait=False)


app = FastAPI(title="台股 Dashboard Pro", lifespan=lifespan)


# ────────────────────────────────────────────────────────────────────────────
# API
# ────────────────────────────────────────────────────────────────────────────
@app.get("/api/health")
def api_health():
    return {"ok": True, "time": now_str()}


@app.get("/api/catalog")
def api_catalog():
    return JSONResponse(content=stock_catalog_cache)


def lookup_unknown_tw_stock(symbol: str) -> Optional[Dict[str, Any]]:
    if not re.fullmatch(r"\d{4}", symbol):
        return None
    for suffix, market in ((".TW", "TWSE"), (".TWO", "TPEx")):
        try:
            ticker = yf.Ticker(symbol + suffix)
            info = getattr(ticker, "info", {}) or {}
            name = info.get("shortName") or info.get("longName") or ""
            hist = ticker.history(period="5d", interval="1d", auto_adjust=False)
            if hist is not None and not hist.empty:
                clean_name = str(name).replace(".TW", "").replace(".TWO", "").strip() or symbol
                return {"symbol": symbol, "name": clean_name, "industry": "其他 / 自動補入", "market": market, "tags": ["自動補入"]}
        except Exception:
            continue
    return None


@app.get("/api/search")
def api_search(q: str = Query(default="")):
    q = q.strip()
    if not q:
        return JSONResponse(content=[])
    results: List[Dict[str, Any]] = []
    seen = set()
    for industry, stocks in stock_catalog_cache.items():
        industry_name = normalize_industry(industry)
        for stock in stocks:
            symbol = stock.get("symbol", "")
            name = stock.get("name", "")
            if symbol in seen:
                continue
            tag_text = " ".join(stock.get("tags", []) or [])
            if q in symbol or q in name or q in industry_name or q in tag_text:
                results.append({**stock, "industry": industry_name})
                seen.add(symbol)
                if len(results) >= 30:
                    return JSONResponse(content=results)

    if not results and re.fullmatch(r"\d{4}", q):
        found = lookup_unknown_tw_stock(q)
        if found:
            with catalog_lock:
                _add_stock_to_catalog(
                    stock_catalog_cache,
                    found["industry"],
                    found["symbol"],
                    found["name"],
                    market=found.get("market", ""),
                    tags=found.get("tags", []),
                )
            results.append(found)
    return JSONResponse(content=results)


@app.get("/api/stock/{symbol}")
async def api_stock(symbol: str, period: str = DEFAULT_PERIOD):
    data = await run_in_threadpool(fetch_stock_data, symbol, period)
    return JSONResponse(content=data)


@app.get("/api/flow/{symbol}")
async def api_flow(symbol: str):
    data = await run_in_threadpool(fetch_institutional_flow, symbol)
    return JSONResponse(content=data)


@app.get("/api/news/{symbol}")
async def api_news(symbol: str):
    data = await run_in_threadpool(fetch_news, symbol)
    return JSONResponse(content=data)


@app.get("/api/indexes")
async def api_indexes():
    data = await run_in_threadpool(fetch_indexes)
    return JSONResponse(content=data)


@app.get("/api/fundamental/{symbol}")
async def api_fundamental(symbol: str, market: Optional[str] = None):
    data = await run_in_threadpool(fetch_fundamental_data, symbol, market)
    return JSONResponse(content=data)


@app.get("/api/sector/{symbol}")
async def api_sector(symbol: str):
    data = await run_in_threadpool(fetch_sector_momentum, symbol)
    return JSONResponse(content=data)


@app.get("/api/margin/{symbol}")
async def api_margin(symbol: str, market: Optional[str] = None):
    data = await run_in_threadpool(fetch_margin_trading, symbol, market)
    return JSONResponse(content=data)


@app.get("/api/revenue/{symbol}")
async def api_revenue(symbol: str, market: Optional[str] = None):
    data = await run_in_threadpool(fetch_monthly_revenue, symbol, market)
    return JSONResponse(content=data)


# v4.8 新增：智能選股 API
@app.get("/api/screener")
async def api_screener(refresh: bool = False):
    if refresh:
        screener_cache.invalidate("result")
    data = await run_in_threadpool(run_screener)
    return JSONResponse(content=data)


# v5.0 新增：產業資金流向 Heat Map API
@app.get("/api/flow-heatmap")
async def api_flow_heatmap(refresh: bool = False):
    data = await run_in_threadpool(run_flow_heatmap, refresh)
    return JSONResponse(content=data)


async def _safe_thread_call(func, *args, timeout: float = 12.0, fallback: Optional[Any] = None):
    try:
        return await asyncio.wait_for(run_in_threadpool(func, *args), timeout=timeout)
    except asyncio.TimeoutError:
        logger.warning("%s timeout after %.1fs", getattr(func, "__name__", str(func)), timeout)
        return fallback
    except Exception as exc:
        logger.warning("%s failed: %s", getattr(func, "__name__", str(func)), exc)
        return fallback


def _empty_flow(symbol: str, market: Optional[str], msg: str) -> Dict[str, Any]:
    return {
        "symbol": symbol,
        "name": get_name_by_symbol(symbol),
        "market": market or "auto",
        "available": False,
        "latest": None,
        "history": [],
        "foreign_streak": None,
        "message": msg,
    }


@app.get("/api/dashboard/{symbol}")
async def api_dashboard(symbol: str, period: str = DEFAULT_PERIOD):
    stock = await _safe_thread_call(
        fetch_stock_data, symbol, period, timeout=18,
        fallback=error_result(symbol, "股價資料讀取逾時，請稍後再試")
    )
    name = stock.get("name") if isinstance(stock, dict) else None
    market = stock.get("market") if isinstance(stock, dict) else None

    flow_fallback = _empty_flow(symbol, market, "三大法人資料源回應逾時；先顯示其他分析，請稍後按更新。")
    flow_t = _safe_thread_call(fetch_institutional_flow, symbol, 30, market, timeout=18, fallback=flow_fallback)
    news_t = _safe_thread_call(fetch_news, symbol, name, timeout=10, fallback={"symbol": symbol, "name": name, "items": [], "message": "新聞讀取逾時"})
    fundamental_t = _safe_thread_call(fetch_fundamental_data, symbol, market, timeout=10, fallback={"available": False, "message": "基本面讀取逾時"})
    sector_t = _safe_thread_call(fetch_sector_momentum, symbol, timeout=12, fallback={"available": False, "items": []})
    margin_t = _safe_thread_call(fetch_margin_trading, symbol, market, timeout=14, fallback={"available": False, "message": "融資融券讀取逾時"})
    revenue_t = _safe_thread_call(fetch_monthly_revenue, symbol, market, timeout=12, fallback={"available": False, "message": "月營收讀取逾時"})

    flow, news, fundamental, sector, margin, revenue = await asyncio.gather(flow_t, news_t, fundamental_t, sector_t, margin_t, revenue_t)
    insights = build_insights(stock, flow, fundamental, news, margin, revenue)

    return JSONResponse(content={
        "stock": stock,
        "flow": flow,
        "news": news,
        "fundamental": fundamental,
        "insights": insights,
        "sector": sector,
        "margin": margin,
        "revenue": revenue,
    })


# ────────────────────────────────────────────────────────────────────────────
# Frontend — v4.8 加入智能選股面板 + MA240
# ────────────────────────────────────────────────────────────────────────────
HTML = r"""
<!DOCTYPE html>
<html lang="zh-TW">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1.0,maximum-scale=1.0,viewport-fit=cover">
<title>台股 AI Radar｜公開版 Dashboard</title>
<script src="https://cdn.plot.ly/plotly-2.34.0.min.js">

// Mobile patch: 旋轉手機或改變視窗大小時，讓 Plotly 圖表重新吃寬度
let __mobileResizeTimer = null;
window.addEventListener("resize", () => {
  clearTimeout(__mobileResizeTimer);
  __mobileResizeTimer = setTimeout(() => {
    ["chart", "flowChart", "flowTreemapChart"].forEach((id) => {
      const el = document.getElementById(id);
      if (el && el.data) Plotly.Plots.resize(el);
    });
    if (currentStock) {
      try { loadDashboard(currentStock, currentPeriod || DEFAULT_PERIOD); } catch(e) {}
    }
  }, 250);
});

</script>
<link href="https://fonts.googleapis.com/css2?family=Noto+Sans+TC:wght@300;400;500;700;900&family=JetBrains+Mono:wght@400;500;700&display=swap" rel="stylesheet">
<style>
:root {
  --bg:#020617;--surface:#0b1220;--surface2:#111c31;--surface3:#172033;
  --border:#1e293b;--border-light:#334155;
  --text:#f1f5f9;--muted:#94a3b8;--weak:#64748b;
  --accent:#3b82f6;--accent-soft:rgba(59,130,246,.14);
  --up:#ef4444;--down:#22c55e;--warn:#f59e0b;
}
*{box-sizing:border-box;margin:0;padding:0}
html,body{height:100%}
body{
  background:
    radial-gradient(1200px 600px at 80% -10%,rgba(59,130,246,.10),transparent 60%),
    radial-gradient(900px 500px at -5% 20%,rgba(168,85,247,.08),transparent 55%),
    var(--bg);
  color:var(--text);
  font-family:'Noto Sans TC',-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;
  -webkit-font-smoothing:antialiased;letter-spacing:.005em;
}
.ticker-bar{display:flex;gap:18px;padding:8px 28px;background:rgba(11,18,32,.92);border-bottom:1px solid var(--border);font-size:13px;flex-wrap:wrap;align-items:center}
.ticker-item{display:flex;gap:8px;align-items:center;padding:4px 10px;border-radius:8px;cursor:pointer;border:1px solid transparent;transition:background .12s,border-color .12s}
.ticker-item:hover{background:var(--accent-soft);border-color:rgba(59,130,246,.4)}
.ticker-item.active{background:var(--accent-soft);border-color:var(--accent)}
.ticker-item .name{color:var(--muted)}
.ticker-item.active .name{color:#bfdbfe;font-weight:600}
.ticker-item .price{font-family:'JetBrains Mono',monospace;font-weight:600}
.ticker-item .delta{font-family:'JetBrains Mono',monospace;font-size:12px}
header{padding:14px 28px;border-bottom:1px solid var(--border);background:rgba(11,18,32,.85);backdrop-filter:saturate(160%) blur(14px);position:sticky;top:0;z-index:50;display:flex;gap:18px;align-items:center;justify-content:space-between}
.logo{font-weight:900;font-size:20px;color:var(--accent);letter-spacing:.04em}
.logo span{color:var(--text)}
.logo small{font-size:11px;color:var(--muted);font-weight:500;margin-left:8px;letter-spacing:0}
.toolbar{display:flex;gap:10px;flex-wrap:wrap;align-items:center;justify-content:flex-end}
select,input,button,.chip{background:var(--surface2);color:var(--text);border:1px solid var(--border);border-radius:9px;padding:8px 12px;font-family:inherit;font-size:13px;transition:border-color .15s,background .15s}
select:hover,input:hover{border-color:var(--border-light)}
select:focus,input:focus{outline:none;border-color:var(--accent);box-shadow:0 0 0 3px var(--accent-soft)}
input{min-width:240px}
button.primary{background:var(--accent);border-color:var(--accent);font-weight:600;cursor:pointer}
button.primary:hover{filter:brightness(1.1)}
button.secondary{background:transparent;border-color:var(--border-light);cursor:pointer;color:var(--muted)}
button.secondary:hover{color:var(--text);border-color:var(--accent)}
.container{padding:18px 28px 42px;display:grid;grid-template-columns:320px 1fr;gap:18px}
.panel,.card{background:linear-gradient(180deg,rgba(15,23,42,.92),rgba(11,18,32,.92));border:1px solid var(--border);border-radius:14px;overflow:hidden}
.panel h3,.card h3{font-size:14px;padding:12px 16px;border-bottom:1px solid var(--border);color:#e2e8f0;font-weight:600;display:flex;align-items:center;justify-content:space-between;gap:8px}
.panel-tabs{display:flex;border-bottom:1px solid var(--border)}
.panel-tab{flex:1;padding:10px 8px;font-size:13px;text-align:center;cursor:pointer;color:var(--muted);border-bottom:2px solid transparent;transition:color .12s,border-color .12s;background:transparent;border-left:none;border-right:none;border-top:none;border-radius:0}
.panel-tab:hover{color:var(--text)}
.panel-tab.active{color:#bfdbfe;border-bottom-color:var(--accent);font-weight:600}
.panel-body{display:none}
.panel-body.active{display:block}
.panel h3 .count{font-size:11px;color:var(--weak);font-weight:400}
.stock-list{max-height:74vh;overflow:auto}
.stock-list::-webkit-scrollbar{width:6px}
.stock-list::-webkit-scrollbar-thumb{background:var(--border-light);border-radius:3px}
.stock-item{padding:10px 14px;border-bottom:1px solid rgba(30,41,59,.5);cursor:pointer;display:flex;justify-content:space-between;gap:8px;transition:background .12s}
.stock-item:hover{background:rgba(59,130,246,.10)}
.stock-item.active{background:var(--accent-soft);border-left:3px solid var(--accent);padding-left:11px}
.stock-code{font-family:'JetBrains Mono',monospace;color:var(--muted);font-size:13px}
.stock-name{font-size:14px}
.stock-industry{font-size:11px;color:var(--weak);margin-left:6px}
.stock-tags{margin-top:5px;display:flex;gap:4px;flex-wrap:wrap}
.stock-tags .mini{font-size:10px;color:#bfdbfe;background:rgba(59,130,246,.12);border:1px solid rgba(59,130,246,.25);border-radius:999px;padding:1px 6px}
.screener-tier{padding:10px 14px 4px}
.screener-tier-title{font-size:12px;font-weight:700;color:var(--warn);letter-spacing:.04em;padding:6px 0 4px;border-bottom:1px solid var(--border);margin-bottom:4px;display:flex;align-items:center;justify-content:space-between}
.screener-item{padding:8px 4px;border-bottom:1px solid rgba(30,41,59,.4);cursor:pointer;transition:background .12s;display:flex;flex-direction:column;gap:3px}
.screener-item:hover{background:rgba(59,130,246,.10);border-radius:6px;padding-left:6px}
.screener-item.active{background:rgba(59,130,246,.16);border-left:3px solid var(--accent);border-radius:8px;padding-left:7px}
.screener-item .si-top{display:flex;justify-content:space-between;align-items:center}
.screener-item .si-name{font-size:13.5px;font-weight:500}
.screener-item .si-code{font-size:11px;color:var(--muted);font-family:'JetBrains Mono',monospace}
.screener-item .si-score{font-family:'JetBrains Mono',monospace;font-size:13px;font-weight:700;padding:2px 7px;border-radius:6px;background:rgba(59,130,246,.18);color:#93c5fd}
.screener-item .si-score.hi{background:rgba(34,197,94,.15);color:#86efac}
.screener-item .si-score.lo{background:rgba(239,68,68,.12);color:#fca5a5}
.screener-item .si-meta{display:flex;gap:8px;font-size:11px;color:var(--muted)}
.screener-item .si-meta span{font-family:'JetBrains Mono',monospace}
.screener-loading{padding:20px;text-align:center;color:var(--muted);font-size:13px}
.screener-note{padding:8px 14px 12px;font-size:11px;color:var(--weak);line-height:1.5;border-top:1px solid var(--border)}
.grid{display:grid;grid-template-columns:repeat(4,1fr);gap:12px;margin-bottom:14px}
.metric{background:linear-gradient(180deg,rgba(15,23,42,.92),rgba(11,18,32,.92));border:1px solid var(--border);border-radius:12px;padding:12px 14px;position:relative;overflow:hidden;transition:border-color .15s,transform .15s}
.metric:hover{border-color:var(--border-light)}
.metric label{display:block;color:var(--weak);font-size:11px;margin-bottom:4px;letter-spacing:.04em}
.metric .value{font-family:'JetBrains Mono',monospace;font-size:20px;font-weight:700;line-height:1.3}
.metric .sub{font-family:'JetBrains Mono',monospace;font-size:11px;color:var(--muted);margin-top:2px}
.metric.hero{grid-column:span 2}
.metric.hero .value{font-size:30px}
.up{color:var(--up)}.down{color:var(--down)}.warn{color:var(--warn)}
.main-grid{display:grid;grid-template-columns:minmax(0,1.55fr) minmax(0,1fr);gap:14px}
.chart-wrap{padding:8px 8px 4px;min-height:560px}
.flow-table{width:100%;border-collapse:collapse;font-size:12.5px}
.flow-table th{padding:9px 12px;border-bottom:1px solid var(--border);text-align:right;color:var(--muted);font-weight:500;background:var(--surface);position:sticky;top:0}
.flow-table td{padding:8px 12px;border-bottom:1px solid rgba(30,41,59,.6);text-align:right;font-family:'JetBrains Mono',monospace}
.flow-table th:first-child,.flow-table td:first-child{text-align:left}
.flow-table tr:hover td{background:rgba(59,130,246,.06)}
.news-item{padding:12px 14px;border-bottom:1px solid rgba(30,41,59,.6);transition:background .12s}
.news-item:hover{background:rgba(59,130,246,.06)}
.news-item a{color:var(--text);text-decoration:none;line-height:1.5;font-size:13.5px;display:block}
.news-item a:hover{color:var(--accent)}
.news-meta{font-size:11px;color:var(--weak);margin-top:4px}
.info-list{padding:12px 14px;display:grid;gap:9px}
.info-row{display:flex;justify-content:space-between;gap:12px;border-bottom:1px solid rgba(30,41,59,.45);padding-bottom:7px;font-size:12.5px}
.info-row:last-child{border-bottom:none;padding-bottom:0}
.info-row .k{color:var(--muted)}
.info-row .v{font-family:'JetBrains Mono',monospace;text-align:right;color:var(--text)}
.summary-list{padding:12px 16px 14px;display:grid;gap:9px;font-size:13px;line-height:1.55;color:#dbeafe}
.summary-list .item{position:relative;padding-left:16px}
.summary-list .item:before{content:'•';position:absolute;left:0;color:var(--accent)}
.score-box{padding:14px 16px;border-bottom:1px solid var(--border);display:flex;align-items:center;justify-content:space-between;gap:12px}
.score-main{font-family:'JetBrains Mono',monospace;font-size:28px;font-weight:800}
.score-level{font-size:13px;color:var(--muted)}
.reason-tags{padding:12px 14px;display:flex;gap:7px;flex-wrap:wrap}
.reason-tags .badge{background:rgba(59,130,246,.12)}
.decision-box{padding:14px 16px;display:grid;gap:10px}
.decision-title{font-size:18px;font-weight:800;line-height:1.35}
.decision-action{font-size:13px;line-height:1.55;color:#dbeafe}
.warn-list{display:grid;gap:7px;font-size:12.5px;color:var(--muted)}
.warn-list .good{color:#bfdbfe}
.warn-list .bad{color:#fecaca}
.message{padding:24px;color:var(--muted);text-align:center;font-size:13px}
.error-banner{padding:14px;color:#fca5a5;background:rgba(239,68,68,.10);border:1px solid rgba(239,68,68,.25);border-radius:10px;font-size:13px}
.period-chips{display:flex;gap:6px}
.flow-chart{height:260px;padding:6px 8px;border-bottom:1px solid var(--border)}
.chip{padding:5px 10px;font-size:12px;cursor:pointer;background:transparent;border-color:var(--border);color:var(--muted)}
.chip:hover{border-color:var(--border-light);color:var(--text)}
.chip.active{background:var(--accent-soft);border-color:var(--accent);color:#bfdbfe}
.badge{display:inline-block;padding:2px 7px;border-radius:999px;background:var(--accent-soft);color:#bfdbfe;font-size:11px;font-weight:500;letter-spacing:.02em}
.badge.outline{background:transparent;border:1px solid var(--border-light);color:var(--muted)}
.badge.streak-up{background:rgba(239,68,68,.15);color:#fca5a5}
.badge.streak-down{background:rgba(34,197,94,.15);color:#86efac}

.content-shell{margin-top:14px}
.content-tabs{display:flex;gap:8px;overflow-x:auto;padding:8px 6px 10px;margin-bottom:10px;position:sticky;top:76px;z-index:30;background:linear-gradient(180deg,rgba(2,6,23,.96),rgba(2,6,23,.88));backdrop-filter:blur(10px);border-bottom:1px solid rgba(30,41,59,.75)}
.content-tabs::-webkit-scrollbar{height:6px}.content-tabs::-webkit-scrollbar-thumb{background:var(--border-light);border-radius:999px}
.content-tab{white-space:nowrap;padding:8px 12px;border-radius:999px;border:1px solid var(--border);background:rgba(15,23,42,.86);color:var(--muted);font-size:13px;cursor:pointer;transition:background .15s,border-color .15s,color .15s,transform .15s}
.content-tab:hover{color:var(--text);border-color:var(--border-light);transform:translateY(-1px)}
.content-tab.active{background:var(--accent);border-color:var(--accent);color:white;font-weight:700;box-shadow:0 8px 22px rgba(59,130,246,.22)}
.content-tab .tab-status{display:inline-flex;align-items:center;justify-content:center;margin-left:6px;width:8px;height:8px;border-radius:999px;background:var(--weak);vertical-align:middle}
.content-tab .tab-status.ok{background:var(--up);box-shadow:0 0 10px rgba(239,68,68,.35)}
.content-tab .tab-status.warn{background:var(--warn);box-shadow:0 0 10px rgba(245,158,11,.35)}
.content-tab .tab-status.bad{background:var(--down);box-shadow:0 0 10px rgba(34,197,94,.35)}
.content-panel{display:none;animation:fadeIn .16s ease-out}
.content-panel.active{display:block}
.content-panel .card{margin-bottom:14px}
.content-panel[data-view="kline"] .card{margin-bottom:0}
@keyframes fadeIn{from{opacity:.55;transform:translateY(4px)}to{opacity:1;transform:translateY(0)}}

@keyframes shimmer{0%{background-position:-200% 0}100%{background-position:200% 0}}
.skel{display:block;background:linear-gradient(90deg,rgba(30,41,59,.55) 0%,rgba(51,65,85,.85) 50%,rgba(30,41,59,.55) 100%);background-size:200% 100%;animation:shimmer 1.4s linear infinite;border-radius:6px}
@media(max-width:1100px){.container{grid-template-columns:1fr}.grid{grid-template-columns:repeat(3,1fr)}.main-grid{grid-template-columns:1fr}header{flex-direction:column;align-items:stretch}.toolbar{justify-content:flex-start}.ticker-bar{padding:8px 16px;gap:18px}}
@media(max-width:680px){.container{padding:14px}.grid{grid-template-columns:repeat(2,1fr)}.metric.hero{grid-column:span 2}input{min-width:140px;flex:1}}

.embedded-heatmap-card {
  margin-top: 14px;
  padding-top: 14px;
  border-top: 1px solid rgba(148,163,184,.14);
}
.embedded-heatmap-card h3 {
  margin-top: 0;
}
#flowTreemapChart {
  height: clamp(360px, 42vh, 500px);
  min-height: 360px;
}
.heatmap-toolbar{display:flex;justify-content:space-between;gap:10px;align-items:center;font-size:12px;color:var(--weak);margin-bottom:6px;flex-wrap:wrap}
.heatmap-desc{font-size:12px;color:var(--weak);margin-bottom:8px;line-height:1.5}


/* ─────────────────────────────────────────────────────────────
   v5.7 UI/UX Polish：更像產品頁、資訊更集中、畫面更不爆版
   ───────────────────────────────────────────────────────────── */
:root{
  --bg:#0f172a;--surface:#111827;--surface2:#162033;--surface3:#1b2a44;
  --border:#253246;--border-light:#40516b;
  --text:#f8fafc;--muted:#a8b3c7;--weak:#7c8aa3;
  --accent:#60a5fa;--accent-soft:rgba(96,165,250,.14);
  --up:#f87171;--down:#34d399;--warn:#fbbf24;
  --shadow:0 18px 48px rgba(0,0,0,.24);
}
body{background:radial-gradient(900px 480px at 72% -14%,rgba(96,165,250,.16),transparent 60%),radial-gradient(740px 430px at -8% 18%,rgba(168,85,247,.11),transparent 58%),linear-gradient(180deg,#0f172a 0%,#020617 100%);}
.ticker-bar{padding:6px 22px;background:rgba(15,23,42,.88);backdrop-filter:blur(14px);gap:10px;position:sticky;top:0;z-index:60;min-height:36px}
.ticker-item{padding:4px 9px;border-radius:999px;background:rgba(15,23,42,.42)}
header{top:36px;padding:10px 22px;background:rgba(15,23,42,.78);box-shadow:0 10px 30px rgba(0,0,0,.18)}
.logo{font-size:18px;display:flex;align-items:baseline;gap:4px}.logo small{font-size:10px;color:#93a4bd}
.toolbar{gap:8px}select,input,button,.chip{border-radius:12px;padding:7px 11px;background:rgba(17,24,39,.92)}
button.primary{background:linear-gradient(135deg,#3b82f6,#60a5fa);box-shadow:0 8px 22px rgba(59,130,246,.24)}
.container{padding:14px 22px 24px;grid-template-columns:minmax(240px,285px) minmax(0,1fr);gap:14px;max-width:1780px;margin:0 auto}
aside.panel{position:sticky;top:93px;align-self:start;max-height:calc(100vh - 110px);box-shadow:var(--shadow)}
.panel,.card,.metric{border-radius:18px;background:linear-gradient(180deg,rgba(17,24,39,.94),rgba(15,23,42,.94));box-shadow:0 10px 34px rgba(0,0,0,.18);border-color:rgba(64,81,107,.55)}
.panel h3,.card h3{padding:10px 14px;font-size:13px;background:linear-gradient(180deg,rgba(22,32,51,.65),rgba(17,24,39,.2));min-height:40px}
.stock-list{max-height:calc(100vh - 190px)!important}.stock-item{padding:8px 12px}.stock-name{font-size:13px}.stock-tags{margin-top:3px}
.grid{grid-template-columns:1.35fr repeat(4,minmax(120px,.65fr));gap:10px;margin-bottom:12px;align-items:stretch}
.metric{padding:10px 12px;min-height:76px;transition:transform .18s ease,border-color .18s ease,box-shadow .18s ease}.metric:hover{transform:translateY(-2px);border-color:rgba(96,165,250,.5);box-shadow:0 16px 42px rgba(0,0,0,.25)}
.metric label{font-size:10px;margin-bottom:3px}.metric .value{font-size:18px}.metric.hero{grid-column:span 1;min-height:92px;background:linear-gradient(135deg,rgba(30,64,175,.30),rgba(17,24,39,.95) 45%,rgba(127,29,29,.18))}.metric.hero .value{font-size:28px}.metric .sub{font-size:10.5px;line-height:1.45}
.content-shell{margin-top:0}.content-tabs{top:92px;padding:7px 4px 8px;margin-bottom:10px;gap:6px;background:linear-gradient(180deg,rgba(15,23,42,.95),rgba(15,23,42,.80));border-radius:16px;border:1px solid rgba(64,81,107,.42);box-shadow:0 12px 28px rgba(0,0,0,.16)}
.content-tab{padding:7px 11px;font-size:12.5px;background:rgba(17,24,39,.72)}.content-tab.active{background:linear-gradient(135deg,#2563eb,#60a5fa);box-shadow:0 9px 20px rgba(37,99,235,.25)}
.chart-wrap{padding:4px 6px 0;min-height:430px}.flow-chart{height:210px}.info-list{padding:10px 12px;gap:7px}.info-row{font-size:12px;padding-bottom:6px}.news-item{padding:10px 12px}.summary-list{padding:10px 13px;gap:7px}.decision-box{padding:12px 14px}.message{padding:18px}.score-box{padding:12px 14px}.reason-tags{padding:10px 12px}.screener-tier{padding:8px 12px 2px}.screener-item{padding:7px 4px}.screener-note{padding:7px 12px 9px}.badge{padding:3px 7px}
.embedded-heatmap-card{margin-top:10px;padding-top:10px;border-top:1px solid rgba(148,163,184,.12)}.embedded-heatmap-card h3{border-radius:14px;margin-bottom:8px;background:rgba(22,32,51,.42)}#flowTreemapChart{height:clamp(260px,31vh,360px);min-height:260px}.heatmap-toolbar{font-size:11px;margin:0 2px 5px}.heatmap-desc{font-size:11px;margin:0 2px 7px}.flow-table th{padding:8px 10px}.flow-table td{padding:7px 10px}
.quick-actions{display:flex;gap:7px;flex-wrap:wrap;margin:0 0 10px}.quick-action{border:1px solid rgba(64,81,107,.55);background:rgba(17,24,39,.76);color:var(--muted);border-radius:999px;padding:6px 10px;font-size:12px;cursor:pointer;transition:.16s}.quick-action:hover{color:var(--text);border-color:var(--accent);transform:translateY(-1px)}
.status-pill{display:inline-flex;align-items:center;gap:6px;border:1px solid rgba(64,81,107,.55);border-radius:999px;padding:4px 9px;font-size:11px;color:var(--muted);background:rgba(15,23,42,.65)}.status-dot{width:7px;height:7px;border-radius:999px;background:var(--up);box-shadow:0 0 12px rgba(248,113,113,.42)}
@media(max-width:1280px){.grid{grid-template-columns:repeat(3,1fr)}.metric.hero{grid-column:span 2}.container{grid-template-columns:260px 1fr}}
@media(max-width:1100px){header{top:0}.ticker-bar{position:static}.container{grid-template-columns:1fr}aside.panel{position:relative;top:auto;max-height:none}.stock-list{max-height:42vh!important}.content-tabs{top:0}.grid{grid-template-columns:repeat(2,1fr)}}
@media(max-width:680px){.container{padding:10px}.ticker-bar{padding:6px 10px}header{padding:10px;gap:10px}.logo{font-size:16px;flex-wrap:wrap}.logo small{display:block;width:100%;margin-left:0}.toolbar{width:100%}select,input,button,.chip{font-size:12px;padding:7px 9px}.grid{grid-template-columns:1fr}.metric.hero{grid-column:span 1}.metric.hero .value{font-size:24px}.content-tabs{border-radius:12px}.chart-wrap{min-height:360px}#flowTreemapChart{height:280px;min-height:260px}}


/* v5.9 正式版網站感：公開首頁、產品導覽、CTA、風險提示 */
.top-nav{position:sticky;top:0;z-index:80;display:flex;align-items:center;justify-content:space-between;gap:18px;padding:12px 28px;background:rgba(2,6,23,.86);backdrop-filter:saturate(180%) blur(18px);border-bottom:1px solid rgba(51,65,85,.75)}
.brand-block{display:flex;align-items:center;gap:12px;min-width:260px}.brand-mark{width:38px;height:38px;border-radius:14px;background:linear-gradient(135deg,#3b82f6,#8b5cf6);display:grid;place-items:center;font-weight:900;color:white;box-shadow:0 14px 36px rgba(59,130,246,.24)}
.brand-title{font-size:17px;font-weight:900;letter-spacing:.04em;color:#f8fafc}.brand-title span{color:#93c5fd}.brand-sub{font-size:11px;color:var(--weak);margin-top:1px}.nav-links{display:flex;gap:8px;align-items:center;flex-wrap:wrap;justify-content:center}.nav-link{font-size:12px;color:var(--muted);padding:7px 10px;border:1px solid transparent;border-radius:999px;text-decoration:none;transition:.16s}.nav-link:hover{color:var(--text);border-color:rgba(96,165,250,.35);background:rgba(59,130,246,.1)}
.nav-actions{display:flex;gap:8px;align-items:center;justify-content:flex-end}.pill-live{display:inline-flex;align-items:center;gap:7px;padding:7px 10px;border-radius:999px;border:1px solid rgba(34,197,94,.25);background:rgba(34,197,94,.08);color:#bbf7d0;font-size:12px}.pulse{width:7px;height:7px;border-radius:999px;background:#22c55e;box-shadow:0 0 0 0 rgba(34,197,94,.7);animation:pulse 1.8s infinite}@keyframes pulse{70%{box-shadow:0 0 0 9px rgba(34,197,94,0)}100%{box-shadow:0 0 0 0 rgba(34,197,94,0)}}
.hero{padding:26px 28px 16px;display:block}.hero-card{position:relative;overflow:hidden;border:0;border-radius:0;background:linear-gradient(135deg,rgba(15,23,42,.98),rgba(15,23,42,.92) 58%,rgba(30,41,59,.72));box-shadow:none}.hero-main{min-height:260px;padding:28px 30px 24px}.hero-main:before{content:'';position:absolute;right:-90px;top:-110px;width:340px;height:340px;background:radial-gradient(circle,rgba(59,130,246,.18),transparent 66%)}.hero-main:after{content:'';position:absolute;left:18%;bottom:-160px;width:420px;height:260px;background:radial-gradient(circle,rgba(168,85,247,.10),transparent 68%)}.hero-kicker{position:relative;z-index:1;display:inline-flex;align-items:center;gap:8px;font-size:14px;color:#bfdbfe;background:rgba(59,130,246,.14);border:1px solid rgba(59,130,246,.38);border-radius:999px;padding:9px 16px;margin-bottom:28px}.hero h1{position:relative;z-index:1;font-size:clamp(42px,6.2vw,78px);line-height:1.04;letter-spacing:-.055em;margin-bottom:22px;font-weight:950}.hero h1 span{background:linear-gradient(90deg,#93c5fd,#c4b5fd,#f9a8d4,#fca5a5);-webkit-background-clip:text;color:transparent}.hero p{position:relative;z-index:1;color:#cbd5e1;line-height:1.85;font-size:clamp(15px,1.7vw,22px);max-width:1180px}.hero-cta,.trust-row,.hero-side{display:none}.cta-primary,.cta-secondary{border-radius:999px;padding:10px 14px;font-size:13px;font-weight:700;text-decoration:none;display:inline-flex;align-items:center;gap:8px}.cta-primary{background:#3b82f6;color:white;border:1px solid #60a5fa}.cta-secondary{background:rgba(15,23,42,.5);color:#cbd5e1;border:1px solid rgba(148,163,184,.3)}
.notice-bar{margin:0 28px 12px;border:1px solid rgba(245,158,11,.24);background:rgba(245,158,11,.08);color:#fde68a;border-radius:14px;padding:10px 14px;font-size:12px;line-height:1.55;display:flex;justify-content:space-between;gap:12px;align-items:center}.notice-bar b{color:#fbbf24}.notice-bar span:last-child{color:#fef3c7}
.app-section-title{padding:0 28px 4px;display:flex;justify-content:space-between;align-items:end;gap:12px}.app-section-title h2{font-size:20px;letter-spacing:-.02em}.app-section-title p{font-size:12px;color:var(--muted);margin-top:3px}.app-section-title .right{font-size:12px;color:var(--weak)}
.site-footer{margin:20px 28px 28px;padding:18px;border:1px solid rgba(51,65,85,.75);border-radius:18px;background:rgba(11,18,32,.75);display:grid;grid-template-columns:1fr auto;gap:12px;color:var(--muted);font-size:12px;line-height:1.6}.site-footer b{color:#e2e8f0}.site-footer a{color:#93c5fd;text-decoration:none}
header.app-toolbar{position:relative;top:auto;z-index:45;border-radius:18px;margin:0 28px 14px;padding:12px 14px}.container{padding-top:0}.panel,.card,.metric{box-shadow:0 14px 40px rgba(0,0,0,.16)}.card h3,.panel h3{background:rgba(15,23,42,.42)}
@media(max-width:1100px){.top-nav{position:sticky;padding:10px 14px;align-items:flex-start}.nav-links{display:none}.brand-block{min-width:auto}.hero{padding:14px}.notice-bar,.app-section-title,header.app-toolbar{margin-left:14px;margin-right:14px}.app-section-title{padding-left:14px;padding-right:14px}.site-footer{grid-template-columns:1fr;margin-left:14px;margin-right:14px}}
@media(max-width:680px){.top-nav{gap:8px}.brand-mark{width:34px;height:34px}.brand-title{font-size:15px}.brand-sub{display:none}.nav-actions .pill-live{display:none}.hero-main{min-height:250px;padding:22px 18px}.hero-kicker{font-size:12px;margin-bottom:22px}.notice-bar{display:block}.app-section-title{display:block}.site-footer{font-size:11px}.hero h1{font-size:38px}.hero p{font-size:15px;line-height:1.7}}



/* ===== Mobile First Patch by ChatGPT: 手機版 UI 強化 ===== */
:root{--safe-bottom:env(safe-area-inset-bottom,0px)}
html{scroll-behavior:smooth;-webkit-text-size-adjust:100%}
body{overflow-x:hidden;touch-action:pan-y;background-attachment:fixed}
img,svg,canvas{max-width:100%}
button,select,input{min-height:40px}
.top-nav,.app-toolbar,header,.container,main,aside,.card,.panel,.metric{max-width:100%}
.table-scroll,.flow-table-wrap,.screener-table-wrap{width:100%;overflow-x:auto;-webkit-overflow-scrolling:touch}
.flow-table{min-width:560px}
#chart,.chart-wrap,#flowChart,#flowTreemapChart{width:100%!important;overflow:hidden}
.js-plotly-plot,.plot-container,.svg-container{max-width:100%!important}

@media(max-width:900px){
  body{font-size:14px;padding-bottom:var(--safe-bottom)}
  .top-nav{position:sticky;top:0;padding:10px 12px;gap:10px;align-items:flex-start;backdrop-filter:blur(16px)}
  .brand,.logo{font-size:17px;line-height:1.2;min-width:0;flex-wrap:wrap}
  .brand small,.logo small{display:block;width:100%;margin-left:0;font-size:11px;line-height:1.45;color:var(--weak)}
  .nav-links{width:100%;display:flex;gap:8px;overflow-x:auto;padding:4px 0 2px;-webkit-overflow-scrolling:touch;scroll-snap-type:x proximity}
  .nav-links a,.nav-links button{white-space:nowrap;scroll-snap-align:start}
  header.app-toolbar,header{position:relative!important;top:auto!important;margin:8px 10px 10px!important;padding:10px!important;border-radius:18px;gap:9px;flex-direction:column;align-items:stretch}
  .toolbar{width:100%;display:grid!important;grid-template-columns:1fr 1fr;gap:8px;align-items:stretch;justify-content:stretch}
  .toolbar select,.toolbar input{width:100%;min-width:0!important;font-size:16px;border-radius:12px;padding:10px 11px}
  .toolbar button{width:100%;border-radius:12px;padding:10px 12px}
  .toolbar input{grid-column:1 / -1;order:3}
  .toolbar .primary,#reloadBtn{grid-column:auto}
  .ticker-bar{position:relative!important;top:auto!important;display:flex;flex-wrap:nowrap;overflow-x:auto;gap:8px;padding:7px 10px;font-size:12px;-webkit-overflow-scrolling:touch}
  .ticker-item{white-space:nowrap;flex:0 0 auto;padding:5px 8px}
  .container{display:block!important;padding:0 10px 18px!important;margin:0 auto!important;width:100%;}
  aside.panel{position:relative!important;top:auto!important;max-height:none!important;margin-bottom:10px;border-radius:18px;overflow:hidden}
  .panel-tabs{position:sticky;top:0;z-index:8;display:grid;grid-template-columns:1fr 1fr;padding:8px;gap:7px;background:rgba(11,18,32,.95);backdrop-filter:blur(10px)}
  .panel-tab{width:100%;font-size:13px;padding:9px 8px;border-radius:12px}
  .panel-body{padding-bottom:4px}
  .stock-list,#stockList,#screenerBody{max-height:240px!important;overflow:auto;-webkit-overflow-scrolling:touch}
  .stock-item,.screener-item{padding:10px 12px!important;gap:8px}
  main{width:100%;min-width:0}
  .content-tabs{position:sticky!important;top:0!important;z-index:35;display:flex;gap:7px;overflow-x:auto;padding:8px 2px 9px!important;margin-bottom:9px;background:linear-gradient(180deg,rgba(2,6,23,.96),rgba(2,6,23,.86));backdrop-filter:blur(14px);-webkit-overflow-scrolling:touch}
  .content-tab{flex:0 0 auto;font-size:12px;padding:8px 11px;border-radius:999px;white-space:nowrap}
  .grid{display:grid!important;grid-template-columns:1fr 1fr!important;gap:9px!important}
  .metric{padding:11px 12px!important;border-radius:16px;min-width:0}
  .metric.hero{grid-column:1 / -1!important}
  .metric .label{font-size:11px;line-height:1.25}.metric .value{font-size:17px;line-height:1.25;word-break:break-word}.metric.hero .value{font-size:25px!important}.metric .sub{font-size:11px;line-height:1.35}
  .main-grid{display:block!important}.main-grid>.card{margin-bottom:10px}
  .card,.panel{border-radius:18px!important}.card h3,.panel h3{padding:10px 12px!important;font-size:14px;line-height:1.35;gap:6px;flex-wrap:wrap}.card h3 .chip,.card h3 button{font-size:11px;padding:5px 8px}
  .chart-wrap{min-height:350px!important;height:350px!important;padding:2px 0 0!important}.flow-chart{height:230px!important}.embedded-heatmap-card{margin-top:8px!important;padding-top:8px!important}#flowTreemapChart{height:300px!important;min-height:280px!important}
  .info-list,.summary-list,.reason-tags{padding:10px 12px!important}.info-row{display:grid!important;grid-template-columns:92px minmax(0,1fr);gap:8px;font-size:12px;align-items:start}.info-row span:last-child{text-align:right;word-break:break-word}
  .decision-box,.score-box{padding:12px!important}.news-item{padding:11px 12px!important}.news-title{font-size:13px;line-height:1.45}.news-meta{font-size:11px}
  .flow-table{font-size:12px}.flow-table th,.flow-table td{padding:8px 9px;white-space:nowrap}
  .quick-actions{display:flex;overflow-x:auto;flex-wrap:nowrap;gap:7px;padding-bottom:2px}.quick-action{flex:0 0 auto;white-space:nowrap}
  footer,.footer{padding:18px 14px 28px!important;font-size:12px}
}

@media(max-width:520px){
  .top-nav{padding-left:10px;padding-right:10px}.hero,.landing-hero{padding:22px 12px!important}.hero h1,.landing-hero h1{font-size:27px!important;line-height:1.15}.hero p,.landing-hero p{font-size:13px!important}
  header.app-toolbar,header{margin-left:8px!important;margin-right:8px!important;border-radius:16px}.container{padding-left:8px!important;padding-right:8px!important}
  .toolbar{grid-template-columns:1fr!important}.toolbar input,.toolbar select,.toolbar button{grid-column:1!important;order:initial}.toolbar input{order:2}.toolbar button{order:3}
  .stock-list,#stockList,#screenerBody{max-height:210px!important}.grid{grid-template-columns:1fr!important}.metric.hero{grid-column:1!important}.metric.hero .value{font-size:24px!important}.metric .value{font-size:18px}
  .content-tabs{margin-left:-2px;margin-right:-2px}.content-tab{font-size:12px;padding:8px 10px}.chart-wrap{height:320px!important;min-height:320px!important}#flowTreemapChart{height:270px!important;min-height:260px!important}.flow-chart{height:210px!important}
  .info-row{grid-template-columns:82px minmax(0,1fr)}.period-chips{width:100%;overflow-x:auto;padding-bottom:2px}.chip{flex:0 0 auto;white-space:nowrap}
}

@media(max-width:390px){
  .metric,.card h3,.info-list,.summary-list{padding-left:10px!important;padding-right:10px!important}.metric .value{font-size:16px}.metric.hero .value{font-size:22px!important}.card h3{font-size:13px}.chart-wrap{height:300px!important;min-height:300px!important}.stock-list,#stockList,#screenerBody{max-height:190px!important}
}

</style>
</head>
<body>

<section class="hero" id="market-overview">
  <div class="hero-card hero-main">
    <div class="hero-kicker">🚀 公開版 Prototype · FastAPI 單檔網站</div>
    <h1>用 <span>AI + 籌碼 + Heat Map</span><br>快速看懂台股資金流向</h1>
    <p>整合個股 K 線、三大法人、融資融券、月營收、新聞摘要與智能選股。適合每天快速掃描 AI / CPO / 半導體等族群輪動，讓使用者不用在一堆頁面裡迷路。</p>
  </div>
</section>

<div id="tickerBar" class="ticker-bar">
  <span class="ticker-item"><span class="skel" style="width:120px;height:12px"></span></span>
</div>

<div class="notice-bar">
  <span><b>風險提示：</b>本網站為資料整理與研究輔助，不構成投資建議。資料源可能延遲或短暫失效，交易前請自行交叉確認。</span>
  <span>Public Alpha v6.1</span>
</div>

<header class="app-toolbar" id="app-dashboard">
  <div class="logo">台股 <span>AI Radar</span><small>正式版網站雛型 / Dashboard Console</small></div>
  <div class="toolbar">
    <select id="industrySelect"><option>載入中...</option></select>
    <input id="searchInput" placeholder="搜尋代號 / 名稱（如 2330 或 台積電）">
    <button class="primary" id="reloadBtn">更新資料</button>
  </div>
</header>

<div class="app-section-title">
  <div><h2>個股分析工作台</h2><p>左側選股，右側切換 K 線、Heat Map、籌碼、基本面與新聞。</p></div>
  <div class="right">建議部署：GitHub + Render / Cloudflare Tunnel</div>
</div>

<div class="container">
  <aside class="panel">
    <div class="panel-tabs">
      <button class="panel-tab active" data-tab="stocklist">個股清單</button>
      <button class="panel-tab" data-tab="screener">💡 智能選股</button>
    </div>

    <!-- 個股清單 -->
    <div id="tab-stocklist" class="panel-body active">
      <div style="padding:10px 14px 0;display:flex;align-items:center;justify-content:space-between">
        <span id="listCount" style="font-size:12px;color:var(--weak)"></span>
      </div>
      <div id="stockList" class="stock-list" style="max-height:73vh"></div>
    </div>

    <!-- 智能選股 -->
    <div id="tab-screener" class="panel-body">
      <div style="padding:10px 14px 0;display:flex;align-items:center;justify-content:space-between">
        <span id="screenerUpdated" style="font-size:11px;color:var(--weak)">載入中...</span>
        <button class="secondary" id="screenerRefreshBtn" style="padding:4px 10px;font-size:12px">重新掃描</button>
      </div>
      <div id="screenerBody" class="stock-list" style="max-height:70vh">
        <div class="screener-loading">⏳ 正在掃描所有標的...</div>
      </div>
    </div>
  </aside>

  <main>
    <section id="metrics" class="grid"></section>

    <div class="quick-actions" id="quickActions">
      <button class="quick-action" data-jump="kline">📈 K線</button>
      <button class="quick-action" data-jump="entry">🤖 AI進場</button>
      <button class="quick-action" data-jump="flow">💰 法人籌碼</button>
      <button class="quick-action" data-jump="sector">🧭 產業資金</button>
      <button class="quick-action" data-jump="news">📰 新聞</button>
      <span class="status-pill"><span class="status-dot"></span><span id="uiStatusText">資料就緒後自動更新</span></span>
    </div>

    <section class="content-shell">
      <div class="content-tabs" id="contentTabs">
        <button class="content-tab active" data-view="kline">K線 + Heat Map</button>
        <button class="content-tab" data-view="entry">AI進場</button>
        <button class="content-tab" data-view="summary">摘要</button>
        <button class="content-tab" data-view="market">市場數據</button>
        <button class="content-tab" data-view="price">價格能量</button>
        <button class="content-tab" data-view="chip">籌碼30日</button>
        <button class="content-tab" data-view="margin">融資融券</button>
        <button class="content-tab" data-view="revenue">月營收</button>
        <button class="content-tab" data-view="valuation">估值股利</button>
        <button class="content-tab" data-view="health">財務健全</button>
        <button class="content-tab" data-view="support">支撐壓力</button>
        <button class="content-tab" data-view="sector">產業資金</button>
        <button class="content-tab" data-view="flow">法人籌碼</button>
        <button class="content-tab" data-view="fundamental">基本面</button>
        <button class="content-tab" data-view="signal">綜合評分</button>
        <button class="content-tab" data-view="sentiment">新聞情緒</button>
        <button class="content-tab" data-view="news">個股新聞</button>
      </div>

      <div id="panel-kline" class="content-panel active" data-view="kline">
        <div class="card">
          <h3>
            <span><span id="chartTitle">日 K 線</span>
              <span class="badge outline" style="margin-left:6px">MA5/10/20/30/60/120/240</span>
              <span class="badge outline">布林通道</span>
              <span class="badge outline">KD</span>
            </span>
            <span class="period-chips" id="periodChips">
              <span class="chip" data-p="1mo">1M</span>
              <span class="chip active" data-p="3mo">3M</span>
              <span class="chip" data-p="6mo">6M</span>
              <span class="chip" data-p="1y">1Y</span>
              <span class="chip" data-p="2y">2Y</span>
            </span>
          </h3>
          <div id="chart" class="chart-wrap"></div>

          <div class="embedded-heatmap-card">
            <h3>族群資金流向 Treemap <button class="secondary" id="heatmapRefreshBtn" style="padding:4px 10px;font-size:12px">刷新</button></h3>
            <div id="flowHeatmapBox"><div class="message">載入產業資金熱力圖...</div></div>
          </div>
        </div>
      </div>

      <div id="panel-entry" class="content-panel" data-view="entry"><div class="card"><h3>AI 進場結論 <span class="badge outline">Rule-based</span></h3><div id="entryDecisionBox"></div></div></div>
      <div id="panel-summary" class="content-panel" data-view="summary"><div class="card"><h3>最新動態摘要 <span class="badge outline">Auto</span></h3><div id="summaryBox"></div></div></div>
      <div id="panel-market" class="content-panel" data-view="market"><div class="card"><h3>關鍵市場數據</h3><div id="marketBox"></div></div></div>
      <div id="panel-price" class="content-panel" data-view="price"><div class="card"><h3>價格與能量走勢</h3><div id="priceEnergyBox"></div></div></div>
      <div id="panel-chip" class="content-panel" data-view="chip"><div class="card"><h3>籌碼面 30 日彙總</h3><div id="chip30Box"></div></div></div>
      <div id="panel-margin" class="content-panel" data-view="margin"><div class="card"><h3>融資融券</h3><div id="marginBox"></div></div></div>
      <div id="panel-revenue" class="content-panel" data-view="revenue"><div class="card"><h3>營運面：月營收</h3><div id="revenueBox"></div></div></div>
      <div id="panel-valuation" class="content-panel" data-view="valuation"><div class="card"><h3>估值與股利</h3><div id="valuationBox"></div></div></div>
      <div id="panel-health" class="content-panel" data-view="health"><div class="card"><h3>財務健全度</h3><div id="healthBox"></div></div></div>
      <div id="panel-support" class="content-panel" data-view="support"><div class="card"><h3>支撐 / 壓力與風險報酬</h3><div id="supportBox"></div></div></div>
      <div id="panel-sector" class="content-panel" data-view="sector"><div class="card"><h3>產業資金流向</h3><div id="sectorBox"></div></div></div>
      <div id="panel-flow" class="content-panel" data-view="flow"><div class="card"><h3><span>籌碼面分析</span><span id="streakBadge"></span></h3><div id="flowBox"></div></div></div>
      <div id="panel-fundamental" class="content-panel" data-view="fundamental"><div class="card"><h3>基本面概況</h3><div id="fundamentalBox"></div></div></div>
      <div id="panel-signal" class="content-panel" data-view="signal"><div class="card"><h3>綜合指標評分</h3><div id="signalBox"></div></div></div>
      <div id="panel-sentiment" class="content-panel" data-view="sentiment"><div class="card"><h3>新聞情緒分析</h3><div id="newsSentimentBox"></div></div></div>
      <div id="panel-news" class="content-panel" data-view="news"><div class="card"><h3>個股新聞</h3><div id="newsBox"></div></div></div>
    </section>
  </main>
</div>

<footer class="site-footer">
  <div><b>台股 AI Radar</b><br>公開版網站雛型。適合部署到 Render，讓有網址的人可以使用。後續可加入登入、自選股、提醒、資料庫與付費訂閱功能。</div>
  <div>© 2026 · FastAPI Public Alpha<br><a href="#market-overview">回到頂部</a></div>
</footer>

<script>
"use strict";
const state = {
  catalog: {}, currentSymbol: "2330", currentIndustry: "", currentPeriod: "3mo",
  inflightCtrl: null, searchCtrl: null, searchTimer: null,
};
const $ = (id) => document.getElementById(id);
function fmtNum(n, opts = {}) { if (n === null || n === undefined || Number.isNaN(n)) return "-"; return Number(n).toLocaleString(undefined, { maximumFractionDigits: opts.dp ?? 0 }); }
function fmtSigned(n, dp = 2) { if (n === null || n === undefined || Number.isNaN(n)) return "-"; const sign = n > 0 ? "+" : ""; return sign + Number(n).toFixed(dp); }
function fmtPrice(n) { if (n === null || n === undefined) return "-"; return Number(n).toFixed(2); }
function fmtLots(lots) { if (lots === null || lots === undefined) return "-"; if (Math.abs(lots) >= 10000) return (lots / 10000).toFixed(1) + " 萬張"; return Number(lots).toLocaleString() + " 張"; }
function fmtSharesAsLots(shares) { if (shares === null || shares === undefined) return "-"; return fmtLots(Math.round(shares / 1000)); }
function clsByNumber(n) { if (n === null || n === undefined || n === 0) return ""; return n >= 0 ? "up" : "down"; }
function metricCard(label, value, sub, cls = "", hero = false) { return `<div class="metric ${hero ? "hero" : ""}"><label>${label}</label><div class="value ${cls}">${value}</div>${sub ? `<div class="sub">${sub}</div>` : ""}</div>`; }
function skel(w = "100%", h = "16px") { return `<span class="skel" style="display:inline-block;width:${w};height:${h};border-radius:4px"></span>`; }
function metricsSkeleton() { return Array.from({ length: 8 }).map((_, i) => `<div class="metric ${i === 0 ? "hero" : ""}"><label>${skel("60px", "10px")}</label><div class="value">${skel("100px", i === 0 ? "26px" : "20px")}</div><div class="sub">${skel("80px", "10px")}</div></div>`).join(""); }

async function loadTicker() {
  try {
    const res = await fetch("/api/indexes", { cache: "no-store" });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const data = await res.json();
    if (!Array.isArray(data) || !data.length) {
      $("tickerBar").innerHTML = '<span class="ticker-item"><span class="name">大盤指數暫時無資料</span></span>';
      return;
    }
    $("tickerBar").innerHTML = data.map((idx) => {
      const cls = clsByNumber(idx.change);
      const active = idx.symbol === state.currentSymbol ? "active" : "";
      const priceText = idx.price === null || idx.price === undefined ? "資料更新中" : Number(idx.price).toLocaleString();
      const deltaText = idx.change === null || idx.change === undefined
        ? (idx.message || "稍後重試")
        : `${fmtSigned(idx.change)} (${fmtSigned(idx.change_pct)}%)`;
      return `<span class="ticker-item ${active}" data-symbol="${idx.symbol}" title="點擊查看 ${idx.name} K 線"><span class="name">${idx.name}</span><span class="price">${priceText}</span><span class="delta ${cls}">${deltaText}</span></span>`;
    }).join("");
    $("tickerBar").querySelectorAll(".ticker-item").forEach((el) => {
      if (el.dataset.symbol) el.addEventListener("click", () => selectStock(el.dataset.symbol));
    });
  } catch (e) {
    $("tickerBar").innerHTML = '<span class="ticker-item" style="cursor:default"><span class="name">大盤指數暫時無法連線，稍後自動重試</span></span>';
  }
}
function syncTickerActive() { document.querySelectorAll("#tickerBar .ticker-item").forEach((el) => { el.classList.toggle("active", el.dataset.symbol === state.currentSymbol); }); }

function renderStockList(stocks) {
  const box = $("stockList");
  $("listCount").textContent = stocks?.length ? `共 ${stocks.length} 檔` : "";
  if (!stocks || !stocks.length) { box.innerHTML = '<div class="message">沒有符合的股票</div>'; return; }
  box.innerHTML = stocks.map((s) => `<div class="stock-item ${s.symbol === state.currentSymbol ? "active" : ""}" data-symbol="${s.symbol}"><div><span class="stock-name">${s.name}</span>${s.industry ? `<span class="stock-industry">· ${s.industry}</span>` : ""}${s.tags?.length ? `<div class="stock-tags">${s.tags.slice(0,4).map(t => `<span class="mini">${t}</span>`).join("")}</div>` : ""}</div><span class="stock-code">${s.symbol}</span></div>`).join("");
  box.querySelectorAll(".stock-item").forEach((el) => { el.addEventListener("click", () => selectStock(el.dataset.symbol)); });
}
function renderIndustryOptions() {
  const sel = $("industrySelect");
  const keys = Object.keys(state.catalog);
  if (!keys.length) { sel.innerHTML = '<option>無資料</option>'; return; }
  state.currentIndustry = keys.includes("半導體") ? "半導體" : keys[0];
  sel.innerHTML = keys.map((k) => `<option value="${k}">${k}</option>`).join("");
  sel.value = state.currentIndustry;
  renderStockList(state.catalog[state.currentIndustry]);
}
async function loadCatalog() { const res = await fetch("/api/catalog"); state.catalog = await res.json(); renderIndustryOptions(); }
async function selectStock(symbol) {
  if (symbol === state.currentSymbol) return;
  state.currentSymbol = symbol;
  document.querySelectorAll(".stock-item").forEach((el) => { el.classList.toggle("active", el.dataset.symbol === symbol); });
  syncTickerActive();
  await loadDashboard();
}

// ── 智能選股 ──
async function loadScreener(forceRefresh = false) {
  $("screenerBody").innerHTML = '<div class="screener-loading">⏳ 正在掃描所有標的（首次需 30-60 秒）...</div>';
  $("screenerUpdated").textContent = "掃描中...";
  try {
    const url = "/api/screener" + (forceRefresh ? "?refresh=true" : "");
    const res = await fetch(url);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const data = await res.json();
    renderScreener(data);
  } catch (e) {
    $("screenerBody").innerHTML = `<div class="message">選股載入失敗：${e.message}</div>`;
  }
}

function renderScreener(data) {
  $("screenerUpdated").textContent = `更新：${data.updated_at || "-"} · 掃描 ${data.total_scanned || 0} 檔`;
  const tiers = data.tiers || {};
  const order = ["under_100", "100_to_1000", "over_1000"];
  let html = "";
  for (const key of order) {
    const tier = tiers[key];
    if (!tier) continue;
    const items = tier.items || [];
    html += `<div class="screener-tier">
      <div class="screener-tier-title">
        <span>${tier.label}（${tier.range}）</span>
        <span style="font-weight:400;color:var(--weak);font-size:11px">共 ${items.length} 檔</span>
      </div>`;
    if (!items.length) {
      html += `<div style="padding:12px 0;text-align:center;color:var(--weak);font-size:12px">此價格帶暫無符合標的</div>`;
    } else {
      html += items.map((s, i) => {
        const scoreCls = s.score >= 65 ? "hi" : s.score < 45 ? "lo" : "";
        const chgCls = clsByNumber(s.change_pct);
        const chg5Cls = clsByNumber(s.change5);
        const maLine = [
          s.ma20_above !== null && s.ma20_above !== undefined ? (s.ma20_above ? "站MA20✓" : "跌MA20") : "",
          s.ma60_above !== null && s.ma60_above !== undefined ? (s.ma60_above ? "站MA60✓" : "跌MA60") : "",
        ].filter(Boolean).join(" ");
        return `<div class="screener-item" data-symbol="${s.symbol}">
          <div class="si-top">
            <div>
              <span class="si-name">${i+1}. ${s.name}</span>
              <span class="si-code"> ${s.symbol}</span>
            </div>
            <span class="si-score ${scoreCls}">${s.score}</span>
          </div>
          <div class="si-meta">
            <span class="${chgCls}">日 ${fmtSigned(s.change_pct)}%</span>
            <span class="${chg5Cls}">5日 ${s.change5 !== null && s.change5 !== undefined ? fmtSigned(s.change5)+"%" : "-"}</span>
            <span>RSI ${s.rsi14 ?? "-"}</span>
            <span>${fmtPrice(s.price)}</span>
            ${maLine ? `<span style="color:var(--weak)">${maLine}</span>` : ""}
          </div>
          ${s.reasons?.length ? `<div class="si-meta" style="flex-wrap:wrap;gap:4px">${s.reasons.slice(0,3).map(r=>`<span class="badge outline" style="font-size:10px">${r}</span>`).join("")}</div>` : ""}
        </div>`;
      }).join("");
    }
    html += `</div>`;
  }
  html += `<div class="screener-note">${data.disclaimer || ""}</div>`;
  $("screenerBody").innerHTML = html;
  $("screenerBody").querySelectorAll(".screener-item").forEach((el) => {
    el.addEventListener("click", () => {
      // v5.8：從「智能選股」點股票時，保留在智能選股分頁，不再跳回個股清單。
      $("screenerBody").querySelectorAll(".screener-item").forEach(x => x.classList.toggle("active", x === el));
      selectStock(el.dataset.symbol);
    });
  });
}

function switchTab(tabName) {
  document.querySelectorAll(".panel-tab").forEach(t => t.classList.toggle("active", t.dataset.tab === tabName));
  document.querySelectorAll(".panel-body").forEach(b => b.classList.toggle("active", b.id === `tab-${tabName}`));
}

document.querySelectorAll(".panel-tab").forEach(tab => {
  tab.addEventListener("click", () => {
    switchTab(tab.dataset.tab);
    if (tab.dataset.tab === "screener" && $("screenerBody").innerHTML.includes("screener-loading")) {
      loadScreener();
    }
  });
});

$("screenerRefreshBtn").addEventListener("click", () => loadScreener(true));


function setTabStatus(viewName, status, title = "") {
  const tab = document.querySelector(`#contentTabs .content-tab[data-view="${viewName}"]`);
  if (!tab) return;
  tab.querySelectorAll(".tab-status").forEach(x => x.remove());
  const dot = document.createElement("span");
  dot.className = `tab-status ${status || "warn"}`;
  dot.title = title;
  tab.appendChild(dot);
}

function updateContentTabStatus(data) {
  const stock = data?.stock || {};
  const insights = data?.insights || {};
  const flow = data?.flow || {};
  const f = data?.fundamental || {};
  const sector = data?.sector || {};
  const margin = data?.margin || {};
  const revenue = data?.revenue || {};
  const news = data?.news || {};
  const extended = insights?.extended || {};
  if ($("uiStatusText")) {
    const t = stock?.updated_at ? stock.updated_at.split(" ")[1] : "-";
    $("uiStatusText").textContent = `${stock?.name || state.currentSymbol} · 更新 ${t}`;
  }

  setTabStatus("kline", stock?.chart ? "ok" : "bad", stock?.chart ? "K 線資料正常" : "K 線資料缺漏");
  setTabStatus("entry", insights?.entry ? "ok" : "warn", insights?.entry ? "AI 進場結論正常" : "AI 進場結論缺漏");
  setTabStatus("summary", (insights?.summary || []).length ? "ok" : "warn", (insights?.summary || []).length ? "摘要正常" : "摘要缺漏");
  setTabStatus("market", stock?.price ? "ok" : "warn", stock?.price ? "市場數據正常" : "市場數據缺漏");
  setTabStatus("price", extended?.price_energy ? "ok" : "warn", extended?.price_energy ? "價格能量正常" : "價格能量缺漏");
  setTabStatus("chip", extended?.chip_30d?.available ? "ok" : "warn", extended?.chip_30d?.available ? "30 日籌碼正常" : "30 日籌碼暫無資料");
  setTabStatus("margin", margin?.available ? "ok" : "warn", margin?.available ? "融資融券正常" : (margin?.message || "融資融券暫無資料"));
  setTabStatus("revenue", revenue?.available ? "ok" : "warn", revenue?.available ? "月營收正常" : (revenue?.message || "月營收暫無資料"));
  setTabStatus("valuation", extended?.valuation_dividend ? "ok" : "warn", extended?.valuation_dividend ? "估值資料正常" : "估值資料缺漏");
  setTabStatus("health", extended?.financial_health ? "ok" : "warn", extended?.financial_health ? "財務健全度正常" : "財務健全度缺漏");
  setTabStatus("support", insights?.support_resistance ? "ok" : "warn", insights?.support_resistance ? "支撐壓力正常" : "支撐壓力缺漏");
  setTabStatus("sector", sector?.available ? "ok" : "warn", sector?.available ? "族群資料正常" : (sector?.message || "族群資料暫無"));
  setTabStatus("flow", flow?.available ? "ok" : "warn", flow?.available ? "法人籌碼正常" : (flow?.message || "法人籌碼暫無"));
  setTabStatus("fundamental", f?.available ? "ok" : "warn", f?.available ? "基本面正常" : (f?.message || "基本面暫無"));
  setTabStatus("signal", insights?.score !== null && insights?.score !== undefined ? "ok" : "warn", insights?.score !== null && insights?.score !== undefined ? "評分正常" : "評分缺漏");
  setTabStatus("sentiment", insights?.news_sentiment ? "ok" : "warn", insights?.news_sentiment ? "新聞情緒正常" : "新聞情緒缺漏");
  setTabStatus("news", (news?.items || []).length ? "ok" : "warn", (news?.items || []).length ? "新聞正常" : (news?.message || "目前沒有新聞"));
}

function switchContentTab(viewName) {
  document.querySelectorAll("#contentTabs .content-tab").forEach(t => t.classList.toggle("active", t.dataset.view === viewName));
  document.querySelectorAll(".content-panel").forEach(p => p.classList.toggle("active", p.dataset.view === viewName));
  // Plotly 在隱藏分頁中有時寬度不會自動重算，切回來時強制 resize。
  setTimeout(() => {
    try { if (viewName === "kline") Plotly.Plots.resize("chart"); } catch (_) {}
    try { if (viewName === "kline") Plotly.Plots.resize("flowTreemapChart"); } catch (_) {}
    try { if (viewName === "flow") Plotly.Plots.resize("flowChart"); } catch (_) {}
  }, 80);
}

document.querySelectorAll("#contentTabs .content-tab").forEach(tab => {
  tab.addEventListener("click", () => switchContentTab(tab.dataset.view));
});
document.querySelectorAll("#quickActions .quick-action").forEach(btn => {
  btn.addEventListener("click", () => switchContentTab(btn.dataset.jump));
});

// ── 圖表 ──
function renderChart(stock) {
  $("chartTitle").textContent = `${stock.name} ${stock.symbol} 日 K 線`;
  const fig = JSON.parse(stock.chart);
  fig.layout = fig.layout || {};
  const vw = window.innerWidth || document.documentElement.clientWidth || 1200;
  const isMobile = vw <= 680;
  fig.layout.height = isMobile ? (vw <= 390 ? 300 : 320) : 430;
  fig.layout.margin = isMobile ? { l: 4, r: 4, t: 4, b: 4 } : { l: 8, r: 8, t: 8, b: 6 };
  fig.layout.font = { ...(fig.layout.font || {}), size: isMobile ? 9 : 11 };
  fig.layout.legend = {
    ...(fig.layout.legend || {}),
    orientation: "h", y: 1.02, x: 1, xanchor: "right",
    font: { size: isMobile ? 9 : 10 },
    bgcolor: "rgba(0,0,0,0)"
  };
  if (fig.layout.xaxis) fig.layout.xaxis.tickfont = { size: isMobile ? 8 : 10 };
  if (fig.layout.yaxis) fig.layout.yaxis.tickfont = { size: isMobile ? 8 : 10 };
  // v4.8：所有均線預設顯示，不需要切換
  Plotly.react("chart", fig.data, fig.layout, { displayModeBar: false, responsive: true, scrollZoom: false });
}

// ── Metrics ──
function renderMetrics(stock) {
  const isUp = stock.change >= 0;
  const cls = stock.change === 0 ? "" : isUp ? "up" : "down";
  const change5cls = clsByNumber(stock.change5);
  const volRatio = stock.vol_ratio;
  const volCls = volRatio === null || volRatio === undefined ? "" : volRatio >= 1.5 ? "warn" : "";
  const has = (v) => v !== null && v !== undefined;
  const kdCls = has(stock.kd_k) ? (stock.kd_k > 80 ? "up" : stock.kd_k < 20 ? "down" : "") : "";
  const rsiCls = has(stock.rsi14) ? (stock.rsi14 > 70 ? "up" : stock.rsi14 < 30 ? "down" : "") : "";
  const todayHint = stock.is_today_bar ? `· 含今日 intraday` : (stock.last_bar_date ? `· 最後交易日 ${stock.last_bar_date}` : "");
  $("metrics").innerHTML = [
    metricCard(`${stock.name} ${stock.symbol}`, fmtPrice(stock.price),
      `${fmtSigned(stock.change)} / ${fmtSigned(stock.change_pct)}%  · 昨收 ${fmtPrice(stock.prev_close)} · ${stock.market} ${todayHint}${stock.tags?.length ? " · " + stock.tags.slice(0,5).join(" / ") : ""}`,
      cls, true),
    metricCard("今日開盤", fmtPrice(stock.open), `高 ${fmtPrice(stock.high)} / 低 ${fmtPrice(stock.low)}`),
    metricCard("近 5 日漲跌", stock.change5 === null ? "-" : fmtSigned(stock.change5) + "%", "", change5cls),
    metricCard("今日成交量", fmtLots(stock.volume_lots), `20 日均量 ${fmtLots(stock.avg_vol20_lots)}`),
    metricCard("量比 (今/20MA)", volRatio === null || volRatio === undefined ? "-" : volRatio.toFixed(2), "", volCls),
    metricCard("MA5 / 10 / 20", `${fmtPrice(stock.ma5)} / ${fmtPrice(stock.ma10)} / ${fmtPrice(stock.ma20)}`),
    metricCard("MA60 / 120 / 240", `${fmtPrice(stock.ma60)} / ${fmtPrice(stock.ma120)} / ${fmtPrice(stock.ma240)}`),
    metricCard("RSI 14", stock.rsi14 ?? "-",
      has(stock.rsi14) && stock.rsi14 > 70 ? "超買" : has(stock.rsi14) && stock.rsi14 < 30 ? "超賣" : "", rsiCls),
    metricCard("KD (K / D)", `${stock.kd_k ?? "-"} / ${stock.kd_d ?? "-"}`,
      has(stock.kd_k) && stock.kd_k > 80 ? "高檔" : has(stock.kd_k) && stock.kd_k < 20 ? "低檔" : `更新 ${stock.updated_at?.split(" ")[1] ?? ""}`, kdCls),
  ].join("");
}

function renderSummary(insights) {
  const box = $("summaryBox");
  const items = insights?.summary || [];
  if (!items.length) { box.innerHTML = '<div class="message">目前沒有摘要資料</div>'; return; }
  box.innerHTML = `<div class="summary-list">${items.map(t => `<div class="item">${t}</div>`).join("")}</div>`;
}
function renderEntryDecision(insights) {
  const box = $("entryDecisionBox");
  const e = insights?.entry;
  if (!e) { box.innerHTML = '<div class="message">目前無法產生進場結論</div>'; return; }
  const labelCls = insights.score >= 60 ? "up" : insights.score < 45 ? "down" : "warn";
  box.innerHTML = `<div class="decision-box"><div class="decision-title ${labelCls}">${e.label}</div><div class="decision-action">${e.action}</div><div class="info-list" style="padding:0"><div class="info-row"><span class="k">參考停損 / 支撐</span><span class="v">${fmtPrice(e.stop_reference)} ${e.stop_distance_pct !== null && e.stop_distance_pct !== undefined ? `(${e.stop_distance_pct}%)` : ""}</span></div><div class="info-row"><span class="k">參考停利 / 壓力</span><span class="v">${fmtPrice(e.take_profit_reference)} ${e.upside_pct !== null && e.upside_pct !== undefined ? `(+${e.upside_pct}%)` : ""}</span></div></div><div class="warn-list">${(e.positives||[]).map(x => `<div class="good">✔ ${x}</div>`).join("")}${(e.warnings||[]).map(x => `<div class="bad">⚠ ${x}</div>`).join("")}</div><div style="font-size:11px;color:var(--weak)">${insights.disclaimer || ""}</div></div>`;
}
function renderSupportRisk(stock, insights) {
  const box = $("supportBox");
  const sr = insights?.support_resistance || {};
  const price = stock?.price;
  const sup20 = sr.support_20d, res20 = sr.resistance_20d, sup60 = sr.support_60d, res60 = sr.resistance_60d;
  const down20 = price && sup20 ? ((price / sup20 - 1) * 100).toFixed(2) + "%" : "-";
  const up20 = price && res20 ? ((res20 / price - 1) * 100).toFixed(2) + "%" : "-";
  box.innerHTML = `<div class="info-list"><div class="info-row"><span class="k">20 日支撐</span><span class="v">${fmtPrice(sup20)} / 下檔 ${down20}</span></div><div class="info-row"><span class="k">20 日壓力</span><span class="v">${fmtPrice(res20)} / 上檔 ${up20}</span></div><div class="info-row"><span class="k">60 日支撐</span><span class="v">${fmtPrice(sup60)}</span></div><div class="info-row"><span class="k">60 日壓力</span><span class="v">${fmtPrice(res60)}</span></div></div>`;
}
async function loadFlowHeatmap(forceRefresh = false) {
  const box = $("flowHeatmapBox");
  if (!box) return;
  box.innerHTML = `<div class="message">${skel("80%","14px")}<br><br>${skel("65%","14px")}</div>`;
  try {
    const url = "/api/flow-heatmap" + (forceRefresh ? "?refresh=true" : "");
    const res = await fetch(url, { cache: "no-store" });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const data = await res.json();
    renderFlowHeatmap(data);
  } catch (e) {
    box.innerHTML = `<div class="message">Heat Map 載入失敗：${e.message}</div>`;
  }
}

function renderFlowHeatmap(data) {
  const box = $("flowHeatmapBox");
  const sectors = data?.sectors || [];
  if (!sectors.length) {
    box.innerHTML = `<div class="message">目前沒有足夠資料產生 Heat Map</div>`;
    return;
  }

  box.innerHTML = `
    <div class="heatmap-toolbar">
      <span>${data.color_rule || "紅色＝資金淨流入；綠色＝資金淨流出"}</span>
      <span>更新 ${data.updated_at || "-"}</span>
    </div>
    <div class="heatmap-desc">
      方塊大小＝法人淨買賣超絕對張數；顏色＝法人淨買賣超佔成交量比例。紅色流入、綠色流出。
    </div>
    <div id="flowTreemapChart" style="width:100%"></div>
    <div class="screener-note">${data.disclaimer || ""}</div>
  `;

  const maxAbs = Math.max(1, Number(data.max_abs_pct || 1));
  const sorted = [...sectors].sort((a, b) => Math.abs(Number(b.score_pct || 0)) - Math.abs(Number(a.score_pct || 0)));

  const labels = sorted.map(s => s.sector);
  const parents = sorted.map(() => "");
  const values = sorted.map(s => {
    const net = Math.abs(Number(s.net_lots || 0));
    const vol = Math.max(1, Number(s.volume_lots || 0));
    // 方塊大小用法人淨買賣超絕對張數；若法人資料太小，用成交量開根號補最低可視面積。
    return Math.max(3, net || Math.sqrt(vol));
  });
  const colors = sorted.map(s => Number(s.score_pct || 0));
  const customdata = sorted.map(s => {
    const pct = Number(s.score_pct || 0);
    const flow = Number(s.net_lots || 0);
    const vol = Number(s.volume_lots || 0);
    const impactPct = vol ? Math.abs(flow / vol * 100) : 0;
    const top = (s.top_stocks || []).slice(0, 4).map(x => {
      const sign = Number(x.net_lots || 0) > 0 ? "+" : "";
      const np = x.net_pct === null || x.net_pct === undefined ? "-" : `${fmtSigned(Number(x.net_pct))}%`;
      return `${x.name} ${sign}${fmtNum(x.net_lots)}張 / ${np}`;
    }).join("<br>");
    return [
      `${fmtSigned(pct)}%`,
      impactPct.toFixed(2) + "%",
      fmtSigned(flow, 0) + " 張",
      fmtLots(vol),
      s.up_count || 0,
      s.down_count || 0,
      s.latest_date || "-",
      top || "-",
    ];
  });

  const trace = {
    type: "treemap",
    labels,
    parents,
    values,
    branchvalues: "total",
    texttemplate: "<b>%{label}</b><br>%{customdata[0]}",
    textfont: { size: 13, color: "#f8fafc" },
    marker: {
      colors,
      cmin: -maxAbs,
      cmax: maxAbs,
      cmid: 0,
      colorscale: [
        [0.0, "#14532d"],
        [0.38, "#166534"],
        [0.5, "#1e293b"],
        [0.62, "#7f1d1d"],
        [1.0, "#b91c1c"],
      ],
      line: { color: "#0f172a", width: 3 },
      colorbar: {
        title: { text: "佔量%", font: { color: "#e5e7eb" } },
        tickfont: { color: "#e5e7eb" },
        outlinecolor: "#334155",
      },
    },
    hovertemplate:
      "<b>%{label}</b><br>" +
      "佔成交量：%{customdata[0]}<br>" +
      "法人淨買賣超：%{customdata[2]}<br>" +
      "成交量：%{customdata[3]}<br>" +
      "上漲/下跌：%{customdata[4]} / %{customdata[5]} 檔<br>" +
      "資料日：%{customdata[6]}<br><br>" +
      "%{customdata[7]}<extra></extra>",
    customdata,
    tiling: { pad: 3, packing: "squarify" },
    pathbar: { visible: false },
  };

  const layout = {
    margin: { l: 0, r: 0, t: 0, b: 0 },
    paper_bgcolor: "rgba(0,0,0,0)",
    plot_bgcolor: "rgba(0,0,0,0)",
    font: { color: "#e5e7eb", family: "Inter, system-ui, -apple-system, BlinkMacSystemFont, 'Noto Sans TC', sans-serif" },
    height: Math.max(260, Math.min(360, Math.floor(window.innerHeight * 0.31))),
    uniformtext: { minsize: 10, mode: "hide" },
  };

  Plotly.react("flowTreemapChart", [trace], layout, {
    displayModeBar: false,
    responsive: true,
    scrollZoom: false,
    displaylogo: false,
  });
}

function renderSector(sector) {
  const box = $("sectorBox");
  if (!sector?.available) { box.innerHTML = `<div class="message">${sector?.message || "目前無族群資料"}</div>`; return; }
  const cls = sector.avg_day_change > 0 ? "up" : sector.avg_day_change < 0 ? "down" : "";
  const topRows = (sector.top || []).map(s => `<div class="info-row"><span class="k">${s.name} ${s.symbol}</span><span class="v ${clsByNumber(s.change_pct)}">${fmtSigned(s.change_pct)}%</span></div>`).join("");
  box.innerHTML = `<div class="info-list"><div class="info-row"><span class="k">族群</span><span class="v">${sector.sector} · ${sector.tone}</span></div><div class="info-row"><span class="k">今日平均漲跌</span><span class="v ${cls}">${fmtSigned(sector.avg_day_change)}%</span></div><div class="info-row"><span class="k">近 5 日平均</span><span class="v ${clsByNumber(sector.avg_5d_change)}">${sector.avg_5d_change === null || sector.avg_5d_change === undefined ? "-" : fmtSigned(sector.avg_5d_change) + "%"}</span></div><div class="info-row"><span class="k">上漲 / 下跌家數</span><span class="v">${sector.up_count} / ${sector.down_count}</span></div>${topRows}</div>`;
}
function renderNewsSentiment(insights) {
  const box = $("newsSentimentBox");
  const s = insights?.news_sentiment;
  if (!s) { box.innerHTML = '<div class="message">目前無新聞情緒資料</div>'; return; }
  const cls = s.tone === "偏多" ? "up" : s.tone === "偏空" ? "down" : "";
  box.innerHTML = `<div class="info-list"><div class="info-row"><span class="k">情緒</span><span class="v ${cls}">${s.tone}</span></div><div class="info-row"><span class="k">樣本數 / 分數</span><span class="v">${s.sample_size} / ${s.score}</span></div><div class="info-row"><span class="k">偏多關鍵字</span><span class="v">${(s.positive_hits || []).join("、") || "-"}</span></div><div class="info-row"><span class="k">偏空關鍵字</span><span class="v">${(s.negative_hits || []).join("、") || "-"}</span></div></div>`;
}
function renderMarketData(stock, fundamental) {
  const box = $("marketBox");
  const high52 = fundamental?.fifty_two_week_high ?? null;
  const low52 = fundamental?.fifty_two_week_low ?? null;
  const distanceHigh = high52 && stock.price ? ((stock.price / high52 - 1) * 100).toFixed(2) + "%" : "-";
  const distanceLow = low52 && stock.price ? ((stock.price / low52 - 1) * 100).toFixed(2) + "%" : "-";
  box.innerHTML = `<div class="info-list"><div class="info-row"><span class="k">市值</span><span class="v">${fundamental?.market_cap_text || "-"} ${fundamental?.currency || ""}</span></div><div class="info-row"><span class="k">52 週高 / 低</span><span class="v">${fmtPrice(high52)} / ${fmtPrice(low52)}</span></div><div class="info-row"><span class="k">距 52 週高</span><span class="v ${distanceHigh.startsWith('-') ? 'down' : 'up'}">${distanceHigh}</span></div><div class="info-row"><span class="k">距 52 週低</span><span class="v ${distanceLow.startsWith('-') ? 'down' : 'up'}">${distanceLow}</span></div><div class="info-row"><span class="k">分析師均價目標</span><span class="v">${fmtPrice(fundamental?.target_mean_price)}</span></div><div class="info-row"><span class="k">成交量 / 量比</span><span class="v">${fmtLots(stock.volume_lots)} / ${stock.vol_ratio ?? "-"}</span></div></div>`;
}
function renderExtendedAnalysis(insights, margin, revenue) {
  const e = insights?.extended || {};
  const pe = e.price_energy || {};
  const chip = e.chip_30d || {};
  const val = e.valuation_dividend || {};
  const health = e.financial_health || {};
  const m = margin || e.margin_trading || {};
  const rev = revenue || e.monthly_revenue || {};
  $("priceEnergyBox").innerHTML = `<div class="info-list"><div class="info-row"><span class="k">判斷</span><span class="v ${pe.tone === '偏多' ? 'up' : pe.tone === '偏弱' ? 'down' : ''}">${pe.tone || '-'}</span></div><div class="info-row"><span class="k">RSI / KD</span><span class="v">${pe.rsi14 ?? '-'} / ${pe.kd ?? '-'}</span></div>${(pe.points || []).map(x => `<div class="info-row"><span class="k">訊號</span><span class="v">${x}</span></div>`).join("")}</div>`;
  $("chip30Box").innerHTML = chip.available ? `<div class="info-list"><div class="info-row"><span class="k">30 日籌碼</span><span class="v ${chip.tone === '偏多' ? 'up' : chip.tone === '偏空' ? 'down' : 'warn'}">${chip.tone}</span></div><div class="info-row"><span class="k">統計交易日</span><span class="v">${chip.days} 日</span></div><div class="info-row"><span class="k">外資累計</span><span class="v ${clsByNumber(chip.sum_foreign_lots)}">${fmtSigned(chip.sum_foreign_lots, 0)} 張</span></div><div class="info-row"><span class="k">投信累計</span><span class="v ${clsByNumber(chip.sum_trust_lots)}">${fmtSigned(chip.sum_trust_lots, 0)} 張</span></div><div class="info-row"><span class="k">自營商累計</span><span class="v ${clsByNumber(chip.sum_dealer_lots)}">${fmtSigned(chip.sum_dealer_lots, 0)} 張</span></div><div class="info-row"><span class="k">三大法人合計</span><span class="v ${clsByNumber(chip.sum_total_lots)}">${fmtSigned(chip.sum_total_lots, 0)} 張</span></div></div>` : `<div class="message">目前無 30 日籌碼資料</div>`;
  $("marginBox").innerHTML = m.available ? `<div class="info-list"><div class="info-row"><span class="k">日期 / 狀態</span><span class="v">${m.date || '-'} · ${m.tone || '-'}</span></div><div class="info-row"><span class="k">融資餘額</span><span class="v">${fmtNum(m.margin_balance_lots)} 張</span></div><div class="info-row"><span class="k">融資變化</span><span class="v ${clsByNumber(m.margin_change_lots)}">${fmtSigned(m.margin_change_lots, 0)} 張</span></div><div class="info-row"><span class="k">融券餘額</span><span class="v">${fmtNum(m.short_balance_lots)} 張</span></div><div class="info-row"><span class="k">融券變化</span><span class="v ${clsByNumber(m.short_change_lots)}">${fmtSigned(m.short_change_lots, 0)} 張</span></div></div>` : `<div class="message">${m.message || '暫無融資融券資料'}</div>`;
  $("revenueBox").innerHTML = rev.available ? `<div class="info-list"><div class="info-row"><span class="k">月份 / 判斷</span><span class="v ${rev.tone === '成長' ? 'up' : rev.tone === '衰退' ? 'down' : ''}">${rev.date || '-'} · ${rev.tone || '-'}</span></div><div class="info-row"><span class="k">月營收</span><span class="v">${fmtNum(rev.revenue_million)} 百萬元</span></div><div class="info-row"><span class="k">月增率 MoM</span><span class="v ${clsByNumber(rev.mom_pct)}">${rev.mom_pct ?? '-'}%</span></div><div class="info-row"><span class="k">年增率 YoY</span><span class="v ${clsByNumber(rev.yoy_pct)}">${rev.yoy_pct ?? '-'}%</span></div></div>` : `<div class="message">${rev.message || '暫無月營收資料'}</div>`;
  $("valuationBox").innerHTML = `<div class="info-list"><div class="info-row"><span class="k">判斷</span><span class="v ${val.tone === '估值偏高' ? 'warn' : ''}">${val.tone || '-'}</span></div>${(val.points || []).map(x => `<div class="info-row"><span class="k">估值</span><span class="v">${x}</span></div>`).join("")}<div class="info-row"><span class="k">分析師均價目標</span><span class="v">${fmtPrice(val.target_mean_price)}</span></div></div>`;
  $("healthBox").innerHTML = `<div class="info-list"><div class="info-row"><span class="k">健全度</span><span class="v ${health.score >= 70 ? 'up' : health.score < 45 ? 'down' : 'warn'}">${health.tone || '-'} · ${health.score ?? '-'}</span></div>${(health.points || []).map(x => `<div class="info-row"><span class="k">財務</span><span class="v">${x}</span></div>`).join("")}</div>`;
}
function renderFundamental(f) {
  const box = $("fundamentalBox");
  if (!f?.available) { box.innerHTML = `<div class="message">${f?.message || "目前無基本面資料"}</div>`; return; }
  box.innerHTML = `<div class="info-list"><div class="info-row"><span class="k">本益比 TTM / Forward</span><span class="v">${f.trailing_pe ?? "-"} / ${f.forward_pe ?? "-"}</span></div><div class="info-row"><span class="k">股價淨值比 P/B</span><span class="v">${f.price_to_book ?? "-"}</span></div><div class="info-row"><span class="k">EPS TTM</span><span class="v">${f.eps_ttm ?? "-"}</span></div><div class="info-row"><span class="k">營收 / 盈餘成長</span><span class="v">${f.revenue_growth_pct ?? "-"}% / ${f.earnings_growth_pct ?? "-"}%</span></div><div class="info-row"><span class="k">毛利率 / 淨利率</span><span class="v">${f.gross_margin_pct ?? "-"}% / ${f.profit_margin_pct ?? "-"}%</span></div><div class="info-row"><span class="k">ROE / 負債權益比</span><span class="v">${f.roe_pct ?? "-"}% / ${f.debt_to_equity ?? "-"}</span></div><div class="info-row"><span class="k">股息殖利率</span><span class="v">${f.dividend_yield_pct ?? "-"}%</span></div></div>`;
}
function renderSignal(insights) {
  const box = $("signalBox");
  if (!insights || insights.score === null || insights.score === undefined) { box.innerHTML = '<div class="message">目前無法評分</div>'; return; }
  const scoreCls = insights.score >= 60 ? "up" : insights.score < 45 ? "down" : "";
  const reasons = insights.reasons || [];
  box.innerHTML = `<div class="score-box"><div><div class="score-level">${insights.level}</div><div style="font-size:11px;color:var(--weak);margin-top:3px">${insights.disclaimer || ""}</div></div><div class="score-main ${scoreCls}">${insights.score}</div></div><div class="reason-tags">${reasons.length ? reasons.map(r => `<span class="badge">${r}</span>`).join("") : '<span class="badge outline">無明顯訊號</span>'}</div>`;
}
function renderFlow(flow) {
  const box = $("flowBox");
  const streakBadge = $("streakBadge");
  streakBadge.innerHTML = "";
  if (!flow.available || !flow.history?.length) {
    box.innerHTML = `<div class="message">${flow.message || "目前沒有三大法人資料"}</div>`;
    try { Plotly.purge("flowChart"); } catch (_) {}
    return;
  }
  if (flow.foreign_streak !== null && flow.foreign_streak !== undefined) {
    const days = Math.abs(flow.foreign_streak);
    if (days >= 1) {
      const isBuy = flow.foreign_streak > 0;
      streakBadge.innerHTML = `<span class="badge ${isBuy ? "streak-up" : "streak-down"}">外資連${isBuy ? "買" : "賣"} ${days} 日</span>`;
    }
  }
  const rows = flow.history.map((r) => `<tr><td>${r.date}</td><td class="${clsByNumber(r.foreign)}">${fmtSharesAsLots(r.foreign)}</td><td class="${clsByNumber(r.trust)}">${fmtSharesAsLots(r.trust)}</td><td class="${clsByNumber(r.dealer)}">${fmtSharesAsLots(r.dealer)}</td><td class="${clsByNumber(r.total)}"><b>${fmtSharesAsLots(r.total)}</b></td></tr>`).join("");
  box.innerHTML = `<div id="flowChart" class="flow-chart"></div><table class="flow-table"><thead><tr><th>日期</th><th>外資</th><th>投信</th><th>自營商</th><th>合計</th></tr></thead><tbody>${rows}</tbody></table>`;
  const hist = [...flow.history].reverse();
  const x = hist.map(r => r.date);
  const toLots = (v) => Math.round((Number(v) || 0) / 1000);
  const data = [
    {type:"bar", name:"外資", x, y:hist.map(r=>toLots(r.foreign))},
    {type:"bar", name:"投信", x, y:hist.map(r=>toLots(r.trust))},
    {type:"bar", name:"自營商", x, y:hist.map(r=>toLots(r.dealer))},
    {type:"scatter", mode:"lines+markers", name:"合計", x, y:hist.map(r=>toLots(r.total)), line:{width:2.2}},
  ];
  const layout = {
    paper_bgcolor:"rgba(0,0,0,0)", plot_bgcolor:"rgba(0,0,0,0)",
    font:{color:"#94a3b8", size:11}, margin:{l:48,r:16,t:28,b:60}, height:320,
    barmode:"relative", hovermode:"x unified", legend:{orientation:"h", y:1.12, x:0},
    xaxis:{gridcolor:"#1e293b", type:"category", tickangle:-45, nticks:10},
    yaxis:{gridcolor:"#1e293b", title:"買賣超(張)", zeroline:true, zerolinecolor:"rgba(148,163,184,.45)"},
  };
  Plotly.react("flowChart", data, layout, {displayModeBar:false, responsive:true});
}
function renderNews(news) {
  const box = $("newsBox");
  if (!news.items?.length) { box.innerHTML = `<div class="message">${news.message || "目前沒有新聞"}</div>`; return; }
  box.innerHTML = news.items.map((n) => `<div class="news-item"><a href="${n.link}" target="_blank" rel="noopener noreferrer">${n.title}</a><div class="news-meta">${n.source || "news"} · ${n.published || ""}</div></div>`).join("");
}

async function loadDashboard() {
  if (state.inflightCtrl) state.inflightCtrl.abort();
  state.inflightCtrl = new AbortController();
  const ctrl = state.inflightCtrl;
  $("metrics").innerHTML = metricsSkeleton();
  ["entryDecisionBox","summaryBox","marketBox","priceEnergyBox","chip30Box","marginBox","revenueBox","valuationBox","healthBox","supportBox","sectorBox","flowHeatmapBox","flowBox","fundamentalBox","signalBox","newsSentimentBox","newsBox"].forEach(id => { $(id).innerHTML = `<div class="message">${skel("80%","14px")}<br><br>${skel("65%","14px")}</div>`; });
  try {
    const res = await fetch(`/api/dashboard/${state.currentSymbol}?period=${state.currentPeriod}`, { signal: ctrl.signal });
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    const data = await res.json();
    if (ctrl.signal.aborted) return;
    if (data.stock?.error) {
      $("metrics").innerHTML = `<div class="error-banner" style="grid-column:1/-1">⚠ ${data.stock.message}</div>`;
      return;
    }
    renderMetrics(data.stock);
    renderChart(data.stock);
    renderEntryDecision(data.insights);
    renderSummary(data.insights);
    renderMarketData(data.stock, data.fundamental);
    renderExtendedAnalysis(data.insights, data.margin, data.revenue);
    renderSupportRisk(data.stock, data.insights);
    renderSector(data.sector);
    await loadFlowHeatmap(false);
    renderFlow(data.flow);
    renderFundamental(data.fundamental);
    renderSignal(data.insights);
    renderNewsSentiment(data.insights);
    renderNews(data.news);
    updateContentTabStatus(data);
  } catch (e) {
    if (e.name === "AbortError") return;
    $("metrics").innerHTML = `<div class="error-banner" style="grid-column:1/-1">載入失敗：${e.message}</div>`;
  }
}

async function runSearch(q) {
  if (state.searchCtrl) state.searchCtrl.abort();
  if (!q) { renderStockList(state.catalog[state.currentIndustry]); return; }
  state.searchCtrl = new AbortController();
  try {
    const res = await fetch(`/api/search?q=${encodeURIComponent(q)}`, { signal: state.searchCtrl.signal });
    const results = await res.json();
    renderStockList(results);
  } catch (e) { /* aborted */ }
}

$("industrySelect").addEventListener("change", async (e) => {
  state.currentIndustry = e.target.value;
  const stocks = state.catalog[state.currentIndustry] || [];
  if (stocks.length) state.currentSymbol = stocks[0].symbol;
  renderStockList(stocks);
  await loadDashboard();
});
$("searchInput").addEventListener("input", (e) => {
  const q = e.target.value.trim();
  clearTimeout(state.searchTimer);
  state.searchTimer = setTimeout(() => runSearch(q), 220);
});
$("reloadBtn").addEventListener("click", () => { loadTicker(); loadDashboard(); loadFlowHeatmap(true); });
$("heatmapRefreshBtn").addEventListener("click", () => loadFlowHeatmap(true));
$("periodChips").addEventListener("click", (e) => {
  const chip = e.target.closest(".chip");
  if (!chip) return;
  state.currentPeriod = chip.dataset.p;
  document.querySelectorAll("#periodChips .chip").forEach((c) => c.classList.toggle("active", c === chip));
  loadDashboard();
});
setInterval(loadTicker, 60_000);
setInterval(() => loadDashboard(), 5 * 60_000);

(async function init() {
  loadTicker();
  await loadCatalog();
  await loadDashboard();
  loadFlowHeatmap(false);
  // 智能選股不在 init 自動觸發，點進 tab 才觸發（節省啟動時間）
})();
</script>
</body>
</html>
"""


@app.get("/", response_class=HTMLResponse)
def index():
    return HTML


if __name__ == "__main__":
    import uvicorn
    port = int(os.environ.get("PORT", "8000"))
    uvicorn.run(app, host="0.0.0.0", port=port)