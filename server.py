import os
import json
import time
import threading
import urllib.request
import urllib.parse
import ssl
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("PORT", 8080))
HOST = "0.0.0.0"

ctx = ssl.create_default_context()
ctx.check_hostname = False
ctx.verify_mode = ssl.CERT_NONE

CACHE_LOCK = threading.RLock()
LOAD_LOCK = threading.Lock()
IS_LOADING_SECURITIES = False

ALL_SECURITIES = {}      # code -> { code, name, market, category }
FUNDAMENTAL_CACHE = {}   # code -> { industry, chairman, business, annualDiv, companyDesc }
DAILY_QUOTE_CACHE = {}   # code -> { price, prevClose, open, high, low, volume, tradeDate, market }
MARKET_CACHE = {"ts": 0, "data": None}
KLINE_CACHE = {}         # code -> { ts, data }
VALUATION_CACHE = {}     # code -> { ts, data }
TOP5_CACHE = {"ts": 0, "key": "", "data": None}

DAILY_TTL = 1800         # 盤後收盤總表 30 分鐘共享快取（保護官方伺服器）
MARKET_TTL = 1800        # 大盤與期指盤後 30 分鐘共享快取
KLINE_TTL = 3600         # 歷史日 K 線 60 分鐘快取
TOP5_TTL = 900           # 策略雷達掃描結果 15 分鐘快取


def fetch_json(url, timeout=8):
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "TWStockPro-OpenDataClient/1.0",
            "Accept": "application/json, text/plain, */*",
        },
    )
    with urllib.request.urlopen(req, context=ctx, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8", errors="ignore")
        return json.loads(raw)


def safe_float(val, default=0.0):
    if val is None:
        return default
    s = str(val).replace(",", "").replace("+", "").replace("%", "").strip()
    if s in ("", "--", "---", "N/A", "None", "X"):
        return default
    try:
        return float(s)
    except ValueError:
        return default


def parse_roc_date(roc_str):
    parts = roc_str.strip().split("/")
    if len(parts) == 3:
        return f"{int(parts[1]):02d}/{int(parts[2]):02d}"
    return roc_str


def calc_diff_pct(price, prev_close):
    p = float(price or 0)
    y = float(prev_close or p)
    diff = round(p - y, 2)
    pct = round((diff / y) * 100, 2) if y > 0 else 0.0
    return {"price": p, "prevClose": y, "diff": diff, "pct": pct}


def calc_technical_indicators(bars):
    """根據官方歷史日 K 線計算 9 日 KD 值與 14 日 RSI 指標"""
    if not bars or len(bars) < 5:
        return {"k": 50.0, "d": 50.0, "rsi": 50.0}

    k_val = 50.0
    d_val = 50.0
    for i in range(len(bars)):
        window = bars[max(0, i - 8) : i + 1]
        low9 = min(b["low"] for b in window)
        high9 = max(b["high"] for b in window)
        close_p = bars[i]["close"]
        if high9 > low9:
            rsv = ((close_p - low9) / (high9 - low9)) * 100.0
        else:
            rsv = 50.0
        k_val = (2.0 / 3.0) * k_val + (1.0 / 3.0) * rsv
        d_val = (2.0 / 3.0) * d_val + (1.0 / 3.0) * k_val

    closes = [b["close"] for b in bars]
    slice_c = closes[-15:]
    gains = 0.0
    losses = 0.0
    for i in range(1, len(slice_c)):
        diff = slice_c[i] - slice_c[i - 1]
        if diff >= 0:
            gains += diff
        else:
            losses -= diff
    if losses == 0:
        rsi_val = 100.0 if gains > 0 else 50.0
    else:
        rs = (gains / (len(slice_c) - 1)) / (losses / (len(slice_c) - 1))
        rsi_val = 100.0 - (100.0 / (1.0 + rs))

    return {
        "k": round(k_val, 1),
        "d": round(d_val, 1),
        "rsi": round(rsi_val, 1),
    }


def load_all_tw_securities():
    """啟動與背景排程多執行緒平行載入全台上市櫃盤後收盤行情、名錄、真實公司簡介與歷年股利開放資料（含單飛防抖鎖）"""
    global IS_LOADING_SECURITIES
    with LOAD_LOCK:
        if IS_LOADING_SECURITIES:
            return
        IS_LOADING_SECURITIES = True

    try:
        print("[同步] 正在平行同步全台上市櫃官方 Open Data 盤後行情、基本資料與股利資料庫...")
        today_str = datetime.now().strftime("%m/%d")

        def load_tse_daily_and_list():
            try:
                data = fetch_json("https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL", timeout=15)
                sec_temp = {}
                q_temp = {}
                for item in data:
                    code = str(item.get("Code", "")).strip()
                    name = str(item.get("Name", "")).strip()
                    if not code or not name:
                        continue
                    is_etf = code.startswith("00")
                    sec_temp[code] = {
                        "code": code,
                        "name": name,
                        "market": "上市",
                        "category": "ETF" if is_etf else "STOCK",
                    }
                    close_p = safe_float(item.get("ClosingPrice"))
                    change_p = safe_float(item.get("Change"))
                    prev_p = round(close_p - change_p, 2) if close_p > 0 else 0.0
                    open_p = safe_float(item.get("OpeningPrice"), close_p)
                    high_p = safe_float(item.get("HighestPrice"), close_p)
                    low_p = safe_float(item.get("LowestPrice"), close_p)
                    vol_lots = int(round(safe_float(item.get("TradeVolume")) / 1000.0))
                    if close_p > 0:
                        q_temp[code] = {
                            "code": code,
                            "name": name,
                            "market": "上市",
                            "price": close_p,
                            "prevClose": prev_p,
                            "open": open_p,
                            "high": high_p,
                            "low": low_p,
                            "volume": vol_lots,
                            "tradeDate": today_str,
                            "_ts": time.time(),
                        }
                with CACHE_LOCK:
                    ALL_SECURITIES.update(sec_temp)
                    DAILY_QUOTE_CACHE.update(q_temp)
            except Exception as e:
                print(f"[警告] 上市每日收盤 OpenData 載入略過: {e}")

        def load_otc_daily_and_list():
            try:
                data = fetch_json("https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes", timeout=15)
                sec_temp = {}
                q_temp = {}
                for item in data:
                    code = str(item.get("SecuritiesCompanyCode", "")).strip()
                    name = str(item.get("CompanyName", "")).strip()
                    if not code or not name:
                        continue
                    is_etf = code.startswith("00")
                    sec_temp[code] = {
                        "code": code,
                        "name": name,
                        "market": "上櫃",
                        "category": "ETF" if is_etf else "STOCK",
                    }
                    close_p = safe_float(item.get("Close"))
                    change_p = safe_float(item.get("Change"))
                    prev_p = round(close_p - change_p, 2) if close_p > 0 else 0.0
                    open_p = safe_float(item.get("Open"), close_p)
                    high_p = safe_float(item.get("High"), close_p)
                    low_p = safe_float(item.get("Low"), close_p)
                    vol_lots = int(round(safe_float(item.get("TradingShares")) / 1000.0))
                    if close_p > 0:
                        q_temp[code] = {
                            "code": code,
                            "name": name,
                            "market": "上櫃",
                            "price": close_p,
                            "prevClose": prev_p,
                            "open": open_p,
                            "high": high_p,
                            "low": low_p,
                            "volume": vol_lots,
                            "tradeDate": today_str,
                            "_ts": time.time(),
                        }
                with CACHE_LOCK:
                    ALL_SECURITIES.update(sec_temp)
                    DAILY_QUOTE_CACHE.update(q_temp)
            except Exception as e:
                print(f"[警告] 上櫃每日收盤 OpenData 載入略過: {e}")

        INDUSTRY_CODE_MAP = {
            "01": "水泥工業", "02": "食品工業", "03": "塑膠工業", "04": "紡織纖維",
            "05": "電機機械", "06": "電器電纜", "08": "玻璃陶瓷", "09": "造紙工業",
            "10": "鋼鐵工業", "11": "橡膠工業", "12": "汽車工業", "14": "建材營造",
            "15": "航運業", "16": "觀光餐旅", "17": "金融保險", "18": "貿易百貨",
            "20": "其他業", "21": "化學工業", "22": "生技醫療", "23": "油電燃氣",
            "24": "半導體業", "25": "電腦及週邊設備", "26": "光電業", "27": "通信網路業",
            "28": "電子零組件", "29": "電子通路業", "30": "資訊服務業", "31": "其他電子業",
            "32": "文化創意業", "33": "農業科技業", "34": "電子商務", "35": "綠能環保",
            "36": "數位雲端", "37": "運動休閒", "38": "居家生活", "80": "管理股票"
        }

        def parse_company_rows(data, default_market="上市"):
            with CACHE_LOCK:
                for item in data:
                    code = str(item.get("公司代號") or item.get("SecuritiesCompanyCode") or "").strip()
                    if not code:
                        continue
                    raw_ind = str(item.get("產業別") or item.get("IndustryCode") or "").strip()
                    ind = INDUSTRY_CODE_MAP.get(raw_ind.zfill(2), raw_ind) or f"{default_market}企業"
                    biz = str(
                        item.get("主要經營業務")
                        or item.get("經營業務")
                        or item.get("營業項目")
                        or item.get("MainBusiness")
                        or ""
                    ).strip()
                    chairman = str(item.get("董事長") or item.get("Chairman") or "").strip()
                    if code not in FUNDAMENTAL_CACHE:
                        FUNDAMENTAL_CACHE[code] = {}
                    FUNDAMENTAL_CACHE[code]["industry"] = ind
                    FUNDAMENTAL_CACHE[code]["chairman"] = chairman
                    FUNDAMENTAL_CACHE[code]["business"] = biz if biz else "詳見公開資訊觀測站公司年報"
                    FUNDAMENTAL_CACHE[code]["companyDesc"] = (
                        f"產業：{ind}"
                        + (f"｜董事長：{chairman}" if chairman else "")
                        + (f"｜業務：{biz[:90]}" if biz else "")
                    )

        def load_tse_company_info():
            try:
                data = fetch_json("https://openapi.twse.com.tw/v1/opendata/t187ap03_L", timeout=12)
                parse_company_rows(data, "上市")
            except Exception as e:
                print(f"[警告] 上市基本資料載入略過: {e}")

        def load_otc_company_info():
            try:
                data = fetch_json("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O", timeout=12)
                parse_company_rows(data, "上櫃")
            except Exception as e:
                print(f"[警告] 上櫃基本資料載入略過: {e}")

        def load_tse_dividends():
            try:
                data = fetch_json("https://openapi.twse.com.tw/v1/opendata/t187ap45_L", timeout=12)
                div_map = {}
                for item in data:
                    code = str(item.get("公司代號", "")).strip()
                    if not code:
                        continue
                    try:
                        cash_div = float(item.get("股東配發-盈餘分配之現金股利(元/股)", 0) or 0)
                        cap_div = float(item.get("股東配發-法定盈餘公積、資本公積發放之現金(元/股)", 0) or 0)
                        total_cash = round(cash_div + cap_div, 2)
                        div_map[code] = div_map.get(code, 0.0) + total_cash
                    except Exception:
                        pass
                with CACHE_LOCK:
                    for code, total_div in div_map.items():
                        if code not in FUNDAMENTAL_CACHE:
                            FUNDAMENTAL_CACHE[code] = {}
                        FUNDAMENTAL_CACHE[code]["annualDiv"] = round(total_div, 2)
            except Exception as e:
                print(f"[警告] 上市股利資料載入略過: {e}")

        def load_otc_dividends():
            try:
                data = fetch_json("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap45_O", timeout=12)
                div_map = {}
                for item in data:
                    code = str(item.get("公司代號", "")).strip()
                    if not code:
                        continue
                    try:
                        cash_div = float(item.get("股東配發-盈餘分配之現金股利(元/股)", 0) or 0)
                        cap_div = float(item.get("股東配發-法定盈餘公積、資本公積發放之現金(元/股)", 0) or 0)
                        total_cash = round(cash_div + cap_div, 2)
                        div_map[code] = div_map.get(code, 0.0) + total_cash
                    except Exception:
                        pass
                with CACHE_LOCK:
                    for code, total_div in div_map.items():
                        if code not in FUNDAMENTAL_CACHE:
                            FUNDAMENTAL_CACHE[code] = {}
                        FUNDAMENTAL_CACHE[code]["annualDiv"] = round(total_div, 2)
            except Exception as e:
                print(f"[警告] 上櫃股利資料載入略過: {e}")

        with ThreadPoolExecutor(max_workers=6) as ex:
            ex.submit(load_tse_daily_and_list)
            ex.submit(load_otc_daily_and_list)
            ex.submit(load_tse_company_info)
            ex.submit(load_otc_company_info)
            ex.submit(load_tse_dividends)
            ex.submit(load_otc_dividends)

        print(f"[完成] 已載入全台 {len(ALL_SECURITIES)} 檔標的與 {len(FUNDAMENTAL_CACHE)} 檔真實基本面/股利開放資料！")
    finally:
        with LOAD_LOCK:
            IS_LOADING_SECURITIES = False


def background_cache_refresher():
    """背景定時同步執行緒：確保快取在過期前自動在背景更新，使用者查詢零等待"""
    load_all_tw_securities()
    while True:
        time.sleep(DAILY_TTL - 60)
        load_all_tw_securities()


def ensure_daily_quotes_fresh():
    """若盤後收盤總表快取過期或尚未載入，背景非阻塞触发同步"""
    now_ts = time.time()
    with CACHE_LOCK:
        sample = next(iter(DAILY_QUOTE_CACHE.values()), None)
        if sample and (now_ts - sample.get("_ts", 0) < DAILY_TTL):
            return
    if not IS_LOADING_SECURITIES:
        if len(DAILY_QUOTE_CACHE) == 0:
            load_all_tw_securities()
        else:
            threading.Thread(target=load_all_tw_securities, daemon=True).start()


def get_official_daily_quotes(codes):
    """取得官方 Open Data 每日收盤報價（合併基本面與真實股利欄位）"""
    if not codes:
        return {}
    ensure_daily_quotes_fresh()
    result = {}
    with CACHE_LOCK:
        for c in codes:
            c = c.strip()
            if not c:
                continue
            q = DAILY_QUOTE_CACHE.get(c)
            if q:
                fund_extra = FUNDAMENTAL_CACHE.get(c, {})
                merged = {
                    **q,
                    "industry": fund_extra.get("industry", ""),
                    "chairman": fund_extra.get("chairman", ""),
                    "business": fund_extra.get("business", ""),
                    "companyDesc": fund_extra.get("companyDesc", ""),
                    "annualDiv": fund_extra.get("annualDiv", None),
                }
                merged.pop("_ts", None)
                result[c] = merged
    return result


def get_real_kline(code):
    """抓取證交所與櫃買中心官方歷史日 K 線（60 分鐘全域共享快取）"""
    now_ts = time.time()
    with CACHE_LOCK:
        cached = KLINE_CACHE.get(code)
        if cached and (now_ts - cached["ts"] < KLINE_TTL):
            return cached["data"]
        sec = ALL_SECURITIES.get(code, {"market": "上市"})

    if code in ("TSE", "OTC", "TXF"):
        try:
            data = fetch_json("https://openapi.twse.com.tw/v1/exchangeReport/FMTQIK", timeout=8)
            def fetch_month_bars(ym):
        month_bars = []
        if "市" in market:
            url = f"https://www.twse.com.tw/exchangeReport/STOCK_DAY?response=json&date={ym}&stockNo={code}"
            try:
                data = fetch_json(url, timeout=5)
                for row in data.get("data", []):
                    try:
                        d_label = parse_roc_date(row[0])
                        vol_lots = int(round(float(row[1].replace(",", "")) / 1000.0))
                        o = float(row[3].replace(",", ""))
                        h = float(row[4].replace(",", ""))
                        l = float(row[5].replace(",", ""))
                        c = float(row[6].replace(",", ""))
                        month_bars.append({"date": d_label, "open": o, "high": h, "low": l, "close": c, "volume": vol_lots})
                    except Exception:
                        continue
            except Exception:
                pass
        else:
            y_roc = int(ym[:4]) - 1911
            m_str = ym[4:6]
            url = f"https://www.tpex.org.tw/web/stock/aftertrading/daily_trading_info/st43_result.php?l=zh-tw&d={y_roc}/{m_str}&stkno={code}"
            try:
                data = fetch_json(url, timeout=5)
                for row in data.get("aaData", []):
                    try:
                        d_label = parse_roc_date(row[0])
                        vol_lots = int(float(row[1].replace(",", "")))
                        o = float(row[3].replace(",", ""))
                        h = float(row[4].replace(",", ""))
                        l = float(row[5].replace(",", ""))
                        c = float(row[6].replace(",", ""))
                        month_bars.append({"date": d_label, "open": o, "high": h, "low": l, "close": c, "volume": vol_lots})
                    except Exception:
                        continue
            except Exception:
                pass
        return month_bars

    bars = []
    with ThreadPoolExecutor(max_workers=5) as ex:
        for res_bars in ex.map(fetch_month_bars, months):
            bars.extend(res_bars)
    else:
        for ym in months:
            y_roc = int(ym[:4]) - 1911
            m_str = ym[4:6]
            url = f"https://www.tpex.org.tw/web/stock/aftertrading/daily_trading_info/st43_result.php?l=zh-tw&d={y_roc}/{m_str}&stkno={code}"
            try:
                data = fetch_json(url, timeout=6)
                for row in data.get("aaData", []):
                    try:
                        d_label = parse_roc_date(row[0])
                        vol_lots = int(float(row[1].replace(",", "")))
                        o = float(row[3].replace(",", ""))
                        h = float(row[4].replace(",", ""))
                        l = float(row[5].replace(",", ""))
                        c = float(row[6].replace(",", ""))
                        bars.append({"date": d_label, "open": o, "high": h, "low": l, "close": c, "volume": vol_lots})
                    except Exception:
                        continue
            except Exception:
                pass

    seen_dates = set()
    unique_bars = []
    for b in bars:
        if b["date"] not in seen_dates:
            seen_dates.add(b["date"])
            unique_bars.append(b)
    recent_bars = unique_bars[-95:]
    if recent_bars:
        with CACHE_LOCK:
            KLINE_CACHE[code] = {"ts": now_ts, "data": recent_bars}
    return recent_bars


def get_real_valuation(code):
    """抓取證交所與櫃買中心官方本益比(PE)、股價淨值比(PB)、殖利率"""
    now_ts = time.time()
    with CACHE_LOCK:
        cached = VALUATION_CACHE.get(code)
        if cached and (now_ts - cached["ts"] < KLINE_TTL):
            return cached["data"]
        sec = ALL_SECURITIES.get(code, {"market": "上市"})

    val_info = {}
    try:
        if "市" in sec.get("market", "上市"):
            url = f"https://www.twse.com.tw/exchangeReport/BWIBBU?response=json&stockNo={code}"
            data = fetch_json(url, timeout=5)
            rows = data.get("data", [])
            if rows:
                last = rows[-1]
                val_info["yield"] = float(last[1]) if last[1] != "-" else 0
                val_info["pe"] = float(last[3]) if last[3] != "-" else "-"
                val_info["pb"] = float(last[4]) if last[4] != "-" else "-"
        else:
            url = f"https://www.tpex.org.tw/web/stock/aftertrading/peratio_analysis/pera_result.php?l=zh-tw&stkno={code}"
            data = fetch_json(url, timeout=5)
            rows = data.get("aaData", [])
            if rows:
                last = rows[-1]
                val_info["pe"] = float(last[1]) if last[1] != "-" else "-"
                val_info["yield"] = float(last[4]) if last[4] != "-" else 0
                val_info["pb"] = float(last[5]) if last[5] != "-" else "-"
    except Exception:
        pass

    if val_info:
        with CACHE_LOCK:
            VALUATION_CACHE[code] = {"ts": now_ts, "data": val_info}
    return val_info


class TWStockHandler(SimpleHTTPRequestHandler):
    def log_message(self, format, *args):
        # 保留精簡存取紀錄，過濾頻繁健康檢查雜訊
        if args and "/health" in str(args[0]):
            return
        super().log_message(format, *args)

    def end_headers(self):
        if self.path in ("/", "/index.html", "/index_5.html") or self.path.startswith("/?"):
            self.send_header("Cache-Control", "no-cache, no-store, must-revalidate")
            self.send_header("Pragma", "no-cache")
            self.send_header("Expires", "0")
        super().end_headers()

    def send_json(self, payload, status=200):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.send_header("Cache-Control", "no-cache, no-store, must-revalidate")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        try:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query)

            # 自動對應 index.html 或 index_5.html，確保根目錄直接開啟主畫面
            if path == "/" or path == "/index.html":
                base_dir = os.path.dirname(os.path.abspath(__file__))
                if not os.path.exists(os.path.join(base_dir, "index.html")) and os.path.exists(os.path.join(base_dir, "index_5.html")):
                    self.path = "/index_5.html"
                super().do_GET()
            elif path == "/manifest.json":
                self.handle_pwa_manifest()
            elif path == "/icon.svg":
                self.handle_pwa_icon()
            elif path == "/sw.js":
                self.handle_sw_kill()
            elif path == "/health":
                self.send_json({
                    "status": "healthy",
                    "ready": len(ALL_SECURITIES) > 0,
                    "loading": IS_LOADING_SECURITIES,
                    "securitiesLoaded": len(ALL_SECURITIES),
                })
            elif path == "/api/config":
                self.send_json({
                    "supabaseUrl": os.environ.get("SUPABASE_URL", ""),
                    "supabaseAnonKey": os.environ.get("SUPABASE_ANON_KEY", ""),
                })
            elif path == "/api/market":
                self.handle_market()
            elif path == "/api/search":
                kw = qs.get("q", [""])[0].strip().lower()
                self.handle_search(kw)
            elif path == "/api/quote":
                code = qs.get("code", [""])[0].strip().upper()
                self.handle_quote(code)
            elif path == "/api/quotes":
                codes_raw = qs.get("codes", [""])[0]
                codes = [c.strip().upper() for c in codes_raw.split(",") if c.strip()]
                self.handle_quotes(codes)
            elif path == "/api/history":
                code = qs.get("code", [""])[0].strip().upper()
                try:
                    days = min(120, max(1, int(qs.get("days", ["30"])[0] or 30)))
                except ValueError:
                    days = 30
                self.handle_history(code, days)
            elif path == "/api/detail":
                code = qs.get("code", [""])[0].strip().upper()
                self.handle_detail(code)
            elif path == "/api/top5_scan":
                codes_raw = qs.get("codes", [""])[0]
                codes = [c.strip().upper() for c in codes_raw.split(",") if c.strip()]
                self.handle_top5_scan(codes)
            else:
                super().do_GET()
        except Exception as e:
            print(f"[錯誤] API 請求處理異常 ({self.path}): {e}")
            self.send_json({"status": "error", "message": "伺服器暫時無法處理請求"}, 500)

    def handle_sw_kill(self):
        js = b"""
self.addEventListener('install', () => self.skipWaiting());
self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys().then((names) => Promise.all(names.map((n) => caches.delete(n))))
      .then(() => self.registration.unregister())
      .then(() => self.clients.matchAll())
      .then((clients) => clients.forEach((c) => c.navigate(c.url)))
  );
});
"""
        self.send_response(200)
        self.send_header("Content-Type", "application/javascript; charset=utf-8")
        self.send_header("Cache-Control", "no-cache, no-store, must-revalidate")
        self.send_header("Content-Length", str(len(js)))
        self.end_headers()
        self.wfile.write(js)

    def handle_pwa_manifest(self):
        manifest = {
            "name": "台股智投 Pro | TWStock Open Data Terminal",
            "short_name": "台股智投Pro",
            "description": "官方 Open Data 台股盤後分析、量化指標篩選與持股損益試算終端",
            "start_url": "/",
            "display": "standalone",
            "background_color": "#0b0e14",
            "theme_color": "#131722",
            "orientation": "portrait-primary",
            "icons": [
                {
                    "src": "/icon.svg",
                    "sizes": "any",
                    "type": "image/svg+xml",
                    "purpose": "any maskable"
                }
            ]
        }
        body = json.dumps(manifest, ensure_ascii=False).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/manifest+json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def handle_pwa_icon(self):
        svg = '''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512">
  <defs>
    <linearGradient id="g" x1="0" y1="0" x2="1" y2="1">
      <stop offset="0%" stop-color="#ef4444"/>
      <stop offset="100%" stop-color="#f59e0b"/>
    </linearGradient>
  </defs>
  <rect width="512" height="512" rx="112" fill="url(#g)"/>
  <text x="50%" y="54%" dominant-baseline="middle" text-anchor="middle" fill="#ffffff" font-family="sans-serif" font-weight="bold" font-size="260">台</text>
</svg>'''.encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "image/svg+xml")
        self.send_header("Content-Length", str(len(svg)))
        self.end_headers()
        self.wfile.write(svg)

    def handle_market(self):
        """完全使用 TWSE / TPEx / TAIFEX 官方盤後 OpenAPI"""
        now_ts = time.time()
        with CACHE_LOCK:
            if MARKET_CACHE["data"] and (now_ts - MARKET_CACHE["ts"] < MARKET_TTL):
                self.send_json(MARKET_CACHE["data"])
                return

        tse_obj = {"price": 0, "prevClose": 0, "diff": 0, "pct": 0}
        otc_obj = {"price": 0, "prevClose": 0, "diff": 0, "pct": 0}
        txf_obj = {"price": 0, "prevClose": 0, "diff": 0, "pct": 0, "session": "期交所"}
        trade_date = datetime.now().strftime("%m/%d")
        raw_date = ""

        def fetch_tse():
            nonlocal tse_obj, trade_date, raw_date
            try:
                data = fetch_json("https://openapi.twse.com.tw/v1/exchangeReport/MI_INDEX", timeout=6)
                for row in data:
                    if str(row.get("指數", "")).strip() == "發行量加權股價指數":
                        close_p = safe_float(row.get("收盤指數"))
                        sign = -1 if "-" in str(row.get("漲跌", "")) else 1
                        diff = sign * safe_float(row.get("漲跌點數"))
                        prev_p = round(close_p - diff, 2)
                        if close_p > 0:
                            tse_obj = {**calc_diff_pct(close_p, prev_p), "open": close_p, "high": close_p, "low": close_p}
                        rd = str(row.get("日期", "")).strip()
                        if len(rd) >= 7:
                            raw_date = rd
                            trade_date = f"{rd[-4:-2]}/{rd[-2:]}"
                        break
            except Exception:
                pass

        def fetch_otc():
            nonlocal otc_obj
            try:
                data = fetch_json("https://www.tpex.org.tw/openapi/v1/tpex_index", timeout=6)
                if isinstance(data, list) and len(data) > 0:
                    last = data[-1]
                    close_p = safe_float(last.get("Close") or last.get("Index") or last.get("收盤指數") or last.get("指數"))
                    diff = safe_float(last.get("Change") or last.get("漲跌") or last.get("漲跌點數"))
                    prev_p = round(close_p - diff, 2)
                    if close_p > 0:
                        otc_obj = {**calc_diff_pct(close_p, prev_p), "open": close_p, "high": close_p, "low": close_p}
            except Exception:
                pass
            if otc_obj["price"] == 0:
                try:
                    data2 = fetch_json("https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_index", timeout=6)
                    if isinstance(data2, list) and len(data2) > 0:
                        last = data2[-1]
                        close_p = safe_float(last.get("Close") or last.get("Index") or last.get("收盤指數"))
                        diff = safe_float(last.get("Change") or last.get("漲跌"))
                        prev_p = round(close_p - diff, 2)
                        if close_p > 0:
                            otc_obj = {**calc_diff_pct(close_p, prev_p), "open": close_p, "high": close_p, "low": close_p}
                except Exception:
                    pass

        def fetch_txf():
            nonlocal txf_obj
            try:
                data = fetch_json("https://openapi.taifex.com.tw/v1/DailyMarketReportFut", timeout=6)
                tx_night_list, tx_day_list = [], []
                for row in data:
                    contract = str(row.get("Contract", "")).strip()
                    contract_month = str(row.get("ContractMonth(Week)") or row.get("ContractMonth") or "").strip()
                    session = str(row.get("TradingSession", "")).strip()
                    if contract == "TX" and "/" not in contract_month:
                        close_p = safe_float(row.get("Last") or row.get("SettlementPrice"))
                        if close_p <= 0:
                            continue
                        vol = safe_float(row.get("Volume"))
                        diff = safe_float(row.get("Change"))
                        prev_p = round(close_p - diff, 2)
                        open_p = safe_float(row.get("Open"), close_p)
                        high_p = safe_float(row.get("High"), close_p)
                        low_p = safe_float(row.get("Low"), close_p)
                        r_date = str(row.get("Date", "")).strip()
                        clean_date = r_date.replace("/", "").replace("-", "")
                        short_date = f"{clean_date[4:6]}/{clean_date[6:8]}" if len(clean_date) == 8 else ""
                        session_text = "夜盤" if session == "盤後" else "日盤"
                        item_obj = {
                            "vol": vol,
                            "month": contract_month,
                            "data": {
                                **calc_diff_pct(close_p, prev_p),
                                "open": open_p, "high": high_p, "low": low_p,
                                "session": f"{short_date}{session_text}" if short_date else f"{session_text}收盤",
                            }
                        }
                        if session == "盤後":
                            tx_night_list.append(item_obj)
                        elif session == "一般":
                            tx_day_list.append(item_obj)
                if tx_night_list:
                    tx_night_list.sort(key=lambda x: x["vol"], reverse=True)
                    txf_obj = tx_night_list[0]["data"]
                elif tx_day_list:
                    tx_day_list.sort(key=lambda x: x["vol"], reverse=True)
                    txf_obj = tx_day_list[0]["data"]
            except Exception:
                pass

        with ThreadPoolExecutor(max_workers=3) as ex:
            ex.submit(fetch_tse)
            ex.submit(fetch_otc)
            ex.submit(fetch_txf)

        # 2. 櫃買指數盤後 OpenAPI（相容多種欄位命名與歷史備援）
        try:
            data = fetch_json("https://www.tpex.org.tw/openapi/v1/tpex_index", timeout=10)
            if isinstance(data, list) and len(data) > 0:
                last = data[-1]
                close_p = safe_float(
                    last.get("Close") or last.get("Index") or last.get("收盤指數") or last.get("指數")
                )
                diff = safe_float(last.get("Change") or last.get("漲跌") or last.get("漲跌點數"))
                prev_p = round(close_p - diff, 2)
                if close_p > 0:
                    otc_obj = {**calc_diff_pct(close_p, prev_p), "open": close_p, "high": close_p, "low": close_p}
        except Exception:
            pass

        # 若櫃買開放端點暫無資料，改從櫃買每日市場成交資訊備援讀取
        if otc_obj["price"] == 0:
            try:
                data2 = fetch_json("https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_index", timeout=10)
                if isinstance(data2, list) and len(data2) > 0:
                    last = data2[-1]
                    close_p = safe_float(last.get("Close") or last.get("Index") or last.get("收盤指數"))
                    diff = safe_float(last.get("Change") or last.get("漲跌"))
                    prev_p = round(close_p - diff, 2)
                    if close_p > 0:
                        otc_obj = {**calc_diff_pct(close_p, prev_p), "open": close_p, "high": close_p, "low": close_p}
            except Exception:
                pass

        # 3. 期交所「台指近全」（以最大成交量鎖定主力近月 TX 合約，優先取盤後夜盤收盤價）
        try:
            data = fetch_json("https://openapi.taifex.com.tw/v1/DailyMarketReportFut", timeout=10)
            tx_night_list = []
            tx_day_list = []
            for row in data:
                contract = str(row.get("Contract", "")).strip()
                contract_month = str(
                    row.get("ContractMonth(Week)") or row.get("ContractMonth") or ""
                ).strip()
                session = str(row.get("TradingSession", "")).strip()
                # 排除跨月價差單（含 "/"）
                if contract == "TX" and "/" not in contract_month:
                    close_p = safe_float(row.get("Last") or row.get("SettlementPrice"))
                    if close_p <= 0:
                        continue
                    vol = safe_float(row.get("Volume"))
                    diff = safe_float(row.get("Change"))
                    prev_p = round(close_p - diff, 2)
                    open_p = safe_float(row.get("Open"), close_p)
                    high_p = safe_float(row.get("High"), close_p)
                    low_p = safe_float(row.get("Low"), close_p)
                    raw_date = str(row.get("Date", "")).strip()
                    # 相容 YYYYMMDD 或 YYYY/MM/DD 格式
                    clean_date = raw_date.replace("/", "").replace("-", "")
                    short_date = f"{clean_date[4:6]}/{clean_date[6:8]}" if len(clean_date) == 8 else ""
                    session_text = "夜盤" if session == "盤後" else "日盤"
                    item_obj = {
                        "vol": vol,
                        "month": contract_month,
                        "data": {
                            **calc_diff_pct(close_p, prev_p),
                            "open": open_p,
                            "high": high_p,
                            "low": low_p,
                            "session": f"{short_date}{session_text}" if short_date else f"{session_text}收盤",
                        }
                    }
                    if session == "盤後":
                        tx_night_list.append(item_obj)
                    elif session == "一般":
                        tx_day_list.append(item_obj)

            # 依成交量由大到小排序，第一筆即為成交量最大之近月主力合約（絕不會抓到冷門遠月）
            if tx_night_list:
                tx_night_list.sort(key=lambda x: x["vol"], reverse=True)
                txf_obj = tx_night_list[0]["data"]
            elif tx_day_list:
                tx_day_list.sort(key=lambda x: x["vol"], reverse=True)
                txf_obj = tx_day_list[0]["data"]
        except Exception:
            pass

        if txf_obj["price"] == 0 and tse_obj["price"] > 0:
            txf_obj = {**tse_obj, "session": "現貨參考"}

        res_payload = {
            "status": "ok",
            "tradeDate": trade_date,
            "rawDate": raw_date,
            "tse": tse_obj,
            "otc": otc_obj,
            "txf": txf_obj,
        }
        with CACHE_LOCK:
            MARKET_CACHE["ts"] = now_ts
            MARKET_CACHE["data"] = res_payload
        self.send_json(res_payload)

    def handle_search(self, kw):
        if not kw:
            self.send_json({"status": "ok", "results": []})
            return
        exact = []
        partial = []
        with CACHE_LOCK:
            items_snapshot = list(ALL_SECURITIES.items())
        for code, info in items_snapshot:
            c_low = code.lower()
            n_low = info["name"].lower()
            if c_low == kw or n_low == kw:
                exact.append(info)
            elif c_low.startswith(kw) or kw in n_low or kw in c_low:
                partial.append(info)
            if len(exact) + len(partial) >= 25:
                break
        self.send_json({"status": "ok", "results": (exact + partial)[:20]})

    def handle_quote(self, code):
        if not code:
            self.send_json({"status": "error", "message": "missing code"}, 400)
            return
        quotes = get_official_daily_quotes([code])
        if code in quotes:
            payload = {"status": "ok"}
            payload.update(quotes[code])
            self.send_json(payload)
        else:
            self.send_json({"status": "not_found", "code": code})

    def handle_quotes(self, codes):
        quotes = get_official_daily_quotes(codes[:40])
        self.send_json({"status": "ok", "quotes": quotes})

    def handle_history(self, code, days=30):
        if not code:
            self.send_json({"status": "error"}, 400)
            return
        kline = get_real_kline(code)
        tech = calc_technical_indicators(kline)
        self.send_json({"status": "ok", "code": code, "bars": kline[-days:], "technical": tech})

    def handle_detail(self, code):
        if not code:
            self.send_json({"status": "error"}, 400)
            return
        with ThreadPoolExecutor(max_workers=2) as ex:
            f_kline = ex.submit(get_real_kline, code)
            f_val = ex.submit(get_real_valuation, code)
            kline = f_kline.result()
            val = f_val.result()
        tech = calc_technical_indicators(kline)
        with CACHE_LOCK:
            fund = dict(FUNDAMENTAL_CACHE.get(code, {}))
        recent5 = kline[-5:] if len(kline) >= 2 else []
        recent_trail = {
            "labels": [b["date"] for b in recent5],
            "prices": [b["close"] for b in recent5],
        }
        self.send_json({
            "status": "ok",
            "code": code,
            "kline": kline,
            "technical": tech,
            "valuation": val,
            "fundamental": fund,
            "recentTrail": recent_trail,
        })

    def handle_top5_scan(self, codes):
        """使用全域快取 + 多執行緒抓取上市櫃近30~65日高低點、KD/RSI 指標與官方股利估值"""
        target_codes = sorted(codes[:20])
        cache_key = ",".join(target_codes)
        now_ts = time.time()

        with CACHE_LOCK:
            if TOP5_CACHE["data"] and TOP5_CACHE["key"] == cache_key and (now_ts - TOP5_CACHE["ts"] < TOP5_TTL):
                self.send_json({"status": "ok", "details": TOP5_CACHE["data"]})
                return

        def fetch_one(c):
            kline = get_real_kline(c)
            val = get_real_valuation(c)
            tech = calc_technical_indicators(kline)
            with CACHE_LOCK:
                fund = dict(FUNDAMENTAL_CACHE.get(c, {}))
            item = {}
            if kline and len(kline) >= 5:
                recent30 = kline[-30:]
                item["min30"] = min(b["low"] for b in recent30)
                item["max30"] = max(b["high"] for b in recent30)
            item.update(tech)
            if val:
                item.update(val)
            if fund:
                item.update(fund)
            return c, item

        details = {}
        with ThreadPoolExecutor(max_workers=6) as executor:
            futures = [executor.submit(fetch_one, c) for c in target_codes]
            for fut in futures:
                try:
                    c, item = fut.result()
                    if item:
                        details[c] = item
                except Exception:
                    pass

        if details:
            with CACHE_LOCK:
                TOP5_CACHE["ts"] = now_ts
                TOP5_CACHE["key"] = cache_key
                TOP5_CACHE["data"] = details

        self.send_json({"status": "ok", "details": details})


if __name__ == "__main__":
    threading.Thread(target=background_cache_refresher, daemon=True).start()
    server = ThreadingHTTPServer((HOST, PORT), TWStockHandler)
    print(f"=======================================================")
    print(f"  台股智投 Pro 雲端合規公開版伺服器已啟動 (0.0.0.0:{PORT})")
    print(f"=======================================================")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n伺服器已關閉。")