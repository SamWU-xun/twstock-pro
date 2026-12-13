import os
import json
import time
import threading
import urllib.request
import urllib.parse
import ssl
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("PORT", 8080))
HOST = "0.0.0.0"

ctx = ssl.create_default_context()
ctx.check_hostname = False
ctx.verify_mode = ssl.CERT_NONE

CACHE_LOCK = threading.RLock()
ALL_SECURITIES = {}      # code -> { code, name, market, category }
FUNDAMENTAL_CACHE = {}   # code -> { industry, chairman, business, annualDiv, companyDesc }
MARKET_CACHE = {"ts": 0, "data": None}
QUOTE_CACHE = {}         # code -> { ts, data }
KLINE_CACHE = {}         # code -> { ts, data }
VALUATION_CACHE = {}     # code -> { ts, data }
INTRADAY_CACHE = {}      # code -> { ts, data }
TOP5_CACHE = {"ts": 0, "key": "", "data": None}

QUOTE_TTL = 4            # 即時報價 4 秒全域共享快取
MARKET_TTL = 4           # 大盤與期指 4 秒共享快取
INTRADAY_TTL = 45        # Yahoo 盤中分鐘線 45 秒共享快取
KLINE_TTL = 900          # 日 K 線 15 分鐘快取
TOP5_TTL = 300           # Top 5 掃描結果 5 分鐘快取


def fetch_json(url, timeout=6):
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
            "Accept": "application/json, text/plain, */*",
            "Cache-Control": "no-cache",
            "Pragma": "no-cache",
        },
    )
    with urllib.request.urlopen(req, context=ctx, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8", errors="ignore")
        return json.loads(raw)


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
    """根據真實歷史日 K 線計算 9 日 KD 值與 14 日 RSI 指標"""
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
    """啟動時平行載入全台上市櫃名錄、真實公司簡介與歷年股利資料"""
    print("[初始化] 正在平行同步全台上市櫃名錄、基本資料與股利資料庫...")

    def load_tse_list():
        try:
            data = fetch_json("https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_AVG_ALL", timeout=10)
            temp = {}
            for item in data:
                code = str(item.get("Code", "")).strip()
                name = str(item.get("Name", "")).strip()
                if code and name:
                    is_etf = code.startswith("00")
                    temp[code] = {
                        "code": code,
                        "name": name,
                        "market": "上市",
                        "category": "ETF" if is_etf else "STOCK",
                    }
            with CACHE_LOCK:
                ALL_SECURITIES.update(temp)
        except Exception as e:
            print(f"[警告] 上市名錄載入略過: {e}")

    def load_otc_list():
        try:
            data = fetch_json("https://www.tpex.org.tw/openapi/v1/tpex_mainboard_quotes", timeout=10)
            temp = {}
            for item in data:
                code = str(item.get("SecuritiesCompanyCode", "")).strip()
                name = str(item.get("CompanyName", "")).strip()
                if code and name:
                    is_etf = code.startswith("00")
                    temp[code] = {
                        "code": code,
                        "name": name,
                        "market": "上櫃",
                        "category": "ETF" if is_etf else "STOCK",
                    }
            with CACHE_LOCK:
                ALL_SECURITIES.update(temp)
        except Exception as e:
            print(f"[警告] 上櫃名錄載入略過: {e}")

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
            data = fetch_json("https://openapi.twse.com.tw/v1/opendata/t187ap03_L", timeout=10)
            parse_company_rows(data, "上市")
        except Exception as e:
            print(f"[警告] 上市基本資料載入略過: {e}")

    def load_otc_company_info():
        try:
            data = fetch_json("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O", timeout=10)
            parse_company_rows(data, "上櫃")
        except Exception as e:
            print(f"[警告] 上櫃基本資料載入略過: {e}")

    def load_tse_dividends():
        try:
            data = fetch_json("https://openapi.twse.com.tw/v1/opendata/t187ap45_L", timeout=10)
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
            data = fetch_json("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap45_O", timeout=10)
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
        ex.submit(load_tse_list)
        ex.submit(load_otc_list)
        ex.submit(load_tse_company_info)
        ex.submit(load_otc_company_info)
        ex.submit(load_tse_dividends)
        ex.submit(load_otc_dividends)

    print(f"[完成] 已載入全台 {len(ALL_SECURITIES)} 檔標的與 {len(FUNDAMENTAL_CACHE)} 檔真實基本面/股利資料！")


def resolve_yahoo_symbols(code):
    if code == "TSE":
        return ["^TWII"]
    if code == "OTC":
        return ["^TWOII"]
    if code == "TXF":
        return ["^TWII"]
    with CACHE_LOCK:
        sec = ALL_SECURITIES.get(code, {"market": "上市"})
    return [f"{code}.TWO", f"{code}.TW"] if "櫃" in sec.get("market", "") else [f"{code}.TW", f"{code}.TWO"]


def get_real_intraday_yahoo(code):
    """向 Yahoo Finance 抓取真實盤中分鐘線走勢（含全域 45 秒共享快取）"""
    now_ts = time.time()
    with CACHE_LOCK:
        cached = INTRADAY_CACHE.get(code)
        if cached and (now_ts - cached["ts"] < INTRADAY_TTL):
            return cached["data"]

    symbols = resolve_yahoo_symbols(code)
    tw_tz = timezone(timedelta(hours=8))

    for symbol in symbols:
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(symbol)}?range=1d&interval=2m&includePrePost=false&_={int(now_ts)}"
        try:
            data = fetch_json(url, timeout=6)
            res_list = data.get("chart", {}).get("result", [])
            if not res_list:
                continue
            res = res_list[0]
            timestamps = res.get("timestamp", [])
            quote = res.get("indicators", {}).get("quote", [{}])[0]
            closes = quote.get("close", [])
            if not timestamps or not closes:
                continue

            labels = []
            prices = []
            trade_day = ""
            for ts, c in zip(timestamps, closes):
                if c is None:
                    continue
                dt = datetime.fromtimestamp(ts, tz=tw_tz)
                trade_day = dt.strftime("%m/%d")
                labels.append(dt.strftime("%H:%M"))
                prices.append(round(float(c), 2))

            if len(prices) >= 2:
                payload = {"labels": labels, "prices": prices, "tradeDay": trade_day, "source": f"Yahoo ({symbol})"}
                with CACHE_LOCK:
                    INTRADAY_CACHE[code] = {"ts": now_ts, "data": payload}
                return payload
        except Exception:
            continue

    return {"labels": [], "prices": [], "tradeDay": "", "source": ""}


def get_mis_quotes(codes):
    """批次向證交所 MIS 查詢即時報價與五檔（具備 4 秒全域共享快取）"""
    if not codes:
        return {}

    now_ts = time.time()
    result = {}
    need_fetch = []

    with CACHE_LOCK:
        for c in codes:
            c = c.strip()
            if not c:
                continue
            cached = QUOTE_CACHE.get(c)
            if cached and (now_ts - cached["ts"] < QUOTE_TTL):
                result[c] = cached["data"]
            else:
                need_fetch.append(c)

    if not need_fetch:
        return result

    ex_ch_list = []
    with CACHE_LOCK:
        for c in need_fetch:
            info = ALL_SECURITIES.get(c)
            if info and "櫃" in info["market"]:
                ex_ch_list.append(f"otc_{c}.tw")
            elif info and "市" in info["market"]:
                ex_ch_list.append(f"tse_{c}.tw")
            else:
                ex_ch_list.append(f"tse_{c}.tw")
                ex_ch_list.append(f"otc_{c}.tw")

    chunk_size = 25
    for i in range(0, len(ex_ch_list), chunk_size):
        chunk = "|".join(ex_ch_list[i : i + chunk_size])
        url = f"https://mis.twse.com.tw/stock/api/getStockInfo.jsp?ex_ch={urllib.parse.quote(chunk)}&json=1&delay=0&_={int(now_ts * 1000)}"
        try:
            data = fetch_json(url, timeout=6)
            for msg in data.get("msgArray", []):
                code = str(msg.get("c", "")).strip()
                name = str(msg.get("n", "")).strip()
                if not code or not name:
                    continue

                def to_f(val):
                    try:
                        v = float(val)
                        return v if v > 0 else None
                    except Exception:
                        return None

                prev_close = to_f(msg.get("y"))
                z_price = to_f(msg.get("z"))
                b_list = [x for x in str(msg.get("b", "")).split("_") if x and x != "-"]
                a_list = [x for x in str(msg.get("a", "")).split("_") if x and x != "-"]
                f_list = [x for x in str(msg.get("f", "")).split("_") if x and x != "-"]
                g_list = [x for x in str(msg.get("g", "")).split("_") if x and x != "-"]

                price = z_price
                if price is None and b_list:
                    price = to_f(b_list[0])
                if price is None:
                    price = prev_close

                raw_d = str(msg.get("d", "")).strip()
                trade_date = f"{raw_d[4:6]}/{raw_d[6:8]}" if len(raw_d) == 8 else ""
                ex_type = "上櫃" if str(msg.get("ex", "")) == "otc" else "上市"

                with CACHE_LOCK:
                    if code not in ALL_SECURITIES:
                        ALL_SECURITIES[code] = {
                            "code": code,
                            "name": name,
                            "market": ex_type,
                            "category": "ETF" if code.startswith("00") else "STOCK",
                        }
                    fund_extra = FUNDAMENTAL_CACHE.get(code, {})
                    quote_obj = {
                        "code": code,
                        "name": name,
                        "market": ex_type,
                        "price": price,
                        "prevClose": prev_close or price,
                        "open": to_f(msg.get("o")) or price,
                        "high": to_f(msg.get("h")) or price,
                        "low": to_f(msg.get("l")) or price,
                        "volume": int(float(msg.get("v", 0) or 0)),
                        "bidPrices": b_list[:5],
                        "bidVols": g_list[:5],
                        "askPrices": a_list[:5],
                        "askVols": f_list[:5],
                        "rawDate": raw_d,
                        "tradeDate": trade_date,
                        "industry": fund_extra.get("industry", ""),
                        "chairman": fund_extra.get("chairman", ""),
                        "business": fund_extra.get("business", ""),
                        "companyDesc": fund_extra.get("companyDesc", ""),
                        "annualDiv": fund_extra.get("annualDiv", None),
                    }
                    QUOTE_CACHE[code] = {"ts": now_ts, "data": quote_obj}
                    result[code] = quote_obj
        except Exception as e:
            print(f"[警告] MIS 報價查詢異常: {e}")
    return result


def get_real_kline(code):
    """抓取真實歷史日 K 線（15 分鐘全域共享快取）"""
    now_ts = time.time()
    with CACHE_LOCK:
        cached = KLINE_CACHE.get(code)
        if cached and (now_ts - cached["ts"] < KLINE_TTL):
            return cached["data"]
        sec = ALL_SECURITIES.get(code, {"market": "上市"})

    if code in ("TSE", "OTC", "TXF"):
        symbol = "^TWOII" if code == "OTC" else "^TWII"
        url = f"https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(symbol)}?range=6mo&interval=1d"
        try:
            data = fetch_json(url, timeout=6)
            res = data["chart"]["result"][0]
            ts_list = res.get("timestamp", [])
            q = res["indicators"]["quote"][0]
            tw_tz = timezone(timedelta(hours=8))
            bars = []
            for ts, o, h, l, c, v in zip(ts_list, q["open"], q["high"], q["low"], q["close"], q["volume"]):
                if c is None:
                    continue
                d_str = datetime.fromtimestamp(ts, tz=tw_tz).strftime("%m/%d")
                bars.append({
                    "date": d_str,
                    "open": round(float(o or c), 2),
                    "high": round(float(h or c), 2),
                    "low": round(float(l or c), 2),
                    "close": round(float(c), 2),
                    "volume": int((v or 0) / 1000),
                })
            recent = bars[-95:]
            if recent:
                with CACHE_LOCK:
                    KLINE_CACHE[code] = {"ts": now_ts, "data": recent}
                return recent
        except Exception:
            return []

    market = sec.get("market", "上市")
    today = datetime.now()
    months = []
    for delta_m in [4, 3, 2, 1, 0]:
        dt = today.replace(day=15) - timedelta(days=delta_m * 30)
        ym = dt.strftime("%Y%m01")
        if ym not in months:
            months.append(ym)

    bars = []
    if "市" in market:
        for ym in months:
            url = f"https://www.twse.com.tw/exchangeReport/STOCK_DAY?response=json&date={ym}&stockNo={code}"
            try:
                data = fetch_json(url, timeout=6)
                for row in data.get("data", []):
                    try:
                        d_label = parse_roc_date(row[0])
                        vol_lots = int(round(float(row[1].replace(",", "")) / 1000.0))
                        o = float(row[3].replace(",", ""))
                        h = float(row[4].replace(",", ""))
                        l = float(row[5].replace(",", ""))
                        c = float(row[6].replace(",", ""))
                        bars.append({"date": d_label, "open": o, "high": h, "low": l, "close": c, "volume": vol_lots})
                    except Exception:
                        continue
            except Exception:
                pass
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
    """抓取真實本益比(PE)、股價淨值比(PB)、殖利率"""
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
    def end_headers(self):
        if self.path in ("/", "/index.html") or self.path.startswith("/?"):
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
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path
        qs = urllib.parse.parse_qs(parsed.query)

        if path == "/manifest.json":
            self.handle_pwa_manifest()
        elif path == "/icon.svg":
            self.handle_pwa_icon()
        elif path == "/sw.js":
            self.handle_sw_kill()
        elif path == "/health":
            self.send_json({"status": "healthy", "securitiesLoaded": len(ALL_SECURITIES)})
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
        elif path == "/api/intraday":
            code = qs.get("code", [""])[0].strip().upper()
            self.handle_intraday(code)
        elif path == "/api/history":
            code = qs.get("code", [""])[0].strip().upper()
            days = int(qs.get("days", ["30"])[0] or 30)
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
            "name": "台股智投 Pro | TWStock AI Terminal",
            "short_name": "台股智投Pro",
            "description": "即時台股看盤、AI極佳買點雷達與持股損益攤平精算終端",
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
        now_ts = time.time()
        with CACHE_LOCK:
            if MARKET_CACHE["data"] and (now_ts - MARKET_CACHE["ts"] < MARKET_TTL):
                self.send_json(MARKET_CACHE["data"])
                return

        url = f"https://mis.twse.com.tw/stock/api/getStockInfo.jsp?ex_ch=tse_t00.tw|otc_o00.tw&json=1&delay=0&_={int(now_ts * 1000)}"
        tse_obj = {"price": 0, "prevClose": 0, "diff": 0, "pct": 0}
        otc_obj = {"price": 0, "prevClose": 0, "diff": 0, "pct": 0}
        txf_obj = {"price": 0, "prevClose": 0, "diff": 0, "pct": 0, "session": "期交所"}
        trade_date = "--/--"
        raw_date = ""

        try:
            data = fetch_json(url, timeout=5)
            for msg in data.get("msgArray", []):
                c = msg.get("c")
                y = float(msg.get("y") or 0)
                z = float(msg.get("z") or y)
                o = float(msg.get("o") or y)
                h = float(msg.get("h") or max(o, z))
                l = float(msg.get("l") or min(o, z))
                rd = str(msg.get("d", ""))
                if len(rd) == 8:
                    raw_date = rd
                    trade_date = f"{rd[4:6]}/{rd[6:8]}"
                if c == "t00" and z > 0:
                    tse_obj = {**calc_diff_pct(z, y), "open": o, "high": h, "low": l}
                elif c == "o00" and z > 0:
                    otc_obj = {**calc_diff_pct(z, y), "open": o, "high": h, "low": l}
        except Exception:
            pass

        for market_type in ["1", "0"]:
            try:
                taifex_url = "https://mis.taifex.com.tw/futures/api/getQuoteList"
                payload = json.dumps({
                    "MarketType": market_type,
                    "SymbolType": "F",
                    "KindID": "1",
                    "CID": "TXF",
                    "ExpireMonth": "",
                    "RowSize": "全部",
                    "PageNo": "",
                    "SortColumn": "",
                    "AscDesc": "A",
                }).encode("utf-8")
                req = urllib.request.Request(
                    taifex_url,
                    data=payload,
                    headers={
                        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
                        "Content-Type": "application/json;charset=UTF-8",
                        "Referer": "https://mis.taifex.com.tw/futures/RegularSession/EquityIndices/FuturesDomestic/",
                    },
                )
                with urllib.request.urlopen(req, context=ctx, timeout=5) as resp:
                    t_data = json.loads(resp.read().decode("utf-8", errors="ignore"))
                    quote_list = t_data.get("RtData", {}).get("QuoteList", [])
                    near_contracts = [
                        q for q in quote_list
                        if str(q.get("SymbolID", "")).startswith("TXF")
                        and "/" not in str(q.get("SymbolID", ""))
                        and str(q.get("CLastPrice", "")).strip() not in ("", "-", "0")
                    ]
                    if near_contracts:
                        q0 = near_contracts[0]
                        last_p = float(str(q0.get("CLastPrice")).replace(",", ""))
                        ref_p = float(str(q0.get("CRefPrice") or last_p).replace(",", ""))
                        open_p = float(str(q0.get("COpenPrice") or ref_p).replace(",", ""))
                        high_p = float(str(q0.get("CHighPrice") or max(open_p, last_p)).replace(",", ""))
                        low_p = float(str(q0.get("CLowPrice") or min(open_p, last_p)).replace(",", ""))
                        if last_p > 0:
                            session_label = "夜盤" if market_type == "1" else "日盤"
                            txf_obj = {
                                **calc_diff_pct(last_p, ref_p),
                                "open": open_p,
                                "high": high_p,
                                "low": low_p,
                                "session": session_label,
                            }
                            break
            except Exception:
                continue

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
        quotes = get_mis_quotes([code])
        if code in quotes:
            payload = {"status": "ok"}
            payload.update(quotes[code])
            self.send_json(payload)
        else:
            self.send_json({"status": "not_found", "code": code})

    def handle_quotes(self, codes):
        quotes = get_mis_quotes(codes[:40])
        self.send_json({"status": "ok", "quotes": quotes})

    def handle_intraday(self, code):
        if not code:
            self.send_json({"status": "error"}, 400)
            return
        data = get_real_intraday_yahoo(code)
        self.send_json({"status": "ok", "code": code, **data})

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
        with ThreadPoolExecutor(max_workers=3) as ex:
            f_kline = ex.submit(get_real_kline, code)
            f_val = ex.submit(get_real_valuation, code)
            f_intra = ex.submit(get_real_intraday_yahoo, code)
            kline = f_kline.result()
            val = f_val.result()
            intra = f_intra.result()
        tech = calc_technical_indicators(kline)
        with CACHE_LOCK:
            fund = dict(FUNDAMENTAL_CACHE.get(code, {}))
        self.send_json({
            "status": "ok",
            "code": code,
            "kline": kline,
            "technical": tech,
            "valuation": val,
            "fundamental": fund,
            "intraday": intra,
        })

    def handle_top5_scan(self, codes):
        """使用全域快取 + 多執行緒抓取近30~65日高低點、KD/RSI 指標與估值"""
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
    threading.Thread(target=load_all_tw_securities, daemon=True).start()
    server = ThreadingHTTPServer((HOST, PORT), TWStockHandler)
    print(f"=======================================================")
    print(f"  台股智投 Pro 雲端多人版伺服器已啟動 (0.0.0.0:{PORT})")
    print(f"=======================================================")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\n伺服器已關閉。")