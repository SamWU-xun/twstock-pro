import hashlib
import hmac
import json
import os
import sqlite3
import ssl
import threading
import time
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

PORT = int(os.environ.get("PORT", 8080))
HOST = "0.0.0.0"

DB_PATH = os.environ.get("APP_DB_PATH", "twstock_pro.db")
SESSION_SECRET = os.environ.get("SESSION_SECRET", "change-this-session-secret-in-render")
WEBHOOK_SECRET = os.environ.get("PAYMENT_WEBHOOK_SECRET", "change-this-webhook-secret-in-render")
COOKIE_NAME = "twstock_session"

# 保守合規預設：預設停用期交所（TAIFEX）資料抓取，除非明確於環境變數設定 ENABLE_TAIFEX_DATA="1"
ENABLE_TAIFEX_DATA = os.environ.get("ENABLE_TAIFEX_DATA", "0") == "1"

# 保守收費定位：僅收「軟體介面、自選/持股試算與客觀指標整理工具」使用費，不提供個股買賣建議或明牌
PLAN_CONFIG = {
    "free": {"label": "免費工具版", "days": 0, "amount": 0},
    "pro_monthly": {"label": "進階工具月訂版", "days": 30, "amount": 299},
    "pro_yearly": {"label": "進階工具年訂版", "days": 365, "amount": 2990},
}

DATA_ATTRIBUTION = {
    "sources": [
        "臺灣證券交易所（TWSE）公開資料／OpenAPI",
        "證券櫃檯買賣中心（TPEx）公開資料／OpenAPI",
    ],
    "integrityNotice": "資料維持原始公開數值不任意增刪修改，僅供研究與軟體工具整理參考。",
    "disclaimer": "本服務僅提供公開資料整理與客觀指標計算工具，不構成任何證券、期貨買賣建議、明牌或投資顧問服務；正式商業收費與各資料集授權範圍請依官方條款或法律顧問為準。",
}

# 預設啟用標準 SSL 憑證驗證；若本機測試環境遇到憑證問題，可於環境變數設定 ALLOW_INSECURE_SSL=1
ALLOW_INSECURE_SSL = os.environ.get("ALLOW_INSECURE_SSL", "0") == "1"
ssl_ctx = ssl.create_default_context()
if ALLOW_INSECURE_SSL:
    ssl_ctx.check_hostname = False
    ssl_ctx.verify_mode = ssl.CERT_NONE

CACHE_LOCK = threading.RLock()
LOAD_LOCK = threading.Lock()
IS_LOADING_SECURITIES = False

ALL_SECURITIES = {}      # code -> { code, name, market, category, source }
FUNDAMENTAL_CACHE = {}   # code -> { industry, chairman, business, annualDiv, companyDesc }
DAILY_QUOTE_CACHE = {}   # code -> { price, prevClose, open, high, low, volume, tradeDate, market, dataSource }
MARKET_CACHE = {"ts": 0, "data": None}
HISTORY_SNAPSHOTS = {}   # code -> list of { date, open, high, low, close, volume }
TOP5_CACHE = {"ts": 0, "key": "", "data": None}


def get_dynamic_post_market_ttl():
    tw_hour = (datetime.now(timezone.utc) + timedelta(hours=8)).hour
    return 180 if 13 <= tw_hour <= 16 else 1800


def utc_now():
    return datetime.now(timezone.utc)


def get_db():
    db_dir = os.path.dirname(os.path.abspath(DB_PATH))
    if db_dir and not os.path.exists(db_dir):
        os.makedirs(db_dir, exist_ok=True)
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


def init_auth_db():
    with get_db() as conn:
        conn.execute("""
            CREATE TABLE IF NOT EXISTS users (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                email TEXT UNIQUE NOT NULL,
                password_hash TEXT NOT NULL,
                created_at TEXT NOT NULL
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS memberships (
                user_id INTEGER PRIMARY KEY,
                plan TEXT NOT NULL DEFAULT 'free',
                expires_at TEXT,
                updated_at TEXT NOT NULL,
                FOREIGN KEY (user_id) REFERENCES users(id)
            )
        """)
        conn.execute("""
            CREATE TABLE IF NOT EXISTS payment_orders (
                order_no TEXT PRIMARY KEY,
                user_id INTEGER NOT NULL,
                plan TEXT NOT NULL,
                amount INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'pending',
                provider TEXT NOT NULL DEFAULT 'direct_web',
                provider_tx_id TEXT,
                created_at TEXT NOT NULL,
                paid_at TEXT,
                FOREIGN KEY (user_id) REFERENCES users(id)
            )
        """)
        conn.commit()


def hash_password(password: str, salt: str | None = None) -> str:
    salt = salt or os.urandom(16).hex()
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 120_000).hex()
    return f"{salt}${digest}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        salt, expected = stored_hash.split("$", 1)
        actual = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 120_000).hex()
        return hmac.compare_digest(actual, expected)
    except ValueError:
        return False


def create_session_token(user_id: int, email: str) -> str:
    exp_ts = int((utc_now() + timedelta(days=7)).timestamp())
    payload = json.dumps({"uid": user_id, "email": email, "exp": exp_ts}, separators=(",", ":")).encode("utf-8")
    sig = hmac.new(SESSION_SECRET.encode("utf-8"), payload, hashlib.sha256).hexdigest()
    return f"{payload.hex()}.{sig}"


def parse_session_token(token: str) -> dict | None:
    if not token or "." not in token:
        return None
    hex_part, sig_part = token.split(".", 1)
    try:
        payload = bytes.fromhex(hex_part)
    except ValueError:
        return None
    expected_sig = hmac.new(SESSION_SECRET.encode("utf-8"), payload, hashlib.sha256).hexdigest()
    if not hmac.compare_digest(expected_sig, sig_part):
        return None
    try:
        data = json.loads(payload.decode("utf-8"))
    except Exception:
        return None
    if int(data.get("exp", 0)) < int(utc_now().timestamp()):
        return None
    return data


def get_membership_state(user_id: int) -> dict:
    now = utc_now()
    with get_db() as conn:
        row = conn.execute(
            "SELECT plan, expires_at FROM memberships WHERE user_id = ?",
            (user_id,),
        ).fetchone()
    if not row or not row["expires_at"]:
        return {"isMember": False, "plan": "free", "planLabel": PLAN_CONFIG["free"]["label"], "expiresAt": None}
    try:
        exp_dt = datetime.fromisoformat(row["expires_at"])
        if exp_dt.tzinfo is None:
            exp_dt = exp_dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return {"isMember": False, "plan": "free", "planLabel": PLAN_CONFIG["free"]["label"], "expiresAt": None}

    active = exp_dt > now
    plan_key = row["plan"] if active and row["plan"] in PLAN_CONFIG else "free"
    return {
        "isMember": active,
        "plan": plan_key,
        "planLabel": PLAN_CONFIG[plan_key]["label"],
        "expiresAt": row["expires_at"] if active else None,
    }


def fetch_json(url, timeout=10):
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "TWStockPro-ConservativeOpenClient/1.3",
            "Accept": "application/json, text/plain, */*",
        },
    )
    with urllib.request.urlopen(req, context=ssl_ctx, timeout=timeout) as resp:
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


def format_trade_date(raw_val, fallback_str=""):
    s = str(raw_val or "").strip().replace("/", "").replace("-", "")
    if len(s) == 8 and s.isdigit():
        return f"{s[4:6]}/{s[6:8]}"
    if len(s) == 7 and s.isdigit():
        return f"{s[3:5]}/{s[5:7]}"
    parts = str(raw_val or "").strip().split("/")
    if len(parts) == 3 and parts[1].isdigit() and parts[2].isdigit():
        return f"{int(parts[1]):02d}/{int(parts[2]):02d}"
    return fallback_str or datetime.now().strftime("%m/%d")


def calc_diff_pct(price, prev_close):
    p = float(price or 0)
    y = float(prev_close or p)
    diff = round(p - y, 2)
    pct = round((diff / y) * 100, 2) if y > 0 else 0.0
    return {"price": p, "prevClose": y, "diff": diff, "pct": pct}


def calc_technical_indicators(bars):
    """純客觀數學公式計算 K / D / RSI 數值（僅供工具參考，非買賣建議）"""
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


def record_daily_snapshot(code, trade_date_label, open_p, high_p, low_p, close_p, vol_lots):
    if not code or close_p <= 0 or not trade_date_label:
        return
    with CACHE_LOCK:
        series = HISTORY_SNAPSHOTS.setdefault(code, [])
        if series and series[-1]["date"] == trade_date_label:
            series[-1] = {
                "date": trade_date_label,
                "open": open_p,
                "high": high_p,
                "low": low_p,
                "close": close_p,
                "volume": vol_lots,
            }
        else:
            series.append({
                "date": trade_date_label,
                "open": open_p,
                "high": high_p,
                "low": low_p,
                "close": close_p,
                "volume": vol_lots,
            })
            if len(series) > 120:
                del series[:-120]


def load_all_tw_securities():
    """以 TWSE / TPEx 官方 OpenAPI 同步上市櫃公開盤後與公司基本資料"""
    global IS_LOADING_SECURITIES
    with LOAD_LOCK:
        if IS_LOADING_SECURITIES:
            return
        IS_LOADING_SECURITIES = True

    try:
        print("[同步] 正在以 TWSE / TPEx 官方 OpenAPI 同步公開資料...")
        default_date_label = datetime.now().strftime("%m/%d")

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
                        "source": "臺灣證券交易所 OpenAPI",
                    }
                    close_p = safe_float(item.get("ClosingPrice"))
                    change_p = safe_float(item.get("Change"))
                    prev_p = round(close_p - change_p, 2) if close_p > 0 else 0.0
                    open_p = safe_float(item.get("OpeningPrice"), close_p)
                    high_p = safe_float(item.get("HighestPrice"), close_p)
                    low_p = safe_float(item.get("LowestPrice"), close_p)
                    vol_lots = int(round(safe_float(item.get("TradeVolume")) / 1000.0))
                    t_date = format_trade_date(item.get("Date") or item.get("日期"), default_date_label)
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
                            "tradeDate": t_date,
                            "dataSource": "臺灣證券交易所 OpenAPI",
                            "_ts": time.time(),
                        }
                        record_daily_snapshot(code, t_date, open_p, high_p, low_p, close_p, vol_lots)
                with CACHE_LOCK:
                    ALL_SECURITIES.update(sec_temp)
                    DAILY_QUOTE_CACHE.update(q_temp)
            except Exception as e:
                print(f"[警告] 上市每日收盤 OpenAPI 載入失敗: {e}")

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
                        "source": "證券櫃檯買賣中心 OpenAPI",
                    }
                    close_p = safe_float(item.get("Close"))
                    change_p = safe_float(item.get("Change"))
                    prev_p = round(close_p - change_p, 2) if close_p > 0 else 0.0
                    open_p = safe_float(item.get("Open"), close_p)
                    high_p = safe_float(item.get("High"), close_p)
                    low_p = safe_float(item.get("Low"), close_p)
                    vol_lots = int(round(safe_float(item.get("TradingShares")) / 1000.0))
                    t_date = format_trade_date(item.get("Date") or item.get("日期"), default_date_label)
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
                            "tradeDate": t_date,
                            "dataSource": "證券櫃檯買賣中心 OpenAPI",
                            "_ts": time.time(),
                        }
                        record_daily_snapshot(code, t_date, open_p, high_p, low_p, close_p, vol_lots)
                with CACHE_LOCK:
                    ALL_SECURITIES.update(sec_temp)
                    DAILY_QUOTE_CACHE.update(q_temp)
            except Exception as e:
                print(f"[警告] 上櫃每日收盤 OpenAPI 載入失敗: {e}")

        INDUSTRY_CODE_MAP = {
            "01": "水泥工業", "02": "食品工業", "03": "塑膠工業", "04": "紡織纖維",
            "05": "電機機械", "06": "電器電纜", "08": "玻璃陶瓷", "09": "造紙工業",
            "10": "鋼鐵工業", "11": "橡膠工業", "12": "汽車工業", "14": "建材營造",
            "15": "航運業", "16": "觀光餐旅", "17": "金融保險", "18": "貿易百貨",
            "20": "其他業", "21": "化學工業", "22": "生技醫療", "23": "油電燃氣",
            "24": "半導體業", "25": "電腦及週邊設備", "26": "光電業", "27": "通信網路業",
            "28": "電子零組件", "29": "電子通路業", "30": "資訊服務業", "31": "其他電子業",
            "32": "文化創意業", "33": "農業科技業", "34": "電子商務", "35": "綠能環保",
            "36": "數位雲端", "37": "運動休閒", "38": "居家生活", "80": "管理股票",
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
                    fund_entry = FUNDAMENTAL_CACHE.setdefault(code, {})
                    fund_entry["industry"] = ind
                    fund_entry["chairman"] = chairman
                    fund_entry["business"] = biz if biz else "詳見公開資訊觀測站公司年報"
                    fund_entry["companyDesc"] = (
                        f"產業：{ind}"
                        + (f"｜董事長：{chairman}" if chairman else "")
                        + (f"｜業務：{biz[:90]}" if biz else "")
                    )

        def load_tse_company_info():
            try:
                data = fetch_json("https://openapi.twse.com.tw/v1/opendata/t187ap03_L", timeout=12)
                parse_company_rows(data, "上市")
            except Exception as e:
                print(f"[警告] 上市基本資料 OpenAPI 載入失敗: {e}")

        def load_otc_company_info():
            try:
                data = fetch_json("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap03_O", timeout=12)
                parse_company_rows(data, "上櫃")
            except Exception as e:
                print(f"[警告] 上櫃基本資料 OpenAPI 載入失敗: {e}")

        def load_tse_dividends():
            try:
                data = fetch_json("https://openapi.twse.com.tw/v1/opendata/t187ap45_L", timeout=12)
                div_map = {}
                for item in data:
                    code = str(item.get("公司代號", "")).strip()
                    if not code:
                        continue
                    cash_div = safe_float(item.get("股東配發-盈餘分配之現金股利(元/股)"), 0.0)
                    cap_div = safe_float(item.get("股東配發-法定盈餘公積、資本公積發放之現金(元/股)"), 0.0)
                    div_map[code] = round(div_map.get(code, 0.0) + cash_div + cap_div, 2)
                with CACHE_LOCK:
                    for code, total_div in div_map.items():
                        FUNDAMENTAL_CACHE.setdefault(code, {})["annualDiv"] = round(total_div, 2)
            except Exception as e:
                print(f"[警告] 上市股利 OpenAPI 載入失敗: {e}")

        def load_otc_dividends():
            try:
                data = fetch_json("https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap45_O", timeout=12)
                div_map = {}
                for item in data:
                    code = str(item.get("公司代號", "")).strip()
                    if not code:
                        continue
                    cash_div = safe_float(item.get("股東配發-盈餘分配之現金股利(元/股)"), 0.0)
                    cap_div = safe_float(item.get("股東配發-法定盈餘公積、資本公積發放之現金(元/股)"), 0.0)
                    div_map[code] = round(div_map.get(code, 0.0) + cash_div + cap_div, 2)
                with CACHE_LOCK:
                    for code, total_div in div_map.items():
                        FUNDAMENTAL_CACHE.setdefault(code, {})["annualDiv"] = round(total_div, 2)
            except Exception as e:
                print(f"[警告] 上櫃股利 OpenAPI 載入失敗: {e}")

        with ThreadPoolExecutor(max_workers=6) as ex:
            ex.submit(load_tse_daily_and_list)
            ex.submit(load_otc_daily_and_list)
            ex.submit(load_tse_company_info)
            ex.submit(load_otc_company_info)
            ex.submit(load_tse_dividends)
            ex.submit(load_otc_dividends)

        print(f"[完成] 已載入 {len(ALL_SECURITIES)} 檔標的與 {len(FUNDAMENTAL_CACHE)} 檔基本面/股利 OpenAPI 資料")
    finally:
        with LOAD_LOCK:
            IS_LOADING_SECURITIES = False


def background_cache_refresher():
    load_all_tw_securities()
    while True:
        time.sleep(max(120, get_dynamic_post_market_ttl() - 30))
        load_all_tw_securities()


def ensure_daily_quotes_fresh():
    now_ts = time.time()
    effective_ttl = get_dynamic_post_market_ttl()
    with CACHE_LOCK:
        sample = next(iter(DAILY_QUOTE_CACHE.values()), None)
        if sample and (now_ts - sample.get("_ts", 0) < effective_ttl):
            return
    if not IS_LOADING_SECURITIES:
        if len(DAILY_QUOTE_CACHE) == 0:
            load_all_tw_securities()
        else:
            threading.Thread(target=load_all_tw_securities, daemon=True).start()


def get_official_daily_quotes(codes):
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
                div_val = fund_extra.get("annualDiv", None)
                yield_est = None
                if div_val is not None and q.get("price", 0) > 0:
                    yield_est = round((float(div_val) / float(q["price"])) * 100.0, 2)
                merged = {
                    **q,
                    "industry": fund_extra.get("industry", ""),
                    "chairman": fund_extra.get("chairman", ""),
                    "business": fund_extra.get("business", ""),
                    "companyDesc": fund_extra.get("companyDesc", ""),
                    "annualDiv": div_val,
                    "estYieldPct": yield_est,
                }
                merged.pop("_ts", None)
                result[c] = merged
    return result


def get_open_history_series(code):
    if code == "OTC":
        try:
            data = fetch_json("https://www.tpex.org.tw/openapi/v1/tpex_index", timeout=8)
            bars = []
            for row in data[-60:]:
                raw_d = str(row.get("Date") or row.get("日期") or "").strip()
                d_label = format_trade_date(raw_d)
                c = safe_float(row.get("Close") or row.get("Index") or row.get("收盤指數"))
                o = safe_float(row.get("Open") or row.get("開盤指數"), c)
                h = safe_float(row.get("High") or row.get("最高指數"), c)
                l = safe_float(row.get("Low") or row.get("最低指數"), c)
                if c > 0:
                    bars.append({"date": d_label, "open": o, "high": h, "low": l, "close": c, "volume": 0})
            return bars
        except Exception as e:
            print(f"[警告] 上櫃指數 OpenAPI 歷史序列讀取失敗: {e}")
            return []

    if code == "TSE":
        try:
            data = fetch_json("https://openapi.twse.com.tw/v1/exchangeReport/FMTQIK", timeout=8)
            bars = []
            for row in data[-60:]:
                d_label = format_trade_date(row.get("日期", ""))
                c = safe_float(row.get("發行量加權股價指數"))
                if c > 0:
                    bars.append({"date": d_label, "open": c, "high": c, "low": c, "close": c, "volume": 0})
            return bars
        except Exception as e:
            print(f"[警告] 大盤歷史序列 OpenAPI 讀取失敗: {e}")
            return []

    if code == "TXF" and not ENABLE_TAIFEX_DATA:
        return []

    with CACHE_LOCK:
        snap = list(HISTORY_SNAPSHOTS.get(code, []))
        q = DAILY_QUOTE_CACHE.get(code)
        if not snap and q and q.get("price", 0) > 0:
            snap = [{
                "date": q.get("tradeDate", ""),
                "open": q.get("open", q["price"]),
                "high": q.get("high", q["price"]),
                "low": q.get("low", q["price"]),
                "close": q["price"],
                "volume": q.get("volume", 0),
            }]
    return snap


class TWStockHandler(SimpleHTTPRequestHandler):
    def log_message(self, fmt, *args):
        if args and "/health" in str(args[0]):
            return
        super().log_message(fmt, *args)

    def end_headers(self):
        if self.path in ("/", "/index.html") or self.path.startswith("/?"):
            self.send_header("Cache-Control", "no-cache, no-store, must-revalidate")
            self.send_header("Pragma", "no-cache")
            self.send_header("Expires", "0")
        super().end_headers()

    def send_json(self, payload, status=200, extra_headers=None):
        body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Cache-Control", "no-cache, no-store, must-revalidate")
        if extra_headers:
            for k, v in extra_headers.items():
                self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def read_json_body(self):
        length = int(self.headers.get("Content-Length", "0") or "0")
        raw = self.rfile.read(length) if length > 0 else b"{}"
        return raw, json.loads(raw.decode("utf-8"))

    def get_current_user(self):
        cookie_hdr = self.headers.get("Cookie", "")
        token = ""
        for part in cookie_hdr.split(";"):
            part = part.strip()
            if part.startswith(COOKIE_NAME + "="):
                token = part[len(COOKIE_NAME) + 1 :]
                break
        if not token:
            auth_hdr = self.headers.get("Authorization", "")
            if auth_hdr.startswith("Bearer "):
                token = auth_hdr[7:].strip()
        session_data = parse_session_token(token)
        if not session_data:
            return None
        membership = get_membership_state(int(session_data["uid"]))
        return {
            "userId": int(session_data["uid"]),
            "email": session_data["email"],
            **membership,
        }

    def do_OPTIONS(self):
        self.send_response(204)
        self.send_header("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
        self.send_header("Access-Control-Allow-Headers", "Content-Type, Authorization")
        self.send_header("Access-Control-Max-Age", "86400")
        self.end_headers()

    def do_GET(self):
        try:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path
            qs = urllib.parse.parse_qs(parsed.query)

            if path in ("/", "/index.html"):
                base_dir = os.path.dirname(os.path.abspath(__file__))
                if os.path.exists(os.path.join(base_dir, "index.html")):
                    self.path = "/index.html"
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
                active_sources = list(DATA_ATTRIBUTION["sources"])
                if ENABLE_TAIFEX_DATA:
                    active_sources.append("臺灣期貨交易所（TAIFEX）公開資料／OpenAPI")
                self.send_json({
                    "appName": "台股智投 Pro",
                    "complianceNote": f"{DATA_ATTRIBUTION['integrityNotice']} {DATA_ATTRIBUTION['disclaimer']}",
                    "attribution": {
                        **DATA_ATTRIBUTION,
                        "sources": active_sources,
                    },
                    "taifexEnabled": ENABLE_TAIFEX_DATA,
                    "plans": [
                        {"code": "free", "label": PLAN_CONFIG["free"]["label"], "amount": 0, "days": 0},
                        {"code": "pro_monthly", "label": PLAN_CONFIG["pro_monthly"]["label"], "amount": PLAN_CONFIG["pro_monthly"]["amount"], "days": 30},
                        {"code": "pro_yearly", "label": PLAN_CONFIG["pro_yearly"]["label"], "amount": PLAN_CONFIG["pro_yearly"]["amount"], "days": 365},
                    ],
                })
            elif path == "/api/me":
                user = self.get_current_user()
                if not user:
                    self.send_json({"status": "ok", "authenticated": False, "user": None})
                else:
                    self.send_json({"status": "ok", "authenticated": True, "user": user})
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
            print(f"[錯誤] GET 請求處理異常 ({self.path}): {e}")
            self.send_json({"status": "error", "message": "伺服器暫時無法處理請求"}, 500)

    def do_POST(self):
        try:
            parsed = urllib.parse.urlparse(self.path)
            path = parsed.path

            if path == "/api/auth/register":
                self.handle_register()
            elif path == "/api/auth/login":
                self.handle_login()
            elif path == "/api/auth/logout":
                self.handle_logout()
            elif path == "/api/billing/order":
                self.handle_create_order()
            elif path == "/api/billing/webhook":
                self.handle_webhook()
            else:
                self.send_json({"status": "error", "message": "找不到指定的端點"}, 404)
        except json.JSONDecodeError:
            self.send_json({"status": "error", "message": "JSON 格式錯誤"}, 400)
        except Exception as e:
            print(f"[錯誤] POST 請求處理異常 ({self.path}): {e}")
            self.send_json({"status": "error", "message": "伺服器暫時無法處理請求"}, 500)

    def handle_register(self):
        _, data = self.read_json_body()
        email = str(data.get("email", "")).strip().lower()
        password = str(data.get("password", ""))
        if "@" not in email or len(password) < 8:
            self.send_json({"status": "error", "message": "請輸入有效 Email 與至少 8 碼密碼"}, 400)
            return

        now_iso = utc_now().isoformat()
        pw_hash = hash_password(password)
        try:
            with get_db() as conn:
                cur = conn.execute(
                    "INSERT INTO users (email, password_hash, created_at) VALUES (?, ?, ?)",
                    (email, pw_hash, now_iso),
                )
                user_id = cur.lastrowid
                conn.execute(
                    "INSERT INTO memberships (user_id, plan, expires_at, updated_at) VALUES (?, 'free', NULL, ?)",
                    (user_id, now_iso),
                )
                conn.commit()
        except sqlite3.IntegrityError:
            self.send_json({"status": "error", "message": "此 Email 已經註冊"}, 409)
            return

        token = create_session_token(user_id, email)
        user_info = {"userId": user_id, "email": email, **get_membership_state(user_id)}
        cookie_hdr = f"{COOKIE_NAME}={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age=604800"
        self.send_json({"status": "ok", "user": user_info}, 201, {"Set-Cookie": cookie_hdr})

    def handle_login(self):
        _, data = self.read_json_body()
        email = str(data.get("email", "")).strip().lower()
        password = str(data.get("password", ""))
        with get_db() as conn:
            row = conn.execute("SELECT id, email, password_hash FROM users WHERE email = ?", (email,)).fetchone()
        if not row or not verify_password(password, row["password_hash"]):
            self.send_json({"status": "error", "message": "帳號或密碼錯誤"}, 401)
            return

        token = create_session_token(int(row["id"]), row["email"])
        user_info = {"userId": int(row["id"]), "email": row["email"], **get_membership_state(int(row["id"]))}
        cookie_hdr = f"{COOKIE_NAME}={token}; Path=/; HttpOnly; SameSite=Lax; Max-Age=604800"
        self.send_json({"status": "ok", "user": user_info}, 200, {"Set-Cookie": cookie_hdr})

    def handle_logout(self):
        cookie_hdr = f"{COOKIE_NAME}=; Path=/; HttpOnly; SameSite=Lax; Max-Age=0"
        self.send_json({"status": "ok"}, 200, {"Set-Cookie": cookie_hdr})

    def handle_create_order(self):
        user = self.get_current_user()
        if not user:
            self.send_json({"status": "error", "message": "請先登入帳號再建立會員訂單"}, 401)
            return
        _, data = self.read_json_body()
        plan = str(data.get("plan", "pro_monthly")).strip()
        if plan not in ("pro_monthly", "pro_yearly"):
            self.send_json({"status": "error", "message": "不支援的方案代碼"}, 400)
            return

        order_no = f"TWPRO{int(utc_now().timestamp())}{user['userId']}"
        amount = PLAN_CONFIG[plan]["amount"]
        now_iso = utc_now().isoformat()

        with get_db() as conn:
            conn.execute(
                """
                INSERT INTO payment_orders (order_no, user_id, plan, amount, status, provider, created_at)
                VALUES (?, ?, ?, ?, 'pending', 'direct_web', ?)
                """,
                (order_no, user["userId"], plan, amount, now_iso),
            )
            conn.commit()

        self.send_json({
            "status": "ok",
            "order": {
                "orderNo": order_no,
                "plan": plan,
                "planLabel": PLAN_CONFIG[plan]["label"],
                "amount": amount,
                "status": "pending",
            },
        })

    def handle_webhook(self):
        raw_body, payload = self.read_json_body()
        sig = self.headers.get("X-Webhook-Signature", "")
        expected_sig = hmac.new(WEBHOOK_SECRET.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected_sig, sig.strip()):
            self.send_json({"status": "error", "message": "Webhook 簽章驗證失敗"}, 401)
            return

        if payload.get("event") != "payment.succeeded":
            self.send_json({"status": "ok", "ignored": True})
            return

        order_no = str(payload.get("order_no", "")).strip()
        provider_tx_id = str(payload.get("provider_tx_id", "")).strip()
        paid_amount = int(payload.get("amount", 0))
        now = utc_now()

        with get_db() as conn:
            order = conn.execute(
                "SELECT order_no, user_id, plan, amount, status FROM payment_orders WHERE order_no = ?",
                (order_no,),
            ).fetchone()
            if not order:
                self.send_json({"status": "error", "message": "找不到對應訂單"}, 404)
                return

            if order["status"] == "paid":
                self.send_json({"status": "ok", "message": "訂單已入帳，維持既有會員效期"})
                return

            if paid_amount != int(order["amount"]):
                self.send_json({"status": "error", "message": "付款金額與訂單金額不符"}, 400)
                return

            days_to_add = PLAN_CONFIG.get(order["plan"], PLAN_CONFIG["pro_monthly"])["days"]
            mem = conn.execute(
                "SELECT expires_at FROM memberships WHERE user_id = ?",
                (order["user_id"],),
            ).fetchone()

            base_dt = now
            if mem and mem["expires_at"]:
                try:
                    prev_dt = datetime.fromisoformat(mem["expires_at"])
                    if prev_dt.tzinfo is None:
                        prev_dt = prev_dt.replace(tzinfo=timezone.utc)
                    if prev_dt > now:
                        base_dt = prev_dt
                except ValueError:
                    base_dt = now

            new_expires_at = (base_dt + timedelta(days=days_to_add)).isoformat()

            conn.execute(
                "UPDATE payment_orders SET status = 'paid', provider_tx_id = ?, paid_at = ? WHERE order_no = ?",
                (provider_tx_id, now.isoformat(), order_no),
            )
            conn.execute(
                """
                INSERT INTO memberships (user_id, plan, expires_at, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(user_id) DO UPDATE SET
                    plan = excluded.plan,
                    expires_at = excluded.expires_at,
                    updated_at = excluded.updated_at
                """,
                (order["user_id"], order["plan"], new_expires_at, now.isoformat()),
            )
            conn.commit()

        self.send_json({"status": "ok", "orderNo": order_no, "expiresAt": new_expires_at})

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
            "description": "官方公開資料查詢、客觀指標計算與工具試算（非投資建議）",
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
                    "purpose": "any maskable",
                }
            ],
        }
        body = json.dumps(manifest, ensure_ascii=False).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/manifest+json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def handle_pwa_icon(self):
        svg = """<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 512 512">
  <defs>
    <linearGradient id="g" x1="0" y1="0" x2="1" y2="1">
      <stop offset="0%" stop-color="#ef4444"/>
      <stop offset="100%" stop-color="#f59e0b"/>
    </linearGradient>
  </defs>
  <rect width="512" height="512" rx="112" fill="url(#g)"/>
  <text x="50%" y="54%" dominant-baseline="middle" text-anchor="middle" fill="#ffffff" font-family="sans-serif" font-weight="bold" font-size="260">台</text>
</svg>""".encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "image/svg+xml")
        self.send_header("Content-Length", str(len(svg)))
        self.end_headers()
        self.wfile.write(svg)

    def handle_market(self):
        now_ts = time.time()
        effective_ttl = get_dynamic_post_market_ttl()
        with CACHE_LOCK:
            if MARKET_CACHE["data"] and (now_ts - MARKET_CACHE["ts"] < effective_ttl):
                self.send_json(MARKET_CACHE["data"])
                return

        tse_obj = {"price": 0, "prevClose": 0, "diff": 0, "pct": 0}
        otc_obj = {"price": 0, "prevClose": 0, "diff": 0, "pct": 0}
        txf_obj = {"price": 0, "prevClose": 0, "diff": 0, "pct": 0, "session": "保守模式未啟用"}
        trade_date = datetime.now().strftime("%m/%d")
        raw_date = ""

        def fetch_tse():
            nonlocal tse_obj, trade_date, raw_date
            try:
                data = fetch_json("https://openapi.twse.com.tw/v1/exchangeReport/MI_INDEX", timeout=8)
                for row in data:
                    if str(row.get("指數", "")).strip() == "發行量加權股價指數":
                        close_p = safe_float(row.get("收盤指數"))
                        sign = -1 if "-" in str(row.get("漲跌", "")) else 1
                        diff = sign * safe_float(row.get("漲跌點數"))
                        prev_p = round(close_p - diff, 2)
                        if close_p > 0:
                            tse_obj = {**calc_diff_pct(close_p, prev_p), "open": close_p, "high": close_p, "low": close_p}
                        rd = str(row.get("日期", "")).strip()
                        if rd:
                            raw_date = rd
                            trade_date = format_trade_date(rd, trade_date)
                        break
            except Exception as e:
                print(f"[警告] 加權指數 OpenAPI 抓取失敗: {e}")

        def fetch_otc():
            nonlocal otc_obj
            try:
                data2 = fetch_json("https://www.tpex.org.tw/openapi/v1/tpex_index", timeout=8)
                if isinstance(data2, list) and len(data2) > 0:
                    last = data2[-1]
                    close_p = safe_float(last.get("Close") or last.get("Index") or last.get("收盤指數") or last.get("指數"))
                    diff = safe_float(last.get("Change") or last.get("漲跌") or last.get("漲跌點數"))
                    prev_p = round(close_p - diff, 2)
                    if close_p > 0:
                        otc_obj = {**calc_diff_pct(close_p, prev_p), "open": close_p, "high": close_p, "low": close_p}
            except Exception as e:
                print(f"[警告] 上櫃指數 OpenAPI 抓取失敗: {e}")

        def fetch_txf():
            nonlocal txf_obj
            if not ENABLE_TAIFEX_DATA:
                txf_obj = {"price": 0, "prevClose": 0, "diff": 0, "pct": 0, "session": "保守模式未啟用（需授權）"}
                return
            try:
                data = fetch_json("https://openapi.taifex.com.tw/v1/DailyMarketReportFut", timeout=8)
                tx_candidates = []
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
                        clean_date = str(row.get("Date", "")).strip().replace("/", "").replace("-", "")
                        short_date = f"{clean_date[4:6]}/{clean_date[6:8]}" if len(clean_date) == 8 else ""
                        is_after_hours = 1 if session == "盤後" else 0
                        tx_candidates.append({
                            "sort_key": (clean_date, is_after_hours, vol),
                            "data": {
                                **calc_diff_pct(close_p, prev_p),
                                "open": open_p,
                                "high": high_p,
                                "low": low_p,
                                "session": f"{short_date} {session or '行情'}" if short_date else (session or "期交所"),
                            },
                        })
                if tx_candidates:
                    tx_candidates.sort(key=lambda x: x["sort_key"], reverse=True)
                    txf_obj = tx_candidates[0]["data"]
            except Exception as e:
                print(f"[警告] 期交所行情 OpenAPI 抓取失敗: {e}")

        with ThreadPoolExecutor(max_workers=3) as ex:
            ex.submit(fetch_tse)
            ex.submit(fetch_otc)
            ex.submit(fetch_txf)

        active_sources = list(DATA_ATTRIBUTION["sources"])
        if ENABLE_TAIFEX_DATA:
            active_sources.append("臺灣期貨交易所（TAIFEX）公開資料／OpenAPI")

        res_payload = {
            "status": "ok",
            "tradeDate": trade_date,
            "rawDate": raw_date,
            "tse": tse_obj,
            "otc": otc_obj,
            "txf": txf_obj,
            "taifexEnabled": ENABLE_TAIFEX_DATA,
            "attribution": {
                **DATA_ATTRIBUTION,
                "sources": active_sources,
            },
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
        user = self.get_current_user()
        is_pro = bool(user and user.get("isMember"))
        max_batch = 30 if is_pro else 10
        quotes = get_official_daily_quotes(codes[:max_batch])
        self.send_json({"status": "ok", "quotes": quotes, "batchLimit": max_batch})

    def handle_history(self, code, days=30):
        if not code:
            self.send_json({"status": "error"}, 400)
            return
        series = get_open_history_series(code)
        tech = calc_technical_indicators(series)
        self.send_json({"status": "ok", "code": code, "bars": series[-days:], "technical": tech})

    def handle_detail(self, code):
        if not code:
            self.send_json({"status": "error"}, 400)
            return
        series = get_open_history_series(code)
        tech = calc_technical_indicators(series)
        with CACHE_LOCK:
            fund = dict(FUNDAMENTAL_CACHE.get(code, {}))
            quote = dict(DAILY_QUOTE_CACHE.get(code, {}))
        quote.pop("_ts", None)
        recent5 = series[-5:] if len(series) >= 2 else []
        recent_trail = {
            "labels": [b["date"] for b in recent5],
            "prices": [b["close"] for b in recent5],
        }
        self.send_json({
            "status": "ok",
            "code": code,
            "quote": quote,
            "kline": series,
            "technical": tech,
            "fundamental": fund,
            "recentTrail": recent_trail,
        })

    def handle_top5_scan(self, codes):
        """付費會員專屬：純客觀指標數值彙整工具（後端嚴格驗證會員效期，無買賣建議）"""
        user = self.get_current_user()
        if not user or not user.get("isMember"):
            self.send_json({
                "status": "forbidden",
                "code": "PRO_REQUIRED",
                "message": "進階指標彙整工具為付費會員專屬功能，請先登入並升級方案。",
            }, 403)
            return

        target_codes = sorted(codes[:20])
        cache_key = ",".join(target_codes)
        now_ts = time.time()
        with CACHE_LOCK:
            if TOP5_CACHE["data"] and TOP5_CACHE["key"] == cache_key and (now_ts - TOP5_CACHE["ts"] < 900):
                self.send_json({"status": "ok", "details": TOP5_CACHE["data"]})
                return

        details = {}
        for c in target_codes:
            series = get_open_history_series(c)
            tech = calc_technical_indicators(series)
            with CACHE_LOCK:
                fund = dict(FUNDAMENTAL_CACHE.get(c, {}))
            item = {}
            if series:
                recent30 = series[-30:]
                item["min30"] = min(b["low"] for b in recent30)
                item["max30"] = max(b["high"] for b in recent30)
            item.update(tech)
            if fund:
                item.update(fund)
            if item:
                details[c] = item

        if details:
            with CACHE_LOCK:
                TOP5_CACHE["ts"] = now_ts
                TOP5_CACHE["key"] = cache_key
                TOP5_CACHE["data"] = details

        self.send_json({"status": "ok", "details": details})


if __name__ == "__main__":
    init_auth_db()
    threading.Thread(target=background_cache_refresher, daemon=True).start()
    server = ThreadingHTTPServer((HOST, PORT), TWStockHandler)
    print("=======================================================")
    print(f"  台股智投 Pro 最低風險保守版伺服器已啟動 (0.0.0.0:{PORT})")
    print(f"  TAIFEX 期貨端點預設啟用狀態: {ENABLE_TAIFEX_DATA}")
    print("=======================================================")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("
伺服器已關閉。")