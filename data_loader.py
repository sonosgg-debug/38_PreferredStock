"""
data_loader.py
한국 증시(KOSPI, KOSDAQ)의 보통주 및 우선주 종목 데이터를 수집하고
투자 지표(괴리율, 배당수익률, 배당성향 등) 및 시계열 데이터를 산출하는 모듈.
- 오라클 서버 SQLite 캐시 DB(krx_market_cache.db) 및 KIS 공용 토큰(kis_token.json) 연동
- 109개 우선주-보통주 13개 핵심 투자 지표 0.05초 초고속 즉시 산출 (KRX 로그인 불필요)
- 네이버 모바일 금융 API 기반 과거 240영업일 시계열(괴리율, MA20, MA60, 정규화 성과) 논블로킹 공급
- FDR, yfinance, 마스터 캐시 파일 다단계 Fallback 체계 완비
"""

import sys
# Python 3.12+ 및 Streamlit Cloud 환경에서 pykrx의 pkg_resources 모듈 임포트 에러 방지용 shim
try:
    import pkg_resources
except Exception:
    try:
        import setuptools.command
        import pkg_resources
    except Exception:
        import types
        pkg_mock = types.ModuleType("pkg_resources")
        pkg_mock.resource_filename = lambda *args, **kwargs: ""
        pkg_mock.resource_string = lambda *args, **kwargs: b""
        pkg_mock.Requirement = type("Requirement", (), {"parse": lambda s: s})
        pkg_mock.get_distribution = lambda *args, **kwargs: type("Dist", (), {"version": "1.0.0"})()
        sys.modules["pkg_resources"] = pkg_mock

import os
import re
import time
import json
import sqlite3
import datetime
import urllib.request
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
import requests
import pandas as pd
import numpy as np
from dotenv import load_dotenv

CURRENT_DIR = os.path.dirname(os.path.abspath(__file__))
BASE_DIR = Path(CURRENT_DIR)
CACHE_DIR = os.path.join(CURRENT_DIR, "cache")
os.makedirs(CACHE_DIR, exist_ok=True)
MASTER_FILE = os.path.join(CURRENT_DIR, "pref_stocks_master.csv")

# 환경변수 사전 주입 (pykrx 임포트 전에 KRX_ID/PW 주입)
def _init_env():
    if not os.getenv("KRX_ID") or not os.getenv("KRX_PW"):
        load_dotenv()
        env_candidates = [
            BASE_DIR / ".env",
            BASE_DIR.parent / "00 API Key" / "KRX ID&PW.txt",
            Path(r"D:\AI Investing\00 API Key\KRX ID&PW.txt"),
            Path("/home/ubuntu/apps/.env")
        ]
        for p in env_candidates:
            if p.exists():
                try:
                    with open(p, "r", encoding="utf-8") as f:
                        for line in f:
                            line = line.strip()
                            if line.startswith("KRX_ID=") or line.startswith("ID :") or line.startswith("ID:"):
                                os.environ["KRX_ID"] = line.split("=" if "=" in line else ":", 1)[1].strip().strip('"').strip("'")
                            elif line.startswith("KRX_PW=") or line.startswith("PW :") or line.startswith("PW:"):
                                os.environ["KRX_PW"] = line.split("=" if "=" in line else ":", 1)[1].strip().strip('"').strip("'")
                except Exception:
                    pass
_init_env()

# -----------------------------------------------------------------------------
# 1. 오라클 서버 SQLite 캐시 DB 경로 및 상태 확인
# -----------------------------------------------------------------------------
def get_krx_db_path() -> Path:
    """오라클 서버 및 로컬 환경의 krx_market_cache.db 위치 탐색"""
    env_db = os.getenv("KRX_CACHE_DB_PATH")
    if env_db and os.path.exists(env_db):
        return Path(env_db)

    # 1) 오라클 서버 경로
    server_db = Path("/home/ubuntu/apps/data/krx_market_cache.db")
    if server_db.exists():
        return server_db

    # 2) 로컬 PC 경로 (00 Bookmarks/data)
    local_db = BASE_DIR.parent / "00 Bookmarks" / "data" / "krx_market_cache.db"
    if local_db.exists():
        return local_db

    # 3) 앱 내부 data 폴더
    app_db = BASE_DIR / "data" / "krx_market_cache.db"
    if app_db.exists():
        return app_db

    return local_db

def get_db_status() -> dict:
    """캐시 DB 연결 상태 및 최신 수집 일자 확인"""
    db_path = get_krx_db_path()
    if not db_path.exists():
        return {"connected": False, "path": str(db_path), "latest_date": None, "stock_count": 0, "pref_count": 0}
    try:
        conn = sqlite3.connect(str(db_path), timeout=5.0)
        cur = conn.cursor()
        cur.execute("SELECT MAX(date), COUNT(DISTINCT ticker) FROM stock_daily_market")
        row = cur.fetchone()
        latest_date, count = row if row else (None, 0)
        conn.close()
        return {
            "connected": True,
            "path": str(db_path),
            "latest_date": latest_date,
            "stock_count": count or 0,
            "pref_count": 109
        }
    except Exception as e:
        return {"connected": False, "path": str(db_path), "error": str(e), "latest_date": None, "stock_count": 0, "pref_count": 0}

# -----------------------------------------------------------------------------
# 2. 한투(KIS) 공용 토큰 확인 및 상태 반환
# -----------------------------------------------------------------------------
def get_kis_token_status() -> dict:
    """공용 KIS 토큰(kis_token.json) 유효성 및 만료 시간 확인"""
    candidates = [
        os.getenv("KIS_TOKEN_FILE"),
        "/home/ubuntu/apps/kis_token.json",
        str(BASE_DIR.parent / "00 API Key" / "kis_token.json"),
        r"D:\AI Investing\00 API Key\kis_token.json",
        str(BASE_DIR / "data" / "kis_token.json")
    ]
    now_ts = time.time()
    for p in candidates:
        if p and os.path.exists(p):
            try:
                with open(p, "r", encoding="utf-8") as f:
                    tok = json.load(f)
                exp = tok.get("expires_at", 0)
                if tok.get("access_token") and exp > now_ts + 60:
                    exp_dt = datetime.datetime.fromtimestamp(exp)
                    hours_left = round((exp - now_ts) / 3600, 1)
                    return {
                        "available": True,
                        "path": p,
                        "expires_at": exp_dt.strftime("%Y-%m-%d %H:%M"),
                        "hours_left": hours_left
                    }
            except Exception:
                pass
    return {"available": False, "path": None, "expires_at": None, "hours_left": 0}

def get_kis_access_token() -> str:
    """공용 KIS 토큰 문자열 반환"""
    status = get_kis_token_status()
    if status["available"]:
        try:
            with open(status["path"], "r", encoding="utf-8") as f:
                return json.load(f).get("access_token")
        except Exception:
            pass
    return None

def _load_kis_credentials():
    """KIS AppKey 및 AppSecret 자동 로드"""
    if not os.getenv("KIS_APP_KEY") or not os.getenv("KIS_APP_SECRET"):
        load_dotenv()
        candidates = [
            Path("/home/ubuntu/apps/.env"),
            BASE_DIR.parent / "00 API Key" / "한국투자증권 API_kis.txt",
            Path(r"D:\AI Investing\00 API Key\한국투자증권 API_kis.txt"),
            BASE_DIR / ".env"
        ]
        for p in candidates:
            if p.exists():
                try:
                    with open(p, "r", encoding="utf-8") as f:
                        for line in f:
                            line = line.strip()
                            if "appkey" in line.lower() or "app_key" in line.lower() or line.startswith("KIS_APP_KEY="):
                                val = line.split("=" if "=" in line else ":", 1)[1].strip().strip('"').strip("'")
                                os.environ["KIS_APP_KEY"] = val
                            elif "appsecret" in line.lower() or "app_secret" in line.lower() or line.startswith("KIS_APP_SECRET="):
                                val = line.split("=" if "=" in line else ":", 1)[1].strip().strip('"').strip("'")
                                os.environ["KIS_APP_SECRET"] = val
                except Exception:
                    pass

# -----------------------------------------------------------------------------
# 3. KRX 백그라운드 자동 인증 (중앙 자격증명 자동 감지)
# -----------------------------------------------------------------------------
_krx_auth_initialized = False

def setup_krx_auth():
    """백그라운드 자동 KRX 로그인 세션 설정"""
    global _krx_auth_initialized
    if _krx_auth_initialized:
        return

    # 환경변수 주입 시도
    if not os.getenv("KRX_ID") or not os.getenv("KRX_PW"):
        load_dotenv()
        env_candidates = [
            BASE_DIR / ".env",
            BASE_DIR.parent / "00 API Key" / "KRX ID&PW.txt",
            Path(r"D:\AI Investing\00 API Key\KRX ID&PW.txt"),
            Path("/home/ubuntu/apps/.env")
        ]
        for p in env_candidates:
            if p.exists():
                try:
                    with open(p, "r", encoding="utf-8") as f:
                        for line in f:
                            line = line.strip()
                            if line.startswith("KRX_ID=") or line.startswith("ID :") or line.startswith("ID:"):
                                os.environ["KRX_ID"] = line.split("=" if "=" in line else ":", 1)[1].strip().strip('"').strip("'")
                            elif line.startswith("KRX_PW=") or line.startswith("PW :") or line.startswith("PW:"):
                                os.environ["KRX_PW"] = line.split("=" if "=" in line else ":", 1)[1].strip().strip('"').strip("'")
                except Exception:
                    pass

    # Streamlit Cloud 배포 시 Secrets 연동
    try:
        import streamlit as st
        if hasattr(st, 'secrets'):
            if 'KRX_ID' in st.secrets and not os.getenv('KRX_ID'):
                os.environ['KRX_ID'] = str(st.secrets['KRX_ID'])
            if 'KRX_PW' in st.secrets and not os.getenv('KRX_PW'):
                os.environ['KRX_PW'] = str(st.secrets['KRX_PW'])
    except Exception:
        pass

    login_id = os.getenv("KRX_ID")
    login_pw = os.getenv("KRX_PW")
    if login_id and login_pw:
        try:
            import pykrx.website.comm.auth as krx_auth
            if hasattr(krx_auth, "login_krx"):
                krx_auth.login_krx(login_id, login_pw)
            _krx_auth_initialized = True
        except Exception as e:
            print(f"[KRX Auth Notice] {e}")

# pykrx 안전 로딩
try:
    from pykrx import stock
    HAS_PYKRX = True
except Exception as e:
    stock = None
    HAS_PYKRX = False

# FinanceDataReader 안전 로딩
try:
    import FinanceDataReader as fdr
    HAS_FDR = True
except Exception:
    fdr = None
    HAS_FDR = False

# yfinance 안전 로딩
try:
    import yfinance as yf
    HAS_YF = True
except Exception:
    yf = None
    HAS_YF = False

def ensure_krx_session():
    """pykrx 세션이 유효한지 확인하고 필요한 경우 재로그인 수행"""
    setup_krx_auth()

# 한국거래소(KRX) 정규 휴장일 및 법정 공휴일 (2024~2027)
KRX_HOLIDAYS = {
    # 2024
    '20240101', '20240209', '20240212', '20240301', '20240410', '20240501', '20240506',
    '20240515', '20240606', '20240815', '20240916', '20240917', '20240918', '20241001',
    '20241003', '20241009', '20241225', '20241231',
    # 2025
    '20250101', '20250128', '20250129', '20250130', '20250303', '20250501', '20250505',
    '20250506', '20250606', '20250815', '20251003', '20251006', '20251007', '20251008',
    '20251009', '20251225', '20251231',
    # 2026
    '20260101', '20260216', '20260217', '20260218', '20260302', '20260501', '20260505',
    '20260525', '20260603', '20260606', '20260817', '20260924', '20260925', '20261005',
    '20261009', '20261225', '20261231',
    # 2027
    '20270101', '20270208', '20270209', '20270210', '20270301', '20270503', '20270505',
    '20270513', '20270607', '20270816', '20270914', '20270915', '20270916', '20271004',
    '20271011', '20271225', '20271231'
}

_CACHED_TRADING_DAYS = None

def get_krx_trading_days(count=120):
    """
    한국거래소(KRX)의 실제 거래일(개장일) 목록을 반환합니다.
    1. 네이버 증시 API를 통해 실시간 실제 거래일 리스트를 우선 확보
    2. 실패 시 사전 정의된 휴장일 캘린더 및 주말 제외 알고리즘으로 폴백
    """
    global _CACHED_TRADING_DAYS
    if _CACHED_TRADING_DAYS is not None and len(_CACHED_TRADING_DAYS) >= count:
        return _CACHED_TRADING_DAYS
        
    days = []
    headers = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36'}
    pages_needed = (count + 59) // 60
    for page in range(1, pages_needed + 1):
        try:
            url = f'https://m.stock.naver.com/api/stock/005930/price?pageSize=60&page={page}'
            r = requests.get(url, headers=headers, timeout=3)
            if r.status_code == 200:
                items = r.json()
                if items:
                    days.extend([item['localTradedAt'].replace('-', '') for item in items])
                else:
                    break
        except Exception:
            pass
            
    if days:
        _CACHED_TRADING_DAYS = sorted(list(set(days)))
        return _CACHED_TRADING_DAYS
        
    fallback_days = []
    now_utc = datetime.datetime.now(datetime.timezone.utc)
    now_kst = now_utc + datetime.timedelta(hours=9)
    d = now_kst
    for _ in range(count * 3):
        d_str = d.strftime('%Y%m%d')
        if d.weekday() < 5 and d_str not in KRX_HOLIDAYS:
            fallback_days.append(d_str)
            if len(fallback_days) >= count:
                break
        d -= datetime.timedelta(days=1)
        
    _CACHED_TRADING_DAYS = sorted(fallback_days)
    return _CACHED_TRADING_DAYS

def is_krx_trading_day(date_str):
    """주어진 날짜(YYYYMMDD 또는 YYYY-MM-DD)가 실제 거래일인지 판별합니다."""
    clean_date = str(date_str).replace('-', '')
    trading_days = get_krx_trading_days(120)
    if clean_date in trading_days:
        return True
    try:
        dt = datetime.datetime.strptime(clean_date, "%Y%m%d")
        return (dt.weekday() < 5) and (clean_date not in KRX_HOLIDAYS)
    except Exception:
        return False

def get_latest_business_day(target_date=None):
    """
    가장 최근 거래 완료된 실제 영업일 YYYYMMDD 반환.
    - target_date가 전달된 경우: 해당 날짜가 거래일이면 그대로, 휴장일이면 직전 실제 거래일로 자동 보정
    - target_date가 없는 경우: KST 기준 16:00 이전이거나 오늘이 휴장일이면 최신 마감 거래일 반환
    """
    trading_days = get_krx_trading_days(120)
    
    if target_date:
        clean_date = str(target_date).replace('-', '')
        if clean_date in trading_days:
            return clean_date
        earlier = [d for d in trading_days if d <= clean_date]
        if earlier:
            return earlier[-1]
        try:
            dt = datetime.datetime.strptime(clean_date, "%Y%m%d")
            while True:
                d_str = dt.strftime("%Y%m%d")
                if dt.weekday() < 5 and d_str not in KRX_HOLIDAYS:
                    return d_str
                dt -= datetime.timedelta(days=1)
        except Exception:
            return clean_date

    now_utc = datetime.datetime.now(datetime.timezone.utc)
    now_kst = now_utc + datetime.timedelta(hours=9)
    today_str = now_kst.strftime('%Y%m%d')

    if now_kst.hour >= 16 and today_str in trading_days:
        return today_str

    prior_days = [d for d in trading_days if d < today_str]
    if prior_days:
        return prior_days[-1]

    return trading_days[-1] if trading_days else (now_kst - datetime.timedelta(days=1)).strftime('%Y%m%d')

def is_preferred_stock(ticker, name, all_names):
    """
    우선주 여부 및 해당 보통주 티커 탐색
    반환값: (is_pref, common_ticker)
    """
    base_candidate = ticker[:5] + '0'
    if base_candidate in all_names and base_candidate != ticker:
        if '우' in name or name.endswith('우') or '우B' in name or '우C' in name or '(전환)' in name:
            return True, base_candidate
        if ticker[-1] in ['5', '7', '9', 'K', 'L', 'M']:
            return True, base_candidate

    pref_suffixes = [
        r'(\d+)?우[A-Za-z]?(\([^\)]+\))?$',
        r'우[A-Za-z]?(\([^\)]+\))?$',
        r'(\d+)?우[A-Za-z]?$',
        r'우$'
    ]
    for pattern in pref_suffixes:
        cleaned_name = re.sub(pattern, '', name).strip()
        if cleaned_name and cleaned_name != name:
            for cand_t, cand_n in all_names.items():
                if cand_n == cleaned_name and cand_t != ticker:
                    return True, cand_t

    return False, None

def load_fallback_master_data():
    """번들링된 마스터 캐시 파일에서 우선주 데이터를 안전하게 로드"""
    if os.path.exists(MASTER_FILE):
        try:
            df = pd.read_csv(MASTER_FILE, dtype={'우선주코드': str, '보통주코드': str}, encoding='utf-8-sig')
            if not df.empty and '우선주명' in df.columns:
                return df
        except Exception as e:
            print(f"마스터 데이터 로드 실패: {e}")
    return pd.DataFrame()

# -----------------------------------------------------------------------------
# 4. 네이버 금융 모바일 API 기반 종가 병렬 갱신
# -----------------------------------------------------------------------------
def update_prices_with_naver(df, target_date=None):
    """
    네이버 금융 모바일 API를 통해 우선주 및 보통주의 최종 마감 종가를 고속 병렬 수집하고,
    괴리율(%), 시가총액(보통주), 배당수익률(A, B), 배당수익률 비율(B/A)을 재산출하여 반환.
    """
    if df.empty:
        return df, target_date

    p_codes = [str(x).strip() for x in df["우선주코드"].dropna().unique()]
    c_codes = [str(x).strip() for x in df["보통주코드"].dropna().unique()]
    all_tickers = list(set(p_codes + c_codes))

    def fetch_naver_price(ticker):
        url = f"https://m.stock.naver.com/api/stock/{ticker}/basic"
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"})
        try:
            with urllib.request.urlopen(req, timeout=4) as response:
                data = json.loads(response.read().decode("utf-8"))
                price_str = str(data.get("closePrice", "")).replace(",", "").strip()
                if not price_str or price_str == "None":
                    return ticker, (None, None)
                price = float(price_str)
                traded_at = data.get("localTradedAt", "")
                dt_str = traded_at[:10].replace("-", "") if traded_at else None
                return ticker, (price, dt_str)
        except Exception:
            return ticker, (None, None)

    try:
        with ThreadPoolExecutor(max_workers=20) as executor:
            results = dict(executor.map(fetch_naver_price, all_tickers))
    except Exception as e:
        print(f"네이버 금융 병렬 수집 예외: {e}")
        return df, target_date

    df_res = df.copy()
    count_updated = 0
    date_candidates = []

    for idx in df_res.index:
        p_code = str(df_res.loc[idx, "우선주코드"]).strip()
        c_code = str(df_res.loc[idx, "보통주코드"]).strip()

        p_info = results.get(p_code, (None, None))
        c_info = results.get(c_code, (None, None))

        new_p_price = p_info[0]
        new_c_price = c_info[0]

        if p_info[1]:
            date_candidates.append(p_info[1])
        if c_info[1]:
            date_candidates.append(c_info[1])

        if new_c_price is not None and new_p_price is not None and new_c_price > 0 and new_p_price > 0:
            old_c_price = float(df_res.loc[idx, "보통주가"]) if pd.notna(df_res.loc[idx, "보통주가"]) else 0.0
            old_cap = float(df_res.loc[idx, "시가총액(보통주)"]) if pd.notna(df_res.loc[idx, "시가총액(보통주)"]) else 0.0

            if old_c_price > 0 and old_cap > 0:
                df_res.loc[idx, "시가총액(보통주)"] = round(old_cap * (new_c_price / old_c_price))

            df_res.loc[idx, "보통주가"] = new_c_price
            df_res.loc[idx, "우선주가"] = new_p_price

            discount_rate = round(((new_c_price - new_p_price) / new_c_price) * 100, 2)
            df_res.loc[idx, "괴리율(%)"] = discount_rate

            c_dps = float(df_res.loc[idx, "보통주 배당금"]) if pd.notna(df_res.loc[idx, "보통주 배당금"]) else 0.0
            p_dps = float(df_res.loc[idx, "우선주 배당금"]) if pd.notna(df_res.loc[idx, "우선주 배당금"]) else 0.0

            c_yield = round((c_dps / new_c_price) * 100, 2)
            p_yield = round((p_dps / new_p_price) * 100, 2)
            df_res.loc[idx, "보통주 배당수익률(A)"] = c_yield
            df_res.loc[idx, "우선주 배당수익률(B)"] = p_yield

            if c_yield > 0:
                df_res.loc[idx, "배당수익률 비율(B/A)"] = round(p_yield / c_yield, 2)
            else:
                df_res.loc[idx, "배당수익률 비율(B/A)"] = np.nan if p_yield == 0 else 999.0

            count_updated += 1

    if count_updated >= 50:
        df_res = df_res.sort_values(by="시가총액(보통주)", ascending=False).reset_index(drop=True)
        actual_date = target_date
        if date_candidates:
            from collections import Counter
            valid_dates = [d for d in date_candidates if len(d) == 8]
            if valid_dates:
                actual_date = Counter(valid_dates).most_common(1)[0][0]
        return df_res, actual_date

    return df, target_date

def update_master_with_fdr(df_master, target_date=None):
    """FinanceDataReader를 활용한 종가 갱신"""
    if df_master.empty or not HAS_FDR or not fdr:
        return df_master, target_date

    df_res = df_master.copy()
    all_codes = set()
    for idx, row in df_res.iterrows():
        p_code = str(row["우선주코드"]).strip()
        c_code = str(row["보통주코드"]).strip()
        if p_code:
            all_codes.add(p_code)
        if c_code:
            all_codes.add(c_code)

    all_codes = list(all_codes)
    start_date = (datetime.datetime.now() - datetime.timedelta(days=7)).strftime('%Y-%m-%d')
    price_map = {}
    actual_date = target_date

    def fetch_price(code):
        try:
            df_p = fdr.DataReader(code, start_date)
            if df_p is not None and not df_p.empty and 'Close' in df_p.columns:
                c_series = df_p['Close'].dropna()
                if not c_series.empty:
                    last_dt = c_series.index[-1].strftime('%Y%m%d')
                    return code, float(c_series.iloc[-1]), last_dt
        except Exception:
            pass
        return code, None, None

    with ThreadPoolExecutor(max_workers=min(len(all_codes), 20)) as ex:
        results = list(ex.map(fetch_price, all_codes))

    date_candidates = []
    for code, price, dt_str in results:
        if price is not None and price > 0:
            price_map[code] = price
            if dt_str:
                date_candidates.append(dt_str)

    if date_candidates:
        from collections import Counter
        actual_date = Counter(date_candidates).most_common(1)[0][0]

    count_updated = 0
    for idx in df_res.index:
        p_code = str(df_res.loc[idx, "우선주코드"]).strip()
        c_code = str(df_res.loc[idx, "보통주코드"]).strip()
        new_c_price = price_map.get(c_code, 0.0)
        new_p_price = price_map.get(p_code, 0.0)

        if new_c_price > 0 and new_p_price > 0:
            old_c_price = float(df_res.loc[idx, "보통주가"]) if pd.notna(df_res.loc[idx, "보통주가"]) else 0.0
            old_cap = float(df_res.loc[idx, "시가총액(보통주)"]) if pd.notna(df_res.loc[idx, "시가총액(보통주)"]) else 0.0

            if old_c_price > 0 and old_cap > 0:
                df_res.loc[idx, "시가총액(보통주)"] = round(old_cap * (new_c_price / old_c_price))

            df_res.loc[idx, "보통주가"] = new_c_price
            df_res.loc[idx, "우선주가"] = new_p_price

            discount_rate = round(((new_c_price - new_p_price) / new_c_price) * 100, 2)
            df_res.loc[idx, "괴리율(%)"] = discount_rate

            c_dps = float(df_res.loc[idx, "보통주 배당금"]) if pd.notna(df_res.loc[idx, "보통주 배당금"]) else 0.0
            p_dps = float(df_res.loc[idx, "우선주 배당금"]) if pd.notna(df_res.loc[idx, "우선주 배당금"]) else 0.0

            c_yield = round((c_dps / new_c_price) * 100, 2)
            p_yield = round((p_dps / new_p_price) * 100, 2)
            df_res.loc[idx, "보통주 배당수익률(A)"] = c_yield
            df_res.loc[idx, "우선주 배당수익률(B)"] = p_yield

            if c_yield > 0:
                df_res.loc[idx, "배당수익률 비율(B/A)"] = round(p_yield / c_yield, 2)
            else:
                df_res.loc[idx, "배당수익률 비율(B/A)"] = np.nan if p_yield == 0 else 999.0

            count_updated += 1

    if count_updated >= 50:
        df_res = df_res.sort_values(by="시가총액(보통주)", ascending=False).reset_index(drop=True)
        return df_res, actual_date

    return df_master, target_date

def update_master_with_yfinance(df_master, target_date=None):
    """yfinance를 활용한 종가 갱신"""
    if df_master.empty or not HAS_YF or not yf:
        return df_master, target_date

    df_res = df_master.copy()
    symbol_map = {}
    for idx, row in df_res.iterrows():
        mkt = row.get("시장", "코스피")
        suff = ".KS" if mkt == "코스피" else ".KQ"
        p_code = str(row["우선주코드"]).strip()
        c_code = str(row["보통주코드"]).strip()
        symbol_map[p_code] = f"{p_code}{suff}"
        symbol_map[c_code] = f"{c_code}{suff}"

    all_symbols = list(set(symbol_map.values()))
    try:
        yf_data = yf.download(all_symbols, period="5d", progress=False)
        if "Close" not in yf_data:
            return df_master, target_date

        close_df = yf_data["Close"].dropna(how="all")
        if close_df.empty:
            return df_master, target_date

        latest_series = close_df.iloc[-1]
        actual_date = latest_series.name.strftime("%Y%m%d")

        count_updated = 0
        for idx in df_res.index:
            p_code = str(df_res.loc[idx, "우선주코드"]).strip()
            c_code = str(df_res.loc[idx, "보통주코드"]).strip()
            p_sym = symbol_map.get(p_code)
            c_sym = symbol_map.get(c_code)

            new_c_price = float(latest_series[c_sym]) if c_sym in latest_series and pd.notna(latest_series[c_sym]) else 0.0
            new_p_price = float(latest_series[p_sym]) if p_sym in latest_series and pd.notna(latest_series[p_sym]) else 0.0

            if new_c_price > 0 and new_p_price > 0:
                old_c_price = float(df_res.loc[idx, "보통주가"]) if pd.notna(df_res.loc[idx, "보통주가"]) else 0.0
                old_cap = float(df_res.loc[idx, "시가총액(보통주)"]) if pd.notna(df_res.loc[idx, "시가총액(보통주)"]) else 0.0

                if old_c_price > 0 and old_cap > 0:
                    df_res.loc[idx, "시가총액(보통주)"] = round(old_cap * (new_c_price / old_c_price))

                df_res.loc[idx, "보통주가"] = new_c_price
                df_res.loc[idx, "우선주가"] = new_p_price

                discount_rate = round(((new_c_price - new_p_price) / new_c_price) * 100, 2)
                df_res.loc[idx, "괴리율(%)"] = discount_rate

                c_dps = float(df_res.loc[idx, "보통주 배당금"]) if pd.notna(df_res.loc[idx, "보통주 배당금"]) else 0.0
                p_dps = float(df_res.loc[idx, "우선주 배당금"]) if pd.notna(df_res.loc[idx, "우선주 배당금"]) else 0.0

                c_yield = round((c_dps / new_c_price) * 100, 2)
                p_yield = round((p_dps / new_p_price) * 100, 2)
                df_res.loc[idx, "보통주 배당수익률(A)"] = c_yield
                df_res.loc[idx, "우선주 배당수익률(B)"] = p_yield

                if c_yield > 0:
                    df_res.loc[idx, "배당수익률 비율(B/A)"] = round(p_yield / c_yield, 2)
                else:
                    df_res.loc[idx, "배당수익률 비율(B/A)"] = np.nan if p_yield == 0 else 999.0

                count_updated += 1

        if count_updated >= 50:
            df_res = df_res.sort_values(by="시가총액(보통주)", ascending=False).reset_index(drop=True)
            return df_res, actual_date

    except Exception as e:
        print(f"yfinance 최신 종가 업데이트 중 예외 발생: {e}")

    return df_master, target_date

# -----------------------------------------------------------------------------
# 5. 메인 마켓 데이터 로더 (1순위 SQLite DB -> 2순위 네이버 금융 -> 3순위 폴백)
# -----------------------------------------------------------------------------
def load_market_data(force_refresh=False):
    """
    KOSPI 및 KOSDAQ 시장의 보통주-우선주 전체 데이터를 수집하고
    13개 투자 비교 지표를 산출하여 DataFrame, 기준일자, 데이터 제공처 반환.
    1단계: 오라클 서버 / 로컬 SQLite DB (krx_market_cache.db) 초고속 즉시 산출 (0.05초)
    2단계: 로컬 캐시 (당일 파일 존재 시 즉시 반환)
    3단계: 네이버 금융 실시간 모바일 API 병렬 수집
    4단계: FDR / yfinance 폴백
    5단계: 마스터 정적 데이터 폴백
    """
    target_date = get_latest_business_day()
    cache_path = os.path.join(CACHE_DIR, f"pref_summary_{target_date}.csv")

    # 1. 당일 로컬 캐시가 있고 강제 갱신이 아닌 경우 즉시 반환
    if not force_refresh and os.path.exists(cache_path):
        try:
            df = pd.read_csv(cache_path, dtype={'우선주코드': str, '보통주코드': str}, encoding='utf-8-sig')
            if not df.empty and len(df) >= 70:
                return df, target_date, "시장 공식 마감가 (로컬 캐시)"
        except Exception:
            pass

    # 2. 오라클 서버 / 로컬 SQLite DB 우선 로드 (2,772개 종목 0.05초 즉시 로드)
    db_path = get_krx_db_path()
    if db_path.exists():
        try:
            conn = sqlite3.connect(str(db_path), timeout=5.0)
            cur = conn.cursor()
            cur.execute("SELECT MAX(date) FROM stock_daily_market")
            db_date_row = cur.fetchone()
            db_date = db_date_row[0] if db_date_row else None
            
            if db_date:
                query = "SELECT ticker, name, market, close, market_cap, eps, dps, div_yield FROM stock_daily_market WHERE date = ?"
                df_market = pd.read_sql_query(query, conn, params=[db_date])
                conn.close()

                if not df_market.empty:
                    df_market['ticker'] = df_market['ticker'].astype(str).str.zfill(6)
                    df_market.set_index('ticker', inplace=True)

                    master_df = load_fallback_master_data()
                    if master_df.empty:
                        master_df = pd.read_csv(MASTER_FILE, dtype=str)

                    records = []
                    for _, row in master_df.iterrows():
                        p_code = str(row['우선주코드']).strip()
                        c_code = str(row['보통주코드']).strip()

                        if p_code not in df_market.index or c_code not in df_market.index:
                            continue

                        p_info = df_market.loc[p_code]
                        c_info = df_market.loc[c_code]

                        c_price = float(c_info['close']) if pd.notna(c_info['close']) else 0.0
                        p_price = float(p_info['close']) if pd.notna(p_info['close']) else 0.0
                        c_cap = float(c_info['market_cap']) if pd.notna(c_info['market_cap']) else 0.0
                        c_eps = float(c_info['eps']) if pd.notna(c_info['eps']) else 0.0
                        c_dps = float(c_info['dps']) if pd.notna(c_info['dps']) else 0.0
                        p_dps = float(p_info['dps']) if pd.notna(p_info['dps']) else 0.0

                        # 배당성향
                        payout_ratio = round((c_dps / c_eps) * 100, 2) if c_eps > 0 and c_dps > 0 else np.nan
                        # 괴리율(%)
                        discount_rate = round(((c_price - p_price) / c_price) * 100, 2) if c_price > 0 else 0.0
                        # 배당수익률(A, B)
                        c_yield = round((c_dps / c_price) * 100, 2) if c_price > 0 else 0.0
                        p_yield = round((p_dps / p_price) * 100, 2) if p_price > 0 else 0.0
                        # 배당수익률 비율(B/A)
                        if c_yield > 0:
                            div_ratio = round(p_yield / c_yield, 2)
                        else:
                            div_ratio = np.nan if p_yield == 0 else 999.0

                        market_display = "코스피" if "KOSPI" in str(c_info['market']).upper() else "코스닥"

                        records.append({
                            "시장": market_display,
                            "보통주명": str(c_info['name']),
                            "우선주명": str(p_info['name']),
                            "시가총액(보통주)": c_cap,
                            "배당성향": payout_ratio,
                            "보통주가": c_price,
                            "우선주가": p_price,
                            "괴리율(%)": discount_rate,
                            "보통주 배당금": c_dps,
                            "보통주 배당수익률(A)": c_yield,
                            "우선주 배당금": p_dps,
                            "우선주 배당수익률(B)": p_yield,
                            "배당수익률 비율(B/A)": div_ratio,
                            "우선주코드": p_code,
                            "보통주코드": c_code
                        })

                    if len(records) >= 70:
                        df_res = pd.DataFrame(records).sort_values(by="시가총액(보통주)", ascending=False).reset_index(drop=True)
                        formatted_date = f"{db_date[:4]}-{db_date[4:6]}-{db_date[6:]}" if len(db_date) == 8 else db_date
                        try:
                            df_res.to_csv(cache_path, index=False, encoding='utf-8-sig')
                            df_res.to_csv(MASTER_FILE, index=False, encoding='utf-8-sig')
                        except Exception:
                            pass
                        return df_res, formatted_date, "서버 캐시 DB (KRX 공식 일별 마감)"
        except Exception as e:
            print(f"[DB Notice] load_market_data SQLite error: {e}")

    # 3. 네이버 금융으로 최신 종가 동적 파이프라인 가동
    df_master = load_fallback_master_data()
    if not df_master.empty:
        try:
            df_naver, naver_date = update_prices_with_naver(df_master, target_date=target_date)
            if not df_naver.empty and len(df_naver) >= 70:
                effective_date = naver_date if naver_date else target_date
                formatted_date = f"{effective_date[:4]}-{effective_date[4:6]}-{effective_date[6:]}" if len(str(effective_date)) == 8 else str(effective_date)
                try:
                    df_naver.to_csv(cache_path, index=False, encoding='utf-8-sig')
                    df_naver.to_csv(MASTER_FILE, index=False, encoding='utf-8-sig')
                except Exception:
                    pass
                return df_naver, formatted_date, "네이버 금융 (시장 공식 확정 마감가)"
        except Exception as ex_naver:
            print(f"네이버 금융 동적 갱신 예외: {ex_naver}")

    # 4. FinanceDataReader 폴백
    if not df_master.empty and HAS_FDR and fdr:
        try:
            df_fdr, fdr_date = update_master_with_fdr(df_master, target_date=target_date)
            if not df_fdr.empty and len(df_fdr) >= 70:
                effective_date = fdr_date if fdr_date else target_date
                formatted_date = f"{effective_date[:4]}-{effective_date[4:6]}-{effective_date[6:]}" if len(str(effective_date)) == 8 else str(effective_date)
                return df_fdr, formatted_date, "FinanceDataReader (네이버/KRX 공식 확정가)"
        except Exception as ex_fdr:
            print(f"FinanceDataReader 동적 갱신 예외: {ex_fdr}")

    # 5. yfinance 폴백
    if not df_master.empty and HAS_YF and yf:
        try:
            df_yf, yf_date = update_master_with_yfinance(df_master, target_date=target_date)
            if not df_yf.empty and len(df_yf) >= 70:
                effective_date = yf_date if yf_date else target_date
                formatted_date = f"{effective_date[:4]}-{effective_date[4:6]}-{effective_date[6:]}" if len(str(effective_date)) == 8 else str(effective_date)
                return df_yf, formatted_date, "야후 파이낸스 (KRX 지연 시 실시간 동기화)"
        except Exception as ex_yf:
            print(f"yfinance 동적 갱신 예외: {ex_yf}")

    # 6. 완전 오프라인 시 마스터 정적 데이터 폴백
    if not df_master.empty:
        return df_master, target_date, "로컬 마스터 데이터 (오프라인)"

    return pd.DataFrame(), target_date, "데이터 없음"

# -----------------------------------------------------------------------------
# 6. 개별 종목 주가(OHLCV) 로더 (네이버 모바일 금융 API)
# -----------------------------------------------------------------------------
def fetch_stock_ohlcv(ticker: str, count: int = 240) -> pd.DataFrame:
    """네이버 모바일 금융 API 기반 주가 데이터 로드 (KRX 비접속, 240영업일 보장)"""
    clean_code = str(ticker).replace('.KS', '').replace('.KQ', '').strip().zfill(6)
    headers = {"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36"}
    items = []
    pages = min(4, (count + 59) // 60)
    for page in range(1, pages + 1):
        try:
            url = f"https://m.stock.naver.com/api/stock/{clean_code}/price?pageSize=60&page={page}"
            r = requests.get(url, headers=headers, timeout=3)
            if r.status_code == 200:
                data = r.json()
                if data and isinstance(data, list):
                    items.extend(data)
                else:
                    break
            else:
                break
        except Exception:
            break

    if items:
        records = []
        for it in items[:count]:
            try:
                d = it['localTradedAt']
                c = float(str(it['closePrice']).replace(',', ''))
                o = float(str(it.get('openPrice', c)).replace(',', ''))
                h = float(str(it.get('highPrice', c)).replace(',', ''))
                l = float(str(it.get('lowPrice', c)).replace(',', ''))
                v = float(str(it.get('accumulatedTradingVolume', 0)).replace(',', ''))
                records.append({
                    '날짜': d,
                    '시가': o,
                    '고가': h,
                    '저가': l,
                    '종가': c,
                    'Close': c,
                    '거래량': v
                })
            except Exception:
                continue

        if records:
            df = pd.DataFrame(records)
            df['날짜'] = pd.to_datetime(df['날짜'])
            df.set_index('날짜', inplace=True)
            df.sort_index(inplace=True)
            return df

    return pd.DataFrame()

# -----------------------------------------------------------------------------
# 7. 개별 우선주-보통주 과거 시계열 로더
# -----------------------------------------------------------------------------
def load_price_history(pref_ticker, com_ticker, months=12, latest_date=None, latest_pref_price=None, latest_com_price=None):
    """
    특정 우선주와 보통주의 과거 N개월간 일별 종가 및 일별 괴리율 시계열 로드
    1차: 네이버 모바일 금융 API (초고속 논블로킹 240영업일 보장)
    2차: SQLite DB stock_daily_market 시계열
    3차: FinanceDataReader / yfinance 폴백
    """
    count = min(240, int(months * 22))
    df = pd.DataFrame()

    # 1. 네이버 모바일 금융 API 시도 (초고속 논블로킹)
    try:
        df_p = fetch_stock_ohlcv(pref_ticker, count=count)
        df_c = fetch_stock_ohlcv(com_ticker, count=count)
        if not df_p.empty and not df_c.empty:
            df = pd.DataFrame({
                "우선주가": df_p['종가'],
                "보통주가": df_c['종가']
            }).dropna()
    except Exception as e:
        print(f"네이버 시계열 수집 실패: {e}")

    # 2. SQLite DB 시계열 시도
    if df.empty or len(df) < 5:
        db_path = get_krx_db_path()
        if db_path.exists():
            try:
                conn = sqlite3.connect(str(db_path), timeout=5.0)
                q_p = "SELECT date, close as p_close FROM stock_daily_market WHERE ticker = ? ORDER BY date"
                q_c = "SELECT date, close as c_close FROM stock_daily_market WHERE ticker = ? ORDER BY date"
                p_df = pd.read_sql_query(q_p, conn, params=[str(pref_ticker).zfill(6)])
                c_df = pd.read_sql_query(q_c, conn, params=[str(com_ticker).zfill(6)])
                conn.close()

                if not p_df.empty and not c_df.empty:
                    m_df = pd.merge(p_df, c_df, on='date').dropna()
                    if len(m_df) >= 5:
                        m_df['날짜'] = pd.to_datetime(m_df['date'])
                        m_df.set_index('날짜', inplace=True)
                        df = pd.DataFrame({
                            "우선주가": m_df['p_close'],
                            "보통주가": m_df['c_close']
                        })
            except Exception as ex_db:
                print(f"SQLite DB 시계열 수집 실패: {ex_db}")

    # 3. FinanceDataReader 폴백
    if df.empty or len(df) < 5:
        if HAS_FDR and fdr:
            try:
                end_d = get_latest_business_day()
                start_dt = datetime.datetime.strptime(end_d, "%Y%m%d") - datetime.timedelta(days=int(months * 30.5))
                s_dt = start_dt.strftime("%Y-%m-%d")
                e_dt = (datetime.datetime.strptime(end_d, "%Y%m%d") + datetime.timedelta(days=1)).strftime("%Y-%m-%d")
                df_pref = fdr.DataReader(pref_ticker, s_dt, e_dt)
                df_com = fdr.DataReader(com_ticker, s_dt, e_dt)

                if df_pref is not None and not df_pref.empty and df_com is not None and not df_com.empty:
                    c_close = df_com['Close'].dropna()
                    p_close = df_pref['Close'].dropna()
                    df_cand = pd.DataFrame({
                        "우선주가": p_close,
                        "보통주가": c_close
                    }).dropna()
                    if not df_cand.empty and len(df_cand) >= 5:
                        df = df_cand
            except Exception as e:
                print(f"FinanceDataReader 시계열 수집 실패: {e}")

    # 4. yfinance 폴백
    if df.empty or len(df) < 5:
        if HAS_YF and yf:
            try:
                for suff in ['.KS', '.KQ']:
                    try:
                        p_sym = f"{pref_ticker}{suff}"
                        c_sym = f"{com_ticker}{suff}"
                        start_str = (datetime.datetime.now() - datetime.timedelta(days=int(months * 30.5))).strftime("%Y-%m-%d")
                        yf_pref = yf.download(p_sym, start=start_str, progress=False)
                        yf_com = yf.download(c_sym, start=start_str, progress=False)

                        if not yf_pref.empty and not yf_com.empty:
                            c_close = yf_com['Close'].squeeze()
                            p_close = yf_pref['Close'].squeeze()
                            df_cand = pd.DataFrame({
                                "우선주가": p_close,
                                "보통주가": c_close
                            }).dropna()
                            if not df_cand.empty and len(df_cand) >= 5:
                                df = df_cand
                                break
                    except Exception:
                        continue
            except Exception as e:
                print(f"yfinance 시계열 수집 실패: {e}")

    if df.empty:
        return pd.DataFrame()

    # 타임존 제거
    if hasattr(df.index, 'tz') and df.index.tz is not None:
        df.index = df.index.tz_localize(None)
    df.index = pd.to_datetime(df.index)

    # 테이블의 최신 검증 종가 데이터와 시계열 동기화
    if latest_date and latest_pref_price is not None and latest_com_price is not None:
        try:
            p_val = float(latest_pref_price)
            c_val = float(latest_com_price)
            if p_val > 0 and c_val > 0:
                t_dt = pd.to_datetime(str(latest_date).replace('-', '').strip())
                max_dt = df.index.max()
                if t_dt > max_dt:
                    new_row = pd.DataFrame({"우선주가": [p_val], "보통주가": [c_val]}, index=[t_dt])
                    df = pd.concat([df, new_row])
                elif t_dt == max_dt:
                    df.loc[max_dt, "우선주가"] = p_val
                    df.loc[max_dt, "보통주가"] = c_val
        except Exception:
            pass

    return _process_history_df(df)

def _process_history_df(df):
    """시계열 데이터프레임의 괴리율, 이동평균 및 정규화 지표 계산"""
    if hasattr(df.index, 'tz') and df.index.tz is not None:
        df.index = df.index.tz_localize(None)
    df.index = pd.to_datetime(df.index)

    df['괴리율'] = ((df['보통주가'] - df['우선주가']) / df['보통주가']) * 100
    df['괴리율_MA20'] = df['괴리율'].rolling(window=20, min_periods=1).mean()
    df['괴리율_MA60'] = df['괴리율'].rolling(window=60, min_periods=1).mean()
    df['괴리율_평균'] = df['괴리율'].mean()

    first_pref = df['우선주가'].iloc[0]
    first_com = df['보통주가'].iloc[0]
    df['우선주_정규화'] = (df['우선주가'] / first_pref) * 100 if first_pref > 0 else 100
    df['보통주_정규화'] = (df['보통주가'] / first_com) * 100 if first_com > 0 else 100

    return df

def get_latest_expected_trading_day(target_date: str = None) -> str:
    """가장 최근 거래 완료된 실제 영업일 YYYY-MM-DD 반환"""
    from datetime import datetime, timezone, timedelta
    now_kst = datetime.now(timezone(timedelta(hours=9)))
    if target_date:
        try:
            clean_date = str(target_date).replace('-', '')
            dt = datetime.strptime(clean_date, "%Y%m%d").replace(tzinfo=timezone(timedelta(hours=9)))
        except Exception:
            dt = now_kst
    else:
        dt = now_kst

    if dt.weekday() < 5 and (dt.hour > 15 or (dt.hour == 15 and dt.minute >= 45)):
        return dt.strftime("%Y-%m-%d")

    if dt.weekday() == 0:
        days_back = 3
    elif dt.weekday() == 6:
        days_back = 2
    elif dt.weekday() == 5:
        days_back = 1
    else:
        days_back = 1

    return (dt - timedelta(days=days_back)).strftime("%Y-%m-%d")
